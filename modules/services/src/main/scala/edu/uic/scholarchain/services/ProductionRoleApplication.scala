package edu.uic.scholarchain.services

import edu.uic.scholarchain.rag.{
  ProductionRagLocalPorts,
  ProductionRagRoleAdapters,
  ProductionRagRpcBounds
}
import edu.uic.scholarchain.rag.ProductionRagRpc
import java.net.{CookieHandler, Proxy, ProxySelector, SocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.{Clock, Duration, Instant}
import java.util.concurrent.{ScheduledThreadPoolExecutor, Semaphore, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal
import ujson.*

/** One bounded watchdog services response bodies after HTTP headers have arrived. */
private object ProductionRpcBodyDeadline {
  private val slots = new Semaphore(64)
  private val scheduler = new ScheduledThreadPoolExecutor(
    1,
    (task: Runnable) => {
      val thread = new Thread(task, "scholarchain-rpc-body-deadline")
      thread.setDaemon(true)
      thread
    }
  )
  scheduler.setRemoveOnCancelPolicy(true)

  def guard(stream: java.io.InputStream, nanos: Long): Option[AutoCloseable] = {
    if (nanos <= 0L || !slots.tryAcquire()) return None
    val released = new AtomicBoolean(false)
    def release(): Unit = if (released.compareAndSet(false, true)) slots.release()
    try {
      val task = scheduler.schedule(
        new Runnable {
          override def run(): Unit = {
            try stream.close()
            catch { case NonFatal(_) => () }
            finally release()
          }
        },
        nanos,
        TimeUnit.NANOSECONDS
      )
      Some(() => { task.cancel(false); release() })
    } catch {
      case NonFatal(_) => release(); None
    }
  }
}

private[services] object ProductionRpcDeadline {
  def remainingTimeout(now: Instant, deadline: Instant): Option[Duration] = {
    if (now == null || deadline == null || !deadline.isAfter(now)) None
    else Some(Duration.between(now, deadline))
  }
}

/** Request-scoped identity for worker-to-stage RPC delegation; never a credential or logger field.
  */
object ProductionDelegationContext {
  private val principal = new ThreadLocal[String]()
  def current: Option[String] = Option(principal.get())
  def withPrincipal[A](value: String)(body: => A): A = {
    val previous = principal.get()
    principal.set(value)
    try body
    finally if (previous == null) principal.remove() else principal.set(previous)
  }
}

/** Captures one authenticated worker caller before provider executors cross thread boundaries. */
private[services] object ProductionDelegatedRagRpc {
  private val PrincipalPattern = "[A-Za-z0-9._:-]{1,128}"

  def captureCurrent(delegate: ProductionRagRpc): ProductionRagRpc =
    capture(delegate, ProductionDelegationContext.current)

  def capture(delegate: ProductionRagRpc, principal: Option[String]): ProductionRagRpc = {
    require(delegate != null)
    val captured = principal.filter(value => value != null && value.matches(PrincipalPattern))
    new ProductionRagRpc {
      override def call(
          role: String,
          operation: String,
          payload: ujson.Value,
          deadline: Instant
      ): Either[String, ujson.Value] = captured match {
        case Some(value) =>
          ProductionDelegationContext.withPrincipal(value) {
            delegate.call(role, operation, payload, deadline)
          }
        case None => Left("rpc-delegation-unavailable")
      }
    }
  }
}

/** Public query operations are supplied by the durable query coordinator. */
trait ProductionQueryOperations {
  def submit(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse]
  def readJob(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse]
  def readJobResult(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = Left(
    ApiError(404, "NOT_FOUND", "Job result was not found.")
  )
  def readEvidence(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse]
  def readResult(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = Left(
    ApiError(404, "NOT_FOUND", "Query result was not found.")
  )
  def readQueryEvidence(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
    readEvidence(call)
  def explain(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse]
}

/** Bounded role-to-role HTTP RPC. It selects an injected service token by peer role and never
  * forwards the inbound user bearer. The caller identity is delegated only through the server's
  * already authenticated caller context and a scoped local service principal.
  */
final class ProductionHttpRagRpc(
    config: ProductionServiceConfig,
    credentials: OpaqueBearerCredentials,
    caller: Caller,
    effectivePrincipal: () => String,
    maxRequestBytes: Int = 512 * 1024,
    maxResponseBytes: Int = 512 * 1024,
    clock: Clock = Clock.systemUTC(),
    tlsTrustContext: Option[javax.net.ssl.SSLContext] = None
) extends ProductionRagRpc {
  require(config != null && credentials != null && caller != null)
  require(effectivePrincipal != null)
  require(maxRequestBytes > 0 && maxRequestBytes <= 4 * 1024 * 1024)
  require(maxResponseBytes > 0 && maxResponseBytes <= 4 * 1024 * 1024)
  require(
    config.rpcTargets.values.forall { target =>
      val uri = URI.create(target)
      uri.getScheme.equalsIgnoreCase("http") || tlsTrustContext.nonEmpty
    },
    "HTTPS peers require explicit trust anchors"
  )
  private val noProxy = new ProxySelector {
    override def select(uri: URI): java.util.List[Proxy] = java.util.List.of(Proxy.NO_PROXY)
    override def connectFailed(uri: URI, address: SocketAddress, error: java.io.IOException): Unit =
      ()
  }
  private val noCookies = new CookieHandler {
    override def get(
        uri: URI,
        headers: java.util.Map[String, java.util.List[String]]
    ): java.util.Map[String, java.util.List[String]] = java.util.Map.of()
    override def put(uri: URI, headers: java.util.Map[String, java.util.List[String]]): Unit = ()
  }
  private val clientBuilder = HttpClient
    .newBuilder()
    .followRedirects(HttpClient.Redirect.NEVER)
    .connectTimeout(Duration.ofSeconds(3))
    .proxy(noProxy)
    .cookieHandler(noCookies)
    .version(HttpClient.Version.HTTP_1_1)
  tlsTrustContext.foreach(clientBuilder.sslContext)
  private val client = clientBuilder.build()
  private val breakers = config.rpcTargets.keysIterator.map { role =>
    role -> new CircuitBreaker(3, 5000L, clock)
  }.toMap

  /** Bounded unauthenticated readiness probe to the fixed, allowlisted peer URL. */
  def peerReady(role: String): Boolean = try {
    val parsed =
      ProductionServiceRole.parse(role).toOption.filter(_ != ProductionServiceRole.Query) match {
        case Some(value) => value
        case None        => return false
      }
    val base = config.rpcTargets.get(parsed) match {
      case Some(value) => value; case None => return false
    }
    val deadline = clock.instant().plusSeconds(3)
    val request = HttpRequest
      .newBuilder(URI.create(base.stripSuffix("/") + "/readyz"))
      .timeout(Duration.between(clock.instant(), deadline))
      .GET()
      .build()
    val breaker = breakers.get(parsed) match {
      case Some(value) => value
      case None        => return false
    }
    breaker.allow() match {
      case None         => false
      case Some(permit) =>
        val ready = try {
          val response = client.send(request, HttpResponse.BodyHandlers.ofInputStream())
          val stream = response.body()
          val bytes = try readBoundedUntil(stream, 2048, deadline)
          finally stream.close()
          response.statusCode() == 200 && clock.instant().isBefore(deadline) &&
          ujson.read(new String(bytes, StandardCharsets.UTF_8)) == Obj("status" -> "ready")
        } catch {
          case _: InterruptedException => Thread.currentThread().interrupt(); false
          case NonFatal(_)             => false
        }
        if (ready) breaker.success(permit) else breaker.failure(permit)
        ready
    }
  } catch {
    case _: InterruptedException => Thread.currentThread().interrupt(); false
    case NonFatal(_)             => false
  }

  override def call(
      role: String,
      operation: String,
      payload: Value,
      deadline: Instant
  ): Either[String, Value] = try {
    val targetRole =
      ProductionServiceRole.parse(role).toOption.filter(_ != ProductionServiceRole.Query) match {
        case Some(value) => value; case None => return Left("rpc-role-invalid")
      }
    if (!operation.matches("[A-Za-z][A-Za-z0-9]{0,63}")) return Left("rpc-operation-invalid")
    val now = clock.instant()
    if (deadline == null || !deadline.isAfter(now)) return Left("rpc-deadline-expired")
    val target = config.rpcTargets.get(targetRole) match {
      case Some(value) => value
      case None        => return Left("rpc-target-unconfigured")
    }
    val token = credentials.serviceTokenFor(config.role, targetRole) match {
      case Some(value) => value
      case None        => return Left("rpc-service-credential-unavailable")
    }
    val delegated = effectivePrincipal()
    if (delegated == null || !delegated.matches("[A-Za-z0-9._:-]{1,128}"))
      return Left("rpc-delegation-unavailable")
    val requestJson =
      Obj("operation" -> operation, "deadline" -> deadline.toString, "payload" -> payload).render()
    val bytes = requestJson.getBytes(StandardCharsets.UTF_8)
    if (bytes.length > maxRequestBytes) return Left("rpc-request-too-large")
    val uri = URI.create(target.stripSuffix("/") + "/internal/rpc/" + targetRole.wireName)
    val remaining = ProductionRpcDeadline.remainingTimeout(clock.instant(), deadline) match {
      case Some(value) => value
      case None        => return Left("rpc-deadline-expired")
    }
    val request = HttpRequest
      .newBuilder(uri)
      .timeout(remaining)
      .header("Content-Type", "application/json")
      .header("Accept", "application/json")
      .header("Authorization", "Bearer " + token)
      .header("X-Delegated-Principal", delegated)
      .POST(HttpRequest.BodyPublishers.ofByteArray(bytes))
      .build()
    val peerBreaker = breakers.get(targetRole) match {
      case Some(value) => value
      case None        => return Left("rpc-target-unconfigured")
    }
    peerBreaker.allow() match {
      case None         => Left("rpc-circuit-open")
      case Some(permit) =>
        val outcome = try {
          val response = client.send(request, HttpResponse.BodyHandlers.ofInputStream())
          val in = response.body()
          val responseBytes = try readBoundedUntil(in, maxResponseBytes, deadline)
          finally in.close()
          if (!clock.instant().isBefore(deadline)) Left("rpc-deadline-exceeded")
          else if (response.statusCode() != 200) Left("rpc-peer-rejected")
          else {
            val result = ujson.read(new String(responseBytes, StandardCharsets.UTF_8))
            if (!result.isInstanceOf[Obj]) Left("rpc-response-invalid") else Right(result)
          }
        } catch {
          case _: java.net.http.HttpTimeoutException => Left("rpc-deadline-exceeded")
          case _: InterruptedException               =>
            Thread.currentThread().interrupt(); Left("rpc-interrupted")
          case NonFatal(_) => Left("rpc-transport-failed")
        }
        if (outcome.isRight) peerBreaker.success(permit) else peerBreaker.failure(permit)
        outcome
    }
  } catch {
    case _: java.net.http.HttpTimeoutException => Left("rpc-deadline-exceeded")
    case _: InterruptedException => Thread.currentThread().interrupt(); Left("rpc-interrupted")
    case NonFatal(_)             => Left("rpc-transport-failed")
  }

  private def readBoundedUntil(
      in: java.io.InputStream,
      limit: Int,
      deadline: Instant
  ): Array[Byte] = {
    val remaining = Duration.between(clock.instant(), deadline).toNanos
    val watchdog = ProductionRpcBodyDeadline
      .guard(in, remaining)
      .getOrElse(
        throw new java.net.http.HttpTimeoutException(
          "RPC body deadline or watchdog capacity exhausted"
        )
      )
    try {
      val bytes = readBounded(in, limit)
      if (!clock.instant().isBefore(deadline))
        throw new java.net.http.HttpTimeoutException("RPC deadline expired")
      bytes
    } finally watchdog.close()
  }

  private def readBounded(in: java.io.InputStream, limit: Int): Array[Byte] = {
    val out = new java.io.ByteArrayOutputStream(math.min(limit, 8192))
    val buffer = new Array[Byte](8192)
    var total = 0
    var read = in.read(buffer)
    while (read >= 0) {
      total = Math.addExact(total, read)
      if (total > limit) throw new IllegalArgumentException("RPC response exceeds bound")
      out.write(buffer, 0, read)
      read = in.read(buffer)
    }
    out.toByteArray
  }
}

/** Worker command surface is deliberately a separate durable queue boundary. */
trait ProductionWorkerOperations {
  def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse]
}

/** Concrete HTTP-to-RAG role adapter. The service role selects local ports; clients cannot choose a
  * different role or extend the request deadline in the body.
  */
final class ProductionRoleApplication(
    role: ProductionServiceRole,
    ragPorts: Option[ProductionRagLocalPorts],
    query: Option[ProductionQueryOperations],
    worker: Option[ProductionWorkerOperations],
    ragBounds: ProductionRagRpcBounds = ProductionRagRpcBounds(),
    clock: Clock = Clock.systemUTC(),
    graphReadService: Option[GraphReadService] = None,
    telemetry: ProductionTelemetrySink = new BoundedProductionTelemetry()
) extends ProductionRoleApplicationHandler {
  require(role != null && ragBounds != null && clock != null)
  require(role == ProductionServiceRole.Query || query.isEmpty)
  require(role == ProductionServiceRole.Worker || worker.isEmpty)

  override def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    if (call == null || call.role != role) return Left(unavailable)
    if (
      call.operation == ProductionOperation.GraphNodeRead || call.operation == ProductionOperation.GraphNeighborsRead
    ) {
      val service = graphReadService match {
        case Some(value) => value; case None => return Left(unavailable)
      }
      val path = call.path.stripPrefix("/v1/graph/nodes/")
      val neighbors = call.operation == ProductionOperation.GraphNeighborsRead
      val researcherId = if (neighbors) path.stripSuffix("/neighbors") else path
      val result =
        if (neighbors)
          service.neighbors(call.caller, researcherId, call.queryParameters, call.traceId)
        else service.node(call.caller, researcherId, call.queryParameters, call.traceId)
      return result.map(value =>
        ProductionHttpResponse(
          200,
          value.render().getBytes(java.nio.charset.StandardCharsets.UTF_8)
        )
      )
    }
    role match {
      case ProductionServiceRole.Query =>
        query.toRight(unavailable).flatMap { operations =>
          call.operation match {
            case ProductionOperation.QuerySubmit       => operations.submit(call)
            case ProductionOperation.JobRead           => operations.readJob(call)
            case ProductionOperation.JobResultRead     => operations.readJobResult(call)
            case ProductionOperation.EvidenceRead      => operations.readEvidence(call)
            case ProductionOperation.QueryResultRead   => operations.readResult(call)
            case ProductionOperation.QueryEvidenceRead => operations.readQueryEvidence(call)
            case ProductionOperation.Explain           => operations.explain(call)
            case _                                     => Left(unavailable)
          }
        }
      case ProductionServiceRole.Worker => worker.toRight(unavailable).flatMap(_.handle(call))
      case _                            => dispatchRag(call)
    }
  }

  private def dispatchRag(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
    try {
      val input = ujson.read(new String(call.body, java.nio.charset.StandardCharsets.UTF_8))
      val obj = input match {
        case value: Obj if value.obj.keySet == Set("operation", "deadline", "payload") => value
        case _ => return Left(ApiError(400, "INVALID_RPC", "RPC request has an invalid shape."))
      }
      val operation = obj("operation") match {
        case Str(value) if value.matches("[A-Za-z][A-Za-z0-9]{0,63}") => value
        case _ => return Left(ApiError(400, "INVALID_RPC", "RPC operation is invalid."))
      }
      val deadline = obj("deadline") match {
        case Str(value) =>
          val parsed = Instant.parse(value)
          val now = clock.instant()
          if (
            !parsed.isAfter(now) || parsed
              .isAfter(call.deadline) || parsed.isAfter(now.plus(ragBounds.maxDeadline))
          )
            return Left(
              ApiError(400, "INVALID_RPC_DEADLINE", "RPC deadline exceeds the request budget.")
            )
          parsed
        case _ => return Left(ApiError(400, "INVALID_RPC_DEADLINE", "RPC deadline is invalid."))
      }
      val ports = ragPorts match {
        case Some(value) => value; case None => return Left(unavailable)
      }
      ProductionRagRoleAdapters.dispatch(
        role.wireName,
        operation,
        obj("payload"),
        deadline,
        ports,
        ragBounds
      ) match {
        case Left(code) =>
          Left(ApiError(503, safeCode(code), "RPC dependency failed.", retryable = true))
        case Right(value) =>
          if (role == ProductionServiceRole.Verification && operation == "verify") {
            value.objOpt
              .flatMap(_.get("status"))
              .collect { case Str(name) => name }
              .flatMap(name =>
                edu.uic.scholarchain.core.VerificationStatus.values.find(_.toString == name)
              )
              .foreach { status =>
                try
                  telemetry.recordVerification(role, status)
                catch { case NonFatal(_) => () }
              }
          }
          val bytes = value.render().getBytes(java.nio.charset.StandardCharsets.UTF_8)
          if (bytes.length > ragBounds.maxResponseBytes)
            Left(
              ApiError(502, "RPC_RESPONSE_TOO_LARGE", "RPC response exceeded its configured bound.")
            )
          else Right(ProductionHttpResponse(200, bytes))
      }
    } catch {
      case _: ujson.ParseException =>
        Left(ApiError(400, "INVALID_RPC", "RPC request is malformed."))
      case _: java.time.format.DateTimeParseException =>
        Left(ApiError(400, "INVALID_RPC_DEADLINE", "RPC deadline is invalid."))
      case NonFatal(_) =>
        Left(ApiError(503, "RPC_UNAVAILABLE", "RPC dependency is unavailable.", retryable = true))
    }

  private def safeCode(value: String): String =
    if (value != null && value.matches("[a-z][a-z0-9-]{0,63}"))
      value.toUpperCase(java.util.Locale.ROOT).replace('-', '_')
    else "RPC_UNAVAILABLE"

  private val unavailable = ApiError(
    503,
    "ROLE_DEPENDENCY_UNAVAILABLE",
    "Role dependencies are unavailable.",
    retryable = true
  )
}
