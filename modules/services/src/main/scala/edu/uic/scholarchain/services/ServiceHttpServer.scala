package edu.uic.scholarchain.services

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets
import java.time.{Clock, Duration, Instant}
import java.util.UUID
import java.util.concurrent.{
  ArrayBlockingQueue,
  RejectedExecutionException,
  ThreadFactory,
  ThreadPoolExecutor,
  TimeUnit
}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import ujson.*
import upickle.default.{write, writeJs}

/** Thin REST composition over the accepted RAG workflow and injected storage read/state ports. */
final class ServiceHttpApi(
    config: ServiceConfig,
    workflow: RuntimeCollaborationWorkflow,
    audit: RuntimeAuditPort,
    state: ServiceStatePort,
    authenticator: CallerAuthenticator,
    graph: Option[ResearchGraphReadPort],
    graphRunId: String,
    defaultWindow: Option[YearWindow],
    ready: () => Boolean,
    metrics: ServiceMetrics = new ServiceMetrics,
    clock: Clock = Clock.systemUTC(),
    role: String = "all",
    mode: String = "unconfigured",
    cursorSecret: Array[Byte] = GraphCursor.randomKey()
) {
  require(Set("all", "query", "jobs", "evidence", "graph", "explain").contains(role))
  require(Set("unconfigured", "production", "local-fixture").contains(mode))
  private val linkBases = new ServiceLinkBases(role, config)
  private val work =
    new BoundedWorkExecutor(
      config.maxConcurrentWorkflows,
      config.workerQueueCapacity,
      clock = clock
    )
  private val dependencyGuard = new ServiceDependencyGuard(
    failureThreshold = config.breakerFailureThreshold,
    openForMillis = config.breakerOpenMillis.toLong,
    clock = clock
  )
  private val queryService = new QueryApplicationService(
    config,
    workflow,
    audit,
    state,
    work,
    dependencyGuard,
    metrics,
    clock,
    linkBases
  )
  private val readService = new QueryReadService(queryService, linkBases)
  private val graphService = new GraphReadService(
    config,
    graph,
    graphRunId,
    defaultWindow,
    dependencyGuard,
    clock,
    cursorSecret
  )
  private val stopped = new java.util.concurrent.atomic.AtomicBoolean(false)
  private val shutdownComplete = new java.util.concurrent.atomic.AtomicBoolean(false)
  private val serverRef = new java.util.concurrent.atomic.AtomicReference[HttpServer](null)

  private val httpExecutor = new ThreadPoolExecutor(
    math.max(2, config.workerThreads),
    math.max(2, config.workerThreads),
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](config.workerQueueCapacity),
    new ThreadFactory {
      private val ids = new java.util.concurrent.atomic.AtomicLong(0L)
      def newThread(task: Runnable): Thread = {
        val thread = new Thread(task, s"scholarchain-http-${ids.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    },
    new ThreadPoolExecutor.AbortPolicy()
  )

  def handler: HttpHandler = new HttpHandler {
    def handle(exchange: HttpExchange): Unit = {
      val started = System.nanoTime()
      val oversizedHeaders = headerBytes(exchange) > config.maxHeaderBytes
      val traceResult =
        if (oversizedHeaders) Left("headers-too-large")
        else readCorrelationId(exchange, "X-Trace-Id", "trace")
      val requestResult =
        if (oversizedHeaders) Left("headers-too-large")
        else readCorrelationId(exchange, "X-Request-Id", "request")
      val traceId = traceResult.getOrElse("trace-" + UUID.randomUUID().toString)
      val requestId = requestResult.getOrElse("request-" + UUID.randomUUID().toString)
      exchange.getResponseHeaders.add("X-Trace-Id", traceId)
      exchange.getResponseHeaders.add("X-Request-Id", requestId)
      metrics.request()
      try {
        if (oversizedHeaders)
          respondError(
            exchange,
            ApiError(431, "HEADERS_TOO_LARGE", "Request headers exceed the configured limit."),
            traceId
          )
        else if (traceResult.isLeft || requestResult.isLeft)
          respondError(
            exchange,
            ApiError(
              400,
              "INVALID_CORRELATION_ID",
              "Request and trace IDs must be bounded printable identifiers."
            ),
            traceId
          )
        else route(exchange, requestId, traceId)
      } catch {
        case _: java.io.IOException => metrics.timeout()
        case NonFatal(_)            =>
          respondError(
            exchange,
            ApiError(500, "INTERNAL_ERROR", "Request failed.", retryable = false),
            traceId
          )
      } finally {
        val status = exchange.getResponseCode
        val duration = math.max(0L, (System.nanoTime() - started) / 1000000L)
        metrics.setQueueDepth(work.queueDepth)
        metrics.setActiveWorkers(work.activeWorkers)
        if (status < 0) metrics.recordNoResponse(duration) else metrics.record(status, duration)
        java.util.logging.Logger
          .getLogger("edu.uic.scholarchain.services.Api")
          .info(
            s"event=api_request route=${routeLabel(exchange.getRequestMethod, exchange.getRequestURI.getRawPath)} requestId=$requestId traceId=$traceId status=${
                if (status < 0) "unavailable" else status.toString
              } durationMs=$duration"
          )
        try exchange.close()
        catch { case NonFatal(_) => () }
      }
    }
  }

  def start(): Either[String, ApiServerHandle] = {
    if (stopped.get()) return Left("service has already stopped")
    try {
      installHttpLimits(config)
      val server = HttpServer.create(ServiceConfig.bindAddress(config.bindHost, config.port), 0)
      server.setExecutor(httpExecutor)
      server.createContext("/", handler)
      serverRef.set(server)
      server.start()
      Right(new ApiServerHandle(server, () => shutdown()))
    } catch {
      case NonFatal(_) => close(); Left("service listener failed to start")
    }
  }

  def close(): Unit = { shutdown(); () }

  private def shutdown(): Boolean = {
    if (!stopped.compareAndSet(false, true)) return shutdownComplete.get()
    val deadline = clock.instant().plusSeconds(2)
    val server = serverRef.getAndSet(null)
    if (server != null) server.stop(0)
    val queryDone = queryService.close(deadline)
    httpExecutor.shutdownNow()
    val remaining = Duration.between(clock.instant(), deadline).toNanos
    val httpDone = try
      remaining > 0L && httpExecutor.awaitTermination(remaining, TimeUnit.NANOSECONDS)
    catch { case _: InterruptedException => Thread.currentThread().interrupt(); false }
    val complete = queryDone && httpDone
    shutdownComplete.set(complete)
    complete
  }

  private def route(exchange: HttpExchange, requestId: String, traceId: String): Unit = {
    val method = exchange.getRequestMethod
    val path = exchange.getRequestURI.getRawPath
    if (method == "GET" && path == "/healthz")
      return respond(
        exchange,
        200,
        Obj("status" -> "alive", "mode" -> mode, "role" -> role, "traceId" -> traceId)
      )
    if (method == "GET" && path == "/readyz") {
      val workflowCapacityReady =
        (role != "all" && role != "query") || work.hasCapacity
      if (
        config.readinessEnabled && mode != "unconfigured" && linkBases.ready &&
        workflowCapacityReady && ready()
      )
        respond(
          exchange,
          200,
          Obj("status" -> "ready", "mode" -> mode, "role" -> role, "traceId" -> traceId)
        )
      else
        respondError(
          exchange,
          ApiError(503, "NOT_READY", "Service dependencies are not ready.", retryable = true),
          traceId
        )
      return
    }
    if (path.startsWith("/v1/") && !routeAllowed(method, path))
      return respondError(
        exchange,
        ApiError(404, "NOT_FOUND", "Route is not enabled for this service role."),
        traceId
      )
    val requiredScope =
      if (path == "/metrics") "metrics:read"
      else if (method == "POST" && path == "/v1/query") "query:write"
      else if (path.startsWith("/v1/graph/")) "graph:read"
      else "query:read"
    val authHeader = exchange.getRequestHeaders.get("Authorization") match {
      case null                         => None
      case values if values.size() == 1 => Some(values.get(0))
      case _                            =>
        return respondError(
          exchange,
          ApiError(400, "INVALID_AUTH_HEADER", "Authorization header must appear once."),
          traceId
        )
    }
    val caller = authenticator.authenticate(authHeader) match {
      case Left(error) => return respondError(exchange, error, traceId)
      case Right(value) if value.permits(requiredScope) => value
      case Right(_)                                     =>
        return respondError(
          exchange,
          ApiError(403, "FORBIDDEN", "Caller lacks the required permission."),
          traceId
        )
    }
    if (path.startsWith("/v1/") && mode == "unconfigured")
      return respondError(
        exchange,
        ApiError(
          503,
          "SERVICE_UNCONFIGURED",
          "Service dependencies are not configured.",
          retryable = true
        ),
        traceId
      )
    if (!linkBases.ready && linkBases.missingLinksFor(method, path))
      return respondError(
        exchange,
        ApiError(
          503,
          "LINK_CONFIGURATION_UNAVAILABLE",
          "Service link destinations are not configured.",
          retryable = true
        ),
        traceId
      )
    if (method == "GET" && path == "/metrics") {
      metrics.setQueueDepth(work.queueDepth)
      metrics.setActiveWorkers(work.activeWorkers)
      return respondText(
        exchange,
        200,
        metrics.renderPrometheus(dependencyGuard.snapshot),
        "text/plain; version=0.0.4; charset=utf-8"
      )
    }
    if (method == "POST" && path == "/v1/query")
      return submitQuery(exchange, caller, requestId, traceId)
    if (method == "GET" && path.startsWith("/v1/jobs/"))
      return getJob(exchange, caller, path.drop("/v1/jobs/".length), traceId)
    if (method == "GET" && path.startsWith("/v1/queries/") && path.endsWith("/evidence"))
      return getQueryEvidence(exchange, caller, path, traceId)
    if (method == "GET" && path.startsWith("/v1/evidence/"))
      return getEvidence(exchange, caller, path.drop("/v1/evidence/".length), traceId)
    if (method == "GET" && path.startsWith("/v1/explain/"))
      return getExplain(exchange, caller, path.drop("/v1/explain/".length), traceId)
    if (method == "GET" && path.startsWith("/v1/query-results/"))
      return getQueryResult(exchange, caller, path.drop("/v1/query-results/".length), traceId)
    if (method == "GET" && path.startsWith("/v1/graph/"))
      return getGraph(exchange, caller, path, traceId)
    respondError(exchange, ApiError(404, "NOT_FOUND", "Route was not found."), traceId)
  }

  private def submitQuery(
      exchange: HttpExchange,
      caller: Caller,
      requestId: String,
      traceId: String
  ): Unit = {
    val keyValues = exchange.getRequestHeaders.get("Idempotency-Key")
    if (keyValues == null || keyValues.size() != 1)
      return respondError(
        exchange,
        ApiError(400, "IDEMPOTENCY_KEY_REQUIRED", "One Idempotency-Key header is required."),
        traceId
      )
    val key = keyValues.get(0)
    if (!key.matches("[A-Za-z0-9._:-]{1,128}"))
      return respondError(
        exchange,
        ApiError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key has an invalid format."),
        traceId
      )
    val contentTypes = exchange.getRequestHeaders.get("Content-Type")
    if (
      contentTypes == null || contentTypes.size() != 1 || !validJsonContentType(contentTypes.get(0))
    )
      return respondError(
        exchange,
        ApiError(415, "UNSUPPORTED_MEDIA_TYPE", "Content-Type must be application/json."),
        traceId
      )
    if (Option(exchange.getRequestHeaders.getFirst("Transfer-Encoding")).nonEmpty)
      return respondError(
        exchange,
        ApiError(400, "TRANSFER_ENCODING_UNSUPPORTED", "Chunked request bodies are not accepted."),
        traceId
      )
    val lengthValues = exchange.getRequestHeaders.get("Content-Length")
    if (lengthValues == null || lengthValues.size() != 1)
      return respondError(
        exchange,
        ApiError(411, "CONTENT_LENGTH_REQUIRED", "One valid Content-Length is required."),
        traceId
      )
    val rawLength = lengthValues.get(0)
    val length = if (rawLength.matches("[0-9]{1,12}")) rawLength.toLongOption else None
    if (length.isEmpty || length.get < 0L)
      return respondError(
        exchange,
        ApiError(400, "INVALID_CONTENT_LENGTH", "Content-Length is invalid."),
        traceId
      )
    if (length.get > config.maxBodyBytes)
      return respondError(
        exchange,
        ApiError(413, "REQUEST_TOO_LARGE", "Request body exceeds the configured limit."),
        traceId
      )
    val body = readBody(exchange, length.get.toInt) match {
      case Left(error)  => return respondError(exchange, error, traceId)
      case Right(bytes) => bytes
    }
    val query = ApiContract.decodeQuery(body, config.maxBodyBytes) match {
      case Left(error)  => return respondError(exchange, error, traceId)
      case Right(value) => value
    }
    queryService.submit(caller, requestId, traceId, key, query) match {
      case Left(error)  => respondError(exchange, error, traceId)
      case Right(reply) => respond(exchange, reply.status, reply.value)
    }
  }
  private def getJob(
      exchange: HttpExchange,
      caller: Caller,
      jobPath: String,
      traceId: String
  ): Unit = {
    val resultSuffix = "/result"
    val isResult = jobPath.endsWith(resultSuffix)
    val rawId = if (isResult) jobPath.stripSuffix(resultSuffix) else jobPath
    decodePathSegment(rawId) match {
      case Left(error) => respondError(exchange, error, traceId)
      case Right(id)
          if !id.matches(
            "^job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
          ) =>
        respondError(exchange, ApiError(400, "INVALID_JOB_ID", "Job ID is invalid."), traceId)
      case Right(id) if isResult =>
        respondRead(exchange, readService.jobResult(caller, id, traceId), traceId)
      case Right(id) => respondRead(exchange, readService.job(caller, id, traceId), traceId)
    }
  }

  private def getEvidence(
      exchange: HttpExchange,
      caller: Caller,
      rawEvidenceId: String,
      traceId: String
  ): Unit =
    decodePathSegment(rawEvidenceId) match {
      case Left(error)                                   => respondError(exchange, error, traceId)
      case Right(id) if !Identifiers.validEvidenceId(id) =>
        respondError(
          exchange,
          ApiError(400, "INVALID_EVIDENCE_ID", "Evidence ID is invalid."),
          traceId
        )
      case Right(id) => respondRead(exchange, readService.evidence(caller, id, traceId), traceId)
    }

  private def getQueryEvidence(
      exchange: HttpExchange,
      caller: Caller,
      path: String,
      traceId: String
  ): Unit = {
    val rawId = path.stripPrefix("/v1/queries/").stripSuffix("/evidence")
    decodePathSegment(rawId) match {
      case Left(error)                                => respondError(exchange, error, traceId)
      case Right(id) if !Identifiers.validQueryId(id) =>
        respondError(exchange, ApiError(400, "INVALID_QUERY_ID", "Query ID is invalid."), traceId)
      case Right(id) =>
        respondRead(exchange, readService.queryEvidence(caller, id, traceId), traceId)
    }
  }

  private def getExplain(
      exchange: HttpExchange,
      caller: Caller,
      rawQueryId: String,
      traceId: String
  ): Unit =
    decodePathSegment(rawQueryId) match {
      case Left(error)                                => respondError(exchange, error, traceId)
      case Right(id) if !Identifiers.validQueryId(id) =>
        respondError(exchange, ApiError(400, "INVALID_QUERY_ID", "Query ID is invalid."), traceId)
      case Right(id) => respondRead(exchange, readService.explain(caller, id, traceId), traceId)
    }

  private def getQueryResult(
      exchange: HttpExchange,
      caller: Caller,
      rawQueryId: String,
      traceId: String
  ): Unit =
    decodePathSegment(rawQueryId) match {
      case Left(error)                                => respondError(exchange, error, traceId)
      case Right(id) if !Identifiers.validQueryId(id) =>
        respondError(exchange, ApiError(400, "INVALID_QUERY_ID", "Query ID is invalid."), traceId)
      case Right(id) => respondRead(exchange, readService.result(caller, id, traceId), traceId)
    }

  private def getGraph(
      exchange: HttpExchange,
      caller: Caller,
      path: String,
      traceId: String
  ): Unit = {
    val prefix = "/v1/graph/nodes/"
    if (!path.startsWith(prefix))
      return respondError(exchange, ApiError(404, "NOT_FOUND", "Route was not found."), traceId)
    val nodePath = path.stripPrefix(prefix)
    val neighborSuffix = "/neighbors"
    val isNeighbors = nodePath.endsWith(neighborSuffix)
    val rawNodeId = if (isNeighbors) nodePath.stripSuffix(neighborSuffix) else nodePath
    val nodeId = decodePathSegment(rawNodeId) match {
      case Left(error)  => return respondError(exchange, error, traceId)
      case Right(value) => value
    }
    if (!Identifiers.validResearcherId(nodeId) || nodeId.contains("/"))
      return respondError(
        exchange,
        ApiError(400, "INVALID_NODE_ID", "Node ID is invalid."),
        traceId
      )
    val parameters = parseQuery(exchange.getRequestURI.getRawQuery) match {
      case Left(error)   => return respondError(exchange, error, traceId)
      case Right(values) => values
    }
    val result =
      if (isNeighbors) graphService.neighbors(caller, nodeId, parameters, traceId)
      else graphService.node(caller, nodeId, parameters, traceId)
    respondRead(exchange, result, traceId)
  }

  private def respondRead(
      exchange: HttpExchange,
      result: Either[ApiError, Value],
      traceId: String
  ): Unit =
    result match {
      case Right(value) => respond(exchange, 200, value)
      case Left(error)  => respondError(exchange, error, traceId)
    }
  private def parseQuery(raw: String): Either[ApiError, Map[String, String]] = {
    if (raw == null || raw.isEmpty) return Right(Map.empty)
    val rawPairs = raw.split("&", -1)
    val builder = Vector.newBuilder[(String, String)]
    var index = 0
    while (index < rawPairs.length) {
      val pair = rawPairs(index)
      val bits = pair.split("=", 2)
      try {
        val key = URLDecoder.decode(bits(0), StandardCharsets.UTF_8)
        val value = if (bits.length == 2) URLDecoder.decode(bits(1), StandardCharsets.UTF_8) else ""
        builder += (key -> value)
      } catch {
        case NonFatal(_) =>
          return Left(ApiError(400, "INVALID_QUERY_STRING", "Query parameters are malformed."))
      }
      index += 1
    }
    val pairs = builder.result()
    if (pairs.map(_._1).distinct.size != pairs.size)
      Left(ApiError(400, "DUPLICATE_PARAMETER", "Query parameter names must be unique."))
    else Right(pairs.toMap)
  }

  private def decodePathSegment(raw: String): Either[ApiError, String] = try {
    val decoded = URLDecoder.decode(raw.replace("+", "%2B"), StandardCharsets.UTF_8)
    if (
      decoded.isEmpty || decoded.length > 512 || decoded.exists(_.isControl) ||
      decoded.contains("/") || decoded.contains("\\") || decoded.contains("%")
    )
      Left(ApiError(400, "INVALID_PATH_ID", "Resource ID is invalid."))
    else Right(decoded)
  } catch { case NonFatal(_) => Left(ApiError(400, "INVALID_PATH_ID", "Resource ID is invalid.")) }

  private def validJsonContentType(raw: String): Boolean = {
    val parts = raw.split(";", -1).map(_.trim)
    parts.headOption.exists(_.equalsIgnoreCase("application/json")) &&
    parts.drop(1).forall { parameter =>
      val split = parameter.split("=", 2).map(_.trim)
      split.length == 2 && split(0).equalsIgnoreCase("charset") &&
      split(1).stripPrefix("\"").stripSuffix("\"").equalsIgnoreCase("utf-8")
    }
  }

  private def readBody(exchange: HttpExchange, length: Int): Either[ApiError, Array[Byte]] = {
    val bytes = new Array[Byte](length)
    val input = exchange.getRequestBody
    var offset = 0
    while (offset < bytes.length) {
      val count = input.read(bytes, offset, bytes.length - offset)
      if (count < 0)
        return Left(ApiError(400, "TRUNCATED_BODY", "Request body ended before Content-Length."))
      if (count > 0) offset += count
    }
    if (input.read() != -1)
      Left(ApiError(400, "BODY_LENGTH_MISMATCH", "Request body exceeds Content-Length."))
    else Right(bytes)
  }

  private def headerBytes(exchange: HttpExchange): Int =
    exchange.getRequestHeaders.asScala.iterator.map { case (name, values) =>
      values.asScala
        .map(value =>
          name.getBytes(StandardCharsets.UTF_8).length +
            value.getBytes(StandardCharsets.UTF_8).length + 32
        )
        .sum
    }.sum

  private def respondError(exchange: HttpExchange, error: ApiError, traceId: String): Unit = {
    if (error.status == 429) metrics.reject()
    val body = Obj(
      "error" -> error.code,
      "message" -> error.message,
      "traceId" -> traceId,
      "retryable" -> error.retryable
    )
    error.resource.foreach { resource =>
      body("resource") = Obj(
        "queryId" -> resource.queryId,
        "jobId" -> resource.jobId,
        "statusUrl" -> resource.statusUrl
      )
    }
    respond(
      exchange,
      error.status,
      body
    )
  }

  private def respond(exchange: HttpExchange, status: Int, value: Value): Unit =
    respondText(
      exchange,
      status,
      ujson.write(EvidenceProjection.safe(value)),
      "application/json; charset=utf-8"
    )

  private def respondText(
      exchange: HttpExchange,
      status: Int,
      text: String,
      contentType: String
  ): Unit = {
    val rendered = text.getBytes(StandardCharsets.UTF_8)
    val (effectiveStatus, bytes) =
      if (rendered.length <= config.maxResponseBytes) (status, rendered)
      else {
        val traceId =
          Option(exchange.getResponseHeaders.getFirst("X-Trace-Id")).getOrElse("unavailable")
        val safe = ujson.write(
          Obj(
            "error" -> "RESPONSE_TOO_LARGE",
            "message" -> "Response exceeds the configured limit.",
            "traceId" -> traceId,
            "retryable" -> false
          )
        )
        (500, safe.getBytes(StandardCharsets.UTF_8))
      }
    exchange.getResponseHeaders.set(
      "Content-Type",
      if (rendered.length <= config.maxResponseBytes) contentType
      else "application/json; charset=utf-8"
    )
    exchange.getResponseHeaders.set("Cache-Control", "no-store")
    exchange.getResponseHeaders.set("Connection", "close")
    exchange.sendResponseHeaders(effectiveStatus, bytes.length.toLong)
    val output = exchange.getResponseBody
    output.write(bytes)
    output.close()
  }

  private def routeAllowed(method: String, path: String): Boolean = role == "all" || (role match {
    case "query" =>
      method == "POST" && path == "/v1/query" ||
      method == "GET" && path.startsWith("/v1/query-results/")
    case "jobs" =>
      method == "GET" && (path.startsWith("/v1/jobs/") || path.startsWith("/v1/query-results/"))
    case "evidence" =>
      method == "GET" && (path.startsWith("/v1/evidence/") ||
        path.startsWith("/v1/queries/") && path.endsWith("/evidence"))
    case "graph"   => method == "GET" && path.startsWith("/v1/graph/")
    case "explain" => method == "GET" && path.startsWith("/v1/explain/")
    case _         => false
  })

  private def routeLabel(method: String, path: String): String =
    if (method == "GET" && path == "/healthz") "health"
    else if (method == "GET" && path == "/readyz") "readiness"
    else if (method == "GET" && path == "/metrics") "metrics"
    else if (path == "/v1/query") "query"
    else if (path.startsWith("/v1/jobs/")) "jobs"
    else if (path.startsWith("/v1/evidence/") || path.startsWith("/v1/queries/")) "evidence"
    else if (path.startsWith("/v1/graph/")) "graph"
    else if (path.startsWith("/v1/explain/")) "explain"
    else if (path.startsWith("/v1/query-results/")) "query-result"
    else "other"

  private def readCorrelationId(
      exchange: HttpExchange,
      header: String,
      prefix: String
  ): Either[String, String] = {
    val values = exchange.getRequestHeaders.get(header)
    if (values == null || values.isEmpty) Right(prefix + "-" + UUID.randomUUID().toString)
    else if (
      values.size() == 1 && values.get(0).matches("[A-Za-z0-9._:-]{1,128}") &&
      !configuredCredentialMatch(values.get(0)) &&
      !correlationContainsPresentedCredential(exchange, values.get(0))
    )
      Right(values.get(0))
    else Left("invalid")
  }

  private def configuredCredentialMatch(candidate: String): Boolean =
    try authenticator.containsConfiguredCredential(candidate)
    catch { case NonFatal(_) => true }

  /** Scans only presented credential headers. The header-size cap is checked before this method. */
  private def correlationContainsPresentedCredential(
      exchange: HttpExchange,
      correlationId: String
  ): Boolean = {
    def matches(value: String): Boolean = containsCredential(correlationId, value)
    def authHeaderMatches(name: String): Boolean =
      Option(exchange.getRequestHeaders.get(name)).exists(_.asScala.exists { raw =>
        val value = Option(raw).getOrElse("").trim
        if (matches(value)) true
        else {
          val separator = value.indexWhere(_.isWhitespace)
          separator >= 0 && matches(value.substring(separator + 1).trim)
        }
      })
    def cookieHeaderMatches: Boolean =
      Option(exchange.getRequestHeaders.get("Cookie")).exists(_.asScala.exists { raw =>
        val value = Option(raw).getOrElse("")
        if (matches(value)) true
        else {
          var start = 0
          var found = false
          while (start < value.length && !found) {
            val separator = value.indexOf(';', start)
            val end = if (separator < 0) value.length else separator
            val equals = value.indexOf('=', start)
            if (equals >= 0 && equals < end)
              found = matches(value.substring(equals + 1, end))
            start = if (separator < 0) value.length else separator + 1
          }
          found
        }
      })

    authHeaderMatches("Authorization") || authHeaderMatches("Proxy-Authorization") ||
    cookieHeaderMatches
  }

  private def containsCredential(correlationId: String, presented: String): Boolean = {
    val credential = Option(presented).getOrElse("").trim.stripPrefix("\"").stripSuffix("\"")
    credential.nonEmpty &&
    (if (credential.length >= 32) correlationId.contains(credential)
     else correlationId == credential)
  }

  private def installHttpLimits(config: ServiceConfig): Unit =
    ServiceHttpServerProperties.synchronized {
      val timeoutSeconds = math.max(1, (config.requestDeadlineMillis + 999) / 1000)
      val values = Map(
        "sun.net.httpserver.maxReqTime" -> timeoutSeconds.toString,
        "sun.net.httpserver.maxRspTime" -> timeoutSeconds.toString,
        "sun.net.httpserver.maxReqHeaderSize" -> config.maxHeaderBytes.toString,
        "sun.net.httpserver.maxReqHeaders" -> "64",
        "jdk.httpserver.maxConnections" -> (config.workerThreads + config.workerQueueCapacity + 16).toString,
        "sun.net.httpserver.maxIdleConnections" -> "0",
        "sun.net.httpserver.timerMillis" -> "100"
      )
      values.foreach { case (key, value) =>
        Option(System.getProperty(key)) match {
          case None                                => System.setProperty(key, value)
          case Some(existing) if existing == value => ()
          case Some(_)                             =>
            throw new IllegalStateException("incompatible HTTP server limits already initialized")
        }
      }
    }
}

private object ServiceHttpServerProperties

final class ApiServerHandle private[services] (server: HttpServer, shutdown: () => Boolean)
    extends AutoCloseable {
  @volatile private var stoppedCleanly = false
  def address: InetSocketAddress = server.getAddress
  def terminationComplete: Boolean = stoppedCleanly
  def close(): Unit = { stoppedCleanly = shutdown() }
}
