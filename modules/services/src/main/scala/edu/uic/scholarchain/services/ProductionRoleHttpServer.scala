package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.{AnswerDisposition, RuntimeTokenUsage, VerificationStatus}
import edu.uic.scholarchain.storage.{
  DurableQueueAttributes,
  StorageHttpOutcome,
  StorageHttpOperation,
  StorageTransportObservation,
  StorageTransportTelemetrySink
}
import com.sun.net.httpserver.{
  HttpExchange,
  HttpHandler,
  HttpServer,
  HttpsConfigurator,
  HttpsServer
}
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant}
import javax.net.ssl.SSLContext
import java.util.UUID
import java.util.concurrent.{
  ArrayBlockingQueue,
  ExecutionException,
  RejectedExecutionException,
  ThreadFactory,
  ThreadPoolExecutor,
  TimeUnit,
  TimeoutException
}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import ujson.*
import upickle.default.write

enum ProductionOperation(val label: String) {
  case Liveness extends ProductionOperation("liveness")
  case Readiness extends ProductionOperation("readiness")
  case Metrics extends ProductionOperation("metrics")
  case QuerySubmit extends ProductionOperation("query_submit")
  case JobRead extends ProductionOperation("job_read")
  case JobResultRead extends ProductionOperation("job_result_read")
  case EvidenceRead extends ProductionOperation("evidence_read")
  case QueryResultRead extends ProductionOperation("query_result_read")
  case QueryEvidenceRead extends ProductionOperation("query_evidence_read")
  case Explain extends ProductionOperation("explain")
  case GraphNodeRead extends ProductionOperation("graph_node_read")
  case GraphNeighborsRead extends ProductionOperation("graph_neighbors_read")
  case GraphRpc extends ProductionOperation("graph_rpc")
  case VectorRpc extends ProductionOperation("vector_rpc")
  case RankingRpc extends ProductionOperation("ranking_rpc")
  case SynthesisRpc extends ProductionOperation("synthesis_rpc")
  case VerificationRpc extends ProductionOperation("verification_rpc")
  case WorkerRpc extends ProductionOperation("worker_rpc")
  case PlannerModel extends ProductionOperation("planner_model")
  case SynthesisModel extends ProductionOperation("synthesis_model")
  case OtherModel extends ProductionOperation("other_model")
  case Invalid extends ProductionOperation("invalid")
}

enum ProductionWorkerOutcome(val label: String) {
  case Succeeded extends ProductionWorkerOutcome("succeeded")
  case Failed extends ProductionWorkerOutcome("failed")
  case Uncertain extends ProductionWorkerOutcome("uncertain")
  case Cancelled extends ProductionWorkerOutcome("cancelled")
}

final case class ProductionHttpResponse(
    status: Int,
    body: Array[Byte],
    contentType: String = "application/json"
) {
  require(status >= 200 && status <= 599 && body != null && contentType == "application/json")
}

/** No user bearer is forwarded. Resource handlers must verify stored job/evidence ownership against
  * effectivePrincipal.
  */
final case class ProductionHttpCall(
    role: ProductionServiceRole,
    operation: ProductionOperation,
    method: String,
    path: String,
    body: Array[Byte],
    caller: Caller,
    effectivePrincipal: String,
    traceId: String,
    requestId: String,
    idempotencyKey: Option[String],
    deadline: Instant,
    queryParameters: Map[String, String] = Map.empty
)

trait ProductionRoleApplicationHandler {
  def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse]
}
trait ProductionDependencyReadiness { def isReady(): Boolean }

final case class ProductionHttpLimits(
    maxBodyBytes: Int = 64 * 1024,
    maxHeaderBytes: Int = 16 * 1024,
    requestDeadlineMillis: Int = 15000,
    workerThreads: Int = 8,
    workerQueueCapacity: Int = 64,
    shutdownDrainMillis: Int = 5000
) {
  require(maxBodyBytes >= 1024 && maxBodyBytes <= 1024 * 1024)
  require(maxHeaderBytes >= 1024 && maxHeaderBytes <= 64 * 1024)
  require(requestDeadlineMillis >= 100 && requestDeadlineMillis <= 120000)
  require(workerThreads >= 1 && workerThreads <= 128)
  require(workerQueueCapacity >= 1 && workerQueueCapacity <= 1024)
  require(shutdownDrainMillis >= 0 && shutdownDrainMillis <= 120000)
}

/** Unfinished work is explicitly uncertain: no durable success or cancellation is inferred. */
final case class ProductionDrainResult(
    drained: Boolean,
    uncertainWork: Int,
    interrupted: Boolean,
    executorTerminationUncertain: Boolean = false
)

final case class ProductionTelemetryEvent(
    role: ProductionServiceRole,
    operation: ProductionOperation,
    statusClass: String,
    latencyMillis: Long,
    requestBytes: Long,
    responseBytes: Long,
    retryCount: Int = 0,
    evidenceBytes: Long = 0L,
    verificationCount: Int = 0,
    tokenUsage: Option[RuntimeTokenUsage] = None,
    verificationStatuses: Map[VerificationStatus, Int] = Map.empty,
    answerDisposition: Option[AnswerDisposition] = None,
    workerOutcome: Option[ProductionWorkerOutcome] = None
)
trait ProductionTelemetrySink {
  def record(event: ProductionTelemetryEvent): Unit
  def recordVerification(role: ProductionServiceRole, status: VerificationStatus): Unit = ()
  def recordModelAttempt(
      operation: ProductionOperation,
      modelId: String,
      statusClass: String,
      latencyMillis: Long,
      retryCount: Int,
      tokenUsage: Option[RuntimeTokenUsage]
  ): Unit = ()
}

final case class ProductionTelemetryAggregate(
    requestCount: Long,
    latencyMillis: Long,
    requestBytes: Long,
    responseBytes: Long,
    retryCount: Long,
    evidenceBytes: Long,
    verificationCount: Long,
    knownTokenUsageEvents: Long = 0L,
    unknownTokenUsageEvents: Long = 0L,
    inputTokens: Long = 0L,
    outputTokens: Long = 0L,
    verifiedClaims: Long = 0L,
    partiallySupportedClaims: Long = 0L,
    unsupportedClaims: Long = 0L,
    conflictingClaims: Long = 0L,
    answered: Long = 0L,
    abstained: Long = 0L,
    clarificationRequired: Long = 0L,
    workerSucceeded: Long = 0L,
    workerFailed: Long = 0L,
    workerUncertain: Long = 0L,
    workerCancelled: Long = 0L
)

/** In-memory finite-cardinality counters. No request, identity, trace or body values are labels. */
final class BoundedProductionTelemetry(
    configuredModelIds: Set[String] = Set.empty,
    semanticChunkMetricsEnabled: Boolean = false
) extends ProductionTelemetrySink
    with StorageTransportTelemetrySink {
  private val counts = new java.util.concurrent.ConcurrentHashMap[
    (ProductionServiceRole, ProductionOperation, String),
    AtomicLong
  ]()
  private val totals = new java.util.concurrent.ConcurrentHashMap[
    (ProductionServiceRole, ProductionOperation, String),
    java.util.concurrent.atomic.AtomicReference[ProductionTelemetryAggregate]
  ]()
  private val latencyBuckets = new java.util.concurrent.ConcurrentHashMap[
    (ProductionServiceRole, ProductionOperation, String, String),
    AtomicLong
  ]()
  private val maxKeys = ProductionServiceRole.all.size * ProductionOperation.values.length * 5
  private val MaxAggregate = 1000000000000L
  private val modelAllowlist = configuredModelIds.toVector
    .filter(id => id != null && id.length <= 140 && id.matches("[A-Za-z0-9._:/-]{1,140}"))
    .sorted
    .take(32)
    .toSet
  private final case class StorageAggregate(
      count: Long,
      elapsedMillis: Long,
      requestBytes: Long,
      responseBytes: Long
  )
  private val modelTotals = new java.util.concurrent.ConcurrentHashMap[
    (ProductionOperation, String, String),
    java.util.concurrent.atomic.AtomicReference[ProductionTelemetryAggregate]
  ]()
  private val storageTotals = new java.util.concurrent.ConcurrentHashMap[
    (StorageHttpOperation, StorageHttpOutcome),
    java.util.concurrent.atomic.AtomicReference[StorageAggregate]
  ]()
  private val verificationTotals = new java.util.concurrent.ConcurrentHashMap[
    (ProductionServiceRole, VerificationStatus),
    AtomicLong
  ]()
  private val queueDepth =
    new java.util.concurrent.atomic.AtomicReference[Option[(Long, Long, Long)]](None)
  private val semanticChunkActive = new AtomicLong(0L)
  private val semanticChunkDeliveries = new AtomicLong(0L)
  private val semanticChunkAttempts = new AtomicLong(0L)
  private val semanticChunkRetries = new AtomicLong(0L)
  private val semanticChunkCompleted = new AtomicLong(0L)
  private val semanticChunkSkips = new AtomicLong(0L)
  private val semanticChunkPoison = new AtomicLong(0L)
  private def addSemantic(counter: AtomicLong, amount: Long = 1L): Unit =
    counter.updateAndGet(value => bounded(value + amount))
  private[services] def semanticChunkStarted(): Unit = {
    addSemantic(semanticChunkActive); addSemantic(semanticChunkDeliveries)
  }
  private[services] def semanticChunkFinished(): Unit = addSemantic(semanticChunkActive, -1L)
  private[services] def semanticChunkAttempted(attempts: Int, retries: Int): Unit = {
    addSemantic(semanticChunkAttempts, attempts.toLong)
    addSemantic(semanticChunkRetries, retries.toLong)
  }
  private[services] def semanticChunkSucceeded(skipped: Boolean): Unit = addSemantic(
    if (skipped) semanticChunkSkips else semanticChunkCompleted
  )
  private[services] def semanticChunkPoisoned(count: Int = 1): Unit =
    addSemantic(semanticChunkPoison, count.toLong)
  private[services] def semanticChunkMetrics: Vector[String] = if (!semanticChunkMetricsEnabled)
    Vector.empty
  else
    Vector(
      s"scholarchain_semantic_chunk_active_workers ${semanticChunkActive.get()}",
      s"scholarchain_semantic_chunk_deliveries_total ${semanticChunkDeliveries.get()}",
      s"scholarchain_semantic_chunk_ingestion_attempts_total ${semanticChunkAttempts.get()}",
      s"scholarchain_semantic_chunk_retries_total ${semanticChunkRetries.get()}",
      s"scholarchain_semantic_chunk_completed_total ${semanticChunkCompleted.get()}",
      s"scholarchain_semantic_chunk_idempotent_skips_total ${semanticChunkSkips.get()}",
      s"scholarchain_mixed_queue_poison_total ${semanticChunkPoison.get()}",
      "scholarchain_semantic_chunk_quality_unknown 1"
    )
  private def bounded(value: Long): Long = value.max(0L).min(MaxAggregate)
  // “Known” means both provider-reported directions are present; partial usage stays unknown.
  private def hasCompleteTokenUsage(usage: Option[RuntimeTokenUsage]): Boolean =
    usage.exists(u => u.inputTokens.isDefined && u.outputTokens.isDefined)
  override def record(event: ProductionTelemetryEvent): Unit = {
    val status =
      if (Set("2xx", "4xx", "5xx", "timeout", "rejected").contains(event.statusClass))
        event.statusClass
      else "5xx"
    val key = (event.role, event.operation, status)
    if (counts.containsKey(key) || counts.size() < maxKeys) {
      counts.computeIfAbsent(key, _ => new AtomicLong(0L)).updateAndGet(v => bounded(v + 1L))
      val addition = ProductionTelemetryAggregate(
        1L,
        bounded(event.latencyMillis),
        bounded(event.requestBytes),
        bounded(event.responseBytes),
        bounded(event.retryCount.toLong),
        bounded(event.evidenceBytes),
        bounded(event.verificationCount.toLong),
        if (hasCompleteTokenUsage(event.tokenUsage)) 1L else 0L,
        if (hasCompleteTokenUsage(event.tokenUsage)) 0L else 1L,
        bounded(event.tokenUsage.flatMap(_.inputTokens).getOrElse(0L)),
        bounded(event.tokenUsage.flatMap(_.outputTokens).getOrElse(0L)),
        bounded(event.verificationStatuses.getOrElse(VerificationStatus.Verified, 0).toLong),
        bounded(
          event.verificationStatuses.getOrElse(VerificationStatus.PartiallySupported, 0).toLong
        ),
        bounded(event.verificationStatuses.getOrElse(VerificationStatus.Unsupported, 0).toLong),
        bounded(event.verificationStatuses.getOrElse(VerificationStatus.Conflicting, 0).toLong),
        if (event.answerDisposition.contains(AnswerDisposition.Answered)) 1L else 0L,
        if (event.answerDisposition.contains(AnswerDisposition.Abstained)) 1L else 0L,
        if (event.answerDisposition.contains(AnswerDisposition.ClarificationRequired)) 1L else 0L,
        if (event.workerOutcome.contains(ProductionWorkerOutcome.Succeeded)) 1L else 0L,
        if (event.workerOutcome.contains(ProductionWorkerOutcome.Failed)) 1L else 0L,
        if (event.workerOutcome.contains(ProductionWorkerOutcome.Uncertain)) 1L else 0L,
        if (event.workerOutcome.contains(ProductionWorkerOutcome.Cancelled)) 1L else 0L
      )
      val bucketBounds = Vector(10L, 50L, 100L, 500L, 1000L, 5000L)
      val firstBucket = bucketBounds.indexWhere(bounded(event.latencyMillis) <= _) match {
        case -1 => bucketBounds.size
        case n  => n
      }
      (firstBucket until bucketBounds.size)
        .map(i => bucketBounds(i).toString)
        .appended("+Inf")
        .foreach { bucket =>
          val latencyKey = (event.role, event.operation, status, bucket)
          if (latencyBuckets.containsKey(latencyKey) || latencyBuckets.size() < maxKeys * 7)
            latencyBuckets
              .computeIfAbsent(latencyKey, _ => new AtomicLong(0L))
              .updateAndGet(v => bounded(v + 1L))
        }
      val total = totals.computeIfAbsent(
        key,
        _ =>
          new java.util.concurrent.atomic.AtomicReference(
            ProductionTelemetryAggregate(0L, 0L, 0L, 0L, 0L, 0L, 0L)
          )
      )
      total.updateAndGet(current =>
        ProductionTelemetryAggregate(
          bounded(current.requestCount + addition.requestCount),
          bounded(current.latencyMillis + addition.latencyMillis),
          bounded(current.requestBytes + addition.requestBytes),
          bounded(current.responseBytes + addition.responseBytes),
          bounded(current.retryCount + addition.retryCount),
          bounded(current.evidenceBytes + addition.evidenceBytes),
          bounded(current.verificationCount + addition.verificationCount),
          bounded(current.knownTokenUsageEvents + addition.knownTokenUsageEvents),
          bounded(current.unknownTokenUsageEvents + addition.unknownTokenUsageEvents),
          bounded(current.inputTokens + addition.inputTokens),
          bounded(current.outputTokens + addition.outputTokens),
          bounded(current.verifiedClaims + addition.verifiedClaims),
          bounded(current.partiallySupportedClaims + addition.partiallySupportedClaims),
          bounded(current.unsupportedClaims + addition.unsupportedClaims),
          bounded(current.conflictingClaims + addition.conflictingClaims),
          bounded(current.answered + addition.answered),
          bounded(current.abstained + addition.abstained),
          bounded(current.clarificationRequired + addition.clarificationRequired),
          bounded(current.workerSucceeded + addition.workerSucceeded),
          bounded(current.workerFailed + addition.workerFailed),
          bounded(current.workerUncertain + addition.workerUncertain),
          bounded(current.workerCancelled + addition.workerCancelled)
        )
      )
    }
  }
  def snapshot: Map[(ProductionServiceRole, ProductionOperation, String), Long] =
    counts.asScala.iterator.map { case (key, value) => key -> value.get() }.toMap
  def aggregates
      : Map[(ProductionServiceRole, ProductionOperation, String), ProductionTelemetryAggregate] =
    totals.asScala.iterator.map { case (key, value) => key -> value.get() }.toMap
  def latencySnapshot: Map[(ProductionServiceRole, ProductionOperation, String, String), Long] =
    latencyBuckets.asScala.iterator.map { case (key, value) => key -> value.get() }.toMap

  override def record(observation: StorageTransportObservation): Unit = {
    val key = (observation.operation, observation.outcome)
    val total = storageTotals.computeIfAbsent(
      key,
      _ => new java.util.concurrent.atomic.AtomicReference(StorageAggregate(0L, 0L, 0L, 0L))
    )
    total.updateAndGet { current =>
      StorageAggregate(
        bounded(current.count + 1L),
        bounded(current.elapsedMillis + bounded(observation.elapsedMillis.max(0L))),
        bounded(current.requestBytes + bounded(observation.requestBytes.max(0L))),
        bounded(current.responseBytes + bounded(observation.responseBytes.max(0L)))
      )
    }
  }

  override def recordVerification(role: ProductionServiceRole, status: VerificationStatus): Unit = {
    val key = (role, status)
    verificationTotals
      .computeIfAbsent(key, _ => new AtomicLong(0L))
      .updateAndGet(value => bounded(value + 1L))
  }

  override def recordModelAttempt(
      operation: ProductionOperation,
      modelId: String,
      statusClass: String,
      latencyMillis: Long,
      retryCount: Int,
      tokenUsage: Option[RuntimeTokenUsage]
  ): Unit = {
    if (
      !Set(
        ProductionOperation.PlannerModel,
        ProductionOperation.SynthesisModel,
        ProductionOperation.OtherModel
      ).contains(operation)
    ) return
    val status =
      if (Set("2xx", "4xx", "5xx", "timeout", "rejected").contains(statusClass)) statusClass
      else "5xx"
    val modelLabel = Option(modelId).filter(modelAllowlist.contains).getOrElse("unknown")
    val key = (operation, modelLabel, status)
    val total = modelTotals.computeIfAbsent(
      key,
      _ =>
        new java.util.concurrent.atomic.AtomicReference(
          ProductionTelemetryAggregate(0L, 0L, 0L, 0L, 0L, 0L, 0L)
        )
    )
    val knownUsage = hasCompleteTokenUsage(tokenUsage)
    val unknownUsage = !knownUsage
    total.updateAndGet { current =>
      ProductionTelemetryAggregate(
        bounded(current.requestCount + 1L),
        bounded(current.latencyMillis + bounded(latencyMillis)),
        current.requestBytes,
        current.responseBytes,
        bounded(current.retryCount + retryCount.max(0).min(1).toLong),
        current.evidenceBytes,
        current.verificationCount,
        bounded(current.knownTokenUsageEvents + (if (knownUsage) 1L else 0L)),
        bounded(current.unknownTokenUsageEvents + (if (unknownUsage) 1L else 0L)),
        bounded(current.inputTokens + bounded(tokenUsage.flatMap(_.inputTokens).getOrElse(0L))),
        bounded(current.outputTokens + bounded(tokenUsage.flatMap(_.outputTokens).getOrElse(0L)))
      )
    }
  }

  def verificationSnapshot: Map[(ProductionServiceRole, VerificationStatus), Long] =
    verificationTotals.asScala.iterator.map { case (key, value) => key -> value.get() }.toMap

  def recordQueueAttributes(attributes: DurableQueueAttributes): Unit =
    queueDepth.set(
      Some(
        (
          bounded(attributes.visible.max(0L)),
          bounded(attributes.inFlight.max(0L)),
          bounded(attributes.delayed.max(0L))
        )
      )
    )

  def queueDepthSnapshot: Option[(Long, Long, Long)] = queueDepth.get()

  def storageSnapshot: Map[(StorageHttpOperation, StorageHttpOutcome), (Long, Long, Long, Long)] =
    storageTotals.asScala.iterator.map { case (key, value) =>
      val v = value.get()
      key -> ((v.count, v.elapsedMillis, v.requestBytes, v.responseBytes))
    }.toMap

  def modelSnapshot: Map[(ProductionOperation, String, String), ProductionTelemetryAggregate] =
    modelTotals.asScala.iterator.map { case (key, value) => key -> value.get() }.toMap
}

/** HTTP/auth/readiness boundary for one production role. Business behavior is injected. */
final class ProductionRoleHttpServer(
    config: ProductionServiceConfig,
    credentials: OpaqueBearerCredentials,
    application: ProductionRoleApplicationHandler,
    readiness: ProductionDependencyReadiness,
    telemetry: ProductionTelemetrySink,
    limits: ProductionHttpLimits = ProductionHttpLimits(),
    tlsContext: Option[SSLContext] = None,
    runtimeSecretGuard: RuntimeSecretReflectionGuard = RuntimeSecretReflectionGuard.empty,
    beginDrain: () => Unit = () => (),
    awaitExternalDrain: Long => Int = _ => 0,
    responseBodyWriter: (java.io.OutputStream, Array[Byte]) => Unit = (stream, bytes) =>
      stream.write(bytes)
) extends AutoCloseable {
  private val MaxBodyBytes = limits.maxBodyBytes
  private val MaxHeaderBytes = limits.maxHeaderBytes
  private val DeadlineMillis = limits.requestDeadlineMillis.toLong
  private val running = new AtomicBoolean(false)
  private val closing = new AtomicBoolean(false)
  private val admissionLock = new Object
  private val closeCompleted = new java.util.concurrent.CountDownLatch(1)
  private var admittedApplicationWork = 0
  private final class RequestWorkTicket {
    private var workerDone = false
    private var responseDone = false
    private var completed = false
    def workerFinished(): Unit = finishPart(worker = true)
    def responseFinished(): Unit = finishPart(worker = false)
    private def finishPart(worker: Boolean): Unit = {
      val release = synchronized {
        if (worker) workerDone = true else responseDone = true
        if (!completed && workerDone && responseDone) { completed = true; true }
        else false
      }
      if (release) completeApplicationWork()
    }
  }
  @volatile private var lastDrainResult = ProductionDrainResult(true, 0, false)
  def drainResult: ProductionDrainResult = lastDrainResult
  def isDraining: Boolean = closing.get()
  private val nextThread = new AtomicLong(0L)
  private def threadFactory(prefix: String): ThreadFactory = (task: Runnable) => {
    val thread =
      new Thread(task, "scholarchain-production-" + prefix + "-" + nextThread.incrementAndGet())
    thread.setDaemon(true)
    thread
  }
  private val httpExecutor = new ThreadPoolExecutor(
    limits.workerThreads,
    limits.workerThreads,
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](limits.workerQueueCapacity),
    threadFactory("http"),
    new ThreadPoolExecutor.AbortPolicy()
  )
  private val appExecutor = new ThreadPoolExecutor(
    limits.workerThreads,
    limits.workerThreads,
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](limits.workerQueueCapacity),
    threadFactory("app"),
    new ThreadPoolExecutor.AbortPolicy()
  )
  require(
    ServiceConfig.isLoopback(config.bindHost) || tlsContext.nonEmpty,
    "non-loopback production listeners require TLS"
  )
  private val server: HttpServer = tlsContext match {
    case Some(context) =>
      val https = HttpsServer.create(
        new InetSocketAddress(config.bindHost, config.port),
        limits.workerQueueCapacity
      )
      https.setHttpsConfigurator(new HttpsConfigurator(context))
      https
    case None =>
      HttpServer.create(
        new InetSocketAddress(config.bindHost, config.port),
        limits.workerQueueCapacity
      )
  }
  server.createContext(
    "/",
    new HttpHandler { override def handle(exchange: HttpExchange): Unit = serve(exchange) }
  )
  server.setExecutor(httpExecutor)

  def address: InetSocketAddress = server.getAddress
  def start(): Unit = {
    if (!running.compareAndSet(false, true)) throw IllegalStateException("server already started")
    server.start()
  }

  private def serve(exchange: HttpExchange): Unit = {
    var workTicket: RequestWorkTicket = null
    val startNanos = System.nanoTime()
    val deadline = Instant.now().plusMillis(DeadlineMillis)
    val trace =
      safeCorrelation(exchange, "X-Trace-Id").getOrElse("trace-" + UUID.randomUUID().toString)
    val requestId =
      safeCorrelation(exchange, "X-Request-Id").getOrElse("request-" + UUID.randomUUID().toString)
    exchange.getResponseHeaders.set("X-Trace-Id", trace)
    exchange.getResponseHeaders.set("X-Request-Id", requestId)
    var operation = ProductionOperation.Invalid
    var requestBytes = 0L
    var responseBytes = 0L
    var statusClass = "5xx"
    var requestBodyConsumed = false
    def closeConnectionForUnreadRequestBody(): Unit =
      if (!requestBodyConsumed) exchange.getResponseHeaders.set("Connection", "close")
    try {
      if (headerBytes(exchange) > MaxHeaderBytes)
        throw RequestFailure(
          ApiError(431, "HEADERS_TOO_LARGE", "Request headers exceed the configured limit.")
        )
      val headers = exchange.getRequestHeaders
      if (
        Vector("X-Owner-Id", "X-Caller-Id", "X-Principal-Id", "X-Original-Principal")
          .exists(headers.containsKey)
      )
        throw RequestFailure(
          ApiError(
            400,
            "INVALID_DELEGATION",
            "Owner identity must come from the authenticated principal."
          )
        )
      if (
        Option(headers.get("Authorization")).exists(_.size() != 1) ||
        Option(headers.get("X-Delegated-Principal")).exists(_.size() != 1) ||
        Option(headers.get("Idempotency-Key")).exists(_.size() != 1)
      )
        throw RequestFailure(
          ApiError(400, "DUPLICATE_HEADER", "Security headers must occur at most once.")
        )
      val requestPath = exchange.getRequestURI.getRawPath
      if (exchange.getRequestURI.getRawQuery != null && !requestPath.startsWith("/v1/graph/nodes/"))
        throw RequestFailure(
          ApiError(
            400,
            "INVALID_REQUEST",
            "Query parameters are not accepted on this service route."
          )
        )
      val route = resolve(exchange.getRequestMethod, exchange.getRequestURI.getRawPath)
        .fold(error => throw RequestFailure(error), identity)
      operation = route.operation
      if (
        closing.get() &&
        !Set(
          ProductionOperation.Liveness,
          ProductionOperation.Readiness,
          ProductionOperation.Metrics
        ).contains(operation)
      )
        throw RequestFailure(
          ApiError(503, "SERVICE_DRAINING", "Service is draining.", retryable = true)
        )
      if (headers.containsKey("X-Delegated-Principal") && !route.internal)
        throw RequestFailure(
          ApiError(403, "FORBIDDEN", "Delegated identity is not permitted on this route.")
        )
      val caller = route.scope match {
        case None        => Caller("health-probe", Set.empty)
        case Some(scope) =>
          val authenticated = credentials
            .authenticate(Option(exchange.getRequestHeaders.getFirst("Authorization")))
            .fold(error => throw RequestFailure(error), identity)
          if (!authenticated.permits(scope))
            throw RequestFailure(
              ApiError(403, "FORBIDDEN", "The authenticated principal lacks the required scope.")
            )
          authenticated
      }
      if (route.operation == ProductionOperation.Liveness) {
        val body = """{"status":"alive"}""".getBytes(StandardCharsets.UTF_8)
        responseBytes = body.length; statusClass = "2xx";
        send(exchange, 200, body, "application/json")
        return
      }
      if (route.operation == ProductionOperation.Readiness) {
        val ready = !closing.get() && readinessWithinDeadline(deadline)
        val body = (if (ready) """{"status":"ready"}""" else """{"status":"not_ready"}""").getBytes(
          StandardCharsets.UTF_8
        )
        responseBytes = body.length; statusClass = if (ready) "2xx" else "5xx"
        send(exchange, if (ready) 200 else 503, body, "application/json")
        return
      }
      if (route.operation == ProductionOperation.Metrics) {
        val metricsText = telemetry match {
          case bounded: BoundedProductionTelemetry =>
            val aggregates = bounded.aggregates.toVector.sortBy { case ((role, op, status), _) =>
              (role.wireName, op.label, status)
            }
            val counters = aggregates.map { case ((role, op, status), value) =>
              val labels = s"role=\"${role.wireName}\",operation=\"${op.label}\",status=\"$status\""
              Vector(
                s"scholarchain_http_requests_total{$labels} ${value.requestCount}",
                s"scholarchain_http_latency_milliseconds_sum{$labels} ${value.latencyMillis}",
                s"scholarchain_http_request_bytes_total{$labels} ${value.requestBytes}",
                s"scholarchain_http_response_bytes_total{$labels} ${value.responseBytes}",
                s"scholarchain_http_retries_total{$labels} ${value.retryCount}",
                s"scholarchain_evidence_bytes_total{$labels} ${value.evidenceBytes}",
                s"scholarchain_verification_claims_total{role=\"${role.wireName}\",operation=\"${op.label}\",http_status=\"$status\",verification_status=\"verified\"} ${value.verifiedClaims}",
                s"scholarchain_verification_claims_total{role=\"${role.wireName}\",operation=\"${op.label}\",http_status=\"$status\",verification_status=\"partially_supported\"} ${value.partiallySupportedClaims}",
                s"scholarchain_verification_claims_total{role=\"${role.wireName}\",operation=\"${op.label}\",http_status=\"$status\",verification_status=\"unsupported\"} ${value.unsupportedClaims}",
                s"scholarchain_verification_claims_total{role=\"${role.wireName}\",operation=\"${op.label}\",http_status=\"$status\",verification_status=\"conflicting\"} ${value.conflictingClaims}",
                s"scholarchain_answers_total{$labels,disposition=\"answered\"} ${value.answered}",
                s"scholarchain_answers_total{$labels,disposition=\"abstained\"} ${value.abstained}",
                s"scholarchain_answers_total{$labels,disposition=\"clarification_required\"} ${value.clarificationRequired}",
                s"scholarchain_llm_token_usage_events_total{$labels,known=\"true\"} ${value.knownTokenUsageEvents}",
                s"scholarchain_llm_token_usage_events_total{$labels,known=\"false\"} ${value.unknownTokenUsageEvents}",
                s"scholarchain_llm_input_tokens_total{$labels} ${value.inputTokens}",
                s"scholarchain_llm_output_tokens_total{$labels} ${value.outputTokens}",
                s"scholarchain_worker_outcomes_total{$labels,outcome=\"succeeded\"} ${value.workerSucceeded}",
                s"scholarchain_worker_outcomes_total{$labels,outcome=\"failed\"} ${value.workerFailed}",
                s"scholarchain_worker_outcomes_total{$labels,outcome=\"uncertain\"} ${value.workerUncertain}",
                s"scholarchain_worker_outcomes_total{$labels,outcome=\"cancelled\"} ${value.workerCancelled}"
              ).mkString("\n")
            }
            val latency = bounded.latencySnapshot.toVector
              .sortBy { case ((role, op, status, bucket), _) =>
                (role.wireName, op.label, status, bucket)
              }
              .map { case ((role, op, status, bucket), count) =>
                s"scholarchain_http_latency_milliseconds_bucket{role=\"${role.wireName}\",operation=\"${op.label}\",status=\"$status\",le=\"$bucket\"} $count"
              }
            val models = bounded.modelSnapshot.toVector
              .sortBy { case ((op, modelId, status), _) => (op.label, modelId, status) }
              .map { case ((op, modelId, status), value) =>
                val labels = s"stage=\"${op.label}\",model_id=\"$modelId\",outcome=\"$status\""
                Vector(
                  s"scholarchain_llm_requests_total{$labels} ${value.requestCount}",
                  s"scholarchain_llm_latency_milliseconds_sum{$labels} ${value.latencyMillis}",
                  s"scholarchain_llm_retries_total{$labels} ${value.retryCount}",
                  s"scholarchain_llm_token_usage_events_total{$labels,known=\"true\"} ${value.knownTokenUsageEvents}",
                  s"scholarchain_llm_token_usage_events_total{$labels,known=\"false\"} ${value.unknownTokenUsageEvents}",
                  s"scholarchain_llm_input_tokens_total{$labels} ${value.inputTokens}",
                  s"scholarchain_llm_output_tokens_total{$labels} ${value.outputTokens}"
                ).mkString("\n")
              }
            val storage = bounded.storageSnapshot.toVector
              .sortBy { case ((operation, outcome), _) => (operation.toString, outcome.toString) }
              .map { case ((operation, outcome), (count, elapsed, requestBytes, responseBytes)) =>
                val labels = s"operation=\"${operation.toString}\",outcome=\"${outcome.toString}\""
                Vector(
                  s"scholarchain_storage_requests_total{$labels} $count",
                  s"scholarchain_storage_latency_milliseconds_sum{$labels} $elapsed",
                  s"scholarchain_storage_request_bytes_total{$labels} $requestBytes",
                  s"scholarchain_storage_response_bytes_total{$labels} $responseBytes"
                ).mkString("\n")
              }
            val verification = bounded.verificationSnapshot.toVector
              .sortBy { case ((role, status), _) => (role.wireName, status.toString) }
              .map { case ((role, status), count) =>
                s"scholarchain_verification_claims_total{role=\"${role.wireName}\",verification_status=\"${status.toString}\"} $count"
              }
            val queueMetrics = bounded.queueDepthSnapshot.toVector.flatMap {
              case (visible, inFlight, delayed) =>
                Vector(
                  s"scholarchain_sqs_messages_visible $visible",
                  s"scholarchain_sqs_messages_in_flight $inFlight",
                  s"scholarchain_sqs_messages_delayed $delayed"
                )
            }
            (counters ++ latency ++ models ++ storage ++ verification ++ queueMetrics ++ bounded.semanticChunkMetrics)
              .mkString("\n")
          case _ => ""
        }
        val body = metricsText.getBytes(StandardCharsets.UTF_8)
        val boundedBody =
          if (body.length <= MaxBodyBytes) body
          else {
            val marker = "# metrics_output_truncated 1\n".getBytes(StandardCharsets.UTF_8)
            val cap = math.max(0, MaxBodyBytes - marker.length)
            val lastLine = body.take(cap).lastIndexOf('\n'.toByte)
            body.take(math.max(0, lastLine + 1)) ++ marker
          }
        responseBytes = boundedBody.length; statusClass = "2xx"
        send(exchange, 200, boundedBody, "text/plain; version=0.0.4; charset=utf-8")
        return
      }
      if (!readinessWithinDeadline(deadline))
        throw RequestFailure(
          ApiError(
            503,
            "SERVICE_NOT_READY",
            "This role's configured dependencies are not ready.",
            retryable = true
          )
        )
      val delegatedHeader = Option(exchange.getRequestHeaders.getFirst("X-Delegated-Principal"))
      val effectivePrincipal = delegatedHeader match {
        case None => caller.principalId
        case Some(value)
            if route.internal &&
              Set("rpc:delegate:query", "rpc:delegate:worker").exists(caller.scopes.contains) &&
              value.matches("[A-Za-z0-9._:-]{1,128}") =>
          value
        case Some(_) =>
          throw RequestFailure(ApiError(403, "FORBIDDEN", "Delegated identity is not permitted."))
      }
      val body = readBodyWithinDeadline(exchange, deadline)
      requestBodyConsumed = true
      requestBytes = body.length.toLong
      val idempotencyKey = Option(headers.getFirst("Idempotency-Key"))
      if (
        route.operation == ProductionOperation.QuerySubmit &&
        idempotencyKey.exists(key => key.length > 128 || !key.matches("[A-Za-z0-9._:-]{1,128}"))
      )
        throw RequestFailure(
          ApiError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key has an invalid shape.")
        )
      if (exchange.getRequestMethod == "POST") {
        val contentType = Option(exchange.getRequestHeaders.getFirst("Content-Type")).getOrElse("")
        if (
          !contentType.split(";", 2).headOption.exists(_.trim.equalsIgnoreCase("application/json"))
        )
          throw RequestFailure(
            ApiError(415, "UNSUPPORTED_MEDIA_TYPE", "Requests must use application/json.")
          )
        if (body.isEmpty)
          throw RequestFailure(
            ApiError(400, "MALFORMED_JSON", "Request body must contain valid JSON.")
          )
      }
      if (body.nonEmpty) validateJson(body)
      if (!Instant.now().isBefore(deadline))
        throw RequestFailure(
          ApiError(504, "DEADLINE_EXCEEDED", "Request deadline exceeded.", retryable = true)
        )
      val call = ProductionHttpCall(
        config.role,
        route.operation,
        exchange.getRequestMethod,
        exchange.getRequestURI.getRawPath,
        body,
        caller,
        effectivePrincipal,
        trace,
        requestId,
        idempotencyKey,
        deadline,
        if (
          route.operation == ProductionOperation.GraphNodeRead ||
          route.operation == ProductionOperation.GraphNeighborsRead
        ) parseGraphQuery(exchange.getRequestURI.getRawQuery)
        else Map.empty
      )
      if (!admitApplicationWork())
        throw RequestFailure(
          ApiError(503, "SERVICE_DRAINING", "Service is draining.", retryable = true)
        )
      workTicket = new RequestWorkTicket
      val ticket = workTicket
      val future = try
        appExecutor.submit(() =>
          try application.handle(call)
          finally ticket.workerFinished()
        )
      catch {
        case _: RejectedExecutionException =>
          ticket.workerFinished()
          throw RequestFailure(
            ApiError(
              503,
              "OVERLOADED",
              "Service capacity is temporarily unavailable.",
              retryable = true
            )
          )
      }
      val remainingMillis = Duration.between(Instant.now(), deadline).toMillis.max(1L)
      val result = try future.get(remainingMillis, TimeUnit.MILLISECONDS)
      catch {
        case _: TimeoutException =>
          future.cancel(true);
          throw RequestFailure(
            ApiError(504, "DEADLINE_EXCEEDED", "Request deadline exceeded.", retryable = true)
          )
        case _: ExecutionException =>
          throw RequestFailure(
            ApiError(500, "INTERNAL_ERROR", "The request could not be completed.")
          )
      }
      val response = result.fold(error => throw RequestFailure(error), identity)
      if (response.body.length > MaxBodyBytes)
        throw RequestFailure(
          ApiError(502, "RESPONSE_TOO_LARGE", "Service response exceeded the configured limit.")
        )
      responseBytes = response.body.length
      statusClass = statusBucket(response.status)
      send(exchange, response.status, response.body, response.contentType)
    } catch {
      case RequestFailure(error) =>
        closeConnectionForUnreadRequestBody()
        statusClass =
          if (error.status == 503) "rejected"
          else if (error.status == 504) "timeout"
          else statusBucket(error.status)
        val body = errorJson(error, trace); responseBytes = body.length
        send(exchange, error.status, body, "application/json")
      case _: RejectedExecutionException =>
        closeConnectionForUnreadRequestBody()
        val body = errorJson(
          ApiError(
            503,
            "OVERLOADED",
            "Service capacity is temporarily unavailable.",
            retryable = true
          ),
          trace
        )
        statusClass = "rejected"; responseBytes = body.length;
        send(exchange, 503, body, "application/json")
      case NonFatal(_) =>
        closeConnectionForUnreadRequestBody()
        val body =
          errorJson(ApiError(500, "INTERNAL_ERROR", "The request could not be completed."), trace)
        responseBytes = body.length; send(exchange, 500, body, "application/json")
    } finally {
      if (workTicket != null) workTicket.responseFinished()
      val latency = (TimeUnit.NANOSECONDS
        .toMillis(System.nanoTime() - startNanos))
        .max(0L)
        .min(DeadlineMillis * 2)
      try
        telemetry.record(
          ProductionTelemetryEvent(
            config.role,
            operation,
            statusClass,
            latency,
            requestBytes.min(MaxBodyBytes),
            responseBytes.min(MaxBodyBytes)
          )
        )
      catch { case NonFatal(_) => () }
      System.err.println(
        "{\"event\":\"http_request\",\"role\":\"" + config.role.wireName +
          "\",\"operation\":\"" + operation.label + "\",\"status\":\"" + statusClass +
          "\",\"traceId\":\"" + trace + "\",\"requestId\":\"" + requestId +
          "\",\"latencyMs\":" + latency + "}"
      )
      exchange.close()
    }
  }

  private final case class Route(
      operation: ProductionOperation,
      scope: Option[String],
      internal: Boolean
  )
  private def resolve(method: String, path: String): Either[ApiError, Route] = {
    if (method == "GET" && path == "/healthz")
      Right(Route(ProductionOperation.Liveness, None, false))
    else if (method == "GET" && path == "/readyz")
      Right(Route(ProductionOperation.Readiness, None, false))
    else if (method == "GET" && path == "/metrics")
      Right(Route(ProductionOperation.Metrics, Some("metrics:read"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/graph/nodes/[A-Za-z0-9._:-]{1,128}/neighbors"
      ) && config.role == ProductionServiceRole.Graph
    )
      Right(Route(ProductionOperation.GraphNeighborsRead, Some("graph:read"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/graph/nodes/[A-Za-z0-9._:-]{1,128}"
      ) && config.role == ProductionServiceRole.Graph
    )
      Right(Route(ProductionOperation.GraphNodeRead, Some("graph:read"), false))
    else if (
      method == "POST" && (path == "/v1/query" || path == "/v1/queries") && config.role == ProductionServiceRole.Query
    )
      Right(Route(ProductionOperation.QuerySubmit, Some("query:write"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/jobs/[A-Za-z0-9._:-]{1,128}"
      ) && config.role == ProductionServiceRole.Query
    )
      Right(Route(ProductionOperation.JobRead, Some("query:read"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/jobs/[A-Za-z0-9._:-]{1,128}/result"
      ) && config.role == ProductionServiceRole.Query
    )
      Right(Route(ProductionOperation.JobResultRead, Some("query:read"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/evidence/[A-Za-z0-9._:-]{1,128}"
      ) && config.role == ProductionServiceRole.Query
    )
      Right(Route(ProductionOperation.EvidenceRead, Some("query:read"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/query-results/[A-Za-z0-9._:-]{1,128}"
      ) && config.role == ProductionServiceRole.Query
    )
      Right(Route(ProductionOperation.QueryResultRead, Some("query:read"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/queries/[A-Za-z0-9._:-]{1,128}/evidence"
      ) && config.role == ProductionServiceRole.Query
    )
      Right(Route(ProductionOperation.QueryEvidenceRead, Some("query:read"), false))
    else if (
      method == "GET" && path.matches(
        "/v1/explain/[A-Za-z0-9._:-]{1,128}"
      ) && config.role == ProductionServiceRole.Query
    )
      Right(Route(ProductionOperation.Explain, Some("query:read"), false))
    else if (
      method == "POST" && path == "/internal/rpc/" + config.role.wireName && config.role != ProductionServiceRole.Query
    )
      Right(Route(internalOperation(config.role), Some("internal:" + config.role.wireName), true))
    else Left(ApiError(404, "NOT_FOUND", "Route is not enabled for this service role."))
  }

  private def parseGraphQuery(raw: String): Map[String, String] = {
    if (raw == null || raw.isEmpty) return Map.empty
    val pairs = raw.split("&", -1).toVector.map { pair =>
      val parts = pair.split("=", 2)
      val key = java.net.URLDecoder.decode(parts(0), StandardCharsets.UTF_8)
      val value =
        if (parts.length == 2) java.net.URLDecoder.decode(parts(1), StandardCharsets.UTF_8) else ""
      key -> value
    }
    if (
      pairs.size > 16 || pairs.map(_._1).distinct.size != pairs.size || pairs.exists {
        case (k, v) =>
          k.length > 64 || v.length > 1024 || k.exists(_.isControl) || v.exists(_.isControl)
      }
    )
      throw RequestFailure(
        ApiError(400, "INVALID_QUERY_STRING", "Graph query parameters are invalid.")
      )
    pairs.toMap
  }
  private def internalOperation(role: ProductionServiceRole): ProductionOperation = role match {
    case ProductionServiceRole.Graph        => ProductionOperation.GraphRpc
    case ProductionServiceRole.Vector       => ProductionOperation.VectorRpc
    case ProductionServiceRole.Ranking      => ProductionOperation.RankingRpc
    case ProductionServiceRole.Synthesis    => ProductionOperation.SynthesisRpc
    case ProductionServiceRole.Verification => ProductionOperation.VerificationRpc
    case ProductionServiceRole.Worker       => ProductionOperation.WorkerRpc
    case ProductionServiceRole.Query        => ProductionOperation.Invalid
  }

  private def readBodyWithinDeadline(exchange: HttpExchange, deadline: Instant): Array[Byte] = {
    val remaining = Duration.between(Instant.now(), deadline).toMillis
    if (remaining <= 0L)
      throw RequestFailure(
        ApiError(408, "DEADLINE_EXCEEDED", "Request deadline exceeded.", retryable = true)
      )
    val future = try appExecutor.submit(() => readBodyNow(exchange))
    catch {
      case _: RejectedExecutionException =>
        throw RequestFailure(
          ApiError(
            503,
            "OVERLOADED",
            "Service capacity is temporarily unavailable.",
            retryable = true
          )
        )
    }
    try future.get(remaining, TimeUnit.MILLISECONDS)
    catch {
      case _: TimeoutException =>
        future.cancel(true)
        exchange.close()
        throw RequestFailure(
          ApiError(408, "DEADLINE_EXCEEDED", "Request deadline exceeded.", retryable = true)
        )
      case e: ExecutionException =>
        e.getCause match {
          case failure: RequestFailure => throw failure
          case _                       =>
            throw RequestFailure(
              ApiError(400, "INVALID_REQUEST", "Request body could not be read.")
            )
        }
    }
  }

  private def readBodyNow(exchange: HttpExchange): Array[Byte] = {
    val length =
      Option(exchange.getRequestHeaders.getFirst("Content-Length")).flatMap(_.toLongOption)
    if (length.exists(_ > MaxBodyBytes))
      throw RequestFailure(
        ApiError(413, "REQUEST_TOO_LARGE", "Request body exceeds the configured limit.")
      )
    val out = new java.io.ByteArrayOutputStream()
    val buffer = new Array[Byte](4096)
    var n = exchange.getRequestBody.read(buffer)
    while (n >= 0) {
      if (out.size().toLong + n > MaxBodyBytes)
        throw RequestFailure(
          ApiError(413, "REQUEST_TOO_LARGE", "Request body exceeds the configured limit.")
        )
      out.write(buffer, 0, n); n = exchange.getRequestBody.read(buffer)
    }
    out.toByteArray
  }
  private def validateJson(bytes: Array[Byte]): Unit = {
    val decoder = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
      .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
    val text = try decoder.decode(java.nio.ByteBuffer.wrap(bytes)).toString
    catch {
      case _: java.nio.charset.CharacterCodingException =>
        throw RequestFailure(ApiError(400, "INVALID_UTF8", "Request body must be valid UTF-8."))
    }
    StrictJsonPreflight
      .validate(text, maxDepth = 16)
      .left
      .foreach(error => throw RequestFailure(error))
    val value = try ujson.read(text)
    catch {
      case _: ujson.ParseException =>
        throw RequestFailure(
          ApiError(400, "MALFORMED_JSON", "Request body must contain valid JSON.")
        )
    }
    def hasIdentityOverride(value: Value): Boolean = value match {
      case obj: Obj =>
        obj.value.exists { case (key, child) =>
          Set("ownerid", "principalid", "callerid", "delegatedprincipal", "originalprincipal")
            .contains(key.toLowerCase(java.util.Locale.ROOT).replace("_", "").replace("-", "")) ||
          hasIdentityOverride(child)
        }
      case array: Arr => array.value.exists(hasIdentityOverride)
      case _          => false
    }
    if (hasIdentityOverride(value))
      throw RequestFailure(
        ApiError(
          400,
          "INVALID_DELEGATION",
          "Owner and caller identity must come from authenticated delegation."
        )
      )
  }
  private def headerBytes(exchange: HttpExchange): Long =
    exchange.getRequestHeaders.asScala.iterator.map { case (key, values) =>
      key.length.toLong + 4L + values.asScala.iterator.map(value => value.length.toLong + 2L).sum
    }.sum
  private def safeCorrelation(exchange: HttpExchange, name: String): Option[String] =
    Option(exchange.getRequestHeaders.getFirst(name))
      .filter(_.matches("[A-Za-z0-9._:-]{1,96}"))
      .filterNot(value =>
        credentials.containsConfiguredCredential(value) || runtimeSecretGuard.contains(value)
      )
      .filterNot(value =>
        value.matches("(?:AKIA|ASIA)[A-Z0-9]{16}") ||
          value.matches("eyJ[A-Za-z0-9_-]{8,}\\.[A-Za-z0-9_-]{8,}\\.[A-Za-z0-9_-]{8,}") ||
          value.matches("[A-Za-z0-9_-]{48,96}")
      )
  private def errorJson(error: ApiError, trace: String): Array[Byte] =
    write(ApiErrorBody(error.code, error.message, trace, error.retryable, error.resource))
      .getBytes(StandardCharsets.UTF_8)
  private def send(
      exchange: HttpExchange,
      status: Int,
      bytes: Array[Byte],
      contentType: String
  ): Unit = try {
    exchange.getResponseHeaders.set("Content-Type", contentType)
    exchange.sendResponseHeaders(status, bytes.length.toLong)
    responseBodyWriter(exchange.getResponseBody, bytes)
  } catch { case NonFatal(_) => () }
  private def statusBucket(status: Int): String =
    if (status < 300) "2xx" else if (status < 500) "4xx" else "5xx"
  private def readinessWithinDeadline(deadline: Instant): Boolean = try {
    val submitted = admissionLock.synchronized {
      if (closing.get()) None
      else {
        val remaining = Duration.between(Instant.now(), deadline).toMillis
        if (remaining <= 0L) None
        else Some(appExecutor.submit(() => readiness.isReady()) -> remaining)
      }
    }
    submitted.exists { case (probe, remaining) =>
      probe.get(remaining, TimeUnit.MILLISECONDS)
    }
  } catch { case NonFatal(_) => false }

  private def admitApplicationWork(): Boolean = admissionLock.synchronized {
    if (closing.get()) false
    else { admittedApplicationWork += 1; true }
  }
  private def completeApplicationWork(): Unit = admissionLock.synchronized {
    admittedApplicationWork = (admittedApplicationWork - 1).max(0)
    admissionLock.notifyAll()
  }

  override def close(): Unit = {
    if (!closing.compareAndSet(false, true)) {
      try closeCompleted.await(limits.shutdownDrainMillis.toLong + 1000L, TimeUnit.MILLISECONDS)
      catch { case _: InterruptedException => Thread.currentThread().interrupt() }
    } else {
      var interrupted = false
      try {
        try beginDrain()
        catch { case NonFatal(_) => () }
        appExecutor.shutdown()
        val deadline =
          System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(limits.shutdownDrainMillis.toLong)
        val httpUnfinished = admissionLock.synchronized {
          var remaining = deadline - System.nanoTime()
          while (admittedApplicationWork > 0 && remaining > 0L) {
            TimeUnit.NANOSECONDS.timedWait(admissionLock, remaining)
            remaining = deadline - System.nanoTime()
          }
          admittedApplicationWork
        }
        val externalUnfinished = try awaitExternalDrain(deadline).max(0)
        catch { case NonFatal(_) => 1 }
        val unfinished = httpUnfinished + externalUnfinished
        if (running.compareAndSet(true, false)) server.stop(0)
        else if (!running.get()) try server.stop(0)
        catch { case NonFatal(_) => () }
        httpExecutor.shutdown()
        if (unfinished > 0) appExecutor.shutdownNow()
        httpExecutor.shutdownNow()
        var httpTerminated = false
        var appTerminated = false
        try
          httpTerminated = httpExecutor.awaitTermination(
            (deadline - System.nanoTime()).max(0L),
            TimeUnit.NANOSECONDS
          )
        catch { case _: InterruptedException => interrupted = true }
        try
          appTerminated = appExecutor.awaitTermination(
            (deadline - System.nanoTime()).max(0L),
            TimeUnit.NANOSECONDS
          )
        catch { case _: InterruptedException => interrupted = true }
        val terminationUncertain = (if (httpTerminated) 0 else 1) + (if (appTerminated) 0 else 1)
        val reportedUnfinished = unfinished
        lastDrainResult = ProductionDrainResult(
          reportedUnfinished == 0 && terminationUncertain == 0 && !interrupted,
          reportedUnfinished,
          interrupted,
          terminationUncertain > 0
        )
      } catch {
        case _: InterruptedException =>
          interrupted = true
          try server.stop(0)
          catch { case NonFatal(_) => () }
          appExecutor.shutdownNow()
          httpExecutor.shutdownNow()
          val externalUnfinished = try awaitExternalDrain(System.nanoTime()).max(0)
          catch { case NonFatal(_) => 1 }
          val httpUnfinished = admissionLock.synchronized(admittedApplicationWork)
          lastDrainResult = ProductionDrainResult(false, httpUnfinished + externalUnfinished, true)
      } finally {
        closeCompleted.countDown()
        if (interrupted) Thread.currentThread().interrupt()
        try
          System.err.println(
            "{\"event\":\"service_drain\",\"drained\":" + lastDrainResult.drained +
              ",\"uncertainWork\":" + lastDrainResult.uncertainWork +
              ",\"interrupted\":" + lastDrainResult.interrupted +
              ",\"executorTerminationUncertain\":" +
              lastDrainResult.executorTerminationUncertain + "}"
          )
        catch { case NonFatal(_) => () }
      }
    }
  }
}

private final case class RequestFailure(error: ApiError) extends RuntimeException
