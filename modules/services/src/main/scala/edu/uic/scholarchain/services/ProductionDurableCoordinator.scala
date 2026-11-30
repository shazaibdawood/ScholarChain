package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.{
  ProductionRagRpc,
  RuntimeCollaborationWorkflow,
  RuntimeQueryRequest
}
import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.time.{Clock, Duration, Instant}
import java.util.concurrent.{
  ArrayBlockingQueue,
  Future,
  RejectedExecutionException,
  ScheduledThreadPoolExecutor,
  ThreadPoolExecutor,
  TimeUnit,
  TimeoutException
}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.boundary
import scala.util.control.NonFatal
import ujson.*
import upickle.default.{write, writeJs}

/** Boundary to the configured durable workflow dispatcher (for example Step Functions). */
trait ProductionWorkflowDispatchPort {

  /** Idempotently reconciles or starts the named durable execution; unknown outcomes are not
    * retried blindly.
    */
  def ensureDispatched(
      callerId: String,
      jobId: String,
      queryId: String,
      requestDigest: String,
      reservationCreatedAt: Instant,
      deadline: Instant
  ): Either[String, Unit]
}

/** Stable, bounded SQS FIFO deduplication identity bound to the exact durable reservation. */
object ProductionWorkflowBusinessId {
  def forReservation(
      baseBusinessId: String,
      callerId: String,
      jobId: String,
      requestDigest: String,
      sourceId: String,
      runId: String
  ): String = {
    require(
      baseBusinessId.nonEmpty && callerId.nonEmpty && jobId.nonEmpty && requestDigest.matches(
        "[0-9a-f]{64}"
      )
    )
    require(sourceId.nonEmpty && runId.nonEmpty)
    "job-" + Hashing.sha256(
      s"$baseBusinessId\u0000$callerId\u0000$jobId\u0000$requestDigest\u0000$sourceId\u0000$runId"
    )
  }
}

/** Public query facade over the worker role. Caller identity is delegated only by the scoped
  * service bearer; request bodies and Idempotency-Key are forwarded as bounded data.
  */
final class ProductionRemoteQueryOperations(
    rpc: ProductionRagRpc,
    maxResponseBytes: Int = 512 * 1024
) extends ProductionQueryOperations {
  require(rpc != null && maxResponseBytes > 0 && maxResponseBytes <= 4 * 1024 * 1024)
  override def submit(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    val key = call.idempotencyKey match {
      case Some(value) => value
      case None        =>
        return Left(ApiError(400, "IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key is required."))
    }
    invoke(
      call,
      "submit",
      Obj(
        "body" -> new String(call.body, StandardCharsets.UTF_8),
        "idempotencyKey" -> key,
        "requestId" -> call.requestId,
        "traceId" -> call.traceId
      )
    )
  }
  override def readJob(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
    if (call.path.endsWith("/result"))
      invoke(
        call,
        "readJobResult",
        Obj("jobId" -> call.path.stripPrefix("/v1/jobs/").stripSuffix("/result"))
      )
    else invoke(call, "readJob", Obj("jobId" -> call.path.stripPrefix("/v1/jobs/")))
  override def readEvidence(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
    if (call.path.startsWith("/v1/queries/") && call.path.endsWith("/evidence"))
      invoke(
        call,
        "readQueryEvidence",
        Obj("queryId" -> call.path.stripPrefix("/v1/queries/").stripSuffix("/evidence"))
      )
    else invoke(call, "readEvidence", Obj("evidenceId" -> call.path.stripPrefix("/v1/evidence/")))
  override def readResult(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
    invoke(call, "readResult", Obj("queryId" -> call.path.stripPrefix("/v1/query-results/")))
  override def explain(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
    invoke(call, "explain", Obj("queryId" -> call.path.stripPrefix("/v1/explain/")))

  private def invoke(
      call: ProductionHttpCall,
      operation: String,
      payload: Value
  ): Either[ApiError, ProductionHttpResponse] = boundary {
    val response = ProductionDelegationContext.withPrincipal(call.effectivePrincipal) {
      rpc.call("worker", operation, payload, call.deadline)
    }
    response match {
      case Left(_) =>
        Left(
          ApiError(
            503,
            "WORKER_RPC_UNAVAILABLE",
            "The durable query worker is unavailable.",
            retryable = true
          )
        )
      case Right(value) =>
        try {
          val obj = value match {
            case o: Obj if o.obj.keySet == Set("status", "body") => o
            case _                                               =>
              boundary.break(
                Left(ApiError(502, "INVALID_WORKER_RPC", "Worker returned an invalid response."))
              )
          }
          val status = obj("status") match {
            case Num(n) if n.isWhole && n >= 200 && n <= 599 => n.toInt
            case _                                           =>
              boundary.break(
                Left(ApiError(502, "INVALID_WORKER_RPC", "Worker returned an invalid response."))
              )
          }
          val body = obj("body").render().getBytes(StandardCharsets.UTF_8)
          if (body.length > maxResponseBytes)
            boundary.break(
              Left(
                ApiError(
                  502,
                  "WORKER_RESPONSE_TOO_LARGE",
                  "Worker response exceeded its configured bound."
                )
              )
            )
          if (status < 400) Right(ProductionHttpResponse(status, body))
          else {
            val error = obj("body").objOpt
            val code = error
              .flatMap(_.get("error"))
              .collect { case Str(v) if v.matches("[A-Z][A-Z0-9_]{0,63}") => v }
              .getOrElse("WORKER_REQUEST_FAILED")
            val message = error
              .flatMap(_.get("message"))
              .collect { case Str(v) if v.nonEmpty && v.length <= 256 => v }
              .getOrElse("Worker rejected the query request.")
            val retryable =
              error.flatMap(_.get("retryable")).collect { case Bool(v) => v }.getOrElse(false)
            val resource = error.flatMap(_.get("resource")).flatMap(_.objOpt).flatMap { r =>
              for {
                queryId <- r.get("queryId").collect { case Str(v) => v }
                jobId <- r.get("jobId").collect { case Str(v) => v }
                statusUrl <- r.get("statusUrl").collect { case Str(v) => v }
              } yield ApiErrorResource(queryId, jobId, statusUrl)
            }
            Left(ApiError(status.max(400).min(599), code, message, retryable, resource))
          }
        } catch {
          case NonFatal(_) =>
            Left(ApiError(502, "INVALID_WORKER_RPC", "Worker returned an invalid response."))
        }
    }
  }
}

/** Durable query HTTP operations. Reservation and retained request are committed before dispatch;
  * an unavailable dispatcher leaves an inspectable durable reservation.
  */
final class ProductionDurableQueryCoordinator(
    state: FencedServiceStatePort,
    dispatch: ProductionWorkflowDispatchPort,
    retention: Duration,
    jobDeadline: Duration,
    maxRequestBytes: Int = 256 * 1024,
    clock: Clock = Clock.systemUTC()
) extends ProductionQueryOperations {
  private val SynchronousPollIntervalMillis = 50L
  private val MaximumSynchronousPolls = 256
  require(state != null && dispatch != null && retention.compareTo(Duration.ofMinutes(1)) >= 0)
  require(
    !jobDeadline.isNegative && !jobDeadline.isZero && jobDeadline.compareTo(
      Duration.ofMinutes(30)
    ) <= 0
  )
  require(maxRequestBytes > 0 && maxRequestBytes <= 256 * 1024)

  override def submit(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    val key = call.idempotencyKey.filter(_.nonEmpty) match {
      case Some(value) => value
      case None        =>
        return Left(ApiError(400, "IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key is required."))
    }
    ApiContract.decodeQuery(call.body, maxRequestBytes) match {
      case Left(error)  => Left(error)
      case Right(query) =>
        val now = clock.instant()
        val deadline = now.plus(jobDeadline)
        val parsedRequest = ujson.read(new String(call.body, StandardCharsets.UTF_8))
        val digest = Hashing.sha256(CanonicalJson.render(parsedRequest))
        // Dynamo validates that the retained object itself hashes to requestDigest. Store only the
        // canonical logical request so replay is independent of per-attempt trace/request IDs.
        state.enqueue(
          call.caller.principalId,
          "POST:/v1/query",
          key,
          digest,
          parsedRequest,
          now,
          now.plus(retention),
          deadline
        ) match {
          case ReserveResult.Conflict =>
            Left(
              ApiError(
                409,
                "IDEMPOTENCY_CONFLICT",
                "Idempotency key was already used with a different request."
              )
            )
          case ReserveResult.Capacity =>
            Left(
              ApiError(
                429,
                "STATE_CAPACITY_EXCEEDED",
                "Query state capacity is full.",
                retryable = true
              )
            )
          case ReserveResult.Failed =>
            Left(
              ApiError(
                503,
                "STATE_STORE_UNAVAILABLE",
                "Query state could not be stored.",
                retryable = true
              )
            )
          case ReserveResult.Replay(r) =>
            if (r.state == StoredJobState.Queued && r.deadlineAt.exists(d => !d.isAfter(now)))
              Left(
                ApiError(
                  504,
                  "OUTCOME_UNCERTAIN",
                  "The retained job passed its deadline before dispatch reconciliation.",
                  retryable = false,
                  Some(ApiErrorResource(r.queryId, r.jobId, s"/v1/jobs/${r.jobId}"))
                )
              )
            else if (r.state == StoredJobState.Queued && r.deadlineAt.exists(_.isAfter(now)))
              dispatch
                .ensureDispatched(
                  r.callerId,
                  r.jobId,
                  r.queryId,
                  r.requestDigest,
                  r.createdAt,
                  r.deadlineAt.get
                )
                .left
                .map(_ =>
                  ApiError(
                    503,
                    "WORKFLOW_DISPATCH_UNAVAILABLE",
                    "The durable job dispatch could not be reconciled.",
                    retryable = true,
                    Some(ApiErrorResource(r.queryId, r.jobId, s"/v1/jobs/${r.jobId}"))
                  )
                )
                .flatMap(_ => submissionResponse(r, call, query.asynchronous))
            else submissionResponse(r, call, query.asynchronous)
          case ReserveResult.Created(r) =>
            dispatch.ensureDispatched(
              r.callerId,
              r.jobId,
              r.queryId,
              r.requestDigest,
              r.createdAt,
              deadline
            ) match {
              case Right(_) => submissionResponse(r, call, query.asynchronous)
              case Left(_)  =>
                Left(
                  ApiError(
                    503,
                    "WORKFLOW_DISPATCH_UNAVAILABLE",
                    "The durable job was recorded but dispatch is unavailable.",
                    retryable = true,
                    Some(ApiErrorResource(r.queryId, r.jobId, s"/v1/jobs/${r.jobId}"))
                  )
                )
            }
        }
    }
  }

  private def submissionResponse(
      reservation: ServiceReservation,
      call: ProductionHttpCall,
      asynchronous: Boolean
  ): Either[ApiError, ProductionHttpResponse] =
    if (asynchronous) Right(accepted(reservation))
    else awaitSynchronousResult(reservation, call)

  private def awaitSynchronousResult(
      reservation: ServiceReservation,
      call: ProductionHttpCall
  ): Either[ApiError, ProductionHttpResponse] = {
    if (
      !validJobId(reservation.jobId) || !Identifiers.validQueryId(reservation.queryId) ||
      reservation.callerId != call.caller.principalId
    )
      return Left(ApiError(502, "INVALID_DURABLE_QUERY", "Durable query identity is invalid."))
    val resource =
      ApiErrorResource(reservation.queryId, reservation.jobId, s"/v1/jobs/${reservation.jobId}")
    if (call.deadline == null)
      return Left(
        ApiError(
          504,
          "OUTCOME_UNCERTAIN",
          "Query was accepted without a request deadline.",
          retryable = false,
          Some(resource)
        )
      )
    // Leave a small return-path margin for the worker RPC and public HTTP response to serialize.
    val waitDeadline = call.deadline.minusMillis(100L)
    def uncertain(message: String): Either[ApiError, ProductionHttpResponse] =
      Left(ApiError(504, "OUTCOME_UNCERTAIN", message, retryable = false, Some(resource)))
    var poll = 0
    while (poll < MaximumSynchronousPolls && clock.instant().isBefore(waitDeadline)) {
      state.getJob(call.caller.principalId, reservation.jobId) match {
        case Left(error) => return Left(storageError(error).copy(resource = Some(resource)))
        case Right(None) => ()
        case Right(Some(current)) =>
          if (
            current.callerId != call.caller.principalId || current.jobId != reservation.jobId ||
            current.queryId != reservation.queryId || !validJobId(current.jobId) ||
            !Identifiers.validQueryId(current.queryId)
          )
            return Left(
              ApiError(502, "INVALID_DURABLE_QUERY", "Durable query identity is invalid.")
            )
          current.state match {
            case StoredJobState.Succeeded =>
              return readResult(call.copy(path = s"/v1/query-results/${reservation.queryId}")).left
                .map(_.copy(resource = Some(resource)))
            case StoredJobState.Failed =>
              return Left(
                ApiError(
                  502,
                  "QUERY_EXECUTION_FAILED",
                  "Synchronous query execution failed.",
                  retryable = false,
                  Some(resource)
                )
              )
            case StoredJobState.Uncertain =>
              return uncertain(
                "Query execution may have completed, but its result could not be verified."
              )
            case StoredJobState.Queued | StoredJobState.Running => ()
          }
      }
      val remainingMillis = Duration.between(clock.instant(), waitDeadline).toMillis
      if (remainingMillis > 0L && poll + 1 < MaximumSynchronousPolls) {
        try Thread.sleep(math.min(SynchronousPollIntervalMillis, remainingMillis))
        catch {
          case _: InterruptedException =>
            Thread.currentThread().interrupt()
            return Left(
              ApiError(
                503,
                "QUERY_WAIT_INTERRUPTED",
                "Waiting for the query was interrupted.",
                retryable = true,
                Some(resource)
              )
            )
        }
      }
      poll += 1
    }
    if (clock.instant().isBefore(waitDeadline))
      uncertain("Synchronous result polling reached its configured bound before completion.")
    else uncertain("Query was accepted but did not complete before the request deadline.")
  }

  override def readJob(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    val id = call.path.stripPrefix("/v1/jobs/")
    if (!validJobId(id)) return Left(ApiError(400, "INVALID_JOB_ID", "Job ID is invalid."))
    state.getJob(call.caller.principalId, id).left.map(storageError).flatMap {
      case None    => Left(ApiError(404, "NOT_FOUND", "Job was not found."))
      case Some(r) =>
        val body = Obj(
          "jobId" -> r.jobId,
          "queryId" -> r.queryId,
          "state" -> r.state.toString.toUpperCase(java.util.Locale.ROOT),
          "stage" -> r.stage.map(Str(_)).getOrElse(Null),
          "createdAt" -> r.createdAt.toString,
          "updatedAt" -> r.updatedAt.toString,
          "resultUrl" -> (if (r.state == StoredJobState.Succeeded)
                            Str(s"/v1/query-results/${r.queryId}")
                          else Null),
          "error" -> r.errorCode
            .map(v => Str(v.toUpperCase(java.util.Locale.ROOT).replace('-', '_')))
            .getOrElse(Null),
          "traceId" -> call.traceId
        )
        Right(response(200, body))
    }
  }

  override def readJobResult(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    val jobId = call.path.stripPrefix("/v1/jobs/").stripSuffix("/result")
    if (!validJobId(jobId)) return Left(ApiError(400, "INVALID_JOB_ID", "Job ID is invalid."))
    state.getJob(call.caller.principalId, jobId).left.map(storageError).flatMap {
      case None    => Left(ApiError(404, "NOT_FOUND", "Job was not found."))
      case Some(r) => readResult(call.copy(path = s"/v1/query-results/${r.queryId}"))
    }
  }

  override def readEvidence(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    val id = call.path.stripPrefix("/v1/evidence/")
    if (!Identifiers.validEvidenceId(id))
      return Left(ApiError(400, "INVALID_EVIDENCE_ID", "Evidence ID is invalid."))
    state.readEvidence(call.caller.principalId, id).left.map(storageError).flatMap {
      case None        => Left(ApiError(404, "NOT_FOUND", "Evidence was not found."))
      case Some(value) =>
        Right(
          response(
            200,
            Obj(
              "evidenceId" -> id,
              "evidence" -> EvidenceProjection.safe(value),
              "traceId" -> call.traceId
            )
          )
        )
    }
  }

  override def readResult(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    val queryId = call.path.stripPrefix("/v1/query-results/")
    if (!Identifiers.validQueryId(queryId))
      return Left(ApiError(400, "INVALID_QUERY_ID", "queryId is invalid."))
    state.getQuery(call.caller.principalId, queryId).left.map(storageError).flatMap {
      case None => Left(ApiError(404, "NOT_FOUND", "Query was not found."))
      case Some(r) if r.state != StoredJobState.Succeeded =>
        Left(ApiError(409, "RESULT_NOT_READY", "Query result is not ready.", retryable = true))
      case Some(r) =>
        r.completion.flatMap(_.result.objOpt) match {
          case None           => Left(ApiError(404, "NOT_FOUND", "Query result was not found."))
          case Some(internal) =>
            val answer = internal.getOrElse("outcome", Null)
            val projected =
              if (internal.get("includeUncertainty").contains(Bool(true))) answer
              else stripUncertainty(answer)
            val claims = projected.objOpt
              .flatMap(_.get("response"))
              .flatMap(_.objOpt.flatMap(_.get("claims")))
              .getOrElse(Arr())
            val result = Obj(
              "queryId" -> r.queryId,
              "mode" -> "synchronous",
              "answer" -> projected,
              "claims" -> claims,
              "links" -> Obj(
                "evidence" -> s"/v1/queries/${r.queryId}/evidence",
                "explain" -> s"/v1/explain/${r.queryId}"
              ),
              "traceId" -> call.traceId
            )
            internal
              .get("explain")
              .flatMap(_.objOpt.flatMap(_.get("requestedRetrievalMode")))
              .foreach(value => result("retrievalMode") = value)
            internal
              .get("explain")
              .flatMap(_.objOpt.flatMap(_.get("actualRetrievalStages")))
              .foreach(value => result("actualRetrievalStages") = value)
            if (internal.get("includeEvidence").contains(Bool(true)))
              internal
                .get("evidenceBundle")
                .filter(_ != Null)
                .foreach(v => result("evidence") = EvidenceProjection.safe(v))
            Right(response(200, result))
        }
    }
  }

  override def readQueryEvidence(
      call: ProductionHttpCall
  ): Either[ApiError, ProductionHttpResponse] = {
    val id = call.path.stripPrefix("/v1/queries/").stripSuffix("/evidence")
    if (!Identifiers.validQueryId(id))
      return Left(ApiError(400, "INVALID_QUERY_ID", "queryId is invalid."))
    state.getQuery(call.caller.principalId, id).left.map(storageError).flatMap {
      case None => Left(ApiError(404, "NOT_FOUND", "Query was not found."))
      case Some(r) if r.state != StoredJobState.Succeeded =>
        Left(ApiError(409, "RESULT_NOT_READY", "Query evidence is not ready.", retryable = true))
      case Some(r) =>
        val items = r.completion.toVector.flatMap(
          _.evidence.toVector.sortBy(_._1).map(p => EvidenceProjection.safe(p._2))
        )
        Right(
          response(
            200,
            Obj("queryId" -> id, "evidence" -> Arr.from(items), "traceId" -> call.traceId)
          )
        )
    }
  }

  override def explain(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
    val id = call.path.stripPrefix("/v1/explain/")
    if (!Identifiers.validQueryId(id))
      return Left(ApiError(400, "INVALID_QUERY_ID", "queryId is invalid."))
    state.getQuery(call.caller.principalId, id).left.map(storageError).flatMap {
      case None => Left(ApiError(404, "NOT_FOUND", "Query was not found."))
      case Some(r) if r.state != StoredJobState.Succeeded =>
        Left(ApiError(409, "RESULT_NOT_READY", "Query explanation is not ready.", retryable = true))
      case Some(r) =>
        r.completion.flatMap(_.result.objOpt.flatMap(_.get("explain"))) match {
          case Some(value) =>
            Right(
              response(200, Obj("queryId" -> id, "explain" -> value, "traceId" -> call.traceId))
            )
          case None => Left(ApiError(404, "NOT_FOUND", "Query explanation was not found."))
        }
    }
  }

  private def accepted(r: ServiceReservation): ProductionHttpResponse = response(
    202,
    Obj(
      "queryId" -> r.queryId,
      "mode" -> "asynchronous",
      "jobId" -> r.jobId,
      "status" -> r.state.toString.toUpperCase(java.util.Locale.ROOT),
      "statusUrl" -> s"/v1/jobs/${r.jobId}"
    )
  )
  private def validJobId(id: String): Boolean =
    id.matches("^job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
  private def response(status: Int, value: Value): ProductionHttpResponse =
    ProductionHttpResponse(status, value.render().getBytes(StandardCharsets.UTF_8))
  private def stripUncertainty(value: Value): Value = {
    val copy = ujson.read(value.render())
    copy.objOpt
      .flatMap(_.get("response"))
      .flatMap(_.objOpt.flatMap(_.get("claims")))
      .foreach(_.arr.foreach(_.obj.remove("uncertainty")))
    copy
  }
  private def storageError(f: StorageFailure): ApiError = ApiError(
    503,
    "STATE_STORE_UNAVAILABLE",
    "Durable state is unavailable.",
    retryable = f.retryable && !f.outcomeUncertain
  )
}

/** Fenced single-job worker core. A queue adapter calls process after receipt; fencing protects
  * every heartbeat and terminal write, so an expired delivery cannot overwrite a newer worker.
  */
final class ProductionDurableWorkerCoordinator(
    state: FencedServiceStatePort,
    workflowForJob: (String, Instant) => RuntimeCollaborationWorkflow,
    audit: RuntimeAuditPort,
    workerId: String,
    lease: Duration = Duration.ofSeconds(60),
    clock: Clock = Clock.systemUTC(),
    telemetry: ProductionTelemetrySink = new BoundedProductionTelemetry()
) extends AutoCloseable {
  require(state != null && workflowForJob != null && audit != null && telemetry != null)
  require(workerId.matches("[A-Za-z0-9._:-]{1,128}"))
  require(
    lease.compareTo(Duration.ofSeconds(10)) >= 0 && lease.compareTo(Duration.ofMinutes(5)) <= 0
  )
  private val heartbeat = new ScheduledThreadPoolExecutor(
    1,
    (task: Runnable) => {
      val t = new Thread(task, "scholarchain-production-worker-lease")
      t.setDaemon(true); t
    }
  )
  heartbeat.setRemoveOnCancelPolicy(true)

  def process(callerId: String, jobId: String): Either[String, Option[StoredJobState]] = {
    val now = clock.instant()
    val claim = state
      .claim(callerId, jobId, workerId, now, now.plus(lease))
      .left
      .map(_ => "state-unavailable")
    claim.flatMap {
      case None          => Right(None)
      case Some(claimed) => runClaim(claimed, () => true)
    }
  }

  /** Validates the queue envelope against the retained owner and request digest before claiming. */
  def processDelivery(
      delivery: DurableJobDelivery,
      queue: DurableJobDeliveryPort,
      expectedBusinessId: String,
      expectedSourceId: String,
      expectedRunId: String,
      visibilitySeconds: Int = 180
  ): Either[String, Option[StoredJobState]] = {
    if (
      delivery == null || queue == null || delivery.businessId != ProductionWorkflowBusinessId
        .forReservation(
          expectedBusinessId,
          delivery.callerId,
          delivery.jobId,
          delivery.requestDigest,
          delivery.sourceId,
          delivery.runId
        ) ||
      delivery.sourceId != expectedSourceId || delivery.runId != expectedRunId
    )
      return Left("delivery-binding-mismatch")
    val existing =
      state.getJob(delivery.callerId, delivery.jobId).left.map(_ => "state-unavailable")
    existing.flatMap {
      case None => Left("delivery-job-not-found")
      case Some(reservation) if reservation.requestDigest != delivery.requestDigest =>
        Left("delivery-digest-mismatch")
      case Some(reservation)
          if reservation.state == StoredJobState.Succeeded || reservation.state == StoredJobState.Failed =>
        if (reservation.state == StoredJobState.Succeeded && !verifiedCompletion(reservation))
          Left("completed-job-readback-invalid")
        else ackAfterReadback(delivery, queue, reservation.state)
      case Some(_) =>
        val processed = processWithVisibility(
          delivery.callerId,
          delivery.jobId,
          () =>
            queue.extendVisibility(delivery, visibilitySeconds) == DurableDeliveryMutation.Applied
        )
        processed.flatMap {
          case Some(stateValue @ (StoredJobState.Succeeded | StoredJobState.Failed)) =>
            state
              .getJob(delivery.callerId, delivery.jobId)
              .left
              .map(_ => "terminal-readback-failed")
              .flatMap {
                case Some(readback)
                    if readback.requestDigest == delivery.requestDigest && readback.state == stateValue &&
                      (stateValue != StoredJobState.Succeeded || verifiedCompletion(readback)) =>
                  ackAfterReadback(delivery, queue, stateValue)
                case _ => Left("terminal-readback-mismatch")
              }
          case other => Right(other)
        }
    }
  }

  private def processWithVisibility(
      callerId: String,
      jobId: String,
      extend: () => Boolean
  ): Either[String, Option[StoredJobState]] =
    state
      .claim(callerId, jobId, workerId, clock.instant(), clock.instant().plus(lease))
      .left
      .map(_ => "state-unavailable")
      .flatMap {
        case None =>
          state
            .reconcile(callerId, jobId, clock.instant())
            .left
            .map(_ => "state-reconciliation-failed")
            .map(_ => None)
        case Some(claimed) => runClaim(claimed, extend)
      }

  private def ackAfterReadback(
      delivery: DurableJobDelivery,
      queue: DurableJobDeliveryPort,
      completed: StoredJobState
  ): Either[String, Option[StoredJobState]] = queue.acknowledge(delivery) match {
    case DurableDeliveryMutation.Applied     => Right(Some(completed))
    case DurableDeliveryMutation.Uncertain   => Left("queue-acknowledgement-uncertain")
    case DurableDeliveryMutation.Rejected(_) => Left("queue-acknowledgement-failed")
  }

  private def verifiedCompletion(reservation: ServiceReservation): Boolean = try {
    val completion = reservation.completion match {
      case Some(value) => value; case None => return false
    }
    val result = completion.result.objOpt match {
      case Some(value) => value; case None => return false
    }
    val outcome = result.get("outcome") match {
      case Some(value) => value; case None => return false
    }
    val explain = result.get("explain").flatMap(_.objOpt) match {
      case Some(value) => value; case None => return false
    }
    val receiptJson = explain.get("auditReceipt").flatMap(_.objOpt) match {
      case Some(value) => value; case None => return false
    }
    val recordId = receiptJson.get("recordId").collect { case Str(v) => v } match {
      case Some(value) => value; case None => return false
    }
    val sha = receiptJson.get("sha256").collect { case Str(v) => v } match {
      case Some(value) => value; case None => return false
    }
    val bytes = receiptJson.get("bytes").collect {
      case Num(v) if v > 0 && v <= Long.MaxValue.toDouble => v.toLong
    } match {
      case Some(value) => value
      case None        => return false
    }
    val receipt = AuditReceipt(recordId, sha, bytes)
    val record = audit.read(receipt).toOption match {
      case Some(value) => value; case None => return false
    }
    val serialized = write(record).getBytes(StandardCharsets.UTF_8)
    val typedOutcome = upickle.default.read[AnswerOutcome](write(outcome))
    record.queryId == reservation.queryId && record.answerHash.contains(
      Hashing.sha256(write(typedOutcome))
    ) &&
    serialized.length.toLong == receipt.bytes && Hashing.sha256(serialized) == receipt.sha256 &&
    completion.evidence.keySet == record.evidenceIds.toSet
  } catch { case NonFatal(_) => false }

  private def runClaim(
      claim: FencedClaim,
      extendVisibility: () => Boolean
  ): Either[String, Option[StoredJobState]] = {
    val startedNanos = System.nanoTime()
    val r = claim.reservation
    val deadline = r.deadlineAt.getOrElse(r.expiresAt)
    if (!clock.instant().isBefore(deadline)) {
      state.fail(
        r.callerId,
        r.jobId,
        workerId,
        claim.fencingToken,
        clock.instant(),
        "deadline-before-start"
      )
      recordWorkerOutcome(ProductionWorkerOutcome.Uncertain, startedNanos)
      return Right(Some(StoredJobState.Uncertain))
    }
    val retained = claim.requestJson.objOpt match {
      case Some(value) => value
      case None        => return fail(claim, "invalid-retained-request", startedNanos)
    }
    // requestJson is the canonical logical body whose SHA-256 is the reservation digest. Stable
    // correlation IDs derive from the immutable query id, so replays may carry new HTTP IDs.
    val requestId = r.queryId
    val traceId = r.queryId
    val bodyText = retained.render()
    val query =
      ApiContract.decodeQuery(bodyText.getBytes(StandardCharsets.UTF_8), 256 * 1024) match {
        case Right(value) => value
        case Left(_)      => return fail(claim, "invalid-retained-query", startedNanos)
      }
    val stillOwner = new AtomicBoolean(true)
    val pulse = heartbeat.scheduleAtFixedRate(
      () => {
        if (stillOwner.get()) {
          val now = clock.instant()
          val result =
            state.renew(r.callerId, r.jobId, workerId, claim.fencingToken, now, now.plus(lease))
          result match {
            case FencedWriteResult.Updated(_) if extendVisibility() => ()
            case _                                                  => stillOwner.set(false)
          }
        }
      },
      lease.toMillis / 3,
      lease.toMillis / 3,
      TimeUnit.MILLISECONDS
    )
    try {
      val result = ProductionDelegationContext.withPrincipal(r.callerId) {
        workflowForJob(r.callerId, deadline).execute(
          RuntimeQueryRequest(requestId, traceId, r.queryId, query.question, query.constraints)
        )
      }
      if (!stillOwner.get() || !clock.instant().isBefore(deadline)) {
        recordWorkerOutcome(ProductionWorkerOutcome.Uncertain, startedNanos)
        return Right(Some(StoredJobState.Uncertain))
      }
      val answer = result.outcome match {
        case Some(value) => value;
        case None        => return fail(claim, "workflow-result-missing", startedNanos)
      }
      val receipt = result.auditReceipt match {
        case Some(value) => value;
        case None        => return fail(claim, "audit-receipt-missing", startedNanos)
      }
      val auditRecord = audit.read(receipt) match {
        case Right(value) => value
        case Left(_)      => return fail(claim, "audit-readback-failed", startedNanos)
      }
      val answerHash = Hashing.sha256(write(answer))
      val auditBytes = write(auditRecord).getBytes(StandardCharsets.UTF_8)
      val evidence =
        result.evidenceBundle.toVector.flatMap(_.items).map(v => v.evidenceId -> writeJs(v)).toMap
      val ids = evidence.keySet
      val claims = answer.response.toVector.flatMap(_.claims)
      if (
        result.auditFailure.nonEmpty || auditRecord.requestId != requestId || auditRecord.traceId != traceId ||
        auditRecord.queryId != r.queryId || !auditRecord.answerHash.contains(answerHash) ||
        receipt.bytes != auditBytes.length.toLong || receipt.sha256 != Hashing.sha256(auditBytes) ||
        auditRecord.disposition != answer.disposition || auditRecord.evidenceIds.toSet != ids ||
        claims.exists(_.evidenceIds.exists(id => !ids.contains(id)))
      )
        return fail(claim, "audit-binding-mismatch", startedNanos)
      val explain = Obj(
        "queryPlan" -> auditRecord.queryPlan.map(writeJs(_)).getOrElse(Null),
        "stageOutcomes" -> Arr.from(auditRecord.stageOutcomes.map(writeJs(_))),
        "verificationStatus" -> auditRecord.verificationStatus
          .map(v => Str(v.toString))
          .getOrElse(Null),
        "evidenceIds" -> Arr.from(auditRecord.evidenceIds.map(Str(_))),
        "auditReceipt" -> Obj(
          "recordId" -> receipt.recordId,
          "sha256" -> receipt.sha256,
          "bytes" -> Num(receipt.bytes.toDouble)
        )
      )
      query.constraints.retrievalMode.foreach { mode =>
        explain("requestedRetrievalMode") = Str(mode.wireName)
        RetrievalStageProjection
          .actualRetrievalStages(auditRecord.stageOutcomes, Some(mode))
          .foreach(stages => explain("actualRetrievalStages") = stages)
      }
      val completion = StoredCompletion(
        Obj(
          "outcome" -> writeJs(answer),
          "evidenceBundle" -> result.evidenceBundle
            .map(v => EvidenceProjection.safe(writeJs(v)))
            .getOrElse(Null),
          "explain" -> explain,
          "includeEvidence" -> Bool(query.includeEvidence),
          "includeUncertainty" -> Bool(query.includeUncertainty),
          "traceId" -> Str(traceId)
        ),
        evidence
      )
      if (!stillOwner.get()) {
        recordWorkerOutcome(ProductionWorkerOutcome.Uncertain, startedNanos)
        return Right(Some(StoredJobState.Uncertain))
      }
      state.finish(
        r.callerId,
        r.jobId,
        workerId,
        claim.fencingToken,
        clock.instant(),
        completion
      ) match {
        case FencedWriteResult.Updated(_) =>
          val evidenceBytes = evidence.valuesIterator
            .map(v => writeJs(v).render().getBytes(StandardCharsets.UTF_8).length.toLong)
            .sum
          safeRecordTelemetry(
            ProductionTelemetryEvent(
              ProductionServiceRole.Worker,
              ProductionOperation.WorkerRpc,
              "2xx",
              TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos),
              bodyText.getBytes(StandardCharsets.UTF_8).length.toLong,
              auditBytes.length.toLong,
              evidenceBytes = evidenceBytes,
              tokenUsage = auditRecord.tokenUsage,
              answerDisposition = Some(answer.disposition),
              workerOutcome = Some(ProductionWorkerOutcome.Succeeded)
            )
          )
          Right(Some(StoredJobState.Succeeded))
        case FencedWriteResult.Conflict | FencedWriteResult.Missing =>
          recordWorkerOutcome(ProductionWorkerOutcome.Uncertain, startedNanos)
          Right(Some(StoredJobState.Uncertain))
        case _ =>
          recordWorkerOutcome(ProductionWorkerOutcome.Uncertain, startedNanos)
          Left("terminal-state-write-failed")
      }
    } catch {
      case _: InterruptedException =>
        recordWorkerOutcome(ProductionWorkerOutcome.Cancelled, startedNanos)
        Thread.currentThread().interrupt()
        Left("worker-cancelled")
      case NonFatal(_) => fail(claim, "workflow-failed", startedNanos)
    } finally pulse.cancel(false)
  }

  private def fail(
      claim: FencedClaim,
      code: String,
      startedNanos: Long
  ): Either[String, Option[StoredJobState]] =
    state.fail(
      claim.reservation.callerId,
      claim.reservation.jobId,
      workerId,
      claim.fencingToken,
      clock.instant(),
      code
    ) match {
      case FencedWriteResult.Updated(_) =>
        recordWorkerOutcome(ProductionWorkerOutcome.Failed, startedNanos)
        Right(Some(StoredJobState.Failed))
      case FencedWriteResult.Conflict | FencedWriteResult.Missing =>
        recordWorkerOutcome(ProductionWorkerOutcome.Uncertain, startedNanos)
        Right(Some(StoredJobState.Uncertain))
      case _ =>
        recordWorkerOutcome(ProductionWorkerOutcome.Uncertain, startedNanos)
        Left("terminal-state-write-failed")
    }

  private def recordWorkerOutcome(outcome: ProductionWorkerOutcome, startedNanos: Long): Unit =
    safeRecordTelemetry(
      ProductionTelemetryEvent(
        ProductionServiceRole.Worker,
        ProductionOperation.WorkerRpc,
        if (outcome == ProductionWorkerOutcome.Uncertain) "timeout" else "5xx",
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos).max(0L),
        0L,
        0L,
        workerOutcome = Some(outcome)
      )
    )

  private def safeRecordTelemetry(event: ProductionTelemetryEvent): Unit =
    try telemetry.record(event)
    catch { case NonFatal(_) => () }

  override def close(): Unit = { heartbeat.shutdownNow(); () }
}

/** Internal worker HTTP command. Ownership is taken from the server-validated delegated principal,
  * never from the RPC body.
  */
final class ProductionWorkerRpcOperations(
    coordinator: ProductionDurableWorkerCoordinator,
    queries: Option[ProductionDurableQueryCoordinator] = None,
    maxQueryBytes: Int = 256 * 1024
) extends ProductionWorkerOperations {
  require(coordinator != null && maxQueryBytes > 0 && maxQueryBytes <= 256 * 1024)
  override def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = try {
    val root = ujson.read(new String(call.body, StandardCharsets.UTF_8)) match {
      case value: Obj if value.obj.keySet == Set("operation", "deadline", "payload") => value
      case _                                                                         =>
        return Left(ApiError(400, "INVALID_RPC", "Worker RPC request has an invalid shape."))
    }
    val operation = root("operation") match {
      case Str(value)
          if Set(
            "process",
            "submit",
            "readJob",
            "readJobResult",
            "readEvidence",
            "readQueryEvidence",
            "readResult",
            "explain"
          ).contains(value) =>
        value
      case _ =>
        return Left(ApiError(404, "UNKNOWN_WORKER_OPERATION", "Worker operation is not supported."))
    }
    val deadline = root("deadline") match {
      case Str(value) =>
        val parsed = java.time.Instant.parse(value)
        if (!parsed.isAfter(java.time.Instant.now()) || parsed.isAfter(call.deadline))
          return Left(
            ApiError(400, "INVALID_RPC_DEADLINE", "RPC deadline exceeds the request budget.")
          )
        parsed
      case _ => return Left(ApiError(400, "INVALID_RPC_DEADLINE", "RPC deadline is invalid."))
    }
    val payload = root("payload") match {
      case value: Obj => value
      case _ => return Left(ApiError(400, "INVALID_RPC", "Worker payload has an invalid shape."))
    }
    if (!Set("service:query", "service:worker").contains(call.caller.principalId))
      return Left(ApiError(403, "FORBIDDEN", "Worker RPC caller is not a configured service role."))
    val delegated = call.effectivePrincipal
    if (delegated == null || !delegated.matches("[A-Za-z0-9._:-]{1,128}"))
      return Left(ApiError(403, "FORBIDDEN", "Worker RPC delegation is invalid."))

    if (operation != "process") {
      val queryCoordinator = queries match {
        case Some(value) => value
        case None        =>
          return Left(
            ApiError(
              503,
              "WORKER_QUERY_UNAVAILABLE",
              "Durable query state is unavailable.",
              retryable = true
            )
          )
      }
      val scope = operation match {
        case "submit" => "query:write"
        case _        => "query:read"
      }
      val caller = Caller(delegated, Set(scope))
      val requestId = payload.obj
        .get("requestId")
        .collect { case Str(v) => v }
        .filter(_.length <= 128)
        .getOrElse("worker-rpc-" + call.requestId)
      val traceId = payload.obj
        .get("traceId")
        .collect { case Str(v) => v }
        .filter(_.length <= 128)
        .getOrElse(call.traceId)
      val queryCall = operation match {
        case "submit" =>
          if (payload.obj.keySet != Set("body", "idempotencyKey", "requestId", "traceId"))
            return Left(ApiError(400, "INVALID_RPC", "Query submit payload has an invalid shape."))
          val body = payload("body") match {
            case Str(value) if value.getBytes(StandardCharsets.UTF_8).length <= maxQueryBytes =>
              value.getBytes(StandardCharsets.UTF_8)
            case _ =>
              return Left(
                ApiError(413, "REQUEST_TOO_LARGE", "Query body exceeds its configured limit.")
              )
          }
          val key = payload("idempotencyKey") match {
            case Str(value) if value.matches("[A-Za-z0-9._:-]{1,128}") => value
            case _                                                     =>
              return Left(ApiError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key is invalid."))
          }
          ProductionHttpCall(
            ProductionServiceRole.Query,
            ProductionOperation.QuerySubmit,
            "POST",
            "/v1/query",
            body,
            caller,
            delegated,
            traceId,
            requestId,
            Some(key),
            deadline
          )
        case "readJob" =>
          if (payload.obj.keySet != Set("jobId"))
            return Left(ApiError(400, "INVALID_RPC", "Job payload has an invalid shape."))
          ProductionHttpCall(
            ProductionServiceRole.Query,
            ProductionOperation.JobRead,
            "GET",
            "/v1/jobs/" + payload("jobId").str,
            Array.emptyByteArray,
            caller,
            delegated,
            traceId,
            requestId,
            None,
            deadline
          )
        case "readJobResult" =>
          if (payload.obj.keySet != Set("jobId"))
            return Left(ApiError(400, "INVALID_RPC", "Job result payload has an invalid shape."))
          ProductionHttpCall(
            ProductionServiceRole.Query,
            ProductionOperation.JobResultRead,
            "GET",
            "/v1/jobs/" + payload("jobId").str + "/result",
            Array.emptyByteArray,
            caller,
            delegated,
            traceId,
            requestId,
            None,
            deadline
          )
        case "readEvidence" =>
          if (payload.obj.keySet != Set("evidenceId"))
            return Left(ApiError(400, "INVALID_RPC", "Evidence payload has an invalid shape."))
          ProductionHttpCall(
            ProductionServiceRole.Query,
            ProductionOperation.EvidenceRead,
            "GET",
            "/v1/evidence/" + payload("evidenceId").str,
            Array.emptyByteArray,
            caller,
            delegated,
            traceId,
            requestId,
            None,
            deadline
          )
        case "readQueryEvidence" =>
          if (payload.obj.keySet != Set("queryId"))
            return Left(ApiError(400, "INVALID_RPC", "Evidence payload has an invalid shape."))
          ProductionHttpCall(
            ProductionServiceRole.Query,
            ProductionOperation.QueryEvidenceRead,
            "GET",
            "/v1/queries/" + payload("queryId").str + "/evidence",
            Array.emptyByteArray,
            caller,
            delegated,
            traceId,
            requestId,
            None,
            deadline
          )
        case "readResult" =>
          if (payload.obj.keySet != Set("queryId"))
            return Left(ApiError(400, "INVALID_RPC", "Result payload has an invalid shape."))
          ProductionHttpCall(
            ProductionServiceRole.Query,
            ProductionOperation.QueryResultRead,
            "GET",
            "/v1/query-results/" + payload("queryId").str,
            Array.emptyByteArray,
            caller,
            delegated,
            traceId,
            requestId,
            None,
            deadline
          )
        case "explain" =>
          if (payload.obj.keySet != Set("queryId"))
            return Left(ApiError(400, "INVALID_RPC", "Explain payload has an invalid shape."))
          ProductionHttpCall(
            ProductionServiceRole.Query,
            ProductionOperation.Explain,
            "GET",
            "/v1/explain/" + payload("queryId").str,
            Array.emptyByteArray,
            caller,
            delegated,
            traceId,
            requestId,
            None,
            deadline
          )
        case _ =>
          return Left(
            ApiError(404, "UNKNOWN_WORKER_OPERATION", "Worker operation is not supported.")
          )
      }
      val result = operation match {
        case "submit"            => queryCoordinator.submit(queryCall)
        case "readJob"           => queryCoordinator.readJob(queryCall)
        case "readJobResult"     => queryCoordinator.readJobResult(queryCall)
        case "readEvidence"      => queryCoordinator.readEvidence(queryCall)
        case "readQueryEvidence" => queryCoordinator.readQueryEvidence(queryCall)
        case "readResult"        => queryCoordinator.readResult(queryCall)
        case "explain"           => queryCoordinator.explain(queryCall)
        case _                   =>
          Left(ApiError(404, "UNKNOWN_WORKER_OPERATION", "Worker operation is not supported."))
      }
      return Right(encodeRemoteResult(result, traceId))
    }
    val jobId = payload("jobId") match {
      case Str(value)
          if value.matches(
            "^job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
          ) =>
        value
      case _ => return Left(ApiError(400, "INVALID_JOB_ID", "Job ID is invalid."))
    }
    coordinator.process(call.effectivePrincipal, jobId) match {
      case Left(_) =>
        Left(
          ApiError(
            503,
            "WORKER_STATE_UNAVAILABLE",
            "Worker could not update durable job state.",
            retryable = true
          )
        )
      case Right(None) =>
        Right(
          ProductionHttpResponse(
            200,
            "{\"state\":\"not_claimed\"}".getBytes(StandardCharsets.UTF_8)
          )
        )
      case Right(Some(state)) =>
        val body = Obj("state" -> state.toString.toUpperCase(java.util.Locale.ROOT))
          .render()
          .getBytes(StandardCharsets.UTF_8)
        Right(ProductionHttpResponse(200, body))
    }
  } catch {
    case NonFatal(_) => Left(ApiError(400, "INVALID_RPC", "Worker RPC request is malformed."))
  }

  private def encodeRemoteResult(
      result: Either[ApiError, ProductionHttpResponse],
      traceId: String
  ): ProductionHttpResponse = {
    val (status, body) = result match {
      case Right(response) =>
        response.status -> ujson.read(new String(response.body, StandardCharsets.UTF_8))
      case Left(error) =>
        val value = Obj(
          "error" -> error.code,
          "message" -> error.message,
          "traceId" -> traceId,
          "retryable" -> error.retryable,
          "resource" -> error.resource.map(upickle.default.writeJs(_)).getOrElse(Null)
        )
        error.status -> value
    }
    ProductionHttpResponse(
      200,
      Obj("status" -> status, "body" -> body).render().getBytes(StandardCharsets.UTF_8)
    )
  }
}

/** Long-running, single-consumer SQS adapter. Poison messages are left for configured redrive; jobs
  * are acknowledged only after durable terminal state is read back exactly.
  */
final class ProductionDurableWorkerConsumer(
    queue: DurableJobDeliveryPort,
    worker: ProductionDurableWorkerCoordinator,
    businessId: String,
    sourceId: String,
    runId: String,
    visibilitySeconds: Int = 180,
    semanticIngester: Option[SemanticManifestIngester] = None,
    acceptSemanticChunks: Boolean = false,
    telemetry: Option[BoundedProductionTelemetry] = None
) extends AutoCloseable {
  require(
    queue != null && worker != null && businessId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,255}")
  )
  require(
    sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}") && runId.matches(
      "[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
    )
  )
  require(visibilitySeconds >= 1 && visibilitySeconds <= 180)
  require(!acceptSemanticChunks || semanticIngester.nonEmpty)
  private val running = new AtomicBoolean(false)
  private val workAdmissionLock = new Object
  private var draining = false
  private val thread = new Thread(() => consume(), "scholarchain-production-sqs-worker")
  private val workers = new ThreadPoolExecutor(
    5,
    5,
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](10),
    (task: Runnable) => {
      val workerThread = new Thread(task, "scholarchain-production-sqs-delivery")
      workerThread.setDaemon(true); workerThread
    },
    new ThreadPoolExecutor.AbortPolicy()
  )
  thread.setDaemon(true)

  def start(): Unit = {
    if (!running.compareAndSet(false, true))
      throw IllegalStateException("worker consumer already started")
    try thread.start()
    catch { case NonFatal(error) => running.set(false); throw error }
  }
  def isRunning: Boolean = running.get() && thread.isAlive && !workers.isShutdown

  /** Prevent another receive cycle during process drain; in-flight deliveries keep their normal
    * durable outcome handling until the bounded shutdown deadline.
    */
  def stopAdmission(): Unit = {
    workAdmissionLock.synchronized {
      draining = true
      running.set(false)
    }
    thread.interrupt()
  }

  /** Shut down accepted deliveries against the process drain deadline; the return value is a
    * conservative count of tasks that had not completed at that deadline.
    */
  def awaitDrain(deadlineNanos: Long): Int = {
    workers.shutdown()
    val remaining = (deadlineNanos - System.nanoTime()).max(0L)
    val terminated = try workers.awaitTermination(remaining, TimeUnit.NANOSECONDS)
    catch { case _: InterruptedException => Thread.currentThread().interrupt(); false }
    if (terminated) 0
    else {
      val unfinished = workers.getActiveCount + workers.getQueue.size()
      workers.shutdownNow()
      unfinished
    }
  }

  /** One bounded receive and batch pass, useful for integration and recovery control. */
  def pollOnce(): Either[String, Int] = if (acceptSemanticChunks) pollMixedOnce()
  else
    queue.receive() match {
      case DurableDeliveryPoll.Empty                          => Right(0)
      case DurableDeliveryPoll.Uncertain                      => Left("queue-receive-uncertain")
      case DurableDeliveryPoll.Failed(_)                      => Left("queue-receive-failed")
      case DurableDeliveryPoll.Batch(deliveries, poisonCount) =>
        var failed = poisonCount
        val tasks = deliveries.map { delivery =>
          workAdmissionLock.synchronized {
            if (draining) { failed += 1; None }
            else
              try
                Some(
                  workers.submit(() =>
                    worker.processDelivery(
                      delivery,
                      queue,
                      businessId,
                      sourceId,
                      runId,
                      visibilitySeconds
                    )
                  )
                )
              catch { case _: RejectedExecutionException => failed += 1; None }
          }
        }
        var completed = 0
        tasks.flatten.foreach { task =>
          val result = try task.get(125L, TimeUnit.SECONDS)
          catch {
            case _: TimeoutException =>
              task.cancel(true); failed += 1; Left("worker-deadline-exceeded")
            case NonFatal(_) => failed += 1; Left("worker-task-failed")
          }
          result match {
            case Right(Some(StoredJobState.Succeeded | StoredJobState.Failed)) => completed += 1
            case Right(_)                                                      => ()
            case Left(_)                                                       => failed += 1
          }
        }
        if (failed > 0) Left("queue-batch-had-unsettled-deliveries") else Right(completed)
    }

  private def pollMixedOnce(): Either[String, Int] = queue.receiveMixed() match {
    case DurableMixedDeliveryPoll.Empty     => Right(0)
    case DurableMixedDeliveryPoll.Uncertain => Left("queue-receive-uncertain")
    case DurableMixedDeliveryPoll.Failed(_) => Left("queue-receive-failed")
    case DurableMixedDeliveryPoll.Batch(queries, semantic, poisonCount) =>
      var failed = poisonCount
      if (poisonCount > 0) telemetry.foreach(_.semanticChunkPoisoned(poisonCount))
      var completed = 0
      queries.foreach { delivery =>
        val result = try
          worker.processDelivery(
            delivery,
            queue,
            businessId,
            sourceId,
            runId,
            visibilitySeconds
          )
        catch { case NonFatal(_) => Left("worker-task-failed") }
        result match {
          case Right(Some(StoredJobState.Succeeded | StoredJobState.Failed)) => completed += 1
          case Right(_)                                                      => ()
          case Left(_)                                                       => failed += 1
        }
      }
      semantic.foreach { delivery =>
        telemetry.foreach(_.semanticChunkStarted())
        try {
          val task = workers.submit(() => semanticIngester.get.ingest(delivery.manifest))
          val report = try Some(task.get(30L, TimeUnit.SECONDS))
          catch {
            case _: TimeoutException => task.cancel(true); failed += 1; None
            case NonFatal(_)         => failed += 1; None
          }
          report.foreach { value =>
            telemetry.foreach(_.semanticChunkAttempted(value.attempted, value.retries))
            val terminalSuccess = value.results.nonEmpty && value.results.forall(r =>
              r.outcome == SemanticOutcome.Completed || r.outcome == SemanticOutcome.SkippedUnchanged
            )
            if (terminalSuccess) queue.acknowledge(delivery) match {
              case DurableDeliveryMutation.Applied =>
                completed += 1
                telemetry.foreach(
                  _.semanticChunkSucceeded(
                    value.results.forall(_.outcome == SemanticOutcome.SkippedUnchanged)
                  )
                )
              case _ => failed += 1
            }
            else failed += 1
          }
        } finally telemetry.foreach(_.semanticChunkFinished())
      }
      if (failed > 0) Left("queue-batch-had-unsettled-deliveries") else Right(completed)
  }

  private def consume(): Unit = {
    try {
      while (running.get()) {
        pollOnce() match {
          case Right(0) =>
            try Thread.sleep(100L)
            catch {
              case _: InterruptedException => Thread.currentThread().interrupt(); running.set(false)
            }
          case Right(_) => ()
          case Left(_)  =>
            try Thread.sleep(1000L)
            catch {
              case _: InterruptedException => Thread.currentThread().interrupt(); running.set(false)
            }
        }
      }
    } catch { case NonFatal(_) => () }
    finally running.set(false)
  }

  override def close(): Unit = {
    running.set(false)
    thread.interrupt()
    try thread.join(5000L)
    catch { case _: InterruptedException => Thread.currentThread().interrupt() }
    workers.shutdownNow()
    try workers.awaitTermination(5L, TimeUnit.SECONDS)
    catch { case _: InterruptedException => Thread.currentThread().interrupt() }
  }
}
