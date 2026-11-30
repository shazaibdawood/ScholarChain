package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.time.{Clock, Instant}
import java.util.UUID
import java.util.concurrent.{Future, ScheduledThreadPoolExecutor, ThreadFactory, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import ujson.*
import upickle.default.{write, writeJs}

final case class ServiceReply(status: Int, value: Value)

/** Query submission, idempotency, workflow execution, audit binding, and durable completion. */
final class QueryApplicationService(
    config: ServiceConfig,
    workflow: RuntimeCollaborationWorkflow,
    audit: RuntimeAuditPort,
    state: ServiceStatePort,
    work: BoundedWorkExecutor,
    dependencies: ServiceDependencyGuard,
    metrics: ServiceMetrics,
    clock: Clock = Clock.systemUTC(),
    links: ServiceLinkBases = ServiceLinkBases.sameProcess
) {
  private final class ActiveExecution(val caller: Caller, val deadline: Instant) {
    val started = new AtomicBoolean(false)
    val handled = new AtomicBoolean(false)
    val timeoutRecorded = new AtomicBoolean(false)
    @volatile var future: Future[StoredJobState] = null
  }
  private val active = new java.util.concurrent.ConcurrentHashMap[String, ActiveExecution]()
  private val watchdogIds = new AtomicLong(0L)
  private val watchdog = new ScheduledThreadPoolExecutor(
    1,
    new ThreadFactory {
      override def newThread(task: Runnable): Thread = {
        val thread =
          new Thread(task, s"scholarchain-deadline-watchdog-${watchdogIds.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    }
  )
  watchdog.setRemoveOnCancelPolicy(true)
  watchdog.setExecuteExistingDelayedTasksAfterShutdownPolicy(false)
  private val watchdogTask = watchdog.scheduleAtFixedRate(
    new Runnable { override def run(): Unit = expireDueWork() },
    50L,
    50L,
    TimeUnit.MILLISECONDS
  )

  def submit(
      caller: Caller,
      requestId: String,
      traceId: String,
      key: String,
      query: QuerySubmission
  ): Either[ApiError, ServiceReply] = {
    val now = clock.instant()
    val asynchronous = query.asynchronous
    val deadline = now.plusMillis(
      if (asynchronous) config.asyncJobDeadlineMillis.toLong else config.syncDeadlineMillis.toLong
    )
    val queryLabel = "q" + UUID.randomUUID().toString.replace("-", "").take(31)
    val queryId = Identifiers.query(queryLabel)
    val jobId = "job-" + UUID.randomUUID().toString
    val reservation = dependencies.call[ReserveResult](
      "state",
      now.plusMillis(config.dependencyDeadlineMillis.toLong),
      isFailure = _ == ReserveResult.Failed
    ) {
      state.reserve(
        caller.principalId,
        "POST:/v1/query",
        key,
        digest(query),
        queryId,
        jobId,
        now,
        now.plusMillis(config.jobRetentionMillis),
        Some(deadline)
      )
    }
    reservation match {
      case Left(error)                   => Left(error)
      case Right(ReserveResult.Conflict) =>
        Left(
          ApiError(
            409,
            "IDEMPOTENCY_CONFLICT",
            "Idempotency key was already used with a different request."
          )
        )
      case Right(ReserveResult.Capacity) =>
        Left(
          ApiError(
            429,
            "STATE_CAPACITY_EXCEEDED",
            "Query state capacity is full.",
            retryable = true
          )
        )
      case Right(ReserveResult.Failed) =>
        Left(
          ApiError(
            503,
            "STATE_STORE_UNAVAILABLE",
            "Query state could not be stored.",
            retryable = true
          )
        )
      case Right(ReserveResult.Replay(existing)) => replay(existing, caller)
      case Right(ReserveResult.Created(created)) =>
        val execution = new ActiveExecution(caller, deadline)
        active.put(created.jobId, execution)
        val submitted = work.submit(deadline, clock) {
          execution.started.set(true)
          try processQuery(created, requestId, traceId, query, caller)
          finally active.remove(created.jobId)
        }
        submitted match {
          case Left(error) =>
            active.remove(created.jobId, execution)
            transition(
              caller,
              created.jobId,
              StoredJobState.Queued,
              StoredJobState.Failed,
              Some("admission"),
              Some(error.code.toLowerCase(java.util.Locale.ROOT))
            )
            Left(withJobResource(error, created))
          case Right(future) if asynchronous =>
            execution.future = future
            metrics.setQueueDepth(work.queueDepth)
            Right(ServiceReply(202, acceptedResponse(created)))
          case Right(future) =>
            execution.future = future
            val reply = work.await(future, deadline, clock) match {
              case Right(StoredJobState.Succeeded) =>
                getJob(caller, created.jobId)
                  .flatMap {
                    case Some(done) => Right(ServiceReply(200, queryResponse(done)))
                    case None       =>
                      Left(
                        ApiError(
                          503,
                          "STATE_STORE_UNAVAILABLE",
                          "Query result could not be read back.",
                          retryable = true
                        )
                      )
                  }
                  .left
                  .map(withJobResource(_, created))
              case Right(StoredJobState.Uncertain) =>
                Left(
                  ApiError(
                    504,
                    "OUTCOME_UNCERTAIN",
                    "Query completed without a verified durable result.",
                    retryable = false,
                    resource = Some(jobResource(created))
                  )
                )
              case Right(_) =>
                Left(
                  ApiError(
                    502,
                    "WORKFLOW_FAILED",
                    "Query workflow failed.",
                    retryable = false,
                    resource = Some(jobResource(created))
                  )
                )
              case Left(error) =>
                markUncertain(caller, created.jobId, "request-deadline")
                active.remove(created.jobId, execution)
                recordTimeout(execution)
                if (error.status == 504)
                  Left(
                    ApiError(
                      504,
                      "OUTCOME_UNCERTAIN",
                      "Query exceeded its deadline; inspect the job before retrying.",
                      retryable = false,
                      resource = Some(jobResource(created))
                    )
                  )
                else Left(withJobResource(error, created))
            }
            metrics.setQueueDepth(work.queueDepth)
            metrics.setActiveWorkers(work.activeWorkers)
            reply
        }
    }
  }

  private def expireDueWork(): Unit = {
    val now = clock.instant()
    val expired = active
      .entrySet()
      .asScala
      .iterator
      .collect {
        case entry
            if !now.isBefore(entry.getValue.deadline) &&
              entry.getValue.future != null && entry.getValue.handled.compareAndSet(false, true) =>
          (entry.getKey, entry.getValue)
      }
      .toVector
    expired.foreach { case (jobId, execution) =>
      execution.future.cancel(true)
      if (!execution.started.get()) active.remove(jobId, execution)
    }
    expired.foreach { case (jobId, execution) =>
      markUncertain(execution.caller, jobId, "job-deadline")
      recordTimeout(execution)
    }
  }

  private def recordTimeout(execution: ActiveExecution): Unit =
    if (execution.timeoutRecorded.compareAndSet(false, true)) metrics.timeout()

  def close(deadline: Instant): Boolean = {
    watchdogTask.cancel(true)
    watchdog.shutdownNow()
    active.asScala.foreach { case (jobId, execution) =>
      if (clock.instant().isBefore(deadline)) {
        val future = execution.future
        if (future != null) future.cancel(true)
        if (!execution.started.get()) active.remove(jobId, execution)
        markUncertainUntil(execution.caller, jobId, "service-shutdown", deadline)
      }
    }
    val workDone = work.close(deadline)
    val dependenciesDone = dependencies.close(deadline)
    val remaining = java.time.Duration.between(clock.instant(), deadline).toNanos
    val watchdogDone = try
      remaining > 0L && watchdog.awaitTermination(remaining, TimeUnit.NANOSECONDS)
    catch { case _: InterruptedException => Thread.currentThread().interrupt(); false }
    workDone && dependenciesDone && watchdogDone
  }

  def close(): Unit = { close(clock.instant().plusSeconds(2)); () }

  def getJob(caller: Caller, jobId: String): Either[ApiError, Option[ServiceReservation]] =
    dependencies
      .call[Either[StorageFailure, Option[ServiceReservation]]](
        "state",
        clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong),
        maxAttempts = config.maxReadAttempts,
        isFailure = _.isLeft,
        retryable = { case Left(f) => f.retryable && !f.outcomeUncertain; case _ => false }
      ) {
        state.getJob(caller.principalId, jobId)
      }
      .flatMap {
        case Left(failure)      => Left(storageError(failure))
        case Right(None)        => Right(None)
        case Right(Some(value)) => settleExpired(value, caller).map(Some(_))
      }

  def getQuery(caller: Caller, queryId: String): Either[ApiError, Option[ServiceReservation]] =
    dependencies
      .call[Either[StorageFailure, Option[ServiceReservation]]](
        "state",
        clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong),
        maxAttempts = config.maxReadAttempts,
        isFailure = _.isLeft,
        retryable = { case Left(f) => f.retryable && !f.outcomeUncertain; case _ => false }
      ) {
        state.getQuery(caller.principalId, queryId)
      }
      .flatMap {
        case Left(failure)      => Left(storageError(failure))
        case Right(None)        => Right(None)
        case Right(Some(value)) => settleExpired(value, caller).map(Some(_))
      }

  def readEvidence(caller: Caller, evidenceId: String): Either[ApiError, Option[Value]] =
    dependencies
      .call[Either[StorageFailure, Option[Value]]](
        "state",
        clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong),
        maxAttempts = config.maxReadAttempts,
        isFailure = _.isLeft,
        retryable = { case Left(f) => f.retryable && !f.outcomeUncertain; case _ => false }
      ) {
        state.readEvidence(caller.principalId, evidenceId)
      }
      .flatMap {
        case Left(failure) => Left(storageError(failure))
        case Right(value)  => Right(value)
      }

  private def replay(
      raw: ServiceReservation,
      caller: Caller
  ): Either[ApiError, ServiceReply] = {
    settleExpired(raw, caller).left.map(withJobResource(_, raw)).flatMap { reservation =>
      reservation.state match {
        case StoredJobState.Succeeded => Right(ServiceReply(200, queryResponse(reservation)))
        case StoredJobState.Queued | StoredJobState.Running =>
          Right(ServiceReply(202, acceptedResponse(reservation)))
        case StoredJobState.Failed =>
          Left(
            ApiError(
              502,
              "WORKFLOW_FAILED",
              "Query workflow failed.",
              retryable = false,
              resource = Some(jobResource(reservation))
            )
          )
        case StoredJobState.Uncertain =>
          Left(
            ApiError(
              504,
              "OUTCOME_UNCERTAIN",
              "Query exceeded its deadline; check the job state before retrying.",
              retryable = false,
              resource = Some(jobResource(reservation))
            )
          )
      }
    }
  }

  private def processQuery(
      reservation: ServiceReservation,
      requestId: String,
      traceId: String,
      query: QuerySubmission,
      caller: Caller
  ): StoredJobState = {
    val deadline = reservation.deadlineAt.getOrElse(reservation.expiresAt)
    if (!clock.instant().isBefore(deadline)) {
      markUncertain(caller, reservation.jobId, "deadline-before-start")
      return StoredJobState.Uncertain
    }
    transition(
      caller,
      reservation.jobId,
      StoredJobState.Queued,
      StoredJobState.Running,
      Some("workflow"),
      None
    ) match {
      case Right(TransitionResult.Updated(_)) => ()
      case _                                  =>
        return getJob(caller, reservation.jobId).toOption.flatten
          .map(_.state)
          .getOrElse(StoredJobState.Uncertain)
    }
    val result = try
      workflow.execute(
        RuntimeQueryRequest(
          requestId,
          traceId,
          reservation.queryId,
          query.question,
          query.constraints
        )
      )
    catch {
      case NonFatal(_) =>
        transition(
          caller,
          reservation.jobId,
          StoredJobState.Running,
          StoredJobState.Failed,
          Some("workflow"),
          Some("workflow-failed")
        )
        return StoredJobState.Failed
    }
    if (!clock.instant().isBefore(deadline)) {
      markUncertain(caller, reservation.jobId, "workflow-deadline")
      return StoredJobState.Uncertain
    }
    val (outcome, receipt) = (result.outcome, result.auditReceipt)
    if (result.auditFailure.nonEmpty || outcome.isEmpty || receipt.isEmpty) {
      metrics.auditFailure()
      transition(
        caller,
        reservation.jobId,
        StoredJobState.Running,
        StoredJobState.Failed,
        Some("audit"),
        Some("audit-verification-failed")
      )
      return StoredJobState.Failed
    }
    val readBack = dependencies.call[Either[StorageFailure, RuntimeAuditRecord]](
      "audit",
      deadline,
      maxAttempts = config.maxReadAttempts,
      isFailure = _.isLeft,
      retryable = { case Left(f) => f.retryable && !f.outcomeUncertain; case _ => false }
    ) {
      audit.read(receipt.get)
    } match {
      case Right(Right(record)) => record
      case _                    =>
        metrics.auditFailure()
        transition(
          caller,
          reservation.jobId,
          StoredJobState.Running,
          StoredJobState.Failed,
          Some("audit-readback"),
          Some("audit-readback-failed")
        )
        return StoredJobState.Failed
    }
    val answer = outcome.get
    val expectedHash = Hashing.sha256(write(answer))
    val auditBytes = write(readBack).getBytes(java.nio.charset.StandardCharsets.UTF_8)
    val evidenceItems = result.evidenceBundle.toVector.flatMap(_.items)
    val evidenceById = evidenceItems.map(item => item.evidenceId -> writeJs(item)).toMap
    metrics.addEvidenceBytes(
      evidenceById.values
        .map(v => ujson.write(v).getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong)
        .sum
    )
    val ids = evidenceById.keySet
    val claims = answer.response.toVector.flatMap(_.claims)
    val bindingOk = readBack.requestId == requestId && readBack.traceId == traceId &&
      readBack.queryId == reservation.queryId && readBack.answerHash.contains(expectedHash) &&
      receipt.get.bytes == auditBytes.length.toLong && receipt.get.sha256 == Hashing.sha256(
        auditBytes
      ) &&
      readBack.disposition == answer.disposition && readBack.evidenceIds.toSet == ids &&
      claims.forall(_.evidenceIds.forall(ids.contains))
    if (!bindingOk) {
      metrics.auditFailure()
      transition(
        caller,
        reservation.jobId,
        StoredJobState.Running,
        StoredJobState.Failed,
        Some("audit-binding"),
        Some("audit-binding-mismatch")
      )
      return StoredJobState.Failed
    }
    val explain = Obj(
      "queryPlan" -> readBack.queryPlan.map(writeJs(_)).getOrElse(Null),
      "stageOutcomes" -> Arr.from(readBack.stageOutcomes.map(writeJs(_))),
      "verificationStatus" -> readBack.verificationStatus.map(v => Str(v.toString)).getOrElse(Null),
      "counters" -> Obj(
        "observedStageCount" -> Num(readBack.stageOutcomes.size),
        "evidenceCount" -> Num(ids.size),
        "verifiedClaimCount" -> (if (
                                   readBack.verificationStatus.contains(VerificationStatus.Verified)
                                 ) Num(claims.size)
                                 else Null)
      ),
      "measurements" -> Obj(
        "modelAttempts" -> Null,
        "modelRetries" -> Null,
        "scoreComponents" -> Null
      ),
      "evidenceIds" -> Arr.from(readBack.evidenceIds.map(Str(_))),
      "modelVersions" -> Arr.from(readBack.modelVersions.map(Str(_))),
      "promptVersions" -> Arr.from(readBack.promptVersions.map(Str(_))),
      "tokenUsage" -> readBack.tokenUsage.map(writeJs(_)).getOrElse(Null),
      "latencyMillis" -> exactJsonInteger(readBack.latencyMillis),
      "auditReceipt" -> Obj(
        "recordId" -> receipt.get.recordId,
        "sha256" -> receipt.get.sha256,
        "bytes" -> Num(receipt.get.bytes.toDouble)
      )
    )
    query.constraints.retrievalMode.foreach { mode =>
      explain("requestedRetrievalMode") = Str(mode.wireName)
      RetrievalStageProjection
        .actualRetrievalStages(readBack.stageOutcomes, Some(mode))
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
      evidenceById
    )
    if (!clock.instant().isBefore(deadline)) {
      markUncertain(caller, reservation.jobId, "before-terminal-write")
      return StoredJobState.Uncertain
    }
    transition(
      caller,
      reservation.jobId,
      StoredJobState.Running,
      StoredJobState.Succeeded,
      Some("complete"),
      None,
      Some(completion)
    ) match {
      case Right(TransitionResult.Updated(_)) =>
        metrics.disposition(answer.disposition, isUncertain = false)
        StoredJobState.Succeeded
      case _ => StoredJobState.Uncertain
    }
  }

  private def settleExpired(
      r: ServiceReservation,
      caller: Caller
  ): Either[ApiError, ServiceReservation] = {
    if (
      r.deadlineAt.exists(deadline => !clock.instant().isBefore(deadline)) &&
      Set(StoredJobState.Queued, StoredJobState.Running).contains(r.state)
    ) {
      transition(
        caller,
        r.jobId,
        r.state,
        StoredJobState.Uncertain,
        Some("deadline-recovery"),
        Some("outcome-uncertain")
      ) match {
        case Left(error)                              => Left(error)
        case Right(TransitionResult.Updated(updated)) =>
          if (
            Set(StoredJobState.Succeeded, StoredJobState.Failed, StoredJobState.Uncertain).contains(
              updated.state
            )
          )
            active.remove(r.jobId)
          Right(updated)
        case Right(TransitionResult.Conflict) | Right(TransitionResult.Missing) =>
          rawGetJob(caller, r.jobId).flatMap {
            case Some(current) =>
              if (
                Set(StoredJobState.Succeeded, StoredJobState.Failed, StoredJobState.Uncertain)
                  .contains(current.state)
              )
                active.remove(r.jobId)
              Right(current)
            case None =>
              Left(
                ApiError(
                  503,
                  "STATE_STORE_UNAVAILABLE",
                  "Job state could not be reloaded after a concurrent transition.",
                  retryable = true
                )
              )
          }
        case Right(TransitionResult.Capacity) | Right(TransitionResult.Failed) =>
          Left(
            ApiError(
              503,
              "STATE_STORE_UNAVAILABLE",
              "Expired job state could not be persisted.",
              retryable = true
            )
          )
      }
    } else Right(r)
  }

  private def markUncertain(caller: Caller, jobId: String, stage: String): Unit =
    markUncertainUntil(
      caller,
      jobId,
      stage,
      clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong)
    )

  private def markUncertainUntil(
      caller: Caller,
      jobId: String,
      stage: String,
      deadline: Instant
  ): Unit =
    rawGetJobUntil(caller, jobId, deadline).toOption.flatten.foreach { r =>
      if (Set(StoredJobState.Queued, StoredJobState.Running).contains(r.state))
        dependencies
          .call[TransitionResult]("state", deadline, isFailure = _ == TransitionResult.Failed) {
            state.transition(
              caller.principalId,
              jobId,
              r.state,
              StoredJobState.Uncertain,
              clock.instant(),
              stage = Some(stage),
              errorCode = Some("outcome-uncertain")
            )
          }
    }

  private def transition(
      caller: Caller,
      jobId: String,
      expected: StoredJobState,
      next: StoredJobState,
      stage: Option[String],
      errorCode: Option[String],
      completion: Option[StoredCompletion] = None
  ): Either[ApiError, TransitionResult] =
    dependencies.call[TransitionResult](
      "state",
      clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong),
      isFailure = _ == TransitionResult.Failed
    ) {
      state.transition(
        caller.principalId,
        jobId,
        expected,
        next,
        clock.instant(),
        completion,
        stage,
        errorCode
      )
    }

  private def rawGetJob(
      caller: Caller,
      jobId: String
  ): Either[ApiError, Option[ServiceReservation]] =
    rawGetJobUntil(
      caller,
      jobId,
      clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong)
    )

  private def rawGetJobUntil(
      caller: Caller,
      jobId: String,
      deadline: Instant
  ): Either[ApiError, Option[ServiceReservation]] =
    dependencies
      .call[Either[StorageFailure, Option[ServiceReservation]]](
        "state",
        deadline,
        maxAttempts = config.maxReadAttempts,
        isFailure = _.isLeft,
        retryable = { case Left(f) => f.retryable && !f.outcomeUncertain; case _ => false }
      ) {
        state.getJob(caller.principalId, jobId)
      }
      .flatMap {
        case Left(failure) => Left(storageError(failure))
        case Right(value)  => Right(value)
      }

  private def storageError(failure: StorageFailure): ApiError =
    if (failure.outcomeUncertain)
      ApiError(
        504,
        "STATE_OUTCOME_UNCERTAIN",
        "State operation outcome is uncertain.",
        retryable = true
      )
    else
      ApiError(
        503,
        "STATE_STORE_UNAVAILABLE",
        "State store is unavailable.",
        retryable = failure.retryable
      )

  private def exactJsonInteger(value: Long): Value =
    if (value >= 0L && value <= 9007199254740991L) Num(value.toDouble) else Null

  private def jobResource(reservation: ServiceReservation): ApiErrorResource =
    ApiErrorResource(
      reservation.queryId,
      reservation.jobId,
      links.jobs(s"/v1/jobs/${reservation.jobId}")
    )

  private def withJobResource(error: ApiError, reservation: ServiceReservation): ApiError =
    error.copy(resource = Some(jobResource(reservation)))

  private def replayBody(reservation: ServiceReservation): Value = Obj(
    "queryId" -> reservation.queryId,
    "mode" -> "asynchronous",
    "jobId" -> reservation.jobId,
    "status" -> reservation.state.toString.toUpperCase(java.util.Locale.ROOT),
    "statusUrl" -> links.jobs(s"/v1/jobs/${reservation.jobId}")
  )

  private def acceptedResponse(reservation: ServiceReservation): Value = replayBody(reservation)

  private def queryResponse(reservation: ServiceReservation): Value = {
    val internal = reservation.completion.map(_.result)
    val answer = internal.map(_("outcome")).getOrElse(Null)
    val includeUncertainty =
      internal.flatMap(_.objOpt.flatMap(_.get("includeUncertainty"))).contains(Bool(true))
    val includeEvidence =
      internal.flatMap(_.objOpt.flatMap(_.get("includeEvidence"))).contains(Bool(true))
    val projected = if (includeUncertainty) answer else stripUncertainty(answer)
    val claims = projected.objOpt
      .flatMap(_.get("response"))
      .flatMap(_.objOpt)
      .flatMap(_.get("claims"))
      .getOrElse(Arr())
    val obj = Obj(
      "queryId" -> reservation.queryId,
      "mode" -> "synchronous",
      "answer" -> projected,
      "claims" -> claims,
      "links" -> Obj(
        "evidence" -> links.evidence(s"/v1/queries/${reservation.queryId}/evidence"),
        "explain" -> links.explain(s"/v1/explain/${reservation.queryId}")
      ),
      "traceId" -> internal
        .flatMap(_.objOpt.flatMap(_.get("traceId")))
        .getOrElse(Str("unavailable"))
    )
    internal
      .flatMap(_.objOpt.flatMap(_.get("explain")))
      .flatMap(_.objOpt.flatMap(_.get("requestedRetrievalMode")))
      .foreach(value => obj("retrievalMode") = value)
    internal
      .flatMap(_.objOpt.flatMap(_.get("explain")))
      .flatMap(_.objOpt.flatMap(_.get("actualRetrievalStages")))
      .foreach(value => obj("actualRetrievalStages") = value)
    if (includeEvidence)
      internal
        .flatMap(_.objOpt.flatMap(_.get("evidenceBundle")))
        .filter(_ != Null)
        .foreach(value => obj("evidence") = EvidenceProjection.safe(value))
    obj
  }

  private def stripUncertainty(value: Value): Value = {
    val copy = ujson.read(ujson.write(value))
    copy.objOpt
      .flatMap(_.get("response"))
      .flatMap(_.objOpt)
      .flatMap(_.get("claims"))
      .foreach(_.arr.foreach(_.obj.remove("uncertainty")))
    copy
  }

  private def digest(query: QuerySubmission): String = QueryRequestIdentity.digest(query)
}

private[services] object QueryRequestIdentity {
  def digest(query: QuerySubmission): String = {
    val canonical = Obj(
      "question" -> query.question,
      "constraints" -> Obj(
        "window" -> query.constraints.window.map(writeJs(_)).getOrElse(Null),
        "topics" -> query.constraints.topics
          .map(v => Arr.from(v.sorted.map(Str(_))))
          .getOrElse(Null),
        "institutions" -> query.constraints.institutions
          .map(v => Arr.from(v.sorted.map(Str(_))))
          .getOrElse(Null),
        "venues" -> query.constraints.venues
          .map(v => Arr.from(v.sorted.map(Str(_))))
          .getOrElse(Null),
        "metric" -> query.constraints.requestedMetric.map(v => Str(v.toString)).getOrElse(Null),
        "required" -> Arr.from(
          query.constraints.requiredOperations.map(_.toString).sorted.map(Str(_))
        ),
        "forbidden" -> Arr.from(
          query.constraints.forbiddenOperations.map(_.toString).sorted.map(Str(_))
        ),
        "graphLimit" -> query.constraints.graphLimit.map(Num(_)).getOrElse(Null),
        "vectorLimit" -> query.constraints.vectorLimit.map(Num(_)).getOrElse(Null),
        "maxPathDepth" -> query.constraints.maxPathDepth.map(Num(_)).getOrElse(Null)
      ),
      "includeEvidence" -> query.includeEvidence,
      "includeScores" -> query.includeScores,
      "includeUncertainty" -> query.includeUncertainty,
      "mode" -> (if (query.asynchronous) "asynchronous" else "synchronous")
    )
    query.constraints.retrievalMode.foreach { mode =>
      canonical("retrievalMode") = Str(mode.wireName)
    }
    Hashing.sha256(CanonicalJson.render(canonical))
  }
}

private[services] object RetrievalStageProjection {
  private val BackendStages = Set(
    "SemanticContextAgent",
    "CollaborationMetricsAgent",
    "PathFinderAgent",
    "CommunityAnalystAgent"
  )

  def actualRetrievalStages(
      stages: Vector[RuntimeStageOutcome],
      requestedMode: Option[RetrievalMode]
  ): Option[Arr] =
    requestedMode.flatMap { _ =>
      val outcomes = stages.filter(stage => BackendStages.contains(stage.stage))
      Option.when(outcomes.nonEmpty)(Arr.from(outcomes.map(writeJs(_))))
    }
}
