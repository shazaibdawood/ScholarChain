package edu.uic.scholarchain.services

import edu.uic.scholarchain.storage.*
import edu.uic.scholarchain.core.RuntimeAuditRecord
import java.nio.charset.StandardCharsets
import java.time.Instant
import scala.collection.mutable
import ujson.*

class ProductionDurableCoordinatorSuite extends munit.FunSuite {
  private val body =
    """{"question":"rank researchers by publication count","constraints":{"yearFrom":1840,"yearTo":1850,"topics":[],"institutions":[],"venues":[]},"analysis":{"rankingMetric":"PUBLICATION_COUNT","includeTeamSize":false,"includeBridgeMetrics":false,"includeCommunities":false,"includePaths":false},"retrieval":{"graphLimit":20,"vectorLimit":20,"maxPathDepth":4},"output":{"includeEvidence":true,"includeScores":false,"includeUncertainty":true},"mode":"asynchronous"}"""
  private val synchronousBody = body.replace("asynchronous", "synchronous")

  test("durable query enqueue reuses a stable idempotent dispatch and scopes reads to owner") {
    val state = new TestState
    var dispatches = 0
    val executions = mutable.Set.empty[String]
    val dispatch = new edu.uic.scholarchain.services.ProductionWorkflowDispatchPort {
      def ensureDispatched(
          callerId: String,
          jobId: String,
          queryId: String,
          requestDigest: String,
          reservationCreatedAt: Instant,
          deadline: Instant
      ): Either[String, Unit] = {
        dispatches += 1
        executions += jobId
        Right(())
      }
    }
    val coordinator = new ProductionDurableQueryCoordinator(
      state,
      dispatch,
      java.time.Duration.ofDays(4),
      java.time.Duration.ofMinutes(3)
    )
    val caller = Caller("query-user", Set("query:write", "query:read"))
    def call(requestId: String) = ProductionHttpCall(
      ProductionServiceRole.Query,
      ProductionOperation.QuerySubmit,
      "POST",
      "/v1/query",
      body.getBytes(StandardCharsets.UTF_8),
      caller,
      caller.principalId,
      "trace-test",
      requestId,
      Some("same-key"),
      Instant.now().plusSeconds(15)
    )
    val first = coordinator.submit(call("request-one")).toOption.get
    val second = coordinator.submit(call("request-two")).toOption.get
    assertEquals(first.status, 202)
    assertEquals(second.status, 202)
    assertEquals(dispatches, 2)
    assertEquals(executions.size, 1)
    val jobId = ujson.read(new String(first.body, StandardCharsets.UTF_8))("jobId").str
    val jobCall = call("request-three").copy(
      operation = ProductionOperation.JobRead,
      method = "GET",
      path = s"/v1/jobs/$jobId",
      body = Array.emptyByteArray
    )
    assertEquals(coordinator.readJob(jobCall).toOption.get.status, 200)
    val forgedOwner = jobCall.copy(caller = Caller("other-user", Set("query:read")))
    assertEquals(coordinator.readJob(forgedOwner).left.toOption.get.status, 404)
  }

  test("durable idempotency conflicts when only the explicit retrieval mode changes") {
    val state = new TestState
    var dispatches = 0
    val dispatch = new edu.uic.scholarchain.services.ProductionWorkflowDispatchPort {
      override def ensureDispatched(
          callerId: String,
          jobId: String,
          queryId: String,
          requestDigest: String,
          reservationCreatedAt: Instant,
          deadline: Instant
      ): Either[String, Unit] = { dispatches += 1; Right(()) }
    }
    val coordinator = new ProductionDurableQueryCoordinator(
      state,
      dispatch,
      java.time.Duration.ofDays(4),
      java.time.Duration.ofMinutes(3)
    )
    val caller = Caller("query-user", Set("query:write", "query:read"))
    def call(requestBody: String) = ProductionHttpCall(
      ProductionServiceRole.Query,
      ProductionOperation.QuerySubmit,
      "POST",
      "/v1/query",
      requestBody.getBytes(StandardCharsets.UTF_8),
      caller,
      caller.principalId,
      "trace-test",
      "request-one",
      Some("same-key"),
      Instant.now().plusSeconds(15)
    )
    val explicit = body.replace(
      "\"graphLimit\":20",
      "\"graphLimit\":20,\"mode\":\"graph-only\""
    )
    val default = coordinator.submit(call(explicit)).toOption.get
    assertEquals(
      state.retainedRequest(caller.principalId, "same-key")("retrieval")("mode").str,
      "graph-only"
    )
    val changed = explicit.replace("graph-only", "s3-vectors-only")
    val conflict = coordinator.submit(call(changed))
    assertEquals(default.status, 202)
    assertEquals(conflict.left.toOption.map(_.code), Some("IDEMPOTENCY_CONFLICT"))
    assertEquals(dispatches, 1)
  }

  test("synchronous submit returns the durable result and replay does not dispatch again") {
    val state = new TestState
    val selectedModeBody = synchronousBody.replace(
      "\"graphLimit\":20",
      "\"graphLimit\":20,\"mode\":\"graph-only\""
    )
    var dispatches = 0
    val dispatch = new edu.uic.scholarchain.services.ProductionWorkflowDispatchPort {
      override def ensureDispatched(
          callerId: String,
          jobId: String,
          queryId: String,
          requestDigest: String,
          reservationCreatedAt: Instant,
          deadline: Instant
      ): Either[String, Unit] = {
        dispatches += 1
        state.succeed(
          callerId,
          jobId,
          Obj(
            "requestedRetrievalMode" -> "graph-only",
            "actualRetrievalStages" -> Arr(
              Obj(
                "stage" -> "CollaborationMetricsAgent",
                "status" -> "Succeeded",
                "detailCode" -> Null
              )
            )
          )
        )
        Right(())
      }
    }
    val coordinator = new ProductionDurableQueryCoordinator(
      state,
      dispatch,
      java.time.Duration.ofDays(4),
      java.time.Duration.ofMinutes(3)
    )
    val caller = Caller("sync-user", Set("query:write", "query:read"))
    def call(requestId: String) = ProductionHttpCall(
      ProductionServiceRole.Query,
      ProductionOperation.QuerySubmit,
      "POST",
      "/v1/query",
      selectedModeBody.getBytes(StandardCharsets.UTF_8),
      caller,
      caller.principalId,
      "sync-trace",
      requestId,
      Some("sync-key"),
      Instant.now().plusSeconds(3)
    )
    val first = coordinator.submit(call("sync-first")).toOption.get
    val second = coordinator.submit(call("sync-replay")).toOption.get
    assertEquals(first.status, 200)
    assertEquals(second.status, 200)
    val result = ujson.read(new String(first.body, StandardCharsets.UTF_8))
    assertEquals(result("mode").str, "synchronous")
    assertEquals(result("retrievalMode").str, "graph-only")
    assertEquals(
      result("actualRetrievalStages")(0)("stage").str,
      "CollaborationMetricsAgent"
    )
    assertEquals(
      result("queryId"),
      ujson.read(new String(second.body, StandardCharsets.UTF_8))("queryId")
    )
    assertEquals(dispatches, 1)
  }

  test("synchronous submit returns a bounded typed resource on timeout and terminal failure") {
    def coordinatorFor(state: TestState, fail: Boolean) = {
      var dispatches = 0
      val dispatch = new edu.uic.scholarchain.services.ProductionWorkflowDispatchPort {
        override def ensureDispatched(
            callerId: String,
            jobId: String,
            queryId: String,
            requestDigest: String,
            reservationCreatedAt: Instant,
            deadline: Instant
        ): Either[String, Unit] = {
          dispatches += 1
          if (fail) state.fail(callerId, jobId)
          Right(())
        }
      }
      (
        new ProductionDurableQueryCoordinator(
          state,
          dispatch,
          java.time.Duration.ofDays(4),
          java.time.Duration.ofMinutes(3)
        ),
        () => dispatches
      )
    }
    val caller = Caller("sync-user", Set("query:write", "query:read"))
    def call(deadline: Instant, key: String) = ProductionHttpCall(
      ProductionServiceRole.Query,
      ProductionOperation.QuerySubmit,
      "POST",
      "/v1/query",
      synchronousBody.getBytes(StandardCharsets.UTF_8),
      caller,
      caller.principalId,
      "sync-trace",
      "sync-request",
      Some(key),
      deadline
    )

    val pendingState = new TestState
    val (pending, pendingDispatches) = coordinatorFor(pendingState, fail = false)
    val timedOut =
      pending.submit(call(Instant.now().plusMillis(250), "pending-key")).left.toOption.get
    assertEquals(timedOut.status, 504)
    assertEquals(timedOut.code, "OUTCOME_UNCERTAIN")
    assert(timedOut.resource.nonEmpty)
    assertEquals(pendingDispatches(), 1)

    val failedState = new TestState
    val (failed, failedDispatches) = coordinatorFor(failedState, fail = true)
    val terminal = failed.submit(call(Instant.now().plusSeconds(2), "failed-key")).left.toOption.get
    assertEquals(terminal.status, 502)
    assertEquals(terminal.code, "QUERY_EXECUTION_FAILED")
    assert(terminal.resource.nonEmpty)
    assertEquals(failedDispatches(), 1)
  }

  test("worker consumer backs off on empty polls and readiness follows its live thread") {
    val receives = new java.util.concurrent.atomic.AtomicInteger(0)
    val queue = new DurableJobDeliveryPort {
      def receive(): DurableDeliveryPoll = { receives.incrementAndGet(); DurableDeliveryPoll.Empty }
      def extendVisibility(
          delivery: DurableJobDelivery,
          visibilityTimeoutSeconds: Int
      ): DurableDeliveryMutation = DurableDeliveryMutation.Applied
      def acknowledge(delivery: DurableJobDelivery): DurableDeliveryMutation =
        DurableDeliveryMutation.Applied
      def queueAttributes(): Either[StorageFailure, DurableQueueAttributes] =
        Right(DurableQueueAttributes(0, 0, 0, 180, fifo = true))
    }
    val worker = new ProductionDurableWorkerCoordinator(
      new TestState,
      (_, _) => null,
      new RuntimeAuditPort {
        def append(record: RuntimeAuditRecord): Either[StorageFailure, AuditReceipt] =
          Left(StorageFailure("unused", "unused", false))
        def read(receipt: AuditReceipt): Either[StorageFailure, RuntimeAuditRecord] =
          Left(StorageFailure("unused", "unused", false))
      },
      "worker-test"
    )
    val consumer =
      new ProductionDurableWorkerConsumer(queue, worker, "business-test", "source-test", "run-test")
    try {
      assert(!consumer.isRunning)
      consumer.start()
      Thread.sleep(350L)
      assert(consumer.isRunning)
      assert(receives.get() <= 6, s"empty-poll backoff failed: ${receives.get()} polls")
    } finally { consumer.close(); worker.close() }
    assert(!consumer.isRunning)
  }

  test("opt-in mixed worker acknowledges only terminal semantic ingestion") {
    val delivery =
      new SemanticChunkDelivery("source-test", "run-test", "chunk:test", "a" * 64, null, "receipt")
    var acknowledgements = 0
    val queue = new DurableJobDeliveryPort {
      def receive(): DurableDeliveryPoll = DurableDeliveryPoll.Empty
      override def receiveMixed(): DurableMixedDeliveryPoll =
        DurableMixedDeliveryPoll.Batch(Vector.empty, Vector(delivery), 0)
      def extendVisibility(d: DurableJobDelivery, seconds: Int): DurableDeliveryMutation =
        DurableDeliveryMutation.Applied
      def acknowledge(d: DurableJobDelivery): DurableDeliveryMutation =
        DurableDeliveryMutation.Applied
      override def acknowledge(d: SemanticChunkDelivery): DurableDeliveryMutation = {
        acknowledgements += 1; DurableDeliveryMutation.Applied
      }
      def queueAttributes(): Either[StorageFailure, DurableQueueAttributes] =
        Right(DurableQueueAttributes(0, 0, 0, 180, fifo = true))
    }
    val worker = new ProductionDurableWorkerCoordinator(
      new TestState,
      (_, _) => null,
      new RuntimeAuditPort {
        def append(record: RuntimeAuditRecord): Either[StorageFailure, AuditReceipt] =
          Left(StorageFailure("unused", "unused", false))
        def read(receipt: AuditReceipt): Either[StorageFailure, RuntimeAuditRecord] =
          Left(StorageFailure("unused", "unused", false))
      },
      "worker-semantic-test"
    )
    val ingester = new SemanticManifestIngester {
      def ingest(manifest: SemanticManifest): SemanticIngestionReport = SemanticIngestionReport(
        "manifest-test",
        1,
        1,
        0,
        0,
        0,
        0,
        Vector(
          SemanticDocumentResult(
            "doc-test",
            SemanticOutcome.Completed,
            1,
            None,
            "index",
            None,
            None
          )
        )
      )
    }
    val telemetry = new BoundedProductionTelemetry(semanticChunkMetricsEnabled = true)
    telemetry.semanticChunkAttempted(3, 2)
    assert(
      telemetry.semanticChunkMetrics.contains(
        "scholarchain_semantic_chunk_ingestion_attempts_total 3"
      )
    )
    assert(telemetry.semanticChunkMetrics.contains("scholarchain_semantic_chunk_retries_total 2"))
    val consumer = new ProductionDurableWorkerConsumer(
      queue,
      worker,
      "business-test",
      "source-test",
      "run-test",
      semanticIngester = Some(ingester),
      acceptSemanticChunks = true,
      telemetry = Some(telemetry)
    )
    try {
      assertEquals(consumer.pollOnce(), Right(1))
      assertEquals(acknowledgements, 1)
      assert(
        telemetry.semanticChunkMetrics.exists(
          _.startsWith("scholarchain_semantic_chunk_completed_total 1")
        )
      )
      val rejected = new SemanticManifestIngester {
        def ingest(manifest: SemanticManifest): SemanticIngestionReport = SemanticIngestionReport(
          "manifest-test",
          1,
          0,
          0,
          1,
          0,
          0,
          Vector(
            SemanticDocumentResult(
              "doc-test",
              SemanticOutcome.RejectedPermanent,
              1,
              None,
              "index",
              None,
              None
            )
          )
        )
      }
      val refusedConsumer = new ProductionDurableWorkerConsumer(
        queue,
        worker,
        "business-test",
        "source-test",
        "run-test",
        semanticIngester = Some(rejected),
        acceptSemanticChunks = true
      )
      assert(refusedConsumer.pollOnce().isLeft)
      assertEquals(acknowledgements, 1)
      refusedConsumer.close()
    } finally { consumer.close(); worker.close() }
  }

  test(
    "production coordinator retained digest matches actual Dynamo fenced store across changed correlation IDs"
  ) {
    val hash = "a" * 64
    val provenance = RunProvenance(
      "run-service-durable",
      "snapshot",
      "policy",
      None,
      None,
      None,
      hash,
      hash,
      hash,
      hash,
      hash
    )
    val store = new DynamoFencedServiceStateStore(new CoordinatorDynamoFixture, provenance)
    var dispatchCount = 0
    val dispatchIdentity = mutable.ArrayBuffer.empty[(String, Instant)]
    val dispatch = new edu.uic.scholarchain.services.ProductionWorkflowDispatchPort {
      def ensureDispatched(
          callerId: String,
          jobId: String,
          queryId: String,
          requestDigest: String,
          reservationCreatedAt: Instant,
          deadline: Instant
      ): Either[String, Unit] = {
        dispatchCount += 1; dispatchIdentity += ((requestDigest, reservationCreatedAt)); Right(())
      }
    }
    val fixedNow = Instant.parse("2026-11-20T12:00:00Z")
    val coordinator = new ProductionDurableQueryCoordinator(
      store,
      dispatch,
      java.time.Duration.ofDays(4),
      java.time.Duration.ofMinutes(3),
      clock = java.time.Clock.fixed(fixedNow, java.time.ZoneOffset.UTC)
    )
    val caller = Caller("alice", Set("query:write", "query:read"))
    def call(request: String, trace: String) = ProductionHttpCall(
      ProductionServiceRole.Query,
      ProductionOperation.QuerySubmit,
      "POST",
      "/v1/query",
      body.getBytes(StandardCharsets.UTF_8),
      caller,
      caller.principalId,
      trace,
      request,
      Some("stable-key"),
      fixedNow.plusSeconds(15)
    )
    val first = coordinator.submit(call("request-one", "trace-one")).toOption.get
    val replay = coordinator.submit(call("request-two", "trace-two")).toOption.get
    assertEquals(first.status, 202)
    assertEquals(replay.status, 202)
    assertEquals(dispatchCount, 2)
    val firstJson = ujson.read(new String(first.body, StandardCharsets.UTF_8))
    val replayJson = ujson.read(new String(replay.body, StandardCharsets.UTF_8))
    assertEquals(firstJson("jobId"), replayJson("jobId"))
    assertEquals(firstJson("queryId"), replayJson("queryId"))
    assertEquals(dispatchIdentity(0), dispatchIdentity(1))
  }

  private final class CoordinatorDynamoFixture extends DynamoTransport {
    private val rows = mutable.Map.empty[(String, String), Value]
    private def decode(v: Value): Value = v match {
      case o: Obj if o.obj.size == 1 && o.obj.contains("S")    => o("S")
      case o: Obj if o.obj.size == 1 && o.obj.contains("N")    => Num(o("N").str.toDouble)
      case o: Obj if o.obj.size == 1 && o.obj.contains("BOOL") => o("BOOL")
      case o: Obj if o.obj.size == 1 && o.obj.contains("NULL") => Null
      case o: Obj if o.obj.size == 1 && o.obj.contains("M")    =>
        Obj.from(o("M").obj.toVector.map((k, x) => k -> decode(x)))
      case o: Obj if o.obj.size == 1 && o.obj.contains("L") => Arr.from(o("L").arr.map(decode))
      case o: Obj => Obj.from(o.obj.toVector.map((k, x) => k -> decode(x)))
      case a: Arr => Arr.from(a.arr.map(decode))
      case x      => x
    }
    override def putItem(request: Value): Unit = synchronized {
      val item = request("Item")
      val pkName = DdbTable.ArtifactRegistry.partitionKey
      val skName = DdbTable.ArtifactRegistry.sortKey
      val pk = item(pkName)("S").str
      val sk = item(skName)("S").str
      val key = pk -> sk
      val current = rows.get(key)
      request.obj.get("ExpressionAttributeValues") match {
        case None =>
          if (current.nonEmpty)
            throw StorageFailure("ConditionalCheckFailedException", "exists", false)
        case Some(values) =>
          val expected = values(":observed")("S").str
          if (!current.exists(v => decode(v("content_hash")).str == expected))
            throw StorageFailure("ConditionalCheckFailedException", "changed", false)
      }
      rows.update(key, decode(item))
    }
    override def getItem(request: Value): Option[Value] = synchronized {
      val key = request("Key")
      rows.get(
        key(DdbTable.ArtifactRegistry.partitionKey)("S").str -> key(
          DdbTable.ArtifactRegistry.sortKey
        )("S").str
      )
    }
    override def queryItems(request: Value): Value = synchronized {
      val caller = request("ExpressionAttributeValues")(":pk")("S").str
      Obj("Items" -> Arr.from(rows.collect {
        case ((pk, _), value) if pk == caller => value
      }.toVector))
    }
  }

  private final class TestState extends FencedServiceStatePort {
    private val jobs = mutable.Map.empty[(String, String), ServiceReservation]
    private val requestBodies = mutable.Map.empty[(String, String), Value]
    private val keys = mutable.Map.empty[(String, String, String), (String, String)]

    def retainedRequest(callerId: String, idempotencyKey: String): Value = synchronized {
      val (_, jobId) = keys((callerId, "POST:/v1/query", idempotencyKey))
      requestBodies(callerId -> jobId)
    }

    def succeed(callerId: String, jobId: String, explain: Value = Obj()): Unit = synchronized {
      val key = callerId -> jobId
      jobs.get(key).foreach { reservation =>
        val outcome = Obj("response" -> Obj("claims" -> Arr()))
        val stored =
          Obj(
            "outcome" -> outcome,
            "includeUncertainty" -> true,
            "includeEvidence" -> false,
            "explain" -> explain
          )
        jobs(key) = reservation.copy(
          state = StoredJobState.Succeeded,
          updatedAt = Instant.now(),
          completion = Some(StoredCompletion(stored, Map.empty))
        )
      }
    }
    def fail(callerId: String, jobId: String): Unit = synchronized {
      val key = callerId -> jobId
      jobs
        .get(key)
        .foreach(r =>
          jobs(key) = r.copy(state = StoredJobState.Failed, errorCode = Some("test-failure"))
        )
    }

    def enqueue(
        callerId: String,
        operation: String,
        idempotencyKey: String,
        requestDigest: String,
        requestJson: Value,
        now: Instant,
        expiresAt: Instant,
        deadlineAt: Instant
    ): ReserveResult = synchronized {
      val key = (callerId, operation, idempotencyKey)
      keys.get(key) match {
        case Some((digest, jobId)) if digest == requestDigest =>
          ReserveResult.Replay(jobs(callerId -> jobId))
        case Some(_) => ReserveResult.Conflict
        case None    =>
          val identity = ProductionJobIdentity.from(callerId, operation, idempotencyKey)
          val reservation = ServiceReservation(
            callerId,
            operation,
            requestDigest,
            identity.queryId,
            identity.jobId,
            StoredJobState.Queued,
            now,
            now,
            expiresAt,
            None,
            Some(deadlineAt)
          )
          jobs(callerId -> reservation.jobId) = reservation
          requestBodies(callerId -> reservation.jobId) = requestJson
          keys(key) = requestDigest -> reservation.jobId
          ReserveResult.Created(reservation)
      }
    }
    def reserve(
        callerId: String,
        operation: String,
        idempotencyKey: String,
        requestDigest: String,
        proposedQueryId: String,
        proposedJobId: String,
        now: Instant,
        expiresAt: Instant,
        deadlineAt: Option[Instant]
    ): ReserveResult = ReserveResult.Failed
    def transition(
        callerId: String,
        jobId: String,
        expected: StoredJobState,
        next: StoredJobState,
        updatedAt: Instant,
        completion: Option[StoredCompletion],
        stage: Option[String],
        errorCode: Option[String]
    ): TransitionResult = TransitionResult.Failed
    def getJob(
        callerId: String,
        jobId: String
    ): Either[StorageFailure, Option[ServiceReservation]] = Right(jobs.get(callerId -> jobId))
    def getQuery(
        callerId: String,
        queryId: String
    ): Either[StorageFailure, Option[ServiceReservation]] = Right(
      jobs.values.find(r => r.callerId == callerId && r.queryId == queryId)
    )
    def readEvidence(callerId: String, evidenceId: String): Either[StorageFailure, Option[Value]] =
      Right(None)
    def claim(
        callerId: String,
        jobId: String,
        workerId: String,
        now: Instant,
        leaseUntil: Instant
    ): Either[StorageFailure, Option[FencedClaim]] = Right(None)
    def renew(
        callerId: String,
        jobId: String,
        workerId: String,
        token: Long,
        now: Instant,
        leaseUntil: Instant
    ): FencedWriteResult = FencedWriteResult.Conflict
    def finish(
        callerId: String,
        jobId: String,
        workerId: String,
        token: Long,
        now: Instant,
        completion: StoredCompletion
    ): FencedWriteResult = FencedWriteResult.Failed
    def fail(
        callerId: String,
        jobId: String,
        workerId: String,
        token: Long,
        now: Instant,
        code: String
    ): FencedWriteResult = FencedWriteResult.Failed
    def cancel(callerId: String, jobId: String, now: Instant): FencedWriteResult =
      FencedWriteResult.Failed
    def reconcile(
        callerId: String,
        jobId: String,
        now: Instant
    ): Either[StorageFailure, Option[ServiceReservation]] = Right(jobs.get(callerId -> jobId))
  }
}
