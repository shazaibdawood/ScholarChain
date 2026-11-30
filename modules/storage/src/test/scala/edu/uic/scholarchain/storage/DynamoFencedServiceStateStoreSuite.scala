package edu.uic.scholarchain.storage

import java.time.Instant
import java.util.concurrent.{Callable, Executors, TimeUnit}
import munit.FunSuite
import ujson.*

/** Synchronized in-memory protocol fixture: this is test-only and does not represent durable
  * production storage. It models conditional DynamoDB puts and strongly consistent reads.
  */
final class DynamoFencedServiceStateStoreSuite extends FunSuite {
  private val hash = "a" * 64
  private val run = RunProvenance(
    "run-storage-fenced",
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
  private val now = Instant.parse("2026-11-20T12:00:00Z")
  private val expiry = now.plusSeconds(600)
  private val request = Obj("query" -> "small fixture", "includeEvidence" -> true)
  private val requestDigest = RetainedHeadEncoding.requestDigest(request)

  private final class FakeDynamo extends DynamoTransport {
    private val rows = scala.collection.mutable.Map.empty[(String, String), Value]
    var timeoutBeforeWrite = false
    var timeoutAfterWrite = false
    var ttlWritten = false
    var putCalls = 0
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
    def putItem(request: Value): Unit = synchronized {
      putCalls += 1
      if (timeoutBeforeWrite) {
        timeoutBeforeWrite = false;
        throw StorageFailure("RequestTimeout", "fixture timeout", true, true)
      }
      val wi = request("Item")
      ttlWritten = ttlWritten || wi.obj.contains("expires_at")
      val pkName = DdbTable.ArtifactRegistry.partitionKey
      val skName = DdbTable.ArtifactRegistry.sortKey
      // The adapter's TableName is logical; artifact registry's accepted key names are fixed.
      val pk = wi(pkName)("S").str
      val sk = wi(skName)("S").str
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
      rows.update(key, decode(wi))
      if (timeoutAfterWrite) {
        timeoutAfterWrite = false;
        throw StorageFailure("RequestTimeout", "fixture timeout", true, true)
      }
    }
    def getItem(request: Value): Option[Value] = synchronized {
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
    def corruptRequestDigest(callerId: String, jobId: String): Unit = synchronized {
      val suffix = jobId.stripPrefix("job-")
      val key = callerId -> s"job#$suffix"
      val row = rows(key)
      val payload = row("payload")
      payload("record")("producerRow")("requestDigest") = "malformed"
      row("content_hash") =
        DdbItem.fingerprint(DdbTable.ArtifactRegistry, callerId, key._2, payload)
      rows.update(key, row)
    }
  }

  private def store(d: DynamoTransport): DynamoFencedServiceStateStore =
    new DynamoFencedServiceStateStore(d, run)
  private def reserve(
      s: FencedServiceStatePort,
      key: String = "idempotency-1",
      body: Value = request
  ) =
    s.enqueue(
      "caller-a",
      "POST:/v1/query",
      key,
      RetainedHeadEncoding.requestDigest(body),
      body,
      now,
      expiry,
      expiry
    )
  private def job(value: ReserveResult): ServiceReservation = value match {
    case ReserveResult.Created(r) => r
    case ReserveResult.Replay(r)  => r
    case other                    => fail(s"reservation failed: $other")
  }
  private val completion = StoredCompletion(
    Obj("outcome" -> Obj("answer" -> "ok"), "explain" -> Obj("stages" -> Arr())),
    Map("evidence-1" -> Obj("source" -> "fixture"))
  )

  test("two independent stores converge duplicate reservations and one fenced claimant") {
    val d = new FakeDynamo
    val a = store(d); val b = store(d)
    val pool = Executors.newFixedThreadPool(2)
    try {
      val tasks =
        Vector(a, b).map(s => pool.submit(new Callable[ReserveResult] { def call() = reserve(s) }))
      val results = tasks.map(_.get(5, TimeUnit.SECONDS))
      assertEquals(results.count(_.isInstanceOf[ReserveResult.Created]), 1)
      assertEquals(results.count(_.isInstanceOf[ReserveResult.Replay]), 1)
      val reservation = job(results.head)
      val claims = Vector(a, b).zip(Vector("worker-a", "worker-b")).map { case (s, worker) =>
        s.claim("caller-a", reservation.jobId, worker, now, now.plusSeconds(60))
      }
      assertEquals(claims.count(_.toOption.flatten.nonEmpty), 1)
    } finally pool.shutdownNow()
  }

  test(
    "same idempotency key with changed request conflicts and IDs reverse without losing full digest"
  ) {
    val d = new FakeDynamo; val s = store(d)
    val created = job(reserve(s))
    assertEquals(
      reserve(s, body = Obj("query" -> "changed", "includeEvidence" -> true)),
      ReserveResult.Conflict
    )
    val identity = ProductionJobIdentity.from("caller-a", "POST:/v1/query", "idempotency-1")
    assertEquals(ProductionJobIdentity.fromDigest(identity.keyDigest).queryId, created.queryId)
    assert(created.queryId.matches("query:production:[0-9a-f]{64}"))
    assertEquals(s.getJob("caller-b", created.jobId).toOption.flatten, None)
    assertEquals(s.getQuery("caller-b", created.queryId).toOption.flatten, None)
  }

  test("stores with different provenance cannot read, claim, or relabel a retained head") {
    val d = new FakeDynamo
    val original = store(d)
    val reservation = job(reserve(original))
    val claim = original
      .claim("caller-a", reservation.jobId, "worker-original", now, now.plusSeconds(60))
      .toOption
      .flatten
      .get
    assert(
      original
        .finish(
          "caller-a",
          reservation.jobId,
          claim.workerId,
          claim.fencingToken,
          now.plusSeconds(1),
          completion
        )
        .isInstanceOf[FencedWriteResult.Updated]
    )
    val writes = d.putCalls
    val otherRun = run.copy(
      sourceSnapshot = "other-source-snapshot",
      policyVersion = "other-policy",
      sourceHash = "b" * 64,
      codeHash = "c" * 64
    )
    val restartedWithOtherBinding = new DynamoFencedServiceStateStore(d, otherRun)
    assert(restartedWithOtherBinding.getJob("caller-a", reservation.jobId).isLeft)
    assert(
      restartedWithOtherBinding
        .claim("caller-a", reservation.jobId, "worker-other", now, now.plusSeconds(30))
        .isLeft
    )
    assertEquals(d.putCalls, writes)
    assertEquals(
      original.getJob("caller-a", reservation.jobId).toOption.flatten.get.state,
      StoredJobState.Succeeded
    )
  }

  test(
    "runtime source binding stays separate and rejects another model or runtime on terminal heads"
  ) {
    val d = new FakeDynamo
    val bindingA = "f" * 64
    val boundStore =
      new DynamoFencedServiceStateStore(d, run, expectedRuntimeBindingSha256 = Some(bindingA))
    val reservation = job(reserve(boundStore, key = "runtime-binding"))
    val claim = boundStore
      .claim("caller-a", reservation.jobId, "worker-a", now, now.plusSeconds(60))
      .toOption
      .flatten
      .get
    assert(
      boundStore
        .finish(
          "caller-a",
          reservation.jobId,
          claim.workerId,
          claim.fencingToken,
          now.plusSeconds(1),
          completion
        )
        .isInstanceOf[FencedWriteResult.Updated]
    )
    val writes = d.putCalls
    val otherBinding =
      new DynamoFencedServiceStateStore(d, run, expectedRuntimeBindingSha256 = Some("e" * 64))
    assert(otherBinding.getJob("caller-a", reservation.jobId).isLeft)
    assert(otherBinding.getQuery("caller-a", reservation.queryId).isLeft)
    assertEquals(d.putCalls, writes)
    assertEquals(
      new DynamoFencedServiceStateStore(d, run, expectedRuntimeBindingSha256 = Some(bindingA))
        .getJob("caller-a", reservation.jobId)
        .toOption
        .flatten
        .get
        .state,
      StoredJobState.Succeeded
    )
    assertEquals(
      boundStore.getJob("caller-a", reservation.jobId).toOption.flatten.get.state,
      StoredJobState.Succeeded
    )
  }

  test(
    "caller evidence scan skips structurally valid foreign runtime heads without blocking current evidence"
  ) {
    val d = new FakeDynamo
    val priorRun =
      run.copy(sourceSnapshot = "prior-source", sourceHash = "b" * 64, codeHash = "c" * 64)
    val prior =
      new DynamoFencedServiceStateStore(d, priorRun, expectedRuntimeBindingSha256 = Some("d" * 64))
    val current =
      new DynamoFencedServiceStateStore(d, run, expectedRuntimeBindingSha256 = Some("e" * 64))
    val oldReservation = job(reserve(prior, key = "historical-release"))
    val oldClaim = prior
      .claim("caller-a", oldReservation.jobId, "worker-old", now, now.plusSeconds(60))
      .toOption
      .flatten
      .get
    val oldCompletion =
      completion.copy(evidence = Map("evidence-old" -> Obj("source" -> "old-run")))
    assert(
      prior
        .finish(
          "caller-a",
          oldReservation.jobId,
          oldClaim.workerId,
          oldClaim.fencingToken,
          now.plusSeconds(1),
          oldCompletion
        )
        .isInstanceOf[FencedWriteResult.Updated]
    )

    val currentReservation = job(reserve(current, key = "current-release"))
    val currentClaim = current
      .claim("caller-a", currentReservation.jobId, "worker-current", now, now.plusSeconds(60))
      .toOption
      .flatten
      .get
    val currentEvidence = Obj("source" -> "current-run")
    val currentCompletion = completion.copy(evidence = Map("evidence-current" -> currentEvidence))
    assert(
      current
        .finish(
          "caller-a",
          currentReservation.jobId,
          currentClaim.workerId,
          currentClaim.fencingToken,
          now.plusSeconds(1),
          currentCompletion
        )
        .isInstanceOf[FencedWriteResult.Updated]
    )
    val writes = d.putCalls

    assertEquals(
      current.getJob("caller-a", oldReservation.jobId).left.toOption.map(_.code),
      Some("PermanentSourceBindingMismatch")
    )
    assertEquals(current.readEvidence("caller-a", "evidence-old").toOption.flatten, None)
    assertEquals(
      current.readEvidence("caller-a", "evidence-current").toOption.flatten,
      Some(currentEvidence)
    )
    assertEquals(d.putCalls, writes)
    assertEquals(
      prior.getJob("caller-a", oldReservation.jobId).toOption.flatten.get.state,
      StoredJobState.Succeeded
    )
    d.corruptRequestDigest("caller-a", oldReservation.jobId)
    assert(current.readEvidence("caller-a", "evidence-current").isLeft)
    assertEquals(d.putCalls, writes)
  }

  test(
    "restart reads retained request, state, and completion; exact timeout readback resolves a write"
  ) {
    val d = new FakeDynamo; val s = store(d)
    val r = job(reserve(s))
    val claim =
      s.claim("caller-a", r.jobId, "worker-a", now, now.plusSeconds(60)).toOption.flatten.get
    d.timeoutAfterWrite = true
    assert(
      s.finish(
        "caller-a",
        r.jobId,
        claim.workerId,
        claim.fencingToken,
        now.plusSeconds(1),
        completion
      ).isInstanceOf[FencedWriteResult.Updated]
    )
    val restarted = store(d)
    val retained = restarted.getQuery("caller-a", r.queryId).toOption.flatten.get
    assertEquals(retained.state, StoredJobState.Succeeded)
    assertEquals(retained.completion, Some(completion))
    assertEquals(
      restarted.readEvidence("caller-a", "evidence-1").toOption.flatten,
      Some(Obj("source" -> "fixture"))
    )
    assertEquals(claim.requestJson, request)
    assertEquals(d.ttlWritten, false)
  }

  test("unresolved timeout is uncertain, and stale worker or token cannot finish") {
    val d = new FakeDynamo; val s = store(d)
    val r = job(reserve(s));
    val claim =
      s.claim("caller-a", r.jobId, "worker-a", now, now.plusSeconds(5)).toOption.flatten.get
    d.timeoutBeforeWrite = true
    assertEquals(
      s.renew(
        "caller-a",
        r.jobId,
        "worker-a",
        claim.fencingToken,
        now.plusSeconds(1),
        now.plusSeconds(10)
      ),
      FencedWriteResult.Uncertain
    )
    assertEquals(
      s.finish("caller-a", r.jobId, "worker-b", claim.fencingToken, now.plusSeconds(2), completion),
      FencedWriteResult.Conflict
    )
    assertEquals(
      s.finish(
        "caller-a",
        r.jobId,
        "worker-a",
        claim.fencingToken + 1,
        now.plusSeconds(2),
        completion
      ),
      FencedWriteResult.Conflict
    )
    assertEquals(
      s.finish("caller-a", r.jobId, "worker-a", claim.fencingToken, now.plusSeconds(6), completion),
      FencedWriteResult.Conflict
    )
  }

  test(
    "partial completion cannot publish success, expiry and cancellation never permit unsafe reuse"
  ) {
    val d = new FakeDynamo; val s = store(d)
    val r = job(reserve(s, key = "deadline-key"))
    val c = s.claim("caller-a", r.jobId, "worker", now, now.plusSeconds(30)).toOption.flatten.get
    assertEquals(
      s.finish(
        "caller-a",
        r.jobId,
        "worker",
        c.fencingToken,
        now.plusSeconds(1),
        StoredCompletion(Obj("outcome" -> 1), Map.empty)
      ),
      FencedWriteResult.Failed
    )
    assertEquals(
      s.reconcile("caller-a", r.jobId, expiry).toOption.flatten.get.state,
      StoredJobState.Uncertain
    )
    val replayed = job(reserve(s, key = "deadline-key"))
    assertEquals(
      (replayed.jobId, replayed.queryId, replayed.requestDigest),
      (r.jobId, r.queryId, r.requestDigest)
    )
    assertEquals(s.getJob("caller-a", r.jobId).toOption.flatten.get.state, StoredJobState.Uncertain)
    val queued = job(reserve(s, key = "cancel-key"))
    assert(s.cancel("caller-a", queued.jobId, now).isInstanceOf[FencedWriteResult.Updated])
    assertEquals(s.claim("caller-a", queued.jobId, "worker", now, expiry).toOption.flatten, None)
  }

  test("deadline fences completion and later claim cannot overwrite a terminal success") {
    val d = new FakeDynamo; val s = store(d)
    val r = job(reserve(s, key = "terminal-deadline"))
    val claim =
      s.claim("caller-a", r.jobId, "worker", now, expiry.plusSeconds(30)).toOption.flatten.get
    assertEquals(
      s.finish("caller-a", r.jobId, "worker", claim.fencingToken, now.plusSeconds(1), completion)
        .isInstanceOf[FencedWriteResult.Updated],
      true
    )
    assertEquals(
      s.claim("caller-a", r.jobId, "later-worker", expiry, expiry.plusSeconds(30)).toOption.flatten,
      None
    )
    val terminal = s.getJob("caller-a", r.jobId).toOption.flatten.get
    assertEquals(terminal.state, StoredJobState.Succeeded)
    assertEquals(terminal.completion, Some(completion))

    val deadlineJob = job(reserve(s, key = "deadline-finish"))
    val deadlineClaim = s
      .claim("caller-a", deadlineJob.jobId, "worker", now, expiry.plusSeconds(30))
      .toOption
      .flatten
      .get
    assertEquals(
      s.finish(
        "caller-a",
        deadlineJob.jobId,
        "worker",
        deadlineClaim.fencingToken,
        expiry,
        completion
      ),
      FencedWriteResult.Conflict
    )
  }

  test("request and serialized head caps fail honestly before an item is written") {
    val d = new FakeDynamo; val s = store(d)
    val tooLarge = Obj("query" -> ("x" * (RetainedHeadEncoding.maxRequestBytes + 1)))
    intercept[IllegalArgumentException](RetainedHeadEncoding.requestDigest(tooLarge))
    val tiny = new DynamoFencedServiceStateStore(d, run, maxSerializedItemBytes = 128)
    val result = tiny.enqueue(
      "caller-a",
      "POST:/v1/query",
      "large",
      requestDigest,
      request,
      now,
      expiry,
      expiry
    )
    assertEquals(result, ReserveResult.Capacity)
  }
}
