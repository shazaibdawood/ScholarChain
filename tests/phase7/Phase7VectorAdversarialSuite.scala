package edu.uic.scholarchain.storage

import munit.FunSuite
import ujson.*

import scala.collection.mutable
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

class Phase7VectorAdversarialSuite extends FunSuite {
  private val h = "a" * 64
  private val baseRun = RunProvenance("run-vector", "snapshot", "policy", Some("inclusive2020-2023"),
    Some(2020), Some(2023), h, "b" * 64, "c" * 64, "d" * 64, "e" * 64)
  private val ref = SourceReference("s3://scholarchain-fixture/context/summary.json", "version-fixture-1", h, 12)
  private val indexA = "researcher-profile-v1"
  private val indexB = "collaboration-community-v1"
  private val indexes = Vector(indexA, indexB, "paper-abstract-v1", "collaboration-path-v1", "topic-institution-summary-v1")
  private val configs = indexes.map(name => VectorIndexConfig(name, 2, "embed-v1", "cosine"))

  private def metadata(run: RunProvenance = baseRun, uri: String = ref.uri) = VectorMetadata(
    Some("researcher:one"), Some(2020), Some(2023), "phase6-bounded", None, None, None,
    "researcher-profile", run, "embed-v1", ref.copy(uri = uri)
  )
  private def record(index: String = indexA, key: String = "stable-key", run: RunProvenance = baseRun,
      uri: String = ref.uri, vector: Vector[Float] = Vector(0.25f, 0.75f)) =
    VectorRecord(index, key, vector, metadata(run, uri))

  private final class FakeTransport extends S3VectorsTransport {
    val fingerprints = mutable.Map.empty[(String, String), String]
    val requests = mutable.ArrayBuffer.empty[Value]
    val queries = mutable.ArrayBuffer.empty[Value]
    val createRequests = mutable.ArrayBuffer.empty[Value]
    val bucketRequests = mutable.ArrayBuffer.empty[Value]
    val results = mutable.Queue.empty[Either[StorageFailure, Vector[VectorRejection]]]
    var fingerprintReads = 0
    override def createVectorBucket(request: Value): Unit = { bucketRequests += request }
    override def createIndex(request: Value): Unit = { createRequests += request }
    override def getFingerprint(vectorBucketName: String, index: String, key: String): Option[String] = {
      fingerprintReads += 1
      require(vectorBucketName == "scholarchain-fixture-bucket", "adapter used an unexpected vector bucket")
      fingerprints.get(index -> key)
    }
    override def putVectors(request: Value): Vector[VectorRejection] = {
      requests += request
      if (results.nonEmpty) results.dequeue() match {
        case Left(failure) => throw failure
        case Right(rejections) => rejections
      } else Vector.empty
    }
    override def queryVectors(request: Value): Vector[VectorHit] = {
      queries += request
      Vector.empty
    }
  }
  private final class FakeRegistry extends VectorIdentityRegistry {
    val seen = mutable.Map.empty[(String, String, String), String]
    val reservedRecords = mutable.ArrayBuffer.empty[VectorRecord]
    override def reserve(vectorBucketName: String, record: VectorRecord): VectorReservation = {
      reservedRecords += record
      val identity = (vectorBucketName, record.index, record.key)
      seen.get(identity) match {
        case None => seen.update(identity, record.fingerprint); VectorReservation.Reserved
        case Some(existing) if existing == record.fingerprint => VectorReservation.SameFingerprint
        case Some(_) => VectorReservation.Conflict
      }
    }
  }
  private val bucket = "scholarchain-fixture-bucket"
  private def adapter(transport: S3VectorsTransport, sleeper: RetrySleeper = NoopRetrySleeper,
      maxBatch: Int = 100, maxAttempts: Int = 3) =
    new S3VectorsAdapter(transport, new FakeRegistry, bucket, configs, sleeper,
      maxBatchVectors = maxBatch, maxFilterableMetadataBytes = 1500, maxAttempts = maxAttempts,
      maxRecordsPerCall = 1000, maxRequestBytes = 10 * 1024 * 1024)

  private final class CountingSleeper extends RetrySleeper {
    val delays = mutable.ArrayBuffer.empty[Long]
    override def sleepMillis(millis: Long): Unit = { delays += millis }
  }

  private final class LocalConditionalDynamo extends DynamoTransport {
    private val values = mutable.Map.empty[(String, String, String), Value]
    private def decode(value: Value): Value = {
      val (tag, inner) = value.obj.head
      tag match {
        case "S" => Str(inner.str)
        case "N" => Num(inner.str.toDouble)
        case "BOOL" => Bool(inner.bool)
        case "NULL" => Null
        case "M" => Obj.from(inner.obj.toVector.map { case (name, child) => name -> decode(child) })
        case "L" => Arr.from(inner.arr.map(decode))
        case other => throw new IllegalArgumentException(s"unexpected Dynamo tag $other")
      }
    }
    override def putItem(request: Value): Unit = synchronized {
      val table = request("TableName").str
      val wire = request("Item")
      val pkName = request("ExpressionAttributeNames")("#pk").str
      val skName = request("ExpressionAttributeNames")("#sk").str
      val key = (table, wire(pkName)("S").str, wire(skName)("S").str)
      if (values.contains(key)) throw StorageFailure("ConditionalCheckFailedException", "already exists", false)
      values.update(key, Obj.from(wire.obj.toVector.map { case (name, attr) => name -> decode(attr) }))
    }
    override def getItem(request: Value): Option[Value] = synchronized {
      val table = request("TableName").str
      val key = request("Key")
      val names = key.obj.keys.toVector
      values.get((table, key(names.head)("S").str, key(names.last)("S").str))
    }
    def all: Vector[Value] = synchronized { values.values.toVector }
  }

  private final class BlockingPutTransport extends S3VectorsTransport {
    val putEntered = new CountDownLatch(1)
    val releasePut = new CountDownLatch(1)
    val puts = new AtomicInteger(0)
    val gets = new AtomicInteger(0)
    override def createVectorBucket(request: Value): Unit = ()
    override def createIndex(request: Value): Unit = ()
    override def getFingerprint(vectorBucketName: String, index: String, key: String): Option[String] = {
      gets.incrementAndGet()
      None
    }
    override def putVectors(request: Value): Vector[VectorRejection] = {
      puts.incrementAndGet()
      putEntered.countDown()
      require(releasePut.await(5, TimeUnit.SECONDS), "test did not release pending vector put")
      Vector.empty
    }
    override def queryVectors(request: Value): Vector[VectorHit] = Vector.empty
  }

  test("stable vector keys are unambiguous across delimiter-bearing components") {
    val left = VectorRecord.stableKey(indexA, "A|B", "C", "D", "M", h, baseRun)
    val right = VectorRecord.stableKey(indexA, "A", "B|C", "D", "M", h, baseRun)
    assertNotEquals(left, right)
  }

  test("same vector key conflicts when any provenance hash changes") {
    val original = record()
    val changed = record(run = baseRun.copy(sourceHash = "f" * 64))
    assertNotEquals(original.fingerprint, changed.fingerprint)
    val changedPolicy = record(run = baseRun.copy(policyHash = "f" * 64))
    val changedCode = record(run = baseRun.copy(codeHash = "f" * 64))
    val changedBuild = record(run = baseRun.copy(buildHash = "f" * 64))
    for (other <- Vector(changedPolicy, changedCode, changedBuild)) assertNotEquals(original.fingerprint, other.fingerprint)
  }

  test("metadata text references must remain versioned S3 objects") {
    val transport = new FakeTransport
    intercept[IllegalArgumentException](adapter(transport).write(Vector(record(uri = "https://example.invalid/context.json"))))
    assertEquals(transport.requests.size, 0)
  }

  test("write batches never mix index names and duplicate same-key conflicts fail before writes") {
    val transport = new FakeTransport
    val vectorAdapter = adapter(transport, maxBatch = 10)
    val first = record(index = indexA, key = "key-a")
    val second = record(index = indexB, key = "key-b")
    val report = vectorAdapter.write(Vector(first, second))
    assertEquals(report.written, 2)
    assertEquals(transport.requests.size, 2)
    assertEquals(transport.requests.map(_("indexName").str).toSet, Set(indexA, indexB))
    assert(transport.requests.forall { request =>
      request("vectors").arr.forall { vector =>
        (request("indexName").str == indexA && vector("key").str == "key-a") ||
        (request("indexName").str == indexB && vector("key").str == "key-b")
      }
    })
    assert(transport.requests.forall(_("vectorBucketName").str == bucket))

    val conflictTransport = new FakeTransport
    val conflictAdapter = adapter(conflictTransport)
    intercept[StorageFailure](conflictAdapter.write(Vector(first, first.copy(vector = Vector(0.1f, 0.9f)))))
    assertEquals(conflictTransport.requests.size, 0)
  }

  test("same vector fingerprint is idempotent while a changed registered or stored fingerprint conflicts") {
    val value = record()
    val transport = new FakeTransport
    val registry = new FakeRegistry
    registry.seen.update((bucket, value.index, value.key), value.fingerprint)
    transport.fingerprints.update(value.index -> value.key, value.fingerprint)
    val alreadyPresent = new S3VectorsAdapter(transport, registry, bucket, configs, NoopRetrySleeper,
      maxBatchVectors = 100, maxFilterableMetadataBytes = 1500, maxAttempts = 3,
      maxRecordsPerCall = 1000, maxRequestBytes = 10 * 1024 * 1024).write(Vector(value))
    assertEquals(alreadyPresent.alreadyPresent, 1)
    assertEquals(alreadyPresent.written, 0)
    assertEquals(transport.requests.size, 0)
    assertEquals(registry.reservedRecords.toVector, Vector(value))
    assertEquals(registry.reservedRecords.head.metadata.run, value.metadata.run)
    assertEquals(registry.reservedRecords.head.metadata.text, value.metadata.text)

    val conflictRegistry = new FakeRegistry
    conflictRegistry.seen.update((bucket, value.index, value.key), "f" * 64)
    val conflict = new S3VectorsAdapter(new FakeTransport, conflictRegistry, bucket, configs, NoopRetrySleeper,
      maxBatchVectors = 100, maxFilterableMetadataBytes = 1500, maxAttempts = 3,
      maxRecordsPerCall = 1000, maxRequestBytes = 10 * 1024 * 1024)
    intercept[StorageFailure](conflict.write(Vector(value)))
  }

  test("metadata window must agree with run provenance window") {
    val transport = new FakeTransport
    val mismatchedRun = baseRun.copy(windowLabel = Some("inclusive2019-2020"), windowStart = Some(2019), windowEnd = Some(2020))
    intercept[IllegalArgumentException](adapter(transport).write(Vector(record(run = mismatchedRun))))
    assertEquals(transport.requests.size, 0)
  }

  test("write forwards compact metadata with source version, hash, and selected window") {
    val transport = new FakeTransport
    val vectorAdapter = adapter(transport)
    vectorAdapter.write(Vector(record()))
    val request = transport.requests.head
    assertEquals(request("indexName").str, indexA)
    assertEquals(request("vectorBucketName").str, bucket)
    val payload = request("vectors")(0)
    assertEquals(payload("metadata")("textS3Uri").str, ref.uri)
    assertEquals(payload("metadata")("textVersionId").str, ref.versionId)
    assertEquals(payload("metadata")("textHash").str, ref.sha256)
    assertEquals(payload("metadata")("windowStartYear").num.toInt, 2020)
    assertEquals(payload("metadata")("windowEndYear").num.toInt, 2023)
    assertEquals(payload("metadata")("sourceHash").str, baseRun.sourceHash)
    assertEquals(payload("metadata")("policyHash").str, baseRun.policyHash)
    assert(!payload("metadata").obj.contains("summaryText"))
  }

  test("query pins requested index, dimensions, k and all supplied compact filters") {
    val transport = new FakeTransport
    val vectorAdapter = adapter(transport)
    val filter = VectorFilter(researcherId = Some("researcher:one"), windowStartYear = Some(2020),
      windowEndYear = Some(2023), source = Some("phase6-bounded"), documentType = Some("researcher-profile"))
    vectorAdapter.query(VectorQuery(indexA, Vector(0.5f, 0.5f), 7, filter))
    val request = transport.queries.head
    assertEquals(request("indexName").str, indexA)
    assertEquals(request("vectorBucketName").str, bucket)
    assertEquals(request("topK").num.toInt, 7)
    val predicates = request("filter")("$and").arr.map(_.obj.head).toMap
    assertEquals(predicates("researcherId")("$eq").str, "researcher:one")
    assertEquals(predicates("windowStartYear")("$eq").num.toInt, 2020)
    assertEquals(predicates("windowEndYear")("$eq").num.toInt, 2023)
    assertEquals(predicates("documentType")("$eq").str, "researcher-profile")
  }

  test("transport cannot claim a rejection for an unrelated index or key") {
    val transport = new FakeTransport
    transport.results.enqueue(Right(Vector(VectorRejection(indexB, "unrequested-key", "forged rejection"))))
    val report = adapter(transport).write(Vector(record()))
    assertEquals(report.written, 0)
    assertEquals(report.rejected.size, 1)
    assert(report.rejected.head.reason.contains("unrequested vector"))
  }

  test("transient vector failure retries with bounded backoff while permanent failure is not retried") {
    val transientTransport = new FakeTransport
    transientTransport.results.enqueue(Left(StorageFailure("ThrottlingException", "temporary", true)))
    transientTransport.results.enqueue(Right(Vector.empty))
    val sleeper = new CountingSleeper
    val report = adapter(transientTransport, sleeper, maxAttempts = 3).write(Vector(record()))
    assertEquals(report.written, 1)
    assertEquals(report.retriedCalls, 1)
    assertEquals(sleeper.delays.toVector, Vector(100L))
    assertEquals(transientTransport.requests.size, 2)

    val permanentTransport = new FakeTransport
    permanentTransport.results.enqueue(Left(StorageFailure("AccessDeniedException", "denied", false)))
    val permanentSleeper = new CountingSleeper
    val permanentReport = adapter(permanentTransport, permanentSleeper).write(Vector(record()))
    assertEquals(permanentReport.written, 0)
    assertEquals(permanentReport.rejected.size, 1)
    assert(permanentReport.rejected.head.reason.contains("AccessDeniedException"))
    assertEquals(permanentTransport.requests.size, 1)
    assertEquals(permanentSleeper.delays.size, 0)
  }

  test("retry exhaustion reports terminal rejected vectors and the actual retry count") {
    val transport = new FakeTransport
    transport.results.enqueue(Left(StorageFailure("ThrottlingException", "temporary", true)))
    transport.results.enqueue(Left(StorageFailure("ThrottlingException", "still throttled", true)))
    val sleeper = new CountingSleeper
    val report = adapter(transport, sleeper, maxAttempts = 2).write(Vector(record()))
    assertEquals(report.written, 0)
    assertEquals(report.retriedCalls, 1)
    assertEquals(report.rejected.size, 1)
    assert(report.rejected.head.reason.contains("ThrottlingException"))
    assertEquals(transport.requests.size, 2)
    assertEquals(sleeper.delays.toVector, Vector(100L))
  }

  test("permanent per-vector rejection remains visible in terminal write accounting") {
    val transport = new FakeTransport
    val rejected = VectorRejection(indexA, "stable-key", "invalid metadata")
    transport.results.enqueue(Right(Vector(rejected)))
    val report = adapter(transport).write(Vector(record()))
    assertEquals(report.written, 0)
    assertEquals(report.rejected, Vector(rejected))
    assertEquals(report.alreadyPresent, 0)
  }

  test("final transmitted metadata UTF-8 byte cap includes generated fingerprint and is enforced before effects") {
    val multibyte = record().copy(metadata = metadata().copy(
      researcherId = Some("研究者🔬"),
      source = "résumé-é"
    ))
    val wire = VectorsJson.putRequest(indexA, Vector(multibyte), bucket)
    val wireMetadata = wire("vectors")(0)("metadata")
    assert(wireMetadata.obj.contains("identityFingerprint"))
    val exactBytes = CanonicalJson.render(wireMetadata).getBytes("UTF-8").length
    val withinTransport = new FakeTransport
    val withinRegistry = new FakeRegistry
    val within = new S3VectorsAdapter(withinTransport, withinRegistry, bucket, configs,
      NoopRetrySleeper, maxFilterableMetadataBytes = exactBytes)
    assertEquals(within.write(Vector(multibyte)).written, 1)
    assertEquals(CanonicalJson.render(withinTransport.requests.head("vectors")(0)("metadata")),
      CanonicalJson.render(wireMetadata))

    val overTransport = new FakeTransport
    val overRegistry = new FakeRegistry
    val over = new S3VectorsAdapter(overTransport, overRegistry, bucket, configs,
      NoopRetrySleeper, maxFilterableMetadataBytes = exactBytes - 1)
    intercept[IllegalArgumentException](over.write(Vector(multibyte)))
    assertEquals(overRegistry.reservedRecords.size, 0)
    assertEquals(overTransport.fingerprintReads, 0)
    assertEquals(overTransport.requests.size, 0)
  }

  test("real Dynamo identity registry isolates destination buckets and retains complete provenance") {
    val dynamo = new LocalConditionalDynamo
    val registry = new DynamoVectorIdentityRegistry(new ConditionalDynamoStore(dynamo))
    val value = record()
    assertEquals(registry.reserve("scholarchain-fixture-bucket", value), VectorReservation.Reserved)
    assertEquals(registry.reserve("scholarchain-fixture-bucket", value), VectorReservation.SameFingerprint)
    assertEquals(registry.reserve("other-fixture-bucket", value), VectorReservation.Reserved)
    assertEquals(dynamo.all.size, 2)
    val persisted = dynamo.all.map(_("payload")).toVector
    assert(persisted.forall(_("provenance")("runId").str == baseRun.runId))
    assert(persisted.forall(_("provenance")("sourceHash").str == baseRun.sourceHash))
    assert(persisted.forall(_("provenance")("policyHash").str == baseRun.policyHash))
    assert(persisted.forall(_("provenance")("buildHash").str == baseRun.buildHash))
    assert(persisted.forall(_("sourceReferences")(0)("sha256").str == ref.sha256))
    assert(persisted.forall(_("record")("producerRow")("index").str == indexA))
    assert(persisted.forall(_("record")("producerRow")("key").str == value.key))
  }

  test("bucket-aware Dynamo reservation rejects overlapping conflicting writer before vector put") {
    val dynamo = new LocalConditionalDynamo
    val registry = new DynamoVectorIdentityRegistry(new ConditionalDynamoStore(dynamo))
    val transport = new BlockingPutTransport
    val first = record()
    val conflicting = record(run = baseRun.copy(runId = "run-vector-conflict", sourceHash = "f" * 64))
    assertNotEquals(first.metadata.run.runId, conflicting.metadata.run.runId)
    assertEquals((first.index, first.key), (conflicting.index, conflicting.key))
    val firstAdapter = new S3VectorsAdapter(transport, registry, bucket, configs, NoopRetrySleeper)
    val firstResult = new AtomicReference[Either[Throwable, VectorWriteReport]]()
    val writer = new Thread(() => {
      try firstResult.set(Right(firstAdapter.write(Vector(first))))
      catch { case error: Throwable => firstResult.set(Left(error)) }
    })
    writer.start()
    try {
      assert(transport.putEntered.await(2, TimeUnit.SECONDS), "first writer did not reach pending vector PUT")
      val competing = new S3VectorsAdapter(transport, registry, bucket, configs, NoopRetrySleeper)
      val error = intercept[StorageFailure](competing.write(Vector(conflicting)))
      assertEquals(error.code, "VectorKeyConflict")
      assertEquals(transport.puts.get(), 1, "conflicting writer must fail before its vector PUT")
      assertEquals(transport.gets.get(), 1, "conflicting writer must fail before its vector GET")
    } finally {
      transport.releasePut.countDown()
      writer.join(3000)
    }
    assert(!writer.isAlive, "first writer did not finish after releasing the pending PUT")
    assertEquals(firstResult.get().toOption.map(_.written), Some(1))
    assertEquals(transport.puts.get(), 1)
  }
}
