package edu.uic.scholarchain.storage

import munit.FunSuite
import ujson.*

import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.collection.mutable

/** Cross-service protocol-boundary tests using only repository-owned fakes. */
class Phase7HttpAdversarialSuite extends FunSuite {
  private val bucket = "phase7-fixture-bucket"
  private val vectorBucket = "phase7-vector-fixture"
  private val physicalLedger = "phase7-run-ledger"
  private val physicalEvidence = "phase7-evidence-bundle"
  private val loaderRole = "arn:aws:iam::123456789012:role/phase7-fixture-loader"
  private val run = RunProvenance(
    "run-http-fixture",
    "SYNTHETIC-http-protocol-test",
    "phase7-http-test-policy",
    Some("inclusive2020-2023"),
    Some(2020),
    Some(2023),
    "a" * 64,
    "b" * 64,
    "c" * 64,
    "d" * 64,
    "e" * 64
  )
  private val indexNames = Vector(
    "researcher-profile-v1",
    "collaboration-community-v1",
    "paper-abstract-v1",
    "collaboration-path-v1",
    "topic-institution-summary-v1"
  )
  private val indexConfigs = indexNames.map(name => VectorIndexConfig(name, 2, "fixture-model-v1", "cosine"))
  private val targets = AwsStorageTargets(
    bucket,
    vectorBucket,
    "us-east-1",
    loaderRole,
    URI.create("https://neptune-fixture.cluster-abc.us-east-1.neptune.amazonaws.com:8182"),
    indexConfigs
  )
  private val endpointByService = Map(
    "s3" -> URI.create("https://s3.us-east-1.amazonaws.com"),
    "dynamodb" -> URI.create("https://dynamodb.us-east-1.amazonaws.com"),
    "s3vectors" -> URI.create("https://s3vectors.us-east-1.api.aws"),
    "neptune-db" -> targets.neptuneEndpoint
  )
  private val allowedResources = Set(
    bucket,
    vectorBucket,
    physicalLedger,
    physicalEvidence,
    loaderRole,
    targets.neptuneEndpoint.getAuthority
  )
  private val approvedPrefix = s"/$bucket/graph/neptune-load/run_id=run-001/"

  private def json(value: Value): Array[Byte] = CanonicalJson.render(value).getBytes(StandardCharsets.UTF_8)
  private def response(status: Int = 200, value: Value = Obj(), headers: Map[String, String] = Map.empty) =
    StorageHttpResponse(status, headers, json(value))

  private final class FixtureSigner extends StorageHttpSigner {
    var calls = 0
    override def sign(request: StorageHttpRequest): StorageHttpRequest = {
      calls += 1
      request
    }
  }

  private final class FixtureExchange extends StorageHttpExchange {
    val requests = mutable.ArrayBuffer.empty[StorageHttpRequest]
    val timeouts = mutable.ArrayBuffer.empty[Long]
    val responseLimits = mutable.ArrayBuffer.empty[Long]
    private val queued = mutable.Queue.empty[StorageHttpResponse]
    var behavior: Option[(StorageHttpRequest, Long, Long) => StorageHttpResponse] = None
    def enqueue(values: StorageHttpResponse*): Unit = synchronized { queued ++= values }
    override def send(
        request: StorageHttpRequest,
        timeoutMillis: Long,
        maxResponseBodyBytes: Long
    ): StorageHttpResponse = synchronized {
      requests += request.copy(body = request.body.clone())
      timeouts += timeoutMillis
      responseLimits += maxResponseBodyBytes
      behavior match {
        case Some(f) => f(request, timeoutMillis, maxResponseBodyBytes)
        case None => queued.dequeue()
      }
    }
  }

  private final case class Harness(
      dispatcher: BoundedHttpDispatcher,
      guard: StorageCallGuard,
      signer: FixtureSigner,
      exchange: FixtureExchange
  )

  private def harness(
      exchange: FixtureExchange,
      maxRequests: Int = 16,
      maxBytes: Long = 1024 * 1024,
      callTimeoutMillis: Long = 1500
  ): Harness = {
    val guard = new StorageCallGuard(
      maxRequests,
      maxBytes,
      System.currentTimeMillis() + 10000,
      callTimeoutMillis,
      () => System.currentTimeMillis()
    )
    val signer = new FixtureSigner
    val dispatcher = new BoundedHttpDispatcher(
      endpointByService,
      allowedResources,
      Set(approvedPrefix),
      maxBytes,
      callTimeoutMillis,
      guard,
      signer,
      exchange,
      readOnlyS3KeyPrefixes = Set(approvedPrefix)
    )
    Harness(dispatcher, guard, signer, exchange)
  }

  private def directDynamoRequest(
      operation: StorageHttpOperation = StorageHttpOperation.DynamoPutItem,
      resource: String = physicalLedger,
      tableName: String = physicalLedger,
      target: String = "DynamoDB_20120810.PutItem"
  ): StorageHttpRequest =
    StorageHttpRequest(
      operation,
      URI.create("https://dynamodb.us-east-1.amazonaws.com/"),
      resource,
      Map("Content-Type" -> "application/x-amz-json-1.0", "X-Amz-Target" -> target),
      json(Obj("TableName" -> tableName, "Item" -> Obj()))
    )

  test("DynamoDB adapter maps logical tables and operation headers to the explicit physical target") {
    val exchange = new FixtureExchange
    exchange.enqueue(response())
    val h = harness(exchange)
    val transport = new AwsDynamoTransport(h.dispatcher, targets,
      Map("RunLedger" -> physicalLedger, "EvidenceBundle" -> physicalEvidence))
    val logical = DdbPayloadExamples.validFive(run).find(_.table == DdbTable.RunLedger).get
    transport.putItem(DdbWire.putItem(logical))
    assertEquals(exchange.requests.size, 1)
    val sent = exchange.requests.head
    assertEquals(sent.resource, physicalLedger)
    assertEquals(ujson.read(new String(sent.body, StandardCharsets.UTF_8))("TableName").str, physicalLedger)
    assertEquals(sent.headers("X-Amz-Target"), "DynamoDB_20120810.PutItem")
    assertEquals(h.guard.requestCount, 1)
  }

  test("DynamoDB body table and action header mismatches are rejected before signing or exchange") {
    val exchange = new FixtureExchange
    val h = harness(exchange)
    intercept[IllegalArgumentException](h.dispatcher.dispatch(
      directDynamoRequest(tableName = "attacker-controlled-table")
    ))
    intercept[IllegalArgumentException](h.dispatcher.dispatch(
      directDynamoRequest(target = "DynamoDB_20120810.GetItem")
    ))
    assertEquals(h.signer.calls, 0)
    assertEquals(exchange.requests.size, 0)
    assertEquals(h.guard.requestCount, 0)
  }

  test("DynamoDB body __type without error headers drives conditional reread by its parsed exception") {
    val item = DdbItem(
      DdbTable.RunLedger,
      "run-http-fixture",
      "source-validation#fixture-count",
      DdbPayloadSchema.payload(DdbTable.RunLedger, "source-validation", run,
        Obj("recordType" -> "source-validation", "recordId" -> "fixture-count",
          "producerRow" -> Obj("count" -> 1)))
    )
    val encoded = DdbWire.putItem(item)("Item")
    val errorBodies = Vector(
      Obj("__type" -> "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException", "message" -> "private detail"),
      Obj("__type" -> "ConditionalCheckFailedException", "message" -> "private detail")
    )
    errorBodies.foreach { errorBody =>
      val exchange = new FixtureExchange
      exchange.enqueue(
        response(400, errorBody),
        response(value = Obj("Item" -> encoded))
      )
      val h = harness(exchange)
      val transport = new AwsDynamoTransport(h.dispatcher, targets,
        Map("RunLedger" -> physicalLedger, "EvidenceBundle" -> physicalEvidence))
      val result = new ConditionalDynamoStore(transport).put(item)
      assertEquals(result, ConditionalWriteResult.AlreadyPresentSame)
      assertEquals(exchange.requests.map(_.headers("X-Amz-Target")).toVector,
        Vector("DynamoDB_20120810.PutItem", "DynamoDB_20120810.GetItem"))
      assertEquals(h.guard.requestCount, 2)
      assert(!exchange.requests.headOption.exists(request =>
        new String(request.body, StandardCharsets.UTF_8).contains("private detail")))
      h.dispatcher.close()
    }
  }

  test("DynamoDB conditional body conflict rereads to distinguish differing content") {
    val item = DdbItem(
      DdbTable.RunLedger,
      "run-http-fixture",
      "source-validation#fixture-count",
      DdbPayloadSchema.payload(DdbTable.RunLedger, "source-validation", run,
        Obj("recordType" -> "source-validation", "recordId" -> "fixture-count",
          "producerRow" -> Obj("count" -> 1)))
    )
    val differentItem = DdbItem(
      DdbTable.RunLedger,
      item.pk,
      item.sk,
      DdbPayloadSchema.payload(DdbTable.RunLedger, "source-validation", run,
        Obj("recordType" -> "source-validation", "recordId" -> "fixture-count",
          "producerRow" -> Obj("count" -> 2)))
    )
    val different = DdbWire.putItem(differentItem)("Item")
    val exchange = new FixtureExchange
    exchange.enqueue(
      response(400, Obj("__type" -> "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException")),
      response(value = Obj("Item" -> different))
    )
    val h = harness(exchange)
    val transport = new AwsDynamoTransport(h.dispatcher, targets,
      Map("RunLedger" -> physicalLedger, "EvidenceBundle" -> physicalEvidence))
    assertEquals(new ConditionalDynamoStore(transport).put(item), ConditionalWriteResult.Conflict)
    assertEquals(exchange.requests.map(_.operation).toVector,
      Vector(StorageHttpOperation.DynamoPutItem, StorageHttpOperation.DynamoGetItem))
    h.dispatcher.close()
  }

  test("DynamoDB unknown and throttling JSON errors are classified safely without reread") {
    val item = DdbItem(
      DdbTable.RunLedger,
      "run-http-fixture",
      "source-validation#fixture-count",
      DdbPayloadSchema.payload(DdbTable.RunLedger, "source-validation", run,
        Obj("recordType" -> "source-validation", "recordId" -> "fixture-count",
          "producerRow" -> Obj("count" -> 1)))
    )
    Vector(
      (Obj("__type" -> "UnknownPrivateException", "message" -> "private detail"), "Http400", false),
      (Obj("__type" -> "com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException",
        "message" -> "private detail"), "ProvisionedThroughputExceededException", true)
    ).foreach { case (body, expectedCode, retryable) =>
      val exchange = new FixtureExchange
      exchange.enqueue(response(400, body))
      val h = harness(exchange)
      val transport = new AwsDynamoTransport(h.dispatcher, targets,
        Map("RunLedger" -> physicalLedger, "EvidenceBundle" -> physicalEvidence))
      val failure = intercept[StorageFailure](new ConditionalDynamoStore(transport).put(item))
      assertEquals(failure.code, expectedCode)
      assertEquals(failure.retryable, retryable)
      assert(!failure.getMessage.contains("private detail"))
      assertEquals(exchange.requests.map(_.operation).toVector, Vector(StorageHttpOperation.DynamoPutItem))
      h.dispatcher.close()
    }
  }

  test("DynamoDB malformed or untyped 400 bodies stay generic and never trigger a conditional reread") {
    val item = DdbItem(
      DdbTable.RunLedger,
      "run-http-fixture",
      "source-validation#fixture-count",
      DdbPayloadSchema.payload(DdbTable.RunLedger, "source-validation", run,
        Obj("recordType" -> "source-validation", "recordId" -> "fixture-count",
          "producerRow" -> Obj("count" -> 1)))
    )
    val malformedBodies = Vector(
      Array.emptyByteArray,
      "{".getBytes(StandardCharsets.UTF_8),
      json(Obj()),
      json(Obj("__type" -> 17)),
      Array.fill[Byte](16 * 1024 + 1)('x'.toByte)
    )
    malformedBodies.foreach { body =>
      val exchange = new FixtureExchange
      exchange.enqueue(StorageHttpResponse(400, Map.empty, body))
      val h = harness(exchange)
      val transport = new AwsDynamoTransport(h.dispatcher, targets,
        Map("RunLedger" -> physicalLedger, "EvidenceBundle" -> physicalEvidence))
      val failure = intercept[StorageFailure](new ConditionalDynamoStore(transport).put(item))
      assertEquals(failure.code, "Http400")
      assert(!failure.retryable)
      assert(!failure.getMessage.contains("private"))
      assertEquals(exchange.requests.map(_.operation).toVector, Vector(StorageHttpOperation.DynamoPutItem))
      assertEquals(h.guard.requestCount, 1)
      h.dispatcher.close()
    }
  }

  test("S3 Vectors bucket, index and action path spoofing are rejected before fake effects") {
    val exchange = new FixtureExchange
    val h = harness(exchange)
    val api = new AwsVectorsRestApi(h.dispatcher, targets)
    intercept[IllegalArgumentException](api.createIndex(Obj(
      "vectorBucketName" -> "attacker-vector-bucket",
      "indexName" -> indexNames.head,
      "dimension" -> 2,
      "distanceMetric" -> "cosine",
      "dataType" -> "float32"
    )))
    val wrongIndex = StorageHttpRequest(
      StorageHttpOperation.VectorsCreateIndex,
      URI.create(s"https://s3vectors.us-east-1.api.aws/CreateIndex"),
      vectorBucket,
      Map("Content-Type" -> "application/json"),
      json(Obj("vectorBucketName" -> vectorBucket, "indexName" -> "unapproved-index"))
    )
    intercept[IllegalArgumentException](h.dispatcher.dispatch(wrongIndex))
    val wrongPath = wrongIndex.copy(uri = URI.create("https://s3vectors.us-east-1.api.aws/DeleteIndex"),
      body = json(Obj("vectorBucketName" -> vectorBucket, "indexName" -> indexNames.head)))
    intercept[IllegalArgumentException](h.dispatcher.dispatch(wrongPath))
    assertEquals(h.signer.calls, 0)
    assertEquals(exchange.requests.size, 0)
  }

  test("S3 path traversal and query injection are blocked before signing or exchange") {
    val exchange = new FixtureExchange
    val h = harness(exchange)
    val s3 = new AwsS3RestApi(h.dispatcher, targets)
    intercept[IllegalArgumentException](s3.getObject(bucket, "../../outside/secret.txt", "fixture-v1"))
    val list = new AwsS3ListApi(h.dispatcher, targets)
    intercept[IllegalArgumentException](list.listObjectsV2(Obj(
      "Bucket" -> bucket,
      "Prefix" -> "../../outside/",
      "MaxKeys" -> 3
    )))
    val injectedQuery = StorageHttpRequest(
      StorageHttpOperation.S3GetObject,
      URI.create(s"https://s3.us-east-1.amazonaws.com/$bucket/graph/neptune-load/run_id=run-001/vertices.csv?versionId=v1&other=1"),
      bucket,
      Map.empty,
      Array.emptyByteArray
    )
    intercept[IllegalArgumentException](h.dispatcher.dispatch(injectedQuery))
    assertEquals(h.signer.calls, 0)
    assertEquals(exchange.requests.size, 0)
  }

  test("Neptune seal inspection uses bounded read-only S3 GETs and forbids writes to its prefix") {
    val exchange = new FixtureExchange
    exchange.enqueue(response(), response(), response())
    val h = harness(exchange)
    val retentionKey = "graph/neptune-load/run_id=run-001/content=" + ("a" * 64) + "/vertices.csv"
    val requests = Vector(
      StorageHttpRequest(StorageHttpOperation.S3GetBucketPolicy,
        URI.create(s"https://s3.us-east-1.amazonaws.com/$bucket?policy"), bucket, Map.empty, Array.emptyByteArray),
      StorageHttpRequest(StorageHttpOperation.S3GetBucketLifecycle,
        URI.create(s"https://s3.us-east-1.amazonaws.com/$bucket?lifecycle"), bucket, Map.empty, Array.emptyByteArray),
      StorageHttpRequest(StorageHttpOperation.S3GetObjectRetention,
        URI.create(s"https://s3.us-east-1.amazonaws.com/$bucket/$retentionKey?retention&versionId=fixture-v1"),
        bucket, Map.empty, Array.emptyByteArray)
    )
    requests.foreach(h.dispatcher.dispatch)
    assertEquals(exchange.requests.map(_.operation).toVector, Vector(
      StorageHttpOperation.S3GetBucketPolicy,
      StorageHttpOperation.S3GetBucketLifecycle,
      StorageHttpOperation.S3GetObjectRetention
    ))
    assert(exchange.requests.forall(_.method == "GET"))
    val write = StorageHttpRequest(StorageHttpOperation.S3PutObject,
      URI.create(s"https://s3.us-east-1.amazonaws.com/$bucket/graph/neptune-load/run_id=run-001/new.csv"),
      bucket, Map.empty, Array.emptyByteArray)
    intercept[IllegalArgumentException](h.dispatcher.dispatch(write))
    assertEquals(exchange.requests.size, 3)
    assertEquals(h.signer.calls, 3)
  }

  private final class FixtureVectorRegistry extends VectorIdentityRegistry {
    override def reserve(vectorBucketName: String, record: VectorRecord): VectorReservation =
      VectorReservation.Reserved
  }

  private def vectorAdapter(h: Harness, maxAttempts: Int): S3VectorsAdapter = {
    val rest = new AwsVectorsRestApi(h.dispatcher, targets)
    new S3VectorsAdapter(
      new S3VectorsApiTransport(rest),
      new FixtureVectorRegistry,
      vectorBucket,
      indexConfigs,
      NoopRetrySleeper,
      maxBatchVectors = 8,
      maxFilterableMetadataBytes = 1500,
      maxAttempts = maxAttempts,
      maxRecordsPerCall = 8,
      maxRequestBytes = 64 * 1024
    )
  }

  private def syntheticVector: VectorRecord = {
    val text = "synthetic source summary"
    val ref = SourceReference(
      s"s3://$bucket/semantic-context/run_id=${run.runId}/summary.txt",
      "synthetic-version-1",
      Hashing.sha256(text),
      text.getBytes(StandardCharsets.UTF_8).length.toLong
    )
    val metadata = VectorMetadata(
      Some("researcher:synthetic"),
      Some(2020),
      Some(2023),
      "synthetic-source",
      None,
      None,
      None,
      "researcher-profile",
      run,
      "fixture-model-v1",
      ref
    )
    VectorRecord(indexNames.head, "synthetic-vector-key", Vector(0.25f, 0.75f), metadata)
  }

  test("transient vector retry consumes a bounded HTTP request for every attempt") {
    val exchange = new FixtureExchange
    exchange.enqueue(
      response(value = Obj("vectors" -> Arr())),
      response(429, Obj("message" -> "slow down"), Map("x-amzn-errortype" -> "ThrottlingException")),
      response()
    )
    val h = harness(exchange, maxRequests = 3)
    val report = vectorAdapter(h, maxAttempts = 2).write(Vector(syntheticVector))
    assertEquals(report.written, 1)
    assertEquals(report.retriedCalls, 1)
    assertEquals(exchange.requests.map(_.operation).toVector, Vector(
      StorageHttpOperation.VectorsGetVectors,
      StorageHttpOperation.VectorsPutVectors,
      StorageHttpOperation.VectorsPutVectors
    ))
    assertEquals(h.guard.requestCount, 3)
    assertEquals(h.guard.byteCount, exchange.requests.map(_.body.length.toLong).sum +
      exchange.requests.indices.map(i => if (i == 0) json(Obj("vectors" -> Arr())).length.toLong
        else if (i == 1) json(Obj("message" -> "slow down")).length.toLong else json(Obj()).length.toLong).sum)
    assert(exchange.timeouts.forall(_ > 0L))
    assert(exchange.responseLimits.forall(_ > 0L))
  }

  test("permanent vector rejection is recorded without retrying the HTTP operation") {
    val exchange = new FixtureExchange
    exchange.enqueue(
      response(value = Obj("vectors" -> Arr())),
      response(403, Obj("message" -> "forbidden"), Map("x-amzn-errortype" -> "AccessDeniedException"))
    )
    val h = harness(exchange, maxRequests = 2)
    val report = vectorAdapter(h, maxAttempts = 4).write(Vector(syntheticVector))
    assertEquals(report.written, 0)
    assertEquals(report.retriedCalls, 0)
    assertEquals(report.rejected.size, 1)
    assert(report.rejected.head.reason.contains("AccessDeniedException"))
    assertEquals(exchange.requests.map(_.operation).toVector, Vector(
      StorageHttpOperation.VectorsGetVectors,
      StorageHttpOperation.VectorsPutVectors
    ))
    assertEquals(h.guard.requestCount, 2)
  }

  test("timed out fake exchange is explicitly uncertain and closing the guard permits no new dispatch") {
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val finished = new CountDownLatch(1)
    val committed = new AtomicInteger(0)
    val exchange = new FixtureExchange
    exchange.behavior = Some { (_, _, _) =>
      started.countDown()
      var released = false
      while (!released) {
        try released = release.await(20, TimeUnit.MILLISECONDS)
        catch { case _: InterruptedException => () }
      }
      committed.incrementAndGet()
      finished.countDown()
      response()
    }
    val h = harness(exchange, maxRequests = 2, callTimeoutMillis = 100)
    val request = StorageHttpRequest(
      StorageHttpOperation.S3HeadObject,
      URI.create(s"https://s3.us-east-1.amazonaws.com/$bucket/graph/neptune-load/run_id=run-001/vertices.csv"),
      bucket,
      Map.empty,
      Array.emptyByteArray
    )
    val result = new AtomicReference[Either[Throwable, StorageHttpResponse]]()
    val caller = new Thread(() => {
      try result.set(Right(h.dispatcher.dispatch(request)))
      catch { case error: Throwable => result.set(Left(error)) }
    })
    caller.start()
    try {
      assert(started.await(2, TimeUnit.SECONDS), "fake exchange did not start")
      caller.join(2000)
      assert(!caller.isAlive, "bounded dispatch did not time out the blocked fake exchange")
      val timeout = result.get().left.toOption.get.asInstanceOf[StorageFailure]
      assertEquals(timeout.code, "ContractTimeout")
      assert(timeout.getMessage.toLowerCase.contains("uncertain"))
      assertEquals(committed.get(), 0)
      intercept[IllegalArgumentException](h.dispatcher.dispatch(request))
      assertEquals(exchange.requests.size, 1)
      assertEquals(h.guard.requestCount, 1)
    } finally {
      release.countDown()
      caller.join(2000)
      assert(finished.await(2, TimeUnit.SECONDS), "non-cooperative fake did not finish after release")
      h.dispatcher.close()
    }
    assertEquals(committed.get(), 1, "the timed-out fake call may still complete; timeout does not retract remote effects")
    assertEquals(exchange.requests.size, 1)
  }
}
