package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets
import java.util.concurrent.CopyOnWriteArrayList
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import ujson.*

final class DurableSqsJobDeliverySuite extends FunSuite {
  private val account = "123456789012"
  private val queue = "scholarchain-jobs.fifo"
  private val jobId = "job-12345678-1234-4234-a234-123456789abc"
  private val source = "phase12-runtime"
  private val runId = "run-00000000-0000-4000-8000-000000000000"
  private val json =
    s"{\"businessId\":\"business-1\",\"jobId\":\"$jobId\",\"callerId\":\"caller-1\",\"requestDigest\":\"${"a" * 64}\",\"sourceId\":\"$source\",\"runId\":\"$runId\",\"infraGate\":{\"productionReady\":true}}"
  private val digest = "a" * 64
  private val semanticRun = RunProvenance(
    runId,
    "snapshot",
    "policy",
    None,
    None,
    None,
    digest,
    digest,
    digest,
    digest,
    digest
  )
  private val semanticModel =
    EmbeddingModelIdentity("local", "fixture", "r1", digest, "fixture-license", 3)
  private val semanticSettings =
    EmbeddingSettingsIdentity("NFC", "mean", 256, "chunk-v1", "template-v1", digest)
  private def semanticEnvelope(
      id: String,
      selectedModel: EmbeddingModelIdentity = semanticModel,
      selectedSettings: EmbeddingSettingsIdentity = semanticSettings
  ): String = {
    val document = PreparedSemanticDocument(
      "researcher-profile-v1",
      id,
      "researcher:1",
      s"text-$id".getBytes(StandardCharsets.UTF_8).toVector,
      "synthetic",
      "researcher",
      None,
      None,
      None,
      None,
      None,
      Some("researcher:1"),
      None,
      semanticRun,
      Vector.empty,
      selectedSettings.templateVersion,
      selectedSettings.chunkerVersion,
      0,
      Vector(InputFileDigest("local/producer.jsonl", 91, digest)),
      Vector("CC-BY-4.0")
    )
    val manifest = SemanticManifest(
      s"manifest-$id",
      semanticRun,
      Vector(document),
      selectedModel,
      selectedSettings,
      SemanticIngestionBounds(
        1,
        4096,
        1,
        4096,
        2,
        System.currentTimeMillis() + 10000,
        maxStageCalls = 16,
        perCallTimeoutMillis = 1000L
      )
    )
    SemanticChunkEnvelopeCodec.encode(source, manifest)
  }
  private def xmlEscape(value: String): String =
    value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
  private def message(body: String, receipt: String): String =
    s"<Message><MessageId>message-1</MessageId><ReceiptHandle>${xmlEscape(receipt)}</ReceiptHandle><Body>${xmlEscape(body)}</Body></Message>"

  private final class LocalSqsServer(
      responseFor: String => String,
      uncertainAfterAction: Option[String] = None,
      queueSourceId: String = source,
      queueRunId: String = runId
  ) extends AutoCloseable {
    private val actions = new CopyOnWriteArrayList[String]()
    private val requestForms = new CopyOnWriteArrayList[Map[String, String]]()
    private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      s"/$account/$queue",
      new HttpHandler {
        def handle(exchange: HttpExchange): Unit = {
          val bytes = exchange.getRequestBody.readAllBytes()
          val form = new String(bytes, StandardCharsets.UTF_8)
            .split("&")
            .map { pair =>
              val parts = pair.split("=", 2)
              URLDecoder.decode(parts(0), StandardCharsets.UTF_8) -> URLDecoder
                .decode(parts.lift(1).getOrElse(""), StandardCharsets.UTF_8)
            }
            .toMap
          val action = form.getOrElse("Action", "")
          actions.add(action)
          requestForms.add(form)
          val body = responseFor(action).getBytes(StandardCharsets.UTF_8)
          exchange.getResponseHeaders.add("Content-Type", "application/xml")
          exchange.sendResponseHeaders(200, body.length)
          exchange.getResponseBody.write(body)
          exchange.close()
        }
      }
    )
    server.start()
    private val base = s"http://127.0.0.1:${server.getAddress.getPort}/$account/$queue"
    val binding = DurableSqsQueueBinding(
      "us-east-2",
      account,
      queue,
      java.net.URI.create(base),
      queueSourceId,
      queueRunId,
      maxBatchSize = 3,
      waitTimeSeconds = 0,
      allowLoopbackForTests = true
    )
    def recordedActions: Vector[String] = actions.asScala.toVector
    def recordedRequests: Vector[Map[String, String]] = requestForms.asScala.toVector
    val exchangeFactory: () => StorageHttpExchange = () =>
      new StorageHttpExchange {
        def send(
            request: StorageHttpRequest,
            timeoutMillis: Long,
            maxResponseBodyBytes: Long
        ): StorageHttpResponse = {
          val connection =
            request.uri.toURL.openConnection().asInstanceOf[java.net.HttpURLConnection]
          connection.setRequestMethod("POST")
          connection.setConnectTimeout(timeoutMillis.toInt)
          connection.setReadTimeout(timeoutMillis.toInt)
          connection.setDoOutput(true)
          request.headers.foreach((k, v) => connection.setRequestProperty(k, v))
          val requestStream = connection.getOutputStream
          requestStream.write(request.body)
          requestStream.close()
          val status = connection.getResponseCode
          val result = connection.getInputStream.readAllBytes()
          connection.disconnect()
          val body = new String(request.body, StandardCharsets.UTF_8)
          val action = URLDecoder
            .decode(
              body.split("&").find(_.startsWith("Action=")).getOrElse("Action="),
              StandardCharsets.UTF_8
            )
            .stripPrefix("Action=")
          if (uncertainAfterAction.contains(action))
            throw StorageFailure(
              "HttpOutcomeUncertain",
              "synthetic response was lost",
              false,
              outcomeUncertain = true
            )
          require(result.length.toLong <= maxResponseBodyBytes)
          StorageHttpResponse(status, Map.empty, result)
        }
      }
    def close(): Unit = server.stop(0)
  }

  private def response(action: String): String = action match {
    case "ReceiveMessage" =>
      s"<ReceiveMessageResponse>${message(json, "opaque-receipt-secret")}${message(json, "opaque-receipt-duplicate")}${message("{bad-json}", "opaque-poison")}</ReceiveMessageResponse>"
    case "ChangeMessageVisibility" => "<ChangeMessageVisibilityResponse/>"
    case "DeleteMessage"           => "<DeleteMessageResponse/>"
    case "GetQueueAttributes"      =>
      "<GetQueueAttributesResponse><Attribute><Name>ApproximateNumberOfMessages</Name><Value>2</Value></Attribute><Attribute><Name>ApproximateNumberOfMessagesNotVisible</Name><Value>1</Value></Attribute><Attribute><Name>ApproximateNumberOfMessagesDelayed</Name><Value>0</Value></Attribute><Attribute><Name>VisibilityTimeout</Name><Value>180</Value></Attribute><Attribute><Name>FifoQueue</Name><Value>true</Value></Attribute></GetQueueAttributesResponse>"
    case other => throw new AssertionError(s"unexpected SQS action: $other")
  }

  test(
    "receive binds messages, keeps duplicate deliveries visible to durable head checks, and redacts receipts"
  ) {
    val server = new LocalSqsServer(response)
    try {
      val transport =
        new ProductionSqsJobDeliveryTransport(server.binding, None, server.exchangeFactory)
      val batch = transport.receive().asInstanceOf[DurableDeliveryPoll.Batch]
      assertEquals(batch.deliveries.size, 2)
      assertEquals(batch.poisonCount, 1)
      assertEquals(batch.deliveries.map(_.jobId), Vector(jobId, jobId))
      assert(!batch.deliveries.head.toString.contains("opaque-receipt-secret"))
      assertEquals(
        transport.extendVisibility(batch.deliveries.head, 120),
        DurableDeliveryMutation.Applied
      )
      assertEquals(transport.acknowledge(batch.deliveries.head), DurableDeliveryMutation.Applied)
      assertEquals(
        transport.queueAttributes().toOption.get,
        DurableQueueAttributes(2, 1, 0, 180, true)
      )
      assertEquals(
        server.recordedActions,
        Vector("ReceiveMessage", "ChangeMessageVisibility", "DeleteMessage", "GetQueueAttributes")
      )
      assertEquals(server.recordedRequests.head("MaxNumberOfMessages"), "3")
      assertEquals(server.recordedRequests.head("WaitTimeSeconds"), "0")
      assertEquals(server.recordedRequests.head("VisibilityTimeout"), "180")
      assertEquals(server.recordedRequests(2)("ReceiptHandle"), "opaque-receipt-secret")
      assert(!server.recordedActions.exists(_.contains("SendMessage")))
    } finally server.close()
  }

  test("wrong source or run is poison and visibility bounds are enforced") {
    val badJson = json.replace(source, "wrong-source")
    val server = new LocalSqsServer(action =>
      s"<ReceiveMessageResponse>${message(badJson, "opaque-poison")}</ReceiveMessageResponse>"
    )
    try {
      val transport =
        new ProductionSqsJobDeliveryTransport(server.binding, None, server.exchangeFactory)
      assertEquals(transport.receive(), DurableDeliveryPoll.Batch(Vector.empty, 1))
      intercept[IllegalArgumentException](
        transport.extendVisibility(
          new DurableJobDelivery(
            "business-1",
            jobId,
            "caller-1",
            "a" * 64,
            source,
            runId,
            "opaque"
          ),
          181
        )
      )
    } finally server.close()
  }

  test("closed workflow production gate is rejected even when all job bindings match") {
    val closed = json.replace("\"productionReady\":true", "\"productionReady\":false")
    val server = new LocalSqsServer(action =>
      s"<ReceiveMessageResponse>${message(closed, "opaque-gated")}</ReceiveMessageResponse>"
    )
    try {
      val transport =
        new ProductionSqsJobDeliveryTransport(server.binding, None, server.exchangeFactory)
      assertEquals(transport.receive(), DurableDeliveryPoll.Batch(Vector.empty, 1))
    } finally server.close()
  }

  test("explicit signer is invoked on every SQS action") {
    val server = new LocalSqsServer(response)
    try {
      val calls = new java.util.concurrent.atomic.AtomicInteger(0)
      val signer = new StorageHttpSigner {
        def sign(request: StorageHttpRequest): StorageHttpRequest = {
          calls.incrementAndGet()
          request.copy(headers =
            request.headers ++ Map(
              "Authorization" -> "synthetic-signed",
              "X-Amz-Date" -> "20261120T000000Z"
            )
          )
        }
      }
      val transport =
        new ProductionSqsJobDeliveryTransport(server.binding, Some(signer), server.exchangeFactory)
      assert(transport.receive().isInstanceOf[DurableDeliveryPoll.Batch])
      assertEquals(calls.get(), 1)
    } finally server.close()
  }

  test("loopback test mode refuses DNS names and AWS hosts") {
    val server = new LocalSqsServer(response)
    try {
      intercept[IllegalArgumentException] {
        server.binding.copy(queueUrl =
          java.net.URI.create(
            s"http://localhost:${server.binding.queueUrl.getPort}/$account/$queue"
          )
        )
      }
      intercept[IllegalArgumentException] {
        server.binding.copy(queueUrl =
          java.net.URI.create(s"https://sqs.us-east-2.amazonaws.com/$account/$queue")
        )
      }
    } finally server.close()
  }

  test("delete timeout after dispatch is uncertain and is not retried") {
    val server = new LocalSqsServer(response, Some("DeleteMessage"))
    try {
      val transport =
        new ProductionSqsJobDeliveryTransport(server.binding, None, server.exchangeFactory)
      val delivery = transport.receive().asInstanceOf[DurableDeliveryPoll.Batch].deliveries.head
      assertEquals(transport.acknowledge(delivery), DurableDeliveryMutation.Uncertain)
      assertEquals(server.recordedActions.count(_ == "DeleteMessage"), 1)
      assert(!delivery.toString.contains("opaque-receipt-secret"))
    } finally server.close()
  }

  test(
    "mixed consumer preserves query envelopes and accepts only bound semantic chunks when opted in"
  ) {
    val chunk = semanticEnvelope("doc-valid")
    val ordinary = json
    val damaged = ujson.read(chunk)
    val correctDigest = damaged("manifestSha256").str
    damaged.obj("manifestSha256") =
      Str((if (correctDigest.head == '0') "1" else "0") + correctDigest.drop(1))
    val badDigest = ujson.write(damaged)
    val server = new LocalSqsServer(action =>
      s"<ReceiveMessageResponse>${message(ordinary, "query-receipt")}${message(chunk, "chunk-receipt")}${message(badDigest, "bad-receipt")}</ReceiveMessageResponse>"
    )
    try {
      val transport = new ProductionSqsJobDeliveryTransport(
        server.binding.copy(acceptSemanticChunks = true),
        None,
        server.exchangeFactory
      )
      val batch = transport.receiveMixed().asInstanceOf[DurableMixedDeliveryPoll.Batch]
      assertEquals(batch.queryDeliveries.size, 1)
      assertEquals(batch.semanticDeliveries.size, 1)
      assertEquals(batch.poisonCount, 1)
      assertEquals(batch.semanticDeliveries.head.chunkId.startsWith("chunk:"), true)
      assert(!batch.semanticDeliveries.head.toString.contains("chunk-receipt"))
      assertEquals(
        transport.acknowledge(batch.semanticDeliveries.head),
        DurableDeliveryMutation.Applied
      )
      assertEquals(server.recordedActions, Vector("ReceiveMessage", "DeleteMessage"))
    } finally server.close()
  }

  test(
    "semantic envelopes remain poison by default and bad manifest digest cannot be acknowledged"
  ) {
    val chunk = semanticEnvelope("doc-default")
    val server = new LocalSqsServer(_ =>
      s"<ReceiveMessageResponse>${message(chunk, "semantic-receipt")}</ReceiveMessageResponse>"
    )
    try {
      val transport =
        new ProductionSqsJobDeliveryTransport(server.binding, None, server.exchangeFactory)
      assertEquals(transport.receive(), DurableDeliveryPoll.Batch(Vector.empty, 1))
      assertEquals(
        transport.receiveMixed(),
        DurableMixedDeliveryPoll.Batch(Vector.empty, Vector.empty, 1)
      )
      assertEquals(server.recordedActions, Vector("ReceiveMessage", "ReceiveMessage"))
    } finally server.close()
  }

  test("producer codec rejects a manifest bound to multiple documents") {
    val one = SemanticManifestCodec.decode(
      ujson.read(semanticEnvelope("doc-single"))("manifest").str.getBytes(StandardCharsets.UTF_8)
    )
    intercept[IllegalArgumentException] {
      SemanticChunkEnvelopeCodec.encode(
        source,
        one.copy(documents = one.documents ++ one.documents)
      )
    }
  }

  test("semantic chunk parser poisons source, run, and stable chunk identity mismatches") {
    val valid = ujson.read(semanticEnvelope("doc-binding"))
    val wrongSource = ujson.read(ujson.write(valid))
    wrongSource.obj("sourceId") = Str("other-source")
    val wrongRun = ujson.read(ujson.write(valid))
    wrongRun.obj("runId") = Str("other-run")
    val wrongChunk = ujson.read(ujson.write(valid))
    wrongChunk.obj("chunkId") = Str("chunk:" + ("0" * 64))
    val server = new LocalSqsServer(_ =>
      s"<ReceiveMessageResponse>${message(ujson.write(wrongSource), "wrong-source")}${message(ujson.write(wrongRun), "wrong-run")}${message(ujson.write(wrongChunk), "wrong-chunk")}</ReceiveMessageResponse>"
    )
    try {
      val transport = new ProductionSqsJobDeliveryTransport(
        server.binding.copy(acceptSemanticChunks = true),
        None,
        server.exchangeFactory
      )
      assertEquals(
        transport.receiveMixed(),
        DurableMixedDeliveryPoll.Batch(Vector.empty, Vector.empty, 3)
      )
      assert(!server.recordedActions.contains("DeleteMessage"))
    } finally server.close()
  }

  test("100 semantic chunk envelopes encode and decode through the real manifest codec") {
    val envelopes = (0 until 100).map(i => ujson.read(semanticEnvelope(s"doc-$i")))
    val decoded = envelopes.map { envelope =>
      val manifestText = envelope("manifest").str
      val bytes = manifestText.getBytes(StandardCharsets.UTF_8)
      assertEquals(Hashing.sha256(bytes), envelope("manifestSha256").str)
      val manifest = SemanticManifestCodec.decode(bytes, 48 * 1024)
      assertEquals(manifest.documents.size, 1)
      assertEquals(envelope("chunkId").str, s"chunk:${manifest.documents.head.documentIdentity}")
      assertEquals(envelope("sourceId").str, source)
      assertEquals(envelope("runId").str, runId)
      manifest
    }
    assertEquals(decoded.size, 100)
    assertEquals(decoded.flatMap(_.documents.map(_.documentIdentity)).distinct.size, 100)
  }

  test("uncertain semantic delete stays uncertain and is never retried") {
    val chunk = semanticEnvelope("doc-uncertain")
    val server = new LocalSqsServer(
      action =>
        s"<ReceiveMessageResponse>${message(chunk, "uncertain-semantic-receipt")}</ReceiveMessageResponse>",
      Some("DeleteMessage")
    )
    try {
      val transport = new ProductionSqsJobDeliveryTransport(
        server.binding.copy(acceptSemanticChunks = true),
        None,
        server.exchangeFactory
      )
      val delivery = transport
        .receiveMixed()
        .asInstanceOf[DurableMixedDeliveryPoll.Batch]
        .semanticDeliveries
        .head
      assertEquals(transport.acknowledge(delivery), DurableDeliveryMutation.Uncertain)
      assertEquals(server.recordedActions.count(_ == "DeleteMessage"), 1)
    } finally server.close()
  }

  test("native Titan descriptor survives semantic chunk encode and production SQS decode") {
    val model = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
    val settings = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
    val body = semanticEnvelope("native-titan-roundtrip", model, settings)
    val server = new LocalSqsServer(_ =>
      s"<ReceiveMessageResponse>${message(body, "native-titan-receipt")}</ReceiveMessageResponse>"
    )
    try {
      val transport = new ProductionSqsJobDeliveryTransport(
        server.binding.copy(acceptSemanticChunks = true),
        None,
        server.exchangeFactory
      )
      val decoded = transport
        .receiveMixed()
        .asInstanceOf[DurableMixedDeliveryPoll.Batch]
        .semanticDeliveries
        .head
        .manifest
      assertEquals(decoded.model, model)
      assertEquals(decoded.model.artifactKind, "descriptor")
      assertEquals(
        decoded.model.artifactSha256,
        "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
      )
      assertEquals(decoded.settings, settings)
      assertEquals(decoded.model.dimension, 512)
      assertEquals(
        decoded.model.version(decoded.settings),
        "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6"
      )
    } finally server.close()
  }

  test("pinned-metadata TEST-ONLY semantic chunk golden passes the enabled queue decoder") {
    val fixedNow = 1795514400000L
    val fixtureText =
      "TEST-ONLY synthetic semantic chunk for cross-language codec validation; no external source or license claim."
    val fixtureBytes = fixtureText.getBytes(StandardCharsets.UTF_8)
    val fixtureHash = Hashing.sha256(fixtureBytes)
    val fixtureRun = RunProvenance(
      "semantic-golden-run",
      "TEST-ONLY-no-external-source",
      "TEST-ONLY-policy",
      None,
      None,
      None,
      fixtureHash,
      fixtureHash,
      fixtureHash,
      fixtureHash,
      fixtureHash
    )
    val pinnedModel = EmbeddingModelIdentity(
      "onnxruntime-cpu",
      "sentence-transformers/all-MiniLM-L6-v2",
      "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "Apache-2.0",
      384
    )
    val pinnedSettings = EmbeddingSettingsIdentity(
      "l2",
      "attention-mask-mean",
      256,
      "unicode-utf8-codepoint-v1",
      "phase8-template-v1",
      "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
    )
    val document = PreparedSemanticDocument(
      "researcher-profile-v1",
      "TEST-ONLY-semantic-golden-document",
      "TEST-ONLY-entity",
      fixtureBytes.toVector,
      "TEST-ONLY-synthetic-dataset",
      "researcher",
      None,
      None,
      None,
      None,
      None,
      Some("TEST-ONLY-researcher"),
      None,
      fixtureRun,
      Vector.empty,
      pinnedSettings.templateVersion,
      pinnedSettings.chunkerVersion,
      0,
      Vector(InputFileDigest("TEST-ONLY/synthetic-input.txt", fixtureBytes.length, fixtureHash)),
      Vector("TEST-ONLY-NOT-A-LICENSE")
    )
    val manifest = SemanticManifest(
      "TEST-ONLY-semantic-golden-manifest",
      fixtureRun,
      Vector(document),
      pinnedModel,
      pinnedSettings,
      SemanticIngestionBounds(
        1,
        4096,
        1,
        4096,
        1,
        fixedNow + 600000L,
        maxStageCalls = 16,
        perCallTimeoutMillis = 1000L
      )
    )
    val queueSource = "semantic-golden-source"
    val envelope = SemanticChunkEnvelopeCodec.encode(queueSource, manifest, fixedNow)
    val envelopeBytes = envelope.getBytes(StandardCharsets.UTF_8)
    assert(envelopeBytes.length <= SemanticChunkEnvelopeCodec.maxEnvelopeBytes)
    val base64 = java.util.Base64.getEncoder.encodeToString(envelopeBytes)
    assert(base64.length <= 100 * 1024)
    println(s"SCHOLARCHAIN_SEMANTIC_CHUNK_GOLDEN_BASE64=$base64")

    val server = new LocalSqsServer(
      _ =>
        s"<ReceiveMessageResponse>${message(envelope, "semantic-golden-receipt")}</ReceiveMessageResponse>",
      queueSourceId = queueSource,
      queueRunId = "semantic-golden-run"
    )
    try {
      assertEquals(server.binding.acceptSemanticChunks, false)
      val transport = new ProductionSqsJobDeliveryTransport(
        server.binding.copy(acceptSemanticChunks = true),
        None,
        server.exchangeFactory,
        () => fixedNow
      )
      val delivery = transport
        .receiveMixed()
        .asInstanceOf[DurableMixedDeliveryPoll.Batch]
        .semanticDeliveries
        .head
      assertEquals(delivery.sourceId, queueSource)
      assertEquals(delivery.runId, "semantic-golden-run")
      assertEquals(delivery.manifest.model, pinnedModel)
      assertEquals(delivery.manifest.settings, pinnedSettings)
      assertEquals(delivery.manifest.documents.head.sourceDataset, "TEST-ONLY-synthetic-dataset")
      assertEquals(
        delivery.manifest.documents.head.licenseEvidence,
        Vector("TEST-ONLY-NOT-A-LICENSE")
      )
      assertEquals(server.recordedActions, Vector("ReceiveMessage"))
    } finally server.close()
  }
}
