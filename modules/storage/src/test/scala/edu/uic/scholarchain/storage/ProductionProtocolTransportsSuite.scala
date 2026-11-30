package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import java.io.IOException
import java.net.{InetSocketAddress, Proxy, URLConnection}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*
import munit.FunSuite
import ujson.*

/** Exercises signed protocol mapping against a local loopback HTTP fixture only. */
final class ProductionProtocolTransportsSuite extends FunSuite {
  private val names = Map(
    "RunLedger" -> "local-run-ledger",
    "EntityLinkCache" -> "local-entity-links",
    "QuerySession" -> "local-query-session",
    "EvidenceBundle" -> "local-evidence-bundles",
    "ArtifactRegistry" -> "local-artifact-registry"
  )

  private final class Loopback(handler: HttpExchange => Unit) extends AutoCloseable {
    val server: HttpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      new HttpHandler { def handle(exchange: HttpExchange): Unit = handler(exchange) }
    )
    server.start()
    val uri = java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")
    def close(): Unit = server.stop(0)
  }
  private def respond(
      exchange: HttpExchange,
      status: Int,
      text: String,
      extra: Map[String, String] = Map.empty
  ): Unit = {
    extra.foreach { case (key, value) => exchange.getResponseHeaders.add(key, value) }
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    exchange.sendResponseHeaders(status, bytes.length)
    val out = exchange.getResponseBody
    try out.write(bytes)
    finally out.close()
  }
  private final class LoopbackExchange extends StorageHttpExchange {
    def send(
        request: StorageHttpRequest,
        timeoutMillis: Long,
        maxResponseBodyBytes: Long
    ): StorageHttpResponse = {
      val connection =
        request.uri.toURL.openConnection(Proxy.NO_PROXY).asInstanceOf[java.net.HttpURLConnection]
      connection.setConnectTimeout(timeoutMillis.toInt)
      connection.setReadTimeout(timeoutMillis.toInt)
      connection.setInstanceFollowRedirects(false)
      connection.setRequestMethod(request.method)
      request.headers.foreach { case (key, value) => connection.setRequestProperty(key, value) }
      if (request.body.nonEmpty) {
        connection.setDoOutput(true)
        val out = connection.getOutputStream
        try out.write(request.body)
        finally out.close()
      }
      val status = connection.getResponseCode
      val stream = if (status >= 400) connection.getErrorStream else connection.getInputStream
      val body =
        if (stream == null) Array.emptyByteArray
        else
          try {
            val bytes = stream.readNBytes(Math.toIntExact(maxResponseBodyBytes + 1L))
            if (bytes.length.toLong > maxResponseBodyBytes)
              throw StorageFailure(
                "HttpResponseTooLarge",
                "loopback fixture response exceeded bound",
                false
              )
            bytes
          } finally stream.close()
      StorageHttpResponse(
        status,
        Option(connection.getHeaderFields).toVector
          .flatMap(_.asScala.toVector)
          .flatMap { case (key, values) =>
            Option(key)
              .map(k => k.toLowerCase(java.util.Locale.ROOT) -> values.toArray.mkString(","))
          }
          .toMap,
        body
      )
    }
  }
  private final class FixtureSigner extends StorageHttpSigner {
    val calls = new AtomicInteger(0)
    def sign(request: StorageHttpRequest): StorageHttpRequest = {
      calls.incrementAndGet()
      request.copy(headers =
        request.headers ++ Map(
          "Authorization" -> "fixture-signature",
          "X-Amz-Date" -> "20261120T120000Z"
        )
      )
    }
  }
  private def client(
      uri: java.net.URI,
      signer: Option[StorageHttpSigner] = None,
      timeout: Long = 1500L,
      maxReq: Int = 16384,
      maxResp: Int = 16384
  ): ProductionBoundedStorageHttpClient = {
    val endpoints = ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", uri)
    new ProductionBoundedStorageHttpClient(
      endpoints,
      signer,
      new LoopbackExchange,
      maxReq,
      maxResp,
      10,
      System.currentTimeMillis() + 10000L,
      timeout
    )
  }
  private def attr(v: Value): Value = DdbWire.attribute(v)
  private def baseHandler(
      calls: AtomicInteger,
      respondWith: HttpExchange => Unit
  ): HttpExchange => Unit = exchange => {
    calls.incrementAndGet()
    exchange.getRequestBody.readAllBytes()
    respondWith(exchange)
  }

  test(
    "Titan V2 embedding uses only bounded direct InvokeModel with exact input and response identity"
  ) {
    val captured = new java.util.concurrent.atomic.AtomicReference[StorageHttpRequest]()
    val unitValue = 1.0 / math.sqrt(512.0)
    val values = Arr.from(Vector.fill(512)(Num(unitValue)))
    val responseBody = Obj(
      "embedding" -> values,
      "embeddingsByType" -> Obj("float" -> values),
      "inputTextTokenCount" -> 1
    ).render().getBytes(StandardCharsets.UTF_8)
    val endpoint = java.net.URI.create("http://127.0.0.1:9010")
    val endpoints = ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", endpoint)
    val signer = new FixtureSigner
    val exchange = new StorageHttpExchange {
      def send(
          request: StorageHttpRequest,
          timeoutMillis: Long,
          maxResponseBodyBytes: Long
      ): StorageHttpResponse = {
        captured.set(request.copy(body = request.body.clone()))
        require(responseBody.length.toLong <= maxResponseBodyBytes)
        StorageHttpResponse(200, Map.empty, responseBody)
      }
    }
    val http = new ProductionBoundedStorageHttpClient(
      endpoints,
      Some(signer),
      exchange,
      32768,
      65536,
      10,
      System.currentTimeMillis() + 10000L,
      1500L
    )
    try {
      val provider = new ProductionBedrockTitanV2EmbeddingProvider(http, endpoint)
      val inputBytes = "synthetic review fixture".getBytes(StandardCharsets.UTF_8).toVector
      val inputHash = Hashing.sha256(inputBytes.toArray)
      val result = provider.embed(Vector(EmbeddingInput(inputBytes, inputHash)))
      assertEquals(result.size, 1)
      assertEquals(result.head.textHash, inputHash)
      assertEquals(result.head.values.size, 512)
      assert(
        math.abs(math.sqrt(result.head.values.map(v => v.toDouble * v.toDouble).sum) - 1.0) < 1e-3
      )
      val request = captured.get()
      assertEquals(request.operation, StorageHttpOperation.BedrockInvokeModel)
      assertEquals(request.uri.getRawPath, "/model/amazon.titan-embed-text-v2%3A0/invoke")
      val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
      assertEquals(
        body,
        Obj("inputText" -> "synthetic review fixture", "dimensions" -> 512, "normalize" -> true)
      )
      assertEquals(signer.calls.get(), 1)
      assertEquals(provider.model.dimension, 512)
      assertEquals(provider.model.artifactKind, "descriptor")
      assertEquals(
        provider.model.artifactSha256,
        "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
      )
    } finally http.close()
  }

  test(
    "Titan V2 rejects mismatched input hashes, dimensions, norms, and inconsistent wire fields"
  ) {
    val response = new java.util.concurrent.atomic.AtomicReference[Value](
      Obj(
        "embedding" -> Arr.from(Vector.fill(511)(Num(0.0))),
        "embeddingsByType" -> Obj("float" -> Arr.from(Vector.fill(511)(Num(0.0)))),
        "inputTextTokenCount" -> 1
      )
    )
    val fixture = new Loopback(exchange => {
      exchange.getRequestBody.readAllBytes()
      respond(exchange, 200, response.get().render())
    })
    val http = client(fixture.uri, Some(new FixtureSigner))
    try {
      val provider = new ProductionBedrockTitanV2EmbeddingProvider(http, fixture.uri)
      val bytes = "x".getBytes(StandardCharsets.UTF_8).toVector
      intercept[IllegalArgumentException](provider.embed(Vector(EmbeddingInput(bytes, "0" * 64))))
      intercept[StorageFailure](
        provider.embed(Vector(EmbeddingInput(bytes, Hashing.sha256(bytes.toArray))))
      )
      val nonUnit = Arr.from(Vector.fill(512)(Num(0.0)))
      response.set(
        Obj(
          "embedding" -> nonUnit,
          "embeddingsByType" -> Obj("float" -> nonUnit),
          "inputTextTokenCount" -> 1
        )
      )
      intercept[StorageFailure](
        provider.embed(Vector(EmbeddingInput(bytes, Hashing.sha256(bytes.toArray))))
      )
      val topLevel = Arr.from(Vector(Num(1.0)) ++ Vector.fill(511)(Num(0.0)))
      val differentTyped = Arr.from(Vector.fill(512)(Num(0.0)))
      response.set(
        Obj(
          "embedding" -> topLevel,
          "embeddingsByType" -> Obj("float" -> differentTyped),
          "inputTextTokenCount" -> 1
        )
      )
      intercept[StorageFailure](
        provider.embed(Vector(EmbeddingInput(bytes, Hashing.sha256(bytes.toArray))))
      )
      response.set(Obj("embedding" -> topLevel, "inputTextTokenCount" -> 1))
      intercept[StorageFailure](
        provider.embed(Vector(EmbeddingInput(bytes, Hashing.sha256(bytes.toArray))))
      )
      intercept[IllegalArgumentException](
        ProductionBedrockTitanV2EmbeddingProvider.create(http, "us-west-2")
      )
    } finally { http.close(); fixture.close() }
  }

  test("Dynamo maps logical tables, requires consistent reads, and decodes GetItem values") {
    val calls = new AtomicInteger(0)
    val authorization = new java.util.concurrent.atomic.AtomicReference[String]()
    val fixture = new Loopback(exchange => {
      calls.incrementAndGet()
      exchange.getRequestBody.readAllBytes()
      authorization.set(exchange.getRequestHeaders.getFirst("Authorization"))
      respond(
        exchange,
        200,
        Obj("Item" -> Obj("artifact_id" -> attr(Str("caller")), "revision" -> attr(Num(2))))
          .render()
      )
    })
    val signer = new FixtureSigner
    val http = client(fixture.uri, Some(signer))
    try {
      val dynamo = new ProductionDynamoHttpTransport(
        http,
        ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", fixture.uri),
        names
      )
      val result =
        dynamo.getItem(DdbWire.getItem(DdbTable.ArtifactRegistry, "caller", "job#id")).get
      assertEquals(result("revision"), Num(2))
      assertEquals(calls.get(), 1)
      assertEquals(signer.calls.get(), 1)
      assertEquals(authorization.get(), "fixture-signature")
      val wire = DdbWire.getItem(DdbTable.ArtifactRegistry, "caller", "job#id")
      wire("ConsistentRead") = Bool(false)
      intercept[IllegalArgumentException](dynamo.getItem(wire))
      assertEquals(calls.get(), 1)
    } finally { http.close(); fixture.close() }
  }

  test("Dynamo query pages retain wire cursor, map the table, and decode nested attributes") {
    val captured = new java.util.concurrent.atomic.AtomicReference[Value]()
    val fixture = new Loopback(exchange => {
      captured.set(
        ujson.read(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
      )
      respond(
        exchange,
        200,
        Obj(
          "Items" -> Arr(Obj("payload" -> Obj("M" -> Obj("state" -> Obj("S" -> "QUEUED"))))),
          "LastEvaluatedKey" -> Obj(
            "artifact_id" -> Obj("S" -> "caller"),
            "version#run_id" -> Obj("S" -> "job#next")
          )
        ).render()
      )
    })
    val http = client(fixture.uri)
    try {
      val dynamo = new ProductionDynamoHttpTransport(
        http,
        ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", fixture.uri),
        names
      )
      val query = Obj(
        "TableName" -> "ArtifactRegistry",
        "KeyConditionExpression" -> "#pk = :pk",
        "ExpressionAttributeNames" -> Obj("#pk" -> "artifact_id"),
        "ExpressionAttributeValues" -> Obj(":pk" -> Obj("S" -> "caller")),
        "ConsistentRead" -> true,
        "Limit" -> 20
      )
      val result = dynamo.queryItems(query)
      assertEquals(captured.get()("TableName"), Str(names("ArtifactRegistry")))
      assertEquals(result("Items")(0)("payload")("state"), Str("QUEUED"))
      assertEquals(result("LastEvaluatedKey")("artifact_id")("S"), Str("caller"))
    } finally { http.close(); fixture.close() }
  }

  test(
    "Dynamo condition errors preserve conditional conflict classification and writes are never retried"
  ) {
    val count = new AtomicInteger(0)
    val fixture = new Loopback(
      baseHandler(
        count,
        exchange =>
          respond(
            exchange,
            400,
            "{\"__type\":\"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException\",\"message\":\"condition\"}"
          )
      )
    )
    val http = client(fixture.uri)
    try {
      val dynamo = new ProductionDynamoHttpTransport(
        http,
        ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", fixture.uri),
        names
      )
      val error = intercept[StorageFailure] {
        dynamo.putItem(
          Obj(
            "TableName" -> "ArtifactRegistry",
            "Item" -> Obj("artifact_id" -> Obj("S" -> "c"), "version#run_id" -> Obj("S" -> "v")),
            "ConditionExpression" -> "attribute_not_exists(#pk)"
          )
        )
      }
      assertEquals(error.code, "ConditionalCheckFailedException")
      assertEquals(count.get(), 1)
    } finally { http.close(); fixture.close() }
  }

  test("server failure for a mutation is explicitly uncertain and not retried") {
    val count = new AtomicInteger(0)
    val fixture = new Loopback(baseHandler(count, exchange => respond(exchange, 500, "{}")))
    val http = client(fixture.uri)
    try {
      val dynamo = new ProductionDynamoHttpTransport(
        http,
        ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", fixture.uri),
        names
      )
      val error = intercept[StorageFailure] {
        dynamo.putItem(
          Obj("TableName" -> "ArtifactRegistry", "Item" -> Obj("x" -> Obj("S" -> "y")))
        )
      }
      assert(error.outcomeUncertain)
      assertEquals(count.get(), 1)
    } finally { http.close(); fixture.close() }
  }

  test("Converse uses explicit model ID and endpoint path and validates the allowlist") {
    val captured = new java.util.concurrent.atomic.AtomicReference[(String, String)]()
    val fixture = new Loopback(exchange => {
      val body = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
      captured.set(exchange.getRequestURI.getRawPath -> body)
      respond(
        exchange,
        200,
        "{\"output\":{\"message\":{\"role\":\"assistant\",\"content\":[{\"text\":\"ok\"}]}},\"stopReason\":\"end_turn\"}"
      )
    })
    val http = client(fixture.uri)
    try {
      val model = "anthropic.claude-3-5-sonnet-20241022-v2:0"
      val transport = new ProductionBedrockConverseTransport(
        http,
        ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", fixture.uri),
        Set(model)
      )
      val payload = Obj(
        "system" -> Arr(Obj("text" -> "system")),
        "messages" -> Arr(),
        "inferenceConfig" -> Obj("maxTokens" -> 128)
      )
      val response = transport.converse(model, payload, Instant.now().plusSeconds(3))
      assertEquals(response("stopReason"), Str("end_turn"))
      assert(captured.get()._1.endsWith("/converse"))
      assert(captured.get()._1.contains("%3A"))
      assertEquals(ujson.read(captured.get()._2), payload)
      intercept[IllegalArgumentException](
        transport.converse("not-allowed", payload, Instant.now().plusSeconds(3))
      )
    } finally { http.close(); fixture.close() }
  }

  test(
    "loopback test endpoints are explicit; production endpoints enforce region and service TLS"
  ) {
    val production = ProductionStorageHttpEndpoints.aws("us-east-2")
    assertEquals(production.dynamo.getHost, "dynamodb.us-east-2.amazonaws.com")
    assertEquals(production.bedrock.getScheme, "https")
    assertEquals(production.bedrockControlPlane.getHost, "bedrock.us-east-2.amazonaws.com")
    intercept[IllegalArgumentException](ProductionStorageHttpEndpoints.aws("bad-region"))
    intercept[IllegalArgumentException](
      new ProductionStorageHttpEndpoints(
        "us-east-2",
        java.net.URI.create("http://127.0.0.1:99"),
        java.net.URI.create("http://127.0.0.1:99"),
        false,
        java.net.URI.create("http://127.0.0.1:99")
      )
    )
    intercept[IllegalArgumentException](
      ProductionStorageHttpEndpoints.loopbackForTests(
        "us-east-2",
        java.net.URI.create("http://example.com:99")
      )
    )
  }

  test("response size is bounded and redirect responses are refused without following") {
    val oversizedCalls = new AtomicInteger(0)
    val oversizedFixture = new Loopback(baseHandler(oversizedCalls, e => respond(e, 200, "{}")))
    val requestLimited = client(oversizedFixture.uri, maxReq = 64)
    try {
      val oversized = StorageHttpRequest(
        StorageHttpOperation.DynamoGetItem,
        oversizedFixture.uri.resolve("/"),
        names("ArtifactRegistry"),
        Map(
          "Content-Type" -> "application/x-amz-json-1.0",
          "X-Amz-Target" -> "DynamoDB_20120810.GetItem"
        ),
        Array.fill[Byte](65)(1)
      )
      intercept[IllegalArgumentException](requestLimited.send(oversized))
      assertEquals(oversizedCalls.get(), 0)
    } finally { requestLimited.close(); oversizedFixture.close() }

    val big = new Loopback(e => respond(e, 200, "x" * 200))
    val smallClient = client(big.uri, maxResp = 32)
    try {
      val op = StorageHttpOperation.DynamoGetItem
      val req = StorageHttpRequest(
        op,
        big.uri.resolve("/"),
        names("ArtifactRegistry"),
        Map(
          "Content-Type" -> "application/x-amz-json-1.0",
          "X-Amz-Target" -> "DynamoDB_20120810.GetItem"
        ),
        ujson.write(Obj("TableName" -> names("ArtifactRegistry"))).getBytes(StandardCharsets.UTF_8)
      )
      val error = intercept[StorageFailure](smallClient.send(req))
      assertEquals(error.code, "HttpResponseTooLarge")
    } finally { smallClient.close(); big.close() }
    val redirect = new Loopback(e => {
      e.getResponseHeaders.add("Location", "/other"); respond(e, 307, "")
    })
    val redirectClient = client(redirect.uri)
    try {
      val req = StorageHttpRequest(
        StorageHttpOperation.DynamoGetItem,
        redirect.uri.resolve("/"),
        names("ArtifactRegistry"),
        Map(
          "Content-Type" -> "application/x-amz-json-1.0",
          "X-Amz-Target" -> "DynamoDB_20120810.GetItem"
        ),
        ujson.write(Obj("TableName" -> names("ArtifactRegistry"))).getBytes(StandardCharsets.UTF_8)
      )
      assertEquals(intercept[StorageFailure](redirectClient.send(req)).code, "RedirectRejected")
    } finally { redirectClient.close(); redirect.close() }
  }

  test(
    "deadline is enforced before dispatch and dispatched mutation timeout is uncertain without retry"
  ) {
    val count = new AtomicInteger(0)
    val fixture = new Loopback(exchange => {
      count.incrementAndGet()
      Thread.sleep(400)
      try respond(exchange, 200, "{}")
      catch { case _: IOException => () }
    })
    val http = client(fixture.uri, timeout = 100)
    val mutation = StorageHttpRequest(
      StorageHttpOperation.DynamoPutItem,
      fixture.uri.resolve("/"),
      names("ArtifactRegistry"),
      Map(
        "Content-Type" -> "application/x-amz-json-1.0",
        "X-Amz-Target" -> "DynamoDB_20120810.PutItem"
      ),
      ujson.write(Obj("TableName" -> names("ArtifactRegistry"))).getBytes(StandardCharsets.UTF_8)
    )
    try {
      val expired = intercept[StorageFailure](http.send(mutation, System.currentTimeMillis() - 1L))
      assertEquals(expired.code, "ContractDeadlineExceeded")
      assertEquals(count.get(), 0)
      val timeout = intercept[StorageFailure](http.send(mutation))
      assert(timeout.outcomeUncertain)
      assertEquals(count.get(), 1)
    } finally { http.close(); fixture.close() }
  }
}
