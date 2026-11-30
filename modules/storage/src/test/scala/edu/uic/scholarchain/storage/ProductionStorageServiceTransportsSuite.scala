package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.{InetSocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import ujson.*

/** Actual loopback HTTP protocol tests. These never sign with credentials or contact AWS. */
final class ProductionStorageServiceTransportsSuite extends FunSuite {
  private val published = "bounded published object\n".getBytes(StandardCharsets.UTF_8)
  private val bucket = "phase13-test-bucket"
  private val vectorBucket = "phase13-test-vectors"
  private val queryParameters = Obj(
    "researcherId" -> "r-1",
    "windowLabel" -> "2020-2024",
    "runId" -> "run-001",
    "sourceHash" -> ("a" * 64)
  )

  private final class LoopbackExchange extends StorageHttpExchange {
    private val client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build()
    def send(
        request: StorageHttpRequest,
        timeoutMillis: Long,
        maxResponseBodyBytes: Long
    ): StorageHttpResponse = {
      val builder =
        HttpRequest.newBuilder(request.uri).timeout(java.time.Duration.ofMillis(timeoutMillis))
      request.headers.foreach { case (key, value) => builder.header(key, value) }
      val publisher =
        if (request.method == "GET" || request.method == "HEAD") HttpRequest.BodyPublishers.noBody()
        else HttpRequest.BodyPublishers.ofByteArray(request.body)
      val response = client.send(
        builder.method(request.method, publisher).build(),
        HttpResponse.BodyHandlers.ofByteArray()
      )
      require(
        response.body().length.toLong <= maxResponseBodyBytes,
        "test loopback response exceeded bound"
      )
      StorageHttpResponse(
        response.statusCode(),
        response
          .headers()
          .map()
          .asScala
          .iterator
          .map { case (k, v) => k.toLowerCase(java.util.Locale.ROOT) -> v.asScala.mkString(",") }
          .toMap,
        response.body()
      )
    }
  }

  private def server(handler: HttpExchange => Unit): (HttpServer, URI) = {
    val instance = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    instance.createContext("/", exchange => handler(exchange))
    instance.start()
    (instance, URI.create(s"http://127.0.0.1:${instance.getAddress.getPort}"))
  }
  private def respond(
      exchange: HttpExchange,
      status: Int,
      headers: Map[String, String],
      bytes: Array[Byte]
  ): Unit = {
    headers.foreach { case (key, value) => exchange.getResponseHeaders.add(key, value) }
    if (exchange.getRequestMethod == "HEAD") exchange.sendResponseHeaders(status, -1L)
    else {
      exchange.sendResponseHeaders(status, bytes.length.toLong);
      exchange.getResponseBody.write(bytes)
    }
    exchange.close()
  }
  private val policy = ProductionStorageScopePolicy(
    DdbTable.values.map(table => s"phase13-${table.name}").toSet,
    Set(s"/$bucket/published/", s"/$bucket/evidence/", s"/$bucket/semantic-context/"),
    vectorBucket,
    RequiredVectorIndexes.names.toSet,
    Set("model-v1")
  )
  private val limits =
    ProductionStorageHttpScopeLimits(256 * 1024, 1024 * 1024, 8, 2L * 1024 * 1024, 5000, 2000)

  test("published versioned S3 bytes and Neptune/vector requests traverse bounded loopback HTTP") {
    val seen = scala.collection.mutable.ArrayBuffer.empty[(String, String, String)]
    val (http, endpoint) = server { exchange =>
      val method = exchange.getRequestMethod
      val path = exchange.getRequestURI.getRawPath
      val body = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
      seen += ((method, path, Option(exchange.getRequestURI.getRawQuery).getOrElse("")))
      if (path == s"/$bucket/published/run.json" && method == "GET") {
        assertEquals(exchange.getRequestURI.getRawQuery, "versionId=version-7")
        respond(
          exchange,
          200,
          Map("x-amz-version-id" -> "version-7", "content-length" -> published.length.toString),
          published
        )
      } else if (path == "/opencypher" && method == "POST") {
        val request = ujson.read(body)
        assertEquals(request("query").str, NeptuneQueries.collaborators)
        assertEquals(ujson.read(request("parameters").str), queryParameters)
        respond(exchange, 200, Map.empty, "{\"results\":[]}".getBytes(StandardCharsets.UTF_8))
      } else if (path == "/GetVectors" && method == "POST") {
        assertEquals(ujson.read(body)("indexName").str, RequiredVectorIndexes.names.head)
        respond(exchange, 200, Map.empty, "{\"vectors\":[]}".getBytes(StandardCharsets.UTF_8))
      } else respond(exchange, 404, Map.empty, Array.emptyByteArray)
    }
    val exchange = new LoopbackExchange
    val scopes = ProductionStorageOperationScopeFactory.loopbackForTests(
      "us-east-2",
      endpoint,
      () => exchange,
      policy,
      limits
    )
    try {
      val s3 =
        new ProductionS3RestApi(scopes, bucket, Set("published/", "evidence/", "semantic-context/"))
      assertEquals(
        s3.getObject(bucket, "published/run.json", "version-7").toVector,
        published.toVector
      )
      intercept[IllegalArgumentException](s3.getObject(bucket, "other/run.json", "version-7"))
      val neptune = new ProductionNeptuneQueryTransport(scopes, endpoint)
      assertEquals(
        neptune.executeReadOnlyOpenCypher(NeptuneQueries.collaborators, queryParameters),
        Arr()
      )
      intercept[IllegalArgumentException](
        neptune.executeReadOnlyOpenCypher("MATCH (n) RETURN n", Obj())
      )
      intercept[IllegalArgumentException](
        neptune.executeReadOnlyOpenCypher(NeptuneQueries.collaborators, Obj("runId" -> "run-001"))
      )
      val vectors =
        new ProductionS3VectorsRestApi(scopes, vectorBucket, RequiredVectorIndexes.names.toSet)
      assertEquals(
        vectors.getVectors(
          Obj(
            "vectorBucketName" -> vectorBucket,
            "indexName" -> RequiredVectorIndexes.names.head,
            "keys" -> Arr("fingerprint-1")
          )
        ),
        Obj("vectors" -> Arr())
      )
      intercept[IllegalArgumentException](
        vectors.getVectors(
          Obj("vectorBucketName" -> vectorBucket, "indexName" -> "unapproved", "keys" -> Arr())
        )
      )
      assert(seen.exists(_._2 == "/opencypher"))
      assert(seen.exists(x => x._2 == "/GetVectors"))
    } finally { scopes.open().close(); http.stop(0) }
  }

  test("scoped Bedrock ports renew request budgets after prior operation deadlines") {
    val modelId = "amazon.model.v1"
    val secondModelId = "amazon.model.v2"
    def availability(id: String): Value = Obj(
      "modelId" -> id,
      "authorizationStatus" -> "AUTHORIZED",
      "entitlementAvailability" -> "AVAILABLE",
      "regionAvailability" -> "AVAILABLE",
      "agreementAvailability" -> Obj("status" -> "AVAILABLE")
    )
    val requests = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
    val (serverInstance, endpoint) = server { exchange =>
      val path = exchange.getRequestURI.getRawPath
      val method = exchange.getRequestMethod
      val body = exchange.getRequestBody.readAllBytes()
      requests += method -> path
      if (method == "GET" && path.startsWith("/foundation-model-availability/"))
        respond(
          exchange,
          200,
          Map.empty,
          availability(path.stripPrefix("/foundation-model-availability/"))
            .render()
            .getBytes(StandardCharsets.UTF_8)
        )
      else if (
        method == "POST" && Set(modelId, secondModelId).exists(id => path == s"/model/$id/converse")
      ) {
        assert(body.nonEmpty)
        respond(exchange, 200, Map.empty, "{\"output\":{}}".getBytes(StandardCharsets.UTF_8))
      } else respond(exchange, 404, Map.empty, Array.emptyByteArray)
    }
    var now = 10000L
    val created = new AtomicInteger(0)
    val closed = new AtomicInteger(0)
    val testPolicy = policy.copy(allowedModelIds = Set(modelId, secondModelId))
    val scopes = ProductionStorageOperationScopeFactory.loopbackForTests(
      "us-east-2",
      endpoint,
      () => {
        created.incrementAndGet()
        val delegate = new LoopbackExchange
        new StorageHttpExchange with AutoCloseable {
          def send(
              request: StorageHttpRequest,
              timeoutMillis: Long,
              maxResponseBodyBytes: Long
          ): StorageHttpResponse =
            delegate.send(request, timeoutMillis, maxResponseBodyBytes)
          def close(): Unit = { closed.incrementAndGet(); () }
        }
      },
      testPolicy,
      limits.copy(maxRequests = 1, scopeTimeoutMillis = 1000L, perRequestTimeoutMillis = 500L),
      () => now
    )
    val ports = ProductionScopedBedrockModelTransports.create(scopes, Set(modelId, secondModelId))
    try {
      assertEquals(
        ports.generation
          .converse(modelId, Obj("messages" -> Arr()), Instant.ofEpochMilli(now + 5000L)),
        Obj("output" -> Obj())
      )
      val sharedReadinessDeadline = now + 800L
      assertEquals(
        ports.availability.probe(modelId, sharedReadinessDeadline),
        FoundationModelAvailability.Available(modelId)
      )
      assertEquals(
        ports.availability.probe(secondModelId, sharedReadinessDeadline),
        FoundationModelAvailability.Available(secondModelId)
      )
      now += 1500L // past the first two scopes' deadlines
      assertEquals(
        ports.generation
          .converse(secondModelId, Obj("messages" -> Arr()), Instant.ofEpochMilli(now + 5000L)),
        Obj("output" -> Obj())
      )
      assertEquals(
        ports.availability.probe(modelId, now + 800L),
        FoundationModelAvailability.Available(modelId)
      )
      assertEquals(requests.size, 5)
      assertEquals(created.get(), 5)
      assertEquals(closed.get(), 5)
    } finally serverInstance.stop(0)
  }

  test(
    "loopback transport rejects DNS aliases and production Neptune endpoints remain region bound"
  ) {
    val (http, endpoint) = server(_ => ())
    try {
      intercept[IllegalArgumentException] {
        ProductionStorageOperationScopeFactory.loopbackForTests(
          "us-east-2",
          URI.create(endpoint.toString.replace("127.0.0.1", "localhost")),
          () => new LoopbackExchange,
          policy,
          limits
        )
      }
      intercept[IllegalArgumentException] {
        ProductionStorageServiceEndpoints.aws(
          "us-east-2",
          URI.create("https://cluster.us-east-1.neptune.amazonaws.com:8182")
        )
      }
    } finally http.stop(0)
  }
}
