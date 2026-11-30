package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger
import munit.FunSuite
import ujson.*

/** Local loopback protocol fixtures only; no Bedrock endpoint or credentials are used. */
final class BedrockFoundationModelAvailabilitySuite extends FunSuite {
  private val modelId = "amazon.titan.text-express-v1"
  private def available(id: String): Value = Obj(
    "modelId" -> id,
    "authorizationStatus" -> "AUTHORIZED",
    "entitlementAvailability" -> "AVAILABLE",
    "regionAvailability" -> "AVAILABLE",
    "agreementAvailability" -> Obj("status" -> "AVAILABLE")
  )

  private final class Fixture(
      response: (HttpExchange, AtomicInteger) => Unit,
      configuredIds: Set[String] = Set.empty,
      requestId: String = modelId,
      expectedRawPath: String = "/foundation-model-availability/amazon.titan.text-express-v1",
      responseBindings: Option[FoundationModelAvailabilityResponseBindings] = None
  ) extends AutoCloseable {
    val calls = new AtomicInteger(0)
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", (exchange: HttpExchange) => response(exchange, calls))
    server.start()
    val endpoint = java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")
    val endpoints = ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", endpoint)
    val signer = new StorageHttpSigner {
      def sign(request: StorageHttpRequest): StorageHttpRequest = {
        require(request.operation == StorageHttpOperation.BedrockGetFoundationModelAvailability)
        require(request.method == "GET" && request.resource == requestId)
        require(request.uri.getRawPath == expectedRawPath)
        require(request.body.isEmpty)
        request
      }
    }
    val http = new ProductionBoundedStorageHttpClient(
      endpoints,
      Some(signer),
      new StorageHttpExchange {
        def send(
            request: StorageHttpRequest,
            timeoutMillis: Long,
            maxResponseBodyBytes: Long
        ): StorageHttpResponse = {
          val connection = request.uri.toURL
            .openConnection(java.net.Proxy.NO_PROXY)
            .asInstanceOf[java.net.HttpURLConnection]
          connection.setConnectTimeout(timeoutMillis.toInt)
          connection.setReadTimeout(timeoutMillis.toInt)
          connection.setRequestMethod(request.method)
          request.headers.foreach { case (key, value) => connection.setRequestProperty(key, value) }
          val status = connection.getResponseCode
          val stream = if (status >= 400) connection.getErrorStream else connection.getInputStream
          val bytes =
            if (stream == null) Array.emptyByteArray
            else
              try stream.readNBytes(Math.toIntExact(maxResponseBodyBytes + 1L))
              finally stream.close()
          if (bytes.length.toLong > maxResponseBodyBytes)
            throw new IllegalArgumentException("fixture response over bound")
          StorageHttpResponse(status, Map.empty, bytes)
        }
      },
      1024,
      1024,
      4,
      System.currentTimeMillis() + 5000L,
      1000L
    )
    val ids = if (configuredIds.isEmpty) Set(requestId) else configuredIds
    val port = new ProductionBedrockFoundationModelAvailabilityPort(
      http,
      endpoints,
      ids,
      responseBindings
    )
    def close(): Unit = { http.close(); server.stop(0) }
  }

  private def respond(
      exchange: HttpExchange,
      calls: AtomicInteger,
      status: Int,
      body: String,
      expectedRawPath: String = "/foundation-model-availability/amazon.titan.text-express-v1"
  ): Unit = {
    calls.incrementAndGet()
    assertEquals(exchange.getRequestMethod, "GET")
    assertEquals(exchange.getRequestURI.getRawPath, expectedRawPath)
    assertEquals(exchange.getRequestURI.getRawQuery, null)
    assertEquals(exchange.getRequestBody.readAllBytes().length, 0)
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.sendResponseHeaders(status, bytes.length.toLong)
    try exchange.getResponseBody.write(bytes)
    finally exchange.close()
  }

  test("only exact fully available metadata returns Available") {
    val fixture =
      new Fixture((exchange, calls) => respond(exchange, calls, 200, available(modelId).render()))
    try {
      assertEquals(
        fixture.port.probe(modelId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.Available(modelId)
      )
      assertEquals(fixture.calls.get(), 1)
    } finally fixture.close()
  }

  test("frozen Nova Micro metadata binding is opt-in and preserves request identity") {
    val requestId = "amazon.nova-micro-v1:0"
    val binding = FoundationModelAvailabilityResponseBindings(
      Map(requestId -> "amazon.nova-micro-v1")
    )
    val body = available("amazon.nova-micro-v1").render()
    val response = (exchange: HttpExchange, calls: AtomicInteger) => {
      calls.incrementAndGet()
      assertEquals(exchange.getRequestMethod, "GET")
      assertEquals(
        exchange.getRequestURI.getRawPath,
        "/foundation-model-availability/amazon.nova-micro-v1%3A0"
      )
      val bytes = body.getBytes(StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(200, bytes.length.toLong)
      try exchange.getResponseBody.write(bytes)
      finally exchange.close()
    }
    val strict = new Fixture(
      response,
      requestId = requestId,
      expectedRawPath = "/foundation-model-availability/amazon.nova-micro-v1%3A0"
    )
    try
      assertEquals(
        strict.port.probe(requestId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.NotReady(requestId, "ResponseBindingMismatch")
      )
    finally strict.close()

    val explicitlyBound = new Fixture(
      response,
      requestId = requestId,
      expectedRawPath = "/foundation-model-availability/amazon.nova-micro-v1%3A0",
      responseBindings = Some(binding)
    )
    try
      assertEquals(
        explicitlyBound.port.probe(requestId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.Available(requestId)
      )
    finally explicitlyBound.close()
  }

  test("observed Nova Lite metadata binding is exact and opt-in") {
    val requestId = "amazon.nova-lite-v1:0"
    val responseId = "amazon.nova-lite-v1"
    val binding = FoundationModelAvailabilityResponseBindings(Map(requestId -> responseId))
    val body = available(responseId).render()
    val response = (exchange: HttpExchange, calls: AtomicInteger) => {
      calls.incrementAndGet()
      assertEquals(exchange.getRequestMethod, "GET")
      assertEquals(
        exchange.getRequestURI.getRawPath,
        "/foundation-model-availability/amazon.nova-lite-v1%3A0"
      )
      val bytes = body.getBytes(StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(200, bytes.length.toLong)
      try exchange.getResponseBody.write(bytes)
      finally exchange.close()
    }
    val strict = new Fixture(
      response,
      requestId = requestId,
      expectedRawPath = "/foundation-model-availability/amazon.nova-lite-v1%3A0"
    )
    try
      assertEquals(
        strict.port.probe(requestId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.NotReady(requestId, "ResponseBindingMismatch")
      )
    finally strict.close()

    val explicitlyBound = new Fixture(
      response,
      requestId = requestId,
      expectedRawPath = "/foundation-model-availability/amazon.nova-lite-v1%3A0",
      responseBindings = Some(binding)
    )
    try
      assertEquals(
        explicitlyBound.port.probe(requestId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.Available(requestId)
      )
    finally explicitlyBound.close()
  }

  test("response binding contract rejects any unobserved alias or version pair") {
    intercept[IllegalArgumentException] {
      FoundationModelAvailabilityResponseBindings(
        Map("amazon.nova-micro-v1:1" -> "amazon.nova-micro-v1")
      )
    }
    intercept[IllegalArgumentException] {
      FoundationModelAvailabilityResponseBindings(
        Map("amazon.other-v1:0" -> "amazon.other-v1")
      )
    }
    intercept[IllegalArgumentException] {
      FoundationModelAvailabilityResponseBindings(
        Map("amazon.nova-lite-v1:0" -> "amazon.nova-lite-v2")
      )
    }
    val requestId = "amazon.nova-micro-v1:0"
    val binding = FoundationModelAvailabilityResponseBindings(
      Map(requestId -> "amazon.nova-micro-v1")
    )
    val wrongVersion = new Fixture(
      (exchange, calls) => {
        calls.incrementAndGet()
        val bytes = available("amazon.nova-micro-v1:1").render().getBytes(StandardCharsets.UTF_8)
        exchange.sendResponseHeaders(200, bytes.length.toLong)
        try exchange.getResponseBody.write(bytes)
        finally exchange.close()
      },
      requestId = requestId,
      expectedRawPath = "/foundation-model-availability/amazon.nova-micro-v1%3A0",
      responseBindings = Some(binding)
    )
    try
      assertEquals(
        wrongVersion.port.probe(requestId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.NotReady(requestId, "ResponseBindingMismatch")
      )
    finally wrongVersion.close()
  }

  test(
    "wrong identity, denied entitlement, pending agreement, and malformed metadata stay not ready"
  ) {
    val cases = Vector(
      available("other.model").render() -> "ResponseBindingMismatch",
      ujson.write({
        val v = available(modelId); v("authorizationStatus") = "NOT_AUTHORIZED"; v
      }) -> "AuthorizationUnavailable",
      ujson.write({
        val v = available(modelId); v("entitlementAvailability") = "NOT_AVAILABLE"; v
      }) -> "EntitlementUnavailable",
      ujson.write({
        val v = available(modelId); v("regionAvailability") = "NOT_AVAILABLE"; v
      }) -> "RegionUnavailable",
      ujson.write({
        val v = available(modelId); v("agreementAvailability")("status") = "PENDING"; v
      }) -> "AgreementUnavailable",
      "{}" -> "ResponseBindingMismatch"
    )
    cases.foreach { case (body, reason) =>
      val fixture = new Fixture((exchange, calls) => respond(exchange, calls, 200, body))
      try
        assertEquals(
          fixture.port.probe(modelId, System.currentTimeMillis() + 3000L),
          FoundationModelAvailability.NotReady(modelId, reason)
        )
      finally fixture.close()
    }
  }

  test("unsupported configured references do not produce network requests") {
    val fixture =
      new Fixture((exchange, calls) => respond(exchange, calls, 200, available(modelId).render()))
    try {
      assertEquals(
        fixture.port.probe("other.model", System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.Unknown("other.model")
      )
      assertEquals(
        fixture.port.probe(
          "arn:aws:bedrock:us-east-2:123456789012:foundation-model/x",
          System.currentTimeMillis() + 3000L
        ),
        FoundationModelAvailability.Unknown(
          "arn:aws:bedrock:us-east-2:123456789012:foundation-model/x"
        )
      )
      assertEquals(fixture.calls.get(), 0)
    } finally fixture.close()
  }

  test("unsupported metadata model ID shapes and lengths are rejected before dispatch") {
    val tooLong = s"${"a" * 63}.${"b" * 63}.${"c" * 15}"
    Vector("Amazon.titan.text-v1", tooLong, "model-v1").foreach { id =>
      val fixture = new Fixture(
        (exchange, calls) => respond(exchange, calls, 200, available(modelId).render()),
        Set(id)
      )
      try {
        assertEquals(
          fixture.port.probe(id, System.currentTimeMillis() + 3000L),
          FoundationModelAvailability.Unknown(id)
        )
        assertEquals(fixture.calls.get(), 0)
      } finally fixture.close()
    }
  }

  test(
    "HTTP denial, missing model, oversized response, and deadline failures cannot become ready"
  ) {
    val denied = new Fixture((exchange, calls) => respond(exchange, calls, 403, "{}"))
    try
      assertEquals(
        denied.port.probe(modelId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.NotReady(modelId, "AuthorizationUnavailable")
      )
    finally denied.close()
    val missing = new Fixture((exchange, calls) => respond(exchange, calls, 404, "{}"))
    try
      assertEquals(
        missing.port.probe(modelId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.Unknown(modelId)
      )
    finally missing.close()
    val oversized = new Fixture((exchange, calls) => respond(exchange, calls, 200, "x" * 2048))
    try
      assertEquals(
        oversized.port.probe(modelId, System.currentTimeMillis() + 3000L),
        FoundationModelAvailability.Unavailable(modelId)
      )
    finally oversized.close()
    val expired =
      new Fixture((exchange, calls) => respond(exchange, calls, 200, available(modelId).render()))
    try {
      assertEquals(
        expired.port.probe(modelId, System.currentTimeMillis() - 1L),
        FoundationModelAvailability.Unavailable(modelId)
      )
      assertEquals(expired.calls.get(), 0)
    } finally expired.close()
  }

  test("slow metadata response is bounded by the operation deadline") {
    val fixture = new Fixture((exchange, calls) => {
      calls.incrementAndGet()
      Thread.sleep(300L)
      val bytes = available(modelId).render().getBytes(StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(200, bytes.length.toLong)
      try exchange.getResponseBody.write(bytes)
      finally exchange.close()
    })
    try {
      val result = fixture.port.probe(modelId, System.currentTimeMillis() + 50L)
      assertEquals(result, FoundationModelAvailability.Unavailable(modelId))
      assertEquals(fixture.calls.get(), 1)
    } finally fixture.close()
  }
}
