package edu.uic.scholarchain.services

import java.net.{ServerSocket, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.ProductionRagLocalPorts
import edu.uic.scholarchain.storage.RequiredVectorIndexes

class ProductionRoleHttpServerSuite extends munit.FunSuite {
  private val userToken = "synthetic-user-token-12345678901234567890"
  private val internalToken = "synthetic-internal-token-12345678901234567890"
  private val client =
    HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(2)).build()

  private def config(role: ProductionServiceRole, port: Int): ProductionServiceConfig =
    ProductionServiceConfig(
      role = role,
      bindHost = "127.0.0.1",
      port = port,
      allowNonLoopback = false,
      rpcTargets = Map.empty,
      rpcTargetHosts = Set.empty,
      credentialBindings = Vector(
        ProductionCredentialBinding(
          "SCHOLARCHAIN_QUERY_TOKEN",
          "query-user",
          Set("query:write", "query:read")
        )
      ),
      region = "us-east-2",
      physicalTables = Map(
        "RunLedger" -> "run-ledger",
        "EntityLinkCache" -> "entity-link",
        "QuerySession" -> "query-session",
        "EvidenceBundle" -> "evidence-bundle",
        "ArtifactRegistry" -> "artifact-registry"
      ),
      indexes = RequiredVectorIndexes.names.map(name => name -> name).toMap,
      embeddingModelId = "sentence-transformers/all-MiniLM-L6-v2",
      embeddingModelRevision = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      embeddingArtifactSha256 = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      embeddingLicenseId = "Apache-2.0",
      embeddingDimension = 384,
      embeddingSettings = ProductionServiceConfig.acceptedEmbeddingSettings
    )

  private def freePort(): Int = {
    val socket = new ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }

  private def auth(bindings: Vector[(String, String, Set[String])]): OpaqueBearerCredentials =
    OpaqueBearerCredentials.fromInjected(bindings).fold(error => fail(error), identity)

  private def request(
      port: Int,
      method: String,
      path: String,
      token: Option[String] = None,
      body: Option[String] = None,
      extraHeaders: Vector[(String, String)] = Vector.empty
  ): HttpResponse[String] = {
    val builder = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .timeout(java.time.Duration.ofSeconds(4))
    token.foreach(value => builder.header("Authorization", s"Bearer $value"))
    extraHeaders.foreach { case (key, value) => builder.header(key, value) }
    val publisher = body match {
      case Some(value) =>
        builder
          .header("Content-Type", "application/json")
          .method(method, HttpRequest.BodyPublishers.ofString(value))
      case None => builder.method(method, HttpRequest.BodyPublishers.noBody())
    }
    client.send(publisher.build(), HttpResponse.BodyHandlers.ofString())
  }

  private def start(
      role: ProductionServiceRole,
      credentials: OpaqueBearerCredentials,
      handler: ProductionRoleApplicationHandler,
      ready: AtomicBoolean,
      telemetry: ProductionTelemetrySink = new BoundedProductionTelemetry(),
      limits: ProductionHttpLimits = ProductionHttpLimits(),
      secretGuard: RuntimeSecretReflectionGuard = RuntimeSecretReflectionGuard.empty
  ): ProductionRoleHttpServer = {
    val server = new ProductionRoleHttpServer(
      config(role, freePort()),
      credentials,
      handler,
      new ProductionDependencyReadiness { def isReady(): Boolean = ready.get() },
      telemetry,
      limits,
      runtimeSecretGuard = secretGuard
    )
    server.start()
    server
  }

  private val okHandler = new ProductionRoleApplicationHandler {
    def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
      Right(ProductionHttpResponse(200, """{"ok":true}""".getBytes(StandardCharsets.UTF_8)))
  }

  test("real loopback health routes separate liveness from dependency readiness") {
    val ready = new AtomicBoolean(false)
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:write", "query:read")))),
      okHandler,
      ready
    )
    try {
      assertEquals(request(server.address.getPort, "GET", "/healthz").statusCode(), 200)
      assertEquals(request(server.address.getPort, "GET", "/readyz").statusCode(), 503)
      assertEquals(
        request(
          server.address.getPort,
          "POST",
          "/v1/query",
          Some(userToken),
          Some("{}"),
          Vector("Idempotency-Key" -> "not-ready")
        ).statusCode(),
        503
      )
      ready.set(true)
      assertEquals(request(server.address.getPort, "GET", "/readyz").statusCode(), 200)
    } finally server.close()
  }

  test("close drains admitted application work and refuses new work while not ready") {
    val ready = new AtomicBoolean(true)
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val handler = new ProductionRoleApplicationHandler {
      def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
        entered.countDown()
        release.await(2, TimeUnit.SECONDS)
        Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
      }
    }
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:submit", "query:write", "query:read")))),
      handler,
      ready,
      limits = ProductionHttpLimits(shutdownDrainMillis = 1000)
    )
    val port = server.address.getPort
    val active = new AtomicReference[Option[Int]](None)
    val requestThread = new Thread(() =>
      active.set(
        Some(
          request(
            port,
            "POST",
            "/v1/query",
            Some(userToken),
            Some("{}"),
            Vector("Idempotency-Key" -> "drain-test")
          ).statusCode()
        )
      )
    )
    try {
      requestThread.start()
      assert(entered.await(2, TimeUnit.SECONDS))
      val closeThread = new Thread(() => server.close())
      closeThread.start()
      val began = System.nanoTime()
      while (!server.isDraining && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) < 500)
        Thread.`yield`()
      assertEquals(request(port, "GET", "/readyz").statusCode(), 503)
      assertEquals(
        request(
          port,
          "POST",
          "/v1/query",
          Some(userToken),
          Some("{}"),
          Vector("Idempotency-Key" -> "new-during-drain")
        ).statusCode(),
        503
      )
      release.countDown()
      closeThread.join(2000)
      requestThread.join(2000)
      assert(!closeThread.isAlive)
      assertEquals(server.drainResult, ProductionDrainResult(true, 0, false))
      assertEquals(active.get(), Some(200))
      val repeatedAt = System.nanoTime()
      server.close()
      assert(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - repeatedAt) < 250)
    } finally {
      release.countDown()
      server.close()
      requestThread.join(1000)
    }
  }

  test("drain timeout reports unfinished application work as uncertain") {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val handler = new ProductionRoleApplicationHandler {
      def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
        entered.countDown()
        try release.await(2, TimeUnit.SECONDS)
        catch { case _: InterruptedException => () }
        Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
      }
    }
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:submit", "query:write", "query:read")))),
      handler,
      new AtomicBoolean(true),
      limits = ProductionHttpLimits(shutdownDrainMillis = 500)
    )
    val requestThread = new Thread(() =>
      try
        request(
          server.address.getPort,
          "POST",
          "/v1/query",
          Some(userToken),
          Some("{}"),
          Vector("Idempotency-Key" -> "uncertain-test")
        )
      catch { case _: Exception => () }
      ()
    )
    try {
      requestThread.start()
      assert(entered.await(2, TimeUnit.SECONDS))
      val closeThread = new Thread(() => server.close())
      closeThread.start()
      val began = System.nanoTime()
      while (!server.isDraining && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) < 500)
        Thread.`yield`()
      assertEquals(request(server.address.getPort, "GET", "/readyz").statusCode(), 503)
      assertEquals(
        request(
          server.address.getPort,
          "POST",
          "/v1/query",
          Some(userToken),
          Some("{}"),
          Vector("Idempotency-Key" -> "new-uncertain-work")
        ).statusCode(),
        503
      )
      closeThread.join(1000)
      assert(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) < 1000)
      assertEquals(
        server.drainResult,
        ProductionDrainResult(false, 1, false, executorTerminationUncertain = true)
      )
    } finally {
      release.countDown()
      server.close()
      requestThread.join(1000)
    }
  }

  test("drain keeps a request outstanding while its response body is being written") {
    val body = "response-body-still-in-flight".getBytes(StandardCharsets.UTF_8)
    val writeEntered = new CountDownLatch(1)
    val releaseWrite = new CountDownLatch(1)
    val server = new ProductionRoleHttpServer(
      config(ProductionServiceRole.Query, freePort()),
      auth(Vector((userToken, "alice", Set("query:submit", "query:write", "query:read")))),
      new ProductionRoleApplicationHandler {
        def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
          Right(ProductionHttpResponse(200, body))
      },
      new ProductionDependencyReadiness { def isReady(): Boolean = true },
      new BoundedProductionTelemetry(),
      ProductionHttpLimits(shutdownDrainMillis = 250),
      responseBodyWriter = (stream, bytes) => {
        writeEntered.countDown()
        var released = false
        while (!released) {
          try released = releaseWrite.await(1, TimeUnit.SECONDS)
          catch { case _: InterruptedException => () }
        }
        stream.write(bytes)
      }
    )
    server.start()
    val responseReady = new CountDownLatch(1)
    val responseStatus = new AtomicInteger(0)
    val clientThread = new Thread(() => {
      val response = client.send(
        HttpRequest
          .newBuilder(URI.create(s"http://127.0.0.1:${server.address.getPort}/v1/query"))
          .header("Authorization", s"Bearer $userToken")
          .header("Idempotency-Key", "response-drain-test")
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString("{}"))
          .build(),
        HttpResponse.BodyHandlers.ofInputStream()
      )
      responseStatus.set(response.statusCode())
      responseReady.countDown()
      response.body().close()
    })
    try {
      clientThread.start()
      assert(writeEntered.await(2, TimeUnit.SECONDS))
      server.close()
      assertEquals(
        server.drainResult,
        ProductionDrainResult(false, 1, false, executorTerminationUncertain = true)
      )
    } finally {
      releaseWrite.countDown()
      clientThread.join(1000)
      server.close()
    }
    assert(responseReady.await(1, TimeUnit.SECONDS))
    assertEquals(responseStatus.get(), 200)
  }

  test("metrics route requires metrics:read and stays available while dependencies are not ready") {
    val telemetry = new BoundedProductionTelemetry()
    telemetry.record(
      ProductionTelemetryEvent(
        ProductionServiceRole.Query,
        ProductionOperation.QuerySubmit,
        "2xx",
        1L,
        2L,
        3L
      )
    )
    telemetry.recordVerification(
      ProductionServiceRole.Verification,
      edu.uic.scholarchain.core.VerificationStatus.Unsupported
    )
    telemetry.recordModelAttempt(
      ProductionOperation.PlannerModel,
      "private-model-id",
      "2xx",
      12L,
      0,
      None
    )
    telemetry.record(
      edu.uic.scholarchain.storage.StorageTransportObservation(
        edu.uic.scholarchain.storage.StorageHttpOperation.S3GetObject,
        edu.uic.scholarchain.storage.StorageHttpOutcome.Throttled,
        Some(429),
        15L,
        10L,
        0L
      )
    )
    telemetry.recordQueueAttributes(
      edu.uic.scholarchain.storage.DurableQueueAttributes(3, 2, 1, 180, fifo = true)
    )
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("metrics:read")))),
      okHandler,
      new AtomicBoolean(false),
      telemetry
    )
    try {
      val response = request(server.address.getPort, "GET", "/metrics", Some(userToken))
      assertEquals(response.statusCode(), 200)
      assert(response.body().contains("scholarchain_http_requests_total"))
      assert(response.body().contains("scholarchain_http_latency_milliseconds_bucket"))
      assert(response.body().contains("scholarchain_http_request_bytes_total"))
      assert(response.body().contains("scholarchain_verification_claims_total"))
      assert(response.body().contains("verification_status=\"Unsupported\""))
      assert(response.body().contains("scholarchain_sqs_messages_visible 3"))
      assert(response.body().contains("scholarchain_sqs_messages_in_flight 2"))
      assert(response.body().contains("scholarchain_sqs_messages_delayed 1"))
      assert(response.body().contains("scholarchain_llm_requests_total"))
      assert(response.body().contains("model_id=\"unknown\""))
      assert(response.body().contains("scholarchain_storage_requests_total"))
      assert(response.body().contains("outcome=\"Throttled\""))
      assert(response.headers().firstValue("Content-Type").orElse("").startsWith("text/plain"))
      assert(
        response
          .body()
          .getBytes(StandardCharsets.UTF_8)
          .length <= ProductionHttpLimits().maxBodyBytes
      )
      assert(!response.body().contains(userToken))
      assert(!response.body().contains("private-model-id"))
      val denied = start(
        ProductionServiceRole.Query,
        auth(Vector((userToken, "alice", Set("query:read")))),
        okHandler,
        new AtomicBoolean(false)
      )
      try
        assertEquals(
          request(denied.address.getPort, "GET", "/metrics", Some(userToken)).statusCode(),
          403
        )
      finally denied.close()
    } finally server.close()
  }

  test("query and internal role requests route to typed handler operations") {
    val seen = new AtomicReference[ProductionHttpCall]()
    val handler = new ProductionRoleApplicationHandler {
      def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
        seen.set(call)
        Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
      }
    }
    val ready = new AtomicBoolean(true)
    val queryServer = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:write", "query:read")))),
      handler,
      ready
    )
    try {
      val response = request(
        queryServer.address.getPort,
        "POST",
        "/v1/query",
        Some(userToken),
        Some("""{"question":"q"}"""),
        Vector("X-Trace-Id" -> userToken)
      )
      assertEquals(response.statusCode(), 200)
      assert(!response.headers().firstValue("X-Trace-Id").orElse("").contains(userToken))
      assertEquals(seen.get().operation, ProductionOperation.QuerySubmit)
      assertEquals(seen.get().effectivePrincipal, "alice")
      assertEquals(
        request(
          queryServer.address.getPort,
          "GET",
          "/v1/query-results/q0123456789abcdef0123456789abcdef",
          Some(userToken)
        ).statusCode(),
        200
      )
      assertEquals(seen.get().operation, ProductionOperation.QueryResultRead)
      assertEquals(
        request(
          queryServer.address.getPort,
          "GET",
          "/v1/explain/q0123456789abcdef0123456789abcdef",
          Some(userToken)
        ).statusCode(),
        200
      )
      assertEquals(seen.get().operation, ProductionOperation.Explain)
      assertEquals(
        request(
          queryServer.address.getPort,
          "POST",
          "/internal/rpc/query",
          Some(userToken),
          Some("{}")
        ).statusCode(),
        404
      )
    } finally queryServer.close()

    val graphServer = start(
      ProductionServiceRole.Graph,
      auth(Vector((internalToken, "query-service", Set("internal:graph", "graph:read")))),
      handler,
      ready
    )
    try {
      assertEquals(
        request(
          graphServer.address.getPort,
          "POST",
          "/internal/rpc/graph",
          Some(internalToken),
          Some("{}")
        ).statusCode(),
        200
      )
      assertEquals(seen.get().operation, ProductionOperation.GraphRpc)
      val publicGraph = request(
        graphServer.address.getPort,
        "GET",
        "/v1/graph/nodes/r123?yearFrom=2000&yearTo=2020",
        Some(internalToken)
      )
      assertEquals(publicGraph.statusCode(), 200)
      assertEquals(seen.get().operation, ProductionOperation.GraphNodeRead)
      assertEquals(seen.get().queryParameters, Map("yearFrom" -> "2000", "yearTo" -> "2020"))
      assertEquals(
        request(graphServer.address.getPort, "GET", "/v1/graph/nodes/r123", None).statusCode(),
        401
      )
      assertEquals(
        request(
          graphServer.address.getPort,
          "POST",
          "/internal/rpc/vector",
          Some(internalToken),
          Some("{}")
        ).statusCode(),
        404
      )
    } finally graphServer.close()
  }

  test("short injected storage secrets embedded in trace identifiers are not reflected") {
    val syntheticStorageSecret = "s7"
    val traceWithEmbeddedSecret = "safe-s7-correlation"
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:write", "query:read")))),
      okHandler,
      new AtomicBoolean(true),
      secretGuard = RuntimeSecretReflectionGuard.fromInjected(Vector(syntheticStorageSecret))
    )
    try {
      val response = request(
        server.address.getPort,
        "POST",
        "/v1/query",
        Some(userToken),
        Some("{}"),
        Vector("X-Trace-Id" -> traceWithEmbeddedSecret)
      )
      assertEquals(response.statusCode(), 200)
      assert(
        !response
          .headers()
          .firstValue("X-Trace-Id")
          .orElse("")
          .contains(traceWithEmbeddedSecret)
      )
      assert(!response.body().contains(syntheticStorageSecret))
    } finally server.close()
  }

  test("missing credentials get 401 and a valid principal with wrong scope gets 403") {
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:read")))),
      okHandler,
      new AtomicBoolean(true)
    )
    try {
      assertEquals(
        request(server.address.getPort, "POST", "/v1/query", None, Some("{}")).statusCode(),
        401
      )
      assertEquals(
        request(server.address.getPort, "POST", "/v1/query", Some(userToken), Some("{}"))
          .statusCode(),
        403
      )
    } finally server.close()
  }

  test("early authentication rejection closes keep-alive before the next authenticated request") {
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:read", "query:write")))),
      okHandler,
      new AtomicBoolean(true)
    )
    try {
      val rejected = request(
        server.address.getPort,
        "POST",
        "/v1/query",
        Some("unmapped-token-for-keepalive-check-123456"),
        Some("{}")
      )
      assertEquals(rejected.statusCode(), 401)
      assertEquals(rejected.headers().firstValue("Connection").orElse(""), "close")

      val authenticated = request(
        server.address.getPort,
        "GET",
        "/v1/query-results/query-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        Some(userToken)
      )
      assertEquals(authenticated.statusCode(), 200)
      assertEquals(
        request(server.address.getPort, "GET", "/healthz").statusCode(),
        200
      )
    } finally server.close()
  }

  test(
    "external delegation and forged owner headers are rejected; trusted scoped RPC delegation is explicit"
  ) {
    val seen = new AtomicReference[ProductionHttpCall]()
    val handler = new ProductionRoleApplicationHandler {
      def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
        seen.set(call)
        Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
      }
    }
    val ready = new AtomicBoolean(true)
    val external = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:write", "query:read")))),
      handler,
      ready
    )
    try {
      assertEquals(
        request(
          external.address.getPort,
          "POST",
          "/v1/query",
          Some(userToken),
          Some("{}"),
          Vector("X-Delegated-Principal" -> "victim")
        ).statusCode(),
        403
      )
      assertEquals(
        request(
          external.address.getPort,
          "POST",
          "/v1/query",
          Some(userToken),
          Some("{}"),
          Vector("X-Owner-Id" -> "victim")
        ).statusCode(),
        400
      )
      assertEquals(
        request(
          external.address.getPort,
          "POST",
          "/v1/query",
          Some(userToken),
          Some("""{"question":"q","ownerId":"victim"}""")
        ).statusCode(),
        400
      )
    } finally external.close()

    val trusted = start(
      ProductionServiceRole.Graph,
      auth(Vector((internalToken, "query-service", Set("internal:graph", "rpc:delegate:query")))),
      handler,
      ready
    )
    try {
      assertEquals(
        request(
          trusted.address.getPort,
          "POST",
          "/internal/rpc/graph",
          Some(internalToken),
          Some("{}"),
          Vector("X-Delegated-Principal" -> "original-caller")
        ).statusCode(),
        200
      )
      assertEquals(seen.get().effectivePrincipal, "original-caller")
      assertEquals(seen.get().caller.principalId, "query-service")
    } finally trusted.close()
  }

  test("invalid and oversized JSON fail before handler dispatch") {
    val calls = new AtomicInteger(0)
    val handler = new ProductionRoleApplicationHandler {
      def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
        calls.incrementAndGet()
        Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
      }
    }
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:write", "query:read")))),
      handler,
      new AtomicBoolean(true),
      limits = ProductionHttpLimits(maxBodyBytes = 1024, maxHeaderBytes = 1024)
    )
    try {
      assertEquals(
        request(server.address.getPort, "POST", "/v1/query", Some(userToken), Some("{bad"))
          .statusCode(),
        400
      )
      assertEquals(
        request(server.address.getPort, "POST", "/v1/query", Some(userToken), Some(" " * 1100))
          .statusCode(),
        413
      )
      assertEquals(
        request(
          server.address.getPort,
          "GET",
          "/healthz",
          extraHeaders = Vector("X-Large" -> ("x" * 1400))
        ).statusCode(),
        431
      )
      assertEquals(calls.get(), 0)
    } finally server.close()
  }

  test("handler deadline is bounded and shutdown releases the listener") {
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:write", "query:read")))),
      new ProductionRoleApplicationHandler {
        def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
          Thread.sleep(1000)
          Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
        }
      },
      new AtomicBoolean(true),
      limits = ProductionHttpLimits(requestDeadlineMillis = 100)
    )
    val port = server.address.getPort
    try {
      val response = request(port, "POST", "/v1/query", Some(userToken), Some("{}"))
      assertEquals(response.statusCode(), 504)
      assert(response.body().contains("DEADLINE_EXCEEDED"))
    } finally server.close()
    val replacement = new ProductionRoleHttpServer(
      config(ProductionServiceRole.Query, port),
      auth(Vector((userToken, "alice", Set("query:write", "query:read")))),
      okHandler,
      new ProductionDependencyReadiness { def isReady(): Boolean = true },
      new BoundedProductionTelemetry()
    )
    replacement.start()
    assertEquals(request(port, "GET", "/healthz").statusCode(), 200)
    replacement.close()
  }

  test("credential mappings reject duplicate principals and token substrings are detectable") {
    assert(
      OpaqueBearerCredentials
        .fromInjected(
          Vector(
            (userToken, "same-principal", Set("query:write", "query:read")),
            (internalToken, "same-principal", Set("internal:graph"))
          )
        )
        .isLeft
    )
    val credentials = auth(Vector((userToken, "alice", Set("query:write", "query:read"))))
    assert(credentials.containsConfiguredCredential("prefix-" + userToken + "-suffix"))
    assert(!credentials.toString.contains(userToken))
    assert(!credentials.containsConfiguredCredential("unrelated-correlation-id"))
  }

  test("telemetry maps arbitrary statuses into a finite set of role and operation labels") {
    val sink = new BoundedProductionTelemetry()
    (1 to 10000).foreach { n =>
      sink.record(
        ProductionTelemetryEvent(
          ProductionServiceRole.Query,
          ProductionOperation.QuerySubmit,
          "attacker-label-" + n,
          n.toLong,
          n.toLong,
          n.toLong
        )
      )
    }
    assert(
      sink.snapshot.size <= ProductionServiceRole.all.size * ProductionOperation.values.length * 5
    )
    assert(sink.snapshot.keys.forall { case (_, _, status) =>
      Set("2xx", "4xx", "5xx", "timeout", "rejected").contains(status)
    })
    val totals = sink.aggregates.values.head
    assert(totals.requestBytes <= 1000000000000L)
    assert(totals.verificationCount == 0L)
    assert(totals.unknownTokenUsageEvents == 10000L)
    sink.record(
      ProductionTelemetryEvent(
        ProductionServiceRole.Worker,
        ProductionOperation.WorkerRpc,
        "2xx",
        1L,
        1L,
        1L,
        evidenceBytes = 7L,
        verificationCount = 2,
        tokenUsage = Some(edu.uic.scholarchain.core.RuntimeTokenUsage(Some(0L), Some(0L)))
      )
    )
    val worker =
      sink.aggregates((ProductionServiceRole.Worker, ProductionOperation.WorkerRpc, "2xx"))
    assert(worker.knownTokenUsageEvents == 1L && worker.unknownTokenUsageEvents == 0L)
    assert(worker.inputTokens == 0L && worker.outputTokens == 0L)
    assert(worker.evidenceBytes == 7L && worker.verificationCount == 2L)
    sink.record(
      ProductionTelemetryEvent(
        ProductionServiceRole.Worker,
        ProductionOperation.WorkerRpc,
        "2xx",
        1L,
        1L,
        1L,
        tokenUsage = Some(edu.uic.scholarchain.core.RuntimeTokenUsage(None, None))
      )
    )
    val updatedWorker =
      sink.aggregates((ProductionServiceRole.Worker, ProductionOperation.WorkerRpc, "2xx"))
    assertEquals(updatedWorker.knownTokenUsageEvents, 1L)
    assertEquals(updatedWorker.unknownTokenUsageEvents, 1L)
  }

  test("token usage is known only when both provider-reported directions are present") {
    val sink = new BoundedProductionTelemetry(Set("configured-model"))
    val usages = Vector(
      Some(RuntimeTokenUsage(Some(0L), Some(0L))),
      Some(RuntimeTokenUsage(Some(7L), None)),
      Some(RuntimeTokenUsage(None, Some(11L))),
      Some(RuntimeTokenUsage(None, None)),
      None
    )

    usages.foreach { usage =>
      sink.record(
        ProductionTelemetryEvent(
          ProductionServiceRole.Query,
          ProductionOperation.QuerySubmit,
          "2xx",
          1L,
          0L,
          0L,
          tokenUsage = usage
        )
      )
      sink.recordModelAttempt(
        ProductionOperation.PlannerModel,
        "configured-model",
        "2xx",
        1L,
        0,
        usage
      )
    }

    val eventTotals =
      sink.aggregates((ProductionServiceRole.Query, ProductionOperation.QuerySubmit, "2xx"))
    val modelTotals =
      sink.modelSnapshot((ProductionOperation.PlannerModel, "configured-model", "2xx"))
    Vector(eventTotals, modelTotals).foreach { totals =>
      assertEquals(totals.requestCount, 5L)
      assertEquals(totals.knownTokenUsageEvents, 1L)
      assertEquals(totals.unknownTokenUsageEvents, 4L)
      // Partial provider counts remain visible as sums, but their event is still unknown/incomplete.
      assertEquals(totals.inputTokens, 7L)
      assertEquals(totals.outputTokens, 11L)
    }
    assert(
      sink.snapshot.size <= ProductionServiceRole.all.size * ProductionOperation.values.length * 5
    )
    assert(sink.modelSnapshot.keys.forall { case (operation, model, status) =>
      Set(
        ProductionOperation.PlannerModel,
        ProductionOperation.SynthesisModel,
        ProductionOperation.OtherModel
      ).contains(operation) &&
      Set("configured-model", "unknown").contains(model) &&
      Set("2xx", "4xx", "5xx", "timeout", "rejected").contains(status)
    })
  }

  test(
    "bounded telemetry preserves fixed model, verification, answer, worker, and storage metrics"
  ) {
    val sink = new BoundedProductionTelemetry(Set("configured-model"))
    sink.record(
      ProductionTelemetryEvent(
        ProductionServiceRole.Worker,
        ProductionOperation.WorkerRpc,
        "5xx",
        14L,
        0L,
        0L,
        verificationStatuses = Map(
          edu.uic.scholarchain.core.VerificationStatus.Unsupported -> 2,
          edu.uic.scholarchain.core.VerificationStatus.Verified -> 1
        ),
        answerDisposition = Some(edu.uic.scholarchain.core.AnswerDisposition.Abstained),
        workerOutcome = Some(ProductionWorkerOutcome.Failed)
      )
    )
    sink.recordModelAttempt(
      ProductionOperation.PlannerModel,
      "configured-model",
      "2xx",
      20L,
      0,
      Some(edu.uic.scholarchain.core.RuntimeTokenUsage(Some(0L), None))
    )
    sink.recordModelAttempt(
      ProductionOperation.SynthesisModel,
      "sensitive-unconfigured-model",
      "timeout",
      30L,
      1,
      Some(edu.uic.scholarchain.core.RuntimeTokenUsage(None, None))
    )
    sink.record(
      ProductionTelemetryEvent(
        ProductionServiceRole.Worker,
        ProductionOperation.WorkerRpc,
        "timeout",
        31L,
        0L,
        0L,
        workerOutcome = Some(ProductionWorkerOutcome.Uncertain)
      )
    )
    sink.record(
      ProductionTelemetryEvent(
        ProductionServiceRole.Worker,
        ProductionOperation.WorkerRpc,
        "timeout",
        32L,
        0L,
        0L,
        workerOutcome = Some(ProductionWorkerOutcome.Cancelled)
      )
    )
    sink.recordModelAttempt(
      ProductionOperation.PlannerModel,
      "sensitive-unconfigured-model",
      "2xx",
      1L,
      0,
      None
    )
    sink.record(
      edu.uic.scholarchain.storage.StorageTransportObservation(
        edu.uic.scholarchain.storage.StorageHttpOperation.S3GetObject,
        edu.uic.scholarchain.storage.StorageHttpOutcome.Success,
        Some(200),
        7L,
        3L,
        4L
      )
    )
    val worker =
      sink.aggregates((ProductionServiceRole.Worker, ProductionOperation.WorkerRpc, "5xx"))
    assertEquals(worker.unsupportedClaims, 2L)
    assertEquals(worker.verifiedClaims, 1L)
    assertEquals(worker.abstained, 1L)
    assertEquals(worker.workerFailed, 1L)
    val timeoutWorker =
      sink.aggregates((ProductionServiceRole.Worker, ProductionOperation.WorkerRpc, "timeout"))
    assertEquals(timeoutWorker.workerUncertain, 1L)
    assertEquals(timeoutWorker.workerCancelled, 1L)
    val models = sink.modelSnapshot
    assert(models.keys.exists(_._2 == "configured-model"))
    assert(models.keys.exists(_._2 == "unknown"))
    assert(!models.keys.exists(_._2.contains("sensitive")))
    assertEquals(
      models((ProductionOperation.PlannerModel, "configured-model", "2xx")).knownTokenUsageEvents,
      0L
    )
    assertEquals(
      models((ProductionOperation.PlannerModel, "configured-model", "2xx")).unknownTokenUsageEvents,
      1L
    )
    assertEquals(
      models((ProductionOperation.SynthesisModel, "unknown", "timeout")).unknownTokenUsageEvents,
      1L
    )
    assertEquals(
      sink.storageSnapshot(
        (
          edu.uic.scholarchain.storage.StorageHttpOperation.S3GetObject,
          edu.uic.scholarchain.storage.StorageHttpOutcome.Success
        )
      ),
      (1L, 7L, 3L, 4L)
    )
  }

  test(
    "verification role records the typed result without retaining claim or evidence identifiers"
  ) {
    val runId = "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402"
    val provenance = Provenance(
      SourceType.ScholarChain,
      "rpc-test",
      "record",
      "snapshot-v1",
      None,
      Schema.Current,
      runId,
      "rpc-test",
      "policy-v1",
      Vector("source"),
      "2026-11-20T12:00:00Z"
    )
    val window = YearWindow(2018, 2020)
    val researcher = Identifiers.researcher("scholarchain", None, "identity-v1", "rpc-test")
    val evidenceId = "evidence:" + ("e" * 64)
    val metric = CollaborationMetric.DistinctCoauthorCount
    val itemText = ujson
      .Obj(
        "researcherId" -> researcher,
        "metric" -> metric.toString,
        "value" -> ujson.Num(7),
        "definitionVersion" -> "metric-v1",
        "windowStart" -> ujson.Num(window.start),
        "windowEnd" -> ujson.Num(window.end),
        "runId" -> runId
      )
      .render()
    val item = EvidenceItem(
      evidenceId,
      EvidenceType.Metric,
      None,
      None,
      None,
      None,
      0.0,
      Some(itemText),
      provenance,
      metricContext = Some(MetricEvidenceContext(metric, runId, researcher, window))
    )
    val claim = AnswerClaim(
      "claim:verify:" + ("c" * 64),
      "seven",
      Vector(evidenceId),
      VerificationStatus.PartiallySupported,
      None,
      provenance,
      fact = Some(
        ClaimFact(
          ClaimFactType.Metric,
          researcherId = Some(researcher),
          metric = Some(metric),
          metricValue = Some(7),
          metricDefinitionVersion = Some("metric-v1"),
          window = Some(window),
          runId = Some(runId)
        )
      )
    )
    val bundle = EvidenceBundle(
      "evidence-bundle:verify:" + ("b" * 64),
      Vector(item),
      runId,
      None,
      None,
      provenance
    )
    val telemetry = new BoundedProductionTelemetry()
    val app = new ProductionRoleApplication(
      ProductionServiceRole.Verification,
      Some(
        ProductionRagLocalPorts(verification =
          Some((_: AnswerClaim, _: EvidenceBundle) => VerificationStatus.Unsupported)
        )
      ),
      None,
      None,
      telemetry = telemetry
    )
    val deadline = java.time.Instant.now().plusSeconds(10)
    val payload = ujson.Obj(
      "claim" -> upickle.default.writeJs(claim),
      "bundle" -> upickle.default.writeJs(bundle)
    )
    val body = ujson
      .Obj(
        "operation" -> "verify",
        "deadline" -> deadline.toString,
        "payload" -> payload
      )
      .render()
      .getBytes(StandardCharsets.UTF_8)
    val result = app.handle(
      ProductionHttpCall(
        ProductionServiceRole.Verification,
        ProductionOperation.WorkerRpc,
        "POST",
        "/internal/verification",
        body,
        Caller("service:worker", Set("internal:verification")),
        "service:worker",
        "trace-secret",
        "request-secret",
        None,
        deadline
      )
    )
    assertEquals(result.toOption.get.status, 200)
    assertEquals(
      telemetry.verificationSnapshot(
        (ProductionServiceRole.Verification, VerificationStatus.Unsupported)
      ),
      1L
    )
    assert(!telemetry.verificationSnapshot.keys.toString.contains(evidenceId))
    assert(!telemetry.verificationSnapshot.keys.toString.contains("trace-secret"))
  }

  test("cross-owner resource access is decided only from authenticated principal context") {
    val handler = new ProductionRoleApplicationHandler {
      def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
        if (call.path == "/v1/evidence/evidence-for-bob" && call.effectivePrincipal != "bob")
          Left(
            ApiError(403, "FORBIDDEN", "The authenticated principal does not own this evidence.")
          )
        else Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
    }
    val server = start(
      ProductionServiceRole.Query,
      auth(Vector((userToken, "alice", Set("query:read")))),
      handler,
      new AtomicBoolean(true)
    )
    try {
      assertEquals(
        request(server.address.getPort, "GET", "/v1/evidence/evidence-for-bob", Some(userToken))
          .statusCode(),
        403
      )
    } finally server.close()
  }
}
