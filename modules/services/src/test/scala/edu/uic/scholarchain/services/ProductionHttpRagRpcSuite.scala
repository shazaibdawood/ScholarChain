package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.RuntimeTokenUsage
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.RequiredVectorIndexes
import com.sun.net.httpserver.HttpServer
import java.net.{InetSocketAddress, ServerSocket}
import java.nio.charset.StandardCharsets
import java.time.{Clock, Instant, ZoneId}
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*
import ujson.*

class ProductionHttpRagRpcSuite extends munit.FunSuite {
  private val userToken = "synthetic-user-token-for-rpc-123456789"
  private val serviceToken = "synthetic-query-service-token-123456789"

  private final class MutableClock(initial: Instant) extends Clock {
    private val current = new AtomicReference[Instant](initial)
    def advanceMillis(value: Long): Unit = current.set(current.get().plusMillis(value))
    override def getZone: ZoneId = ZoneId.of("UTC")
    override def withZone(zone: ZoneId): Clock = this
    override def instant(): Instant = current.get()
  }

  test("peer RPC uses scoped service bearer and validated caller delegation, never user bearer") {
    val port = freePort()
    val seen = new AtomicReference[ProductionHttpCall]()
    val graphCreds = OpaqueBearerCredentials
      .fromInjected(
        Vector(
          (serviceToken, "service:query", Set("internal:graph", "rpc:delegate:query"))
        )
      )
      .fold(error => fail(error), identity)
    val graphConfig = config(ProductionServiceRole.Graph, port, Map.empty, Set.empty)
    val graph = new ProductionRoleHttpServer(
      graphConfig,
      graphCreds,
      new ProductionRoleApplicationHandler {
        override def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
          seen.set(call)
          Right(ProductionHttpResponse(200, "{\"ok\":true}".getBytes(StandardCharsets.UTF_8)))
        }
      },
      new ProductionDependencyReadiness { def isReady(): Boolean = true },
      new BoundedProductionTelemetry()
    )
    graph.start()
    try {
      val clientCredentials = OpaqueBearerCredentials
        .fromInjected(
          Vector(
            (userToken, "alice", Set("query:submit")),
            (serviceToken, "service:query", Set("internal:graph", "rpc:delegate:query"))
          )
        )
        .fold(error => fail(error), identity)
      val clientConfig = config(
        ProductionServiceRole.Query,
        8080,
        Map(ProductionServiceRole.Graph -> s"http://127.0.0.1:$port"),
        Set("127.0.0.1")
      )
      val caller = Caller("alice", Set("query:submit"))
      val rpc =
        new ProductionHttpRagRpc(clientConfig, clientCredentials, caller, () => caller.principalId)
      val response = rpc.call(
        "graph",
        "researcherIds",
        Obj(
          "runId" -> "phase6-run",
          "maxResults" -> 1,
          "window" -> Obj("start" -> 1840, "end" -> 1850)
        ),
        Instant.now().plusSeconds(5)
      )
      assert(response.isRight)
      assertEquals(seen.get().caller.principalId, "service:query")
      assertEquals(seen.get().effectivePrincipal, "alice")
      assert(!seen.get().body.map(_.toChar).mkString.contains(userToken))
      assert(
        !clientCredentials.containsConfiguredCredential(seen.get().body.map(_.toChar).mkString)
      )
    } finally graph.close()
  }

  test("captured worker identity survives nested model executors without cross-job leakage") {
    val port = freePort()
    val modelId = "synthetic-planner-model"
    val workerToken = "synthetic-worker-rpc-token-123456789"
    val observed = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val provider = new RuntimeModelProvider {
      override def complete(
          request: RuntimeModelRequest,
          deadline: Instant
      ): RuntimeModelResponse = RuntimeModelResponse(
        "{\"ok\":true}",
        Some(modelId),
        Some(RuntimeTokenUsage(Some(1L), Some(2L)))
      )
    }
    val stageCreds = OpaqueBearerCredentials
      .fromInjected(
        Vector(
          (
            workerToken,
            "service:worker",
            Set("internal:synthesis", "rpc:delegate:worker")
          )
        )
      )
      .fold(error => fail(error), identity)
    val stageConfig = config(ProductionServiceRole.Synthesis, port, Map.empty, Set.empty)
    val stageApp = new ProductionRoleApplication(
      ProductionServiceRole.Synthesis,
      Some(
        ProductionRagLocalPorts(models = Map(modelId -> provider), allowedModelIds = Set(modelId))
      ),
      None,
      None
    )
    val stageServer = new ProductionRoleHttpServer(
      stageConfig,
      stageCreds,
      new ProductionRoleApplicationHandler {
        override def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] = {
          observed.add(call.effectivePrincipal)
          stageApp.handle(call)
        }
      },
      new ProductionDependencyReadiness { def isReady(): Boolean = true },
      new BoundedProductionTelemetry()
    )
    stageServer.start()
    try {
      val workerCredentials = OpaqueBearerCredentials
        .fromInjected(
          Vector((workerToken, "service:worker", Set("internal:synthesis", "rpc:delegate:worker")))
        )
        .fold(error => fail(error), identity)
      val workerConfig = config(
        ProductionServiceRole.Worker,
        8081,
        Map(ProductionServiceRole.Synthesis -> s"http://127.0.0.1:$port"),
        Set("127.0.0.1")
      )
      val baseRpc = new ProductionHttpRagRpc(
        workerConfig,
        workerCredentials,
        Caller("service:worker", Set("internal:synthesis", "rpc:delegate:worker")),
        () => ProductionDelegationContext.current.getOrElse("")
      )
      def run(principal: String): Either[RuntimeModelFailure, RuntimeModelSuccess] = {
        val scoped = ProductionDelegationContext.withPrincipal(principal) {
          ProductionDelegatedRagRpc.captureCurrent(baseRpc)
        }
        val remote = ProductionRagRoleAdapters.remote(
          scoped,
          modelId,
          modelId,
          Instant.now().plusSeconds(90),
          ProductionServiceRuntimeFactory.internalRagRpcBounds(Clock.systemUTC())
        )
        val stage = new BoundedJsonModelStage(
          remote.planner,
          modelId,
          RuntimeCallBudget(1, java.time.Duration.ofSeconds(45), 16384, 16384, 256, 1024),
          stageKind = RuntimeModelStageKind.Planner
        )
        stage.invoke(
          RuntimeContractVersion("test-prompt", "v1", "test-schema", "v1"),
          "safe system prompt",
          "synthetic input",
          Set("ok"),
          Set.empty
        )
      }

      val executor = java.util.concurrent.Executors.newFixedThreadPool(2)
      try {
        val alice = executor.submit(() => run("alice"))
        val bob = executor.submit(() => run("bob"))
        assert(alice.get(8, java.util.concurrent.TimeUnit.SECONDS).isRight)
        assert(bob.get(8, java.util.concurrent.TimeUnit.SECONDS).isRight)
      } finally {
        executor.shutdownNow()
        executor.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS)
      }
      assertEquals(observed.iterator().asScala.toSet, Set("alice", "bob"))

      val beforeMissing = observed.size()
      val missing = ProductionDelegatedRagRpc.captureCurrent(baseRpc)
      assert(missing.call("synthesis", "complete", Obj(), Instant.now().plusSeconds(2)).isLeft)
      assertEquals(observed.size(), beforeMissing)
    } finally stageServer.close()
  }

  test("RPC response bodies stop at the caller deadline and a POST is never retried") {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val requests = new AtomicInteger(0)
    server.createContext(
      "/internal/rpc/graph",
      exchange => {
        requests.incrementAndGet()
        exchange.sendResponseHeaders(200, 2)
        val body = exchange.getResponseBody
        try {
          body.write('{'.toInt)
          body.flush()
          Thread.sleep(2000L)
          body.write('}'.toInt)
        } catch { case _: java.io.IOException => () }
        finally
          try exchange.close()
          catch { case _: Exception => () }
      }
    )
    server.start()
    try {
      val port = server.getAddress.getPort
      val rpc = testRpc(port)
      val started = System.nanoTime()
      val result = rpc.call("graph", "researcherIds", Obj(), Instant.now().plusMillis(300))
      val elapsedMillis = (System.nanoTime() - started) / 1000000L
      assert(result.isLeft)
      assert(elapsedMillis < 1200L, s"RPC took $elapsedMillis ms beyond its bounded deadline")
      assertEquals(requests.get(), 1)
    } finally server.stop(0)
  }

  test("RPC circuit opens after failures and permits one successful recovery probe") {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val requests = new AtomicInteger(0)
    val status = new AtomicInteger(503)
    server.createContext(
      "/internal/rpc/graph",
      exchange => {
        requests.incrementAndGet()
        val bytes =
          if (status.get() == 200) "{\"ok\":true}".getBytes(StandardCharsets.UTF_8)
          else Array.emptyByteArray
        exchange.sendResponseHeaders(status.get(), bytes.length.toLong)
        try exchange.getResponseBody.write(bytes)
        finally exchange.close()
      }
    )
    server.start()
    try {
      val clock = new MutableClock(Instant.parse("2026-11-20T00:00:00Z"))
      val rpc = testRpc(server.getAddress.getPort, clock)
      def call(): Either[String, Value] =
        rpc.call("graph", "researcherIds", Obj(), clock.instant().plusSeconds(3))
      assert(call().isLeft)
      assert(call().isLeft)
      assert(call().isLeft)
      assertEquals(requests.get(), 3)
      assertEquals(call(), Left("rpc-circuit-open"))
      assertEquals(requests.get(), 3)
      clock.advanceMillis(5001L)
      status.set(200)
      assert(call().isRight)
      assertEquals(requests.get(), 4)
    } finally server.stop(0)
  }

  test("RPC circuit state is isolated by configured peer role") {
    val graphServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val rankingServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val graphRequests = new AtomicInteger(0)
    val rankingRequests = new AtomicInteger(0)
    graphServer.createContext(
      "/internal/rpc/graph",
      exchange => {
        graphRequests.incrementAndGet()
        exchange.sendResponseHeaders(503, -1)
        exchange.close()
      }
    )
    rankingServer.createContext(
      "/internal/rpc/ranking",
      exchange => {
        rankingRequests.incrementAndGet()
        val body = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8)
        exchange.sendResponseHeaders(200, body.length.toLong)
        try exchange.getResponseBody.write(body)
        finally exchange.close()
      }
    )
    graphServer.start()
    rankingServer.start()
    try {
      val credentials = OpaqueBearerCredentials
        .fromInjected(
          Vector(
            (
              serviceToken,
              "service:query",
              Set(
                "internal:graph",
                "internal:ranking",
                "rpc:delegate:query"
              )
            )
          )
        )
        .fold(error => fail(error), identity)
      val serviceConfig = config(
        ProductionServiceRole.Query,
        8080,
        Map(
          ProductionServiceRole.Graph -> s"http://127.0.0.1:${graphServer.getAddress.getPort}",
          ProductionServiceRole.Ranking -> s"http://127.0.0.1:${rankingServer.getAddress.getPort}"
        ),
        Set("127.0.0.1")
      )
      val rpc = new ProductionHttpRagRpc(
        serviceConfig,
        credentials,
        Caller("alice", Set("query:submit")),
        () => "alice"
      )
      def call(role: String): Either[String, Value] =
        rpc.call(role, "lookup", Obj(), Instant.now().plusSeconds(3))
      assert(call("graph").isLeft)
      assert(call("graph").isLeft)
      assert(call("graph").isLeft)
      assert(call("ranking").isRight)
      assertEquals(call("graph"), Left("rpc-circuit-open"))
      assertEquals(graphRequests.get(), 3)
      assertEquals(rankingRequests.get(), 1)
    } finally {
      graphServer.stop(0)
      rankingServer.stop(0)
    }
  }

  test("RPC deadline uses the exact remaining duration and rejects expired deadlines") {
    val now = Instant.parse("2026-11-20T00:00:00Z")
    assertEquals(
      ProductionRpcDeadline.remainingTimeout(now, now.plusNanos(1)),
      Some(java.time.Duration.ofNanos(1))
    )
    assertEquals(ProductionRpcDeadline.remainingTimeout(now, now), None)
    assertEquals(ProductionRpcDeadline.remainingTimeout(now, now.minusNanos(1)), None)
  }

  private def testRpc(port: Int, clock: Clock = Clock.systemUTC()): ProductionHttpRagRpc = {
    val credentials = OpaqueBearerCredentials
      .fromInjected(
        Vector((serviceToken, "service:query", Set("internal:graph", "rpc:delegate:query")))
      )
      .fold(error => fail(error), identity)
    val clientConfig = config(
      ProductionServiceRole.Query,
      8080,
      Map(ProductionServiceRole.Graph -> s"http://127.0.0.1:$port"),
      Set("127.0.0.1")
    )
    new ProductionHttpRagRpc(
      clientConfig,
      credentials,
      Caller("alice", Set("query:submit")),
      () => "alice",
      clock = clock
    )
  }

  private def config(
      role: ProductionServiceRole,
      port: Int,
      targets: Map[ProductionServiceRole, String],
      hosts: Set[String]
  ) =
    ProductionServiceConfig(
      role,
      "127.0.0.1",
      port,
      false,
      targets,
      hosts,
      Vector(ProductionCredentialBinding("SCHOLARCHAIN_TEST_TOKEN", "test", Set("query:submit"))),
      "us-east-2",
      Map(
        "RunLedger" -> "run-ledger",
        "EntityLinkCache" -> "entity-link-cache",
        "QuerySession" -> "query-session",
        "EvidenceBundle" -> "evidence-bundle",
        "ArtifactRegistry" -> "artifact-registry"
      ),
      RequiredVectorIndexes.names.map(name => name -> name).toMap,
      "sentence-transformers/all-MiniLM-L6-v2",
      "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "Apache-2.0",
      384,
      ProductionServiceConfig.acceptedEmbeddingSettings
    )

  private def freePort(): Int = {
    val socket = new ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }
}
