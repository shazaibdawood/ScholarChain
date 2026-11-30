package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import java.net.{ServerSocket, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import edu.uic.scholarchain.storage.*
import munit.FunSuite
import ujson.*

/** Cross-module checks for the real HTTP auth boundary and typed RAG role RPC adapter. Fixtures are
  * synthetic and bound to loopback; no AWS or model provider is configured.
  */
final class ProductionHttpRagRpcBoundarySuite extends FunSuite {
  private val userToken = "synthetic-user-token-12345678901234567890"
  private val peerToken = "synthetic-peer-token-12345678901234567890"
  private val runId = "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402"
  private val window = YearWindow(2018, 2020)
  private val researcherId =
    Identifiers.researcher("scholarchain", None, "identity-v1", "local-rpc")
  private val provenance = Provenance(
    SourceType.ScholarChain,
    "local-rpc",
    "record",
    "snapshot-v1",
    None,
    Schema.Current,
    runId,
    "local-rpc",
    "policy-v1",
    Vector("synthetic-source"),
    "2026-11-20T12:00:00Z"
  )
  private val http = HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(2)).build()

  private def freePort(): Int = {
    val socket = new ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }

  private def config(port: Int, role: ProductionServiceRole = ProductionServiceRole.Graph) =
    ProductionServiceConfig(
      role = role,
      bindHost = "127.0.0.1",
      port = port,
      allowNonLoopback = false,
      rpcTargets = Map.empty,
      rpcTargetHosts = Set.empty,
      credentialBindings = Vector(
        ProductionCredentialBinding(
          "SCHOLARCHAIN_GRAPH_TOKEN",
          "query-service",
          Set("internal:graph")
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

  private def credentials(bindings: Vector[(String, String, Set[String])]) =
    OpaqueBearerCredentials.fromInjected(bindings).fold(error => fail(error), identity)

  private def request(
      port: Int,
      token: String,
      body: String,
      role: String = "graph"
  ): HttpResponse[String] = {
    val req = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port/internal/rpc/$role"))
      .timeout(java.time.Duration.ofSeconds(3))
      .header("Authorization", s"Bearer $token")
      .header("Content-Type", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(body))
      .build()
    http.send(req, HttpResponse.BodyHandlers.ofString())
  }

  private def graphPort(calls: AtomicInteger) = new ResearchGraphReadPort {
    def neighbors(
        id: String,
        w: YearWindow,
        run: String,
        max: Int,
        deadline: Instant
    ): BoundedRead[Vector[PathHop]] =
      BoundedRead.Missing
    def researcherIds(
        w: YearWindow,
        run: String,
        max: Int,
        deadline: Instant
    ): BoundedRead[Vector[String]] = {
      calls.incrementAndGet()
      assertEquals((w, run, max), (window, runId, 3))
      BoundedRead.Found(Vector(researcherId), provenance, complete = true)
    }
    def shortestPath(
        source: String,
        target: String,
        w: YearWindow,
        run: String,
        depth: Int,
        expanded: Int,
        deadline: Instant
    ): BoundedRead[PathSearch] = BoundedRead.Missing
  }

  private def start(
      calls: AtomicInteger,
      mappings: Vector[(String, String, Set[String])]
  ): ProductionRoleHttpServer = {
    val graph = graphPort(calls)
    val ports = ProductionRagLocalPorts(graph = Some(graph))
    val app = new ProductionRoleApplication(ProductionServiceRole.Graph, Some(ports), None, None)
    val server = new ProductionRoleHttpServer(
      config(freePort()),
      credentials(mappings),
      app,
      new ProductionDependencyReadiness { def isReady(): Boolean = true },
      new BoundedProductionTelemetry()
    )
    server.start()
    server
  }

  private def startSynthesis(ports: ProductionRagLocalPorts): ProductionRoleHttpServer = {
    val app =
      new ProductionRoleApplication(ProductionServiceRole.Synthesis, Some(ports), None, None)
    val server = new ProductionRoleHttpServer(
      config(freePort(), ProductionServiceRole.Synthesis),
      credentials(Vector((peerToken, "query-service", Set("internal:synthesis")))),
      app,
      new ProductionDependencyReadiness { def isReady(): Boolean = true },
      new BoundedProductionTelemetry()
    )
    server.start()
    server
  }

  test("typed graph proxy traverses authenticated HTTP and preserves run and window binding") {
    val calls = new AtomicInteger(0)
    val server = start(calls, Vector((peerToken, "query-service", Set("internal:graph"))))
    try {
      val rpc = new ProductionRagRpc {
        def call(
            role: String,
            operation: String,
            payload: Value,
            deadline: Instant
        ): Either[String, Value] = {
          assertEquals(role, "graph")
          val body =
            Obj("operation" -> operation, "deadline" -> deadline.toString, "payload" -> payload)
              .render()
          val response = request(server.address.getPort, peerToken, body)
          if (response.statusCode() == 200) Right(ujson.read(response.body()))
          else Left("http-rpc-denied")
        }
      }
      val ports = ProductionRagRoleAdapters.remote(
        rpc,
        "local/planner",
        "local/synthesis",
        Instant.now().plusSeconds(10)
      )
      val result = ports.graph.researcherIds(window, runId, 3, Instant.now().plusSeconds(5))
      assertEquals(result, BoundedRead.Found(Vector(researcherId), provenance, complete = true))
      assertEquals(calls.get(), 1)
    } finally server.close()
  }

  test("wrong principal and wrong scope are denied before the RAG dispatcher can read") {
    val calls = new AtomicInteger(0)
    val server = start(
      calls,
      Vector(
        (peerToken, "query-service", Set("internal:graph")),
        (userToken, "alice", Set("query:submit"))
      )
    )
    val deadline = Instant.now().plusSeconds(5).toString
    val body = Obj(
      "operation" -> "researcherIds",
      "deadline" -> deadline,
      "payload" -> Obj(
        "window" -> upickle.default.writeJs(window),
        "runId" -> runId,
        "maxResults" -> 3
      )
    ).render()
    try {
      assertEquals(request(server.address.getPort, userToken, body).statusCode(), 403)
      assertEquals(
        request(server.address.getPort, "synthetic-unmapped-token-123456789012345", body)
          .statusCode(),
        401
      )
      assertEquals(calls.get(), 0)
    } finally server.close()
  }

  test("HTTP body cannot override owner identity or extend the RPC deadline") {
    val calls = new AtomicInteger(0)
    val server = start(calls, Vector((peerToken, "query-service", Set("internal:graph"))))
    try {
      val spoofed = Obj(
        "operation" -> "researcherIds",
        "deadline" -> Instant.now().plusSeconds(5).toString,
        "payload" -> Obj(
          "window" -> upickle.default.writeJs(window),
          "runId" -> runId,
          "maxResults" -> 3,
          "ownerId" -> "victim"
        )
      ).render()
      assertEquals(request(server.address.getPort, peerToken, spoofed).statusCode(), 400)

      val expired = Obj(
        "operation" -> "researcherIds",
        "deadline" -> Instant.now().minusSeconds(1).toString,
        "payload" -> Obj(
          "window" -> upickle.default.writeJs(window),
          "runId" -> runId,
          "maxResults" -> 3
        )
      ).render()
      assertEquals(request(server.address.getPort, peerToken, expired).statusCode(), 400)
      assertEquals(calls.get(), 0)
    } finally server.close()
  }

  test(
    "typed synthesis proxy retains configured model identity across HTTP and rejects an unbound provider"
  ) {
    val configuredModel = "local/synthesis-v1"
    val calls = new AtomicInteger(0)
    val model = new RuntimeModelProvider {
      def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse = {
        calls.incrementAndGet()
        assertEquals(request.modelId, configuredModel)
        assertEquals(
          request.contract,
          RuntimeContractVersion("synthesis", "v3", "answer-json", "v2")
        )
        RuntimeModelResponse(
          "{\"outcome\":\"synthetic\"}",
          None,
          Some(RuntimeTokenUsage(Some(3), Some(2)))
        )
      }
    }
    val server = startSynthesis(
      ProductionRagLocalPorts(
        models = Map(configuredModel -> model),
        allowedModelIds = Set(configuredModel)
      )
    )
    try {
      val rpc = new ProductionRagRpc {
        def call(
            role: String,
            operation: String,
            payload: Value,
            deadline: Instant
        ): Either[String, Value] = {
          assertEquals(role, "synthesis")
          val body =
            Obj("operation" -> operation, "deadline" -> deadline.toString, "payload" -> payload)
              .render()
          val response = request(server.address.getPort, peerToken, body, "synthesis")
          if (response.statusCode() == 200) Right(ujson.read(response.body()))
          else Left("http-rpc-denied")
        }
      }
      val remote = ProductionRagRoleAdapters.remote(
        rpc,
        "local/planner-v1",
        configuredModel,
        Instant.now().plusSeconds(10)
      )
      val modelRequest = RuntimeModelRequest(
        RuntimeContractVersion("synthesis", "v3", "answer-json", "v2"),
        configuredModel,
        "synthetic system",
        "synthetic user input",
        64
      )
      val result = remote.synthesis.complete(modelRequest, Instant.now().plusSeconds(5))
      assertEquals(result.content, "{\"outcome\":\"synthetic\"}")
      assertEquals(result.usage, Some(RuntimeTokenUsage(Some(3), Some(2))))
      assertEquals(calls.get(), 1)

      val unknownModelRequest = Obj(
        "contract" -> Obj(
          "promptId" -> "synthesis",
          "promptVersion" -> "v3",
          "schemaId" -> "answer-json",
          "schemaVersion" -> "v2"
        ),
        "modelId" -> "local/unbound",
        "systemPrompt" -> "synthetic",
        "untrustedUserText" -> "synthetic",
        "maxOutputTokens" -> 64
      )
      val deniedBody = Obj(
        "operation" -> "complete",
        "deadline" -> Instant.now().plusSeconds(5).toString,
        "payload" -> Obj("modelId" -> "local/unbound", "request" -> unknownModelRequest)
      ).render()
      assertEquals(
        request(server.address.getPort, peerToken, deniedBody, "synthesis").statusCode(),
        503
      )
      assertEquals(calls.get(), 1)
    } finally server.close()
  }
}
