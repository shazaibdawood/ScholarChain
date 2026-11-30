package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.time.{Duration, Instant}
import munit.FunSuite
import ujson.*

final class ProductionRagRoleAdaptersSuite extends FunSuite {
  private val runId = "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402"
  private val provenance = Provenance(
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
  private val window = YearWindow(2018, 2020)
  private val researcherId = Identifiers.researcher("scholarchain", None, "identity-v1", "rpc-test")
  private val queryPlan = QueryPlan(
    Vector(QueryOperation.SemanticContext),
    Vector.empty,
    Some(window),
    Vector.empty,
    Vector.empty,
    None,
    Vector.empty,
    10,
    5,
    4,
    provenance
  )

  private def ports(
      graph: Option[ResearchGraphReadPort] = None,
      researchers: Option[ResearcherResolutionReadPort] = None,
      metrics: Option[MetricReadPort] = None,
      communities: Option[CommunityReadPort] = None,
      semantic: Option[SemanticContextStage] = None,
      models: Map[String, RuntimeModelProvider] = Map.empty,
      allowed: Set[String] = Set.empty,
      verification: Option[(AnswerClaim, EvidenceBundle) => VerificationStatus] = None
  ) = ProductionRagLocalPorts(
    graph,
    researchers,
    metrics,
    communities,
    semantic,
    models,
    allowed,
    verification
  )

  private def loopback(
      local: ProductionRagLocalPorts,
      bounds: ProductionRagRpcBounds = ProductionRagRpcBounds()
  ) =
    new ProductionRagRpc {
      override def call(role: String, operation: String, payload: Value, deadline: Instant) =
        ProductionRagRoleAdapters.dispatch(role, operation, payload, deadline, local, bounds)
    }

  test(
    "graph role round-trips neighbors, IDs and shortest-path status with run and window intact"
  ) {
    val hop = PathHop(
      researcherId,
      Identifiers.researcher("scholarchain", None, "identity-v1", "other"),
      2,
      Vector.empty,
      Vector(2019),
      Some(2019),
      Some(2019),
      Obj("edge" -> "fixture")
    )
    val graph = new ResearchGraphReadPort {
      def neighbors(id: String, w: YearWindow, run: String, max: Int, deadline: Instant) = {
        assertEquals((id, w, run, max), (researcherId, window, runId, 4))
        BoundedRead.Found(Vector(hop), provenance, true)
      }
      def researcherIds(w: YearWindow, run: String, max: Int, deadline: Instant) = {
        assertEquals((w, run, max), (window, runId, 4))
        BoundedRead.Found(Vector(researcherId), provenance, true)
      }
      def shortestPath(
          source: String,
          target: String,
          w: YearWindow,
          run: String,
          depth: Int,
          expanded: Int,
          deadline: Instant
      ) = {
        assertEquals(
          (source, target, w, run, depth, expanded),
          (researcherId, hop.toResearcherId, window, runId, 3, 20)
        )
        BoundedRead.Found(
          PathSearch(
            Vector.empty,
            Vector.empty,
            PathSearchStatus.NoPath,
            0,
            None,
            Some(provenance)
          ),
          provenance,
          true
        )
      }
    }
    val remote = ProductionRagRoleAdapters.remote(
      loopback(ports(graph = Some(graph))),
      plannerModelId = "local/planner",
      synthesisModelId = "local/synthesis",
      jobDeadline = Instant.now().plusSeconds(10)
    )
    val deadline = Instant.now().plusSeconds(5)
    assertEquals(
      remote.graph.neighbors(researcherId, window, runId, 4, deadline),
      BoundedRead.Found(Vector(hop), provenance, true)
    )
    assertEquals(
      remote.graph.researcherIds(window, runId, 4, deadline),
      BoundedRead.Found(Vector(researcherId), provenance, true)
    )
    assertEquals(
      remote.graph
        .shortestPath(researcherId, hop.toResearcherId, window, runId, 3, 20, deadline)
        .asInstanceOf[BoundedRead.Found[PathSearch]]
        .value
        .status,
      PathSearchStatus.NoPath
    )
  }

  test("ranking role round-trips researcher, metric, ranking and community data") {
    val candidate = ResearcherCandidate(
      researcherId,
      "Ada Lovelace",
      Map("orcid" -> "0000-0002-1825-0097"),
      Vector("University"),
      Vector.empty,
      Some(0.9),
      "identity-policy-v1",
      "accepted",
      Some(runId),
      Some("decision-proof"),
      false,
      Obj("row" -> 1)
    )
    val metric = StoredMetric(
      researcherId,
      CollaborationMetric.DistinctCoauthorCount,
      Num(7),
      "metric-v1",
      MetricRunBinding(
        researcherId,
        CollaborationMetric.DistinctCoauthorCount,
        "metric-v1",
        window,
        runId,
        provenance
      ),
      Obj("value" -> 7)
    )
    val community = StoredCommunityEvidence(
      researcherId,
      Some("community:fixture"),
      Some(3),
      None,
      None,
      None,
      Vector(CommunityNeighbor("community:peer", 1, Obj("source" -> "fixture"))),
      Some(metric),
      Vector(Obj("proof" -> true))
    )
    val researcherPort = new ResearcherResolutionReadPort {
      def candidates(name: String, w: YearWindow, run: String, limit: Int) =
        BoundedRead.Found(Vector(candidate), provenance, true)
    }
    val metricPort = new MetricReadPort {
      def read(id: String, m: CollaborationMetric, w: YearWindow, run: String) =
        BoundedRead.Found(metric, provenance, true)
      def rank(
          m: CollaborationMetric,
          w: YearWindow,
          run: String,
          limit: Int,
          topic: Option[String],
          institution: Option[String],
          venue: Option[String],
          deadline: Instant
      ) =
        BoundedRead.Found(Vector(RankedMetric(metric, 1)), provenance, true)
    }
    val communityPort = new CommunityReadPort {
      def read(id: String, w: YearWindow, run: String, limit: Int) =
        BoundedRead.Found(community, provenance, true)
    }
    val remote = ProductionRagRoleAdapters.remote(
      loopback(
        ports(
          researchers = Some(researcherPort),
          metrics = Some(metricPort),
          communities = Some(communityPort)
        )
      ),
      plannerModelId = "local/planner",
      synthesisModelId = "local/synthesis",
      jobDeadline = Instant.now().plusSeconds(10)
    )
    assertEquals(
      remote.researchers.candidates("Ada Lovelace", window, runId, 5),
      BoundedRead.Found(Vector(candidate), provenance, true)
    )
    assertEquals(
      remote.metrics.read(researcherId, metric.metric, window, runId),
      BoundedRead.Found(metric, provenance, true)
    )
    assertEquals(
      remote.metrics
        .rank(metric.metric, window, runId, 5, None, None, None, Instant.now().plusSeconds(5)),
      BoundedRead.Found(Vector(RankedMetric(metric, 1)), provenance, true)
    )
    assertEquals(
      remote.communities.read(researcherId, window, runId, 5),
      BoundedRead.Found(community, provenance, true)
    )
  }

  test("vector role uses injected stage and preserves the complete semantic response") {
    val result = SemanticRetrievalResult(
      Vector.empty,
      Some(RuntimeTokenUsage(Some(2), Some(3))),
      "semantic-version-v1",
      5,
      0
    )
    var seen: Option[(String, QueryPlan, Option[String])] = None
    val semantic = new SemanticContextStage {
      def retrieve(
          question: String,
          plan: QueryPlan,
          researcherId: Option[String],
          deadline: Instant
      ) = {
        seen = Some((question, plan, researcherId)); Right(result)
      }
    }
    val remote = ProductionRagRoleAdapters.remote(
      loopback(ports(semantic = Some(semantic))),
      plannerModelId = "local/planner",
      synthesisModelId = "local/synthesis",
      jobDeadline = Instant.now().plusSeconds(10)
    )
    assertEquals(
      remote.semantic
        .retrieve("exact question", queryPlan, Some(researcherId), Instant.now().plusSeconds(5)),
      Right(result)
    )
    assertEquals(seen, Some(("exact question", queryPlan, Some(researcherId))))
  }

  test("synthesis role enforces model allowlist and carries complete model contract") {
    val modelId = "local/planner"
    var calls = 0
    val model = new RuntimeModelProvider {
      def complete(request: RuntimeModelRequest, deadline: Instant) = {
        calls += 1
        assertEquals(request.contract, RuntimeContractVersion("planner", "v1", "plan-json", "v1"))
        assertEquals(request.untrustedUserText, "quoted user text")
        RuntimeModelResponse("{\"ok\":true}", None, Some(RuntimeTokenUsage(Some(8), Some(2))))
      }
    }
    val local = ports(models = Map(modelId -> model), allowed = Set(modelId))
    val remote = ProductionRagRoleAdapters.remote(
      loopback(local),
      plannerModelId = modelId,
      synthesisModelId = "local/synthesis",
      jobDeadline = Instant.now().plusSeconds(10)
    )
    val request = RuntimeModelRequest(
      RuntimeContractVersion("planner", "v1", "plan-json", "v1"),
      modelId,
      "system",
      "quoted user text",
      77
    )
    assertEquals(
      remote.planner.complete(request, Instant.now().plusSeconds(5)),
      RuntimeModelResponse("{\"ok\":true}", None, Some(RuntimeTokenUsage(Some(8), Some(2))))
    )
    assertEquals(calls, 1)
    val denied = ProductionRagRoleAdapters.dispatch(
      "synthesis",
      "complete",
      Obj("modelId" -> "local/other", "request" -> Obj()),
      Instant.now().plusSeconds(5),
      local
    )
    assert(denied.isLeft)
  }

  test(
    "synthesis bounds requested output tokens and combined model input before provider dispatch"
  ) {
    val modelId = "local/planner"
    var calls = 0
    val model = new RuntimeModelProvider {
      def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse = {
        calls += 1
        RuntimeModelResponse("{}", None, None)
      }
    }
    val local = ports(models = Map(modelId -> model), allowed = Set(modelId))
    val bounds = ProductionRagRpcBounds(maxTextBytes = 8, maxOutputTokens = 64)
    val deadline = Instant.now().plusSeconds(5)
    val id =
      Obj("promptId" -> "p", "promptVersion" -> "1", "schemaId" -> "s", "schemaVersion" -> "1")
    val tokenOverflow = Obj(
      "modelId" -> modelId,
      "request" -> Obj(
        "contract" -> id,
        "modelId" -> modelId,
        "systemPrompt" -> "x",
        "untrustedUserText" -> "y",
        "maxOutputTokens" -> 65
      )
    )
    assert(
      ProductionRagRoleAdapters
        .dispatch("synthesis", "complete", tokenOverflow, deadline, local, bounds)
        .isLeft
    )
    val textOverflow = Obj(
      "modelId" -> modelId,
      "request" -> Obj(
        "contract" -> id,
        "modelId" -> modelId,
        "systemPrompt" -> "123456",
        "untrustedUserText" -> "789",
        "maxOutputTokens" -> 32
      )
    )
    assert(
      ProductionRagRoleAdapters
        .dispatch("synthesis", "complete", textOverflow, deadline, local, bounds)
        .isLeft
    )
    assertEquals(calls, 0)
  }

  test("all remote calls are clamped to the original workflow deadline") {
    val graph = new ResearchGraphReadPort {
      def neighbors(id: String, w: YearWindow, run: String, max: Int, deadline: Instant) =
        BoundedRead.Missing
      def researcherIds(w: YearWindow, run: String, max: Int, deadline: Instant) =
        BoundedRead.Missing
      def shortestPath(
          source: String,
          target: String,
          w: YearWindow,
          run: String,
          depth: Int,
          expanded: Int,
          deadline: Instant
      ) = BoundedRead.Missing
    }
    var receivedDeadline: Option[Instant] = None
    val local = ports(graph = Some(graph))
    val rpc = new ProductionRagRpc {
      def call(role: String, operation: String, payload: Value, deadline: Instant) = {
        receivedDeadline = Some(deadline)
        ProductionRagRoleAdapters.dispatch(role, operation, payload, deadline, local)
      }
    }
    val jobDeadline = Instant.now().plusSeconds(4)
    val remote = ProductionRagRoleAdapters.remote(
      rpc,
      plannerModelId = "local/planner",
      synthesisModelId = "local/synthesis",
      jobDeadline = jobDeadline
    )
    assertEquals(
      remote.graph.researcherIds(window, runId, 1, jobDeadline.plusSeconds(30)),
      BoundedRead.Missing
    )
    assert(receivedDeadline.exists(d => !d.isAfter(jobDeadline)))
  }

  test("verification delegation rejects mismatched evidence and preserves exact valid claim") {
    val evidenceId = "evidence:" + ("e" * 64)
    val fact = ClaimFact(
      ClaimFactType.Metric,
      researcherId = Some(researcherId),
      metric = Some(CollaborationMetric.DistinctCoauthorCount),
      metricValue = Some(7),
      metricDefinitionVersion = Some("metric-v1"),
      window = Some(window),
      runId = Some(runId)
    )
    val metricText = Obj(
      "researcherId" -> researcherId,
      "metric" -> CollaborationMetric.DistinctCoauthorCount.toString,
      "value" -> Num(7),
      "definitionVersion" -> "metric-v1",
      "windowStart" -> Num(window.start),
      "windowEnd" -> Num(window.end),
      "runId" -> runId
    ).render()
    val item = EvidenceItem(
      evidenceId,
      EvidenceType.Metric,
      None,
      None,
      None,
      None,
      0.0,
      Some(metricText),
      provenance,
      metricContext = Some(
        MetricEvidenceContext(
          CollaborationMetric.DistinctCoauthorCount,
          runId,
          researcherId,
          window
        )
      )
    )
    val claim = AnswerClaim(
      "claim:verify:" + ("c" * 64),
      "seven",
      Vector(evidenceId),
      VerificationStatus.PartiallySupported,
      None,
      provenance,
      fact = Some(fact)
    )
    val bundle = EvidenceBundle(
      "evidence-bundle:verify:" + ("b" * 64),
      Vector(item),
      runId,
      None,
      None,
      provenance
    )
    var delegated: Option[(AnswerClaim, EvidenceBundle)] = None
    val verifier = (c: AnswerClaim, b: EvidenceBundle) => {
      delegated = Some((c, b)); VerificationStatus.Verified
    }
    val verifyPorts = ports(verification = Some(verifier))
    val remote = ProductionRagRoleAdapters.remote(
      loopback(verifyPorts),
      plannerModelId = "local/planner",
      synthesisModelId = "local/synthesis",
      jobDeadline = Instant.now().plusSeconds(10)
    )
    assertEquals(
      remote.verify(claim, bundle, Instant.now().plusSeconds(5)),
      Right(VerificationStatus.Verified)
    )
    assertEquals(delegated, Some((claim, bundle)))
    val badBundle = bundle.copy(items =
      Vector(
        item.copy(metricContext = item.metricContext.map(_.copy(window = YearWindow(2019, 2021))))
      )
    )
    assert(remote.verify(claim, badBundle, Instant.now().plusSeconds(5)).isLeft)
    assertEquals(
      delegated,
      Some((claim, bundle)),
      "invalid run/window evidence must never reach verifier"
    )
    val claimWithUnknownField = upickle.default.writeJs(claim).obj
    claimWithUnknownField("unexpected") = Bool(true)
    assert(
      ProductionRagRoleAdapters
        .dispatch(
          "verification",
          "verify",
          Obj(
            "claim" -> Obj.from(claimWithUnknownField),
            "bundle" -> upickle.default.writeJs(bundle)
          ),
          Instant.now().plusSeconds(5),
          verifyPorts
        )
        .isLeft
    )
    assertEquals(
      delegated,
      Some((claim, bundle)),
      "nested unknown claim fields must fail before delegation"
    )
  }

  test(
    "dispatcher rejects unknown fields, unsupported roles, missing role bindings and expired deadlines"
  ) {
    val graph = new ResearchGraphReadPort {
      def neighbors(id: String, w: YearWindow, run: String, max: Int, deadline: Instant) =
        BoundedRead.Missing
      def researcherIds(w: YearWindow, run: String, max: Int, deadline: Instant) =
        BoundedRead.Missing
      def shortestPath(
          source: String,
          target: String,
          w: YearWindow,
          run: String,
          depth: Int,
          expanded: Int,
          deadline: Instant
      ) = BoundedRead.Missing
    }
    val local = ports(graph = Some(graph))
    val dispatcher = new ProductionRagRoleDispatcher(local)
    val deadline = Instant.now().plusSeconds(2)
    assert(
      dispatcher
        .dispatch(
          "graph",
          "neighbors",
          Obj(
            "researcherId" -> researcherId,
            "window" -> upickle.default.writeJs(window),
            "runId" -> runId,
            "maxResults" -> 1,
            "extra" -> true
          ),
          deadline
        )
        .isLeft
    )
    assert(dispatcher.dispatch("graph", "neighbors", Obj(), deadline).isLeft)
    assert(dispatcher.dispatch("vector", "retrieve", Obj(), deadline).isLeft)
    assert(dispatcher.dispatch("unknown", "run", Obj(), deadline).isLeft)
    assert(
      dispatcher
        .dispatch(
          "graph",
          "researcherIds",
          Obj("window" -> upickle.default.writeJs(window), "runId" -> runId, "maxResults" -> 1),
          Instant.now().minusMillis(1)
        )
        .isLeft
    )

    var semanticCalls = 0
    val semanticPorts = ports(semantic = Some(new SemanticContextStage {
      def retrieve(
          question: String,
          plan: QueryPlan,
          researcherId: Option[String],
          deadline: Instant
      ) = {
        semanticCalls += 1
        Right(SemanticRetrievalResult(Vector.empty, None, "v1", 0, 0))
      }
    }))
    val planWithUnknownField = upickle.default.writeJs(queryPlan).obj
    planWithUnknownField("unexpected") = Bool(true)
    assert(
      ProductionRagRoleAdapters
        .dispatch(
          "vector",
          "retrieve",
          Obj(
            "question" -> "query",
            "plan" -> Obj.from(planWithUnknownField),
            "researcherId" -> Null
          ),
          deadline,
          semanticPorts
        )
        .isLeft
    )
    assertEquals(semanticCalls, 0, "nested unknown plan fields must fail before vector retrieval")
  }

  test("dispatcher rejects counts outside exact JSON integer range instead of rounding them") {
    val oversizedHop = PathHop(
      researcherId,
      researcherId,
      Long.MaxValue,
      Vector.empty,
      Vector.empty,
      None,
      None,
      Obj()
    )
    val graph = new ResearchGraphReadPort {
      def neighbors(id: String, w: YearWindow, run: String, max: Int, deadline: Instant) =
        BoundedRead.Found(Vector(oversizedHop), provenance, true)
      def researcherIds(w: YearWindow, run: String, max: Int, deadline: Instant) =
        BoundedRead.Missing
      def shortestPath(
          source: String,
          target: String,
          w: YearWindow,
          run: String,
          depth: Int,
          expanded: Int,
          deadline: Instant
      ) = BoundedRead.Missing
    }
    val result = ProductionRagRoleAdapters.dispatch(
      "graph",
      "neighbors",
      Obj(
        "researcherId" -> researcherId,
        "window" -> upickle.default.writeJs(window),
        "runId" -> runId,
        "maxResults" -> 1
      ),
      Instant.now().plusSeconds(5),
      ports(graph = Some(graph))
    )
    assert(
      result.isLeft,
      "Long values above JSON's exact integer limit must fail, never round in a response"
    )
    assertEquals(oversizedHop.jointPublicationCount, Long.MaxValue)
  }
}
