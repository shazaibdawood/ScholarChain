package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.time.{Duration, Instant}
import munit.FunSuite
import ujson.*

final class ProductionRagCompositionSuite extends FunSuite {
  private val runId = "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402"
  private val provenance = Provenance(
    SourceType.ScholarChain,
    "rag-test",
    "composition",
    "fixture-v1",
    None,
    Schema.Current,
    runId,
    "composition-test",
    "policy-v1",
    Vector("fixture"),
    "2026-11-20T12:00:00Z"
  )
  private val config = RuntimeWorkflowConfig(
    runId,
    runId,
    10,
    32,
    4,
    Duration.ofSeconds(1),
    None,
    provenance
  )

  private val unusedResearcherReads = new ResearcherResolutionReadPort {
    def candidates(name: String, window: YearWindow, runId: String, limit: Int) =
      BoundedRead.Missing
  }
  private val unusedMetricReads = new MetricReadPort {
    def read(researcherId: String, metric: CollaborationMetric, window: YearWindow, runId: String) =
      BoundedRead.Missing
    def rank(
        metric: CollaborationMetric,
        window: YearWindow,
        runId: String,
        maxResults: Int,
        topic: Option[String],
        institution: Option[String],
        venue: Option[String],
        deadline: Instant
    ) = BoundedRead.Missing
  }
  private val unusedGraphReads = new ResearchGraphReadPort {
    def neighbors(
        researcherId: String,
        window: YearWindow,
        runId: String,
        maxResults: Int,
        deadline: Instant
    ) = BoundedRead.Missing
    def researcherIds(window: YearWindow, runId: String, maxResults: Int, deadline: Instant) =
      BoundedRead.Missing
    def shortestPath(
        sourceId: String,
        targetId: String,
        window: YearWindow,
        runId: String,
        maxDepth: Int,
        maxExpanded: Int,
        deadline: Instant
    ) = BoundedRead.Missing
  }
  private val unusedCommunityReads = new CommunityReadPort {
    def read(researcherId: String, window: YearWindow, runId: String, limit: Int) =
      BoundedRead.Missing
  }
  private final class AuditFixture extends RuntimeAuditPort {
    var appended: Vector[RuntimeAuditRecord] = Vector.empty
    def append(record: RuntimeAuditRecord): Either[StorageFailure, AuditReceipt] = {
      appended :+= record
      Right(AuditReceipt("a" * 64, Hashing.sha256("audit"), 5L))
    }
    def read(receipt: AuditReceipt): Either[StorageFailure, RuntimeAuditRecord] = Right(
      appended.last
    )
  }
  private final class PlannerFixture(
      operations: Vector[QueryOperation] = Vector(QueryOperation.SemanticContext)
  ) extends RuntimeModelProvider {
    def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse =
      RuntimeModelResponse(
        Obj(
          "operations" -> Arr.from(operations.map(_.toString)),
          "researcherNames" -> Arr(),
          "window" -> Obj("start" -> 2018, "end" -> 2020),
          "comparisonWindow" -> Null,
          "topics" -> Arr(),
          "institutions" -> Arr(),
          "requestedMetric" -> (if (operations.contains(QueryOperation.RankResearchers))
                                  Str("DistinctCoauthorCount")
                                else Null),
          "venues" -> Arr(),
          "maxPathDepth" -> 4
        ).render(),
        None,
        None
      )
  }

  private def dependencies(
      semantic: SemanticContextStage,
      audit: RuntimeAuditPort,
      plannerProvider: RuntimeModelProvider = new PlannerFixture,
      researcherReads: ResearcherResolutionReadPort = unusedResearcherReads,
      metricReads: MetricReadPort = unusedMetricReads
  ) =
    ProductionRagDependencies(
      provenance,
      plannerProvider,
      plannerProvider,
      "fixture/planner",
      "fixture/synthesis",
      Set("fixture/planner", "fixture/synthesis"),
      researcherReads,
      metricReads,
      unusedGraphReads,
      unusedCommunityReads,
      Some(semantic),
      audit,
      config
    )

  test(
    "factory dispatches semantic work to the injected stage and fails closed on remote failure"
  ) {
    var calls = Vector.empty[(String, QueryPlan, Option[String], Instant, Instant)]
    val remote = new SemanticContextStage {
      def retrieve(
          question: String,
          plan: QueryPlan,
          researcherId: Option[String],
          deadline: Instant
      ) = {
        calls :+= ((question, plan, researcherId, deadline, Instant.now()))
        Left("remote-semantic-unavailable")
      }
    }
    val audit = new AuditFixture
    val testConfig = config.copy(stageDeadline = Duration.ofSeconds(15))
    val workflow = ProductionRagFactory.create(
      dependencies(remote, audit).copy(workflowConfig = testConfig)
    )
    val result = workflow.execute(
      RuntimeQueryRequest(
        "request-1",
        "trace-1",
        "query:composition:" + ("1" * 64),
        "Find related researchers"
      )
    )
    assertEquals(calls.size, 1)
    assert(!result.stageOutcomes.exists(_.stage == "RetrievalSelection"))
    assertEquals(calls.head._1, "Find related researchers")
    assert(calls.head._2.operations.contains(QueryOperation.SemanticContext))
    val remainingStageTime = Duration.between(calls.head._5, calls.head._4)
    assert(!remainingStageTime.isNegative && !remainingStageTime.isZero)
    assert(remainingStageTime.compareTo(testConfig.stageDeadline) <= 0)
    assertEquals(
      result.outcome.map(_.disposition),
      Some(AnswerDisposition.Abstained),
      "semantic failure must not produce an answer from a local fixture"
    )
    assert(result.evidenceBundle.isEmpty)
    assert(
      result.stageOutcomes.exists(s =>
        s.stage == "SemanticContextAgent" && s.status == RuntimeStageStatus.Failed
      )
    )
    assert(audit.appended.size == 1)
    assert(
      audit.appended.head.queryPlan.exists(_.operations.contains(QueryOperation.SemanticContext))
    )
  }

  test("explicit retrieval modes invoke only their selected RAG arms and record the selection") {
    def executeMode(mode: RetrievalMode) = {
      var semanticCalls = 0
      var graphMetricCalls = 0
      val semantic = new SemanticContextStage {
        def retrieve(
            question: String,
            plan: QueryPlan,
            researcherId: Option[String],
            deadline: Instant
        ) = {
          semanticCalls += 1
          Right(SemanticRetrievalResult(Vector.empty, None, "fixture-embedding", 5, 0L))
        }
      }
      val metrics = new MetricReadPort {
        def read(
            researcherId: String,
            metric: CollaborationMetric,
            window: YearWindow,
            runId: String
        ) =
          BoundedRead.Missing
        def rank(
            metric: CollaborationMetric,
            window: YearWindow,
            runId: String,
            maxResults: Int,
            topic: Option[String],
            institution: Option[String],
            venue: Option[String],
            deadline: Instant
        ) = {
          graphMetricCalls += 1
          BoundedRead.Missing
        }
      }
      val audit = new AuditFixture
      val operations = mode match {
        case RetrievalMode.GraphOnly =>
          Vector(QueryOperation.RankResearchers, QueryOperation.SemanticContext)
        case RetrievalMode.S3VectorsOnly =>
          Vector(QueryOperation.RankResearchers, QueryOperation.SemanticContext)
        case RetrievalMode.Fused =>
          Vector(QueryOperation.RankResearchers, QueryOperation.SemanticContext)
      }
      val workflow = ProductionRagFactory.create(
        dependencies(semantic, audit, new PlannerFixture(operations), metricReads = metrics)
      )
      val constraints = RuntimeQueryConstraints(retrievalMode = Some(mode))
      val result = workflow.execute(
        RuntimeQueryRequest(
          "mode-request",
          "mode-trace",
          "query:mode:" + ("a" * 64),
          "Compare researchers",
          constraints
        )
      )
      (result, semanticCalls, graphMetricCalls)
    }

    val (graphOnly, graphSemanticCalls, graphCalls) = executeMode(RetrievalMode.GraphOnly)
    assertEquals(graphSemanticCalls, 0)
    assert(graphCalls > 0)
    assert(
      graphOnly.stageOutcomes.exists(s =>
        s.stage == "SemanticContextAgent" && s.status == RuntimeStageStatus.Skipped
      )
    )
    assert(
      graphOnly.stageOutcomes.exists(s =>
        s.stage == "RetrievalSelection" && s.detailCode.contains("requested=graph-only")
      )
    )

    val (vectorsOnly, vectorsSemanticCalls, vectorsGraphCalls) =
      executeMode(RetrievalMode.S3VectorsOnly)
    assertEquals(vectorsSemanticCalls, 1)
    assertEquals(vectorsGraphCalls, 0)
    assert(
      vectorsOnly.stageOutcomes.exists(s =>
        s.stage == "ResearcherResolverAgent" && s.status == RuntimeStageStatus.Skipped &&
          s.detailCode.contains("mode-excluded:s3-vectors-only")
      )
    )
    assert(
      vectorsOnly.stageOutcomes.exists(s =>
        s.stage == "SemanticContextAgent" && s.status == RuntimeStageStatus.Succeeded
      )
    )

    val (fused, fusedSemanticCalls, fusedGraphCalls) = executeMode(RetrievalMode.Fused)
    assertEquals(fusedSemanticCalls, 1)
    assert(fusedGraphCalls > 0)
  }

  test("absence of a semantic binding remains an explicit failed stage") {
    val audit = new AuditFixture
    val workflow = ProductionRagFactory.create(
      dependencies(
        new SemanticContextStage {
          def retrieve(
              question: String,
              plan: QueryPlan,
              researcherId: Option[String],
              deadline: Instant
          ) =
            Left("should-not-be-called")
        },
        audit
      ).copy(semantic = None)
    )
    val result = workflow.execute(
      RuntimeQueryRequest(
        "request-2",
        "trace-2",
        "query:composition:" + ("2" * 64),
        "Find related researchers"
      )
    )
    assertEquals(result.outcome.map(_.disposition), Some(AnswerDisposition.Abstained))
    assert(result.evidenceBundle.isEmpty)
    assert(
      result.stageOutcomes.exists(s =>
        s.stage == "SemanticContextAgent" && s.status == RuntimeStageStatus.Failed
      )
    )
    assert(audit.appended.size == 1)
  }

  test("S3 Vectors-only records a failed semantic stage without invoking graph ports") {
    var graphMetricCalls = 0
    var semanticCalls = 0
    val metrics = new MetricReadPort {
      def read(
          researcherId: String,
          metric: CollaborationMetric,
          window: YearWindow,
          runId: String
      ) = {
        graphMetricCalls += 1
        BoundedRead.Missing
      }
      def rank(
          metric: CollaborationMetric,
          window: YearWindow,
          runId: String,
          maxResults: Int,
          topic: Option[String],
          institution: Option[String],
          venue: Option[String],
          deadline: Instant
      ) = {
        graphMetricCalls += 1
        BoundedRead.Missing
      }
    }
    val semantic = new SemanticContextStage {
      def retrieve(
          question: String,
          plan: QueryPlan,
          researcherId: Option[String],
          deadline: Instant
      ) = {
        semanticCalls += 1
        Left("vectors-role-unavailable")
      }
    }
    val audit = new AuditFixture
    val workflow = ProductionRagFactory.create(
      dependencies(
        semantic,
        audit,
        new PlannerFixture(Vector(QueryOperation.RankResearchers, QueryOperation.SemanticContext)),
        metricReads = metrics
      )
    )
    val result = workflow.execute(
      RuntimeQueryRequest(
        "vectors-failure-request",
        "vectors-failure-trace",
        "query:mode:" + ("b" * 64),
        "Find related researchers",
        RuntimeQueryConstraints(retrievalMode = Some(RetrievalMode.S3VectorsOnly))
      )
    )

    assertEquals(semanticCalls, 1)
    assertEquals(graphMetricCalls, 0)
    assert(
      result.stageOutcomes.exists(s =>
        s.stage == "SemanticContextAgent" && s.status == RuntimeStageStatus.Failed &&
          s.detailCode.contains("vectors-role-unavailable")
      )
    )
    assert(
      result.stageOutcomes.exists(s =>
        s.stage == "RetrievalSelection" && s.detailCode.contains("requested=s3-vectors-only")
      )
    )
  }

  test("factory delegates verification with the exact cited metric, evidence, run, and window") {
    val window = YearWindow(2018, 2020)
    val researcherId =
      Identifiers.researcher("scholarchain", None, "identity-v1", "fixture-evidence")
    val candidate = ResearcherCandidate(
      researcherId,
      "Ada Lovelace",
      Map.empty,
      Vector.empty,
      Vector.empty,
      Some(1.0),
      "identity-policy-v1",
      "accepted",
      Some(runId),
      Some("decision-proof"),
      false,
      Obj()
    )
    val researchers = new ResearcherResolutionReadPort {
      def candidates(
          name: String,
          requestedWindow: YearWindow,
          requestedRun: String,
          limit: Int
      ) = {
        assertEquals(name, "Ada Lovelace")
        assertEquals(requestedWindow, window)
        assertEquals(requestedRun, runId)
        BoundedRead.Found(Vector(candidate), provenance, true)
      }
    }
    val metric = StoredMetric(
      researcherId,
      CollaborationMetric.DistinctCoauthorCount,
      Num(7),
      "metric-definition-v1",
      MetricRunBinding(
        researcherId,
        CollaborationMetric.DistinctCoauthorCount,
        "metric-definition-v1",
        window,
        runId,
        provenance
      ),
      Obj("value" -> 7)
    )
    val metrics = new MetricReadPort {
      def read(
          id: String,
          requestedMetric: CollaborationMetric,
          requestedWindow: YearWindow,
          requestedRun: String
      ) = {
        assertEquals(id, researcherId)
        assertEquals(requestedMetric, CollaborationMetric.DistinctCoauthorCount)
        assertEquals(requestedWindow, window)
        assertEquals(requestedRun, runId)
        BoundedRead.Found(metric, provenance, true)
      }
      def rank(
          requestedMetric: CollaborationMetric,
          requestedWindow: YearWindow,
          requestedRun: String,
          maxResults: Int,
          topic: Option[String],
          institution: Option[String],
          venue: Option[String],
          deadline: Instant
      ) =
        BoundedRead.Missing
    }
    val provider = new RuntimeModelProvider {
      def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse = {
        if (request.contract.promptId == "query-planner")
          RuntimeModelResponse(
            Obj(
              "operations" -> Arr("RankResearchers"),
              "researcherNames" -> Arr("Ada Lovelace"),
              "window" -> Obj("start" -> 2018, "end" -> 2020),
              "comparisonWindow" -> Null,
              "topics" -> Arr(),
              "institutions" -> Arr(),
              "requestedMetric" -> "DistinctCoauthorCount",
              "venues" -> Arr(),
              "maxPathDepth" -> 4
            ).render(),
            None,
            None
          )
        else {
          val facts = read(request.untrustedUserText)("facts").arr
          val ids = facts.map(_("evidenceId").str)
          RuntimeModelResponse(
            Obj("selectedEvidenceIds" -> Arr.from(ids.map(Str(_))), "style" -> "concise").render(),
            None,
            None
          )
        }
      }
    }
    var verifierCalls = 0
    val verifier: (AnswerClaim, EvidenceBundle) => VerificationStatus = (claim, bundle) => {
      verifierCalls += 1
      assertEquals(claim.evidenceIds.size, 1)
      val cited = bundle.items.find(_.evidenceId == claim.evidenceIds.head).get
      val fact = claim.fact.get
      assertEquals(bundle.metricRunId, runId)
      assertEquals(cited.metricContext.map(_.runId), Some(runId))
      assertEquals(cited.metricContext.map(_.window), Some(window))
      assertEquals(fact.runId, Some(runId))
      assertEquals(fact.window, Some(window))
      assertEquals(fact.researcherId, Some(researcherId))
      assertEquals(fact.metric, Some(CollaborationMetric.DistinctCoauthorCount))
      VerificationStatus.Verified
    }
    val audit = new AuditFixture
    val deps = dependencies(
      new SemanticContextStage {
        def retrieve(
            question: String,
            plan: QueryPlan,
            researcherId: Option[String],
            deadline: Instant
        ) =
          Left("unused")
      },
      audit,
      provider,
      researchers,
      metrics
    ).copy(verification = verifier)
    val result = ProductionRagFactory
      .create(deps)
      .execute(
        RuntimeQueryRequest(
          "request-3",
          "trace-3",
          "query:composition:" + ("3" * 64),
          "Rank Ada Lovelace"
        )
      )
    val diagnosis =
      s"outcomeDisposition=${result.outcome.map(_.disposition)} " +
        s"outcomeFailureCode=${result.outcome.flatMap(_.reasonCode)} " +
        s"stages=${result.stageOutcomes.map(stage => s"${stage.stage}:${stage.status}:${stage.detailCode.getOrElse("")}").mkString(",")} " +
        s"evidenceIds=${result.evidenceBundle.toVector.flatMap(_.items.map(_.evidenceId)).distinct.sorted.mkString(",")}"
    assertEquals(verifierCalls, 1, diagnosis)
    assertEquals(result.outcome.map(_.disposition), Some(AnswerDisposition.Answered))
    assert(audit.appended.nonEmpty)
  }
}
