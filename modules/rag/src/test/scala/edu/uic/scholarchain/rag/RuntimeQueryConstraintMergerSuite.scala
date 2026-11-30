package edu.uic.scholarchain.rag

import java.time.Duration

import edu.uic.scholarchain.core.*
import munit.FunSuite

final class RuntimeQueryConstraintMergerSuite extends FunSuite {
  private val provenance = Provenance(
    SourceType.ScholarChain,
    "runtime-test",
    "constraint-merge",
    "fixture-v1",
    None,
    Schema.Current,
    "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402",
    "runtime-planning",
    "policy-v1",
    Vector.empty,
    "2026-11-16T12:00:00Z"
  )
  private val window = YearWindow(2018, 2020)
  private val basePlan = QueryPlan(
    Vector(QueryOperation.RankResearchers),
    Vector.empty,
    Some(window),
    Vector.empty,
    Vector.empty,
    Some(CollaborationMetric.DistinctCoauthorCount),
    Vector.empty,
    graphLimit = 20,
    vectorLimit = 20,
    maxPathDepth = 5,
    provenance = provenance
  )
  private val config = RuntimeWorkflowConfig(
    "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402",
    "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402",
    maxResults = 10,
    maxExpandedNodes = 100,
    maxPathDepth = 4,
    stageDeadline = Duration.ofSeconds(1),
    defaultWindow = None,
    auditProvenance = provenance
  )

  test("fills planner omissions and applies required operations and lower limits") {
    val constraints = RuntimeQueryConstraints(
      topics = Some(Vector("graph learning")),
      graphLimit = Some(8),
      vectorLimit = Some(6),
      maxPathDepth = Some(3)
    )

    val merged = RuntimeQueryConstraintMerger.merge(basePlan, constraints, config).toOption.get

    assertEquals(merged.topics, Vector("graph learning"))
    assert(merged.operations.contains(QueryOperation.TopicFilter))
    assertEquals(merged.graphLimit, 8)
    assertEquals(merged.vectorLimit, 6)
    assertEquals(merged.maxPathDepth, 3)
  }

  test("default constraints preserve the exact planner plan, including filter fields") {
    val plannerPlan = basePlan.copy(topics = Vector("graph learning"))

    val merged = RuntimeQueryConstraintMerger
      .merge(plannerPlan, RuntimeQueryConstraints(), config)
      .toOption
      .get

    assertEquals(merged, plannerPlan)
  }

  test("rejects a planner value that conflicts with an explicit filter") {
    val plan = basePlan.copy(topics = Vector("machine learning"))
    val result = RuntimeQueryConstraintMerger.merge(
      plan,
      RuntimeQueryConstraints(topics = Some(Vector("graph learning"))),
      config
    )

    assertEquals(result.swap.toOption.get.code, "constraint-conflict")
  }

  test("an explicitly empty filter cannot erase a planner filter") {
    val plan = basePlan.copy(topics = Vector("machine learning"))
    val result = RuntimeQueryConstraintMerger.merge(
      plan,
      RuntimeQueryConstraints(topics = Some(Vector.empty)),
      config
    )

    assertEquals(result.swap.toOption.get.code, "constraint-conflict")
  }

  test("rejects forbidden planned operations before retrieval") {
    val result = RuntimeQueryConstraintMerger.merge(
      basePlan,
      RuntimeQueryConstraints(forbiddenOperations = Vector(QueryOperation.RankResearchers)),
      config
    )

    assertEquals(result.swap.toOption.get.code, "constraint-conflict")
  }

  test("rejects limits beyond planner or runtime ceilings instead of clamping") {
    val graphLimit = RuntimeQueryConstraintMerger.merge(
      basePlan,
      RuntimeQueryConstraints(graphLimit = Some(11)),
      config
    )
    val depth = RuntimeQueryConstraintMerger.merge(
      basePlan,
      RuntimeQueryConstraints(maxPathDepth = Some(5)),
      config
    )

    assertEquals(graphLimit.swap.toOption.get.code, "constraint-limit-unavailable")
    assertEquals(depth.swap.toOption.get.code, "constraint-limit-unavailable")
  }

  test("explicit retrieval modes require truthful operations without changing positive limits") {
    val bothArmsPlan = basePlan.copy(operations =
      Vector(QueryOperation.RankResearchers, QueryOperation.SemanticContext)
    )
    val vectorModeWithBothArms = RuntimeQueryConstraintMerger.merge(
      bothArmsPlan,
      RuntimeQueryConstraints(retrievalMode = Some(RetrievalMode.S3VectorsOnly)),
      config
    )
    val requiredGraphInVectorMode = RuntimeQueryConstraintMerger.merge(
      bothArmsPlan,
      RuntimeQueryConstraints(
        retrievalMode = Some(RetrievalMode.S3VectorsOnly),
        requiredOperations = Vector(QueryOperation.RankResearchers)
      ),
      config
    )
    val requiredSemanticInGraphMode = RuntimeQueryConstraintMerger.merge(
      bothArmsPlan,
      RuntimeQueryConstraints(
        retrievalMode = Some(RetrievalMode.GraphOnly),
        requiredOperations = Vector(QueryOperation.SemanticContext)
      ),
      config
    )
    val fusedWithoutSemanticOperation = RuntimeQueryConstraintMerger.merge(
      basePlan,
      RuntimeQueryConstraints(retrievalMode = Some(RetrievalMode.Fused)),
      config
    )
    val graphOnly = RuntimeQueryConstraintMerger
      .merge(
        basePlan.copy(operations =
          Vector(QueryOperation.RankResearchers, QueryOperation.SemanticContext)
        ),
        RuntimeQueryConstraints(retrievalMode = Some(RetrievalMode.GraphOnly)),
        config
      )
      .toOption
      .get

    assert(vectorModeWithBothArms.isRight)
    assertEquals(fusedWithoutSemanticOperation.swap.toOption.get.code, "retrieval-mode-conflict")
    assertEquals(requiredGraphInVectorMode.swap.toOption.get.code, "retrieval-mode-conflict")
    assertEquals(requiredSemanticInGraphMode.swap.toOption.get.code, "retrieval-mode-conflict")
    assert(graphOnly.graphLimit > 0 && graphOnly.vectorLimit > 0 && graphOnly.maxPathDepth > 0)
    assert(graphOnly.operations.contains(QueryOperation.RankResearchers))
  }
}
