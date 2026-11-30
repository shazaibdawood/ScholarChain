package edu.uic.scholarchain.core

import munit.FunSuite
import upickle.default.{read, write}

final class RuntimeQueryConstraintsSuite extends FunSuite {
  test("constraints round trip and distinguish omitted from explicit empty filters") {
    val omitted = RuntimeQueryConstraints()
    val explicitlyEmpty = RuntimeQueryConstraints(
      topics = Some(Vector.empty),
      institutions = Some(Vector.empty),
      venues = Some(Vector.empty)
    )

    assertEquals(read[RuntimeQueryConstraints](write(omitted)), omitted)
    assertEquals(read[RuntimeQueryConstraints](write(explicitlyEmpty)), explicitlyEmpty)
    assertNotEquals(omitted.topics, explicitlyEmpty.topics)
    assertNotEquals(omitted.institutions, explicitlyEmpty.institutions)
    assertNotEquals(omitted.venues, explicitlyEmpty.venues)
  }

  test("constraints carry typed operation and metric decisions") {
    val constraints = RuntimeQueryConstraints(
      window = Some(YearWindow(2015, 2026)),
      topics = Some(Vector("distributed systems")),
      requestedMetric = Some(CollaborationMetric.DistinctCoauthorCount),
      requiredOperations = Vector(QueryOperation.RankResearchers, QueryOperation.TopicFilter),
      forbiddenOperations = Vector(QueryOperation.SemanticContext),
      graphLimit = Some(100),
      vectorLimit = Some(30),
      maxPathDepth = Some(6)
    )

    assertEquals(read[RuntimeQueryConstraints](write(constraints)), constraints)
  }

  test("retrieval mode is an optional strict wire contract") {
    val oldJson =
      """{"window":null,"topics":null,"institutions":null,"venues":null,"requestedMetric":null,"requiredOperations":[],"forbiddenOperations":[],"graphLimit":null,"vectorLimit":null,"maxPathDepth":null}"""
    val omitted = read[RuntimeQueryConstraints](oldJson)
    assertEquals(omitted.retrievalMode, None)
    assertEquals(write(omitted), oldJson)

    val modes = Vector(
      RetrievalMode.GraphOnly -> "graph-only",
      RetrievalMode.S3VectorsOnly -> "s3-vectors-only",
      RetrievalMode.Fused -> "fused"
    )
    modes.foreach { case (mode, wireName) =>
      assertEquals(RetrievalMode.fromWire(wireName), Some(mode))
      val constraints = RuntimeQueryConstraints(retrievalMode = Some(mode))
      assertEquals(read[RuntimeQueryConstraints](write(constraints)), constraints)
      assert(write(constraints).contains(s"\"retrievalMode\":\"$wireName\""))
    }

    assertEquals(RetrievalMode.fromWire("graph"), None)
    intercept[IllegalArgumentException] {
      read[RuntimeQueryConstraints]("{\"retrievalMode\":\"graph\"}")
    }
  }

  test("constraints reject contradictory operations and duplicate declarations") {
    intercept[IllegalArgumentException] {
      RuntimeQueryConstraints(
        requiredOperations = Vector(QueryOperation.ShortestPath),
        forbiddenOperations = Vector(QueryOperation.ShortestPath)
      )
    }
    intercept[IllegalArgumentException] {
      RuntimeQueryConstraints(
        requiredOperations = Vector(QueryOperation.ShortestPath, QueryOperation.ShortestPath)
      )
    }
  }

  test("constraints enforce request value and retrieval bounds") {
    intercept[IllegalArgumentException] {
      RuntimeQueryConstraints(topics = Some(Vector("  ")))
    }
    intercept[IllegalArgumentException](RuntimeQueryConstraints(graphLimit = Some(0)))
    intercept[IllegalArgumentException](
      RuntimeQueryConstraints(graphLimit = Some(RuntimeQueryConstraints.MaxGraphLimit + 1))
    )
    intercept[IllegalArgumentException](RuntimeQueryConstraints(vectorLimit = Some(0)))
    intercept[IllegalArgumentException](
      RuntimeQueryConstraints(vectorLimit = Some(RuntimeQueryConstraints.MaxVectorLimit + 1))
    )
    intercept[IllegalArgumentException](RuntimeQueryConstraints(maxPathDepth = Some(0)))
    intercept[IllegalArgumentException](
      RuntimeQueryConstraints(maxPathDepth = Some(RuntimeQueryConstraints.MaxPathDepth + 1))
    )
  }
}
