package edu.uic.scholarchain.hadoop
import munit.FunSuite
import edu.uic.scholarchain.core.Identifiers
import java.nio.file.Files

final class Phase4ContractsSuite extends FunSuite {
  test("candidate features are deterministic for Unicode and missing values") {
    assertEquals(CandidateFeatures.titleSimilarity("Ética systems", "ética systems"), 1.0)
    assertEquals(CandidateFeatures.nameSimilarity("Ada Lovelace", "ada lovelace"), 1.0)
    assertEquals(CandidateFeatures.titleSimilarity("", ""), 0.0)
  }
  test("team expansion retains empty and bounded teams") {
    val p = edu.uic.scholarchain.core.Provenance(
      edu.uic.scholarchain.core.SourceType.Dblp,
      "test",
      "r",
      "s",
      None,
      1,
      Identifiers.run(),
      "test",
      "p",
      Vector.empty,
      "2026-01-01T00:00:00Z"
    )
    val w = edu.uic.scholarchain.core.WorkRecord(
      Identifiers.work("dblp", "x"),
      edu.uic.scholarchain.core.SourceType.Dblp,
      "x",
      "Title",
      "title",
      Some(2024),
      None,
      None,
      None,
      Vector.empty,
      None,
      p
    )
    assertEquals(PublicationTeamExpander.expand(w, 10).team.authorCount, 0)
  }
  test("team pairs are lazy, complete, and warning threshold does not truncate") {
    val p = edu.uic.scholarchain.core.Provenance(
      edu.uic.scholarchain.core.SourceType.Dblp,
      "test",
      "r",
      "s",
      None,
      1,
      Identifiers.run(),
      "test",
      "p",
      Vector.empty,
      "2026-01-01T00:00:00Z"
    )
    val authors = (0 until 4).toVector.map { i =>
      edu.uic.scholarchain.core.AuthorMention(
        s"mention:${Identifiers.sha256(Seq("dblp", i.toString))}",
        s"Author $i",
        i,
        Map.empty,
        p
      )
    }
    val w = edu.uic.scholarchain.core.WorkRecord(
      Identifiers.work("dblp", "pairs"),
      edu.uic.scholarchain.core.SourceType.Dblp,
      "pairs",
      "Pairs",
      "pairs",
      Some(2024),
      None,
      None,
      None,
      authors,
      None,
      p
    )
    val e = PublicationTeamExpander.expand(w, 2)
    assertEquals(e.pairCount, 6L)
    assertEquals(e.excludedPairs, 0L)
    assertEquals(e.pairs.iterator.take(2).size, 2)
    assertEquals(e.pairs.size, 6)
  }
  test("candidate retention is permutation independent and records duplicate conflicts") {
    val p = edu.uic.scholarchain.core.Provenance(
      edu.uic.scholarchain.core.SourceType.Dblp,
      "test",
      "r",
      "s",
      None,
      1,
      Identifiers.run(),
      "test",
      "p",
      Vector.empty,
      "2026-01-01T00:00:00Z"
    )
    val w = edu.uic.scholarchain.core.WorkRecord(
      Identifiers.work("dblp", "same"),
      edu.uic.scholarchain.core.SourceType.Dblp,
      "same",
      "Alpha",
      "alpha",
      Some(2024),
      None,
      None,
      None,
      Vector.empty,
      None,
      p
    )
    val a = JsonLine.encode(BlockEntity(Some(w), Vector.empty, None, "work", p))
    val b =
      JsonLine.encode(BlockEntity(Some(w.copy(title = "Beta")), Vector.empty, None, "work", p))
    val first = CandidateReducerLogic.retain(Vector(a, b, a), 10, 10).head
    val second = CandidateReducerLogic.retain(Vector(a, b, a).reverse, 10, 10).head
    assertEquals(first.entity, second.entity)
    assertEquals(first.observationCount, 3L)
    assertEquals(first.duplicateCount, 1L)
    assert(first.evidence.exists(_.startsWith("conflict:")))
    assert(first.evidence.exists(_.startsWith("duplicate-count:")))
    val singleton = CandidateConstruction.retain(Vector(a, a), 10, 10).head
    assertEquals(singleton.conflictFingerprints, Vector.empty)
    assertEquals(singleton.duplicateCount, 1L)
    val p2 = p.copy(runId = Identifiers.run())
    val c2 =
      JsonLine.encode(BlockEntity(Some(w.copy(provenance = p2)), Vector.empty, None, "work", p2))
    val stableA = CandidateConstruction.retain(Vector(a, b), 10, 10).head
    val stableB = CandidateConstruction.retain(Vector(c2, b), 10, 10).head
    assertEquals(stableA.conflictFingerprints, stableB.conflictFingerprints)
    assertEquals(stableA.variantRefs, stableB.variantRefs)
    val permA = CandidateConstruction.retain(Vector(a, c2, a), 10, 10).head
    val permB = CandidateConstruction.retain(Vector(a, a, c2).reverse, 10, 10).head
    assertEquals(permA.entity, permB.entity)
    assertEquals(permA.variantReports, permB.variantReports)
    assertEquals(permA.observationCount, 3L)
    assertEquals(permA.duplicateCount, 1L)
  }
  test("external reject reason codes classify counters exactly once") {
    assertEquals(Phase4Counters.classifyReject("missing-identifier-v1"), Phase4Counters.MissingKey)
    assertEquals(Phase4Counters.classifyReject("schema-failure-v1"), Phase4Counters.SchemaFailure)
    assertEquals(
      Phase4Counters.classifyReject("unsupported-source-v1"),
      Phase4Counters.SchemaFailure
    )
  }
  test("blocking keys collapse control and Unicode whitespace") {
    val p = edu.uic.scholarchain.core.Provenance(
      edu.uic.scholarchain.core.SourceType.Dblp,
      "test",
      "r",
      "s",
      None,
      1,
      Identifiers.run(),
      "test",
      "p",
      Vector.empty,
      "2026-01-01T00:00:00Z"
    )
    val a = edu.uic.scholarchain.core.AuthorMention(
      s"mention:${Identifiers.sha256(Seq("dblp", "a"))}",
      "Ada\tLovelace",
      0,
      Map.empty,
      p
    )
    val w = edu.uic.scholarchain.core.WorkRecord(
      Identifiers.work("dblp", "x"),
      edu.uic.scholarchain.core.SourceType.Dblp,
      "x",
      "Title\nwith\tspace",
      "title\nwith\tspace",
      Some(2024),
      None,
      None,
      None,
      Vector(a),
      None,
      p
    )
    val keys = BlockingKeyBuilder.keys(w)
    assert(keys.forall(k => k.forall(ch => ch != '\n' && ch != '\r' && ch != '\t')))
    assertEquals(
      BlockingKeyBuilder.keys(w),
      BlockingKeyBuilder.keys(
        w.copy(title = "Title with space", normalizedTitle = "title with space")
      )
    )
  }
}
