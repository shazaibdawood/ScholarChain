package edu.uic.scholarchain.phase6

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.entityresolution.CliResolutionOutput
import edu.uic.scholarchain.spark.Phase6Schemas
import munit.FunSuite
import upickle.default.read

import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters.*

/**
  * Cross-module Phase 4/5 -> Phase 6 boundary checks.
  *
  * These tests deliberately decode with the production core/entity-resolution
  * codecs. They do not treat JSON shape validation as codec validation and do
  * not depend on the evolving Spark helper API.
  */
class Phase6NativeContractSuite extends FunSuite {
  private val repo = Paths.get(System.getProperty("user.dir")).toAbsolutePath.normalize
  private val syntheticRoot = repo.resolve("datasets/phase6/synthetic/graph-export/schema_version=1")

  private def lines(kind: String): Vector[String] = {
    val dir = syntheticRoot.resolve(s"kind=$kind")
    assert(Files.isDirectory(dir), s"missing native fixture relation: $dir")
    Files.list(dir).iterator().asScala.toVector
      .filter(p => p.getFileName.toString.endsWith(".jsonl"))
      .sortBy(_.toString)
      .flatMap(p => Files.readAllLines(p).asScala.toVector.filter(_.trim.nonEmpty))
  }

  test("synthetic graph-export records decode through the core codecs") {
    val mentions = lines("author-mention").map(read[AuthorMention](_))
    val authorships = lines("author-paper").map(read[AuthorPaper](_))
    val works = lines("work").map(read[WorkRecord](_))
    val pairs = lines("pair-candidate").map(read[CoauthorMentionPair](_))

    assertEquals(mentions.size, 6)
    assertEquals(authorships.size, 16)
    assertEquals(works.size, 8)
    assertEquals(pairs.size, 7)
    assert(authorships.exists(_.year.isEmpty), "missing-year lineage must be retained")
    assert(authorships.exists(_.provenance.sourceRecordId == "synthetic:w1-duplicate"), "duplicate observation must remain visible")
    val expectedPairs = authorships
      .groupBy(_.workId)
      .toVector
      .flatMap { case (workId, rows) =>
        rows.map(_.mentionId).distinct.sorted.combinations(2).map(pair => (pair(0), pair(1), workId))
      }
      .toSet
    val actualPairs = pairs.map(p => (p.mentionA, p.mentionB, p.workId)).toSet
    assertEquals(actualPairs, expectedPairs, "pair candidates must cover each deduplicated author-paper pair exactly once")
  }

  test("synthetic resolver decisions decode as an ordinary CliResolutionOutput") {
    val output = read[CliResolutionOutput](Files.readString(repo.resolve("datasets/phase6/synthetic/decisions.json")))
    assertEquals(output.accepted.size, 2)
    assertEquals(output.rejected.size, 1)
    assertEquals(output.unresolved.size, 1)
    assertEquals(output.conflicts.size, 1)
    assert(output.accepted.forall(_.decision == MatchOutcome.Accepted))
    assert(output.rejected.forall(_.decision == MatchOutcome.Rejected))
    assert(output.unresolved.forall(_.decision == MatchOutcome.Unresolved))
    assert(output.conflicts.forall(_.decision == MatchOutcome.Conflict))
    assert(output.accepted.forall(_.provenance.parentIds.forall(_.nonEmpty)))
    assert(output.accepted.forall(d => Identifiers.validResearcherId(d.targetId)))
    assert(output.accepted.forall(d => d.features.nonEmpty && d.reasonCodes.nonEmpty && d.provenance.sourceRecordId.nonEmpty))
  }

  test("native observation contract retains native work lineage and malformed records fail visibly") {
    assert(Phase6Schemas.authorshipObservation.contains("native_work_id"), "native work identity must remain in observation output")
    assert(Phase6Schemas.authorshipObservation.contains("provenance_ref"), "observation provenance must remain in output")
    intercept[Throwable] {
      read[AuthorMention]("{\"schemaVersion\":1,\"mentionId\":\"not-a-valid-record\"}")
    }
  }

  test("real source resolver output decodes and preserves unresolved coverage") {
    val archived = repo.resolve("docs/agent-runs/phase-06/continuation-native-20261020/source-resolution/source-decisions.json")
    val output = read[CliResolutionOutput](Files.readString(archived))
    assertEquals(output.accepted.size, 0, "source run currently has no accepted links; fallback identities must remain in scope")
    assertEquals(output.retainedCandidates.size, 46)
    assertEquals(output.originalCandidates.size, 60)
    assertEquals(output.rejected.size + output.unresolved.size + output.conflicts.size, 46)
    assert(output.rejected.forall(_.decision == MatchOutcome.Rejected))
    assert(output.unresolved.forall(_.decision == MatchOutcome.Unresolved))
    assert(output.conflicts.forall(_.decision == MatchOutcome.Conflict))
    assert(output.runId.startsWith("run-"))
  }

  test("core contracts reject identity-induced self pairs") {
    val provenance = Provenance(
      SourceType.ScholarChain,
      "phase6-test",
      "phase6:self-loop",
      "phase6-test-v1",
      None,
      Schema.Current,
      "run-00000000-0000-4000-8000-000000000001",
      "test",
      "phase6-test-v1",
      Vector.empty,
      "2026-10-20T00:00:00Z"
    )
    intercept[IllegalArgumentException] {
      CoauthorPairCandidate(
        "researcher:synthetic:r-a",
        "researcher:synthetic:r-a",
        "work:synthetic:w1",
        Some(2020),
        provenance
      )
    }
  }
}
