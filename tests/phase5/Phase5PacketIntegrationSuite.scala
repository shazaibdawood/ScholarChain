package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.security.MessageDigest
import upickle.default.*

/** Frozen packet and bounded-case integration checks. */
final class Phase5PacketIntegrationSuite extends FunSuite {
  private val runId = "run-c241111a-9085-4764-a348-bbf951506d2f"
  private val pairMap = Paths.get("datasets/phase5/review/resolver-input/pair-source-map.jsonl")
  private val cases = Paths.get("datasets/phase5/adjudication-cases/cases.jsonl")

  private def sha256(path: Path): String =
    MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)).map(b => f"${b & 0xff}%02x").mkString

  test("frozen resolver packet is intact, typed, and integrates through Resolver") {
    assertEquals(sha256(pairMap), "a12a7c4649961c6fa5b9b68d3b494e7da245c1706ee10f6c95c1ad4474e3024b")
    val raw = Files.readAllLines(pairMap, StandardCharsets.UTF_8).asScala.toVector
    assertEquals(raw.size, 360)
    assert(raw.forall(line => ujson.read(line).obj.get("human_fields_excluded").exists(_.bool)))
    for (key <- Vector("human_decision", "human_label", "human_choice", "human_rationale", "annotation", "status"))
      assert(raw.forall(!_.toLowerCase(java.util.Locale.ROOT).contains(s"\"$key\"")))

    val loaded = PairSourceMap.load(pairMap, runId)
    assert(loaded.isRight, loaded.left.toOption.getOrElse("pair source map failed to load"))
    val packet = loaded.toOption.get
    assertEquals(packet.records.size, 360)
    assertEquals(packet.records.count(_.category == MatchEntityType.Work), 120)
    assertEquals(packet.records.count(_.category == MatchEntityType.Researcher), 240)
    assertEquals(packet.records.map(_.candidate.candidateId).distinct.size, 360, "typed outer IDs must prevent candidate collisions")
    assert(packet.records.forall(r => r.candidate.sourceRef != r.candidate.targetRef))
    assert(packet.records.forall(r => Identifiers.validMatchReference(r.candidate.sourceRef) && Identifiers.validMatchReference(r.candidate.targetRef)))
    assert(packet.records.forall(_.candidate.provenance.runId == runId))
    assert(packet.context.mentions.nonEmpty)

    val result = Phase5Resolver.resolve(packet.records.map(_.candidate), ResolutionContext(runId = runId, sourceContext = Some(packet.context)))
    val decisions = result.accepted ++ result.rejected ++ result.unresolved ++ result.conflicts
    assertEquals(result.retainedCandidates.size, 360)
    assertEquals(decisions.size, 360)
  }

  test("bounded adjudication cases preserve nonnull typed IDs and source evidence") {
    assertEquals(sha256(cases), "1b772995bd983aae4d939988dc0246afcfc05d1134fd4859572fea4599fa4ab2")
    val rows = Files.readAllLines(cases, StandardCharsets.UTF_8).asScala.toVector.map(_.trim).filter(_.nonEmpty).map(line => ujson.read(line).obj)
    assertEquals(rows.size, 3)
    assert(rows.forall(row => row("category").str == "researcher"))
    assert(rows.forall(row => row("human_fields_excluded").bool))
    val typedIds = rows.flatMap(row => Vector(row("left")("typed_source_id").str, row("right")("typed_source_id").str))
    assertEquals(typedIds.size, 6)
    assertEquals(typedIds.distinct.size, 6)
    assert(rows.forall(row => row("left")("source_evidence").obj.nonEmpty && row("right")("source_evidence").obj.nonEmpty))
    val loaded = PairSourceMap.load(cases, runId)
    assert(loaded.isRight, loaded.left.toOption.getOrElse("adjudication cases failed to load"))
    val packet = loaded.toOption.get
    assertEquals(packet.records.size, 3)
    assert(packet.records.forall(r => r.category == MatchEntityType.Researcher && r.candidate.sourceRef != r.candidate.targetRef))
    assert(packet.records.forall(r => Identifiers.validMentionId(r.candidate.sourceRef) && Identifiers.validMentionId(r.candidate.targetRef)))
    assert(packet.context.mentions.size >= 6)
    val computed = packet.records.map { record =>
      val features = FeatureEngineering.fromContext(record.candidate, packet.context)
      (features, record.candidate, packet.context)
    }
    assert(computed.exists { case (features, _, _) => features.values.getOrElse("coauthorJaccard", 0d) > 0d }, "at least one frozen case must retain typed coauthor evidence")
    val eligible = computed.count { case (features, _, _) => Adjudication.eligible(features, ResolutionPolicy()) }
    assert(eligible >= 1, s"expected at least one actual computed case in the adjudication band, eligible=$eligible")
    assert(computed.forall { case (features, _, _) => features.values.getOrElse("policy_score", 0d).isFinite })
    val result = Phase5Resolver.resolve(packet.records.map(_.candidate), ResolutionContext(runId = runId, sourceContext = Some(packet.context)))
    assertEquals(result.retainedCandidates.size, 3)
    assertEquals((result.accepted ++ result.rejected ++ result.unresolved ++ result.conflicts).size, 3)
  }
}
