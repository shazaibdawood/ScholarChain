package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import munit.FunSuite
import java.nio.file.Paths
import java.nio.file.Files
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

final class EvaluationSuite extends FunSuite {
  private val repoRoot = Iterator
    .iterate(Paths.get("").toAbsolutePath)(_.getParent)
    .takeWhile(_ != null)
    .find(p =>
      java.nio.file.Files.exists(p.resolve("build.sbt")) && java.nio.file.Files
        .exists(p.resolve("modules/core"))
    )
    .getOrElse(fail("repository root not found"))
  private val labels = Vector(
    HumanLabel(
      "p1",
      MatchEntityType.Researcher,
      "researcher:openalex:A1",
      "researcher:openalex:A2",
      "same",
      Some("same ORCID"),
      "reviewer-1",
      "gold-v1",
      "2026-10-19"
    ),
    HumanLabel(
      "p2",
      MatchEntityType.Researcher,
      "researcher:openalex:A3",
      "researcher:openalex:A4",
      "different",
      Some("different profiles"),
      "reviewer-1",
      "gold-v1",
      "2026-10-19"
    )
  )
  private val provenance = Provenance(
    SourceType.ScholarChain,
    "evaluation-fixture",
    "record",
    "snapshot",
    None,
    1,
    "run-c241111a-9085-4764-a348-bbf951506d2f",
    "fixture",
    "fixture-v1",
    Vector.empty,
    "2026-10-19T00:00:00Z"
  )
  private def decision(a: String, b: String, outcome: MatchOutcome, path: String) = MatchDecision(
    a,
    b,
    Map.empty,
    outcome,
    0.8,
    Vector(s"path:$path"),
    "fixture-v1",
    "run-c241111a-9085-4764-a348-bbf951506d2f",
    provenance
  )

  test("reversed duplicate receipts collapse and conflicting receipts fail") {
    val reversed = labels.head.copy(
      pairId = "copy",
      sourceId = labels.head.targetId,
      targetId = labels.head.sourceId
    )
    assertEquals(Evaluation.validateLabels(Vector(labels.head, reversed)).toOption.get.size, 1)
    val conflict = labels.head.copy(pairId = "conflict", label = "different")
    assert(Evaluation.validateLabels(Vector(labels.head, conflict)).isLeft)
  }

  test("machine labels cannot enter the gold set") {
    intercept[IllegalArgumentException](labels.head.copy(annotator = "machine"))
  }

  test("entity components remain disjoint across development and final") {
    val split = Evaluation.split(labels, finalFraction = 0.5)
    val development = split.development.flatMap(x => Vector(x.sourceId, x.targetId)).toSet
    val finalIds = split.finalEvaluation.flatMap(x => Vector(x.sourceId, x.targetId)).toSet
    assertEquals(development.intersect(finalIds), Set.empty[String])
  }

  test("empty binary labels expose unavailable metrics") {
    val m = Evaluation.metrics(
      labels.map(_.copy(label = "insufficient")),
      Vector.empty,
      MatchEntityType.Researcher,
      "probabilistic"
    )
    assert(m.precision.isEmpty)
    assertEquals(m.coverage, 0d)
    assert(m.undefinedReason.nonEmpty)
  }

  test("binary confusion and path zero sample are reported exactly") {
    val same = HumanLabel(
      "tp",
      MatchEntityType.Researcher,
      "researcher:openalex:A1",
      "researcher:openalex:A2",
      "same",
      None,
      "reviewer",
      "gold-v1"
    )
    val different = HumanLabel(
      "tn",
      MatchEntityType.Researcher,
      "researcher:openalex:A3",
      "researcher:openalex:A4",
      "different",
      None,
      "reviewer",
      "gold-v1"
    )
    val m = Evaluation.metrics(
      Vector(same, different),
      Vector(
        decision(same.sourceId, same.targetId, MatchOutcome.Accepted, "probabilistic"),
        decision(different.sourceId, different.targetId, MatchOutcome.Rejected, "probabilistic")
      ),
      MatchEntityType.Researcher,
      "probabilistic"
    )
    assertEquals((m.confusion.tp, m.confusion.tn, m.confusion.fp, m.confusion.fn), (1, 1, 0, 0))
    assert(
      Evaluation
        .metrics(Vector(same), Vector.empty, MatchEntityType.Researcher, "exact-identifier")
        .precision
        .isEmpty
    )
  }

  test("actual blank review export remains unevaluated") {
    val packetPath = repoRoot.resolve("datasets/phase5/review/pairs.jsonl")
    val annotationPath = repoRoot.resolve("datasets/phase5/review/annotation.csv")
    assert(java.nio.file.Files.exists(packetPath) && java.nio.file.Files.exists(annotationPath))
    val packet = GoldLabelImporter
      .loadPacket(packetPath, "1766c83502182471ec677aa99148c295e5b6b441760d832f84a283cc5d9805a7")
      .toOption
      .get
    val imported = GoldLabelImporter
      .importCsv(
        annotationPath,
        packet,
        "gold-v1",
        "1766c83502182471ec677aa99148c295e5b6b441760d832f84a283cc5d9805a7"
      )
      .toOption
      .get
    assert(!imported.finalGate.eligible)
    assertEquals(imported.labels.size, 0)
  }

  test("final gate requires both categories and two hundred complete receipts") {
    val fixture = (0 until 100).map(i =>
      HumanLabel(
        s"w$i",
        MatchEntityType.Work,
        s"work:$i",
        s"work:${i + 1000}",
        "different",
        Some("fixture rationale"),
        "fixture-reviewer",
        "fixture-v1",
        "2026-10-19"
      )
    ) ++
      (0 until 100).map(i =>
        HumanLabel(
          s"r$i",
          MatchEntityType.Researcher,
          s"researcher:$i",
          s"researcher:${i + 1000}",
          "same",
          Some("fixture rationale"),
          "fixture-reviewer",
          "fixture-v1",
          "2026-10-19"
        )
      )
    val gate = Evaluation.finalHoldoutGate(fixture.toVector)
    assert(gate.eligible)
    assertEquals(gate.reviewedCount, 200)
  }

  test("qualification manifest validates the frozen packet and reports its own hash") {
    val packetPath = repoRoot.resolve("datasets/phase5/review/pairs.jsonl")
    val packet = GoldLabelImporter
      .loadPacket(packetPath, "1766c83502182471ec677aa99148c295e5b6b441760d832f84a283cc5d9805a7")
      .toOption
      .get
    val qualificationPath =
      repoRoot.resolve("datasets/phase5/qualification/source-variant-exclusions.json")
    val qualification = GoldLabelImporter
      .loadQualification(
        qualificationPath,
        "1766c83502182471ec677aa99148c295e5b6b441760d832f84a283cc5d9805a7",
        packet
      )
      .toOption
      .get
    assertEquals(qualification.excludedPairIds.size, 1)
    assert(qualification.qualificationManifestHash.nonEmpty)
    assert(GoldLabelImporter.loadQualification(qualificationPath, "wrong", packet).isLeft)
  }

  test("real frozen packet has 360 unique rows and one diagnostic self-pair") {
    val packet = GoldLabelImporter
      .loadPacket(
        repoRoot.resolve("datasets/phase5/review/pairs.jsonl"),
        "1766c83502182471ec677aa99148c295e5b6b441760d832f84a283cc5d9805a7"
      )
      .toOption
      .get
    assertEquals(packet.size, 360)
    assertEquals(GoldLabelImporter.automaticExclusions(packet).size, 1)
  }

  test("packet loader rejects identical and reversed duplicate pairs before map conversion") {
    val one =
      "{\"pair_id\":\"p1\",\"split\":\"final_evaluation\",\"category\":\"researcher\",\"left_id\":\"researcher:openalex:A1\",\"right_id\":\"researcher:openalex:A2\"}"
    val reversed =
      "{\"pair_id\":\"p2\",\"split\":\"final_evaluation\",\"category\":\"researcher\",\"left_id\":\"researcher:openalex:A2\",\"right_id\":\"researcher:openalex:A1\"}"
    val conflicting =
      "{\"pair_id\":\"p1\",\"split\":\"final_evaluation\",\"category\":\"researcher\",\"left_id\":\"researcher:openalex:A1\",\"right_id\":\"researcher:openalex:A3\"}"
    val missingSplit = one.replace("\"split\":\"final_evaluation\",", "")
    val invalidSplit = one.replace("final_evaluation", "unknown")
    val path = Files.createTempFile("evaluation-duplicate-packet", ".jsonl")
    try {
      def assertRejected(lines: Vector[String]): Unit = {
        val bytes = (lines.mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8)
        Files.write(path, bytes)
        val hash = MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"$b%02x").mkString
        assert(GoldLabelImporter.loadPacket(path, hash).isLeft)
      }
      assertRejected(Vector(one, one))
      assertRejected(Vector(one, conflicting))
      assertRejected(Vector(one, reversed))
      assertRejected(Vector(missingSplit))
      assertRejected(Vector(invalidSplit))
    } finally Files.deleteIfExists(path)
  }

  test("automatic self-pair exclusion prevents a synthetic receipt from qualifying") {
    val self = PacketMembership(
      "self-pair",
      MatchEntityType.Researcher,
      "researcher:openalex:A1",
      "researcher:openalex:A1",
      "fixture-v1",
      "fixture-hash"
    )
    val packet = Map(self.pairId -> self)
    val csv =
      "pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at\nself-pair,final_evaluation,researcher,researcher:openalex:A1,researcher:openalex:A1,reviewed,same,fixture,reviewer,2026-10-19\n"
    val path = Files.createTempFile("evaluation-self-pair", ".csv")
    try {
      Files.writeString(path, csv, StandardCharsets.UTF_8)
      val imported = GoldLabelImporter
        .importCsv(
          path,
          packet,
          "fixture-v1",
          "fixture-hash",
          excludedPairIds = GoldLabelImporter.automaticExclusions(packet)
        )
        .toOption
        .get
      assertEquals(imported.labels.size, 0)
      assertEquals(imported.rejectedRows.size, 1)
      assert(!imported.finalGate.eligible)
    } finally Files.deleteIfExists(path)
  }

  test("development or mixed split annotations cannot enter the final gate") {
    val pair = PacketMembership(
      "final-pair",
      MatchEntityType.Researcher,
      "researcher:openalex:A1",
      "researcher:openalex:A2",
      "fixture-v1",
      "fixture-hash",
      "final_evaluation"
    )
    val packet = Map(pair.pairId -> pair)
    val csv =
      "pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at\nfinal-pair,development,researcher,researcher:openalex:A1,researcher:openalex:A2,reviewed,same,relabel attempt,reviewer,2026-10-19\n"
    val path = Files.createTempFile("evaluation-development-row", ".csv")
    try {
      Files.writeString(path, csv, StandardCharsets.UTF_8)
      val imported =
        GoldLabelImporter.importCsv(path, packet, "fixture-v1", "fixture-hash").toOption.get
      assertEquals(imported.labels.size, 0)
      assert(imported.rejectedRows.exists(_.contains("non-final-evaluation-row")))
      assertEquals(imported.rejectedRowsByCategory.getOrElse(MatchEntityType.Researcher, 0), 1)
      assert(!imported.finalGate.eligible)
    } finally Files.deleteIfExists(path)
  }

  test("packet development membership rejects both final and development relabel attempts") {
    val packet = Map(
      "dev-pair" -> PacketMembership(
        "dev-pair",
        MatchEntityType.Researcher,
        "researcher:openalex:D1",
        "researcher:openalex:D2",
        "fixture-v1",
        "fixture-hash",
        "development"
      )
    )
    val path = Files.createTempFile("evaluation-development-membership", ".csv")
    try {
      def check(split: String): Unit = {
        val csv =
          s"pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at\ndev-pair,$split,researcher,researcher:openalex:D1,researcher:openalex:D2,reviewed,same,relabel attempt,reviewer,2026-10-19\n"
        Files.writeString(path, csv, StandardCharsets.UTF_8)
        val imported =
          GoldLabelImporter.importCsv(path, packet, "fixture-v1", "fixture-hash").toOption.get
        assertEquals(imported.labels.size, 0)
        assert(!imported.finalGate.eligible)
      }
      check("final_evaluation")
      check("development")
    } finally Files.deleteIfExists(path)
  }

  test("one development row keeps a 199-row mixed fixture below the final gate") {
    val finalPairs = (0 until 199).map(i =>
      PacketMembership(
        s"final-$i",
        if (i == 0) MatchEntityType.Work else MatchEntityType.Researcher,
        s"entity:left$i",
        s"entity:right$i",
        "fixture-v1",
        "fixture-hash",
        "final_evaluation"
      )
    )
    val development = PacketMembership(
      "dev-only",
      MatchEntityType.Work,
      "entity:left-dev",
      "entity:right-dev",
      "fixture-v1",
      "fixture-hash",
      "development"
    )
    val packet = (finalPairs :+ development).map(p => p.pairId -> p).toMap
    val header =
      "pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at"
    val rows = finalPairs.map(p =>
      s"${p.pairId},final_evaluation,${p.entityType.toString.toLowerCase},${p.leftId},${p.rightId},reviewed,different,fixture rationale,reviewer,2026-10-19"
    ) :+ "dev-only,development,work,entity:left-dev,entity:right-dev,reviewed,different,fixture rationale,reviewer,2026-10-19"
    val path = Files.createTempFile("evaluation-mixed-split", ".csv")
    try {
      Files.writeString(path, (header +: rows).mkString("\n") + "\n", StandardCharsets.UTF_8)
      val imported =
        GoldLabelImporter.importCsv(path, packet, "fixture-v1", "fixture-hash").toOption.get
      assertEquals(imported.labels.size, 199)
      assert(!imported.finalGate.eligible)
    } finally Files.deleteIfExists(path)
  }

  test("FP and FN reporting retains ten examples per error type with uncertainty separate") {
    val fpLabels = (0 until 12).map(i =>
      HumanLabel(
        s"fp-$i",
        MatchEntityType.Researcher,
        s"researcher:semantic-scholar:F$i",
        s"researcher:semantic-scholar:FT$i",
        "different",
        Some("SYNTHETIC_TEST_ONLY"),
        "SYNTHETIC_TEST_ONLY",
        "synthetic-test-v1"
      )
    )
    val fnLabels = (0 until 12).map(i =>
      HumanLabel(
        s"fn-$i",
        MatchEntityType.Researcher,
        s"researcher:semantic-scholar:N$i",
        s"researcher:semantic-scholar:NT$i",
        "same",
        Some("SYNTHETIC_TEST_ONLY"),
        "SYNTHETIC_TEST_ONLY",
        "synthetic-test-v1"
      )
    )
    val labels = (fpLabels ++ fnLabels).toVector
    val ds = labels.map { l =>
      val out = if (l.label == "different") MatchOutcome.Accepted else MatchOutcome.Rejected
      decision(l.sourceId, l.targetId, out, "probabilistic")
    }
    val report = Evaluation.report(labels, ds, MatchEntityType.Researcher)
    assertEquals((report.falsePositiveCount, report.falseNegativeCount), (12, 12))
    assertEquals((report.falsePositiveExamples.size, report.falseNegativeExamples.size), (10, 10))
    assertEquals(report.uncertaintyCount, 0)
  }

  test("typed packet join keeps opaque packet IDs separate from internal decision IDs") {
    val membership = PacketMembership(
      "packet-opaque",
      MatchEntityType.Work,
      "opaque-left",
      "opaque-right",
      "v1",
      "hash"
    )
    val internal =
      decision("work:openalex:W1", "work:openalex:W2", MatchOutcome.Accepted, "probabilistic")
    val pd =
      PacketDecision("packet-opaque", "candidate-1", internal.sourceId, internal.targetId, internal)
    val joined = Evaluation.typedJoin(Vector(pd), Map(membership.pairId -> membership)).toOption.get
    assertEquals(joined.head.entityType, MatchEntityType.Work)
    assertEquals(joined.head.originalSourceId, Some("opaque-left"))
    assertEquals(joined.head.decision.sourceId, "work:openalex:W1")
  }

  test("explicit baseline sensitivity uses .90/.30 and preserves missing evidence") {
    val l = labels
    val d = Vector(
      decision(l.head.sourceId, l.head.targetId, MatchOutcome.Unresolved, "probabilistic")
        .copy(features = Map("policy_score" -> .8, "eligibility_flag" -> 0d))
    )
    val points = Evaluation.sensitivityGrid(
      Vector(l.head),
      d,
      MatchEntityType.Researcher,
      "all",
      Vector((.90, .30), (.80, .30))
    )
    assertEquals(points.head.acceptedThreshold, .90)
    assertEquals(points.head.rejectedThreshold, .30)
    assertEquals(points.head.metrics.confusion.unresolved, 1)
  }

  test("typed report retains an unreviewed conflict in full inventory accounting") {
    val reviewed =
      decision(labels.head.sourceId, labels.head.targetId, MatchOutcome.Accepted, "probabilistic")
    val unreviewed =
      decision(labels(1).sourceId, labels(1).targetId, MatchOutcome.Conflict, "conflict")
    val typed = Vector(
      TypedDecision("p1", MatchEntityType.Researcher, reviewed),
      TypedDecision("p2", MatchEntityType.Researcher, unreviewed)
    )
    val missing = labels.head.copy(
      pairId = "missing",
      sourceId = "researcher:openalex:A9",
      targetId = "researcher:openalex:A10"
    )
    val report =
      Evaluation.reportTyped(Vector(labels.head, missing), typed, MatchEntityType.Researcher)
    assertEquals(report.inventoryCount, 2)
    assertEquals(report.uniquePairs, 2)
    assertEquals(report.reviewedMatchedCount, 1)
    assertEquals(report.unreviewedInventoryCount, 1)
    assertEquals(report.inventoryByPath.getOrElse("fallback", 0), 1)
    assertEquals(report.reviewedFallbackBuckets.getOrElse("missing-prediction", 0), 1)
  }

  test("zero-error report serializes explicit v2 fields") {
    val report = Evaluation.report(Vector.empty, Vector.empty, MatchEntityType.Work)
    val json = upickle.default.write(report)
    assert(json.contains("evaluation-report-v2"))
    assert(json.contains("falsePositiveCount"))
    assert(json.contains("falseNegativeExamples"))
  }

  test("fallback is only unknown paths while known uncertainty stays path scoped") {
    val known =
      decision(labels.head.sourceId, labels.head.targetId, MatchOutcome.Unresolved, "probabilistic")
    val unknown =
      decision(labels(1).sourceId, labels(1).targetId, MatchOutcome.Unresolved, "mystery")
        .copy(reasonCodes = Vector("path:mystery", "adjudication-abstain"))
    val acceptedLabel = labels.head.copy(
      pairId = "accepted-fallback",
      sourceId = "researcher:openalex:A13",
      targetId = "researcher:openalex:A14"
    )
    val accepted =
      decision(acceptedLabel.sourceId, acceptedLabel.targetId, MatchOutcome.Accepted, "mystery")
    val missing = labels.head.copy(
      pairId = "missing-uncertainty",
      sourceId = "researcher:openalex:A11",
      targetId = "researcher:openalex:A12"
    )
    val report = Evaluation.reportTyped(
      Vector(labels.head, labels(1), missing, acceptedLabel),
      Vector(
        TypedDecision("p1", MatchEntityType.Researcher, known),
        TypedDecision("p2", MatchEntityType.Researcher, unknown),
        TypedDecision("p3", MatchEntityType.Researcher, accepted)
      ),
      MatchEntityType.Researcher
    )
    assertEquals(report.inventoryByPath.getOrElse("fallback", 0), 2)
    assertEquals(report.inventoryByPath.getOrElse("probabilistic", 0), 1)
    assertEquals(report.reviewedFallbackBuckets.getOrElse("missing-prediction", 0), 1)
    assertEquals(report.reviewedByOutcome.getOrElse("unresolved", 0), 2)
    assertEquals(report.reviewedFallbackBuckets.getOrElse("abstain", 0), 1)
    assertEquals(report.reviewedFallbackBuckets.getOrElse("unattributed", 0), 1)
  }
}
