package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import munit.FunSuite
import upickle.default.*

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

/**
  * Independent evaluation/reporting checks.  Fixtures are deliberately local,
  * synthetic and temporary; they are never a claim about the frozen packet or
  * human gold receipts.
  */
final class Phase5EvaluationReportingSuite extends FunSuite {
  private val runId = "run-c241111a-9085-4764-a348-bbf951506d2f"

  private def provenance: Provenance = Provenance(
    SourceType.ScholarChain,
    "phase5-synthetic-test-only",
    "synthetic-test-record",
    "synthetic-test-snapshot",
    None,
    1,
    runId,
    "test",
    "phase5-test-policy",
    Vector.empty,
    "2026-01-01T00:00:00Z"
  )

  private def label(i: Int, truth: String): HumanLabel = {
    val id = s"researcher:semantic-scholar:A$i"
    HumanLabel(
      s"synthetic-pair-$i",
      MatchEntityType.Researcher,
      id,
      s"researcher:semantic-scholar:B$i",
      truth,
      Some("synthetic TEST ONLY; no human receipt"),
      "synthetic-test-fixture",
      "synthetic-test-v1",
      "2026-01-01",
      "reviewed"
    )
  }

  private def decision(i: Int, outcome: MatchOutcome, confidence: Double = 0.8, reason: String = "path:probabilistic"): MatchDecision =
    MatchDecision(
      s"researcher:semantic-scholar:A$i",
      s"researcher:semantic-scholar:B$i",
      Map("synthetic_fixture" -> 1d, "eligibility_flag" -> 1d, "unresolved_flag" -> 0d, "source_context_missing" -> 0d, "policy_score" -> confidence),
      outcome,
      confidence,
      Vector(reason),
      "phase5-test-policy",
      runId,
      provenance
    )

  private def decisionFor(source: String, target: String, outcome: MatchOutcome, confidence: Double = 0.8): MatchDecision =
    MatchDecision(
      source,
      target,
      Map("synthetic_fixture" -> 1d, "eligibility_flag" -> 1d, "unresolved_flag" -> 0d, "source_context_missing" -> 0d, "policy_score" -> confidence),
      outcome,
      confidence,
      Vector("path:probabilistic"),
      "phase5-test-policy",
      runId,
      provenance
    )

  test("ten FP and ten FN remain separately observable and error order is deterministic") {
    val labels = (1 to 20).map(i => label(i, if (i <= 10) "same" else "different")).toVector
    val decisions = (1 to 20).map { i =>
      val wrong = if (i <= 10) MatchOutcome.Rejected else MatchOutcome.Accepted
      decision(i, wrong)
    }.toVector

    val report = Evaluation.report(labels, decisions, MatchEntityType.Researcher)
    assertEquals(report.falsePositiveCount, 10)
    assertEquals(report.falseNegativeCount, 10)
    assertEquals(report.falsePositiveExamples.size, 10)
    assertEquals(report.falseNegativeExamples.size, 10)
    assert(report.falsePositiveExamples.forall(e => e.truth == "different" && e.prediction == "Accepted" && e.pairId.nonEmpty && e.sourceId.nonEmpty && e.targetId.nonEmpty && e.reasonCodes.nonEmpty && e.features.nonEmpty))
    assert(report.falseNegativeExamples.forall(e => e.truth == "same" && e.prediction == "Rejected" && e.pairId.nonEmpty && e.sourceId.nonEmpty && e.targetId.nonEmpty && e.reasonCodes.nonEmpty && e.features.nonEmpty))
    assertEquals(report.errorCount, 20)
    assertEquals(Evaluation.errorRows(labels, decisions, MatchEntityType.Researcher, "all").size, 20)
    assertEquals(
      Evaluation.errorRows(labels, decisions, MatchEntityType.Researcher, "all").map(_._1.pairId),
      Evaluation.errorRows(labels.reverse, decisions.reverse, MatchEntityType.Researcher, "all").map(_._1.pairId)
    )
    val reversedOrientationLabels = labels.map(l => l.copy(sourceId = l.targetId, targetId = l.sourceId))
    val reversedOrientationDecisions = decisions.map(d => d.copy(sourceId = d.targetId, targetId = d.sourceId))
    assertEquals(
      Evaluation.errorRows(labels, decisions, MatchEntityType.Researcher, "all").map(_._1.pairId).toSet,
      Evaluation.errorRows(reversedOrientationLabels, reversedOrientationDecisions, MatchEntityType.Researcher, "all").map(_._1.pairId).toSet
    )
    assertEquals(report.falsePositiveExamples.map(_.pairId), Evaluation.report(labels.reverse, decisions.reverse, MatchEntityType.Researcher).falsePositiveExamples.map(_.pairId))
  }

  test("small, zero and uncertainty-only reports never fabricate errors") {
    val smallLabels = Vector(label(1, "same"), label(2, "different"))
    val uncertain = Vector(
      decision(1, MatchOutcome.Unresolved, reason = "path:probabilistic"),
      decision(2, MatchOutcome.Conflict, reason = "path:exact-identifier;conflict"),
      decision(3, MatchOutcome.Accepted, reason = "path:probabilistic;abstain")
    )
    val report = Evaluation.report(smallLabels, uncertain, MatchEntityType.Researcher)
    assertEquals(report.errorCount, 0)
    assertEquals(report.errorExamples, Vector.empty)
    assertEquals(report.all.confusion.unresolved, 1)
    assertEquals(report.all.confusion.conflict, 1)
    assertEquals(report.all.confusion.abstain, 0)
    assertEquals(Evaluation.report(Vector.empty, Vector.empty, MatchEntityType.Work).errorCount, 0)
    assertEquals(Evaluation.report(Vector.empty, Vector.empty, MatchEntityType.Work).all.undefinedReason, Some("no-binary-human-labels"))
  }

  test("fewer-than-ten binary errors retain every FP/FN and exclude abstaining errors") {
    val labels = Vector(
      label(1, "same"),
      label(2, "same"),
      label(3, "same"),
      label(4, "different"),
      label(5, "different"),
      label(6, "different")
    )
    val decisions = Vector(
      decision(1, MatchOutcome.Rejected),
      decision(2, MatchOutcome.Rejected),
      decision(3, MatchOutcome.Rejected),
      decision(4, MatchOutcome.Accepted),
      decision(5, MatchOutcome.Accepted),
      decision(6, MatchOutcome.Accepted, reason = "path:probabilistic;abstain")
    )
    val report = Evaluation.report(labels, decisions, MatchEntityType.Researcher)
    assertEquals(report.falsePositiveCount, 2)
    assertEquals(report.falseNegativeCount, 3)
    assertEquals(report.falsePositiveExamples.size, 2)
    assertEquals(report.falseNegativeExamples.size, 3)
    assertEquals(report.errorCount, 5)
    assert(!report.falsePositiveExamples.exists(_.pairId == "synthetic-pair-6"))
    assertEquals(report.all.confusion.abstain, 1)
  }

  test("sensitivity uses explicit acceptance/rejection pair and preserves terminal paths") {
    val labels = Vector(label(1, "same"), label(2, "different"), label(3, "same"), label(4, "different"))
    val decisions = Vector(
      decision(1, MatchOutcome.Accepted, 0.95),
      decision(2, MatchOutcome.Rejected, 0.05),
      decision(3, MatchOutcome.Rejected, 0.20),
      decision(4, MatchOutcome.Accepted, 0.95, "path:exact-identifier")
    )
    val points = Evaluation.sensitivityGrid(labels, decisions, MatchEntityType.Researcher, "all", Vector((0.90, 0.30), (0.20, 0.10)))
    assertEquals(points.map(p => (p.acceptedThreshold, p.rejectedThreshold)), Vector((0.90, 0.30), (0.20, 0.10)))
    val baseline = points.head
    assert(baseline.identicalToBaseline)
    val explicitBaseline = Evaluation.metrics(labels, decisions, MatchEntityType.Researcher, "all")
    assertEquals(baseline.metrics.confusion, explicitBaseline.confusion)
    assert(!points(1).identicalToBaseline)
    assertEquals(baseline.metrics.confusion.tp, 1)
    assertEquals(baseline.metrics.confusion.tn, 1)
    assertEquals(baseline.metrics.confusion.fn, 1)
    assertEquals(baseline.metrics.confusion.fp, 1)
    assertEquals(baseline.metrics.denominator, 4)
    assertEquals(points(1).metrics.confusion.tp, 2)
    assertEquals(points(1).metrics.confusion.fn, 0)
    assertEquals(points(1).metrics.denominator, 4)
  }

  test("sensitivity preserves fixed LLM, conflict, missing-source, abstain, exact and bibliographic outcomes") {
    val labels = Vector(
      label(1, "same"),
      label(2, "different"),
      label(3, "same"),
      label(4, "different"),
      label(5, "same"),
      label(6, "same"),
      label(7, "different")
    )
    val decisions = Vector(
      decision(1, MatchOutcome.Accepted, 0.20, "path:llm-adjudicated"),
      decision(2, MatchOutcome.Rejected, 0.99, "path:llm-adjudicated"),
      decision(3, MatchOutcome.Conflict, 1.0, "path:probabilistic"),
      decision(4, MatchOutcome.Unresolved, 0.99, "path:probabilistic;source-missing").copy(
        features = Map("eligibility_flag" -> 0d, "source_context_missing" -> 1d, "unresolved_flag" -> 1d, "policy_score" -> 0.99)
      ),
      decision(5, MatchOutcome.Unresolved, 0.99, "path:probabilistic;abstain"),
      decision(6, MatchOutcome.Accepted, 0.10, "path:exact-identifier"),
      decision(7, MatchOutcome.Rejected, 0.99, "path:deterministic-bibliographic")
    )
    val points = Evaluation.sensitivityGrid(
      labels,
      decisions,
      MatchEntityType.Researcher,
      "all",
      Vector((0.90, 0.30), (0.95, 0.05))
    )
    assertEquals(points.map(p => (p.acceptedThreshold, p.rejectedThreshold)), Vector((0.95, 0.05), (0.90, 0.30)))
    assert(points.forall(_.identicalToBaseline))
    assertEquals(points.head.metrics.confusion, points(1).metrics.confusion)
    assertEquals(points.head.metrics.confusion.tp, 2)
    assertEquals(points.head.metrics.confusion.tn, 2)
    assertEquals(points.head.metrics.confusion.conflict, 1)
    assertEquals(points.head.metrics.confusion.unresolved, 1)
    assertEquals(points.head.metrics.confusion.abstain, 1)
    assertEquals(points.head.metrics.denominator, 7)
  }

  test("category reports use typed label membership and reconcile reviewed denominators") {
    val workLabel = HumanLabel(
      "synthetic-work-1",
      MatchEntityType.Work,
      "work:openalex:W1",
      "work:openalex:W2",
      "same",
      Some("synthetic TEST ONLY"),
      "synthetic-test-fixture",
      "synthetic-test-v1",
      "2026-01-01"
    )
    val researcherLabel = label(1, "different")
    val workDecision = decision(1, MatchOutcome.Accepted).copy(
      sourceId = "work:openalex:W1",
      targetId = "work:openalex:W2"
    )
    val researcherDecision = decision(1, MatchOutcome.Rejected)
    val typed = Vector(
      TypedDecision("synthetic-work-1", MatchEntityType.Work, workDecision),
      TypedDecision("synthetic-pair-1", MatchEntityType.Researcher, researcherDecision),
      // Same endpoint strings are intentionally assigned a different typed category.
      TypedDecision("synthetic-shared-endpoints", MatchEntityType.Researcher, workDecision),
      TypedDecision("synthetic-unreviewed", MatchEntityType.Researcher, decisionFor("researcher:semantic-scholar:X1", "researcher:semantic-scholar:Y1", MatchOutcome.Unresolved))
    )
    val work = Evaluation.reportTyped(Vector(workLabel, researcherLabel), typed, MatchEntityType.Work)
    val researcher = Evaluation.reportTyped(Vector(workLabel, researcherLabel), typed, MatchEntityType.Researcher)
    assertEquals(work.all.humanReviewed, 1)
    assertEquals(work.all.denominator, 1)
    assertEquals(work.all.confusion.tp, 1)
    assertEquals(researcher.all.humanReviewed, 1)
    assertEquals(researcher.all.denominator, 1)
    assertEquals(researcher.all.confusion.tn, 1)
    assertEquals(work.inventoryCount, 1)
    assertEquals(researcher.inventoryCount, 3)
    assertEquals(researcher.unreviewedInventoryCount, 2)
    assertEquals(work.all.denominator + researcher.all.denominator, 2)
  }

  test("all-unreviewed Work inventory does not leak into empty Researcher category") {
    val typed = (1 to 20).toVector.map { i =>
      val source = s"work:scholarchain:W$i"
      val target = s"work:scholarchain:X$i"
      val outcome = if (i % 2 == 0) MatchOutcome.Conflict else MatchOutcome.Unresolved
      TypedDecision(
        s"synthetic-unreviewed-work-$i",
        MatchEntityType.Work,
        decisionFor(source, target, outcome).copy(reasonCodes = Vector("path:probabilistic"))
      )
    }
    typed.foreach(td => {
      assert(Identifiers.validMatchReference(td.decision.sourceId))
      assert(Identifiers.validMatchReference(td.decision.targetId))
    })
    val work = Evaluation.reportTyped(Vector.empty, typed, MatchEntityType.Work)
    val researcher = Evaluation.reportTyped(Vector.empty, typed, MatchEntityType.Researcher)
    assertEquals(researcher.inventoryCount, 0)
    assertEquals(researcher.uniquePairs, 0)
    assertEquals(researcher.unattributed, 0)
    assertEquals(researcher.fallbackBuckets.values.sum, 0)
    assertEquals(researcher.duplicateDecisionCount, 0)
    assertEquals(researcher.all.humanReviewed, 0)
    assertEquals(work.inventoryCount, 20)
    assertEquals(work.unreviewedInventoryCount, 20)
    assertEquals(work.inventoryByPath.values.sum, 20)
    assertEquals(work.reviewedByPath.values.sum, 0)
  }

  test("fallback buckets contain only fallback-path decisions and reconcile typed scopes") {
    val labels = Vector(label(1, "same"), label(2, "different"), label(3, "same"), label(4, "different"), label(6, "same"))
    val typed = Vector(
      TypedDecision("known-unresolved", MatchEntityType.Researcher, decision(1, MatchOutcome.Unresolved, reason = "path:probabilistic")),
      TypedDecision("known-conflict", MatchEntityType.Researcher, decision(2, MatchOutcome.Conflict, reason = "path:exact-identifier")),
      TypedDecision("known-abstain", MatchEntityType.Researcher, decision(3, MatchOutcome.Unresolved).copy(reasonCodes = Vector("path:probabilistic", "abstain"))),
      TypedDecision("unknown-accepted", MatchEntityType.Researcher, decisionFor("researcher:semantic-scholar:A4", "researcher:semantic-scholar:B4", MatchOutcome.Accepted).copy(reasonCodes = Vector("path:unrecognized"))),
      TypedDecision("unknown-unresolved", MatchEntityType.Researcher, decisionFor("researcher:semantic-scholar:A5", "researcher:semantic-scholar:B5", MatchOutcome.Unresolved).copy(reasonCodes = Vector("path:unrecognized")))
    )
    val report = Evaluation.reportTyped(labels, typed, MatchEntityType.Researcher)
    assertEquals(report.inventoryByPath.values.sum, 5)
    assertEquals(report.inventoryByPath.getOrElse("fallback", 0), 2)
    assertEquals(report.fallbackBuckets.values.sum, 2)
    assertEquals(report.reviewedByPath.values.sum, 5)
    assertEquals(report.unreviewedByPath.values.sum, 1)
    assertEquals(report.reviewedFallbackBuckets.values.sum, 2)
    assertEquals(report.fallbackBuckets.getOrElse("unresolved", 0), 1)
    assertEquals(report.fallbackBuckets.getOrElse("conflict", 0), 0)
  }

  test("typedJoin maps by packet pair ID and preserves opaque internal observation IDs") {
    val packet = Map(
      "packet-work" -> PacketMembership("packet-work", MatchEntityType.Work, "work:scholarchain:opaque-W1", "work:scholarchain:opaque-W2", "synthetic-test-only-v1", "synthetic-hash"),
      "packet-researcher" -> PacketMembership("packet-researcher", MatchEntityType.Researcher, "researcher:semantic-scholar:opaque-R1", "researcher:semantic-scholar:opaque-R2", "synthetic-test-only-v1", "synthetic-hash")
    )
    val decisions = Vector(
      PacketDecision("packet-work", "internal-candidate-W", "work:openalex:W1", "work:openalex:W2", decisionFor("work:openalex:W1", "work:openalex:W2", MatchOutcome.Accepted)),
      PacketDecision("packet-researcher", "internal-candidate-R", "researcher:semantic-scholar:A10", "researcher:semantic-scholar:B10", decisionFor("researcher:semantic-scholar:A10", "researcher:semantic-scholar:B10", MatchOutcome.Rejected))
    )
    val joined = Evaluation.typedJoin(decisions, packet).toOption.get
    assertEquals(joined.map(_.pairId), Vector("packet-work", "packet-researcher"))
    assertEquals(joined.map(_.entityType), Vector(MatchEntityType.Work, MatchEntityType.Researcher))
    assertEquals(joined.head.decision.sourceId, "work:openalex:W1")
  }

  test("typed report exposes canonical duplicates, conflicts and fallback uncertainty") {
    val labels = Vector(label(1, "same"), label(2, "different"), label(3, "same"), label(4, "insufficient"))
    val duplicate = TypedDecision("p1", MatchEntityType.Researcher, decision(1, MatchOutcome.Accepted))
    val conflicting = Vector(
      TypedDecision("p2-a", MatchEntityType.Researcher, decision(2, MatchOutcome.Accepted)),
      TypedDecision("p2-b", MatchEntityType.Researcher, decision(2, MatchOutcome.Rejected)),
      TypedDecision("p3", MatchEntityType.Researcher, decision(3, MatchOutcome.Unresolved, reason = "path:probabilistic")),
      TypedDecision("p4", MatchEntityType.Researcher, decisionFor("researcher:semantic-scholar:A4", "researcher:semantic-scholar:B4", MatchOutcome.Accepted).copy(reasonCodes = Vector("abstain"))),
      duplicate,
      duplicate
    )
    intercept[IllegalArgumentException] {
      Evaluation.reportTyped(labels, conflicting, MatchEntityType.Researcher)
    }
    val report = Evaluation.reportTyped(
      labels,
      conflicting.filterNot(_.pairId == "p2-b"),
      MatchEntityType.Researcher
    )
    assertEquals(report.duplicateDecisionCount, 1)
    assert(!report.fallbackBuckets.keySet.contains("unresolved"))
    assert(report.fallbackBuckets.keySet.contains("abstain"))
    assertEquals(report.uncertaintyCount, 2)
  }

  test("missing reviewed prediction stays in reviewed denominator and has a distinct path bucket") {
    val labels = Vector(
      label(1, "same"),
      label(1, "same"), // duplicate receipt must canonicalize once
      label(2, "different"),
      label(3, "insufficient"),
      label(4, "same") // no prediction: reviewed missing-prediction row
    )
    val typed = Vector(
      TypedDecision("synthetic-pair-1", MatchEntityType.Researcher, decision(1, MatchOutcome.Accepted)),
      TypedDecision("synthetic-pair-2", MatchEntityType.Researcher, decision(2, MatchOutcome.Conflict, reason = "path:unknown")),
      TypedDecision("synthetic-pair-3", MatchEntityType.Researcher, decision(3, MatchOutcome.Accepted, reason = "path:unknown"))
    )
    val report = Evaluation.reportTyped(labels, typed, MatchEntityType.Researcher)
    assertEquals(report.all.humanReviewed, 4)
    assertEquals(report.all.denominator, 3)
    assertEquals(report.inventoryCount, 3)
    assertEquals(report.reviewedMatchedCount, 3)
    assertEquals(report.missingReviewedPredictionCount, 1)
    assertEquals(report.unreviewedInventoryCount, 0)
    assertEquals(report.falsePositiveCount, 0)
    assertEquals(report.falseNegativeCount, 0)
    assertEquals(report.reviewedByPath.values.sum, 4)
    assertEquals(report.reviewedByPath.getOrElse("missing-prediction", 0), 1)
    assertEquals(report.inventoryByPath.values.sum, 3)
    assertEquals(report.unreviewedByPath.values.sum, 0)
    assert(report.reviewedFallbackBuckets.contains("missing-prediction"))
  }

  test("actual GoldEvaluationCli serialization keeps blank packet metrics unavailable") {
    val dir = Files.createTempDirectory("phase5-synthetic-cli-test-only-")
    try {
      val packet = dir.resolve("packet.jsonl")
      val annotations = dir.resolve("annotations.csv")
      val decisions = dir.resolve("decisions.jsonl")
      val output = dir.resolve("evaluation-summary.json")
      val packetText = """{"pair_id":"synthetic-pair-1","split":"final_evaluation","category":"researcher","left_id":"external-record-researcher-L1","right_id":"external-record-researcher-R1"}""" + "\n"
      Files.writeString(packet, packetText, StandardCharsets.UTF_8)
      Files.writeString(
        annotations,
        "pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at\n",
        StandardCharsets.UTF_8
      )
      val pd = PacketDecision("synthetic-pair-1", "synthetic-candidate-1", "researcher:semantic-scholar:A1", "researcher:semantic-scholar:B1", decision(1, MatchOutcome.Accepted))
      Files.writeString(decisions, write(pd) + "\n", StandardCharsets.UTF_8)
      val hash = java.security.MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(packet)).map(b => f"$b%02x").mkString
      intercept[IllegalStateException] {
        GoldEvaluationCli.main(Array(
          "--packet", packet.toString,
          "--annotations", annotations.toString,
          "--decisions", decisions.toString,
          "--packet-version", "synthetic-test-only-v1",
          "--manifest-hash", hash,
          "--output", output.toString
        ))
      }
      val summary = ujson.read(Files.readString(output, StandardCharsets.UTF_8)).obj
      assert(!summary("eligible").bool)
      assertEquals(summary("reviewedCount").num.toInt, 0)
      assertEquals(summary("metricsByCategory").obj.value.size, 0)
      assertEquals(summary("sensitivityByCategory").obj.value.size, 0)
      assertEquals(summary("decisionCount").num.toInt, 1)
    } finally {
      val paths = Files.walk(dir).iterator().asScala.toVector.sortBy(_.toString.length).reverse
      paths.foreach(path => Files.deleteIfExists(path))
    }
  }

  test("actual GoldEvaluationCli exports a complete synthetic-only typed report") {
    val dir = Files.createTempDirectory("phase5-SYNTHETIC_TEST_ONLY-cli-")
    try {
      val packet = dir.resolve("packet.jsonl")
      val annotations = dir.resolve("annotations.csv")
      val decisions = dir.resolve("decisions.jsonl")
      val output = dir.resolve("evaluation-summary.json")
      val packetRows = new StringBuilder
      val annotationRows = new StringBuilder("pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at\n")
      val decisionRows = new StringBuilder
      (1 to 200).foreach { i =>
        val work = i <= 100
        val category = if (work) "work" else "researcher"
        val prefix = if (work) "work" else "researcher"
        val leftExternal = s"$prefix:scholarchain:opaque-L$i"
        val rightExternal = s"$prefix:scholarchain:opaque-R$i"
        val internalNamespace = if (work) "work:scholarchain" else "researcher:semantic-scholar"
        val leftInternal = s"$internalNamespace:InternalL$i"
        val rightInternal = s"$internalNamespace:InternalR$i"
        val pairId = s"synthetic-gold-pair-$i"
        packetRows.append(s"{\"pair_id\":\"$pairId\",\"split\":\"final_evaluation\",\"category\":\"$category\",\"left_id\":\"$leftExternal\",\"right_id\":\"$rightExternal\"}\n")
        val same = if (i <= 20) i <= 10 else i % 2 == 0
        annotationRows.append(s"$pairId,final_evaluation,$category,$leftExternal,$rightExternal,reviewed,${if (same) "same entity" else "different entity"},synthetic TEST ONLY receipt,synthetic-reviewer,2026-01-01\n")
        val outcome = if (i <= 20) {
          if (i <= 10) MatchOutcome.Rejected else MatchOutcome.Accepted
        } else if (same) MatchOutcome.Accepted else MatchOutcome.Rejected
        assert(Identifiers.validMatchReference(leftInternal), leftInternal)
        assert(Identifiers.validMatchReference(rightInternal), rightInternal)
        val confidence = if (outcome == MatchOutcome.Accepted) 0.95 else 0.20
        val pd = PacketDecision(pairId, s"internal-candidate-$i", leftInternal, rightInternal, decisionFor(leftInternal, rightInternal, outcome, confidence))
        decisionRows.append(write(pd)).append('\n')
      }
      Files.writeString(packet, packetRows.result(), StandardCharsets.UTF_8)
      Files.writeString(annotations, annotationRows.result(), StandardCharsets.UTF_8)
      Files.writeString(decisions, decisionRows.result(), StandardCharsets.UTF_8)
      val hash = java.security.MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(packet)).map(b => f"$b%02x").mkString
      GoldEvaluationCli.main(Array(
        "--packet", packet.toString,
        "--annotations", annotations.toString,
        "--decisions", decisions.toString,
        "--packet-version", "synthetic-test-only-v1",
        "--manifest-hash", hash,
        "--output", output.toString
      ))
      val summary = ujson.read(Files.readString(output, StandardCharsets.UTF_8)).obj
      assert(summary("eligible").bool)
      assertEquals(summary("reviewedCount").num.toInt, 200)
      assertEquals(summary("workCount").num.toInt, 100)
      assertEquals(summary("researcherCount").num.toInt, 100)
      assertEquals(summary("sensitivityGrid").arr.map(x => (x("acceptedThreshold").num, x("rejectedThreshold").num)).toVector, Vector((0.90, 0.30), (0.85, 0.30), (0.80, 0.30), (0.70, 0.30), (0.60, 0.30)))
      val metrics = summary("metricsByCategory").obj
      assertEquals(metrics.value.keySet, Set("work", "researcher"))
      assertEquals(metrics("work")("falsePositiveCount").num.toInt, 10)
      assertEquals(metrics("work")("falseNegativeCount").num.toInt, 10)
      assertEquals(metrics("work")("falsePositiveExamples").arr.size, 10)
      assertEquals(metrics("work")("falseNegativeExamples").arr.size, 10)
      assertEquals(metrics("researcher")("inventoryCount").num.toInt, 100)
      assertEquals(metrics("researcher")("reviewedSubsetCount").num.toInt, 100)
      assertEquals(metrics("researcher")("falsePositiveCount").num.toInt, 0)
      assertEquals(metrics("researcher")("falseNegativeCount").num.toInt, 0)
      assertEquals(metrics("researcher")("falsePositiveExamples").arr.size, 0)
      assertEquals(metrics("researcher")("falseNegativeExamples").arr.size, 0)
      assert(!metrics("researcher").obj.contains("conflictingDecisionCount"))
      assertEquals(metrics("work")("schemaVersion").str, "evaluation-report-v2")
      assertEquals(metrics("researcher")("schemaVersion").str, "evaluation-report-v2")
      assert(summary("sensitivityByCategory")("work").arr.head("identicalToBaseline").bool)
      assert(summary("sensitivityByCategory")("researcher").arr.head("identicalToBaseline").bool)
      println("SYNTHETIC_CLI_EXPORT_TEST_ONLY:" + Files.readString(output, StandardCharsets.UTF_8))
    } finally {
      val paths = Files.walk(dir).iterator().asScala.toVector.sortBy(_.toString.length).reverse
      paths.foreach(path => Files.deleteIfExists(path))
    }
  }
}

