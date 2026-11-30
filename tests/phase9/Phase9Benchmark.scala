package edu.uic.scholarchain.rag

import java.nio.file.{Files, Path, StandardOpenOption}
import java.time.Instant
import edu.uic.scholarchain.storage.Hashing
import ujson.*

/** Frozen-question runtime benchmark. Scripted plans provide protocol inputs, not language-quality
  * evidence; outcomes, deterministic facts, verification, audit persistence and latency are measured.
  */
object Phase9Benchmark {
  def main(args: Array[String]): Unit = {
    val path = args.headOption.map(Path.of(_)).getOrElse(Path.of("tests/phase9/fixtures/benchmark-v4.json"))
    val fixtureBytes = Files.readAllBytes(path)
    val manifest = ujson.read(new String(fixtureBytes, java.nio.charset.StandardCharsets.UTF_8))
    val version = manifest("benchmarkVersion").str
    require(Set("phase9-benchmark-v2", "phase9-benchmark-v3", "phase9-benchmark-v4")(version))
    require(manifest("humanQualityStatus").str == "PENDING_HUMAN_REVIEW")
    val cases = manifest("cases").arr.toVector
    require(cases.size >= 30, s"benchmark needs at least 30 frozen cases, got ${cases.size}")
    require(cases.map(_("id").str).distinct.size == cases.size, "duplicate benchmark case id")
    require(cases.forall(c => c("question").str.trim.nonEmpty && c("operations").arr.nonEmpty &&
      c("outcome").str.nonEmpty && c.obj.contains("scriptedPlan")))
    val freezeNumber = version match {
      case "phase9-benchmark-v2" => "02"
      case "phase9-benchmark-v3" => "03"
      case "phase9-benchmark-v4" => "04"
      case other => throw new IllegalArgumentException(s"unsupported benchmark version: $other")
    }
    val freezePath = Path.of(s"docs/agent-runs/phase-09/local-20261116/benchmark-freeze-$freezeNumber.json")
    require(Files.isRegularFile(freezePath), s"$version must be frozen before scoring")
    val freeze = ujson.read(Files.readString(freezePath))
    require(freeze("path").str.replace('\\', '/') == path.toString.replace('\\', '/'))
    require(freeze("bytes").num.toLong == fixtureBytes.length.toLong && freeze("sha256").str == Hashing.sha256(fixtureBytes),
      "frozen benchmark bytes or hash changed; create a new version and preserve prior runs")
    require(!freeze.obj.get("scoringStarted").contains(Bool(true)), "freeze record must be prepared before first score")
    val actual = Phase9IntegrationSuite.runFrozenBenchmark(path)
    val realProducerIdentity = scala.util.Try(Phase9IntegrationSuite.realProducerIdentitySummary()).getOrElse(
      Obj("status" -> "UNAVAILABLE_LOCAL_PHASE6_FIXTURE_OR_SOURCE_PROOF", "humanFollowupRequired" -> true))
    require(actual.size == cases.size, "runtime benchmark did not emit one record per frozen question")
    val expectedMatches = actual.count(_("outcomeMatchesExpectedDisposition").bool)
    val plannedOpsKnown = actual.count(_("plannedOpsKnown").bool)
    val operationMatches = actual.count(r => r("plannedOpsKnown").bool && r("operationOracleMatch").bool)
    val metricDenominator = actual.count(r => r("expectedMetricFacts").arr.nonEmpty || r("observedEvidenceTypes").arr.exists(_.str == "Metric"))
    val metricMatches = actual.count(r => (r("expectedMetricFacts").arr.nonEmpty || r("observedEvidenceTypes").arr.exists(_.str == "Metric")) && r("metricOracleMatch").bool)
    val pathDenominator = actual.count(r => r("expectedPathFacts").arr.nonEmpty || r("observedEvidenceTypes").arr.exists(_.str == "GraphPath"))
    val pathMatches = actual.count(r => (r("expectedPathFacts").arr.nonEmpty || r("observedEvidenceTypes").arr.exists(_.str == "GraphPath")) && r("pathOracleMatch").bool)
    val evidenceMatches = actual.count(_("evidenceTypesMatch").bool)
    val communityMatches = actual.count(_("communityOracleMatch").bool)
    val componentMatches = actual.count(_("componentOracleMatch").bool)
    val claimDenominator = actual.map(_("claimCount").num.toInt).sum
    val verifiedClaims = actual.map(_("claimVerificationStatuses").arr.count(_.str == "Verified")).sum
    val canonicalClaimCases = actual.count(_("canonicalClaimsMatch").bool)
    val isV3 = version.endsWith("v3") || version.endsWith("v4")
    def v3Count(flag: String): Int = if (isV3) actual.count(_(flag).bool) else 0
    def v3Match(evaluated: String, matched: String): Int = if (isV3)
      actual.count(row => row(evaluated).bool && row(matched).bool) else 0
    val v3CapabilityAvailable = v3Count("capabilityAvailable")
    val v3CompleteTargets = if (isV3) actual.count(row => row("requestFulfillmentTarget").str == "complete" &&
      row("expectedDispositionV3").str == "Answered") else 0
    val v3CompleteSatisfied = if (isV3) actual.count(row => row("requestFulfillmentTarget").str == "complete" && row("fullRequestSatisfied").bool) else 0
    val stageCounts = actual.flatMap(_("stageOutcomes").arr).groupBy(_("stage").str).toSeq.sortBy(_._1).map { case (name, observations) =>
      val statuses = observations.groupBy(_("status").str)
      name -> Obj("denominator" -> observations.size,
        "succeeded" -> statuses.getOrElse("Succeeded", Vector.empty).size,
        "partial" -> statuses.getOrElse("Partial", Vector.empty).size,
        "failed" -> statuses.getOrElse("Failed", Vector.empty).size,
        "skipped" -> statuses.getOrElse("Skipped", Vector.empty).size)
    }
    val report = Obj(
      "status" -> "SCRIPTED_RUNTIME_WORKFLOW_EVALUATED_LANGUAGE_QUALITY_NOT_EVALUATED",
      "benchmarkVersion" -> manifest("benchmarkVersion"),
      "frozenFixture" -> Obj("path" -> path.toString.replace('\\', '/'), "bytes" -> fixtureBytes.length,
        "sha256" -> Hashing.sha256(fixtureBytes)),
      "expectationSource" -> manifest("expectationSource"),
      "humanQualityStatus" -> manifest("humanQualityStatus"),
      "questionCount" -> cases.size,
      "realProducerIdentityReadback" -> realProducerIdentity,
      "planningQuality" -> Obj("status" -> "NOT_EVALUATED_SCRIPTED", "denominator" -> 0),
      "workflowOutcome" -> (if (isV3) Null else Obj("correct" -> expectedMatches, "denominator" -> cases.size)),
      "legacyCoarseOutcomeMatches" -> (if (isV3) Obj("matches" -> expectedMatches,
        "denominator" -> cases.size, "status" -> "HISTORICAL_COARSE_LABEL_ONLY") else Null),
      "historicalV2ScoreReference" -> (if (isV3) Obj("coarseDispositionMatches" -> 26, "denominator" -> 39,
        "source" -> "immutable benchmark-v2 raw run; retained for history and not comparable to v3 contract scoring") else Null),
      "versionedContractEvaluation" -> (if (isV3) Obj(
        "protocolPlanCorrectness" -> Obj("matches" -> operationMatches, "observedPlanDenominator" -> plannedOpsKnown,
          "languagePlanning" -> "NOT_EVALUATED_SCRIPTED_PLANS"),
        "actualNLRequestFulfillment" -> Obj("satisfied" -> v3Count("fullRequestSatisfied"),
          "allQuestionDenominator" -> cases.size, "completeRequestTargets" -> v3CompleteTargets,
          "completeRequestSatisfied" -> v3CompleteSatisfied, "completeRequestDenominator" -> v3CompleteTargets),
        "caseContractMatches" -> v3Count("v3CaseContractMatch"), "allQuestionDenominator" -> cases.size,
        "fullRequestSatisfied" -> v3Count("fullRequestSatisfied"), "allQuestionFullRequestDenominator" -> cases.size,
        "completeRequestTargets" -> v3CompleteTargets,
        "completeRequestSatisfied" -> v3CompleteSatisfied, "completeRequestDenominator" -> v3CompleteTargets,
        "capabilityAvailableCases" -> v3CapabilityAvailable, "allQuestionCapabilityDenominator" -> cases.size,
        "metricFactMatches" -> v3Match("v3MetricFactEvaluated", "v3MetricFactMatch"),
        "metricFactDenominator" -> v3Count("v3MetricFactEvaluated"),
        "pathFactMatches" -> v3Match("v3PathFactEvaluated", "v3PathFactMatch"),
        "pathFactDenominator" -> v3Count("v3PathFactEvaluated"),
        "evidenceTypeMatches" -> v3Match("v3EvidenceTypesEvaluated", "v3EvidenceTypesMatch"),
        "evidenceTypeDenominator" -> v3Count("v3EvidenceTypesEvaluated"),
        "communityFactMatches" -> v3Match("v3CommunityFactEvaluated", "v3CommunityFactMatch"),
        "communityFactDenominator" -> v3Count("v3CommunityFactEvaluated"),
        "componentFactMatches" -> v3Match("v3ComponentFactEvaluated", "v3ComponentFactMatch"),
        "componentFactDenominator" -> v3Count("v3ComponentFactEvaluated"),
        "claimCountMatches" -> v3Count("v3ClaimCountMatch"), "claimCountDenominator" -> cases.size,
        "scriptedLanguageQuality" -> "NOT_EVALUATED_SCRIPTED_PLAN_INPUTS") else Null),
      "plannedOperations" -> Obj("oracleMatches" -> operationMatches, "denominator" -> plannedOpsKnown,
        "unknownPlanCases" -> (cases.size - plannedOpsKnown), "allQuestions" -> cases.size),
      "durableAuditReadback" -> Obj("verified" -> actual.count(_("freshAdapterReadbackVerified").bool),
        "denominator" -> cases.size, "storeDirectory" -> actual.headOption.map(_("auditStoreDirectory").str).getOrElse("")),
      "stageDenominators" -> Obj.from(stageCounts),
      "deterministicMetrics" -> Obj("oracleMatches" -> metricMatches, "denominator" -> metricDenominator),
      "deterministicPaths" -> Obj("oracleMatches" -> pathMatches, "denominator" -> pathDenominator),
      "evidenceAndVerification" -> Obj("verifiedClaims" -> verifiedClaims, "claimDenominator" -> claimDenominator,
        "canonicalClaimCases" -> canonicalClaimCases, "canonicalClaimCaseDenominator" -> cases.size,
        "evidenceTypeMatches" -> evidenceMatches, "evidenceTypeDenominator" -> cases.size,
        "communityOracleMatches" -> communityMatches, "communityDenominator" -> cases.size,
        "componentOracleMatches" -> componentMatches, "componentDenominator" -> cases.size,
        "evidenceAssemblyCases" -> actual.count(_("observedEvidenceTypes").arr.nonEmpty), "caseDenominator" -> cases.size),
      "semanticQuality" -> "NOT_EVALUATED_NO_QUALIFIED_SEMANTIC_PROVIDER",
      "synthesisQuality" -> "SCRIPTED_ID_SELECTION_ONLY_CANONICAL_TEXT_AND_TYPED_FACTS_CHECKED",
      "latency" -> Obj("unit" -> "milliseconds", "cases" -> cases.size,
        "min" -> actual.map(_("latencyMillis").num).min, "median" -> actual.map(_("latencyMillis").num).sorted.apply(cases.size / 2),
        "max" -> actual.map(_("latencyMillis").num).max),
      "cases" -> Arr.from(actual)
    )
    val output = Path.of("target/phase9-benchmark")
    Files.createDirectories(output)
    val timestamp = Instant.now().toString.replace(":", "-")
    val resultFile = output.resolve(s"run-$timestamp.json")
    Files.writeString(resultFile, ujson.write(report, indent = 2) + "\n", StandardOpenOption.CREATE_NEW)
    println(s"Evaluated ${cases.size} scripted-provider workflows; planning and language quality remain unscored; raw: $resultFile")
  }
}
