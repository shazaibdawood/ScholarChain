package edu.uic.scholarchain.entityresolution

import munit.FunSuite
import java.nio.charset.StandardCharsets
import java.nio.file.Files

class ResolutionSuite extends FunSuite {
  private val runId = "run-00000000-0000-4000-8000-000000000000"
  private val p = edu.uic.scholarchain.core.Provenance(
    edu.uic.scholarchain.core.SourceType.OpenAlex,
    "fixture",
    "r1",
    "v1",
    None,
    1,
    runId,
    "test",
    "p",
    Vector.empty,
    "2020-01-01T00:00:00Z"
  )
  test("normalization handles Unicode punctuation, whitespace and DOI prefixes") {
    assertEquals(Normalization.text("  Héllo,   World! "), "héllo world")
    assertEquals(Normalization.doi("https://doi.org/10.1000/ABC-1"), "10.1000/abc-1")
    assertEquals(Normalization.initials("Ada Lovelace"), "al")
  }
  test("policy rejects invalid threshold ordering") {
    intercept[IllegalArgumentException](
      ResolutionPolicy(acceptedThreshold = 0.2, rejectedThreshold = 0.3)
    )
  }
  test("cache key includes all invalidation components") {
    val cache = AdjudicationCache.empty
    val a = AdjudicationCacheKey("input", "prompt-a", "model-a", "policy-a")
    val b = a.copy(promptVersion = "prompt-b")
    val response = AdjudicationResponse(
      "candidate:x:" + "a" * 64,
      AdjudicationDecision.Abstain,
      0.5,
      Vector("uncertain"),
      Vector.empty
    )
    cache.put(CachedAdjudication(a, response, "fixture"))
    assert(cache.get(a).nonEmpty)
    assert(cache.get(b).isEmpty)
  }
  test("adjudication rejects foreign IDs and unsupported evidence") {
    val request = AdjudicationRequest(
      "candidate:x:" + "a" * 64,
      "Work",
      "work:doi:10.1000/a",
      "work:doi:10.1000/b",
      Map.empty,
      Vector("work:doi:10.1000/a")
    )
    val foreign = AdjudicationResponse(
      "candidate:x:" + "b" * 64,
      AdjudicationDecision.Accept,
      0.9,
      Vector("x"),
      Vector("work:doi:10.1000/a")
    )
    assert(Adjudication.validate(request, foreign).isLeft)
    val unsupported =
      foreign.copy(candidateId = request.candidateId, evidenceRefs = Vector("invented"))
    assert(Adjudication.validate(request, unsupported).isLeft)
  }
  test("adjudication wire validation honors a smaller configured response cap") {
    val request = AdjudicationRequest(
      "candidate:x:" + "a" * 64,
      "Work",
      "work:doi:10.1000/a",
      "work:doi:10.1000/b",
      Map.empty,
      Vector.empty
    )
    assertEquals(Adjudication.parseAndValidate(request, "{}", 1), Left("response-byte-limit"))
  }
  test("producer exact flags cannot establish a match without source evidence") {
    val a = edu.uic.scholarchain.core.Identifiers.work("doi", "10.1000/a")
    val b = edu.uic.scholarchain.core.Identifiers.work("doi", "10.1000/b")
    val c = edu.uic.scholarchain.core.MatchCandidate(
      edu.uic.scholarchain.core.Identifiers
        .candidateId(edu.uic.scholarchain.core.MatchEntityType.Work, a, b, "p", "f"),
      edu.uic.scholarchain.core.MatchEntityType.Work,
      a,
      b,
      Some(a),
      None,
      Some(b),
      None,
      Map("exact_doi" -> 1d),
      "f",
      "p",
      p
    )
    assertEquals(FeatureEngineering.forCandidate(c).path, "unresolved-missing-context")
    assert(Resolver.resolve(Vector(c), ResolutionContext(runId = runId)).unresolved.nonEmpty)
  }
  test("same name and initials without corroborating context remain unresolved") {
    val a = edu.uic.scholarchain.core.Identifiers.researcher("scholarchain", None, "fixture", "a")
    val b = edu.uic.scholarchain.core.Identifiers.researcher("scholarchain", None, "fixture", "b")
    val c = edu.uic.scholarchain.core.MatchCandidate(
      edu.uic.scholarchain.core.Identifiers
        .candidateId(edu.uic.scholarchain.core.MatchEntityType.Researcher, a, b, "p", "f"),
      edu.uic.scholarchain.core.MatchEntityType.Researcher,
      a,
      b,
      None,
      None,
      None,
      None,
      Map("nameSimilarity" -> 1d, "initialSimilarity" -> 1d),
      "f",
      "p",
      p
    )
    assert(Resolver.resolve(Vector(c), ResolutionContext(runId = runId)).unresolved.nonEmpty)
  }
  test("evaluation reports undefined metrics for empty labels") {
    val m = Evaluation.metrics(
      Vector.empty,
      Vector.empty,
      edu.uic.scholarchain.core.MatchEntityType.Work,
      "exact-identifier"
    )
    assert(m.precision.isEmpty)
    assert(m.undefinedReason.nonEmpty)
  }
  test("pair-map missing timestamps are deterministic and supplied timestamps are preserved") {
    val path = Files.createTempFile("phase5-pair-map", ".jsonl")
    val line =
      """{"pair_id":"p1","category":"work","human_fields_excluded":true,"left":{"typed_source_id":"openalex-work:W1","source_evidence":{"source":"openalex","source_record_id":"W1","title":"A","year":2020,"authors":[]}},"right":{"typed_source_id":"openalex-work:W2","source_evidence":{"source":"openalex","source_record_id":"W2","title":"B","year":2021,"authors":[],"retrieved_at":"2020-01-01T00:00:00Z"}}}"""
    Files.write(path, (line + "\n").getBytes(StandardCharsets.UTF_8))
    try {
      val first = PairSourceMap.load(path, runId).toOption.get
      val second = PairSourceMap.load(path, runId).toOption.get
      assertEquals(
        first.context.works.map(_.provenance.observedAt),
        second.context.works.map(_.provenance.observedAt)
      )
      assert(first.context.works.exists(_.provenance.observedAt == "1970-01-01T00:00:00Z"))
      assert(first.context.works.exists(_.provenance.derivation.endsWith(":missing-retrieved-at")))
      assert(first.context.works.exists(_.provenance.observedAt == "2020-01-01T00:00:00Z"))
    } finally Files.deleteIfExists(path)
  }
}
