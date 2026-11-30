package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import munit.FunSuite
import upickle.default.*

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.security.MessageDigest

/**
  * Cross-module Phase 5 tests. These deliberately exercise the accepted Phase 4
  * export and policy edges rather than repeating the entity-resolution unit
  * fixtures. A failure is a requirement finding for the resolver owner.
  */
final class Phase5AdversarialSuite extends FunSuite {
  private val runId = "run-c241111a-9085-4764-a348-bbf951506d2f"
  private val snapshot = "bounded-371e65562601f337"
  private val manifest = Paths.get("tests/phase5/fixtures/phase4-source-manifest.json")
  private val sourceRoot = Paths.get(
    "docs/agent-runs/phase-04/local-output/acquired/run=run-c241111a-9085-4764-a348-bbf951506d2f/snapshot=bounded-371e65562601f337/graph-export/schema_version=1"
  )

  private def provenance(source: String = "phase5-test", sourceType: SourceType = SourceType.ScholarChain): Provenance =
    Provenance(
      sourceType,
      source,
      "phase5-test-record",
      "phase5-test-snapshot",
      None,
      1,
      runId,
      "test",
      "phase5-test-policy",
      Vector.empty,
      "2026-01-01T00:00:00Z"
    )

  private def candidate(
      n: Int,
      entityType: MatchEntityType,
      source: String,
      target: String,
      features: Map[String, Double]
  ): MatchCandidate =
    MatchCandidate(
      f"candidate:phase5:$n%064x",
      entityType,
      source,
      target,
      if entityType == MatchEntityType.Work then Some(source) else None,
      if entityType == MatchEntityType.Researcher then Some(source) else None,
      if entityType == MatchEntityType.Work then Some(target) else None,
      if entityType == MatchEntityType.Researcher then Some(target) else None,
      features,
      "phase5-test-features",
      "phase5-test-policy",
      provenance()
    )

  private def decision(source: String, target: String, outcome: MatchOutcome, path: String): MatchDecision =
    MatchDecision(
      source,
      target,
      Map.empty,
      outcome,
      0.8,
      Vector(s"path:$path"),
      "phase5-test-policy",
      runId,
      provenance()
    )

  private def mention(
      id: String,
      name: String,
      orcid: Option[String],
      affiliations: Vector[String] = Vector.empty,
      sourceType: SourceType = SourceType.ScholarChain
  ): AuthorMention =
    AuthorMention(id, name, 0, orcid.map(value => Map("orcid" -> value)).getOrElse(Map.empty), provenance(id, sourceType), affiliations = affiliations)

  private def work(id: String, doi: String, title: String, author: AuthorMention): WorkRecord =
    WorkRecord(
      id,
      SourceType.Crossref,
      id,
      title,
      Normalization.text(title),
      Some(2024),
      None,
      Some(doi),
      None,
      Vector(author),
      None,
      provenance(id),
      externalIds = Map("doi" -> doi)
    )

  private def contextWork(
      id: String,
      title: String,
      year: Int,
      authors: Vector[AuthorMention],
      sourceType: SourceType
  ): WorkRecord =
    WorkRecord(
      id,
      sourceType,
      id,
      title,
      Normalization.text(title),
      Some(year),
      None,
      None,
      None,
      authors,
      None,
      provenance(id, sourceType)
    )

  private def researcherCandidate(
      n: Int,
      sourceMention: AuthorMention,
      targetMention: AuthorMention,
      sourceWork: Option[WorkRecord] = None,
      targetWork: Option[WorkRecord] = None
  ): MatchCandidate =
    MatchCandidate(
      f"candidate:phase5:$n%064x",
      MatchEntityType.Researcher,
      sourceMention.mentionId,
      targetMention.mentionId,
      sourceWork.map(_.workId),
      Some(sourceMention.mentionId),
      targetWork.map(_.workId),
      Some(targetMention.mentionId),
      Map.empty,
      "phase5-test-features",
      "phase5-test-policy",
      provenance("candidate-researcher")
    )

  private val mentionA = "mention:phase5-a"
  private val mentionB = "mention:phase5-b"
  private val workA = "work:doi:10.1234/phase5.a"
  private val workB = "work:doi:10.1234/phase5.b"

  test("accepted Phase 4 graph export remains a real integration input") {
    assert(Files.exists(manifest), s"missing frozen source manifest: $manifest")
    assert(Files.exists(sourceRoot), s"missing accepted Phase 4 export: $sourceRoot")
    val loaded = Phase4Loader.loadArtifacts(Seq(sourceRoot))
    assert(loaded.isRight, loaded.left.toOption.getOrElse("Phase 4 load failed"))
    val result = loaded.toOption.get
    assertEquals(result.candidates.size, 60)
    assertEquals(result.candidates.count(_.entityType == MatchEntityType.Researcher), 30)
    assertEquals(result.candidates.count(_.entityType == MatchEntityType.Work), 30)
    assert(result.sourceRecords.size > result.candidates.size)
    assert(result.candidates.forall(_.provenance.runId == runId))
    assert(result.candidates.forall(_.provenance.snapshotVersion == snapshot))
    val typed = Phase4Loader.typedContext(result)
    assert(typed.isRight, typed.left.toOption.getOrElse("typed Phase 4 context failed"))
    assert(typed.toOption.get.works.nonEmpty)
    assert(typed.toOption.get.mentions.nonEmpty)
  }

  test("Phase 4 duplicates are counted once by unordered pair and category") {
    val candidates = Phase4Loader.loadArtifacts(Seq(sourceRoot)).toOption.get.candidates
    val keys = candidates.map { c =>
      val pair = Normalization.pair(c.sourceRef, c.targetRef)
      (c.entityType, pair)
    }
    assertEquals(keys.distinct.size, 46)
    val multiplicities = keys.groupBy(identity).values.map(_.size).toVector
    assertEquals(multiplicities.max, 3)
    assertEquals(multiplicities.map(_ - 1).sum, 14)
    val batch = Phase5Resolver.resolve(candidates, ResolutionContext(runId = runId))
    assertEquals(batch.retainedCandidates.size, 46)
    assertEquals(batch.duplicateOccurrences, 14)
  }

  test("missing researcher identity evidence cannot become an accepted match") {
    val noEvidence = candidate(
      1,
      MatchEntityType.Researcher,
      mentionA,
      mentionB,
      Map("yearDistance" -> 40d, "titleSimilarity" -> 0d, "nameSimilarity" -> 0d)
    )
    val result = Phase5Resolver.resolve(Vector(noEvidence), ResolutionContext(runId = runId))
    assertEquals(result.accepted.size, 0, "distance and synthetic defaults must not prove identity")
    assertEquals(result.rejected.size, 0, "absence of evidence is uncertainty, not a negative label")
    assertEquals(result.unresolved.size, 1)
  }

  test("exact identifiers are derived from typed source context, not feature flags") {
    val m1 = mention("mention:phase5-context-a", "Ada Lovelace", Some("0000-0002-1694-233X"))
    val m2 = mention("mention:phase5-context-b", "A. Lovelace", Some("0000-0002-1694-233X"))
    val w1 = work("work:doi:10.1234/phase5.a", "10.1234/phase5.shared", "A title variant", m1)
    val w2 = work("work:openalex:W12345", "10.1234/phase5.shared", "Another title variant", m2)
    val context = Phase4SourceContext(Vector(w1, w2), Vector(m1, m2), Vector.empty)
    val workCandidate = candidate(2, MatchEntityType.Work, w1.workId, w2.workId, Map.empty)
    val researcherCandidate = candidate(3, MatchEntityType.Researcher, m1.mentionId, m2.mentionId, Map.empty)
    val result = Phase5Resolver.resolve(Vector(workCandidate, researcherCandidate), ResolutionContext(runId = runId, sourceContext = Some(context)))
    assert(result.accepted.exists(_.sourceId == w1.workId), "matching source DOI should establish a Work pair")
    assert(result.accepted.exists(_.sourceId == m1.mentionId), "matching source ORCID should establish a Researcher pair")
  }

  test("bare exact feature flags cannot override distinct typed source IDs") {
    val workFlag = candidate(32, MatchEntityType.Work, workA, workB, Map("exact_doi" -> 1d))
    val researcherFlag = candidate(33, MatchEntityType.Researcher, mentionA, mentionB, Map("exact_orcid" -> 1d))
    val result = Phase5Resolver.resolve(Vector(workFlag, researcherFlag), ResolutionContext(runId = runId))
    assertEquals(result.accepted.size, 0)
    assertEquals(result.rejected.size, 0, "unsupported exact evidence is uncertainty, not a negative label")
    assertEquals(result.unresolved.size, 2)
  }

  test("different typed identifiers prevent a false exact match") {
    val m1 = mention("mention:phase5-conflict-a", "Ada Lovelace", Some("0000-0002-1694-233X"))
    val m2 = mention("mention:phase5-conflict-b", "Ada Lovelace", Some("0000-0003-0655-7347"))
    val w1 = work("work:doi:10.1234/phase5.c", "10.1234/phase5.c", "Same title", m1)
    val w2 = work("work:doi:10.1234/phase5.d", "10.1234/phase5.d", "Same title", m2)
    val context = Phase4SourceContext(Vector(w1, w2), Vector(m1, m2), Vector.empty)
    val workCandidate = candidate(4, MatchEntityType.Work, w1.workId, w2.workId, Map.empty)
    val researcherCandidate = candidate(5, MatchEntityType.Researcher, m1.mentionId, m2.mentionId, Map.empty)
    val result = Phase5Resolver.resolve(Vector(workCandidate, researcherCandidate), ResolutionContext(runId = runId, sourceContext = Some(context)))
    assertEquals(result.accepted.size, 0, "different authoritative identifiers must not be treated as exact agreement")
    assert(result.unresolved.nonEmpty || result.conflicts.nonEmpty || result.rejected.nonEmpty)
  }

  test("threshold equality is deterministic and the middle band remains unresolved") {
    val author = mention("mention:phase5-boundary", "Ada Lovelace", None)
    val left = contextWork("work:dblp:phase5-boundary-left", "Graph Learning", 2024, Vector(author), SourceType.Dblp)
    val right = contextWork("work:crossref:phase5-boundary-right", "Graph Retrieval", 2024, Vector(author), SourceType.Crossref)
    val source = Phase4SourceContext(Vector(left, right), Vector(author), Vector.empty)
    val c = candidate(40, MatchEntityType.Work, left.workId, right.workId, Map.empty)
    val computed = FeatureEngineering.fromContext(c, source)
    val score = computed.values("policy_score")
    assert(score > 0d && score < 1d, s"fixture must exercise probabilistic score, got $score")

    val acceptedAtEquality = Phase5Resolver.resolve(
      Vector(c),
      ResolutionContext(
        ResolutionPolicy(acceptedThreshold = score, rejectedThreshold = math.max(0d, score - .2d), adjudicationBand = 0d),
        runId,
        sourceContext = Some(source)
      )
    )
    assertEquals(acceptedAtEquality.accepted.size, 1, "score exactly at accepted threshold must be accepted")

    val rejectedAtEquality = Phase5Resolver.resolve(
      Vector(c),
      ResolutionContext(
        ResolutionPolicy(acceptedThreshold = math.min(1d, score + .2d), rejectedThreshold = score, adjudicationBand = 0d),
        runId,
        sourceContext = Some(source)
      )
    )
    assertEquals(rejectedAtEquality.rejected.size, 1, "score exactly at rejected threshold must be rejected")

    val middle = Phase5Resolver.resolve(
      Vector(c),
      ResolutionContext(
        ResolutionPolicy(acceptedThreshold = math.min(1d, score + .1d), rejectedThreshold = math.max(0d, score - .1d), adjudicationBand = 0d),
        runId,
        sourceContext = Some(source)
      )
    )
    assertEquals(middle.unresolved.size, 1, "a score strictly between thresholds must remain unresolved")
  }

  test("missing affiliation and citation context is not invented, and source reliability changes confidence") {
    val nameOnlySource = mention("mention:phase5-name-only-left", "Ada Lovelace", None)
    val nameOnlyTarget = mention("mention:phase5-name-only-right", "Ada Lovelace", None)
    val nameOnly = researcherCandidate(43, nameOnlySource, nameOnlyTarget)
    val coauthorLeft = mention("mention:phase5-coauthor-left", "Grace Hopper", None, Vector("UIC"), SourceType.Dblp)
    val coauthorRight = mention("mention:phase5-coauthor-right", "Grace Hopper", None, Vector("UIC"), SourceType.Crossref)
    val reliableSource = mention("mention:phase5-reliable-left", "Ada Lovelace", None, Vector("UIC", "Computer Science"), SourceType.Dblp)
    val reliableTarget = mention("mention:phase5-reliable-right", "A. Lovelace", None, Vector("UIC", "Computer Science"), SourceType.OpenAlex)
    val weakSource = mention("mention:phase5-weak-left", "Ada Lovelace", None, Vector("UIC"), SourceType.ScholarChain)
    val weakTarget = mention("mention:phase5-weak-right", "A. Lovelace", None, Vector("UIC"), SourceType.ScholarChain)
    val reliableLeft = contextWork("work:dblp:phase5-reliable-left", "Collaboration Graphs", 2024, Vector(reliableSource, coauthorLeft), SourceType.Dblp)
    val reliableRight = contextWork("work:openalex:W123456", "Collaboration Graphs", 2024, Vector(reliableTarget, coauthorRight), SourceType.OpenAlex)
    val weakLeft = contextWork("work:scholarchain:phase5-weak-left", "Collaboration Graphs", 2024, Vector(weakSource, coauthorLeft), SourceType.ScholarChain)
    val weakRight = contextWork("work:scholarchain:phase5-weak-right", "Collaboration Graphs", 2024, Vector(weakTarget, coauthorRight), SourceType.ScholarChain)
    val source = Phase4SourceContext(
      Vector(reliableLeft, reliableRight, weakLeft, weakRight),
      Vector(nameOnlySource, nameOnlyTarget, reliableSource, reliableTarget, weakSource, weakTarget, coauthorLeft, coauthorRight),
      Vector.empty
    )
    val reliable = researcherCandidate(44, reliableSource, reliableTarget, Some(reliableLeft), Some(reliableRight))
    val weak = researcherCandidate(45, weakSource, weakTarget, Some(weakLeft), Some(weakRight))
    val nameOnlyFeatures = FeatureEngineering.fromContext(nameOnly, source)
    val reliableFeatures = FeatureEngineering.fromContext(reliable, source)
    val weakFeatures = FeatureEngineering.fromContext(weak, source)
    assertEquals(nameOnlyFeatures.path, "unresolved-missing-evidence")
    assert(!nameOnlyFeatures.values.contains("affiliationOverlap"))
    assert(!nameOnlyFeatures.values.contains("coauthorJaccard"))
    assert(reliableFeatures.values("sourceReliability") > weakFeatures.values("sourceReliability"))
    assert(reliableFeatures.values("policy_score") > weakFeatures.values("policy_score"))
    val result = Phase5Resolver.resolve(Vector(nameOnly), ResolutionContext(runId = runId, sourceContext = Some(source)))
    assertEquals(result.accepted.size, 0)
    assertEquals(result.rejected.size, 0)
    assertEquals(result.unresolved.size, 1)
  }

  test("authoritative conflicts stay conflicts even when an exact feature is present") {
    val leftAuthor = mention("mention:phase5-conflict-left", "Ada Lovelace", Some("0000-0002-1694-233X"))
    val rightAuthor = mention("mention:phase5-conflict-right", "Ada Lovelace", Some("0000-0003-0655-7347"))
    val left = work("work:doi:10.1234/phase5.c", "10.1234/phase5.c", "Same title", leftAuthor)
    val right = work("work:doi:10.1234/phase5.d", "10.1234/phase5.d", "Same title", rightAuthor)
    val context = Phase4SourceContext(Vector(left, right), Vector(leftAuthor, rightAuthor), Vector.empty)
    val conflicting = candidate(46, MatchEntityType.Work, left.workId, right.workId, Map.empty)
    val result = Phase5Resolver.resolve(Vector(conflicting), ResolutionContext(runId = runId, sourceContext = Some(context)))
    assertEquals(result.conflicts.size, 1)
    assertEquals(result.accepted.size, 0)
    assert(result.conflicts.head.reasonCodes.exists(_.contains("conflict")))
  }

  test("a conflicting Phase 4 exact-index record forces a resolver conflict without an LLM call") {
    val left = mention("mention:phase5-exact-conflict-left", "Ada Lovelace", Some("0000-0002-1694-233X"))
    val right = mention("mention:phase5-exact-conflict-right", "Ada Lovelace", Some("0000-0002-1694-233X"))
    val exact = Phase4ExactIndex("orcid:0000-0002-1694-233X", Vector(left.mentionId, right.mentionId), conflict = true)
    val source = Phase4SourceContext(
      Vector.empty,
      Vector(left, right),
      Vector.empty,
      Vector.empty,
      Vector.empty,
      Vector(exact),
      Vector.empty
    )
    val c = candidate(48, MatchEntityType.Researcher, left.mentionId, right.mentionId, Map.empty)
    var calls = 0
    val unexpectedAdjudicator = new Adjudicator {
      override def adjudicate(request: AdjudicationRequest): Either[String, AdjudicationResponse] = {
        calls += 1
        Left("must-not-adjudicate-authoritative-conflict")
      }
    }
    val result = Phase5Resolver.resolve(
      Vector(c),
      ResolutionContext(runId = runId, sourceContext = Some(source), adjudicator = unexpectedAdjudicator)
    )
    assertEquals(calls, 0)
    assertEquals(result.accepted.size, 0)
    assertEquals(result.conflicts.size, 1)
    assert(result.conflicts.head.reasonCodes.exists(_.contains("authoritative-conflict")))
  }

  test("typed identifier namespaces do not cross entity types") {
    val orcid = "0000-0002-1694-233X"
    val doi = "10.1234/phase5.namespace-only"
    val leftWork = contextWork("work:dblp:phase5-namespace-left", "Namespace left", 2023, Vector.empty, SourceType.Dblp)
      .copy(externalIds = Map("orcid" -> orcid))
    val rightWork = contextWork("work:crossref:phase5-namespace-right", "Namespace right", 2024, Vector.empty, SourceType.Crossref)
      .copy(externalIds = Map("orcid" -> orcid))
    val leftMention = mention("mention:phase5-namespace-left", "Ada Lovelace", None).copy(externalIds = Map("doi" -> doi))
    val rightMention = mention("mention:phase5-namespace-right", "Grace Hopper", None).copy(externalIds = Map("doi" -> doi))
    val source = Phase4SourceContext(Vector(leftWork, rightWork), Vector(leftMention, rightMention), Vector.empty)
    val workCandidate = candidate(49, MatchEntityType.Work, leftWork.workId, rightWork.workId, Map.empty)
    val researcherCandidate = candidate(50, MatchEntityType.Researcher, leftMention.mentionId, rightMention.mentionId, Map.empty)
    val workFeatures = FeatureEngineering.fromContext(workCandidate, source)
    val researcherFeatures = FeatureEngineering.fromContext(researcherCandidate, source)
    assert(!workFeatures.values.keys.exists(_.startsWith("identifier_agreement_")))
    assert(!researcherFeatures.values.keys.exists(_.startsWith("identifier_agreement_")))
    val result = Phase5Resolver.resolve(Vector(workCandidate, researcherCandidate), ResolutionContext(runId = runId, sourceContext = Some(source)))
    assertEquals(result.accepted.size, 0)
    assertEquals(result.rejected.size, 0)
    assertEquals(result.unresolved.size, 2)
  }

  test("a candidate ID collision across different endpoints is retained as an explicit conflict") {
    val author = mention("mention:phase5-collision-author", "Ada Lovelace", None)
    val leftOne = work("work:doi:10.1234/phase5.collision-one-left", "10.1234/phase5.collision-one", "Collision one", author)
    val rightOne = work("work:doi:10.1234/phase5.collision-one-right", "10.1234/phase5.collision-one", "Collision one", author)
    val leftTwo = work("work:doi:10.1234/phase5.collision-two-left", "10.1234/phase5.collision-two", "Collision two", author)
    val rightTwo = work("work:doi:10.1234/phase5.collision-two-right", "10.1234/phase5.collision-two", "Collision two", author)
    val source = Phase4SourceContext(Vector(leftOne, rightOne, leftTwo, rightTwo), Vector(author), Vector.empty)
    val first = candidate(47, MatchEntityType.Work, leftOne.workId, rightOne.workId, Map.empty)
    val second = candidate(47, MatchEntityType.Work, leftTwo.workId, rightTwo.workId, Map.empty)
    val result = Phase5Resolver.resolve(Vector(first, second), ResolutionContext(runId = runId, sourceContext = Some(source)))
    assertEquals(result.retainedCandidates.size, 2, "different endpoint pairs must not be silently de-duplicated")
    assertEquals(result.accepted.size, 0, "a globally colliding candidate ID cannot be silently accepted")
    assertEquals(result.conflicts.size, 2, "each colliding endpoint must be surfaced as a conflict")
    assert(result.conflicts.forall(_.reasonCodes.exists(_.contains("candidate-id-collision"))))
  }

  test("adjudication rejects malformed, foreign and unsupported responses") {
    val request = AdjudicationRequest("candidate:phase5:" + "a" * 64, "Researcher", mentionA, mentionB, Map.empty, Vector("feature:name"))
    val foreign = AdjudicationResponse("candidate:phase5:" + "b" * 64, AdjudicationDecision.Accept, 1d, Vector("insufficient_evidence"), Vector.empty, Some(mentionA), Some(mentionB))
    assertEquals(Adjudication.validate(request, foreign), Left("candidate-id-mismatch"))
    val unsupported = foreign.copy(candidateId = request.candidateId, evidenceRefs = Vector("feature:invented"))
    assertEquals(Adjudication.validate(request, unsupported), Left("unsupported-evidence-reference"))
    assertEquals(Adjudication.parseAndValidate(request, "{ definitely-not-json"), Left("malformed-json"))
    val outOfRange = foreign.copy(candidateId = request.candidateId, confidence = 1.1d)
    assertEquals(Adjudication.validate(request, outOfRange), Left("invalid-confidence"))
  }

  test("invalid adjudication responses exhaust bounded retries and preserve uncertainty") {
    var calls = 0
    val invalid = new Adjudicator {
      override def adjudicate(request: AdjudicationRequest): Either[String, AdjudicationResponse] = {
        calls += 1
        Right(AdjudicationResponse("candidate:phase5:" + "f" * 64, AdjudicationDecision.Accept, 1d, Vector.empty, Vector.empty))
      }
    }
    val c = candidate(5, MatchEntityType.Researcher, mentionA, mentionB, Map("title_exact" -> 1d))
    val context = ResolutionContext(
      ResolutionPolicy(adjudicationBand = 0.1, maxRetries = 2),
      runId,
      adjudicator = invalid
    )
    val result = Adjudication.run(Vector(c), context)
    assertEquals(calls, 3)
    assert(result.isEmpty, "invalid responses must not be returned as adjudications")
  }

  test("adjudication cache invalidates independently on input, prompt, model and policy") {
    var calls = 0
    val adjudicator = new Adjudicator {
      override def adjudicate(request: AdjudicationRequest): Either[String, AdjudicationResponse] = {
        calls += 1
        Right(AdjudicationResponse(request.candidateId, AdjudicationDecision.Abstain, 0.5d, Vector("insufficient_evidence"), request.evidenceRefs, Some(request.sourceId), Some(request.targetId)))
      }
    }
    val cache = AdjudicationCache.empty
    val c = candidate(6, MatchEntityType.Researcher, mentionA, mentionB, Map("title_exact" -> 1d))
    val base = ResolutionContext(ResolutionPolicy(), runId, "prompt-a", "model-a", adjudicator, cache)
    Adjudication.run(Vector(c), base)
    Adjudication.run(Vector(c), base)
    assertEquals(calls, 1)
    Adjudication.run(Vector(c), base.copy(promptVersion = "prompt-b"))
    Adjudication.run(Vector(c), base.copy(modelVersion = "model-b"))
    Adjudication.run(Vector(c), base.copy(policy = base.policy.copy(version = "phase5-policy-b")))
    Adjudication.run(Vector(c.copy(features = c.features.updated("sourceReliability", 0.5d))), base)
    assertEquals(calls, 5)
    assertEquals(cache.size, 5)
  }

  test("adjudication case cap is enforced") {
    var calls = 0
    val adjudicator = new Adjudicator {
      override def adjudicate(request: AdjudicationRequest): Either[String, AdjudicationResponse] = {
        calls += 1
        Right(AdjudicationResponse(request.candidateId, AdjudicationDecision.Abstain, 0.5d, Vector("insufficient_evidence"), request.evidenceRefs, Some(request.sourceId), Some(request.targetId)))
      }
    }
    val candidates = (10 to 12).map(n => candidate(n, MatchEntityType.Researcher, mentionA + n, mentionB + n, Map("title_exact" -> 1d))).toVector
    val context = ResolutionContext(ResolutionPolicy(maxAdjudicationCases = 1), runId, adjudicator = adjudicator)
    Adjudication.run(candidates, context)
    assertEquals(calls, 1)
  }

  test("unresolved and conflict decisions remain unresolved in evaluation accounting") {
    val same = HumanLabel("pair-same", MatchEntityType.Researcher, mentionA, mentionB, "same", None, "human", "gold-v1")
    val different = HumanLabel("pair-different", MatchEntityType.Researcher, mentionA, mentionB, "different", None, "human", "gold-v1")
    val unresolved = decision(mentionA, mentionB, MatchOutcome.Unresolved, "probabilistic")
    val conflict = decision(mentionA, mentionB, MatchOutcome.Conflict, "probabilistic")
    val sameMetrics = Evaluation.metrics(Vector(same), Vector(unresolved), MatchEntityType.Researcher, "probabilistic")
    val differentMetrics = Evaluation.metrics(Vector(different), Vector(conflict), MatchEntityType.Researcher, "probabilistic")
    assertEquals(sameMetrics.confusion.fn, 0)
    assertEquals(sameMetrics.confusion.unresolved, 1)
    assertEquals(differentMetrics.confusion.fp, 0)
    assertEquals(differentMetrics.confusion.unresolved, 0)
    assertEquals(differentMetrics.confusion.conflict, 1)
    assertEquals(differentMetrics.confusion.denominator, 1)
    assertEquals(sameMetrics.coverage, 0d)
  }

  test("evaluation de-duplicates repeated labels and keeps entity-disjoint splits") {
    val labels = Vector(
      HumanLabel("ab", MatchEntityType.Researcher, "researcher:openalex:A1", "researcher:openalex:A2", "same", None, "human", "gold-v1"),
      HumanLabel("ab-copy", MatchEntityType.Researcher, "researcher:openalex:A1", "researcher:openalex:A2", "same", None, "human", "gold-v1"),
      HumanLabel("ac", MatchEntityType.Researcher, "researcher:openalex:A1", "researcher:openalex:A3", "different", None, "human", "gold-v1"),
      HumanLabel("de", MatchEntityType.Researcher, "researcher:openalex:A4", "researcher:openalex:A5", "same", None, "human", "gold-v1")
    )
    val split = Evaluation.split(labels, finalFraction = 0.5)
    val devEntities = split.development.flatMap(l => Vector(l.sourceId, l.targetId)).toSet
    val finalEntities = split.finalEvaluation.flatMap(l => Vector(l.sourceId, l.targetId)).toSet
    assert(devEntities.intersect(finalEntities).isEmpty)
    val m = Evaluation.metrics(labels.take(2), Vector(decision("researcher:openalex:A1", "researcher:openalex:A2", MatchOutcome.Accepted, "exact-identifier")), MatchEntityType.Researcher, "exact-identifier")
    assertEquals(m.confusion.denominator, 1)
  }

  test("source provenance is immutable through a decision") {
    val input = Phase4Loader.loadArtifacts(Seq(sourceRoot)).toOption.get.candidates.head
    val result = Phase5Resolver.resolve(Vector(input), ResolutionContext(runId = runId))
    val decisions = result.accepted ++ result.rejected ++ result.unresolved ++ result.conflicts
    assertEquals(decisions.size, 1)
    assertEquals(decisions.head.provenance, input.provenance)
    assertEquals(decisions.head.runId, runId)
    assertEquals(decisions.head.policyVersion, ResolutionPolicy().version)
  }
}
