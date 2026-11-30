package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import upickle.default.*

/** Black-box checks for the bounded local adjudication exchange and disk cache. */
final class Phase5AdjudicationCliSuite extends FunSuite {
  private val runId = "run-c241111a-9085-4764-a348-bbf951506d2f"
  private val candidateId = "candidate:cli:" + ("a" * 64)
  private val sourceId = "work:doi:10.1234/phase5.cli-left"
  private val targetId = "work:doi:10.1234/phase5.cli-right"
  private val sourceTitleKey = s"work.$sourceId.title"
  private val targetTitleKey = s"work.$targetId.title"
  private val sourceYearKey = s"work.$sourceId.year"
  private val targetYearKey = s"work.$targetId.year"
  private val sourceMentionId = "mention:phase5-cli-left"
  private val targetMentionId = "mention:phase5-cli-right"

  private def request(features: Map[String, Double] = Map("policy_score" -> .5d, "titleSimilarity" -> 1d, "yearAgreement" -> 1d)): AdjudicationRequest =
    AdjudicationRequest(
      candidateId,
      "Work",
      sourceId,
      targetId,
      features,
      Vector(sourceTitleKey, targetTitleKey, sourceYearKey, targetYearKey),
      Map(
        sourceTitleKey -> "Typed Phase 4 title",
        targetTitleKey -> "Typed Phase 4 title",
        sourceYearKey -> "2024",
        targetYearKey -> "2024"
      )
    )

  private def response(req: AdjudicationRequest = request()): AdjudicationResponse =
    AdjudicationResponse(req.candidateId, AdjudicationDecision.Accept, .9d, Vector("bibliographic_agreement"), Vector(sourceTitleKey, targetTitleKey, sourceYearKey, targetYearKey), Some(req.sourceId), Some(req.targetId))

  /** External subscription wire format: decisions are lowercase JSON strings. */
  private def wireResponse(response: AdjudicationResponse, decisionOverride: Option[String] = None): String = {
    val obj = ujson.read(write(response)).obj
    obj("decision") = ujson.Str(decisionOverride.getOrElse(response.decision match {
      case AdjudicationDecision.Accept => "accept"
      case AdjudicationDecision.Reject => "reject"
      case AdjudicationDecision.Abstain => "abstain"
    }))
    response.sourceId match {
      case Some(value) => obj("sourceId") = ujson.Str(value)
      case None => obj.remove("sourceId")
    }
    response.targetId match {
      case Some(value) => obj("targetId") = ujson.Str(value)
      case None => obj.remove("targetId")
    }
    obj.render()
  }

  private def writeLines(path: Path, lines: Seq[String]): Unit =
    Files.write(path, lines.asJava, StandardCharsets.UTF_8)

  private def cli(
      requests: Path,
      responses: Path,
      output: Path,
      cacheIn: Option[Path] = None,
      cacheOut: Option[Path] = None,
      prompt: String = "prompt-a",
      model: String = "model-a",
      policy: String = "policy-a",
      maxResponseBytes: Option[Int] = None
  ): Unit = {
    val args = Vector(
      "--requests", requests.toString,
      "--responses", responses.toString,
      "--provenance-out", output.toString,
      "--prompt-version", prompt,
      "--model-version", model,
      "--policy-version", policy
    ) ++ cacheIn.toVector.flatMap(p => Vector("--cache-in", p.toString)) ++
      cacheOut.toVector.flatMap(p => Vector("--cache-out", p.toString)) ++
      maxResponseBytes.toVector.flatMap(v => Vector("--max-response-bytes", v.toString))
    AdjudicationLocalCli.main(args.toArray)
  }

  private def status(path: Path): String = ujson.read(Files.readString(path)).obj("status").str

  private def withTempDir[A](f: Path => A): A = {
    val root = Files.createTempDirectory("phase5-adjudication-cli-")
    try f(root)
    finally {
      val stream = Files.walk(root)
      try stream.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists)
      finally stream.close()
    }
  }

  test("disk cache hits only when input and all version dimensions match") {
    withTempDir { dir =>
      val req = request()
      val reqPath = dir.resolve("request.jsonl")
      val respPath = dir.resolve("response.jsonl")
      val cachePath = dir.resolve("cache.jsonl")
      writeLines(reqPath, Seq(write(req)))
      writeLines(respPath, Seq(wireResponse(response(req))))
      cli(reqPath, respPath, dir.resolve("initial.jsonl"), cacheOut = Some(cachePath))
      assertEquals(status(dir.resolve("initial.jsonl")), "valid")
      assert(Files.readAllLines(cachePath).asScala.nonEmpty)

      cli(reqPath, respPath, dir.resolve("same.jsonl"), cacheIn = Some(cachePath))
      assertEquals(status(dir.resolve("same.jsonl")), "cache-hit")

      val changedInput = req.copy(features = req.features.updated("policy_score", .51d))
      val changedInputPath = dir.resolve("changed-input.jsonl")
      writeLines(changedInputPath, Seq(write(changedInput)))
      cli(changedInputPath, respPath, dir.resolve("input-miss.jsonl"), cacheIn = Some(cachePath))
      assertEquals(status(dir.resolve("input-miss.jsonl")), "valid")

      cli(reqPath, respPath, dir.resolve("prompt-miss.jsonl"), cacheIn = Some(cachePath), prompt = "prompt-b")
      assertEquals(status(dir.resolve("prompt-miss.jsonl")), "valid")
      cli(reqPath, respPath, dir.resolve("model-miss.jsonl"), cacheIn = Some(cachePath), model = "model-b")
      assertEquals(status(dir.resolve("model-miss.jsonl")), "valid")
      cli(reqPath, respPath, dir.resolve("policy-miss.jsonl"), cacheIn = Some(cachePath), policy = "policy-b")
      assertEquals(status(dir.resolve("policy-miss.jsonl")), "valid")
    }
  }

  test("foreign cached responses are revalidated and cannot satisfy a request") {
    withTempDir { dir =>
      val req = request()
      val reqPath = dir.resolve("request.jsonl")
      val foreignResponsePath = dir.resolve("foreign-response.jsonl")
      val foreignId = "candidate:cli:" + ("b" * 64)
      val foreign = response(req).copy(candidateId = foreignId)
      val cachePath = dir.resolve("foreign-cache.jsonl")
      val cache = CachedAdjudication(
        AdjudicationCacheKey(Adjudication.canonicalRequestHash(req), "prompt-a", "model-a", "policy-a"),
        foreign,
        "synthetic-foreign-cache"
      )
      writeLines(reqPath, Seq(write(req)))
      writeLines(foreignResponsePath, Seq(wireResponse(foreign)))
      writeLines(cachePath, Seq(write(cache)))
      intercept[IllegalArgumentException] {
        cli(reqPath, foreignResponsePath, dir.resolve("foreign-out.jsonl"), cacheIn = Some(cachePath))
      }
    }
  }

  test("CLI rejects an otherwise valid oversized disk-cache response before cache-hit selection") {
    withTempDir { dir =>
      val req = request()
      val reqPath = dir.resolve("request.jsonl")
      val respPath = dir.resolve("response.jsonl")
      val cachePath = dir.resolve("oversized-cache.jsonl")
      val cacheKey = AdjudicationCacheKey(
        Adjudication.canonicalRequestHash(req),
        "prompt-a",
        "model-a",
        "policy-a"
      )
      val oversized = response(req).copy(
        evidenceRefs = Vector.fill(1000)(sourceTitleKey) ++
          Vector.fill(1000)(targetTitleKey) ++
          Vector.fill(1000)(sourceYearKey) ++
          Vector.fill(1000)(targetYearKey)
      )
      assert(write(oversized).getBytes(StandardCharsets.UTF_8).length > 16384)
      writeLines(reqPath, Seq(write(req)))
      writeLines(respPath, Seq(wireResponse(response(req))))
      writeLines(cachePath, Seq(write(CachedAdjudication(cacheKey, oversized, "synthetic-oversized-cache"))))
      cli(reqPath, respPath, dir.resolve("out.jsonl"), cacheIn = Some(cachePath))
      assertEquals(status(dir.resolve("out.jsonl")), "valid")
    }
  }

  test("CLI rejects an otherwise valid fresh response above the configured byte limit") {
    withTempDir { dir =>
      val req = request()
      val oversized = response(req).copy(
        evidenceRefs = Vector.fill(20)(sourceTitleKey) ++
          Vector.fill(20)(targetTitleKey) ++
          Vector.fill(20)(sourceYearKey) ++
          Vector.fill(20)(targetYearKey)
      )
      val reqPath = dir.resolve("request.jsonl")
      val respPath = dir.resolve("response.jsonl")
      val outPath = dir.resolve("rejected.jsonl")
      val cachePath = dir.resolve("should-not-exist.jsonl")
      val wire = wireResponse(oversized)
      assert(wire.getBytes(StandardCharsets.UTF_8).length > 256)
      assert(wire.getBytes(StandardCharsets.UTF_8).length <= 16384)
      assert(Adjudication.parseAndValidate(req, wire).isRight)
      writeLines(reqPath, Seq(write(req)))
      writeLines(respPath, Seq(wire))
      intercept[IllegalArgumentException] {
        cli(reqPath, respPath, outPath, cacheOut = Some(cachePath), maxResponseBytes = Some(256))
      }
      assert(!Files.exists(outPath))
      assert(!Files.exists(cachePath))
    }
  }

  test("CLI applies the configured cap to cache-in and cache-out consistently") {
    withTempDir { dir =>
      val req = request()
      val reqPath = dir.resolve("request.jsonl")
      val respPath = dir.resolve("response.jsonl")
      writeLines(reqPath, Seq(write(req)))
      writeLines(respPath, Seq(wireResponse(response(req))))

      val oversized = response(req).copy(
        evidenceRefs = Vector.fill(20)(sourceTitleKey) ++
          Vector.fill(20)(targetTitleKey) ++
          Vector.fill(20)(sourceYearKey) ++
          Vector.fill(20)(targetYearKey)
      )
      assert(Adjudication.validate(req, oversized).isRight)
      val serializedOversized = write(oversized)
      assert(serializedOversized.getBytes(StandardCharsets.UTF_8).length > 2048)
      assert(serializedOversized.getBytes(StandardCharsets.UTF_8).length <= 16384)
      val foreignLargeCache = dir.resolve("large-cache.jsonl")
      val cacheKey = AdjudicationCacheKey(
        Adjudication.canonicalRequestHash(req),
        "prompt-a",
        "model-a",
        "policy-a"
      )
      writeLines(foreignLargeCache, Seq(write(CachedAdjudication(cacheKey, oversized, "synthetic-large-cache"))))
      cli(reqPath, respPath, dir.resolve("small-cap.jsonl"), cacheIn = Some(foreignLargeCache), maxResponseBytes = Some(2048))
      assertEquals(status(dir.resolve("small-cap.jsonl")), "valid", "oversized cache must not become a cache hit under the narrow cap")

      val actualSize = wireResponse(response(req)).getBytes(StandardCharsets.UTF_8).length
      assert(actualSize < 2048)
      val validCache = dir.resolve("valid-cache.jsonl")
      cli(reqPath, respPath, dir.resolve("wide-cap.jsonl"), cacheOut = Some(validCache), maxResponseBytes = Some(2048))
      assertEquals(status(dir.resolve("wide-cap.jsonl")), "valid")
      cli(reqPath, respPath, dir.resolve("wide-cache-hit.jsonl"), cacheIn = Some(validCache), maxResponseBytes = Some(2048))
      assertEquals(status(dir.resolve("wide-cache-hit.jsonl")), "cache-hit")
    }
  }

  test("invalid JSON without a cache is rejected, and unsupported evidence keys are rejected") {
    withTempDir { dir =>
      val req = request()
      val reqPath = dir.resolve("request.jsonl")
      val badJson = dir.resolve("bad-json.jsonl")
      writeLines(reqPath, Seq(write(req)))
      writeLines(badJson, Seq("{ definitely not json"))
      intercept[IllegalArgumentException] {
        cli(reqPath, badJson, dir.resolve("bad-json-out.jsonl"))
      }

      val unsupported = response(req).copy(evidenceRefs = Vector("source.not-in-request"))
      assertEquals(
        Adjudication.parseAndValidate(req, wireResponse(unsupported)),
        Left("unsupported-evidence-reference")
      )
    }
  }

  test("responses must retain both original endpoint identifiers") {
    val req = request()
    val missingSource = response(req).copy(sourceId = None)
    val missingTarget = response(req).copy(targetId = None)
    assertEquals(Adjudication.validate(req, missingSource), Left("missing-source-target"))
    assertEquals(Adjudication.validate(req, missingTarget), Left("missing-source-target"))
    assertEquals(Adjudication.parseAndValidate(req, wireResponse(missingSource)), Left("missing-source-target"))
    assertEquals(Adjudication.parseAndValidate(req, wireResponse(missingTarget)), Left("missing-source-target"))
  }

  test("wire decisions are strict lowercase values") {
    val req = request()
    assertEquals(Adjudication.parseAndValidate(req, wireResponse(response(req), Some("Accept"))), Left("invalid-decision"))
  }

  test("semantic reason claims require populated evidence on both sides") {
    val leftAff = "mention." + sourceMentionId + ".affiliations"
    val rightAff = "mention." + targetMentionId + ".affiliations"
    val leftIds = "mention." + sourceMentionId + ".ids"
    val rightIds = "mention." + targetMentionId + ".ids"
    val oneSided = request().copy(
      sourceId = sourceMentionId,
      targetId = targetMentionId,
      evidenceRefs = Vector(leftAff, rightAff, leftIds, rightIds),
      sourceEvidence = Map(leftAff -> "UIC", rightAff -> "", leftIds -> "openalex:A1", rightIds -> "")
    )
    val sharedAffiliation = response(oneSided).copy(reasonCodes = Vector("affiliation_overlap"), evidenceRefs = oneSided.evidenceRefs)
    val sharedIdentifier = response(oneSided).copy(reasonCodes = Vector("identifier_agreement"), evidenceRefs = oneSided.evidenceRefs)
    assertEquals(Adjudication.validate(oneSided, sharedAffiliation), Left("unsupported-source-claim"))
    assertEquals(Adjudication.validate(oneSided, sharedIdentifier), Left("unsupported-source-claim"))

    val supported = oneSided.copy(
      sourceEvidence = oneSided.sourceEvidence.updated(rightAff, "UIC").updated(rightIds, "openalex:A2"),
      features = Map("affiliationOverlap" -> 1d)
    )
    assert(Adjudication.validate(supported, response(supported).copy(reasonCodes = Vector("affiliation_overlap"), evidenceRefs = supported.evidenceRefs)).isRight)
    assertEquals(Adjudication.validate(supported, response(supported).copy(reasonCodes = Vector("invented_reason"), evidenceRefs = supported.evidenceRefs)), Left("unsupported-reason-code"))
  }

  test("semantic claims require agreement, reason-specific citations, and a decisive outcome") {
    def semanticRequest(features: Map[String, Double], evidence: Map[String, String]): AdjudicationRequest =
      request(features).copy(
        sourceId = sourceMentionId,
        targetId = targetMentionId,
        evidenceRefs = evidence.keys.toVector,
        sourceEvidence = evidence
      )
    val leftAff = "mention." + sourceMentionId + ".affiliations"
    val rightAff = "mention." + targetMentionId + ".affiliations"
    val leftName = "mention." + sourceMentionId + ".name"
    val rightName = "mention." + targetMentionId + ".name"
    val leftCoauthors = "mention." + sourceMentionId + ".coauthors"
    val rightCoauthors = "mention." + targetMentionId + ".coauthors"
    val unrelatedAffiliations = semanticRequest(
      Map("affiliationOverlap" -> 0d),
      Map(leftAff -> "UIC", rightAff -> "Stanford")
    )
    val unrelatedNames = semanticRequest(
      Map("nameSimilarity" -> 0d),
      Map(leftName -> "Ada Lovelace", rightName -> "Grace Hopper")
    )
    val unrelatedCoauthors = semanticRequest(
      Map("coauthorJaccard" -> 0d),
      Map(leftCoauthors -> "Grace Hopper", rightCoauthors -> "Alan Turing")
    )
    assertEquals(Adjudication.validate(unrelatedAffiliations, response(unrelatedAffiliations).copy(reasonCodes = Vector("affiliation_overlap"), evidenceRefs = unrelatedAffiliations.evidenceRefs)), Left("unsupported-source-claim"))
    assertEquals(Adjudication.validate(unrelatedNames, response(unrelatedNames).copy(reasonCodes = Vector("name_match"), evidenceRefs = unrelatedNames.evidenceRefs)), Left("unsupported-source-claim"))
    assertEquals(Adjudication.validate(unrelatedCoauthors, response(unrelatedCoauthors).copy(reasonCodes = Vector("coauthor_overlap"), evidenceRefs = unrelatedCoauthors.evidenceRefs)), Left("unsupported-source-claim"))

    val citedOnlyAffiliations = semanticRequest(
      Map("nameSimilarity" -> 1d, "affiliationOverlap" -> 1d),
      Map(leftName -> "Ada Lovelace", rightName -> "Ada Lovelace", leftAff -> "UIC", rightAff -> "UIC")
    )
    assertEquals(Adjudication.validate(citedOnlyAffiliations, response(citedOnlyAffiliations).copy(reasonCodes = Vector("name_match"), evidenceRefs = Vector(leftAff, rightAff))), Left("unsupported-source-claim"))

    val missingNegativeFeature = semanticRequest(
      Map.empty,
      Map(leftName -> "Ada Lovelace", rightName -> "Ada Lovelace")
    )
    assert(Adjudication.validate(missingNegativeFeature, response(missingNegativeFeature).copy(reasonCodes = Vector("name_disagreement"), evidenceRefs = missingNegativeFeature.evidenceRefs)).isLeft)

    val acceptOnlyNegativeClaim = semanticRequest(
      Map("nameSimilarity" -> 0d),
      Map(leftName -> "Ada Lovelace", rightName -> "Grace Hopper")
    )
    assert(Adjudication.validate(acceptOnlyNegativeClaim, response(acceptOnlyNegativeClaim).copy(decision = AdjudicationDecision.Accept, reasonCodes = Vector("name_disagreement"), evidenceRefs = acceptOnlyNegativeClaim.evidenceRefs)).isLeft)

    val insufficient = semanticRequest(Map.empty, Map(leftName -> "Ada Lovelace", rightName -> "Ada Lovelace"))
    assert(Adjudication.validate(insufficient, response(insufficient).copy(reasonCodes = Vector("insufficient_evidence"), evidenceRefs = insufficient.evidenceRefs)).isLeft)

    val abstainWithClaim = response(missingNegativeFeature).copy(decision = AdjudicationDecision.Abstain, confidence = 0d, reasonCodes = Vector("name_match"), evidenceRefs = missingNegativeFeature.evidenceRefs)
    assert(Adjudication.validate(missingNegativeFeature, abstainWithClaim).isLeft)
  }

  test("bibliographic claims cite both title and year fields for dotted DOI endpoint IDs") {
    val req = request(Map("titleSimilarity" -> 1d, "yearAgreement" -> 1d))
    assert(Adjudication.validate(req, response(req)).isRight)
  }

  test("endpoint citation checks use exact field keys when one DOI ID prefixes another") {
    val prefixSource = "work:doi:10.1000/a"
    val prefixTarget = "work:doi:10.1000/a.part"
    val sourceTitle = s"work.$prefixSource.title"
    val targetTitle = s"work.$prefixTarget.title"
    val sourceYear = s"work.$prefixSource.year"
    val targetYear = s"work.$prefixTarget.year"
    val req = request(Map("titleSimilarity" -> 1d, "yearAgreement" -> 1d)).copy(
      sourceId = prefixSource,
      targetId = prefixTarget,
      evidenceRefs = Vector(sourceTitle, targetTitle, sourceYear, targetYear),
      sourceEvidence = Map(
        sourceTitle -> "Same title",
        targetTitle -> "Same title",
        sourceYear -> "2024",
        targetYear -> "2024"
      )
    )
    val targetOnly = response(req).copy(evidenceRefs = Vector(targetTitle, targetYear))
    assert(Adjudication.validate(req, targetOnly).isLeft)
  }

  test("positive semantic claim cites both fields from computed typed source context") {
    val left = AuthorMention(
      sourceMentionId,
      "Ada Lovelace",
      0,
      Map.empty,
      Provenance(SourceType.Dblp, "dblp", "phase5-semantic-left", "phase5", None, 1, runId, "test", "phase5-provisional-v3", Vector.empty, "2026-01-01T00:00:00Z"),
      affiliations = Vector("UIC")
    )
    val right = AuthorMention(
      targetMentionId,
      "Ada Lovelace",
      0,
      Map.empty,
      Provenance(SourceType.Crossref, "crossref", "phase5-semantic-right", "phase5", None, 1, runId, "test", "phase5-provisional-v3", Vector.empty, "2026-01-01T00:00:00Z"),
      affiliations = Vector("UIC")
    )
    val candidate = MatchCandidate(
      Identifiers.candidateId(MatchEntityType.Researcher, left.mentionId, right.mentionId, "phase5-provisional-v3", "phase5-features-v2"),
      MatchEntityType.Researcher,
      left.mentionId,
      right.mentionId,
      None,
      Some(left.mentionId),
      None,
      Some(right.mentionId),
      Map.empty,
      "phase5-features-v2",
      "phase5-provisional-v3",
      left.provenance
    )
    val context = Phase4SourceContext(Vector.empty, Vector(left, right), Vector.empty, Vector.empty, Vector.empty, Vector.empty, Vector.empty, Map.empty)
    val computed = FeatureEngineering.fromContext(candidate, context)
    assert(computed.values.getOrElse("nameSimilarity", 0d) >= .8d)
    assert(computed.values.getOrElse("affiliationOverlap", 0d) > 0d)
    val base = Adjudication.requestFor(candidate, Some(context))
    val requestWithComputedSource = base.copy(features = computed.values, evidenceRefs = (base.evidenceRefs ++ base.sourceEvidence.keys).distinct)
    val affiliationRefs = requestWithComputedSource.sourceEvidence.keys.filter(_.endsWith(".affiliations")).toVector
    assertEquals(affiliationRefs.size, 2)
    val accepted = response(requestWithComputedSource).copy(reasonCodes = Vector("affiliation_overlap"), evidenceRefs = affiliationRefs)
    assert(Adjudication.validate(requestWithComputedSource, accepted).isRight)
  }

  test("the adjudication response schema requires endpoint IDs and known reason codes") {
    val schema = ujson.read(Files.readString(Paths.get("modules/entity-resolution/src/main/resources/adjudication-response.schema.json"))).obj
    val required = schema("required").arr.map(_.str).toSet
    assert(Set("candidateId", "decision", "confidence", "reasonCodes", "evidenceRefs", "sourceId", "targetId").subsetOf(required))
    val reasonItems = schema("properties").obj("reasonCodes").obj("items").obj
    val reasons = reasonItems.get("enum").toVector.flatMap(_.arr.map(_.str)).toSet
    assert(Set("name_match", "coauthor_overlap", "affiliation_overlap", "identifier_agreement", "bibliographic_agreement", "insufficient_evidence").subsetOf(reasons))
    assert(!reasons.contains("supported"))
    assertEquals(schema("additionalProperties").bool, false)
  }

  test("zero-confidence abstention is valid when endpoint IDs are retained") {
    val req = request()
    val raw = wireResponse(AdjudicationResponse(req.candidateId, AdjudicationDecision.Abstain, 0d, Vector("insufficient_evidence"), Vector.empty, Some(req.sourceId), Some(req.targetId)))
    assert(Adjudication.parseAndValidate(req, raw).isRight)
  }

  test("response byte cap is strict even when every evidence reference is otherwise valid") {
    val key = sourceTitleKey
    val hugeRequest = request().copy(evidenceRefs = Vector.fill(1200)(key))
    val hugeResponse = response(hugeRequest).copy(evidenceRefs = Vector.fill(1200)(key))
    assert(wireResponse(hugeResponse).getBytes(StandardCharsets.UTF_8).length > ResolutionPolicy().maxResponseBytes)
    assertEquals(Adjudication.parseAndValidate(hugeRequest, wireResponse(hugeResponse)), Left("response-byte-limit"))
  }

  test("a structurally valid oversized cached response cannot bypass the configured byte cap") {
    val leftWork = WorkRecord(
      sourceId,
      SourceType.Crossref,
      sourceId,
      "Cached Phase 4 title",
      "cached phase 4 title",
      Some(2024),
      None,
      Some("10.1234/phase5.cache.left"),
      None,
      Vector.empty,
      None,
      Provenance(SourceType.Crossref, "crossref", "cache-left", "phase5", None, 1, runId, "test", "phase5-provisional-v3", Vector.empty, "2026-01-01T00:00:00Z")
    )
    val rightWork = leftWork.copy(
      workId = targetId,
      sourceRecordId = targetId,
      doi = Some("10.1234/phase5.cache.right"),
      provenance = leftWork.provenance.copy(sourceRecordId = "cache-right")
    )
    val sourceContext = Phase4SourceContext(Vector(leftWork, rightWork), Vector.empty, Vector.empty)
    val c = MatchCandidate(
      "candidate:cachecap:" + ("c" * 64),
      MatchEntityType.Work,
      sourceId,
      targetId,
      Some(sourceId),
      None,
      Some(targetId),
      None,
      Map("policy_score" -> .5d, "eligibility_flag" -> 1d, "titleSimilarity" -> 1d, "yearAgreement" -> 1d),
      "phase5-features-v2",
      "phase5-provisional-v2",
      Provenance(SourceType.ScholarChain, "phase5-cli", "cache-cap", "phase5", None, 1, runId, "test", "phase5-provisional-v2", Vector.empty, "2026-01-01T00:00:00Z")
    )
    val req = Adjudication.requestFor(c, Some(sourceContext))
    val sourceTitle = s"work.$sourceId.title"
    val targetTitle = s"work.$targetId.title"
    val sourceYear = s"work.$sourceId.year"
    val targetYear = s"work.$targetId.year"
    val validResponse = AdjudicationResponse(
      c.candidateId,
      AdjudicationDecision.Accept,
      .9d,
      Vector("bibliographic_agreement"),
      Vector(sourceTitle, targetTitle, sourceYear, targetYear),
      Some(c.sourceRef),
      Some(c.targetRef)
    )
    assert(Adjudication.validate(req, validResponse).isRight)
    val cachedResponse = AdjudicationResponse(
      c.candidateId,
      AdjudicationDecision.Accept,
      .9d,
      Vector("bibliographic_agreement"),
      Vector.fill(128)(sourceTitle) ++ Vector(targetTitle, sourceYear, targetYear),
      Some(c.sourceRef),
      Some(c.targetRef)
    )
    val policy = ResolutionPolicy(maxResponseBytes = 256)
    assert(write(cachedResponse).getBytes(StandardCharsets.UTF_8).length > policy.maxResponseBytes)
    val cache = AdjudicationCache.empty
    val key = AdjudicationCacheKey(Adjudication.canonicalRequestHash(req), "prompt-a", "model-a", policy.version)
    cache.put(CachedAdjudication(key, cachedResponse, "synthetic-oversized-cache"))
    val result = Adjudication.run(Vector(c), ResolutionContext(policy, runId, cache = cache, sourceContext = Some(sourceContext)))
    assert(result.isEmpty, "oversized cached responses must be discarded before they can adjudicate")
  }

  test("global request budget limits retries across cases") {
    var calls = 0
    val invalid = new Adjudicator {
      override def adjudicate(request: AdjudicationRequest): Either[String, AdjudicationResponse] = {
        calls += 1
        Left("synthetic-failure")
      }
    }
    val candidates = (1 to 3).map { n =>
      MatchCandidate(
        f"candidate:budget:$n%064x",
        MatchEntityType.Researcher,
        s"mention:phase5-budget-left-$n",
        s"mention:phase5-budget-right-$n",
        None,
        Some(s"mention:phase5-budget-left-$n"),
        None,
        Some(s"mention:phase5-budget-right-$n"),
        Map("policy_score" -> .5d, "eligibility_flag" -> 1d),
        "phase5-test-features",
        "phase5-test-policy",
        Provenance(SourceType.ScholarChain, "phase5-cli", s"budget-$n", "phase5", None, 1, runId, "test", "phase5", Vector.empty, "2026-01-01T00:00:00Z")
      )
    }.toVector
    val policy = ResolutionPolicy(maxAdjudicationCases = 3, maxRetries = 2, maxGlobalRequests = 2, adjudicationBand = .1d)
    val result = Adjudication.run(candidates, ResolutionContext(policy, runId, adjudicator = invalid))
    assertEquals(calls, 2)
    assert(result.isEmpty)
  }
}
