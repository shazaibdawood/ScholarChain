package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import scala.util.control.NonFatal
import upickle.default.*

final case class AdjudicationRequest(
    candidateId: String,
    entityType: String,
    sourceId: String,
    targetId: String,
    features: Map[String, Double],
    evidenceRefs: Vector[String],
    sourceEvidence: Map[String, String] = Map.empty
) derives ReadWriter
enum AdjudicationDecision derives ReadWriter { case Accept, Reject, Abstain }
final case class AdjudicationResponse(
    candidateId: String,
    decision: AdjudicationDecision,
    confidence: Double,
    reasonCodes: Vector[String],
    evidenceRefs: Vector[String],
    sourceId: Option[String] = None,
    targetId: Option[String] = None
) derives ReadWriter
trait Adjudicator {
  def adjudicate(request: AdjudicationRequest): Either[String, AdjudicationResponse]
}
object UnavailableAdjudicator extends Adjudicator {
  def adjudicate(request: AdjudicationRequest) = Left("adjudication-unavailable")
}
final case class AdjudicationCacheKey(
    inputHash: String,
    promptVersion: String,
    modelVersion: String,
    policyVersion: String
) derives ReadWriter
final case class CachedAdjudication(
    key: AdjudicationCacheKey,
    response: AdjudicationResponse,
    provenance: String
) derives ReadWriter
final class AdjudicationCache private (
    private var entries: Map[AdjudicationCacheKey, CachedAdjudication]
) {
  def get(k: AdjudicationCacheKey): Option[CachedAdjudication] = entries.get(k)
  def put(value: CachedAdjudication): Unit = entries = entries.updated(value.key, value)
  def size: Int = entries.size
}
object AdjudicationCache { def empty: AdjudicationCache = new AdjudicationCache(Map.empty) }

object Adjudication {
  private val supportedReasons = Set(
    "name_match",
    "coauthor_overlap",
    "affiliation_overlap",
    "identifier_agreement",
    "bibliographic_agreement",
    "name_disagreement",
    "bibliographic_disagreement",
    "insufficient_evidence"
  )
  def eligible(feature: FeatureVector, policy: ResolutionPolicy): Boolean = {
    val score = feature.values.getOrElse("policy_score", 0d)
    val distance = math.min(score - policy.rejectedThreshold, policy.acceptedThreshold - score)
    feature.path != "conflict" && feature.values.getOrElse(
      "authoritative_id_conflict",
      0d
    ) <= 0d && feature.values.getOrElse(
      "eligibility_flag",
      0d
    ) > 0d && score > policy.rejectedThreshold && score < policy.acceptedThreshold && distance >= policy.minAdjudicationBand && distance <= math
      .min(policy.adjudicationBand, policy.maxAdjudicationBand)
  }
  private val reasonCode = "^[a-z][a-z0-9_.-]{1,63}$".r
  def canonicalRequestHash(request: AdjudicationRequest): String = {
    val canonical =
      (Vector(request.candidateId, request.entityType, request.sourceId, request.targetId) ++
        request.features.toVector.sortBy(_._1).map { case (k, v) => s"f:$k=$v" } ++
        request.sourceEvidence.toVector.sortBy(_._1).map { case (k, v) =>
          s"s:$k=${v.replace("\\", "\\\\").replace("|", "\\|")}"
        } ++
        request.evidenceRefs.sorted.map(x => s"e:$x")).mkString("|")
    MessageDigest
      .getInstance("SHA-256")
      .digest(canonical.getBytes(StandardCharsets.UTF_8))
      .map(b => f"$b%02x")
      .mkString
  }
  def validate(
      request: AdjudicationRequest,
      response: AdjudicationResponse,
      maxBytes: Int = 16384
  ): Either[String, AdjudicationResponse] =
    if (
      maxBytes <= 0 || maxBytes > 16384 || write(response)
        .getBytes(StandardCharsets.UTF_8)
        .length > maxBytes
    ) Left("response-byte-limit")
    else if (response.candidateId != request.candidateId) Left("candidate-id-mismatch")
    else if (
      response.sourceId
        .exists(_ != request.sourceId) || response.targetId.exists(_ != request.targetId)
    ) Left("source-target-mismatch")
    else if (response.sourceId.isEmpty || response.targetId.isEmpty) Left("missing-source-target")
    else if (!response.confidence.isFinite || response.confidence < 0 || response.confidence > 1)
      Left("invalid-confidence")
    else if (
      response.reasonCodes.isEmpty || !response.reasonCodes.forall(
        _.matches("^[a-z][a-z0-9_.-]{1,63}$")
      )
    ) Left("invalid-reason-codes")
    else if (!response.reasonCodes.forall(supportedReasons.contains))
      Left("unsupported-reason-code")
    else if (response.decision != AdjudicationDecision.Abstain && response.evidenceRefs.isEmpty)
      Left("missing-evidence-reference")
    else if (!response.evidenceRefs.forall(request.evidenceRefs.contains))
      Left("unsupported-evidence-reference")
    else if (
      response.decision != AdjudicationDecision.Abstain && request.sourceEvidence.nonEmpty && !response.evidenceRefs
        .exists(request.sourceEvidence.contains)
    )
      Left("missing-source-evidence-citation")
    else if (
      response.decision == AdjudicationDecision.Abstain && response.reasonCodes != Vector(
        "insufficient_evidence"
      )
    ) Left("invalid-abstention-reason")
    else if (
      response.decision == AdjudicationDecision.Accept && response.reasonCodes.exists(
        Set("name_disagreement", "bibliographic_disagreement")
      )
    ) Left("wrong-decision-reason")
    else if (
      response.decision == AdjudicationDecision.Reject && response.reasonCodes.exists(
        Set(
          "name_match",
          "coauthor_overlap",
          "affiliation_overlap",
          "identifier_agreement",
          "bibliographic_agreement"
        )
      )
    ) Left("wrong-decision-reason")
    else if (
      response.decision != AdjudicationDecision.Abstain && response.reasonCodes.contains(
        "insufficient_evidence"
      )
    ) Left("unsupported-source-claim")
    else if (
      response.decision != AdjudicationDecision.Abstain && !response.reasonCodes
        .forall(r => reasonSupported(r, request, response))
    ) Left("unsupported-source-claim")
    else Right(response)

  private def reasonSupported(
      reason: String,
      request: AdjudicationRequest,
      response: AdjudicationResponse
  ): Boolean = {
    def cited(suffixes: Set[String]): Boolean = {
      suffixes.forall { suffix =>
        def side(id: String): Boolean =
          Vector(s"work.$id$suffix", s"mention.$id$suffix").exists { key =>
            request.sourceEvidence.get(key).exists(_.trim.nonEmpty) && response.evidenceRefs
              .contains(key)
          }
        side(request.sourceId) && side(request.targetId)
      }
    }
    reason match {
      case "name_match" =>
        request.features.get("nameSimilarity").exists(_ >= .8) && cited(Set(".name"))
      case "name_disagreement" =>
        request.features.get("nameSimilarity").exists(_ <= .2) && cited(Set(".name"))
      case "coauthor_overlap" =>
        request.features.get("coauthorJaccard").exists(_ > 0d) && cited(Set(".coauthors"))
      case "affiliation_overlap" =>
        request.features.get("affiliationOverlap").exists(_ > 0d) && cited(Set(".affiliations"))
      case "identifier_agreement" =>
        request.features.exists { case (k, v) =>
          k.startsWith("identifier_agreement_") && v > 0d
        } && cited(Set(".ids", ".doi", ".orcid"))
      case "bibliographic_agreement" =>
        request.features.get("titleSimilarity").exists(_ >= .8) && request.features
          .get("yearAgreement")
          .exists(_ > 0d) && cited(Set(".title")) && cited(Set(".year"))
      case "bibliographic_disagreement" =>
        (request.features.get("titleSimilarity").exists(_ <= .2) || request.features
          .get("yearDistance")
          .exists(_ > 1d)) && (if (request.features.get("titleSimilarity").exists(_ <= .2))
                                 cited(Set(".title"))
                               else cited(Set(".year")))
      case "insufficient_evidence" => false
      case _                       => false
    }
  }

  def parseAndValidate(
      request: AdjudicationRequest,
      json: String,
      maxBytes: Int = 16384
  ): Either[String, AdjudicationResponse] =
    if (
      maxBytes <= 0 || maxBytes > 16384 || json.getBytes(StandardCharsets.UTF_8).length > maxBytes
    ) Left("response-byte-limit")
    else
      try {
        val obj = ujson.read(json).obj
        val allowed = Set(
          "candidateId",
          "decision",
          "confidence",
          "reasonCodes",
          "evidenceRefs",
          "sourceId",
          "targetId"
        )
        if (obj.keySet.diff(allowed).nonEmpty) Left("unexpected-fields")
        else {
          val rawDecision = obj.get("decision").map(_.str).getOrElse("")
          val d = rawDecision match {
            case "accept"  => AdjudicationDecision.Accept
            case "reject"  => AdjudicationDecision.Reject
            case "abstain" => AdjudicationDecision.Abstain
            case _         => return Left("invalid-decision")
          }
          val response = AdjudicationResponse(
            obj("candidateId").str,
            d,
            obj("confidence").num,
            obj("reasonCodes").arr.map(_.str).toVector,
            obj("evidenceRefs").arr.map(_.str).toVector,
            obj.get("sourceId").map(_.str),
            obj.get("targetId").map(_.str)
          )
          validate(request, response, maxBytes)
        }
      } catch { case NonFatal(_) => Left("malformed-json") }

  def requestFor(
      candidate: MatchCandidate,
      context: Option[Phase4SourceContext] = None
  ): AdjudicationRequest = {
    val refs = (Vector(
      candidate.candidateId,
      candidate.sourceRef,
      candidate.targetRef
    ) ++ candidate.provenance.parentIds ++ candidate.provenance.sourceUri.toVector).distinct
    val evidence = context.toVector
      .flatMap { c =>
        val works = c.works.filter(w =>
          Set(candidate.sourceWorkId.getOrElse(""), candidate.targetWorkId.getOrElse(""))
            .contains(w.workId)
        )
        val mentions = c.mentions.filter(m =>
          Set(
            candidate.sourceMentionId.getOrElse(candidate.sourceRef),
            candidate.targetMentionId.getOrElse(candidate.targetRef)
          ).contains(m.mentionId)
        )
        works.flatMap(w =>
          Vector(
            "work." + w.workId + ".title" -> w.title,
            "work." + w.workId + ".year" -> w.year.map(_.toString).getOrElse(""),
            "work." + w.workId + ".doi" -> w.doi.getOrElse(""),
            "work." + w.workId + ".sourceRecordId" -> w.sourceRecordId,
            "work." + w.workId + ".sourceUri" -> w.provenance.sourceUri.getOrElse("")
          )
        ) ++ mentions.flatMap(m =>
          Vector(
            "mention." + m.mentionId + ".name" -> m.displayName,
            "mention." + m.mentionId + ".affiliations" -> m.affiliations.sorted.mkString("|"),
            "mention." + m.mentionId + ".ids" -> m.externalIds.toVector.sortBy(_._1).mkString("|"),
            "mention." + m.mentionId + ".coauthors" -> c.coauthorNames
              .getOrElse(m.mentionId, Vector.empty)
              .sorted
              .mkString("|"),
            "mention." + m.mentionId + ".sourceRecordId" -> m.provenance.sourceRecordId,
            "mention." + m.mentionId + ".sourceUri" -> m.provenance.sourceUri.getOrElse("")
          )
        )
      }
      .toMap
      .filter(_._2.nonEmpty)
    AdjudicationRequest(
      candidate.candidateId,
      candidate.entityType.toString,
      candidate.sourceRef,
      candidate.targetRef,
      candidate.features,
      (refs ++ evidence.keys).distinct.sorted,
      evidence
    )
  }

  /** Runs only the bounded ambiguity band. Failures remain unresolved and are never guessed. */
  def run(
      candidates: Vector[MatchCandidate],
      context: ResolutionContext
  ): Map[String, AdjudicationResponse] = {
    val budget = candidates.take(context.policy.maxAdjudicationCases)
    var requests = 0
    budget.flatMap { c =>
      if (requests >= context.policy.maxGlobalRequests) None
      else {
        val request = requestFor(c, context.sourceContext)
        val inputHash = canonicalRequestHash(request)
        val cacheKey = AdjudicationCacheKey(
          inputHash,
          context.promptVersion,
          context.modelVersion,
          context.policy.version
        )
        context.cache
          .get(cacheKey)
          .flatMap(cached =>
            if (
              write(cached.response)
                .getBytes(StandardCharsets.UTF_8)
                .length <= context.policy.maxResponseBytes
            )
              validate(
                request,
                cached.response,
                math.min(context.policy.maxResponseBytes, 16384)
              ).toOption
            else None
          )
          .orElse {
            var tries = 0; var result: Option[AdjudicationResponse] = None
            while (
              tries <= context.policy.maxRetries && result.isEmpty && requests < context.policy.maxGlobalRequests
            ) {
              requests += 1
              context.adjudicator.adjudicate(request) match {
                case Right(response) =>
                  val encoded = write(response)
                  if (
                    encoded
                      .getBytes(StandardCharsets.UTF_8)
                      .length <= context.policy.maxResponseBytes
                  )
                    Adjudication.validate(
                      request,
                      response,
                      math.min(context.policy.maxResponseBytes, 16384)
                    ) match {
                      case Right(valid) => result = Some(valid); case Left(_) => ()
                    }
                case Left(_) => ()
              }
              tries += 1
            }
            result.foreach(r =>
              context.cache.put(
                CachedAdjudication(
                  cacheKey,
                  r,
                  s"prompt=${context.promptVersion};model=${context.modelVersion}"
                )
              )
            )
            result
          }
          .map(c.candidateId -> _)
      }
    }.toMap
  }
}
