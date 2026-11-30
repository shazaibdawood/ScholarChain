package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.zip.GZIPInputStream
import java.security.MessageDigest
import java.util.UUID
import java.text.Normalizer as JNormalizer
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import upickle.default.*
import com.typesafe.config.ConfigFactory

/** Phase 5 identity policy.  Values are provisional until a versioned human gold set exists. */
final case class ResolutionPolicy(
    version: String = "phase5-provisional-v4",
    featureVersion: String = "phase5-features-v3",
    acceptedThreshold: Double = 0.90,
    rejectedThreshold: Double = 0.30,
    adjudicationBand: Double = 0.10,
    maxAdjudicationCases: Int = 100,
    maxRetries: Int = 2,
    maxGlobalRequests: Int = 100,
    maxResponseBytes: Int = 16384,
    minAdjudicationBand: Double = 0d,
    maxAdjudicationBand: Double = 0.10d
) {
  require(version.nonEmpty && featureVersion.nonEmpty)
  require(rejectedThreshold >= 0 && rejectedThreshold < acceptedThreshold && acceptedThreshold <= 1)
  require(
    adjudicationBand >= 0 && adjudicationBand <= 1 && minAdjudicationBand >= 0 && maxAdjudicationBand >= minAdjudicationBand && maxAdjudicationBand <= 1 && maxAdjudicationCases >= 0 && maxRetries >= 0 && maxGlobalRequests >= 0 && maxResponseBytes > 0
  )
}
object ResolutionPolicy {
  def load(path: Path): ResolutionPolicy = {
    val c = ConfigFactory.parseFile(path.toFile).resolve()
    ResolutionPolicy(
      c.getString("policyVersion"),
      c.getString("featureVersion"),
      c.getDouble("acceptedThreshold"),
      c.getDouble("rejectedThreshold"),
      c.getDouble("adjudicationBand"),
      c.getInt("maxAdjudicationCases"),
      c.getInt("maxRetries"),
      c.getInt("maxGlobalRequests"),
      c.getInt("maxResponseBytes"),
      c.getDouble("minAdjudicationBand"),
      c.getDouble("maxAdjudicationBand")
    )
  }
}

object Normalization {
  def text(value: String): String =
    JNormalizer
      .normalize(Option(value).getOrElse(""), JNormalizer.Form.NFKC)
      .toLowerCase(java.util.Locale.ROOT)
      .replaceAll("[\\p{Punct}]", " ")
      .replaceAll("\\s+", " ")
      .trim
  def compact(value: String): String = text(value).replace(" ", "")

  /** DOI canonicalization preserves DOI separators; only prefixes and case are normalized. */
  def doi(value: String): String = Option(value)
    .getOrElse("")
    .trim
    .replaceFirst("(?i)^doi:\\s*", "")
    .replaceFirst("(?i)^https?://(dx\\.)?doi\\.org/", "")
    .toLowerCase(java.util.Locale.ROOT)
  def initials(value: String): String =
    text(value).split(" ").filter(_.nonEmpty).map(_.head).mkString
  def identifierKind(key: String): String = text(key).replace(" ", "_").replace("-", "_") match {
    case "doi" | "doi_id"                                                     => "doi"
    case "arxiv" | "arxiv_id"                                                 => "arxiv"
    case "orcid"                                                              => "orcid"
    case "openalex" | "openalex_work" | "openalex_id"                         => "openalex-work"
    case "openalex_author" | "openalex_author_id"                             => "openalex-author"
    case "semantic_scholar" | "semantic_scholar_work" | "semantic_scholar_id" =>
      "semantic-scholar-work"
    case "semantic_scholar_author" | "semantic_scholar_author_id" => "semantic-scholar-author"
    case "repository" | "repository_url" | "url"                  => "repository"
    case other                                                    => other
  }
  def identifier(kind: String, value: String): String = identifierKind(kind) match {
    case "doi"        => doi(value)
    case "orcid"      => compact(value).replace("orcid", "")
    case "repository" =>
      Option(value).getOrElse("").trim.toLowerCase(java.util.Locale.ROOT).replaceAll("/$", "")
    case _ => compact(value)
  }
  def pair(a: String, b: String): (String, String) = if (a <= b) (a, b) else (b, a)
}

final case class ResolutionContext(
    policy: ResolutionPolicy = ResolutionPolicy(),
    runId: String,
    promptVersion: String = "none",
    modelVersion: String = "none",
    adjudicator: Adjudicator = UnavailableAdjudicator,
    cache: AdjudicationCache = AdjudicationCache.empty,
    sourceContext: Option[Phase4SourceContext] = None
)
final case class HumanReviewItem(
    pairId: String,
    entityType: MatchEntityType,
    sourceId: String,
    targetId: String,
    reasonCodes: Vector[String],
    featureValues: Map[String, Double],
    humanDecision: Option[String] = None,
    rationale: Option[String] = None
) derives ReadWriter
final case class DecisionTrace(
    candidateId: String,
    aliasCandidateIds: Vector[String],
    entityType: MatchEntityType,
    sourceId: String,
    targetId: String,
    computedFeatures: Map[String, Double],
    ruleScore: Double,
    path: String,
    policyVersion: String,
    featureVersion: String,
    provenanceRefs: Vector[String]
) derives ReadWriter
final case class ResolutionBatch(
    accepted: Vector[MatchDecision],
    rejected: Vector[MatchDecision],
    unresolved: Vector[MatchDecision],
    conflicts: Vector[MatchDecision],
    humanQueue: Vector[HumanReviewItem],
    duplicateOccurrences: Int,
    retainedCandidates: Vector[MatchCandidate],
    originalCandidates: Vector[MatchCandidate] = Vector.empty,
    candidateAliases: Map[String, Vector[String]] = Map.empty,
    auditTrace: Vector[DecisionTrace] = Vector.empty
) derives ReadWriter
final case class CliResolutionOutput(
    accepted: Vector[MatchDecision],
    rejected: Vector[MatchDecision],
    unresolved: Vector[MatchDecision],
    conflicts: Vector[MatchDecision],
    humanQueue: Vector[HumanReviewItem],
    duplicateOccurrences: Int,
    retainedCandidates: Vector[MatchCandidate],
    policyVersion: String,
    runId: String,
    originalCandidates: Vector[MatchCandidate] = Vector.empty,
    candidateAliases: Map[String, Vector[String]] = Map.empty,
    auditTrace: Vector[DecisionTrace] = Vector.empty
) derives ReadWriter
final case class Phase4ArtifactRecord(
    kind: String,
    sourcePath: String,
    lineNumber: Long,
    json: String
) derives ReadWriter
final case class Phase4LoadResult(
    candidates: Vector[MatchCandidate],
    sourceRecords: Vector[Phase4ArtifactRecord],
    errors: Vector[String],
    bytesRead: Long,
    recordsRead: Long
)
final case class Phase4Metadata(
    workId: String,
    rawIdentifiers: Map[String, String],
    provenance: Provenance,
    citationNeighborhood: Vector[String] = Vector.empty
) derives ReadWriter
final case class Phase4Profile(
    mention: AuthorMention,
    sourceIdentifier: String,
    rawIdentifiers: Map[String, String],
    provenance: Provenance
) derives ReadWriter
final case class Phase4ExactIndex(identifier: String, refs: Vector[String], conflict: Boolean)
    derives ReadWriter
final case class Phase4SourceContext(
    works: Vector[WorkRecord],
    mentions: Vector[AuthorMention],
    profiles: Vector[Phase4Profile],
    researchers: Vector[CanonicalResearcher],
    metadata: Vector[Phase4Metadata],
    exactIndex: Vector[Phase4ExactIndex],
    blockReports: Vector[Phase4ArtifactRecord],
    coauthorNames: Map[String, Vector[String]] = Map.empty
)
object Phase4SourceContext {

  /** Compatibility constructor for the accepted Phase 4 three-vector interface. */
  def apply(
      works: Vector[WorkRecord],
      mentions: Vector[AuthorMention],
      researchers: Vector[CanonicalResearcher]
  ): Phase4SourceContext =
    new Phase4SourceContext(
      works,
      mentions,
      Vector.empty,
      researchers,
      Vector.empty,
      Vector.empty,
      Vector.empty
    )
}

object Resolver {
  private def hash(s: String): String = MessageDigest
    .getInstance("SHA-256")
    .digest(s.getBytes(StandardCharsets.UTF_8))
    .map(b => f"$b%02x")
    .mkString
  private def key(c: MatchCandidate): (MatchEntityType, String, String) = {
    val (a, b) = Normalization.pair(c.sourceRef, c.targetRef); (c.entityType, a, b)
  }
  private def aliasKey(k: (MatchEntityType, String, String)): String = s"${k._1}|${k._2}|${k._3}"
  private def decision(
      c: MatchCandidate,
      context: ResolutionContext,
      outcome: MatchOutcome,
      score: Double,
      reasons: Vector[String],
      path: String
  ): MatchDecision =
    MatchDecision(
      c.sourceRef,
      c.targetRef,
      c.features ++ Map("policy_score" -> score),
      outcome,
      score,
      reasons :+ s"path:$path",
      context.policy.version,
      context.runId,
      c.provenance
    )

  def resolve(candidates: Vector[MatchCandidate], context: ResolutionContext): ResolutionBatch = {
    val structural = candidates
      .groupBy(_.candidateId)
      .view
      .mapValues(
        _.map(c =>
          (
            c.entityType,
            c.sourceRef,
            c.targetRef,
            c.sourceWorkId,
            c.sourceMentionId,
            c.targetWorkId,
            c.targetMentionId,
            c.featureVersion,
            c.policyVersion
          )
        ).distinct
      )
      .toMap
    val candidateCollisions = structural.collect {
      case (id, variants) if variants.size > 1 => id
    }.toSet
    val candidateVariants = candidates
      .groupBy(_.candidateId)
      .collect { case (id, xs) if xs.map(_.features).distinct.size > 1 => id }
      .toSet
    val grouped = candidates.groupBy(key)
    val retained =
      grouped.values.toVector.sortBy(_.head.candidateId).map(_.sortBy(_.candidateId).head)
    val featurePairs = retained.map(c =>
      c -> context.sourceContext
        .map(FeatureEngineering.fromContext(c, _))
        .getOrElse(FeatureEngineering.forCandidate(c))
    )
    val contextual = featurePairs.map { case (c, f) => c.copy(features = f.values) }
    val featureById = featurePairs.map { case (c, f) => c.candidateId -> f }.toMap
    val duplicateCount = candidates.size - retained.size
    val eligible = contextual.filter { c =>
      val fv = featureById(c.candidateId);
      val conflict =
        fv.path == "conflict" || fv.values.getOrElse("authoritative_id_conflict", 0d) > 0d
      !conflict && !candidateCollisions.contains(c.candidateId) && !candidateVariants.contains(
        c.candidateId
      ) && Adjudication.eligible(fv, context.policy)
    }
    val adjudications = Adjudication.run(eligible, context)
    val aliases = candidates
      .groupBy(key)
      .view
      .map { case (k, xs) => aliasKey(k) -> xs.map(_.candidateId).distinct.sorted }
      .toMap
    val all: Vector[(MatchDecision, Option[HumanReviewItem], DecisionTrace)] = contextual.map { c =>
      val variants = grouped(key(c))
      val variantConflict = variants.groupBy(_.candidateId).exists { case (_, sameId) =>
        sameId.map(_.features).distinct.size > 1
      }
      val fv = featureById(c.candidateId); val score = fv.values.getOrElse("policy_score", 0d)
      val authoritativeConflict = c.features.exists { case (k, v) =>
        k.toLowerCase.contains("conflict") && v > 0
      }
      val candidateConflict =
        candidateCollisions.contains(c.candidateId) || candidateVariants.contains(c.candidateId)
      val conflict = variantConflict || authoritativeConflict || candidateConflict
      val adjudicated = adjudications.get(c.candidateId)
      val sourceMissing = fv.values.getOrElse("source_context_missing", 0d) > 0d || fv.values
        .getOrElse("unresolved_flag", 0d) > 0d || fv.values.getOrElse("eligibility_flag", 0d) <= 0d
      val out =
        if (conflict) MatchOutcome.Conflict
        else if (
          sourceMissing && fv.path != "exact-identifier" && fv.path != "deterministic-bibliographic"
        ) MatchOutcome.Unresolved
        else
          adjudicated match {
            case Some(r) if r.decision == AdjudicationDecision.Accept => MatchOutcome.Accepted
            case Some(r) if r.decision == AdjudicationDecision.Reject => MatchOutcome.Rejected
            case _ if score >= context.policy.acceptedThreshold       => MatchOutcome.Accepted
            case _ if score <= context.policy.rejectedThreshold       => MatchOutcome.Rejected
            case _                                                    => MatchOutcome.Unresolved
          }
      val adjudicationReasons = adjudicated.toVector.flatMap(r =>
        r.reasonCodes ++ r.evidenceRefs.map(e =>
          s"evidence:$e"
        ) ++ (if (r.decision == AdjudicationDecision.Abstain) Vector("adjudication-abstain")
              else Vector.empty)
      ) ++ (if (eligible.exists(_.candidateId == c.candidateId) && adjudicated.isEmpty)
              Vector("adjudication-unavailable-or-invalid")
            else Vector.empty)
      val effectiveScore = adjudicated.map(_.confidence).getOrElse(score)
      val tracedCandidate =
        if (adjudicated.nonEmpty) c.copy(features = c.features.updated("policy_rule_score", score))
        else c
      val d = decision(
        tracedCandidate,
        context,
        out,
        effectiveScore,
        Vector(
          s"candidate-id:${c.candidateId}",
          s"entity-type:${c.entityType}",
          s"variant-count:${variants.size}"
        ) ++ adjudicationReasons ++ (if (candidateCollisions.contains(c.candidateId))
                                       Vector("candidate-id-collision")
                                     else
                                       Vector.empty) ++ (if (
                                                           candidateVariants.contains(c.candidateId)
                                                         ) Vector("candidate-variant-conflict")
                                                         else
                                                           Vector.empty) ++ (if (
                                                                               authoritativeConflict
                                                                             )
                                                                               Vector(
                                                                                 "authoritative-conflict"
                                                                               )
                                                                             else Vector.empty),
        if (adjudicated.nonEmpty) "llm-adjudicated" else fv.path
      )
      val queue =
        if (out == MatchOutcome.Unresolved || out == MatchOutcome.Conflict)
          Some(
            HumanReviewItem(
              hash(c.entityType.toString + c.sourceRef + c.targetRef),
              c.entityType,
              c.sourceRef,
              c.targetRef,
              d.reasonCodes,
              d.features
            )
          )
        else None
      val trace = DecisionTrace(
        c.candidateId,
        aliases.getOrElse(aliasKey(key(c)), Vector.empty),
        c.entityType,
        c.sourceRef,
        c.targetRef,
        fv.values,
        score,
        if (adjudicated.nonEmpty) "llm-adjudicated" else fv.path,
        context.policy.version,
        context.policy.featureVersion,
        (Vector(
          c.provenance.sourceRecordId
        ) ++ c.provenance.sourceUri.toVector ++ c.provenance.parentIds).distinct
      )
      (d, queue, trace)
    }
    val decisions = all.map(_._1);
    ResolutionBatch(
      decisions.filter(_.decision == MatchOutcome.Accepted),
      decisions.filter(_.decision == MatchOutcome.Rejected),
      decisions.filter(_.decision == MatchOutcome.Unresolved),
      decisions.filter(_.decision == MatchOutcome.Conflict),
      all.flatMap(_._2),
      duplicateCount,
      contextual,
      candidates,
      aliases,
      all.map(_._3)
    )
  }
}

/** Stable public facade used by downstream Phase 5 runners. */
object Phase5Resolver {
  def resolve(candidates: Vector[MatchCandidate], context: ResolutionContext): ResolutionBatch =
    Resolver.resolve(candidates, context)
}

/** Small local entry point for explicit manifests; it never contacts a model or mutates inputs. */
object LocalResolverCli {
  def main(args: Array[String]): Unit = {
    val input = args.sliding(2, 1).collectFirst { case Array("--input", p) => Path.of(p) }.toSeq
    val output = args.sliding(2, 1).collectFirst { case Array("--output", p) => Path.of(p) }
    val policyPath = args.sliding(2, 1).collectFirst { case Array("--policy", p) => Path.of(p) }
    val runId = args
      .sliding(2, 1)
      .collectFirst { case Array("--run-id", v) => v }
      .getOrElse(s"run-${UUID.randomUUID()}")
    require(
      input.nonEmpty && output.nonEmpty,
      "usage: --input <artifact> --output <json> [--run-id <run-id>]"
    )
    require(Identifiers.validRun(runId), s"invalid run id: $runId")
    require(!Files.exists(output.get), s"refusing to overwrite existing output: ${output.get}")
    Phase4Loader.loadArtifacts(input) match {
      case Left(error)   => throw IllegalArgumentException(error)
      case Right(loaded) =>
        val context = Phase4Loader.typedContext(loaded) match {
          case Right(value) => Some(value);
          case Left(error)  => throw IllegalArgumentException(error)
        }
        val policy = policyPath.map(ResolutionPolicy.load).getOrElse(ResolutionPolicy())
        val batch = Resolver.resolve(
          loaded.candidates,
          ResolutionContext(policy = policy, runId = runId, sourceContext = context)
        )
        val json = write(
          CliResolutionOutput(
            batch.accepted,
            batch.rejected,
            batch.unresolved,
            batch.conflicts,
            batch.humanQueue,
            batch.duplicateOccurrences,
            batch.retainedCandidates,
            policy.version,
            runId,
            batch.originalCandidates,
            batch.candidateAliases,
            batch.auditTrace
          )
        )
        Files.writeString(output.get, json, StandardCharsets.UTF_8)
    }
  }

}
