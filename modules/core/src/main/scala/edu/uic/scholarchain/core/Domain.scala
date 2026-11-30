package edu.uic.scholarchain.core

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import java.nio.file.{Files, Path, StandardOpenOption}
import com.typesafe.config.{ConfigFactory, ConfigException}
import scala.jdk.CollectionConverters.*
import java.text.Normalizer
import scala.util.matching.Regex
import scala.util.control.NonFatal
import upickle.default.{ReadWriter, read, write}

/** Versioned, source-bearing contracts shared by every pipeline stage. */
object Schema { val Current = 1 }

enum SourceType derives ReadWriter {
  case Dblp, OpenAlex, Orcid, Crossref, SemanticScholar, Arxiv, ScholarChain
}
enum MatchOutcome derives ReadWriter { case Accepted, Rejected, Unresolved, Conflict }
enum EvidenceType derives ReadWriter {
  case SourceRecord, Metric, GraphPath, TextChunk, IdentityDecision, Community, GeneratedSummary
}
enum CollaborationMetric derives ReadWriter {
  case PublicationCount, DistinctCoauthorCount, TotalCoauthorOccurrences, AverageCoauthorsPerPaper,
    MaximumCoauthorsOnOnePaper, MaximumTeamSize, AverageTeamSize, WeightedDegree, ComponentSize,
    BridgeScore, Coreness
}
enum QueryOperation derives ReadWriter {
  case RankResearchers, TeamSize, DirectCollaborators, ShortestPath, Component, Community,
    BridgeRanking, TemporalComparison, TopicFilter, InstitutionFilter, SemanticContext
}
enum VerificationStatus derives ReadWriter {
  case Verified, PartiallySupported, Unsupported, Conflicting
}

/** Whether an answer is grounded, explicitly abstained, or needs user clarification. */
enum AnswerDisposition derives ReadWriter { case Answered, Abstained, ClarificationRequired }
enum RuntimeStageStatus derives ReadWriter { case Succeeded, Failed, Skipped, Partial }
enum ClaimFactType derives ReadWriter {
  case Metric, Identity, Publication, Path, Community, DescriptiveContext, Component
}

@upickle.implicits.serializeDefaults(true)
final case class ClaimPathHop(
    fromResearcherId: String,
    toResearcherId: String,
    supportingWorkIds: Vector[String],
    years: Vector[Int],
    edgeWeight: Option[Double],
    provenance: Provenance
) derives ReadWriter {
  require(provenance != null)
  require(
    Identifiers.validResearcherId(fromResearcherId) && Identifiers.validResearcherId(toResearcherId)
  )
  require(
    fromResearcherId != toResearcherId && supportingWorkIds.nonEmpty && supportingWorkIds.forall(
      Identifiers.validWorkId
    )
  )
  require(years.forall(y => y >= 0 && y <= 3000) && edgeWeight.forall(v => v.isFinite && v >= 0))
}

/** Machine-checkable factual payload; prose remains a presentation of these values. */
@upickle.implicits.serializeDefaults(true)
final case class ClaimFact(
    factType: ClaimFactType,
    researcherId: Option[String] = None,
    metric: Option[CollaborationMetric] = None,
    metricValue: Option[Double] = None,
    metricDefinitionVersion: Option[String] = None,
    window: Option[YearWindow] = None,
    runId: Option[String] = None,
    workId: Option[String] = None,
    title: Option[String] = None,
    pathResearcherIds: Vector[String] = Vector.empty,
    pathHops: Vector[ClaimPathHop] = Vector.empty,
    supportingWorkIds: Vector[String] = Vector.empty,
    communityId: Option[String] = None,
    sourceUri: Option[String] = None,
    descriptiveText: Option[String] = None,
    componentId: Option[String] = None
) derives ReadWriter {
  require(
    researcherId.forall(Identifiers.validResearcherId) && workId.forall(Identifiers.validWorkId)
  )
  require(metricValue.forall(_.isFinite) && metricDefinitionVersion.forall(_.trim.nonEmpty))
  require(
    runId.forall(Identifiers.validRun) && pathResearcherIds.forall(Identifiers.validResearcherId)
  )
  // Producer community/component leader keys may be canonical researcher IDs.
  require(
    supportingWorkIds.forall(Identifiers.validWorkId) && communityId.forall(id =>
      Identifiers.validCommunityId(id) || Identifiers.validResearcherId(id)
    )
  )
  require(
    componentId.forall(id => Identifiers.validComponentId(id) || Identifiers.validResearcherId(id))
  )
  require(title.forall(_.trim.nonEmpty))
  require(sourceUri.forall(uri => uri.trim.nonEmpty && uri.length <= 2048))
  require(descriptiveText.forall(text => text.trim.nonEmpty && text.length <= 4096))
  factType match {
    case ClaimFactType.Metric =>
      require(
        researcherId.nonEmpty && metric.nonEmpty && metricValue.nonEmpty && metricDefinitionVersion.nonEmpty && window.nonEmpty && runId.nonEmpty
      )
    case ClaimFactType.Identity    => require(researcherId.nonEmpty)
    case ClaimFactType.Publication => require(workId.nonEmpty && title.nonEmpty)
    case ClaimFactType.Path        =>
      require(
        pathResearcherIds.size >= 2 && pathResearcherIds.distinct.size == pathResearcherIds.size && runId.nonEmpty && window.nonEmpty && pathHops.size == pathResearcherIds.size - 1 && pathHops
          .zip(pathResearcherIds.sliding(2))
          .forall { case (hop, pair) =>
            hop.fromResearcherId == pair.head && hop.toResearcherId == pair.last && hop.provenance.runId == runId.get && hop.years
              .forall(year => year >= window.get.start && year <= window.get.end)
          }
      )
    case ClaimFactType.Community =>
      require(researcherId.nonEmpty && communityId.nonEmpty && window.nonEmpty && runId.nonEmpty)
    case ClaimFactType.Component =>
      require(researcherId.nonEmpty && componentId.nonEmpty && window.nonEmpty && runId.nonEmpty)
    // Untrusted descriptive context only; this type cannot represent numeric or graph proof.
    case ClaimFactType.DescriptiveContext =>
      require(runId.nonEmpty && sourceUri.nonEmpty && descriptiveText.nonEmpty)
  }
}

/** Explicit, bounded absence/failure detail; codes only, never raw payload or exception text. */
@upickle.implicits.serializeDefaults(true)
final case class MissingEvidence(kind: String, reason: String) derives ReadWriter {
  private val SafeCode = "[a-z][a-z0-9_.-]{0,63}"
  require(kind != null && kind.matches(SafeCode) && reason != null && reason.matches(SafeCode))
}

/** Token counts remain absent when a provider does not expose usage. */
@upickle.implicits.serializeDefaults(true)
final case class RuntimeTokenUsage(inputTokens: Option[Long], outputTokens: Option[Long])
    derives ReadWriter {
  require(inputTokens.forall(_ >= 0) && outputTokens.forall(_ >= 0))
}

@upickle.implicits.serializeDefaults(true)
final case class RuntimeStageOutcome(
    stage: String,
    status: RuntimeStageStatus,
    detailCode: Option[String] = None
) derives ReadWriter {
  require(
    stage.trim.nonEmpty && stage.length <= 128 && detailCode.forall(v =>
      v.nonEmpty && v.length <= 128
    )
  )
}

/** Explicit result envelope permits evidence-free abstention without fabricating a bundle. */
@upickle.implicits.serializeDefaults(true)
final case class AnswerOutcome(
    disposition: AnswerDisposition,
    response: Option[AnswerResponse],
    clarification: Option[String],
    reasonCode: Option[String],
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(schemaVersion == Schema.Current)
  require((disposition == AnswerDisposition.Answered) == response.nonEmpty)
  require(
    disposition != AnswerDisposition.ClarificationRequired || clarification.exists(_.trim.nonEmpty)
  )
  require(disposition == AnswerDisposition.ClarificationRequired || clarification.isEmpty)
  require(disposition == AnswerDisposition.Answered || reasonCode.exists(_.trim.nonEmpty))
}

/** Metric identity includes definition, graph run and requested time window. */
@upickle.implicits.serializeDefaults(true)
final case class MetricRunBinding(
    researcherId: String,
    metric: CollaborationMetric,
    metricDefinitionVersion: String,
    window: YearWindow,
    runId: String,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(schemaVersion == Schema.Current && Identifiers.validResearcherId(researcherId))
  require(
    metricDefinitionVersion.trim.nonEmpty && Identifiers.validRun(
      runId
    ) && provenance.runId == runId
  )
}

/** Observable runtime audit only; raw prompts and private reasoning are intentionally excluded. */
@upickle.implicits.serializeDefaults(true)
final case class RuntimeAuditRecord(
    requestId: String,
    traceId: String,
    queryId: String,
    queryPlan: Option[QueryPlan],
    resolvedResearcherIds: Vector[String],
    evidenceIds: Vector[String],
    metricBindings: Vector[MetricRunBinding],
    graphRunId: Option[String],
    promptVersions: Vector[String],
    modelVersions: Vector[String],
    tokenUsage: Option[RuntimeTokenUsage],
    latencyMillis: Long,
    stageOutcomes: Vector[RuntimeStageOutcome],
    verificationStatus: Option[VerificationStatus],
    answerHash: Option[String],
    disposition: AnswerDisposition,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current,
    @upickle.implicits.serializeDefaults(false)
    clarificationCandidateResearcherIds: Vector[String] = Vector.empty
) derives ReadWriter {
  require(schemaVersion == Schema.Current && requestId.trim.nonEmpty && traceId.trim.nonEmpty)
  require(
    Identifiers.validQueryId(queryId) && resolvedResearcherIds.forall(Identifiers.validResearcherId)
  )
  require(
    clarificationCandidateResearcherIds.size <= 32 &&
      clarificationCandidateResearcherIds.forall(Identifiers.validResearcherId) &&
      clarificationCandidateResearcherIds.distinct.size == clarificationCandidateResearcherIds.size &&
      clarificationCandidateResearcherIds.forall(id => !resolvedResearcherIds.contains(id))
  )
  require(
    evidenceIds.forall(Identifiers.validEvidenceId) && evidenceIds.distinct.size == evidenceIds.size
  )
  require(graphRunId.forall(Identifiers.validRun) && latencyMillis >= 0)
  require(promptVersions.forall(_.trim.nonEmpty) && modelVersions.forall(_.trim.nonEmpty))
  require(answerHash.forall(_.matches("[0-9a-f]{64}")))
}

@upickle.implicits.serializeDefaults(true)
final case class YearWindow(start: Int, end: Int, schemaVersion: Int = Schema.Current)
    derives ReadWriter {
  require(schemaVersion == Schema.Current, s"unsupported YearWindow schemaVersion=$schemaVersion")
  require(start >= 0 && end >= start, "invalid year window")
}

final case class Provenance(
    sourceType: SourceType,
    sourceName: String,
    sourceRecordId: String,
    snapshotVersion: String,
    sourceUri: Option[String],
    schemaVersion: Int,
    runId: String,
    derivation: String,
    policyVersion: String,
    parentIds: Vector[String],
    observedAt: String
) derives ReadWriter {
  require(schemaVersion == Schema.Current, s"unsupported provenance schemaVersion=$schemaVersion")
  require(
    sourceName.nonEmpty && sourceRecordId.nonEmpty && snapshotVersion.nonEmpty && Identifiers
      .validRun(runId)
  )
  require(derivation.nonEmpty && policyVersion.nonEmpty && parentIds.forall(_.nonEmpty))
  require(Instant.parse(observedAt) != null, "provenance observedAt must be an ISO-8601 instant")
}

@upickle.implicits.serializeDefaults(true)
final case class AuthorMention(
    mentionId: String,
    displayName: String,
    sequence: Int,
    externalIds: Map[String, String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current,
    affiliations: Vector[String] = Vector.empty
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validMentionId(
      mentionId
    ) && displayName.trim.nonEmpty && sequence >= 0
  )
}
@upickle.implicits.serializeDefaults(true)
final case class WorkRecord(
    workId: String,
    source: SourceType,
    sourceRecordId: String,
    title: String,
    normalizedTitle: String,
    year: Option[Int],
    venueId: Option[String],
    doi: Option[String],
    arxivId: Option[String],
    authors: Vector[AuthorMention],
    abstractTextRef: Option[String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current,
    externalIds: Map[String, String] = Map.empty,
    topicIds: Vector[String] = Vector.empty,
    institutionIds: Vector[String] = Vector.empty
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validWorkId(
      workId
    ) && sourceRecordId.nonEmpty && title.trim.nonEmpty
  )
  require(
    year.forall(y => y >= 0 && y <= 3000) && doi.forall(Identifiers.validDoi) && arxivId.forall(
      Identifiers.validArxiv
    )
  )
  require(externalIds.forall { case (key, value) => key.nonEmpty && value.nonEmpty })
  require(
    topicIds.forall(Identifiers.validTopicId) && institutionIds.forall(
      Identifiers.validInstitutionId
    )
  )
}
@upickle.implicits.serializeDefaults(true)
final case class CanonicalResearcher(
    researcherId: String,
    displayName: String,
    externalIds: Map[String, String],
    affiliations: Vector[String],
    uncertainty: Option[String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validResearcherId(
      researcherId
    ) && displayName.trim.nonEmpty
  )
  require(externalIds.forall { case (k, v) =>
    k.nonEmpty && v.nonEmpty && Identifiers.validExternal(k, v)
  })
}
@upickle.implicits.serializeDefaults(true)
final case class AuthorshipRecord(
    workId: String,
    researcherId: String,
    authorMentionId: String,
    authorPosition: Int,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validWorkId(
      workId
    ) && Identifiers
      .validResearcherId(researcherId) && Identifiers.validMentionId(
      authorMentionId
    ) && authorPosition >= 0
  )
}
@upickle.implicits.serializeDefaults(true)
final case class PublicationTeam(
    workId: String,
    authorMentionIds: Vector[String],
    authorCount: Int,
    year: Option[Int],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validWorkId(
      workId
    ) && authorMentionIds.forall(
      Identifiers.validMentionId
    ) && authorCount == authorMentionIds.size && authorCount >= 1
  )
}

/** Raw retained-work team, including a deliberate empty ordered author list. */
@upickle.implicits.serializeDefaults(true)
final case class RawPublicationTeam(
    workId: String,
    authorMentionIds: Vector[String],
    authorCount: Int,
    year: Option[Int],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validWorkId(workId) &&
      authorMentionIds.forall(Identifiers.validMentionId) && authorCount == authorMentionIds.size &&
      authorCount >= 0 && year.forall(y => y >= 0 && y <= 3000)
  )
}

/** A mention-level authorship edge; it deliberately carries no researcher identity. */
@upickle.implicits.serializeDefaults(true)
final case class AuthorPaper(
    mentionId: String,
    workId: String,
    authorPosition: Int,
    year: Option[Int],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validMentionId(
      mentionId
    ) &&
      Identifiers.validWorkId(workId) && authorPosition >= 0 && year.forall(y =>
        y >= 0 && y <= 3000
      )
  )
}

/** An unordered mention pair emitted before any canonical researcher resolution. */
@upickle.implicits.serializeDefaults(true)
final case class CoauthorMentionPair(
    mentionA: String,
    mentionB: String,
    workId: String,
    authorPositionA: Int,
    authorPositionB: Int,
    year: Option[Int],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.ordered(
      mentionA,
      mentionB
    ) &&
      Identifiers.validMentionId(mentionA) && Identifiers.validMentionId(mentionB) &&
      Identifiers.validWorkId(workId) && authorPositionA >= 0 && authorPositionB >= 0 &&
      authorPositionA != authorPositionB && year.forall(y => y >= 0 && y <= 3000)
  )
}

enum MatchEntityType derives ReadWriter { case Researcher, Work }

/** Versioned, deterministic evidence for a future identity decision. */
@upickle.implicits.serializeDefaults(true)
final case class MatchCandidate(
    candidateId: String,
    entityType: MatchEntityType,
    sourceRef: String,
    targetRef: String,
    sourceWorkId: Option[String],
    sourceMentionId: Option[String],
    targetWorkId: Option[String],
    targetMentionId: Option[String],
    features: Map[String, Double],
    featureVersion: String,
    policyVersion: String,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validCandidateId(
      candidateId
    ) &&
      sourceRef != targetRef &&
      ((entityType == MatchEntityType.Researcher &&
        (Identifiers.validResearcherId(sourceRef) || Identifiers.validMentionId(sourceRef))) ||
        (entityType == MatchEntityType.Work && Identifiers.validWorkId(sourceRef))) &&
      ((entityType == MatchEntityType.Researcher &&
        (Identifiers.validResearcherId(targetRef) || Identifiers.validMentionId(targetRef))) ||
        (entityType == MatchEntityType.Work && Identifiers.validWorkId(targetRef))) &&
      sourceWorkId.forall(Identifiers.validWorkId) && targetWorkId.forall(
        Identifiers.validWorkId
      ) &&
      sourceMentionId.forall(Identifiers.validMentionId) && targetMentionId.forall(
        Identifiers.validMentionId
      ) &&
      features.forall { case (key, value) => key.nonEmpty && value.isFinite } &&
      featureVersion.nonEmpty && policyVersion.nonEmpty
  )
}
@upickle.implicits.serializeDefaults(true)
final case class CoauthorPairCandidate(
    researcherA: String,
    researcherB: String,
    workId: String,
    year: Option[Int],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.ordered(
      researcherA,
      researcherB
    ) &&
      Identifiers.validResearcherId(researcherA) && Identifiers.validResearcherId(researcherB) &&
      Identifiers.validWorkId(workId)
  )
}
@upickle.implicits.serializeDefaults(true)
final case class CoauthorEdge(
    edgeId: String,
    researcherA: String,
    researcherB: String,
    jointPublicationCount: Long,
    firstCollaborationYear: Int,
    lastCollaborationYear: Int,
    representativeWorkIds: Vector[String],
    window: YearWindow,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers
      .ordered(researcherA, researcherB) && Identifiers.validResearcherId(researcherA) &&
      Identifiers.validResearcherId(researcherB) && Identifiers.validEdgeId(edgeId) &&
      jointPublicationCount > 0 &&
      firstCollaborationYear <= lastCollaborationYear
  )
  require(representativeWorkIds.forall(Identifiers.validWorkId))
}
@upickle.implicits.serializeDefaults(true)
final case class ResearcherMetrics(
    researcherId: String,
    publicationCount: Long,
    distinctCoauthorCount: Long,
    totalCoauthorOccurrences: Long,
    averageCoauthorsPerPaper: Double,
    maximumCoauthorsOnOnePaper: Long,
    maximumTeamWorkIds: Vector[String],
    weightedDegree: Double,
    componentId: String,
    componentSize: Long,
    communityId: Option[String],
    bridgeScore: Option[Double],
    coreness: Option[Int],
    window: YearWindow,
    uncertainty: Option[String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validResearcherId(
      researcherId
    ) && publicationCount >= 0 && distinctCoauthorCount >= 0 && totalCoauthorOccurrences >= 0 && maximumCoauthorsOnOnePaper >= 0 && weightedDegree.isFinite && weightedDegree >= 0 && componentSize >= 0
  )
  require(
    Identifiers.validComponentId(componentId) && communityId.forall(Identifiers.validCommunityId) &&
      averageCoauthorsPerPaper.isFinite && averageCoauthorsPerPaper >= 0 && bridgeScore.forall(x =>
        x.isFinite && x >= 0
      ) && coreness.forall(_ >= 0) && maximumTeamWorkIds.forall(Identifiers.validWorkId)
  )
}
@upickle.implicits.serializeDefaults(true)
final case class Venue(
    venueId: String,
    name: String,
    externalIds: Map[String, String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validVenueId(venueId) &&
      name.trim.nonEmpty
  )
}
@upickle.implicits.serializeDefaults(true)
final case class Institution(
    institutionId: String,
    name: String,
    countryCode: Option[String],
    externalIds: Map[String, String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validInstitutionId(
      institutionId
    ) && name.trim.nonEmpty && countryCode
      .forall(_.matches("[A-Z]{2}"))
  )
}
@upickle.implicits.serializeDefaults(true)
final case class Topic(
    topicId: String,
    label: String,
    externalIds: Map[String, String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validTopicId(
      topicId
    ) && label.trim.nonEmpty
  )
}
@upickle.implicits.serializeDefaults(true)
final case class MatchDecision(
    sourceId: String,
    targetId: String,
    features: Map[String, Double],
    decision: MatchOutcome,
    confidence: Double,
    reasonCodes: Vector[String],
    policyVersion: String,
    runId: String,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validMatchReference(
      sourceId
    ) &&
      Identifiers.validMatchReference(
        targetId
      ) && confidence.isFinite && confidence >= 0 && confidence <= 1 && features.values
        .forall(x => x.isFinite) && Identifiers.validRun(runId)
  )
}
@upickle.implicits.serializeDefaults(true)
final case class GraphNode(
    nodeId: String,
    nodeType: String,
    properties: Map[String, String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validGraphNodeId(
      nodeId
    ) && nodeType.nonEmpty
  )
}
@upickle.implicits.serializeDefaults(true)
final case class GraphEdge(
    edgeId: String,
    fromId: String,
    edgeType: String,
    toId: String,
    properties: Map[String, String],
    directed: Boolean,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validEdgeId(
      edgeId
    ) && Identifiers.validGraphNodeId(fromId) && Identifiers.validGraphNodeId(
      toId
    ) && edgeType.nonEmpty && (directed || Identifiers
      .ordered(fromId, toId))
  )
}
@upickle.implicits.serializeDefaults(true)
final case class MetricEvidenceContext(
    metric: CollaborationMetric,
    runId: String,
    researcherId: String,
    window: YearWindow
) derives ReadWriter {
  require(Identifiers.validRun(runId) && Identifiers.validResearcherId(researcherId))
}
@upickle.implicits.serializeDefaults(true)
final case class EvidenceItem(
    evidenceId: String,
    evidenceType: EvidenceType,
    workId: Option[String],
    sourceUri: Option[String],
    chunkId: Option[String],
    graphPath: Option[Vector[String]],
    score: Double,
    text: Option[String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current,
    supportingWorkIds: Vector[String] = Vector.empty,
    metricContext: Option[MetricEvidenceContext] = None
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validEvidenceId(
      evidenceId
    ) && workId.forall(Identifiers.validWorkId) && chunkId.forall(
      Identifiers.validChunkId
    ) && score.isFinite && score >= 0 && graphPath.forall(path =>
      path.size >= 2 && path.forall(Identifiers.validGraphNodeId)
    ) && supportingWorkIds.forall(Identifiers.validWorkId) &&
      (evidenceType != EvidenceType.GraphPath || graphPath.exists(_.size >= 2)) &&
      (evidenceType != EvidenceType.Metric || metricContext.nonEmpty)
  )
}
@upickle.implicits.serializeDefaults(true)
final case class EvidenceBundle(
    bundleId: String,
    items: Vector[EvidenceItem],
    metricRunId: String,
    promptVersion: Option[String],
    modelVersion: Option[String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current,
    missingEvidence: Vector[MissingEvidence] = Vector.empty
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validBundleId(
      bundleId
    ) && items.nonEmpty && Identifiers.validRun(metricRunId)
  )
  require(missingEvidence.size <= 32 && missingEvidence.distinct.size == missingEvidence.size)
}
@upickle.implicits.serializeDefaults(true)
final case class QueryPlan(
    operations: Vector[QueryOperation],
    researcherNames: Vector[String],
    window: Option[YearWindow],
    topics: Vector[String],
    institutions: Vector[String],
    requestedMetric: Option[CollaborationMetric],
    venues: Vector[String],
    graphLimit: Int,
    vectorLimit: Int,
    maxPathDepth: Int,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current,
    @upickle.implicits.serializeDefaults(false)
    comparisonWindow: Option[YearWindow] = None
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && operations.nonEmpty && graphLimit > 0 && vectorLimit > 0 && maxPathDepth > 0 &&
      (!operations.exists(op =>
        Set(
          QueryOperation.RankResearchers,
          QueryOperation.TeamSize,
          QueryOperation.BridgeRanking,
          QueryOperation.TemporalComparison
        ).contains(op)
      ) || requestedMetric.nonEmpty)
  )
  require(operations.contains(QueryOperation.TemporalComparison) == comparisonWindow.nonEmpty)
  require(!operations.contains(QueryOperation.TemporalComparison) || window.nonEmpty)
}
@upickle.implicits.serializeDefaults(true)
final case class AnswerClaim(
    claimId: String,
    text: String,
    evidenceIds: Vector[String],
    verificationStatus: VerificationStatus,
    uncertainty: Option[String],
    provenance: Provenance,
    schemaVersion: Int = Schema.Current,
    fact: Option[ClaimFact] = None
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validClaimId(
      claimId
    ) && text.trim.nonEmpty && evidenceIds.nonEmpty && evidenceIds.forall(
      Identifiers.validEvidenceId
    )
  )
}
@upickle.implicits.serializeDefaults(true)
final case class AnswerResponse(
    queryId: String,
    summary: String,
    claims: Vector[AnswerClaim],
    metrics: Vector[ResearcherMetrics],
    evidenceBundleId: String,
    provenance: Provenance,
    schemaVersion: Int = Schema.Current
) derives ReadWriter {
  require(
    provenance != null && schemaVersion == Schema.Current && Identifiers.validQueryId(
      queryId
    ) && summary.nonEmpty && Identifiers.validBundleId(evidenceBundleId)
  )
}

object Identifiers {
  private val Hex = "[0-9a-f]{64}".r
  private val Doi = "(?i)^10\\.\\d{4,9}/[-._;()/:A-Z0-9]+$".r
  private val Arxiv = "^(?:[a-z-]+\\.[A-Z]{2}\\d{2}\\d{4,5}|\\d{4}\\.\\d{4,5})(?:v\\d+)?$".r
  private val UuidV4 = "^run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$".r
  private def canonical(v: String): String =
    Normalizer.normalize(Option(v).getOrElse(""), Normalizer.Form.NFC).trim
  private def namespace(v: String): String = canonical(v).toLowerCase(java.util.Locale.ROOT)
  private def nonblank(v: String): Boolean =
    canonical(v).nonEmpty && !canonical(v).exists(_.isControl)
  def validRun(v: String): Boolean =
    v != null && UuidV4.matches(v.toLowerCase(java.util.Locale.ROOT)) &&
      scala.util.Try(UUID.fromString(v.stripPrefix("run-"))).toOption.exists(_.version == 4)
  private def splitStableId(prefix: String, v: String): Option[(String, String)] =
    Option(v).flatMap { value =>
      val marker = s"$prefix:"
      if !value.startsWith(marker) then None
      else
        value.drop(marker.length).split(":", 2) match
          case Array(ns, payload) if ns.matches("[a-z][a-z0-9_-]{1,31}") && nonblank(payload) =>
            Some(ns -> payload)
          case _ => None
    }
  private def canonicalDoi(v: String): String =
    canonical(v)
      .replaceFirst("(?i)^doi:", "")
      .replaceFirst("(?i)^https?://(dx\\.)?doi\\.org/", "")
      .toLowerCase(java.util.Locale.ROOT)
  private def canonicalOrcid(v: String): String =
    canonical(v)
      .replaceFirst("(?i)^https?://orcid\\.org/", "")
      .replace("-", "")
      .toUpperCase(java.util.Locale.ROOT)
  private def canonicalOrcidHyphenated(v: String): String = {
    val compact = canonicalOrcid(v)
    s"${compact.take(4)}-${compact.slice(4, 8)}-${compact.slice(8, 12)}-${compact.drop(12)}"
  }
  private def canonicalOpenAlex(v: String): String =
    canonical(v)
      .replaceFirst("(?i)^https?://openalex\\.org/", "")
      .toUpperCase(java.util.Locale.ROOT)
  private def canonicalArxiv(v: String): String =
    canonical(v)
      .replaceFirst("(?i)^https?://arxiv.org/(abs|pdf)/", "")
      .stripSuffix(".pdf")

  private def canonicalSemanticScholar(v: String): Option[String] = {
    val value = canonical(v)
    val paper =
      "(?i)^https?://(?:www\\.)?semanticscholar\\.org/paper/(?:[^/]+-)?([0-9a-f]+)(?:/.*)?$".r
    val author = "(?i)^https?://(?:www\\.)?semanticscholar\\.org/author/[^/]+/([0-9]+)(?:/.*)?$".r
    value match {
      case paper(id)  => Some(s"paper:${id.toLowerCase(java.util.Locale.ROOT)}")
      case author(id) => Some(s"author:$id")
      case _          => Some(value).filter(nonblank).filterNot(_.exists(_.isControl))
    }
  }

  /** Canonicalizes a supported external identifier without making an identity decision. */
  def canonicalIdentifier(kind: String, raw: String): Option[String] = {
    val value = Option(raw).map(canonical).filter(nonblank)
    namespace(kind) match {
      case "doi"   => value.map(canonicalDoi).filter(validDoi)
      case "arxiv" => value.map(canonicalArxiv).filter(validArxiv)
      case "orcid" => value.map(canonicalOrcid).filter(validOrcid).map(canonicalOrcidHyphenated)
      case "openalex-work" =>
        value.map(canonicalOpenAlex).filter(_.matches("^W[0-9]+$")).map(_.toUpperCase)
      case "openalex-author" =>
        value.map(canonicalOpenAlex).filter(_.matches("^A[0-9]+$")).map(_.toUpperCase)
      case "semantic-scholar" => value.flatMap(canonicalSemanticScholar)
      case "repository-url"   =>
        value.flatMap { text =>
          scala.util
            .Try(new java.net.URI(text))
            .toOption
            .filter(uri =>
              Set("http", "https").contains(
                Option(uri.getScheme).map(_.toLowerCase(java.util.Locale.ROOT)).getOrElse("")
              )
            )
            .filter(uri => uri.getRawUserInfo == null)
            .filter(uri => Option(uri.getHost).exists(nonblank))
            .map(uri =>
              s"${uri.getScheme.toLowerCase(java.util.Locale.ROOT)}://${uri.getHost.toLowerCase(java.util.Locale.ROOT)}${
                  if uri.getPort >= 0 then s":${uri.getPort}" else ""
                }${Option(uri.getRawPath).getOrElse("").stripSuffix("/")}${Option(uri.getRawQuery).map("?" + _).getOrElse("")}"
            )
        }
      case _ => None
    }
  }
  private def validWorkPayload(namespace: String, payload: String): Boolean = namespace match
    case "doi"              => validDoi(payload)
    case "arxiv"            => validArxiv(payload)
    case "openalex"         => payload.matches("(?i)^W[0-9]+$")
    case "semantic-scholar" => nonblank(payload)
    case _                  => nonblank(payload)
  private def validResearcherPayload(namespace: String, payload: String): Boolean = namespace match
    case "orcid"                        => validOrcid(payload)
    case "openalex" | "openalex-author" => canonicalOpenAlex(payload).matches("^A[0-9]+$")
    case "semantic-scholar"             => nonblank(payload)
    case "scholarchain"                 => payload.matches("(?i)^[a-z0-9._-]+:[0-9a-f]{64}$")
    case _                              => false
  def validWorkId(v: String): Boolean =
    splitStableId("work", v).exists((ns, payload) => validWorkPayload(ns, payload))
  def validResearcherId(v: String): Boolean =
    splitStableId("researcher", v).exists((ns, payload) => validResearcherPayload(ns, payload))
  def validEdgeId(v: String): Boolean = v != null && v.matches("^edge:[0-9a-f]{64}$")
  def validEvidenceId(v: String): Boolean = v != null && v.matches("^evidence:[0-9a-f]{64}$")
  def validCandidateId(v: String): Boolean = validLabeledId("candidate", v)
  private def validLabeledId(prefix: String, v: String): Boolean =
    v != null && v.matches(
      "^" + java.util.regex.Pattern.quote(prefix) + ":[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}$"
    )
  def validBundleId(v: String): Boolean = validLabeledId("evidence-bundle", v)
  def validClaimId(v: String): Boolean = validLabeledId("claim", v)
  def validQueryId(v: String): Boolean = validLabeledId("query", v)
  def validChunkId(v: String): Boolean = v != null && v.matches("^chunk:[0-9a-f]{64}$")
  def validMentionId(v: String): Boolean = v != null && v.matches("^mention:[A-Za-z0-9._:-]+$")
  private def validTypedId(prefix: String, v: String): Boolean =
    validLabeledId(prefix, v)
  def validVenueId(v: String): Boolean = validTypedId("venue", v)
  def validInstitutionId(v: String): Boolean = validTypedId("institution", v)
  def validTopicId(v: String): Boolean = validTypedId("topic", v)
  def validComponentId(v: String): Boolean = validTypedId("component", v)
  def validCommunityId(v: String): Boolean = validTypedId("community", v)
  def validMatchReference(v: String): Boolean =
    validWorkId(v) || validResearcherId(v) || validMentionId(v)
  def validGraphNodeId(v: String): Boolean =
    validResearcherId(v) || validWorkId(v) || validVenueId(v) || validInstitutionId(v) ||
      validTopicId(v) || validCommunityId(v) || validComponentId(v)
  def validDoi(v: String): Boolean = v != null && Doi.matches(canonicalDoi(v))
  def validArxiv(v: String): Boolean = v != null && Arxiv.matches(canonical(v))
  def validOrcid(v: String): Boolean = {
    if v == null then return false
    val x = canonicalOrcid(v)
    x.matches("\\d{15}[0-9X]") && {
      val body = x.take(15); val check = x.last; var total = 0;
      body.foreach(c => total = (total + c.asDigit) * 2); val result = (12 - total % 11) % 11;
      (if (result == 10) 'X' else ('0' + result).toChar) == check.toUpper
    }
  }
  def validExternal(kind: String, value: String): Boolean = namespace(kind) match {
    case "orcid"                        => validOrcid(value); case "doi" => validDoi(value)
    case "openalex" | "openalex-author" =>
      value != null && canonicalOpenAlex(value).matches("^A[0-9]+$")
    case "openalex-work"    => value != null && value.matches("(?i)^W[0-9]+$")
    case "semantic-scholar" => nonblank(value); case _ => false
  }
  def ordered(a: String, b: String): Boolean = nonblank(a) && nonblank(b) && a < b
  private def digest(parts: Seq[String]): String = MessageDigest
    .getInstance("SHA-256")
    .digest(
      parts
        .map(p => { val x = canonical(p); s"${x.getBytes(StandardCharsets.UTF_8).length}:$x" })
        .mkString("|")
        .getBytes(StandardCharsets.UTF_8)
    )
    .map(b => f"$b%02x")
    .mkString
  def sha256(parts: Seq[String]): String = digest(parts)
  def work(namespace: String, sourceId: String): String = {
    require(
      nonblank(namespace) && namespace.matches("(?i)^[a-z][a-z0-9_-]{1,31}$") && nonblank(sourceId)
    )
    val ns = this.namespace(namespace)
    val id = ns match
      case "doi"      => canonicalDoi(sourceId)
      case "openalex" => canonicalOpenAlex(sourceId)
      case _          => canonical(sourceId)
    require(validWorkPayload(ns, id))
    val result = s"work:$ns:$id"
    require(validWorkId(result))
    result
  }
  def researcher(
      namespace: String,
      externalId: Option[String],
      identityVersion: String,
      evidence: String
  ): String = {
    require(
      nonblank(namespace) && namespace.matches("(?i)^[a-z][a-z0-9_-]{1,31}$") && nonblank(
        identityVersion
      ) && nonblank(evidence) && identityVersion.matches("[A-Za-z0-9._-]{1,64}")
    )
    val result = externalId
      .map(x => {
        require(validExternal(namespace, x));
        val ns = this.namespace(namespace)
        val id = ns match
          case "orcid"                        => canonicalOrcid(x)
          case "openalex" | "openalex-author" => canonicalOpenAlex(x)
          case _                              => canonical(x)
        s"researcher:$ns:$id"
      })
      .getOrElse(
        s"researcher:scholarchain:${canonical(identityVersion)}:${digest(Seq(identityVersion, evidence))}"
      )
    require(validResearcherId(result))
    result
  }
  def coauthorEdge(a: String, b: String, window: YearWindow, policy: String): String = {
    require(validResearcherId(a) && validResearcherId(b))
    require(nonblank(policy))
    val (lo, hi) = if (a < b) (a, b) else (b, a);
    val result = s"edge:${digest(Seq(lo, hi, window.start.toString, window.end.toString, policy))}"
    require(validEdgeId(result))
    result
  }
  def chunkProfile(
      entityId: String,
      sourceVersion: String,
      documentType: String,
      ordinal: Option[Int],
      textHash: String
  ): String =
    require(
      nonblank(entityId) && nonblank(sourceVersion) && nonblank(documentType) && ordinal.forall(
        _ >= 0
      ) && textHash.matches("(?i)[0-9a-f]{64}")
    )
    val result =
      s"chunk:${digest(Seq(entityId, sourceVersion, documentType, ordinal.fold("")(_.toString), textHash))}"
    require(validChunkId(result))
    result
  def graphEdge(
      edgeType: String,
      from: String,
      to: String,
      policy: String,
      sourceEvidence: Seq[String],
      directed: Boolean = false
  ): String = {
    require(
      nonblank(edgeType) && nonblank(from) && nonblank(to) && nonblank(policy) && sourceEvidence
        .forall(nonblank)
    )
    val endpoints = if (directed) Seq(from, to) else if (from < to) Seq(from, to) else Seq(to, from)
    val result =
      s"edge:${digest(Seq(edgeType) ++ endpoints ++ Seq(policy) ++ sourceEvidence.sorted)}"
    require(validEdgeId(result))
    result
  }
  def evidence(kind: String, source: String, runId: String): String = {
    require(nonblank(kind) && nonblank(source) && validRun(runId));
    val result = s"evidence:${digest(Seq(kind, source, runId))}"
    require(validEvidenceId(result))
    result
  }
  private def labeled(prefix: String, label: String): String = {
    require(nonblank(label) && label.matches("(?i)^[a-z][a-z0-9_-]{0,31}$"))
    val result = s"$prefix:${namespace(label)}:${digest(Seq(prefix, label))}"
    require(validLabeledId(prefix, result))
    result
  }
  def bundle(label: String): String = labeled("evidence-bundle", label)
  def venue(label: String): String = labeled("venue", label)
  def institution(label: String): String = labeled("institution", label)
  def topic(label: String): String = labeled("topic", label)
  def component(label: String): String = labeled("component", label)
  def community(label: String): String = labeled("community", label)
  def claim(label: String): String = labeled("claim", label)
  def query(label: String): String = labeled("query", label)
  def candidate(label: String): String = labeled("candidate", label)

  /** Stable candidate identity over the complete producer evidence contract. */
  def candidateId(
      entityType: MatchEntityType,
      sourceRef: String,
      targetRef: String,
      policyVersion: String,
      featureVersion: String
  ): String = {
    require(
      nonblank(sourceRef) && nonblank(targetRef) && nonblank(policyVersion) && nonblank(
        featureVersion
      )
    )
    val digest = sha256(
      Seq(entityType.toString, sourceRef, targetRef, policyVersion, featureVersion)
    )
    val result = s"candidate:match:$digest"
    require(validCandidateId(result))
    result
  }
  def run(): String = {
    val result = s"run-${UUID.randomUUID()}"
    require(validRun(result))
    result
  }
}

@upickle.implicits.serializeDefaults(true)
final case class RunManifest(
    runId: String,
    createdAt: String,
    datasetSnapshots: Map[String, String],
    policyVersions: Map[String, String],
    schemaVersion: Int = Schema.Current,
    configHash: String,
    provenance: Provenance
) derives ReadWriter {
  require(
    schemaVersion == Schema.Current && Identifiers.validRun(runId) && Instant.parse(
      createdAt
    ) != null &&
      configHash.matches("sha256:[0-9a-f]{64}") &&
      snapshotsAndPoliciesValid(datasetSnapshots) && snapshotsAndPoliciesValid(policyVersions) &&
      provenance != null && provenance.runId == runId
  )
  private def snapshotsAndPoliciesValid(values: Map[String, String]): Boolean =
    values.forall((k, v) => k.trim.nonEmpty && v.trim.nonEmpty)
}
object RunManifest {

  /** Creates a manifest with an externally computed SHA-256 of the exact config bytes. */
  def create(
      snapshots: Map[String, String],
      policies: Map[String, String],
      configHash: String,
      provenance: Provenance
  ): RunManifest = {
    require(configHash.matches("(?i)sha256:[0-9a-f]{64}"))
    val id = Identifiers.run()
    RunManifest(
      id,
      Instant.now.toString,
      snapshots,
      policies,
      Schema.Current,
      configHash.toLowerCase,
      provenance.copy(runId = id)
    )
  }

  /** Creates once using CREATE_NEW; an existing path is never replaced. */
  def writeExclusive(path: Path, manifest: RunManifest): Either[String, Unit] =
    try
      Files.write(
        path,
        write(manifest).getBytes(StandardCharsets.UTF_8),
        StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE
      )
      Right(())
    catch
      case _: java.nio.file.FileAlreadyExistsException => Left("run manifest already exists")
      case _: java.io.IOException                      => Left("unable to create run manifest")

  def read(path: Path): Either[String, RunManifest] =
    try Right(upickle.default.read[RunManifest](Files.readString(path)))
    catch case _: Exception => Left("invalid run manifest")
}

@upickle.implicits.serializeDefaults(true)
final case class CoreConfig(
    schemaVersion: Int,
    environment: String,
    rawBucket: String,
    curatedBucket: String,
    graphBucket: String,
    ragBucket: String,
    embeddingModel: String,
    synthesisModel: String,
    verificationModel: String,
    acceptThreshold: Double,
    rejectThreshold: Double,
    window: YearWindow,
    bridgePolicyVersion: String,
    graphEndpoint: String = "",
    vectorEndpoint: String = "",
    bridgeAlgorithm: String = "",
    bridgeParameters: Map[String, String] = Map.empty,
    modelParameters: Map[String, String] = Map.empty
) derives ReadWriter {
  require(
    schemaVersion == Schema.Current && environment.nonEmpty && Seq(
      rawBucket,
      curatedBucket,
      graphBucket,
      ragBucket,
      embeddingModel,
      synthesisModel,
      verificationModel,
      bridgePolicyVersion
    ).forall(_.nonEmpty)
  )
  require(
    acceptThreshold >= 0 && acceptThreshold <= 1 && rejectThreshold >= 0 && rejectThreshold <= 1 && rejectThreshold < acceptThreshold
  )
  require(bridgeParameters.values.forall(v => v.toDoubleOption.exists(_.isFinite)))
}
object ConfigLoader {

  val EnvironmentKeys: Set[String] = Set(
    "SCHOLARCHAIN_SCHEMA_VERSION",
    "SCHOLARCHAIN_ENVIRONMENT",
    "SCHOLARCHAIN_RAW_BUCKET",
    "SCHOLARCHAIN_CURATED_BUCKET",
    "SCHOLARCHAIN_GRAPH_BUCKET",
    "SCHOLARCHAIN_RAG_BUCKET",
    "SCHOLARCHAIN_EMBEDDING_MODEL",
    "SCHOLARCHAIN_SYNTHESIS_MODEL",
    "SCHOLARCHAIN_VERIFICATION_MODEL",
    "SCHOLARCHAIN_ACCEPT_THRESHOLD",
    "SCHOLARCHAIN_REJECT_THRESHOLD",
    "SCHOLARCHAIN_WINDOW_START",
    "SCHOLARCHAIN_WINDOW_END",
    "SCHOLARCHAIN_BRIDGE_POLICY_VERSION",
    "SCHOLARCHAIN_GRAPH_ENDPOINT",
    "SCHOLARCHAIN_VECTOR_ENDPOINT",
    "SCHOLARCHAIN_BRIDGE_ALGORITHM",
    "SCHOLARCHAIN_BRIDGE_PARAMETERS_JSON",
    "SCHOLARCHAIN_MODEL_PARAMETERS_JSON"
  )

  /** Loads only the allow-listed `scholarchain` HOCON object. Errors are deliberately generic. */
  def fromHoconFile(
      path: Path,
      environment: Map[String, String] = sys.env
  ): Either[String, CoreConfig] =
    try
      if !Files.isRegularFile(path) then Left("configuration file is missing")
      else
        val parsed = ConfigFactory.parseFile(path.toFile).resolve()
        fromConfig(parsed, environment)
    catch
      case _: ConfigException     => Left("malformed configuration")
      case _: java.io.IOException => Left("configuration file is unavailable")
      case NonFatal(_)            => Left("invalid configuration")

  def fromConfig(
      config: com.typesafe.config.Config,
      environment: Map[String, String]
  ): Either[String, CoreConfig] =
    try
      val root = if config.hasPath("scholarchain") then config.getConfig("scholarchain") else config
      val scalar = root.entrySet().asScala.map(e => e.getKey -> e.getValue.unwrapped.toString).toMap
      val nested = Seq("bridgeParameters", "modelParameters").flatMap { name =>
        if root.hasPath(name) then
          root
            .getConfig(name)
            .entrySet()
            .asScala
            .map(e => s"$name.${e.getKey}" -> e.getValue.unwrapped.toString)
        else Seq.empty
      }.toMap
      val file = scalar ++ nested
      val unknown = file.keySet.filterNot(k =>
        KnownFields.contains(k) || k.startsWith("bridgeParameters.") || k.startsWith(
          "modelParameters."
        )
      )
      if unknown.nonEmpty then Left("configuration contains unsupported fields")
      else
        fromMaps(
          file,
          environment.collect { case (k, v) if EnvironmentKeys.contains(k) => envField(k) -> v }
        )
    catch
      case _: ConfigException => Left("malformed configuration")
      case NonFatal(_)        => Left("invalid configuration")

  private val KnownFields = Set(
    "schemaVersion",
    "environment",
    "rawBucket",
    "curatedBucket",
    "graphBucket",
    "ragBucket",
    "embeddingModel",
    "synthesisModel",
    "verificationModel",
    "acceptThreshold",
    "rejectThreshold",
    "windowStart",
    "windowEnd",
    "bridgePolicyVersion",
    "graphEndpoint",
    "vectorEndpoint",
    "bridgeAlgorithm",
    "bridgeParameters",
    "modelParameters",
    "bridgeParametersJson",
    "modelParametersJson"
  )
  private def envField(key: String): String = key.stripPrefix("SCHOLARCHAIN_").toLowerCase match
    case "schema_version"         => "schemaVersion";
    case "raw_bucket"             => "rawBucket";
    case "curated_bucket"         => "curatedBucket"
    case "graph_bucket"           => "graphBucket";
    case "rag_bucket"             => "ragBucket";
    case "embedding_model"        => "embeddingModel"
    case "synthesis_model"        => "synthesisModel";
    case "verification_model"     => "verificationModel"
    case "accept_threshold"       => "acceptThreshold";
    case "reject_threshold"       => "rejectThreshold"
    case "window_start"           => "windowStart";
    case "window_end"             => "windowEnd"
    case "bridge_policy_version"  => "bridgePolicyVersion";
    case "graph_endpoint"         => "graphEndpoint"
    case "vector_endpoint"        => "vectorEndpoint";
    case "bridge_algorithm"       => "bridgeAlgorithm"
    case "bridge_parameters_json" => "bridgeParametersJson"
    case "model_parameters_json"  => "modelParametersJson"
    case "environment"            => "environment";
    case other                    => other

  /** Map precedence is environment > versioned file > explicit non-operational defaults. */
  def fromMaps(
      file: Map[String, String],
      environment: Map[String, String],
      defaults: Map[String, String] = Map("schemaVersion" -> "1", "environment" -> "test")
  ): Either[String, CoreConfig] = try {
    val m = defaults ++ file ++ environment
    val unknown = m.keySet.filterNot(k =>
      KnownFields.contains(k) || k.startsWith("bridgeParameters.") || k.startsWith(
        "modelParameters."
      )
    )
    if unknown.nonEmpty then return Left("configuration contains unsupported fields")
    def req(k: String) = m.get(k).filter(_.nonEmpty).toRight(s"missing configuration: $k")
    def dbl(k: String) = req(k).flatMap(v => v.toDoubleOption.toRight(s"invalid number: $k"))
    for {
      schema <- req("schemaVersion").flatMap(_.toIntOption.toRight("invalid schemaVersion"));
      _ <- Either.cond(schema == Schema.Current, (), "unsupported configuration schema version");
      env <- req("environment"); raw <- req("rawBucket"); curated <- req("curatedBucket");
      graph <- req("graphBucket"); rag <- req("ragBucket"); emb <- req("embeddingModel");
      syn <- req("synthesisModel"); ver <- req("verificationModel"); acc <- dbl("acceptThreshold");
      rej <- dbl("rejectThreshold");
      ws <- req("windowStart").flatMap(_.toIntOption.toRight("invalid windowStart"));
      we <- req("windowEnd").flatMap(_.toIntOption.toRight("invalid windowEnd"));
      bridge <- req("bridgePolicyVersion");
      _ <- Either.cond(acc.isFinite && rej.isFinite, (), "invalid threshold");
      _ <- Either.cond(m.get("graphEndpoint").forall(validEndpoint), (), "invalid graph endpoint");
      _ <- Either.cond(
        m.get("vectorEndpoint").forall(validEndpoint),
        (),
        "invalid vector endpoint"
      );
      _ <- Either.cond(ws <= we, (), "invalid year window");
      bridgeJson <- parseJsonMap(m.get("bridgeParametersJson"));
      modelJson <- parseJsonMap(m.get("modelParametersJson"))
    } yield CoreConfig(
      schema,
      env,
      raw,
      curated,
      graph,
      rag,
      emb,
      syn,
      ver,
      acc,
      rej,
      YearWindow(ws, we),
      bridge,
      m.getOrElse("graphEndpoint", ""),
      m.getOrElse("vectorEndpoint", ""),
      m.getOrElse("bridgeAlgorithm", ""),
      nestedMap(m, "bridgeParameters") ++ bridgeJson,
      nestedMap(m, "modelParameters") ++ modelJson
    )
  } catch case NonFatal(_) => Left("invalid configuration")
  private def nestedMap(values: Map[String, String], prefix: String): Map[String, String] =
    values.collect { case (k, v) if k.startsWith(prefix + ".") => k.drop(prefix.length + 1) -> v }
  private def parseJsonMap(value: Option[String]): Either[String, Map[String, String]] = value match
    case None      => Right(Map.empty)
    case Some(raw) =>
      try
        val json = ujson.read(raw)
        if !json.isInstanceOf[ujson.Obj] then Left("invalid parameter object")
        else
          Right(json.obj.map { case (key, value) =>
            val rendered = value match
              case n: ujson.Num =>
                if !n.value.isFinite then throw new IllegalArgumentException
                if n.value.isWhole then n.value.toLong.toString else n.value.toString
              case s: ujson.Str  => s.value
              case b: ujson.Bool => b.value.toString
              case _             => throw new IllegalArgumentException
            key -> rendered
          }.toMap)
      catch case NonFatal(_) => Left("invalid parameter object")
  private def validEndpoint(value: String): Boolean =
    try
      val uri = java.net.URI.create(value)
      uri.getScheme != null && uri.getHost != null
    catch case _: Exception => false
}
