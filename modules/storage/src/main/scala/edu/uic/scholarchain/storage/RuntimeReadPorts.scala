package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.time.Instant
import ujson.Value

/** A storage read never collapses absence, failure, or a bounded partial result into zero. */
enum ReadLimitReason {
  case ResultLimit, ExpansionLimit, RequestLimit, ByteLimit, DepthLimit, Deadline, SourceIncomplete
}
sealed trait BoundedRead[+A]
object BoundedRead {
  final case class Found[A](value: A, provenance: Provenance, complete: Boolean)
      extends BoundedRead[A]
  case object Missing extends BoundedRead[Nothing]
  final case class Failed(failure: StorageFailure) extends BoundedRead[Nothing]
  final case class Truncated[A](value: A, reason: ReadLimitReason) extends BoundedRead[A]
}

final case class ResearcherCandidate(
    researcherId: String,
    displayName: String,
    sourceIdentifiers: Map[String, String],
    affiliations: Vector[String],
    coauthorIds: Vector[String],
    confidence: Option[Double],
    policyVersion: String,
    decisionStatus: String,
    decisionRunId: Option[String],
    decisionProvenanceRef: Option[String],
    isProfileOnly: Boolean,
    rawProducerRow: Value
) {
  require(
    Identifiers.validResearcherId(researcherId) && displayName.nonEmpty && policyVersion.nonEmpty
  )
  require(coauthorIds.forall(Identifiers.validResearcherId))
  require(confidence.forall(v => v.isFinite && v >= 0 && v <= 1))
}
trait ResearcherResolutionReadPort {
  def candidates(
      name: String,
      window: YearWindow,
      runId: String,
      limit: Int
  ): BoundedRead[Vector[ResearcherCandidate]]
}

final case class StoredMetric(
    researcherId: String,
    metric: CollaborationMetric,
    exactValue: Value,
    definitionVersion: String,
    binding: MetricRunBinding,
    rawProducerRow: Value
) {
  require(researcherId == binding.researcherId && metric == binding.metric)
  require(definitionVersion.nonEmpty && definitionVersion == binding.metricDefinitionVersion)
}
final case class RankedMetric(metric: StoredMetric, rank: Int)
trait MetricReadPort {
  def read(
      researcherId: String,
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String
  ): BoundedRead[StoredMetric]
  def rank(
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      topic: Option[String],
      institution: Option[String],
      venue: Option[String],
      deadline: Instant
  ): BoundedRead[Vector[RankedMetric]]
}

final case class CommunityNeighbor(
    communityId: String,
    crossCommunityEdges: Long,
    rawProducerRow: Value
)
final case class StoredCommunityEvidence(
    researcherId: String,
    communityId: Option[String],
    communitySize: Option[Long],
    componentId: Option[String],
    componentSize: Option[Long],
    crossCommunityEdges: Option[Long],
    selectedNeighbors: Vector[CommunityNeighbor],
    bridgeMetric: Option[StoredMetric],
    rawProducerRows: Vector[Value]
)
trait CommunityReadPort {
  def read(
      researcherId: String,
      window: YearWindow,
      runId: String,
      limit: Int
  ): BoundedRead[StoredCommunityEvidence]
}

final case class PathHop(
    fromResearcherId: String,
    toResearcherId: String,
    jointPublicationCount: Long,
    supportingWorkIds: Vector[String],
    years: Vector[Int],
    firstYear: Option[Int],
    lastYear: Option[Int],
    rawEdgeProof: Value
) {
  require(fromResearcherId.nonEmpty && toResearcherId.nonEmpty && jointPublicationCount >= 0)
  require(firstYear.zip(lastYear).forall { case (first, last) => first <= last })
}
enum PathSearchStatus {
  case GloballyShortest, NoPath, DepthExhausted, ExpansionLimit, RequestLimit, Deadline,
    ResultTruncated, SourceIncomplete
}
final case class PathSearch(
    researcherIds: Vector[String],
    hops: Vector[PathHop],
    status: PathSearchStatus,
    expandedNodes: Int,
    detail: Option[String],
    provenance: Option[Provenance] = None
) {
  require(expandedNodes >= 0)
  require(researcherIds.isEmpty && hops.isEmpty || researcherIds.size == hops.size + 1)
}
trait ResearchGraphReadPort {
  def neighbors(
      researcherId: String,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[PathHop]]
  def researcherIds(
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[String]]
  def shortestPath(
      sourceId: String,
      targetId: String,
      window: YearWindow,
      runId: String,
      maxDepth: Int,
      maxExpanded: Int,
      deadline: Instant
  ): BoundedRead[PathSearch]
}

final case class AuditReceipt(recordId: String, sha256: String, bytes: Long) {
  require(recordId.nonEmpty && sha256.matches("[0-9a-f]{64}") && bytes > 0)
}
trait RuntimeAuditPort {

  /** Return success only after durable append and exact readback verification. */
  def append(record: RuntimeAuditRecord): Either[StorageFailure, AuditReceipt]
  def read(receipt: AuditReceipt): Either[StorageFailure, RuntimeAuditRecord]
}
