package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.time.Instant
import ujson.*

/** Small explicit synthetic read source for local service composition. Its names and rows are
  * synthetic and never imply a verified external identity or production data coverage.
  */
final class Phase10SyntheticReadFixture
    extends ResearcherResolutionReadPort
    with MetricReadPort
    with CommunityReadPort
    with ResearchGraphReadPort {
  val adaId = "researcher:semantic-scholar:synthetic-ada-lovelace"
  val babbageId = "researcher:semantic-scholar:synthetic-charles-babbage"
  val runId = "run-00000000-0000-4000-8000-000000000010"
  val window = YearWindow(1840, 1850)
  private val observed = "2026-01-01T00:00:00Z"
  private def provenance(id: String, derivation: String): Provenance = Provenance(
    SourceType.ScholarChain,
    "synthetic-phase10-fixture",
    id,
    "synthetic-v1",
    None,
    Schema.Current,
    runId,
    derivation,
    "synthetic-only",
    Vector.empty,
    observed
  )
  private val rows = Vector(
    // Accepted is required by the production resolver contract. These are fixture-only identities,
    // with fixture namespace IDs and synthetic provenance, never claims about real people.
    ResearcherCandidate(
      adaId,
      "Synthetic Ada Lovelace",
      Map("fixture" -> "synthetic-ada"),
      Vector.empty,
      Vector(babbageId),
      Some(1.0),
      "synthetic-only",
      "Accepted",
      Some(runId),
      Some("synthetic-fixture://phase10/accepted-ada"),
      false,
      Obj("researcher_id" -> adaId, "display_name" -> "Synthetic Ada Lovelace", "fixture" -> true)
    ),
    ResearcherCandidate(
      babbageId,
      "Synthetic Charles Babbage",
      Map("fixture" -> "synthetic-babbage"),
      Vector.empty,
      Vector(adaId),
      Some(1.0),
      "synthetic-only",
      "Accepted",
      Some(runId),
      Some("synthetic-fixture://phase10/accepted-babbage"),
      false,
      Obj(
        "researcher_id" -> babbageId,
        "display_name" -> "Synthetic Charles Babbage",
        "fixture" -> true
      )
    )
  )
  private val metricValues = Map(adaId -> 4.0, babbageId -> 3.0)
  private val communityId = s"community:synthetic:${Hashing.sha256("phase10-community")}"
  private val componentId = s"component:synthetic:${Hashing.sha256("phase10-component")}"
  private def stored(id: String, value: Double): StoredMetric = {
    val p = provenance(id, "synthetic-metric")
    val binding = MetricRunBinding(
      id,
      CollaborationMetric.PublicationCount,
      "synthetic-definition-v1",
      window,
      runId,
      p
    )
    StoredMetric(
      id,
      CollaborationMetric.PublicationCount,
      Num(value),
      binding.metricDefinitionVersion,
      binding,
      Obj("researcher_id" -> id, "publication_count" -> Num(value), "run_id" -> runId)
    )
  }
  private def edge: PathHop = PathHop(
    adaId,
    babbageId,
    1L,
    Vector("work:crossref:10.5555/synthetic.1"),
    Vector(1843),
    Some(1843),
    Some(1843),
    Obj("fixture" -> "synthetic-edge")
  )

  def candidates(
      name: String,
      requested: YearWindow,
      requestedRun: String,
      limit: Int
  ): BoundedRead[Vector[ResearcherCandidate]] = {
    require(limit > 0)
    if requested != window || requestedRun != runId then BoundedRead.Missing
    else {
      val normalized = name.trim.toLowerCase(java.util.Locale.ROOT)
      val matched = rows
        .filter(row =>
          row.researcherId.equalsIgnoreCase(name.trim) ||
            row.displayName.toLowerCase(java.util.Locale.ROOT).contains(normalized)
        )
        .take(limit + 1)
      if matched.size > limit then
        BoundedRead.Truncated(matched.take(limit), ReadLimitReason.ResultLimit)
      else
        BoundedRead.Found(
          matched,
          provenance("researchers", "synthetic-name-match"),
          complete = true
        )
    }
  }
  def read(
      researcherId: String,
      metric: CollaborationMetric,
      requested: YearWindow,
      requestedRun: String
  ): BoundedRead[StoredMetric] = {
    if requested != window || requestedRun != runId || metric != CollaborationMetric.PublicationCount
    then BoundedRead.Missing
    else
      metricValues
        .get(researcherId)
        .map(v =>
          BoundedRead.Found(
            stored(researcherId, v),
            provenance(researcherId, "synthetic-metric-read"),
            complete = true
          )
        )
        .getOrElse(BoundedRead.Missing)
  }
  def rank(
      metric: CollaborationMetric,
      requested: YearWindow,
      requestedRun: String,
      maxResults: Int,
      topic: Option[String],
      institution: Option[String],
      venue: Option[String],
      deadline: Instant
  ): BoundedRead[Vector[RankedMetric]] = {
    require(maxResults > 0)
    if requested != window || requestedRun != runId then BoundedRead.Missing
    else if Instant.now().isAfter(deadline) then
      BoundedRead.Truncated(Vector.empty, ReadLimitReason.Deadline)
    else if topic.nonEmpty || institution.nonEmpty || venue.nonEmpty then
      BoundedRead.Failed(
        StorageFailure(
          "UnsupportedSyntheticFilter",
          "synthetic fixture cannot apply requested ranking filters",
          false
        )
      )
    else if metric != CollaborationMetric.PublicationCount then BoundedRead.Missing
    else {
      val ranked =
        metricValues.toVector.sortBy(x => (-x._2, x._1)).take(maxResults + 1).zipWithIndex.map {
          case ((id, value), index) => RankedMetric(stored(id, value), index + 1)
        }
      if ranked.size > maxResults then
        BoundedRead.Truncated(ranked.take(maxResults), ReadLimitReason.ResultLimit)
      else BoundedRead.Found(ranked, provenance("ranking", "synthetic-rank"), complete = true)
    }
  }
  def read(
      researcherId: String,
      requested: YearWindow,
      requestedRun: String,
      limit: Int
  ): BoundedRead[StoredCommunityEvidence] = {
    require(limit > 0)
    if requested != window || requestedRun != runId || !metricValues.contains(researcherId)
    then BoundedRead.Missing
    else
      BoundedRead.Found(
        StoredCommunityEvidence(
          researcherId,
          Some(communityId),
          Some(2L),
          Some(componentId),
          Some(2L),
          Some(1L),
          Vector.empty,
          None,
          Vector(
            Obj(
              "researcher_id" -> researcherId,
              "community_id" -> communityId,
              "component_id" -> componentId
            )
          )
        ),
        provenance(researcherId, "synthetic-community-read"),
        complete = true
      )
  }
  def neighbors(
      researcherId: String,
      requested: YearWindow,
      requestedRun: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[PathHop]] = {
    require(maxResults > 0)
    if requested != window || requestedRun != runId then BoundedRead.Missing
    else if Instant.now().isAfter(deadline) then
      BoundedRead.Truncated(Vector.empty, ReadLimitReason.Deadline)
    else if researcherId != adaId && researcherId != babbageId then BoundedRead.Missing
    else {
      val found = if researcherId == adaId then Vector(edge)
      else if researcherId == babbageId then
        Vector(edge.copy(fromResearcherId = babbageId, toResearcherId = adaId))
      else Vector.empty
      if found.size > maxResults then
        BoundedRead.Truncated(found.take(maxResults), ReadLimitReason.ResultLimit)
      else
        BoundedRead.Found(found, provenance(researcherId, "synthetic-neighbors"), complete = true)
    }
  }
  def researcherIds(
      requested: YearWindow,
      requestedRun: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[String]] = {
    require(maxResults > 0)
    if requested != window || requestedRun != runId then BoundedRead.Missing
    else if Instant.now().isAfter(deadline) then
      BoundedRead.Truncated(Vector.empty, ReadLimitReason.Deadline)
    else if maxResults < 2 then
      BoundedRead.Truncated(Vector(adaId).take(maxResults), ReadLimitReason.ResultLimit)
    else
      BoundedRead.Found(
        Vector(adaId, babbageId),
        provenance("researchers", "synthetic-id-list"),
        complete = true
      )
  }
  def shortestPath(
      sourceId: String,
      targetId: String,
      requested: YearWindow,
      requestedRun: String,
      maxDepth: Int,
      maxExpanded: Int,
      deadline: Instant
  ): BoundedRead[PathSearch] = {
    require(maxDepth > 0 && maxExpanded > 0)
    if requested != window || requestedRun != runId then BoundedRead.Missing
    else if Instant.now().isAfter(deadline) then
      BoundedRead.Truncated(
        PathSearch(
          Vector.empty,
          Vector.empty,
          PathSearchStatus.Deadline,
          0,
          Some("synthetic fixture deadline")
        ),
        ReadLimitReason.Deadline
      )
    else if !metricValues.contains(sourceId) || !metricValues.contains(targetId) then
      BoundedRead.Missing
    else if sourceId == targetId then
      BoundedRead.Found(
        PathSearch(Vector(sourceId), Vector.empty, PathSearchStatus.GloballyShortest, 0, None),
        provenance(sourceId, "synthetic-zero-hop"),
        complete = true
      )
    else if Set(sourceId, targetId) == Set(adaId, babbageId) && maxDepth >= 1 then {
      val hop = if sourceId == adaId then edge
      else edge.copy(fromResearcherId = babbageId, toResearcherId = adaId)
      BoundedRead.Found(
        PathSearch(
          Vector(sourceId, targetId),
          Vector(hop),
          PathSearchStatus.GloballyShortest,
          1,
          None,
          Some(provenance(sourceId, "synthetic-path"))
        ),
        provenance(sourceId, "synthetic-path"),
        complete = true
      )
    } else BoundedRead.Missing
  }
}
