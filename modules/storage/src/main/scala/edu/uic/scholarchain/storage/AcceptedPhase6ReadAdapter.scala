package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.time.Instant
import java.text.Normalizer
import ujson.*

/** Exact metric and identity reads over a fixture that passed Phase6FixtureDecoder validation. */
final class AcceptedPhase6ReadAdapter(validated: ValidatedPhase6Run)
    extends MetricReadPort
    with ResearcherResolutionReadPort
    with ResearchGraphReadPort
    with CommunityReadPort {
  private val metricRows = validated.relations.getOrElse("metrics", empty("metrics")).rows
  private val researcherRows =
    validated.relations.getOrElse("researchers", empty("researchers")).rows
  private val edgeRows = validated.relations.getOrElse("edges", empty("edges")).rows
  private val edgeEvidenceRows =
    validated.relations.getOrElse("edge-evidence", empty("edge-evidence")).rows
  private val communityRows =
    validated.relations.getOrElse("communities", empty("communities")).rows
  private val participationRows =
    validated.relations.getOrElse("participation", empty("participation")).rows
  private val communityEdgeRows =
    validated.relations.getOrElse("community-edges", empty("community-edges")).rows
  private val componentRows = validated.relations.getOrElse("components", empty("components")).rows
  private def empty(name: String) = RelationRows(name, Vector.empty, Vector.empty)
  private def norm(s: String) =
    Normalizer.normalize(s, Normalizer.Form.NFC).trim.toLowerCase(java.util.Locale.ROOT)
  private def rowRunWindow(row: Value, window: YearWindow, runId: String): Boolean =
    row.obj.get("run_id").contains(Str(runId)) && row.obj
      .get("window_start")
      .contains(Num(window.start)) && row.obj.get("window_end").contains(Num(window.end))
  private def provenance(id: String, metric: String): Provenance = Provenance(
    SourceType.ScholarChain,
    "accepted-phase6-producer",
    id + ":" + metric,
    validated.run.sourceSnapshot,
    None,
    Schema.Current,
    validated.run.runId,
    "exact-readback-from-validated-phase6-producer-row",
    validated.run.policyVersion,
    Vector(validated.run.sourceHash, validated.run.identityResolutionHash),
    Instant.now().toString
  )
  private val fields: Map[CollaborationMetric, String] = Map(
    CollaborationMetric.PublicationCount -> "P_r",
    CollaborationMetric.DistinctCoauthorCount -> "C_r",
    CollaborationMetric.TotalCoauthorOccurrences -> "T_r",
    CollaborationMetric.AverageCoauthorsPerPaper -> "A_r",
    CollaborationMetric.MaximumCoauthorsOnOnePaper -> "M_r",
    CollaborationMetric.MaximumTeamSize -> "maximum_team_size",
    CollaborationMetric.WeightedDegree -> "W_r"
  )

  def read(
      id: String,
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String
  ): BoundedRead[StoredMetric] = {
    if runId != validated.run.runId then return BoundedRead.Missing
    val metricSource: Map[CollaborationMetric, Vector[Value]] = Map(
      CollaborationMetric.ComponentSize -> validated.relations
        .getOrElse("components", empty("components"))
        .rows,
      CollaborationMetric.BridgeScore -> participationRows,
      CollaborationMetric.Coreness -> validated.relations
        .getOrElse("coreness", empty("coreness"))
        .rows
    )
    val mainRow = metricRows.filter(r =>
      r.obj.get("researcher_id").contains(Str(id)) && rowRunWindow(r, window, runId)
    )
    val found = if fields.contains(metric) then mainRow
    else
      metricSource
        .get(metric)
        .toVector
        .flatten
        .filter(r => r.obj.get("researcher_id").contains(Str(id)) && rowRunWindow(r, window, runId))
    if found.isEmpty then BoundedRead.Missing
    else if found.size != 1 then
      BoundedRead.Failed(
        StorageFailure("ConflictingProducerRows", "multiple stored metric rows", false)
      )
    else {
      val producerField = metric match {
        case CollaborationMetric.ComponentSize => Some("component_size")
        case CollaborationMetric.BridgeScore   => Some("participation_coefficient")
        case CollaborationMetric.Coreness      => Some("coreness")
        case _                                 => None
      }
      val field = fields.get(metric).orElse(producerField) match {
        case Some(name) => name
        case None       => return BoundedRead.Missing
      }
      found.head.obj.get(field).filter(_ != Null) match {
        case None        => BoundedRead.Missing
        case Some(value) =>
          val p = provenance(id, field)
          val binding = MetricRunBinding(id, metric, "phase6-" + field + "-v1", window, runId, p)
          BoundedRead.Found(
            StoredMetric(id, metric, value, binding.metricDefinitionVersion, binding, found.head),
            p,
            complete = true
          )
      }
    }
  }

  def rank(
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      topic: Option[String],
      institution: Option[String],
      venue: Option[String],
      deadline: Instant
  ): BoundedRead[Vector[RankedMetric]] = {
    require(maxResults > 0)
    if topic.nonEmpty || institution.nonEmpty || venue.nonEmpty then
      return BoundedRead.Failed(
        StorageFailure(
          "FilterUnavailable",
          "accepted metric producer rows do not bind topic, institution, or venue filters",
          false
        )
      )
    if runId != validated.run.runId then return BoundedRead.Missing
    val values = metricRows
      .filter(rowRunWindow(_, window, runId))
      .flatMap(r =>
        read(r("researcher_id").str, metric, window, runId) match {
          case BoundedRead.Found(value, _, _) => Some(value)
          case _                              => None
        }
      )
    val ordered = values.sortWith((a, b) =>
      if a.exactValue.num == b.exactValue.num then a.researcherId < b.researcherId
      else a.exactValue.num > b.exactValue.num
    )
    val ranked =
      ordered.take(maxResults).zipWithIndex.map { case (item, i) => RankedMetric(item, i + 1) }
    if Instant.now().isAfter(deadline) then BoundedRead.Truncated(ranked, ReadLimitReason.Deadline)
    else if values.size > maxResults then BoundedRead.Truncated(ranked, ReadLimitReason.ResultLimit)
    else BoundedRead.Found(ranked, provenance("ranking", metric.toString), complete = false)
  }

  def candidates(
      name: String,
      window: YearWindow,
      runId: String,
      limit: Int
  ): BoundedRead[Vector[ResearcherCandidate]] = {
    require(limit > 0)
    if runId != validated.run.runId then return BoundedRead.Missing
    val exactCanonicalId = Identifiers.validResearcherId(name)
    val selected = researcherRows
      .filter(r =>
        if exactCanonicalId then r.obj.get("researcher_id").contains(Str(name))
        else r.obj.get("label").exists(v => norm(v.str) == norm(name))
      )
      .map { row =>
        val id = row("researcher_id").str
        val neighbors = edgeRows
          .filter(e =>
            rowRunWindow(e, window, runId) && (e("researcher_a").str == id || e(
              "researcher_b"
            ).str == id)
          )
          .flatMap(e => Vector(e("researcher_a").str, e("researcher_b").str).filterNot(_ == id))
          .distinct
          .sorted
        ResearcherCandidate(
          id,
          row("label").str,
          row.obj
            .get("native_identity")
            .map(v => Map("producerIdentity" -> v.str))
            .getOrElse(Map.empty),
          Vector.empty,
          neighbors,
          None,
          row.obj.get("decision_policy_version").map(_.str).getOrElse(validated.run.policyVersion),
          row.obj.get("status").map(_.str).getOrElse("unknown"),
          row.obj.get("decision_run_id").map(_.str),
          row.obj.get("decision_provenance_ref").map(_.str),
          row.obj.get("is_profile_only").exists(_.bool),
          row
        )
      }
      .sortBy(_.researcherId)
    if selected.isEmpty then BoundedRead.Missing
    else if selected.size > limit then
      BoundedRead.Truncated(selected.take(limit), ReadLimitReason.ResultLimit)
    else
      BoundedRead.Found(
        selected,
        provenance(name, "researcher-resolution"),
        complete = exactCanonicalId
      )
  }

  private def hop(row: Value): PathHop = {
    val a = row("researcher_a").str
    val b = row("researcher_b").str
    val evidence = edgeEvidenceRows.filter(e =>
      e.obj
        .get("researcher_a")
        .contains(Str(a)) && e.obj.get("researcher_b").contains(Str(b)) && rowRunWindow(
        e,
        YearWindow(row("window_start").num.toInt, row("window_end").num.toInt),
        validated.run.runId
      )
    )
    val workIds =
      evidence.flatMap(_.obj.get("work_id").collect { case Str(id) => id }).distinct.sorted
    val years =
      evidence.flatMap(_.obj.get("year").collect { case Num(year) => year.toInt }).distinct.sorted
    PathHop(
      a,
      b,
      row("joint_publication_count").num.toLong,
      workIds,
      years,
      Some(row("first_year").num.toInt),
      Some(row("last_year").num.toInt),
      Arr.from(evidence)
    )
  }

  def neighbors(
      id: String,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[PathHop]] = {
    require(maxResults > 0)
    if runId != validated.run.runId then return BoundedRead.Missing
    if Instant.now().isAfter(deadline) then
      return BoundedRead.Truncated(Vector.empty, ReadLimitReason.Deadline)
    val selected = edgeRows
      .filter(e =>
        rowRunWindow(e, window, runId) && (e("researcher_a").str == id || e(
          "researcher_b"
        ).str == id)
      )
      .map { row =>
        val edge = hop(row)
        if edge.fromResearcherId == id then edge
        else edge.copy(fromResearcherId = id, toResearcherId = edge.fromResearcherId)
      }
      .sortBy(_.toResearcherId)
    if selected.size > maxResults then
      BoundedRead.Truncated(selected.take(maxResults), ReadLimitReason.ResultLimit)
    else BoundedRead.Found(selected, provenance(id, "accepted-adjacency"), complete = false)
  }

  def researcherIds(
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[String]] = {
    require(maxResults > 0)
    if runId != validated.run.runId then return BoundedRead.Missing
    if Instant.now().isAfter(deadline) then
      return BoundedRead.Truncated(Vector.empty, ReadLimitReason.Deadline)
    val ids = metricRows
      .filter(rowRunWindow(_, window, runId))
      .flatMap(_.obj.get("researcher_id").collect { case Str(id) => id })
      .distinct
      .sorted
    if ids.size > maxResults then
      BoundedRead.Truncated(ids.take(maxResults), ReadLimitReason.ResultLimit)
    else BoundedRead.Found(ids, provenance("ranking", "researcher-ids"), complete = false)
  }

  def shortestPath(
      sourceId: String,
      targetId: String,
      window: YearWindow,
      runId: String,
      maxDepth: Int,
      maxExpanded: Int,
      deadline: Instant
  ): BoundedRead[PathSearch] = {
    require(maxDepth > 0 && maxExpanded > 0)
    if runId != validated.run.runId then return BoundedRead.Missing
    if sourceId == targetId then
      return BoundedRead.Found(
        PathSearch(Vector(sourceId), Vector.empty, PathSearchStatus.GloballyShortest, 0, None),
        provenance(sourceId, "zero-hop-path"),
        complete = true
      )
    val adjacency = edgeRows
      .filter(rowRunWindow(_, window, runId))
      .map(hop)
      .flatMap(h =>
        Vector(
          h.fromResearcherId -> h,
          h.toResearcherId -> h
            .copy(fromResearcherId = h.toResearcherId, toResearcherId = h.fromResearcherId)
        )
      )
      .groupBy(_._1)
      .view
      .mapValues(_.map(_._2).sortBy(_.toResearcherId))
      .toMap
    var frontier = Vector((sourceId, Vector(sourceId), Vector.empty[PathHop]))
    var visited = Set(sourceId)
    var expanded = 0
    var depth = 0
    while frontier.nonEmpty && depth < maxDepth && expanded < maxExpanded && !Instant
        .now()
        .isAfter(deadline)
    do {
      val next = Vector.newBuilder[(String, Vector[String], Vector[PathHop])]
      var frontierIndex = 0
      while frontierIndex < frontier.size do {
        val (node, path, pathHops) = frontier(frontierIndex)
        if expanded < maxExpanded && !Instant.now().isAfter(deadline) then {
          expanded += 1
          val edges = adjacency.getOrElse(node, Vector.empty)
          var edgeIndex = 0
          while edgeIndex < edges.size do {
            val edge = edges(edgeIndex)
            if !visited.contains(edge.toResearcherId) then {
              val oriented =
                edge.copy(fromResearcherId = node, toResearcherId = edge.toResearcherId)
              val nextPath = path :+ edge.toResearcherId
              val nextHops = pathHops :+ oriented
              if edge.toResearcherId == targetId then {
                val status = if nextHops.size == 1 then PathSearchStatus.GloballyShortest
                else PathSearchStatus.SourceIncomplete
                val p = provenance(sourceId, "bounded-bfs-candidate")
                return BoundedRead.Found(
                  PathSearch(nextPath, nextHops, status, expanded, None, Some(p)),
                  p,
                  complete = nextHops.size == 1
                )
              }
              visited += edge.toResearcherId
              next += ((edge.toResearcherId, nextPath, nextHops))
            }
            edgeIndex += 1
          }
        }
        frontierIndex += 1
      }
      frontier = next.result()
      depth += 1
    }
    val status = if Instant.now().isAfter(deadline) then PathSearchStatus.Deadline
    else if expanded >= maxExpanded then PathSearchStatus.ExpansionLimit
    else if depth >= maxDepth then PathSearchStatus.DepthExhausted
    else PathSearchStatus.SourceIncomplete
    val p = provenance(sourceId, "bounded-bfs")
    val search = PathSearch(
      Vector.empty,
      Vector.empty,
      status,
      expanded,
      Some("accepted Phase6 fixture does not establish full graph coverage"),
      Some(p)
    )
    if status == PathSearchStatus.SourceIncomplete then
      BoundedRead.Found(search, p, complete = false)
    else
      BoundedRead.Truncated(
        search,
        if status == PathSearchStatus.DepthExhausted then ReadLimitReason.DepthLimit
        else if status == PathSearchStatus.Deadline then ReadLimitReason.Deadline
        else ReadLimitReason.ExpansionLimit
      )
  }

  def read(
      id: String,
      window: YearWindow,
      runId: String,
      limit: Int
  ): BoundedRead[StoredCommunityEvidence] = {
    require(limit > 0)
    if runId != validated.run.runId then return BoundedRead.Missing
    val communities = communityRows.filter(r =>
      rowRunWindow(r, window, runId) && r.obj.get("researcher_id").contains(Str(id))
    )
    val componentMatches = componentRows.filter(r =>
      rowRunWindow(r, window, runId) && r.obj.get("researcher_id").contains(Str(id))
    )
    val participationMatches = participationRows.filter(r =>
      rowRunWindow(r, window, runId) && r.obj.get("researcher_id").contains(Str(id))
    )
    val component = componentMatches.headOption
    val participation = participationMatches.headOption
    if communities.isEmpty && component.isEmpty && participation.isEmpty then BoundedRead.Missing
    else if communities.size > 1 || componentMatches.size > 1 || participationMatches.size > 1 then
      BoundedRead.Failed(
        StorageFailure(
          "ConflictingCommunityRows",
          "multiple community/component/participation rows for researcher/window/run",
          false
        )
      )
    else {
      val comm = communities.headOption
      val neighborEvidenceRows = comm.toVector.flatMap { row =>
        val communityId = row("community_id").str
        communityEdgeRows.filter(r =>
          rowRunWindow(r, window, runId) && (r.obj
            .get("community_a")
            .contains(Str(communityId)) || r.obj.get("community_b").contains(Str(communityId)))
        )
      }
      val neighborRows = neighborEvidenceRows.groupBy(row =>
        if row("community_a").str == comm.get("community_id").str then row("community_b").str
        else row("community_a").str
      )
      val allNeighbors = neighborRows.toVector.sortBy(_._1).map { case (neighbor, records) =>
        CommunityNeighbor(neighbor, records.size.toLong, records.head)
      }
      val neighbors = allNeighbors.take(limit)
      val bridge = read(id, CollaborationMetric.BridgeScore, window, runId) match {
        case BoundedRead.Found(value, _, _) => Some(value)
        case _                              => None
      }
      val evidence = StoredCommunityEvidence(
        id,
        comm.flatMap(_.obj.get("community_id").collect { case Str(v) => v }),
        comm.flatMap(_.obj.get("community_size").collect { case Num(v) => v.toLong }),
        component.flatMap(_.obj.get("component_id").collect { case Str(v) => v }),
        component.flatMap(_.obj.get("component_size").collect { case Num(v) => v.toLong }),
        participation.flatMap(_.obj.get("cross_community_degree").collect { case Num(v) =>
          v.toLong
        }),
        neighbors,
        bridge,
        communities ++ component.toVector ++ participation.toVector ++ neighborEvidenceRows
      )
      if allNeighbors.size > limit then BoundedRead.Truncated(evidence, ReadLimitReason.ResultLimit)
      else BoundedRead.Found(evidence, provenance(id, "community-evidence"), complete = false)
    }
  }
}
