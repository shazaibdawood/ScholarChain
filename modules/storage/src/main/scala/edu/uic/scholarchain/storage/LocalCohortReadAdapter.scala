package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.nio.file.{Files, LinkOption, Path}
import java.text.Normalizer
import java.time.Instant
import ujson.*

/** Read-only graph and metric views over an explicitly bounded Crossref/DBLP cohort.
  * Author nodes are exact normalized name keys because the acquired records carry no author IDs;
  * `BoundedRead.Found.complete` means complete within this loaded cohort only. Provenance always
  * states that external author identity and global scholarly coverage are not established.
  */
final class LocalCohortReadAdapter(papersPath: Path, run: RunProvenance)
    extends MetricReadPort
    with ResearcherResolutionReadPort
    with ResearchGraphReadPort
    with CommunityReadPort {
  private final case class Paper(
      workId: String,
      sourceRecordId: String,
      doi: Option[String],
      title: String,
      year: Int,
      authors: Vector[String],
      url: String,
      sourceHash: String,
      sourceType: SourceType
  )
  private val papers = loadPapers(papersPath)
  private val sourceDataset = if papers.head.sourceType == SourceType.Dblp then "DBLP" else "Crossref"
  private val authors = papers.flatMap(_.authors).groupBy(normalize).values.map(_.sorted.head).toVector.sorted
  private val idByName = authors.map(name => name -> researcherId(name)).toMap
  private val nameById = idByName.map(_.swap)
  private def canonicalName(name: String): String =
    authors.find(candidate => normalize(candidate) == normalize(name)).getOrElse(name)

  private def normalize(value: String): String =
    Normalizer.normalize(value, Normalizer.Form.NFC).trim.toLowerCase(java.util.Locale.ROOT)

  private def normalizeDisplay(value: String): String =
    Normalizer.normalize(value, Normalizer.Form.NFC).trim

  private def researcherId(name: String): String =
    Identifiers.researcher("scholarchain", None, "local-name-v1", normalize(name))

  private def loadPapers(path: Path): Vector[Paper] = {
    require(Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(path))
    val size = Files.size(path)
    require(size > 0 && size <= 8L * 1024 * 1024, "scholarly cohort exceeds local read bound")
    val bytes = Files.readAllBytes(path)
    val text = StandardCharsets.UTF_8.newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
      .decode(java.nio.ByteBuffer.wrap(bytes)).toString
    val root = ujson.read(text)
    val schema = root("schema").str
    val crossref = schema == "bounded-real-collaboration-papers-v1"
    val dblp = schema == "bounded-real-dblp-collaboration-papers-v1"
    require(crossref || dblp, "unsupported local scholarly cohort schema")
    if crossref then require(root("dataset") == Str("Crossref acquired DOI records"))
    if dblp then require(root("identityPolicy").str ==
      "exact-source-display-name-heuristic; not globally resolved researcher identities")
    val declared = if crossref then root("boundedRecordCount").num.toInt
      else root("boundedWorkCount").num.toInt
    val records = root("records").arr.toVector
    require(declared == records.size && records.nonEmpty && records.size <= (if crossref then 24 else 1000),
      "scholarly cohort count differs from its declared bound")
    val seenWorkIds = scala.collection.mutable.Set.empty[String]
    records.map { row =>
      val doi = row.obj.get("doi").filter(_ != Null).map(_.str.trim.toLowerCase(java.util.Locale.ROOT))
      val sourceRecordId = row.obj.get("sourceRecordId").map(_.str.trim).filter(_.nonEmpty)
        .orElse(doi).getOrElse(throw new IllegalArgumentException("cohort record has no source record id"))
      doi.foreach(value => require(Identifiers.validDoi(value), "invalid DOI in cohort"))
      val workId = doi.map(Identifiers.work("doi", _)).getOrElse(Identifiers.work("scholarchain", sourceRecordId))
      require(seenWorkIds.add(workId), "duplicate work identity in cohort")
      val title = row("title").str.trim
      val authors = row("authors").arr.toVector.map(_.str).map(normalizeDisplay)
      require(title.nonEmpty && authors.nonEmpty && authors.forall(_.nonEmpty),
        "cohort record lacks title or author names")
      val url = row("sourceUrl").str
      if crossref then require(doi.contains(url.stripPrefix("https://doi.org/").toLowerCase(java.util.Locale.ROOT)) &&
        url == s"https://doi.org/${doi.get}", "Crossref DOI source URL mismatch")
      if dblp then require(url == s"https://dblp.org/rec/$sourceRecordId", "DBLP source URL mismatch")
      val sourceHash = if crossref then row("provenance")("recordSha256").str
        else row("provenance")("sourceHash").str
      require(sourceHash.matches("[0-9a-f]{64}"), "source record hash is malformed")
      val year = row("year") match {
        case Num(value) if value.isWhole => value.toInt
        case Str(value) if value.matches("[0-9]{4}") => value.toInt
        case _ => throw new IllegalArgumentException("cohort record has invalid publication year")
      }
      require(year >= 1600 && year <= 2100)
      Paper(workId, sourceRecordId, doi, title, year, authors, url, sourceHash,
        if crossref then SourceType.Crossref else SourceType.Dblp)
    }
  }

  private def inWindow(paper: Paper, window: YearWindow): Boolean =
    paper.year >= window.start && paper.year <= window.end

  private def provenance(id: String, purpose: String, window: YearWindow): Provenance =
    Provenance(
      papers.headOption.map(_.sourceType).getOrElse(SourceType.Crossref),
      if papers.headOption.exists(_.sourceType == SourceType.Dblp) then
        "bounded-676-record-dblp-cohort" else "bounded-24-record-crossref-cohort",
      id,
      run.sourceSnapshot,
      None,
      Schema.Current,
      run.runId,
      s"local-exact-name-cohort:$purpose; complete only within ${papers.size}-record source cohort; author names are heuristic keys; global coverage and identity are not established",
      run.policyVersion,
      Vector(run.sourceHash, run.identityResolutionHash, run.policyHash),
      Instant.now().toString
    )

  private def paperSet(window: YearWindow): Vector[Paper] = papers.filter(inWindow(_, window))

  private def neighborsById(window: YearWindow): Map[String, Vector[(String, Vector[Paper])]] = {
    val selected = paperSet(window)
    val pairs = selected.flatMap { paper =>
      val ids = paper.authors.map(name => idByName(canonicalName(name))).distinct.sorted
      for {
        i <- ids.indices.toVector
        j <- (i + 1 until ids.size).toVector
      } yield (ids(i), ids(j), paper)
    }
    val grouped = pairs.groupBy(p => (p._1, p._2)).view.mapValues(_.map(_._3).sortBy(_.doi)).toMap
    val directed = scala.collection.mutable.Map.empty[String, Vector[(String, Vector[Paper])]]
    grouped.foreach { case ((a, b), works) =>
      directed.update(a, directed.getOrElse(a, Vector.empty) :+ (b -> works))
      directed.update(b, directed.getOrElse(b, Vector.empty) :+ (a -> works))
    }
    directed.view.mapValues(_.sortBy(_._1)).toMap
  }

  private def componentMembers(researcherId: String, window: YearWindow): Vector[String] = {
    val adjacency = neighborsById(window)
    var visited = Set(researcherId)
    var frontier = Vector(researcherId)
    while frontier.nonEmpty do {
      val next = frontier.flatMap(id => adjacency.getOrElse(id, Vector.empty).map(_._1))
        .filterNot(visited)
        .distinct
      visited ++= next
      frontier = next
    }
    visited.toVector.sorted
  }

  def candidates(name: String, window: YearWindow, runId: String, limit: Int)
      : BoundedRead[Vector[ResearcherCandidate]] = {
    require(limit > 0)
    if runId != run.runId then return BoundedRead.Missing
    val wanted = normalize(name)
    val exact = nameById.get(name).toVector ++ authors.filter(a => normalize(a) == wanted)
    val selected = (if exact.nonEmpty then exact.distinct else authors.filter(a => normalize(a).contains(wanted)))
      .filter(a => paperSet(window).exists(_.authors.exists(name => normalize(name) == normalize(a))))
      .sortBy(a => (normalize(a), a))
    if selected.isEmpty then BoundedRead.Missing
    else {
      val adjacency = neighborsById(window)
      val values = selected.map { author =>
        val id = idByName(author)
        val papersForAuthor = paperSet(window).filter(_.authors.exists(name => normalize(name) == normalize(author)))
        ResearcherCandidate(
          id,
          author,
        Map("source-record" -> papersForAuthor.head.sourceRecordId),
          Vector.empty,
          adjacency.getOrElse(id, Vector.empty).map(_._1),
          None,
          "exact-name-cohort-v1",
          "accepted",
          Some(run.runId),
          Some(s"$sourceDataset exact-source-display-name heuristic; source IDs unavailable; not globally resolved"),
          isProfileOnly = false,
          Obj("authorName" -> author, "identityStatus" -> "accepted-local-name-key",
            "identityScope" -> "exact source display string only; not globally resolved")
        )
      }
      val p = provenance(name, "candidate-lookup", window)
      if values.size > limit then BoundedRead.Truncated(values.take(limit), ReadLimitReason.ResultLimit)
      else BoundedRead.Found(values, p, complete = true)
    }
  }

  private def metricValue(author: String, metric: CollaborationMetric, window: YearWindow): Option[Value] = {
    val selected = paperSet(window).filter(_.authors.exists(name => normalize(name) == normalize(author)))
    if selected.isEmpty then return None
    val coauthorCounts = selected.map(p => p.authors.map(canonicalName).distinct.count(_ != author))
    val value: Option[Double] = metric match {
      case CollaborationMetric.PublicationCount => Some(selected.size.toDouble)
      case CollaborationMetric.DistinctCoauthorCount =>
        Some(selected.flatMap(_.authors.map(canonicalName).distinct.filterNot(_ == author)).distinct.size.toDouble)
      case CollaborationMetric.TotalCoauthorOccurrences => Some(coauthorCounts.sum.toDouble)
      case CollaborationMetric.AverageCoauthorsPerPaper => Some(coauthorCounts.sum.toDouble / selected.size)
      case CollaborationMetric.MaximumCoauthorsOnOnePaper => Some(coauthorCounts.max.toDouble)
      case CollaborationMetric.MaximumTeamSize => Some(selected.map(_.authors.map(canonicalName).distinct.size).max.toDouble)
      case CollaborationMetric.AverageTeamSize => Some(selected.map(_.authors.map(canonicalName).distinct.size).sum.toDouble / selected.size)
      case CollaborationMetric.WeightedDegree => Some(coauthorCounts.sum.toDouble)
      case CollaborationMetric.ComponentSize => Some(componentMembers(idByName(author), window).size.toDouble)
      case _ => None
    }
    value.map(Num(_))
  }

  private val supportedMetrics = Set(
    CollaborationMetric.PublicationCount,
    CollaborationMetric.DistinctCoauthorCount,
    CollaborationMetric.TotalCoauthorOccurrences,
    CollaborationMetric.AverageCoauthorsPerPaper,
    CollaborationMetric.MaximumCoauthorsOnOnePaper,
    CollaborationMetric.MaximumTeamSize,
    CollaborationMetric.AverageTeamSize,
    CollaborationMetric.WeightedDegree,
    CollaborationMetric.ComponentSize
  )

  def read(researcherId: String, metric: CollaborationMetric, window: YearWindow, runId: String)
      : BoundedRead[StoredMetric] = {
    if runId != run.runId then return BoundedRead.Missing
    if !supportedMetrics(metric) then return BoundedRead.Missing
    val author = nameById.get(researcherId) match {
      case Some(value) => value
      case None => return BoundedRead.Missing
    }
    metricValue(author, metric, window) match {
      case None => BoundedRead.Missing
      case Some(value) =>
        val p = provenance(researcherId, s"metric-$metric", window)
        val definition = s"local-exact-name-cohort-v1:$metric"
        val binding = MetricRunBinding(researcherId, metric, definition, window, runId, p)
        val row = Obj("researcherId" -> researcherId, "displayName" -> author, "value" -> value,
          "identityStatus" -> "accepted-local-name-key",
          "identityScope" -> "complete only within bounded source cohort; not globally resolved")
        BoundedRead.Found(StoredMetric(researcherId, metric, value, definition, binding, row), p, complete = true)
    }
  }

  def rank(metric: CollaborationMetric, window: YearWindow, runId: String, maxResults: Int,
      topic: Option[String], institution: Option[String], venue: Option[String], deadline: Instant)
      : BoundedRead[Vector[RankedMetric]] = {
    require(maxResults > 0)
    if runId != run.runId then return BoundedRead.Missing
    if topic.nonEmpty || institution.nonEmpty || venue.nonEmpty then
      return BoundedRead.Failed(StorageFailure("FilterUnavailable", s"$sourceDataset cohort has no typed topic, institution, or venue bindings", false))
    if !supportedMetrics(metric) then
      return BoundedRead.Failed(StorageFailure("MetricUnavailable", s"metric is not present in the bounded $sourceDataset cohort", false))
    val values = authors.flatMap(author => metricValue(author, metric, window).map { value =>
      val id = idByName(author)
      read(id, metric, window, runId) match {
        case BoundedRead.Found(stored, _, _) => (stored, value)
        case _ => throw new IllegalStateException("local cohort metric changed during ranking")
      }
    }).sortBy { case (stored, value) => (-value.num, stored.researcherId) }
    val ranked = values.take(maxResults).zipWithIndex.map { case ((stored, _), index) => RankedMetric(stored, index + 1) }
    val p = provenance(s"rank-$metric", "metric-ranking", window)
    if Instant.now().isAfter(deadline) then BoundedRead.Truncated(ranked, ReadLimitReason.Deadline)
    else BoundedRead.Found(ranked, p, complete = true)
  }

  def read(researcherId: String, window: YearWindow, runId: String, limit: Int)
      : BoundedRead[StoredCommunityEvidence] = {
    require(limit > 0)
    if runId != run.runId || !nameById.contains(researcherId) then return BoundedRead.Missing
    if !paperSet(window).exists(_.authors.exists(name => idByName(canonicalName(name)) == researcherId))
    then return BoundedRead.Missing
    val members = componentMembers(researcherId, window)
    if !members.contains(researcherId) then return BoundedRead.Missing
    val componentId = s"component:local-cohort-v1:${Hashing.sha256(members.mkString("\n"))}"
    val sourceRows = paperSet(window).filter(_.authors.exists(name => members.contains(idByName(canonicalName(name)))))
    val raw = Obj(
      "componentId" -> componentId,
      "componentSize" -> members.size,
      "componentScope" -> s"${papers.size}-record bounded source cohort only",
      "authorIdentityPolicy" -> "exact source display-name heuristic; not globally resolved",
      "memberResearcherIds" -> Arr.from(members),
      "sourceRecordIds" -> Arr.from(sourceRows.map(_.sourceRecordId).distinct.sorted),
      "sourceUrls" -> Arr.from(sourceRows.map(_.url).distinct.sorted)
    )
    val result = StoredCommunityEvidence(
      researcherId,
      communityId = None,
      communitySize = None,
      componentId = Some(componentId),
      componentSize = Some(members.size.toLong),
      crossCommunityEdges = None,
      selectedNeighbors = Vector.empty,
      bridgeMetric = None,
      rawProducerRows = Vector(raw)
    )
    BoundedRead.Found(result, provenance(researcherId, "bounded-cohort-connected-component", window), complete = true)
  }

  def researcherIds(window: YearWindow, runId: String, maxResults: Int, deadline: Instant)
      : BoundedRead[Vector[String]] = {
    require(maxResults > 0)
    if runId != run.runId then return BoundedRead.Missing
    val ids = paperSet(window).flatMap(_.authors.map(name => idByName(canonicalName(name)))).distinct.sorted
    if Instant.now().isAfter(deadline) then BoundedRead.Truncated(ids.take(maxResults), ReadLimitReason.Deadline)
    else if ids.size > maxResults then BoundedRead.Truncated(ids.take(maxResults), ReadLimitReason.ResultLimit)
    else BoundedRead.Found(ids, provenance("researcher-ids", "cohort-identities", window), complete = true)
  }

  def neighbors(researcherId: String, window: YearWindow, runId: String, maxResults: Int, deadline: Instant)
      : BoundedRead[Vector[PathHop]] = {
    require(maxResults > 0)
    if runId != run.runId || !nameById.contains(researcherId) then return BoundedRead.Missing
    val result = neighborsById(window).getOrElse(researcherId, Vector.empty).map { case (other, works) =>
      val evidence = Obj("identityStatus" -> "accepted-local-name-key",
        "identityScope" -> "exact source display string only; not globally resolved",
        "sourceRecordIds" -> Arr.from(works.map(_.sourceRecordId)),
        "dois" -> Arr.from(works.flatMap(_.doi)),
        "years" -> Arr.from(works.map(_.year).distinct.sorted), "titles" -> Arr.from(works.map(_.title)),
        "sourceUrls" -> Arr.from(works.map(_.url)), "sourceHashes" -> Arr.from(works.map(_.sourceHash)))
      PathHop(researcherId, other, works.size.toLong, works.map(_.workId).distinct, works.map(_.year).distinct.sorted,
        works.map(_.year).minOption, works.map(_.year).maxOption, evidence)
    }
    val p = provenance(researcherId, "coauthor-neighbors", window)
    if Instant.now().isAfter(deadline) then BoundedRead.Truncated(result.take(maxResults), ReadLimitReason.Deadline)
    else if result.size > maxResults then BoundedRead.Truncated(result.take(maxResults), ReadLimitReason.ResultLimit)
    else BoundedRead.Found(result, p, complete = true)
  }

  def shortestPath(sourceId: String, targetId: String, window: YearWindow, runId: String,
      maxDepth: Int, maxExpanded: Int, deadline: Instant): BoundedRead[PathSearch] = {
    require(maxDepth > 0 && maxExpanded > 0)
    if runId != run.runId || !nameById.contains(sourceId) || !nameById.contains(targetId) then return BoundedRead.Missing
    if sourceId == targetId then
      return BoundedRead.Found(PathSearch(Vector(sourceId), Vector.empty, PathSearchStatus.SourceIncomplete, 0,
        Some(s"path scope is the bounded exact-name $sourceDataset cohort"), Some(provenance(sourceId, "zero-hop-path", window))),
        provenance(sourceId, "zero-hop-path", window), complete = false)
    val adjacency = neighborsById(window)
    var frontier = Vector(Vector(sourceId))
    var visited = Set(sourceId)
    var expanded = 0
    var foundPath: Option[BoundedRead[PathSearch]] = None
    while frontier.nonEmpty && frontier.head.size <= maxDepth && expanded < maxExpanded &&
        !Instant.now().isAfter(deadline) && foundPath.isEmpty do {
      val next = Vector.newBuilder[Vector[String]]
      var frontierIndex = 0
      while frontierIndex < frontier.size && foundPath.isEmpty && expanded < maxExpanded do {
        val path = frontier(frontierIndex)
        expanded += 1
        val current = path.last
        val adjacent = adjacency.getOrElse(current, Vector.empty)
        var adjacentIndex = 0
        while adjacentIndex < adjacent.size && foundPath.isEmpty do {
          val other = adjacent(adjacentIndex)._1
          if !visited(other) then {
            val newPath = path :+ other
            if other == targetId then {
              val hops = newPath.sliding(2).map { pair =>
                val hop = adjacency.getOrElse(pair.head, Vector.empty).find(_._1 == pair.last).get
                PathHop(pair.head, pair.last, hop._2.size.toLong, hop._2.map(_.workId), hop._2.map(_.year).distinct.sorted,
                  hop._2.map(_.year).minOption, hop._2.map(_.year).maxOption,
                  Obj("identityStatus" -> "accepted-local-name-key",
                    "identityScope" -> "exact source display string only; not globally resolved",
                    "sourceRecordIds" -> Arr.from(hop._2.map(_.sourceRecordId)),
                    "dois" -> Arr.from(hop._2.flatMap(_.doi)), "titles" -> Arr.from(hop._2.map(_.title)),
                    "sourceUrls" -> Arr.from(hop._2.map(_.url)), "sourceHashes" -> Arr.from(hop._2.map(_.sourceHash))))
              }.toVector
              val p = provenance(sourceId, "bounded-cohort-shortest-path", window)
              val result = PathSearch(newPath, hops, PathSearchStatus.GloballyShortest, expanded,
                Some(s"shortest within ${papers.size}-record bounded cohort only; not a global scholarly path claim"), Some(p))
              foundPath = Some(BoundedRead.Found(result, p, complete = true))
            } else {
              visited += other
              next += newPath
            }
          }
          adjacentIndex += 1
        }
        frontierIndex += 1
      }
      frontier = next.result()
    }
    if foundPath.nonEmpty then return foundPath.get
    val status = if Instant.now().isAfter(deadline) then PathSearchStatus.Deadline
    else if expanded >= maxExpanded then PathSearchStatus.ExpansionLimit
    else if frontier.nonEmpty && frontier.head.size > maxDepth then PathSearchStatus.DepthExhausted
    else PathSearchStatus.SourceIncomplete
    val p = provenance(sourceId, "bounded-cohort-path-search", window)
    val result = PathSearch(Vector.empty, Vector.empty, status, expanded,
      Some("no global path claim; source is a bounded exact-name cohort"), Some(p))
    if status == PathSearchStatus.SourceIncomplete then BoundedRead.Found(result, p, complete = false)
    else BoundedRead.Truncated(result, status match {
      case PathSearchStatus.Deadline => ReadLimitReason.Deadline
      case PathSearchStatus.ExpansionLimit => ReadLimitReason.ExpansionLimit
      case _ => ReadLimitReason.DepthLimit
    })
  }
}
