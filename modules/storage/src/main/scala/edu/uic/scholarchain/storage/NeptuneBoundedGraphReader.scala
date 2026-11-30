package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.time.Instant
import ujson.*

/** Bounded BFS over an explicitly run/window/source-hash-scoped Neptune graph. Completeness is an
  * external source-manifest assertion and defaults false; local fixtures never assert it.
  */
final class NeptuneBoundedGraphReader(
    store: NeptuneReadStore,
    run: RunProvenance,
    sourceComplete: Boolean = false,
    maxRequestsPerOperation: Int = 256,
    maxBytesPerOperation: Long = 32L * 1024 * 1024,
    perRequestTimeoutMillis: Long = 5000L,
    maxPageRows: Int = 100,
    maxNeighborsPerResearcher: Int = 10000
) extends ResearchGraphReadPort {
  require(
    maxRequestsPerOperation > 0 && maxBytesPerOperation > 0 && perRequestTimeoutMillis > 0 && maxNeighborsPerResearcher > 0
  )
  require(
    maxPageRows == 100,
    "the allowlisted Neptune page query has a fixed 100-row page plus sentinel"
  )

  private def scope(window: YearWindow, runId: String): Boolean =
    runId == run.runId && run.windowStart.contains(window.start) && run.windowEnd.contains(
      window.end
    ) && run.windowLabel.nonEmpty

  private def provenance(record: String): Provenance = Provenance(
    SourceType.ScholarChain,
    "neptune-readback",
    record,
    run.sourceSnapshot,
    None,
    Schema.Current,
    run.runId,
    "bounded-parameterized-neptune-read",
    run.policyVersion,
    Vector(run.sourceHash, run.identityResolutionHash),
    Instant.now().toString
  )

  private def resultRows(value: Value): Vector[Value] = value match {
    case obj: Obj =>
      obj.obj.get("results") match {
        case Some(arr: Arr) => arr.value.toVector
        case _ => throw new IllegalArgumentException("Neptune response has no results array")
      }
    case arr: Arr => arr.value.toVector
    case _ => throw new IllegalArgumentException("Neptune response must be an object or array")
  }

  private def string(row: Value, key: String): String = row.obj.get(key) match {
    case Some(Str(v)) if v.nonEmpty => v
    case _ => throw new IllegalArgumentException("Neptune row is missing a string field")
  }
  private def long(row: Value, key: String): Long = row.obj.get(key) match {
    case Some(Num(n)) if n.isWhole && n >= 0 && n <= JsonNumbers.maxExactInteger => n.toLong
    case _                                                                       =>
      throw new IllegalArgumentException("Neptune row is missing a nonnegative integer field")
  }
  private def years(row: Value, window: YearWindow): (Vector[String], Vector[Int]) =
    row.obj.get("publications") match {
      case Some(arr: Arr) =>
        val entries = arr.value.toVector
          .filter(_ != Null)
          .map { value =>
            val work = string(value, "workId")
            val year = value.obj.get("year") match {
              case Some(Num(n))
                  if n.isWhole && n >= window.start && n <= window.end && n <= Int.MaxValue =>
                n.toInt
              case _ => throw new IllegalArgumentException("Neptune publication year is invalid")
            }
            work -> year
          }
          .distinct
          .sortBy(_._1)
        entries.map(_._1) -> entries.map(_._2)
      case _ => throw new IllegalArgumentException("Neptune row has no publication evidence array")
    }

  private final case class Page(values: Vector[Value], exhausted: Boolean)

  private def fetchPage(
      node: String,
      afterId: String,
      window: YearWindow,
      guard: StorageCallGuard
  ): Page = {
    val response = guard.request(_ =>
      store.query(
        NeptuneQueries.adjacency,
        Obj(
          "researcherId" -> Str(node),
          "afterId" -> Str(afterId),
          "windowLabel" -> Str(run.windowLabel.get),
          "runId" -> Str(run.runId),
          "sourceHash" -> Str(run.sourceHash),
          "windowStart" -> Num(window.start),
          "windowEnd" -> Num(window.end)
        )
      )
    )
    val bytes = response.render().getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong
    guard.addBytes(bytes)
    val rows = resultRows(response)
    if rows.size > maxPageRows + 1 then
      throw new IllegalArgumentException("Neptune page exceeds sentinel bound")
    val ids = rows.map(string(_, "researcherId"))
    require(
      ids.forall(Identifiers.validResearcherId) && ids.distinct.size == ids.size && ids.forall(
        _ > afterId
      ) && ids.sliding(2).forall(pair => pair.size < 2 || pair.head < pair.last),
      "Neptune keyset page is invalid or out of order"
    )
    Page(rows.take(maxPageRows), rows.size <= maxPageRows)
  }

  private def readNeighbors(
      node: String,
      window: YearWindow,
      maxResults: Int,
      guard: StorageCallGuard
  ): Either[ReadLimitReason, Vector[PathHop]] = {
    val out = Vector.newBuilder[PathHop]
    var count = 0
    var after = ""
    var exhausted = false
    while !exhausted do {
      val page = fetchPage(node, after, window, guard)
      val hops = page.values.map { row =>
        val neighbor = string(row, "researcherId")
        require(
          Identifiers.validResearcherId(neighbor) && neighbor > after,
          "Neptune adjacency keyset row is invalid or out of order"
        )
        val weight = long(row, "jointPublicationCount")
        val (works, publicationYears) = years(row, window)
        require(
          works.forall(Identifiers.validWorkId) && works.distinct.size == works.size,
          "Neptune publication IDs are invalid or duplicated"
        )
        if works.size.toLong != weight then
          throw new IllegalArgumentException(
            "Neptune edge support and exact publication readback disagree"
          )
        val first = row.obj.get("firstYear").collect {
          case Num(n) if n.isWhole && n >= window.start && n <= window.end && n <= Int.MaxValue =>
            n.toInt
        }
        val last = row.obj.get("lastYear").collect {
          case Num(n) if n.isWhole && n >= window.start && n <= window.end && n <= Int.MaxValue =>
            n.toInt
        }
        require(
          first.nonEmpty && last.nonEmpty && publicationYears.nonEmpty && first.contains(
            publicationYears.min
          ) && last.contains(publicationYears.max),
          "Neptune edge year bounds do not match exact publication readback"
        )
        PathHop(node, neighbor, weight, works, publicationYears, first, last, row)
      }
      require(
        hops.map(_.toResearcherId).distinct.size == hops.size,
        "Neptune adjacency page contains duplicate neighbors"
      )
      count += hops.size
      if count > maxResults then return Left(ReadLimitReason.ResultLimit)
      out ++= hops
      exhausted = page.exhausted
      if !exhausted then
        after = hops.lastOption
          .map(_.toResearcherId)
          .getOrElse(throw new IllegalArgumentException("Neptune keyset page made no progress"))
    }
    Right(out.result())
  }

  private def guardFor(deadline: Instant): StorageCallGuard = {
    val now = System.currentTimeMillis()
    val deadlineMs = deadline.toEpochMilli
    require(deadlineMs > now, "graph request deadline has elapsed")
    new StorageCallGuard(
      maxRequestsPerOperation,
      maxBytesPerOperation,
      deadlineMs,
      perRequestTimeoutMillis,
      () => System.currentTimeMillis()
    )
  }

  private def failed[A]: BoundedRead[A] =
    BoundedRead.Failed(
      StorageFailure(
        "NeptuneReadFailed",
        "bounded Neptune graph read failed",
        false,
        outcomeUncertain = false
      )
    )

  def neighbors(
      id: String,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[PathHop]] = {
    require(Identifiers.validResearcherId(id) && maxResults > 0)
    if !scope(window, runId) then return BoundedRead.Missing
    var guard: StorageCallGuard = null
    try {
      guard = guardFor(deadline)
      readNeighbors(id, window, maxResults, guard) match {
        case Right(values) => BoundedRead.Found(values, provenance(id), sourceComplete)
        case Left(reason)  => BoundedRead.Truncated(Vector.empty, reason)
      }
    } catch {
      case e: Exception =>
        val reason = e match {
          case sf: StorageFailure if sf.code == "ContractTimeout" => Some(ReadLimitReason.Deadline)
          case _ if Instant.now().isAfter(deadline)               => Some(ReadLimitReason.Deadline)
          case _ if Option(e.getMessage).exists(_.contains("request budget")) =>
            Some(ReadLimitReason.RequestLimit)
          case _ if Option(e.getMessage).exists(_.contains("byte budget")) =>
            Some(ReadLimitReason.ByteLimit)
          case _ => None
        }
        reason.map(r => BoundedRead.Truncated(Vector.empty, r)).getOrElse(failed)
    } finally if guard != null then guard.close()
  }

  def researcherIds(
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[String]] = {
    require(maxResults > 0)
    if !scope(window, runId) then return BoundedRead.Missing
    var guard: StorageCallGuard = null
    try {
      guard = guardFor(deadline)
      val ids = Vector.newBuilder[String]
      var after = ""
      var count = 0
      var exhausted = false
      while !exhausted do {
        val response = guard.request(_ =>
          store.query(
            NeptuneQueries.researchers,
            Obj(
              "afterId" -> Str(after),
              "runId" -> Str(run.runId),
              "sourceHash" -> Str(run.sourceHash)
            )
          )
        )
        guard.addBytes(
          response.render().getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong
        )
        val rows = resultRows(response)
        if rows.size > maxPageRows + 1 then
          throw new IllegalArgumentException("Neptune researcher page exceeds sentinel bound")
        val page = rows.take(maxPageRows).map(string(_, "researcherId"))
        require(
          page.forall(
            Identifiers.validResearcherId
          ) && page.distinct.size == page.size && page.headOption.forall(_ > after) && page
            .sliding(2)
            .forall(pair => pair.size < 2 || pair.head < pair.last),
          "Neptune researcher keyset page is invalid or out of order"
        )
        ids ++= page
        count += page.size
        if count > maxResults then
          return BoundedRead.Truncated(ids.result().take(maxResults), ReadLimitReason.ResultLimit)
        exhausted = rows.size <= maxPageRows
        if !exhausted then
          after = page.lastOption.getOrElse(
            throw new IllegalArgumentException("Neptune keyset page made no progress")
          )
      }
      BoundedRead.Found(ids.result(), provenance("researcher-list"), sourceComplete)
    } catch {
      case e: Exception =>
        val reason = e match {
          case sf: StorageFailure if sf.code == "ContractTimeout" => Some(ReadLimitReason.Deadline)
          case _ if Instant.now().isAfter(deadline)               => Some(ReadLimitReason.Deadline)
          case _ if Option(e.getMessage).exists(_.contains("request budget")) =>
            Some(ReadLimitReason.RequestLimit)
          case _ if Option(e.getMessage).exists(_.contains("byte budget")) =>
            Some(ReadLimitReason.ByteLimit)
          case _ => None
        }
        reason.map(r => BoundedRead.Truncated(Vector.empty, r)).getOrElse(failed)
    } finally if guard != null then guard.close()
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
    require(Identifiers.validResearcherId(sourceId) && Identifiers.validResearcherId(targetId))
    require(maxDepth > 0 && maxExpanded > 0)
    if !scope(window, runId) then return BoundedRead.Missing
    val p = provenance(sourceId + "->" + targetId)
    if sourceId == targetId then
      return BoundedRead.Found(
        PathSearch(
          Vector(sourceId),
          Vector.empty,
          PathSearchStatus.GloballyShortest,
          0,
          None,
          Some(p)
        ),
        p,
        complete = true
      )
    var guard: StorageCallGuard = null
    var expanded = 0
    try {
      guard = guardFor(deadline)
      var frontier = Vector((sourceId, Vector(sourceId), Vector.empty[PathHop]))
      var visited = Set(sourceId)
      var depth = 0
      while frontier.nonEmpty && depth < maxDepth do {
        if Instant.now().isAfter(deadline) then
          return BoundedRead.Truncated(
            PathSearch(
              Vector.empty,
              Vector.empty,
              PathSearchStatus.Deadline,
              expanded,
              Some("request deadline elapsed"),
              Some(p)
            ),
            ReadLimitReason.Deadline
          )
        if expanded + frontier.size > maxExpanded then
          return BoundedRead.Truncated(
            PathSearch(
              Vector.empty,
              Vector.empty,
              PathSearchStatus.ExpansionLimit,
              expanded,
              Some("graph expansion cap reached"),
              Some(p)
            ),
            ReadLimitReason.ExpansionLimit
          )
        val ordered = frontier.sortBy(_._2.mkString("\u0000"))
        val expandedBuilder =
          Vector.newBuilder[(String, Vector[String], Vector[PathHop], Vector[PathHop])]
        var nodeIndex = 0
        while nodeIndex < ordered.size do {
          val (node, path, hops) = ordered(nodeIndex)
          expanded += 1
          readNeighbors(node, window, maxResults = maxNeighborsPerResearcher, guard) match {
            case Left(reason) =>
              return BoundedRead.Truncated(
                PathSearch(
                  Vector.empty,
                  Vector.empty,
                  PathSearchStatus.ResultTruncated,
                  expanded,
                  Some(reason.toString),
                  Some(p)
                ),
                reason
              )
            case Right(edges) => expandedBuilder += ((node, path, hops, edges))
          }
          nodeIndex += 1
        }
        val expandedFrontier = expandedBuilder.result()
        val hits = expandedFrontier.flatMap { case (_, path, hops, edges) =>
          edges.filter(_.toResearcherId == targetId).map(e => (path :+ targetId, hops :+ e))
        }
        if hits.nonEmpty then {
          val (path, hops) = hits.minBy(_._1.mkString("\u0000"))
          val status = if hops.size == 1 || sourceComplete then PathSearchStatus.GloballyShortest
          else PathSearchStatus.SourceIncomplete
          return BoundedRead.Found(
            PathSearch(path, hops, status, expanded, None, Some(p)),
            p,
            complete = status == PathSearchStatus.GloballyShortest
          )
        }
        val next = Vector.newBuilder[(String, Vector[String], Vector[PathHop])]
        expandedFrontier.foreach { case (_, path, hops, edges) =>
          edges.foreach { edge =>
            if !visited.contains(edge.toResearcherId) then {
              visited += edge.toResearcherId
              next += ((edge.toResearcherId, path :+ edge.toResearcherId, hops :+ edge))
            }
          }
        }
        frontier = next.result().sortBy(_._2.mkString("\u0000"))
        depth += 1
      }
      if frontier.nonEmpty then
        BoundedRead.Truncated(
          PathSearch(
            Vector.empty,
            Vector.empty,
            PathSearchStatus.DepthExhausted,
            expanded,
            Some("maximum depth reached before search exhaustion"),
            Some(p)
          ),
          ReadLimitReason.DepthLimit
        )
      else if sourceComplete then
        BoundedRead.Found(
          PathSearch(Vector.empty, Vector.empty, PathSearchStatus.NoPath, expanded, None, Some(p)),
          p,
          complete = true
        )
      else
        BoundedRead.Found(
          PathSearch(
            Vector.empty,
            Vector.empty,
            PathSearchStatus.SourceIncomplete,
            expanded,
            Some("source coverage is not asserted complete"),
            Some(p)
          ),
          p,
          complete = false
        )
    } catch {
      case e: Exception =>
        val timedOut = e match {
          case sf: StorageFailure => sf.code == "ContractTimeout"; case _ => false
        }
        if timedOut || Instant.now().isAfter(deadline) then
          BoundedRead.Truncated(
            PathSearch(
              Vector.empty,
              Vector.empty,
              PathSearchStatus.Deadline,
              expanded,
              Some(ReadLimitReason.Deadline.toString),
              Some(p)
            ),
            ReadLimitReason.Deadline
          )
        else if Option(e.getMessage).exists(_.contains("request budget")) then
          BoundedRead.Truncated(
            PathSearch(
              Vector.empty,
              Vector.empty,
              PathSearchStatus.RequestLimit,
              expanded,
              Some(ReadLimitReason.RequestLimit.toString),
              Some(p)
            ),
            ReadLimitReason.RequestLimit
          )
        else if Option(e.getMessage).exists(_.contains("byte budget")) then
          BoundedRead.Truncated(
            PathSearch(
              Vector.empty,
              Vector.empty,
              PathSearchStatus.ResultTruncated,
              expanded,
              Some(ReadLimitReason.ByteLimit.toString),
              Some(p)
            ),
            ReadLimitReason.ByteLimit
          )
        else failed
    } finally if guard != null then guard.close()
  }
}
