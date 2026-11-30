package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.time.{Clock, Instant}
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import scala.util.control.NonFatal
import ujson.*
import upickle.default.writeJs

final case class GraphQuery(
    window: YearWindow,
    limit: Int,
    offset: Int,
    direction: String,
    depth: Int,
    edgeTypes: Vector[String]
)

/** Bounded caller-scoped graph reads over the existing graph storage port. */
final class GraphReadService(
    config: ServiceConfig,
    graph: Option[ResearchGraphReadPort],
    runId: String,
    defaultWindow: Option[YearWindow],
    dependencies: ServiceDependencyGuard,
    clock: Clock = Clock.systemUTC(),
    signingKey: Array[Byte] = GraphCursor.randomKey()
) {
  private val MaxExactJsonInteger = 9007199254740991L
  require(signingKey.length >= 32)
  private val cursor = new GraphCursor(signingKey, clock)

  def neighbors(
      caller: Caller,
      researcherId: String,
      parameters: Map[String, String],
      traceId: String
  ): Either[ApiError, Value] = {
    if (!Identifiers.validResearcherId(researcherId))
      return Left(ApiError(400, "INVALID_NODE_ID", "Node ID is invalid."))
    val allowed = Set("yearFrom", "yearTo", "limit", "cursor", "direction", "depth", "edgeTypes")
    if (parameters.keySet.diff(allowed).nonEmpty)
      return Left(
        ApiError(400, "UNKNOWN_PARAMETER", "Graph request contains unsupported parameters.")
      )
    val window = parseWindow(parameters) match {
      case Some(value) => value
      case None        =>
        return Left(ApiError(400, "INVALID_WINDOW", "Graph reads require a valid year range."))
    }
    val limit = parameters.get("limit") match {
      case None        => Some(25)
      case Some(value) => value.toIntOption
    }
    if (limit.isEmpty || limit.exists(n => n < 1 || n > 100))
      return Left(ApiError(400, "INVALID_GRAPH_LIMIT", "limit must be between 1 and 100."))
    val direction = parameters.getOrElse("direction", "both")
    val depth = parameters.get("depth") match {
      case None        => Some(1)
      case Some(value) => value.toIntOption
    }
    if (depth.isEmpty || depth.exists(_ < 1))
      return Left(ApiError(400, "INVALID_GRAPH_DEPTH", "depth must be a positive integer."))
    val edgeTypes = parameters
      .get("edgeTypes")
      .map(_.split(",", -1).toVector)
      .getOrElse(Vector("COAUTHORED_WITH"))
    if (direction != "both" || depth.get != 1 || edgeTypes != Vector("COAUTHORED_WITH"))
      return Left(
        ApiError(
          422,
          "UNSUPPORTED_GRAPH_CONSTRAINT",
          "This runtime supports only depth-one undirected COAUTHORED_WITH reads."
        )
      )
    var request = GraphQuery(window, limit.get, 0, direction, depth.get, edgeTypes)
    parameters.get("cursor") match {
      case Some(token) =>
        cursor.decode(token, caller.principalId, researcherId, runId, request) match {
          case Left(error)    => return Left(error)
          case Right(decoded) => request = decoded
        }
      case None => ()
    }
    val reader = graph match {
      case Some(value) => value
      case None        =>
        return Left(
          ApiError(503, "GRAPH_UNAVAILABLE", "Graph reads are not configured.", retryable = true)
        )
    }
    val deadline = clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong)
    val read = dependencies.call[BoundedRead[Vector[PathHop]]](
      "graph",
      deadline,
      maxAttempts = config.maxReadAttempts,
      isFailure = { case BoundedRead.Failed(_) => true; case _ => false },
      retryable = {
        case BoundedRead.Failed(f) => f.retryable && !f.outcomeUncertain; case _ => false
      }
    ) {
      reader.neighbors(researcherId, window, runId, 100, deadline)
    }
    read.flatMap {
      case BoundedRead.Found(values, provenance, complete)
          if validHops(researcherId, window, values) && provenance.runId == runId =>
        Right(
          pageJson(
            caller,
            researcherId,
            request,
            values.sortBy(_.toResearcherId),
            complete,
            None,
            Some(provenance),
            traceId
          )
        )
      case BoundedRead.Found(_, _, _) =>
        Left(
          ApiError(502, "GRAPH_BINDING_INVALID", "Graph response failed its source binding check.")
        )
      case BoundedRead.Truncated(values, reason) =>
        if (!validHops(researcherId, window, values))
          Left(
            ApiError(
              502,
              "GRAPH_BINDING_INVALID",
              "Graph response failed its source binding check."
            )
          )
        else
          Right(
            pageJson(
              caller,
              researcherId,
              request,
              values.sortBy(_.toResearcherId),
              complete = false,
              Some(reason.toString),
              None,
              traceId
            )
          )
      case BoundedRead.Missing   => Left(ApiError(404, "NOT_FOUND", "Graph record was not found."))
      case BoundedRead.Failed(_) =>
        Left(ApiError(502, "GRAPH_READ_FAILED", "Graph read failed.", retryable = true))
    }
  }

  def node(
      caller: Caller,
      researcherId: String,
      parameters: Map[String, String],
      traceId: String
  ): Either[ApiError, Value] = {
    if (!Identifiers.validResearcherId(researcherId))
      return Left(ApiError(400, "INVALID_NODE_ID", "Node ID is invalid."))
    if (parameters.keySet.diff(Set("yearFrom", "yearTo")).nonEmpty)
      return Left(
        ApiError(400, "UNKNOWN_PARAMETER", "Node request contains unsupported parameters.")
      )
    val window = parseWindow(parameters) match {
      case Some(value) => value
      case None        =>
        return Left(ApiError(400, "INVALID_WINDOW", "Graph reads require a valid year range."))
    }
    val reader = graph match {
      case Some(value) => value
      case None        =>
        return Left(
          ApiError(503, "GRAPH_UNAVAILABLE", "Graph reads are not configured.", retryable = true)
        )
    }
    val deadline = clock.instant().plusMillis(config.dependencyDeadlineMillis.toLong)
    val list = dependencies
      .call[BoundedRead[Vector[String]]](
        "graph",
        deadline,
        maxAttempts = config.maxReadAttempts,
        isFailure = { case BoundedRead.Failed(_) => true; case _ => false },
        retryable = {
          case BoundedRead.Failed(f) => f.retryable && !f.outcomeUncertain; case _ => false
        }
      ) {
        reader.researcherIds(window, runId, 100, deadline)
      }
      .flatMap {
        case BoundedRead.Found(ids, provenance, true)
            if ids.size <= 100 && ids.forall(Identifiers.validResearcherId) &&
              provenance.runId == runId && ids.contains(researcherId) =>
          Right(
            Obj(
              "nodeId" -> researcherId,
              "nodeType" -> "RESEARCHER",
              "window" -> writeJs(window),
              "runId" -> runId,
              "provenance" -> writeJs(provenance),
              "traceId" -> traceId
            )
          )
        case BoundedRead.Found(ids, provenance, true)
            if ids.size <= 100 && ids.forall(Identifiers.validResearcherId) &&
              provenance.runId == runId && !ids.contains(researcherId) =>
          Left(ApiError(404, "NOT_FOUND", "Graph node was not found."))
        case BoundedRead.Found(_, _, false) =>
          Left(
            ApiError(
              503,
              "GRAPH_SOURCE_INCOMPLETE",
              "Graph node existence could not be established.",
              retryable = true
            )
          )
        case BoundedRead.Truncated(_, _) =>
          Left(
            ApiError(
              503,
              "GRAPH_SOURCE_INCOMPLETE",
              "Graph node existence could not be established.",
              retryable = true
            )
          )
        case BoundedRead.Missing   => Left(ApiError(404, "NOT_FOUND", "Graph node was not found."))
        case BoundedRead.Failed(_) =>
          Left(ApiError(502, "GRAPH_READ_FAILED", "Graph read failed.", retryable = true))
        case BoundedRead.Found(_, _, _) =>
          Left(
            ApiError(
              502,
              "GRAPH_BINDING_INVALID",
              "Graph response failed its source binding check."
            )
          )
      }
    list
  }

  private def pageJson(
      caller: Caller,
      id: String,
      request: GraphQuery,
      values: Vector[PathHop],
      complete: Boolean,
      reason: Option[String],
      provenance: Option[Provenance],
      traceId: String
  ): Value = {
    val start = math.min(request.offset, values.size)
    val page = values.slice(start, math.min(values.size, start + request.limit))
    val nextOffset = start + page.size
    val moreKnown = nextOffset < values.size
    val next =
      if (moreKnown && nextOffset < 100)
        Some(
          cursor.encode(
            caller.principalId,
            id,
            runId,
            request.copy(offset = nextOffset),
            clock.instant().plusSeconds(300)
          )
        )
      else None
    val pageComplete = complete && !moreKnown
    val obj = Obj(
      "researcherId" -> id,
      "complete" -> pageComplete,
      "sourceComplete" -> complete,
      "pageHasMore" -> moreKnown,
      "limitReason" -> reason
        .orElse(Option.when(moreKnown)("page-size"))
        .map(Str(_))
        .getOrElse(Null),
      "neighbors" -> Arr.from(page.map(pathHopJson)),
      "nextCursor" -> next.map(Str(_)).getOrElse(Null),
      "traceId" -> traceId
    )
    provenance.foreach(p => obj("provenance") = writeJs(p))
    obj
  }

  private def parseWindow(parameters: Map[String, String]): Option[YearWindow] = {
    (parameters.get("yearFrom"), parameters.get("yearTo")) match {
      case (None, None)       => defaultWindow
      case (Some(a), Some(b)) =>
        for {
          from <- a.toIntOption if from >= 0 && from <= 3000
          to <- b.toIntOption if to >= from && to <= 3000
        } yield YearWindow(from, to)
      case _ => None
    }
  }

  private def pathHopJson(hop: PathHop): Value = Obj(
    "fromResearcherId" -> hop.fromResearcherId,
    "toResearcherId" -> hop.toResearcherId,
    "jointPublicationCount" -> Num(hop.jointPublicationCount.toDouble),
    "supportingWorkIds" -> Arr.from(hop.supportingWorkIds.map(Str(_))),
    "years" -> Arr.from(hop.years.map(Num(_))),
    "firstYear" -> hop.firstYear.map(Num(_)).getOrElse(Null),
    "lastYear" -> hop.lastYear.map(Num(_)).getOrElse(Null)
  )

  private def validHops(source: String, window: YearWindow, values: Vector[PathHop]): Boolean =
    values.size <= 100 && values.forall(h =>
      h.fromResearcherId == source &&
        Identifiers.validResearcherId(h.toResearcherId) && h.toResearcherId != source &&
        h.jointPublicationCount >= 0 && h.jointPublicationCount <= MaxExactJsonInteger && h.supportingWorkIds.size <= 100 &&
        h.supportingWorkIds.forall(Identifiers.validWorkId) && h.years.size <= 100 &&
        h.years.forall(y => y >= window.start && y <= window.end) &&
        h.firstYear.zip(h.lastYear).forall { case (a, b) => a <= b }
    ) &&
      values.map(_.toResearcherId).distinct.size == values.size
}

private[services] final class GraphCursor(secret: Array[Byte], clock: Clock) {
  private val key = secret.clone()

  def encode(
      caller: String,
      id: String,
      runId: String,
      request: GraphQuery,
      expiry: Instant
  ): String = {
    val payload = Obj(
      "caller" -> caller,
      "node" -> id,
      "runId" -> runId,
      "yearFrom" -> request.window.start,
      "yearTo" -> request.window.end,
      "limit" -> request.limit,
      "offset" -> request.offset,
      "direction" -> request.direction,
      "depth" -> request.depth,
      "edgeTypes" -> Arr.from(request.edgeTypes.map(Str(_))),
      "expiresAt" -> JsonNumbers.exactLong(expiry.getEpochSecond)
    )
    val bytes = CanonicalJson.render(payload).getBytes(StandardCharsets.UTF_8)
    Base64.getUrlEncoder.withoutPadding().encodeToString(bytes) + "." +
      Base64.getUrlEncoder.withoutPadding().encodeToString(mac(bytes))
  }

  def decode(
      token: String,
      caller: String,
      id: String,
      runId: String,
      expected: GraphQuery
  ): Either[ApiError, GraphQuery] = try {
    if (token.length > 2048) throw new IllegalArgumentException()
    val parts = token.split("\\.", -1)
    if (parts.length != 2) throw new IllegalArgumentException()
    val bytes = Base64.getUrlDecoder.decode(parts(0))
    val signature = Base64.getUrlDecoder.decode(parts(1))
    if (!java.security.MessageDigest.isEqual(mac(bytes), signature))
      throw new IllegalArgumentException()
    val value = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    if (
      value("caller").str != caller || value("node").str != id || value("runId").str != runId ||
      value("yearFrom").num.toInt != expected.window.start || value(
        "yearTo"
      ).num.toInt != expected.window.end ||
      value("limit").num.toInt != expected.limit || value("direction").str != expected.direction ||
      value("depth").num.toInt != expected.depth || value("edgeTypes").arr
        .map(_.str)
        .toVector != expected.edgeTypes ||
      value("expiresAt").num.toLong <= clock.instant().getEpochSecond
    )
      throw new IllegalArgumentException()
    val offset = value("offset").num.toInt
    if (offset < 0 || offset >= 100) throw new IllegalArgumentException()
    Right(expected.copy(offset = offset))
  } catch {
    case NonFatal(_) =>
      Left(
        ApiError(
          400,
          "INVALID_CURSOR",
          "Graph cursor is invalid, expired, or bound to different request parameters."
        )
      )
  }

  private def mac(bytes: Array[Byte]): Array[Byte] = {
    val hmac = Mac.getInstance("HmacSHA256")
    hmac.init(new SecretKeySpec(key, "HmacSHA256"))
    hmac.doFinal(bytes)
  }
}

private[services] object GraphCursor {
  def randomKey(): Array[Byte] = {
    val bytes = new Array[Byte](32)
    new java.security.SecureRandom().nextBytes(bytes)
    bytes
  }
}
