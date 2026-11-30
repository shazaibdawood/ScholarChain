package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import java.net.URI
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import scala.util.control.NonFatal
import ujson.*

final case class ApiError(
    status: Int,
    code: String,
    message: String,
    retryable: Boolean = false,
    resource: Option[ApiErrorResource] = None
) {
  require(status >= 400 && status <= 599)
  require(code.matches("[A-Z][A-Z0-9_]{0,63}"))
  require(message.nonEmpty && message.length <= 256)
}

final case class ApiErrorResource(queryId: String, jobId: String, statusUrl: String)
    derives upickle.default.ReadWriter {
  private val JobIdPattern =
    "^job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
  private val ExpectedPath = s"/v1/jobs/$jobId"
  require(Identifiers.validQueryId(queryId))
  require(jobId != null && jobId.matches(JobIdPattern))
  require(statusUrl != null && statusUrl.length <= 512 && validStatusUrl(statusUrl))

  private def validStatusUrl(value: String): Boolean = try {
    if (value == ExpectedPath) true
    else {
      val uri = URI.create(value)
      uri.getScheme != null && uri.getScheme.equalsIgnoreCase("http") &&
      uri.getRawUserInfo == null && uri.getHost != null &&
      !uri.getHost.equalsIgnoreCase("localhost") && ServiceConfig.isLoopback(uri.getHost) &&
      uri.getPort >= 1 && uri.getPort <= 65535 && uri.getRawPath == ExpectedPath &&
      uri.getRawQuery == null && uri.getRawFragment == null
    }
  } catch { case NonFatal(_) => false }
}

final case class ApiErrorBody(
    error: String,
    message: String,
    traceId: String,
    retryable: Boolean,
    resource: Option[ApiErrorResource] = None
) derives upickle.default.ReadWriter

final case class QuerySubmission(
    question: String,
    constraints: RuntimeQueryConstraints,
    includeEvidence: Boolean,
    includeScores: Boolean,
    includeUncertainty: Boolean,
    asynchronous: Boolean = false
)

object ApiContract {
  val MaxQuestionChars = 16 * 1024
  val MaxFiltersPerKind = 16
  val MaxFilterChars = 256

  private val RootFields = Set("question", "constraints", "analysis", "retrieval", "output", "mode")
  private val ConstraintFields = Set("yearFrom", "yearTo", "topics", "institutions", "venues")
  private val AnalysisFields = Set(
    "rankingMetric",
    "includeTeamSize",
    "includeBridgeMetrics",
    "includeCommunities",
    "includePaths"
  )
  private val RetrievalFields = Set("graphLimit", "vectorLimit", "maxPathDepth", "mode")
  private val OutputFields = Set("includeEvidence", "includeScores", "includeUncertainty")

  def decodeQuery(bytes: Array[Byte], maxBytes: Int): Either[ApiError, QuerySubmission] = {
    if (bytes.length > maxBytes)
      return Left(ApiError(413, "REQUEST_TOO_LARGE", "Request body exceeds the configured limit."))
    val decoder = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    val text = try decoder.decode(java.nio.ByteBuffer.wrap(bytes)).toString
    catch {
      case _: java.nio.charset.CharacterCodingException =>
        return Left(ApiError(400, "INVALID_UTF8", "Request body must be valid UTF-8."))
    }
    StrictJsonPreflight.validate(text, maxDepth = 16) match {
      case Left(error) => return Left(error)
      case Right(_)    => ()
    }
    val parsed = try ujson.read(text)
    catch {
      case _: ujson.ParseException =>
        return Left(ApiError(400, "MALFORMED_JSON", "Request body must contain valid JSON."))
    }
    decodeValue(parsed)
  }

  def decodeValue(value: Value): Either[ApiError, QuerySubmission] = try {
    val root = objectWithFields(value, RootFields, "request")
    val question = requiredString(root, "question", MaxQuestionChars)
    if (question.trim.isEmpty) fail("INVALID_QUESTION", "question must not be blank.")
    val constraints = decodeConstraints(required(root, "constraints"))
    val analysis = objectWithFields(required(root, "analysis"), AnalysisFields, "analysis")
    val rankingMetric = analysis.value.get("rankingMetric") match {
      case None | Some(Null) => None
      case Some(Str(s))      => Some(parseMetric(s))
      case _ => fail("INVALID_ANALYSIS", "analysis.rankingMetric must be a supported metric name.")
    }
    def bool(obj: Obj, name: String): Boolean = obj.value.get(name) match {
      case Some(Bool(v)) => v
      case _             => fail("INVALID_FIELD", s"$name must be a boolean.")
    }
    val includeTeamSize = bool(analysis, "includeTeamSize")
    val includeBridge = bool(analysis, "includeBridgeMetrics")
    val includeCommunities = bool(analysis, "includeCommunities")
    val includePaths = bool(analysis, "includePaths")
    val retrieval = objectWithFields(required(root, "retrieval"), RetrievalFields, "retrieval")
    val retrievalConstraints = RuntimeQueryConstraints(
      graphLimit = Some(requiredInt(retrieval, "graphLimit")),
      vectorLimit = Some(requiredInt(retrieval, "vectorLimit")),
      maxPathDepth = Some(requiredInt(retrieval, "maxPathDepth")),
      retrievalMode = retrieval.value.get("mode") match {
        case None             => None
        case Some(Str(value)) =>
          Some(
            RetrievalMode
              .fromWire(value)
              .getOrElse(
                fail("INVALID_RETRIEVAL_MODE", "retrieval.mode must be a supported retrieval mode.")
              )
          )
        case _ => fail("INVALID_RETRIEVAL_MODE", "retrieval.mode must be a string.")
      }
    )
    val output = objectWithFields(required(root, "output"), OutputFields, "output")
    val includeEvidence = bool(output, "includeEvidence")
    val includeScores = bool(output, "includeScores")
    val includeUncertainty = bool(output, "includeUncertainty")
    val requiredOperations =
      (if (includeTeamSize) Vector(QueryOperation.TeamSize) else Vector.empty) ++
        (if (includeBridge) Vector(QueryOperation.BridgeRanking) else Vector.empty) ++
        (if (includeCommunities) Vector(QueryOperation.Community) else Vector.empty) ++
        (if (includePaths) Vector(QueryOperation.ShortestPath) else Vector.empty)
    val forbiddenOperations =
      (if (includeTeamSize) Vector.empty else Vector(QueryOperation.TeamSize)) ++
        (if (includeBridge) Vector.empty else Vector(QueryOperation.BridgeRanking)) ++
        (if (includeCommunities) Vector.empty else Vector(QueryOperation.Community)) ++
        (if (includePaths) Vector.empty else Vector(QueryOperation.ShortestPath))
    if (includeScores)
      throw ApiDecodeFailure(
        ApiError(
          422,
          "UNSUPPORTED_OUTPUT",
          "Score fields are not produced by the accepted runtime."
        )
      )
    if (
      includeTeamSize && !rankingMetric.exists(m =>
        Set(
          CollaborationMetric.MaximumTeamSize,
          CollaborationMetric.AverageTeamSize
        ).contains(m)
      )
    )
      throw ApiDecodeFailure(
        ApiError(
          422,
          "UNSUPPORTED_ANALYSIS",
          "Team-size output requires a team-size ranking metric."
        )
      )
    if (includeBridge && !rankingMetric.contains(CollaborationMetric.BridgeScore))
      throw ApiDecodeFailure(
        ApiError(
          422,
          "UNSUPPORTED_ANALYSIS",
          "Bridge output requires a bridge-score ranking metric."
        )
      )
    val combined = constraints.copy(
      requestedMetric = rankingMetric,
      requiredOperations = requiredOperations,
      forbiddenOperations = forbiddenOperations,
      graphLimit = retrievalConstraints.graphLimit,
      vectorLimit = retrievalConstraints.vectorLimit,
      maxPathDepth = retrievalConstraints.maxPathDepth,
      retrievalMode = retrievalConstraints.retrievalMode
    )
    val asynchronous = root.value.get("mode") match {
      case None                      => false
      case Some(Str("synchronous"))  => false
      case Some(Str("asynchronous")) => true
      case _ => fail("INVALID_MODE", "mode must be synchronous or asynchronous.")
    }
    Right(
      QuerySubmission(
        question.trim,
        combined,
        includeEvidence,
        includeScores,
        includeUncertainty,
        asynchronous
      )
    )
  } catch {
    case e: ApiDecodeFailure         => Left(e.error)
    case _: IllegalArgumentException =>
      Left(ApiError(400, "INVALID_QUERY", "Query fields are invalid."))
  }

  private def decodeConstraints(value: Value): RuntimeQueryConstraints = {
    val fields = objectWithFields(value, ConstraintFields, "constraints")
    val yearFrom = optionalInt(fields, "yearFrom")
    val yearTo = optionalInt(fields, "yearTo")
    if (yearFrom.nonEmpty != yearTo.nonEmpty)
      fail("INVALID_CONSTRAINT", "constraints.yearFrom and yearTo must be provided together.")
    if (yearFrom.exists(_ > 3000) || yearTo.exists(_ > 3000))
      fail("INVALID_CONSTRAINT", "constraint years must be between 0 and 3000.")
    val window = yearFrom.zip(yearTo).headOption.map { case (start, end) => YearWindow(start, end) }
    def strings(name: String): Option[Vector[String]] = fields.value.get(name).map {
      case Arr(values) if values.size <= MaxFiltersPerKind =>
        values.map {
          case Str(s) if s.trim.nonEmpty && s.length <= MaxFilterChars && !s.exists(_.isControl) =>
            s.trim
          case _ => fail("INVALID_CONSTRAINT", s"constraints.$name contains an invalid value.")
        }.toVector
      case _ => fail("INVALID_CONSTRAINT", s"constraints.$name must be a bounded array of strings.")
    }
    RuntimeQueryConstraints(
      window = window,
      topics = strings("topics"),
      institutions = strings("institutions"),
      venues = strings("venues")
    )
  }

  private def parseMetric(value: String): CollaborationMetric = {
    val aliases = Map(
      "PUBLICATION_COUNT" -> CollaborationMetric.PublicationCount,
      "DISTINCT_COAUTHOR_COUNT" -> CollaborationMetric.DistinctCoauthorCount,
      "TOTAL_COAUTHOR_OCCURRENCES" -> CollaborationMetric.TotalCoauthorOccurrences,
      "AVERAGE_COAUTHORS_PER_PAPER" -> CollaborationMetric.AverageCoauthorsPerPaper,
      "MAXIMUM_COAUTHORS_ON_ONE_PAPER" -> CollaborationMetric.MaximumCoauthorsOnOnePaper,
      "MAXIMUM_TEAM_SIZE" -> CollaborationMetric.MaximumTeamSize,
      "AVERAGE_TEAM_SIZE" -> CollaborationMetric.AverageTeamSize,
      "WEIGHTED_DEGREE" -> CollaborationMetric.WeightedDegree,
      "COMPONENT_SIZE" -> CollaborationMetric.ComponentSize,
      "BRIDGE_SCORE" -> CollaborationMetric.BridgeScore,
      "CORENESS" -> CollaborationMetric.Coreness
    )
    aliases.getOrElse(value, fail("INVALID_ANALYSIS", "analysis.rankingMetric is unsupported."))
  }

  private def objectWithFields(value: Value, allowed: Set[String], label: String): Obj =
    value match {
      case obj: Obj =>
        val unknown = obj.value.keySet.diff(allowed)
        if (unknown.nonEmpty) fail("UNKNOWN_FIELD", s"$label contains unsupported fields.")
        obj
      case _ => fail("INVALID_OBJECT", s"$label must be a JSON object.")
    }

  private def requiredString(obj: Obj, name: String, maxChars: Int): String =
    obj.value.get(name) match {
      case Some(Str(s)) if s.length <= maxChars && !s.exists(c => c == '\u0000') => s
      case _ => fail("INVALID_FIELD", s"$name must be a bounded string.")
    }

  private def requiredInt(obj: Obj, name: String): Int = obj.value.get(name) match {
    case Some(Num(n)) if n.isWhole && n >= Int.MinValue && n <= Int.MaxValue => n.toInt
    case _ => fail("INVALID_CONSTRAINT", s"$name must be an integer.")
  }

  private def optionalInt(obj: Obj, name: String): Option[Int] = obj.value.get(name).map {
    case Num(n) if n.isWhole && n >= Int.MinValue && n <= Int.MaxValue => n.toInt
    case _ => fail("INVALID_CONSTRAINT", s"constraints.$name must be an integer.")
  }

  private def required(obj: Obj, name: String): Value =
    obj.value.getOrElse(name, fail("MISSING_FIELD", s"$name is required."))

  private def fail(code: String, message: String): Nothing =
    throw ApiDecodeFailure(ApiError(400, code, message))

  private final case class ApiDecodeFailure(error: ApiError) extends RuntimeException
}

private object StrictJsonPreflight {
  def validate(text: String, maxDepth: Int): Either[ApiError, Unit] = {
    try {
      val parser = new Scanner(text, maxDepth)
      parser.value(0)
      parser.whitespace()
      if (!parser.atEnd)
        Left(ApiError(400, "MALFORMED_JSON", "Request body must contain valid JSON."))
      else Right(())
    } catch {
      case _: DuplicateKey =>
        Left(ApiError(400, "DUPLICATE_JSON_KEY", "JSON object keys must be unique."))
      case _: TooDeep =>
        Left(ApiError(400, "JSON_TOO_DEEP", "JSON nesting exceeds the configured limit."))
      case _: IllegalArgumentException =>
        Left(ApiError(400, "MALFORMED_JSON", "Request body must contain valid JSON."))
    }
  }

  private final class Scanner(input: String, maxDepth: Int) {
    private var index = 0
    def atEnd: Boolean = index >= input.length
    def whitespace(): Unit = while (!atEnd && input.charAt(index).isWhitespace) index += 1

    def value(depth: Int): Unit = {
      whitespace()
      if (depth > maxDepth || atEnd) throw IllegalArgumentException()
      input.charAt(index) match {
        case '{' => objectValue(depth + 1)
        case '[' => arrayValue(depth + 1)
        case '"' => stringToken(); ()
        case _   => primitive()
      }
    }

    private def objectValue(depth: Int): Unit = {
      if (depth > maxDepth) throw TooDeep()
      index += 1
      whitespace()
      if (take('}')) return
      val keys = scala.collection.mutable.HashSet.empty[String]
      var more = true
      while (more) {
        whitespace()
        if (atEnd || input.charAt(index) != '"') throw IllegalArgumentException()
        val key = stringToken()
        if (!keys.add(key)) throw DuplicateKey()
        whitespace(); expect(':')
        value(depth)
        whitespace()
        if (take('}')) more = false
        else { expect(',') }
      }
    }

    private def arrayValue(depth: Int): Unit = {
      if (depth > maxDepth) throw TooDeep()
      index += 1
      whitespace()
      if (take(']')) return
      var more = true
      while (more) {
        value(depth)
        whitespace()
        if (take(']')) more = false else expect(',')
      }
    }

    private def stringToken(): String = {
      val start = index
      expect('"')
      var ended = false
      while (!atEnd && !ended) {
        val c = input.charAt(index)
        index += 1
        if (c == '\\') {
          if (atEnd) throw IllegalArgumentException()
          index += 1
        } else if (c == '"') ended = true
        else if (c < ' ') throw IllegalArgumentException()
      }
      if (!ended) throw IllegalArgumentException()
      ujson.read(input.substring(start, index)).str
    }

    private def primitive(): Unit = {
      val start = index
      while (!atEnd && !input.charAt(index).isWhitespace && !",]}".contains(input.charAt(index)))
        index += 1
      if (index == start) throw IllegalArgumentException()
    }

    private def take(c: Char): Boolean = if (!atEnd && input.charAt(index) == c) {
      index += 1; true
    } else false
    private def expect(c: Char): Unit = if (!take(c)) throw IllegalArgumentException()
  }
  private final case class DuplicateKey() extends RuntimeException
  private final case class TooDeep() extends RuntimeException
}
