package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.time.{Clock, Duration, Instant}
import scala.util.control.NonFatal
import ujson.*
import upickle.default.{ReadWriter, read, writeJs}

/** The service supplies this callback with an authenticated, role-scoped principal. */
trait ProductionRagRpc {
  def call(
      role: String,
      operation: String,
      payload: Value,
      deadline: Instant
  ): Either[String, Value]
}

final case class ProductionRagRpcBounds(
    maxRequestBytes: Int = 512 * 1024,
    maxResponseBytes: Int = 512 * 1024,
    maxItems: Int = 100,
    maxTextBytes: Int = 256 * 1024,
    maxOutputTokens: Int = 4096,
    maxDeadline: Duration = Duration.ofSeconds(45),
    clock: Clock = Clock.systemUTC()
) {
  require(maxRequestBytes > 0 && maxRequestBytes <= 4 * 1024 * 1024)
  require(maxResponseBytes > 0 && maxResponseBytes <= 4 * 1024 * 1024)
  require(maxItems > 0 && maxItems <= 500)
  require(maxTextBytes > 0 && maxTextBytes <= 4 * 1024 * 1024)
  require(maxOutputTokens > 0 && maxOutputTokens <= 4096)
  require(
    !maxDeadline.isNegative && !maxDeadline.isZero && maxDeadline.compareTo(
      Duration.ofMinutes(2)
    ) <= 0
  )
}

/** A process serves only explicitly supplied role dependencies; no fixture or local fallback
  * exists.
  */
final case class ProductionRagLocalPorts(
    graph: Option[ResearchGraphReadPort] = None,
    researchers: Option[ResearcherResolutionReadPort] = None,
    metrics: Option[MetricReadPort] = None,
    communities: Option[CommunityReadPort] = None,
    semantic: Option[SemanticContextStage] = None,
    models: Map[String, RuntimeModelProvider] = Map.empty,
    allowedModelIds: Set[String] = Set.empty,
    verification: Option[(AnswerClaim, EvidenceBundle) => VerificationStatus] = None
) {
  require(
    models.keySet.subsetOf(allowedModelIds),
    "model provider is not in the configured allowlist"
  )
}

final case class ProductionRagRemotePorts(
    private[rag] val rpc: ProductionRagRpc,
    graph: ResearchGraphReadPort,
    researchers: ResearcherResolutionReadPort,
    metrics: MetricReadPort,
    communities: CommunityReadPort,
    semantic: SemanticContextStage,
    planner: RuntimeModelProvider,
    synthesis: RuntimeModelProvider,
    allowedModelIds: Set[String],
    verificationTimeout: Duration,
    clock: Clock,
    jobDeadline: Instant,
    attemptObserver: RuntimeModelAttemptObserver = RuntimeModelAttemptObserver.noop
) {
  def verify(
      claim: AnswerClaim,
      bundle: EvidenceBundle,
      deadline: Instant
  ): Either[String, VerificationStatus] =
    ProductionRagRpcClient.verify(
      rpc,
      claim,
      bundle,
      deadline,
      verificationTimeout,
      clock,
      jobDeadline
    )

  /** Safe for RuntimeCollaborationWorkflow's legacy two-argument verifier seam. */
  def verificationFunction(
      jobDeadline: Instant
  ): (AnswerClaim, EvidenceBundle) => VerificationStatus =
    (claim, bundle) =>
      verify(claim, bundle, jobDeadline)
        .getOrElse(VerificationStatus.Unsupported)
}

/** Typed role-facing proxies plus a bounded, concrete server-side dispatcher. */
object ProductionRagRoleAdapters {
  def remote(
      rpc: ProductionRagRpc,
      plannerModelId: String,
      synthesisModelId: String,
      jobDeadline: Instant,
      bounds: ProductionRagRpcBounds = ProductionRagRpcBounds(),
      attemptObserver: RuntimeModelAttemptObserver = RuntimeModelAttemptObserver.noop
  ): ProductionRagRemotePorts = {
    require(plannerModelId.nonEmpty && synthesisModelId.nonEmpty)
    require(
      jobDeadline.isAfter(bounds.clock.instant()) && !jobDeadline.isAfter(
        bounds.clock.instant().plus(Duration.ofMinutes(2))
      ),
      "rpc-job-deadline-invalid"
    )
    val graph = new RemoteGraph(rpc, bounds, jobDeadline)
    val researchers = new RemoteResearchers(rpc, bounds, jobDeadline)
    val metrics = new RemoteMetrics(rpc, bounds, jobDeadline)
    val communities = new RemoteCommunities(rpc, bounds, jobDeadline)
    val semantic = new RemoteSemantic(rpc, bounds, jobDeadline)
    val planner = new RemoteModel(rpc, bounds, plannerModelId, jobDeadline)
    val synthesis = new RemoteModel(rpc, bounds, synthesisModelId, jobDeadline)
    ProductionRagRemotePorts(
      rpc,
      graph,
      researchers,
      metrics,
      communities,
      semantic,
      planner,
      synthesis,
      Set(plannerModelId, synthesisModelId),
      bounds.maxDeadline,
      bounds.clock,
      jobDeadline,
      attemptObserver
    )
  }

  def dispatch(
      role: String,
      operation: String,
      payload: Value,
      deadline: Instant,
      ports: ProductionRagLocalPorts,
      bounds: ProductionRagRpcBounds = ProductionRagRpcBounds()
  ): Either[String, Value] =
    new ProductionRagRoleDispatcher(ports, bounds).dispatch(role, operation, payload, deadline)
}

final class ProductionRagRoleDispatcher(
    ports: ProductionRagLocalPorts,
    bounds: ProductionRagRpcBounds = ProductionRagRpcBounds()
) {
  import ProductionRagRoleJson.*

  def dispatch(
      role: String,
      operation: String,
      payload: Value,
      deadline: Instant
  ): Either[String, Value] = {
    try {
      require(deadlineValid(deadline, bounds), "rpc-deadline-invalid")
      val requestBytes = payload.render().getBytes(StandardCharsets.UTF_8).length
      require(requestBytes <= bounds.maxRequestBytes, "rpc-request-too-large")
      val result = BoundedProviderExecutor.invoke(deadline, bounds.clock) {
        (role, operation) match {
          case ("graph", "neighbors") =>
            val p = ports.graph.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(in, Set("researcherId", "window", "runId", "maxResults"))
            val max = boundedInt(in, "maxResults", 1, bounds.maxItems)
            val id = string(in, "researcherId")
            val result = p.neighbors(id, window(in("window")), string(in, "runId"), max, deadline)
            val checked = ensureSize(result, max)(hops =>
              if (hops.forall(_.fromResearcherId == id)) hops.size else Int.MaxValue
            )
            encodeRead(checked, encodeHops)
          case ("graph", "researcherIds") =>
            val p = ports.graph.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(in, Set("window", "runId", "maxResults"))
            val max = boundedInt(in, "maxResults", 1, bounds.maxItems)
            encodeRead(
              ensureSize(
                p.researcherIds(window(in("window")), string(in, "runId"), max, deadline),
                max
              )(_.size),
              xs => Arr.from(xs.map(Str(_)))
            )
          case ("graph", "shortestPath") =>
            val p = ports.graph.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(
              in,
              Set("sourceId", "targetId", "window", "runId", "maxDepth", "maxExpanded")
            )
            val depth = boundedInt(in, "maxDepth", 1, 32)
            val expanded = boundedInt(in, "maxExpanded", 1, bounds.maxItems * 100)
            val path = p.shortestPath(
              string(in, "sourceId"),
              string(in, "targetId"),
              window(in("window")),
              string(in, "runId"),
              depth,
              expanded,
              deadline
            )
            encodeRead(
              ensureSize(path, depth + 1)(result =>
                if (
                  result.expandedNodes <= expanded && result.hops.size <= depth && result.researcherIds.size <= depth + 1
                ) result.researcherIds.size
                else Int.MaxValue
              ),
              encodePathSearch
            )
          case ("ranking", "researcherCandidates") =>
            val p = ports.researchers.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(in, Set("name", "window", "runId", "limit"))
            val max = boundedInt(in, "limit", 1, bounds.maxItems)
            encodeRead(
              ensureSize(
                p.candidates(string(in, "name"), window(in("window")), string(in, "runId"), max),
                max
              )(_.size),
              xs => Arr.from(xs.map(encodeCandidate))
            )
          case ("ranking", "metricRead") =>
            val p = ports.metrics.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(in, Set("researcherId", "metric", "window", "runId"))
            val id = string(in, "researcherId")
            val m = metric(in("metric")); val w = window(in("window"));
            val run = string(in, "runId")
            encodeRead(validateMetricRead(p.read(id, m, w, run), id, m, w, run), encodeMetric)
          case ("ranking", "metricRank") =>
            val p = ports.metrics.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(
              in,
              Set("metric", "window", "runId", "maxResults", "topic", "institution", "venue")
            )
            val max = boundedInt(in, "maxResults", 1, bounds.maxItems)
            val m = metric(in("metric")); val w = window(in("window"));
            val run = string(in, "runId")
            val ranked = p.rank(
              m,
              w,
              run,
              max,
              optionalString(in, "topic"),
              optionalString(in, "institution"),
              optionalString(in, "venue"),
              deadline
            )
            encodeRead(
              ensureSize(ranked, max)(rows =>
                if (
                  rows.zipWithIndex.forall { case (row, idx) =>
                    row.rank == idx + 1 && metricMatches(
                      row.metric,
                      row.metric.researcherId,
                      m,
                      w,
                      run
                    )
                  }
                ) rows.size
                else Int.MaxValue
              ),
              rows =>
                Arr.from(
                  rows.map(row =>
                    Obj("rank" -> Num(row.rank), "metric" -> encodeMetric(row.metric))
                  )
                )
            )
          case ("ranking", "communityRead") =>
            val p = ports.communities.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(in, Set("researcherId", "window", "runId", "limit"))
            val max = boundedInt(in, "limit", 1, bounds.maxItems)
            val id = string(in, "researcherId")
            encodeRead(
              ensureSize(p.read(id, window(in("window")), string(in, "runId"), max), max)(value =>
                if (
                  value.researcherId == id && value.selectedNeighbors.size <= max && value.rawProducerRows.size <= max
                ) 1
                else Int.MaxValue
              ),
              encodeCommunity
            )
          case ("vector", "retrieve") =>
            val p = ports.semantic.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(in, Set("question", "plan", "researcherId"))
            val result = p.retrieve(
              string(in, "question"),
              decodePlan(in("plan")),
              optionalString(in, "researcherId"),
              deadline
            )
            result.fold(
              code => Obj("status" -> "failed", "code" -> safeCode(code)),
              result => {
                require(
                  result.evidence.size <= bounds.maxItems && result.totalTextBytes <= bounds.maxTextBytes,
                  "rpc-semantic-result-out-of-bounds"
                )
                encodeSemantic(result)
              }
            )
          case ("synthesis", "complete") =>
            val in = objectValue(payload)
            expectKeys(in, Set("modelId", "request"))
            val id = string(in, "modelId")
            require(ports.allowedModelIds.contains(id), "rpc-model-id-not-allowed")
            val provider =
              ports.models.getOrElse(id, throw new IllegalStateException("role-unavailable"))
            val request = decodeModelRequest(in("request"), id)
            require(request.maxOutputTokens <= bounds.maxOutputTokens, "rpc-model-token-bound")
            val inputBytes = request.systemPrompt
              .getBytes(StandardCharsets.UTF_8)
              .length + request.untrustedUserText.getBytes(StandardCharsets.UTF_8).length
            require(inputBytes <= bounds.maxTextBytes, "rpc-model-input-bound")
            encodeModelResponse(provider.complete(request, deadline))
          case ("verification", "verify") =>
            val p =
              ports.verification.getOrElse(throw new IllegalStateException("role-unavailable"))
            val in = objectValue(payload)
            expectKeys(in, Set("claim", "bundle"))
            val claim = strictRead[AnswerClaim](in("claim"))
            val bundle = strictRead[EvidenceBundle](in("bundle"))
            require(claimEvidenceConsistent(claim, bundle), "rpc-claim-evidence-inconsistent")
            Obj("status" -> writeJs(p(claim, bundle)))
          case _ => throw new IllegalArgumentException("rpc-operation-unsupported")
        }
      }
      if (!deadline.isAfter(bounds.clock.instant())) Left("rpc-deadline-exhausted")
      else if (result.render().getBytes(StandardCharsets.UTF_8).length > bounds.maxResponseBytes)
        Left("rpc-response-too-large")
      else Right(result)
    } catch {
      case e: IllegalArgumentException if Option(e.getMessage).exists(_.startsWith("rpc-")) =>
        Left(safeCode(e.getMessage))
      case e: IllegalStateException if Option(e.getMessage).exists(_.startsWith("role-")) =>
        Left(safeCode(e.getMessage))
      case _: BoundedProviderCallFailure => Left("rpc-deadline-exhausted")
      case NonFatal(_)                   => Left("rpc-dispatch-failed")
    }
  }
}

private final class RemoteGraph(
    rpc: ProductionRagRpc,
    bounds: ProductionRagRpcBounds,
    jobDeadline: Instant
) extends ResearchGraphReadPort {
  import ProductionRagRoleJson.*
  def neighbors(
      id: String,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[PathHop]] =
    invokeRead(
      rpc,
      bounds,
      "graph",
      "neighbors",
      Obj(
        "researcherId" -> id,
        "window" -> writeJs(window),
        "runId" -> runId,
        "maxResults" -> Num(maxResults)
      ),
      deadline,
      jobDeadline,
      value => {
        val rows = decodeHops(value);
        require(
          rows.size <= maxResults && rows.forall(_.fromResearcherId == id),
          "rpc-neighbor-response-invalid"
        );
        rows
      }
    )
  def researcherIds(
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): BoundedRead[Vector[String]] =
    invokeRead(
      rpc,
      bounds,
      "graph",
      "researcherIds",
      Obj("window" -> writeJs(window), "runId" -> runId, "maxResults" -> Num(maxResults)),
      deadline,
      jobDeadline,
      value => {
        val ids = array(value).map(asString);
        require(
          ids.size <= maxResults && ids.distinct.size == ids.size,
          "rpc-researcher-id-response-invalid"
        );
        ids
      }
    )
  def shortestPath(
      sourceId: String,
      targetId: String,
      window: YearWindow,
      runId: String,
      maxDepth: Int,
      maxExpanded: Int,
      deadline: Instant
  ): BoundedRead[PathSearch] =
    invokeRead(
      rpc,
      bounds,
      "graph",
      "shortestPath",
      Obj(
        "sourceId" -> sourceId,
        "targetId" -> targetId,
        "window" -> writeJs(window),
        "runId" -> runId,
        "maxDepth" -> Num(maxDepth),
        "maxExpanded" -> Num(maxExpanded)
      ),
      deadline,
      jobDeadline,
      value => {
        val path = decodePathSearch(value);
        require(
          path.expandedNodes <= maxExpanded && path.hops.size <= maxDepth && path.researcherIds.size <= maxDepth + 1,
          "rpc-path-response-invalid"
        );
        path
      }
    )
}

private final class RemoteResearchers(
    rpc: ProductionRagRpc,
    bounds: ProductionRagRpcBounds,
    jobDeadline: Instant
) extends ResearcherResolutionReadPort {
  import ProductionRagRoleJson.*
  def candidates(
      name: String,
      window: YearWindow,
      runId: String,
      limit: Int
  ): BoundedRead[Vector[ResearcherCandidate]] =
    invokeRead(
      rpc,
      bounds,
      "ranking",
      "researcherCandidates",
      Obj("name" -> name, "window" -> writeJs(window), "runId" -> runId, "limit" -> Num(limit)),
      jobDeadline,
      jobDeadline,
      value => {
        val rows = array(value).map(decodeCandidate);
        require(rows.size <= limit, "rpc-candidate-response-invalid"); rows
      }
    )
}

private final class RemoteMetrics(
    rpc: ProductionRagRpc,
    bounds: ProductionRagRpcBounds,
    jobDeadline: Instant
) extends MetricReadPort {
  import ProductionRagRoleJson.*
  def read(
      id: String,
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String
  ): BoundedRead[StoredMetric] =
    invokeRead(
      rpc,
      bounds,
      "ranking",
      "metricRead",
      Obj(
        "researcherId" -> id,
        "metric" -> writeJs(metric),
        "window" -> writeJs(window),
        "runId" -> runId
      ),
      jobDeadline,
      jobDeadline,
      value => {
        val decoded = decodeMetric(value)
        require(metricMatches(decoded, id, metric, window, runId), "rpc-metric-response-invalid")
        decoded
      }
    )
  def rank(
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      topic: Option[String],
      institution: Option[String],
      venue: Option[String],
      deadline: Instant
  ): BoundedRead[Vector[RankedMetric]] =
    invokeRead(
      rpc,
      bounds,
      "ranking",
      "metricRank",
      Obj(
        "metric" -> writeJs(metric),
        "window" -> writeJs(window),
        "runId" -> runId,
        "maxResults" -> Num(maxResults),
        "topic" -> optionString(topic),
        "institution" -> optionString(institution),
        "venue" -> optionString(venue)
      ),
      deadline,
      jobDeadline,
      value => {
        val rows = array(value).map { item =>
          val obj = objectValue(item)
          RankedMetric(decodeMetric(obj("metric")), boundedInt(obj, "rank", 1, bounds.maxItems))
        };
        require(
          rows.size <= maxResults && rows.zipWithIndex.forall { case (row, idx) =>
            row.rank == idx + 1 && metricMatches(
              row.metric,
              row.metric.researcherId,
              metric,
              window,
              runId
            )
          },
          "rpc-ranking-response-invalid"
        );
        rows
      }
    )
}

private final class RemoteCommunities(
    rpc: ProductionRagRpc,
    bounds: ProductionRagRpcBounds,
    jobDeadline: Instant
) extends CommunityReadPort {
  import ProductionRagRoleJson.*
  def read(
      id: String,
      window: YearWindow,
      runId: String,
      limit: Int
  ): BoundedRead[StoredCommunityEvidence] =
    invokeRead(
      rpc,
      bounds,
      "ranking",
      "communityRead",
      Obj(
        "researcherId" -> id,
        "window" -> writeJs(window),
        "runId" -> runId,
        "limit" -> Num(limit)
      ),
      jobDeadline,
      jobDeadline,
      value => {
        val item = decodeCommunity(value);
        require(
          item.researcherId == id && item.selectedNeighbors.size <= limit && item.rawProducerRows.size <= limit,
          "rpc-community-response-invalid"
        );
        item
      }
    )
}

private final class RemoteSemantic(
    rpc: ProductionRagRpc,
    bounds: ProductionRagRpcBounds,
    jobDeadline: Instant
) extends SemanticContextStage {
  import ProductionRagRoleJson.*
  def retrieve(
      question: String,
      plan: QueryPlan,
      researcherId: Option[String],
      deadline: Instant
  ): Either[String, SemanticRetrievalResult] =
    try {
      val result = ProductionRagRpcClient.call(
        rpc,
        bounds,
        "vector",
        "retrieve",
        Obj(
          "question" -> question,
          "plan" -> writeJs(plan),
          "researcherId" -> optionString(researcherId)
        ),
        deadline,
        jobDeadline
      )
      val obj = objectValue(result)
      obj.obj.get("status") match {
        case Some(Str("failed")) =>
          expectKeys(obj, Set("status", "code")); Left(safeCode(string(obj, "code")))
        case Some(Str("ok")) => Right(decodeSemantic(obj))
        case _               => Left("rpc-response-invalid")
      }
    } catch { case NonFatal(error) => Left(ProductionRagRpcClient.code(error)) }
}

private final class RemoteModel(
    rpc: ProductionRagRpc,
    bounds: ProductionRagRpcBounds,
    modelId: String,
    jobDeadline: Instant
) extends RuntimeModelProvider {
  import ProductionRagRoleJson.*
  def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse = {
    require(request.modelId == modelId, "rpc-model-id-mismatch")
    require(request.maxOutputTokens <= bounds.maxOutputTokens, "rpc-model-token-bound")
    require(
      (request.systemPrompt.getBytes(StandardCharsets.UTF_8).length + request.untrustedUserText
        .getBytes(StandardCharsets.UTF_8)
        .length) <= bounds.maxTextBytes,
      "rpc-model-input-bound"
    )
    try {
      val value = ProductionRagRpcClient.call(
        rpc,
        bounds,
        "synthesis",
        "complete",
        Obj(
          "modelId" -> modelId,
          "request" -> Obj(
            "contract" -> Obj(
              "promptId" -> request.contract.promptId,
              "promptVersion" -> request.contract.promptVersion,
              "schemaId" -> request.contract.schemaId,
              "schemaVersion" -> request.contract.schemaVersion
            ),
            "modelId" -> request.modelId,
            "systemPrompt" -> request.systemPrompt,
            "untrustedUserText" -> request.untrustedUserText,
            "maxOutputTokens" -> Num(request.maxOutputTokens)
          )
        ),
        deadline,
        jobDeadline
      )
      decodeModelResponse(value)
    } catch {
      case failure: BoundedProviderCallFailure => throw failure
      // The remote model may already have accepted an invocation; never retry by hiding the error.
      case NonFatal(_) => throw BoundedProviderCallFailure("rpc-model-outcome-unknown")
    }
  }
}

private object ProductionRagRoleJson {
  def objectValue(value: Value): Obj =
    value.objOpt.map(Obj.from).getOrElse(throw new IllegalArgumentException("rpc-object-required"))
  def expectKeys(value: Obj, keys: Set[String]): Unit =
    require(value.obj.keySet == keys, "rpc-fields-invalid")
  def ensureSize[A](result: BoundedRead[A], max: Int)(size: A => Int): BoundedRead[A] =
    result match {
      case BoundedRead.Found(value, _, _) =>
        require(size(value) <= max, "rpc-result-exceeds-request-limit"); result
      case BoundedRead.Truncated(value, _) =>
        require(size(value) <= max, "rpc-result-exceeds-request-limit"); result
      case other => other
    }
  def metricMatches(
      value: StoredMetric,
      id: String,
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String
  ): Boolean =
    value.researcherId == id && value.metric == metric && value.binding.researcherId == id &&
      value.binding.metric == metric && value.binding.window == window && value.binding.runId == runId &&
      value.binding.metricDefinitionVersion == value.definitionVersion
  def validateMetricRead(
      result: BoundedRead[StoredMetric],
      id: String,
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String
  ): BoundedRead[StoredMetric] = result match {
    case BoundedRead.Found(value, _, _) if !metricMatches(value, id, metric, window, runId) =>
      BoundedRead.Failed(
        StorageFailure("metric-binding-mismatch", "metric binding mismatch", false)
      )
    case BoundedRead.Truncated(value, _) if !metricMatches(value, id, metric, window, runId) =>
      BoundedRead.Failed(
        StorageFailure("metric-binding-mismatch", "metric binding mismatch", false)
      )
    case other => other
  }
  def array(value: Value): Vector[Value] = {
    val result = value.arrOpt
      .map(_.toVector)
      .getOrElse(throw new IllegalArgumentException("rpc-array-required"))
    require(result.size <= 500, "rpc-array-limit-exceeded")
    result
  }
  def string(obj: Obj, key: String): String = obj.obj
    .get(key)
    .collect { case Str(v) => v }
    .filter(_.nonEmpty)
    .getOrElse(throw new IllegalArgumentException("rpc-string-required"))
  def asString(value: Value): String = value.strOpt
    .filter(_.nonEmpty)
    .getOrElse(throw new IllegalArgumentException("rpc-string-required"))
  def optionalString(obj: Obj, key: String): Option[String] = obj.obj.get(key) match {
    case None | Some(Null)          => None
    case Some(Str(v)) if v.nonEmpty => Some(v)
    case _ => throw new IllegalArgumentException("rpc-optional-string-invalid")
  }
  def optionString(value: Option[String]): Value = value.map(Str(_)).getOrElse(Null)
  def boundedInt(obj: Obj, key: String, min: Int, max: Int): Int = obj.obj.get(key) match {
    case Some(Num(v)) if v.isFinite && v == math.floor(v) && v >= min && v <= max => v.toInt
    case _ => throw new IllegalArgumentException("rpc-integer-out-of-bounds")
  }
  def strictRead[A: ReadWriter](value: Value): A = {
    val decoded = read[A](value)
    require(canonical(value) == canonical(writeJs(decoded)), "rpc-typed-json-not-canonical")
    decoded
  }
  private def canonical(value: Value): String = value match {
    case obj: Obj =>
      obj.obj.toSeq
        .sortBy(_._1)
        .map { case (key, child) => s"${Str(key).render()}:${canonical(child)}" }
        .mkString("{", ",", "}")
    case arr: Arr => arr.value.map(canonical).mkString("[", ",", "]")
    case other    => other.render()
  }
  def window(value: Value): YearWindow = strictRead[YearWindow](value)
  def metric(value: Value): CollaborationMetric = strictRead[CollaborationMetric](value)
  def decodePlan(value: Value): QueryPlan = {
    val obj = objectValue(value)
    val required = Set(
      "operations",
      "researcherNames",
      "window",
      "topics",
      "institutions",
      "requestedMetric",
      "venues",
      "graphLimit",
      "vectorLimit",
      "maxPathDepth",
      "provenance",
      "schemaVersion"
    )
    require(
      required.subsetOf(obj.obj.keySet) && obj.obj.keySet.subsetOf(required + "comparisonWindow"),
      "rpc-query-plan-fields-invalid"
    )
    strictRead[QueryPlan](value)
  }
  def safeCode(value: String): String =
    if (value != null && value.matches("[A-Za-z0-9._-]{1,128}")) value else "rpc-failed"

  def deadlineValid(deadline: Instant, bounds: ProductionRagRpcBounds): Boolean = {
    val now = bounds.clock.instant()
    deadline.isAfter(now) && !deadline.isAfter(now.plus(bounds.maxDeadline))
  }

  def encodeRead[A](result: BoundedRead[A], encode: A => Value): Value = result match {
    case BoundedRead.Found(value, provenance, complete) =>
      Obj(
        "status" -> "found",
        "value" -> encode(value),
        "provenance" -> writeJs(provenance),
        "complete" -> Bool(complete)
      )
    case BoundedRead.Missing         => Obj("status" -> "missing")
    case BoundedRead.Failed(failure) =>
      Obj(
        "status" -> "failed",
        "failure" -> Obj(
          "code" -> safeCode(failure.code),
          "retryable" -> Bool(failure.retryable),
          "outcomeUncertain" -> Bool(failure.outcomeUncertain)
        )
      )
    case BoundedRead.Truncated(value, reason) =>
      Obj("status" -> "truncated", "value" -> encode(value), "reason" -> Str(reason.toString))
  }

  def decodeRead[A](value: Value, decode: Value => A): BoundedRead[A] = {
    val obj = objectValue(value)
    string(obj, "status") match {
      case "found" =>
        expectKeys(obj, Set("status", "value", "provenance", "complete"))
        BoundedRead.Found(
          decode(obj("value")),
          strictRead[Provenance](obj("provenance")),
          obj("complete").bool
        )
      case "missing" => expectKeys(obj, Set("status")); BoundedRead.Missing
      case "failed"  =>
        expectKeys(obj, Set("status", "failure"))
        val f = objectValue(obj("failure"))
        expectKeys(f, Set("code", "retryable", "outcomeUncertain"))
        BoundedRead.Failed(
          StorageFailure(
            string(f, "code"),
            "remote storage failure",
            f("retryable").bool,
            f("outcomeUncertain").bool
          )
        )
      case "truncated" =>
        expectKeys(obj, Set("status", "value", "reason"))
        val reason = ReadLimitReason.values
          .find(_.toString == string(obj, "reason"))
          .getOrElse(throw new IllegalArgumentException("rpc-read-limit-reason-invalid"))
        BoundedRead.Truncated(decode(obj("value")), reason)
      case _ => throw new IllegalArgumentException("rpc-read-status-invalid")
    }
  }

  def encodeMetric(value: StoredMetric): Value = Obj(
    "researcherId" -> value.researcherId,
    "metric" -> writeJs(value.metric),
    "exactValue" -> value.exactValue,
    "definitionVersion" -> value.definitionVersion,
    "binding" -> writeJs(value.binding),
    "rawProducerRow" -> value.rawProducerRow
  )
  def decodeMetric(value: Value): StoredMetric = {
    val o = objectValue(value)
    expectKeys(
      o,
      Set("researcherId", "metric", "exactValue", "definitionVersion", "binding", "rawProducerRow")
    )
    StoredMetric(
      string(o, "researcherId"),
      strictRead[CollaborationMetric](o("metric")),
      o("exactValue"),
      string(o, "definitionVersion"),
      strictRead[MetricRunBinding](o("binding")),
      o("rawProducerRow")
    )
  }

  def encodeCandidate(value: ResearcherCandidate): Value = Obj(
    "researcherId" -> value.researcherId,
    "displayName" -> value.displayName,
    "sourceIdentifiers" -> Obj.from(value.sourceIdentifiers.map((k, v) => k -> Str(v))),
    "affiliations" -> Arr.from(value.affiliations.map(Str(_))),
    "coauthorIds" -> Arr.from(value.coauthorIds.map(Str(_))),
    "confidence" -> value.confidence.map(Num(_)).getOrElse(Null),
    "policyVersion" -> value.policyVersion,
    "decisionStatus" -> value.decisionStatus,
    "decisionRunId" -> optionString(value.decisionRunId),
    "decisionProvenanceRef" -> optionString(value.decisionProvenanceRef),
    "isProfileOnly" -> Bool(value.isProfileOnly),
    "rawProducerRow" -> value.rawProducerRow
  )
  def decodeCandidate(value: Value): ResearcherCandidate = {
    val o = objectValue(value)
    expectKeys(
      o,
      Set(
        "researcherId",
        "displayName",
        "sourceIdentifiers",
        "affiliations",
        "coauthorIds",
        "confidence",
        "policyVersion",
        "decisionStatus",
        "decisionRunId",
        "decisionProvenanceRef",
        "isProfileOnly",
        "rawProducerRow"
      )
    )
    val confidence = o("confidence") match {
      case Null => None; case Num(v) if v.isFinite => Some(v);
      case _    => throw new IllegalArgumentException("rpc-confidence-invalid")
    }
    val sourceIds = objectValue(o("sourceIdentifiers")).obj.toMap.map((k, v) => k -> asString(v))
    ResearcherCandidate(
      string(o, "researcherId"),
      string(o, "displayName"),
      sourceIds,
      array(o("affiliations")).map(asString),
      array(o("coauthorIds")).map(asString),
      confidence,
      string(o, "policyVersion"),
      string(o, "decisionStatus"),
      optionalString(o, "decisionRunId"),
      optionalString(o, "decisionProvenanceRef"),
      o("isProfileOnly").bool,
      o("rawProducerRow")
    )
  }

  def encodeHops(values: Vector[PathHop]): Value = Arr.from(values.map { h =>
    Obj(
      "fromResearcherId" -> h.fromResearcherId,
      "toResearcherId" -> h.toResearcherId,
      "jointPublicationCount" -> JsonNumbers.exactLong(h.jointPublicationCount),
      "supportingWorkIds" -> Arr.from(h.supportingWorkIds.map(Str(_))),
      "years" -> Arr.from(h.years.map(Num(_))),
      "firstYear" -> h.firstYear.map(Num(_)).getOrElse(Null),
      "lastYear" -> h.lastYear.map(Num(_)).getOrElse(Null),
      "rawEdgeProof" -> h.rawEdgeProof
    )
  })
  def decodeHops(value: Value): Vector[PathHop] = array(value).map { v =>
    val o = objectValue(v)
    expectKeys(
      o,
      Set(
        "fromResearcherId",
        "toResearcherId",
        "jointPublicationCount",
        "supportingWorkIds",
        "years",
        "firstYear",
        "lastYear",
        "rawEdgeProof"
      )
    )
    def optionalInt(key: String): Option[Int] = o(key) match {
      case Null                                                         => None;
      case n: Num if n.value.isFinite && n.value == math.floor(n.value) => Some(n.value.toInt);
      case _ => throw new IllegalArgumentException("rpc-year-invalid")
    }
    val count = o("jointPublicationCount") match {
      case Num(n)
          if n.isFinite && n >= 0 && n == math.floor(
            n
          ) && n <= JsonNumbers.maxExactInteger.toDouble =>
        n.toLong;
      case _ => throw new IllegalArgumentException("rpc-count-invalid")
    }
    PathHop(
      string(o, "fromResearcherId"),
      string(o, "toResearcherId"),
      count,
      array(o("supportingWorkIds")).map(asString),
      array(o("years")).map(v => boundedInt(Obj("v" -> v), "v", 0, 3000)),
      optionalInt("firstYear"),
      optionalInt("lastYear"),
      o("rawEdgeProof")
    )
  }

  def encodePathSearch(value: PathSearch): Value = Obj(
    "researcherIds" -> Arr.from(value.researcherIds.map(Str(_))),
    "hops" -> encodeHops(value.hops),
    "status" -> Str(value.status.toString),
    "expandedNodes" -> Num(value.expandedNodes),
    "detail" -> optionString(value.detail),
    "provenance" -> value.provenance.map(writeJs(_)).getOrElse(Null)
  )
  def decodePathSearch(value: Value): PathSearch = {
    val o = objectValue(value)
    expectKeys(o, Set("researcherIds", "hops", "status", "expandedNodes", "detail", "provenance"))
    val status = PathSearchStatus.values
      .find(_.toString == string(o, "status"))
      .getOrElse(throw new IllegalArgumentException("rpc-path-status-invalid"))
    val expanded = boundedInt(o, "expandedNodes", 0, 50000)
    val prov = o("provenance") match {
      case Null => None; case v => Some(strictRead[Provenance](v))
    }
    PathSearch(
      array(o("researcherIds")).map(asString),
      decodeHops(o("hops")),
      status,
      expanded,
      optionalString(o, "detail"),
      prov
    )
  }

  def encodeCommunity(value: StoredCommunityEvidence): Value = Obj(
    "researcherId" -> value.researcherId,
    "communityId" -> optionString(value.communityId),
    "communitySize" -> value.communitySize.map(JsonNumbers.exactLong).getOrElse(Null),
    "componentId" -> optionString(value.componentId),
    "componentSize" -> value.componentSize.map(JsonNumbers.exactLong).getOrElse(Null),
    "crossCommunityEdges" -> value.crossCommunityEdges.map(JsonNumbers.exactLong).getOrElse(Null),
    "selectedNeighbors" -> Arr.from(
      value.selectedNeighbors.map(n =>
        Obj(
          "communityId" -> n.communityId,
          "crossCommunityEdges" -> JsonNumbers.exactLong(n.crossCommunityEdges),
          "rawProducerRow" -> n.rawProducerRow
        )
      )
    ),
    "bridgeMetric" -> value.bridgeMetric.map(encodeMetric).getOrElse(Null),
    "rawProducerRows" -> Arr.from(value.rawProducerRows)
  )
  def decodeCommunity(value: Value): StoredCommunityEvidence = {
    val o = objectValue(value)
    expectKeys(
      o,
      Set(
        "researcherId",
        "communityId",
        "communitySize",
        "componentId",
        "componentSize",
        "crossCommunityEdges",
        "selectedNeighbors",
        "bridgeMetric",
        "rawProducerRows"
      )
    )
    def optLong(key: String): Option[Long] = o(key) match {
      case Null => None;
      case Num(n)
          if n.isFinite && n >= 0 && n == math.floor(
            n
          ) && n <= JsonNumbers.maxExactInteger.toDouble =>
        Some(n.toLong);
      case _ => throw new IllegalArgumentException("rpc-count-invalid")
    }
    val neighbors = array(o("selectedNeighbors")).map { value =>
      val n = objectValue(value)
      expectKeys(n, Set("communityId", "crossCommunityEdges", "rawProducerRow"))
      CommunityNeighbor(
        string(n, "communityId"),
        optLongFrom(n, "crossCommunityEdges"),
        n("rawProducerRow")
      )
    }
    StoredCommunityEvidence(
      string(o, "researcherId"),
      optionalString(o, "communityId"),
      optLong("communitySize"),
      optionalString(o, "componentId"),
      optLong("componentSize"),
      optLong("crossCommunityEdges"),
      neighbors,
      o("bridgeMetric") match { case Null => None; case v => Some(decodeMetric(v)) },
      array(o("rawProducerRows"))
    )
  }
  private def optLongFrom(o: Obj, key: String): Long = o(key) match {
    case Num(n)
        if n.isFinite && n >= 0 && n == math.floor(
          n
        ) && n <= JsonNumbers.maxExactInteger.toDouble =>
      n.toLong;
    case _ => throw new IllegalArgumentException("rpc-count-invalid")
  }

  def encodeSemantic(value: SemanticRetrievalResult): Value = Obj(
    "status" -> "ok",
    "evidence" -> Arr.from(value.evidence.map(writeJs(_))),
    "tokenUsage" -> value.tokenUsage.map(writeJs(_)).getOrElse(Null),
    "modelVersion" -> value.modelVersion,
    "routeCount" -> Num(value.routeCount),
    "totalTextBytes" -> JsonNumbers.exactLong(value.totalTextBytes)
  )
  def decodeSemantic(value: Value): SemanticRetrievalResult = {
    val o = objectValue(value)
    expectKeys(
      o,
      Set("status", "evidence", "tokenUsage", "modelVersion", "routeCount", "totalTextBytes")
    )
    require(string(o, "status") == "ok", "rpc-semantic-status-invalid")
    val items = array(o("evidence")).map(strictRead[EvidenceItem](_))
    val bytes = boundedLong(o, "totalTextBytes", 0L, 4L * 1024 * 1024)
    require(items.size <= 500, "rpc-semantic-item-limit-exceeded")
    val usage = o("tokenUsage") match {
      case Null => None; case v => Some(strictRead[RuntimeTokenUsage](v))
    }
    SemanticRetrievalResult(
      items,
      usage,
      string(o, "modelVersion"),
      boundedInt(o, "routeCount", 0, 5),
      bytes.toInt
    )
  }
  private def boundedLong(o: Obj, key: String, min: Long, max: Long): Long = o(key) match {
    case Num(v) if v.isFinite && v == math.floor(v) && v >= min && v <= max => v.toLong
    case _ => throw new IllegalArgumentException("rpc-integer-out-of-bounds")
  }

  def decodeModelRequest(value: Value, outerModelId: String): RuntimeModelRequest = {
    val o = objectValue(value)
    expectKeys(
      o,
      Set("contract", "modelId", "systemPrompt", "untrustedUserText", "maxOutputTokens")
    )
    val c = objectValue(o("contract"))
    expectKeys(c, Set("promptId", "promptVersion", "schemaId", "schemaVersion"))
    val contract = RuntimeContractVersion(
      string(c, "promptId"),
      string(c, "promptVersion"),
      string(c, "schemaId"),
      string(c, "schemaVersion")
    )
    val model = string(o, "modelId")
    require(model == outerModelId, "model-id-mismatch")
    RuntimeModelRequest(
      contract,
      model,
      string(o, "systemPrompt"),
      string(o, "untrustedUserText"),
      boundedInt(o, "maxOutputTokens", 1, 65536)
    )
  }
  def encodeModelResponse(value: RuntimeModelResponse): Value = Obj(
    "content" -> value.content,
    "exposedModelId" -> optionString(value.exposedModelId),
    "usage" -> value.usage.map(writeJs(_)).getOrElse(Null)
  )
  def decodeModelResponse(value: Value): RuntimeModelResponse = {
    val o = objectValue(value)
    require(o.obj.keySet == Set("content", "exposedModelId", "usage"), "rpc-model-response-invalid")
    val usage = o("usage") match {
      case Null => None; case v => Some(strictRead[RuntimeTokenUsage](v))
    }
    RuntimeModelResponse(string(o, "content"), optionalString(o, "exposedModelId"), usage)
  }

  def claimEvidenceConsistent(claim: AnswerClaim, bundle: EvidenceBundle): Boolean = {
    val cited = bundle.items.filter(item => claim.evidenceIds.contains(item.evidenceId))
    bundle.items.map(_.evidenceId).distinct.size == bundle.items.size &&
    claim.evidenceIds.distinct.size == claim.evidenceIds.size &&
    cited.size == claim.evidenceIds.size && claim.fact.forall { fact =>
      fact.runId.forall(_ == bundle.metricRunId) &&
      (fact.factType != ClaimFactType.Metric ||
        (fact.metric.nonEmpty && fact.researcherId.nonEmpty && fact.window.nonEmpty && fact.runId
          .contains(bundle.metricRunId) &&
          fact.metricValue.nonEmpty && fact.metricDefinitionVersion.nonEmpty)) &&
      (fact.metric.isEmpty || cited.exists(item =>
        item.metricContext.exists(ctx =>
          ctx.runId == bundle.metricRunId && fact.runId.contains(ctx.runId) && fact.window
            .contains(ctx.window) &&
            fact.metric.contains(ctx.metric) && fact.researcherId.contains(ctx.researcherId) &&
            metricTextMatches(item, fact)
        )
      ))
    }
  }

  private def metricTextMatches(item: EvidenceItem, fact: ClaimFact): Boolean =
    item.text.flatMap(text => scala.util.Try(ujson.read(text)).toOption).exists { value =>
      value.objOpt.exists { obj =>
        obj.get("researcherId").contains(Str(fact.researcherId.get)) &&
        obj.get("metric").contains(Str(fact.metric.get.toString)) &&
        obj.get("value").exists {
          case Num(number) => number == fact.metricValue.get
          case _           => false
        } && obj.get("definitionVersion").contains(Str(fact.metricDefinitionVersion.get)) &&
        obj.get("windowStart").contains(Num(fact.window.get.start)) &&
        obj.get("windowEnd").contains(Num(fact.window.get.end)) &&
        obj.get("runId").contains(Str(fact.runId.get))
      }
    }
}

private object ProductionRagRpcClient {
  import ProductionRagRoleJson.*

  def call(
      rpc: ProductionRagRpc,
      bounds: ProductionRagRpcBounds,
      role: String,
      operation: String,
      payload: Value,
      deadline: Instant,
      jobDeadline: Instant
  ): Value = {
    val now = bounds.clock.instant()
    val perCallLimit = now.plus(bounds.maxDeadline)
    val requestedCap = if (deadline.isBefore(jobDeadline)) deadline else jobDeadline
    val effectiveDeadline = if (perCallLimit.isBefore(requestedCap)) perCallLimit else requestedCap
    require(effectiveDeadline.isAfter(now), "rpc-deadline-invalid")
    require(
      payload.render().getBytes(StandardCharsets.UTF_8).length <= bounds.maxRequestBytes,
      "rpc-request-too-large"
    )
    val answer = try
      BoundedProviderExecutor.invoke(effectiveDeadline, bounds.clock) {
        rpc.call(role, operation, payload, effectiveDeadline) match {
          case Right(value) => value
          case Left(code)   =>
            if (role == "synthesis") throw BoundedProviderCallFailure("rpc-model-outcome-unknown")
            else throw new IllegalStateException(safeCode(code))
        }
      }
    catch {
      case failure: BoundedProviderCallFailure => throw failure
      case NonFatal(_) if role == "synthesis"  =>
        throw BoundedProviderCallFailure("rpc-model-outcome-unknown")
      case NonFatal(error) => throw error
    }
    require(effectiveDeadline.isAfter(bounds.clock.instant()), "rpc-deadline-exhausted")
    require(
      answer.render().getBytes(StandardCharsets.UTF_8).length <= bounds.maxResponseBytes,
      "rpc-response-too-large"
    )
    answer
  }

  def verify(
      rpc: ProductionRagRpc,
      claim: AnswerClaim,
      bundle: EvidenceBundle,
      deadline: Instant,
      timeout: Duration,
      clock: Clock,
      jobDeadline: Instant
  ): Either[String, VerificationStatus] =
    try {
      require(!timeout.isNegative && !timeout.isZero, "rpc-deadline-invalid")
      val bounds = ProductionRagRpcBounds(maxDeadline = timeout, clock = clock)
      require(
        ProductionRagRoleJson.claimEvidenceConsistent(claim, bundle),
        "claim-evidence-inconsistent"
      )
      val response = call(
        rpc,
        bounds,
        "verification",
        "verify",
        Obj("claim" -> writeJs(claim), "bundle" -> writeJs(bundle)),
        deadline,
        jobDeadline
      )
      val obj = ProductionRagRoleJson.objectValue(response)
      require(obj.obj.keySet == Set("status"), "rpc-response-invalid")
      Right(strictRead[VerificationStatus](obj("status")))
    } catch { case NonFatal(error) => Left(code(error)) }

  def code(error: Throwable): String = error match {
    case bounded: BoundedProviderCallFailure => ProductionRagRoleJson.safeCode(bounded.code)
    case _: IllegalArgumentException         =>
      ProductionRagRoleJson.safeCode(Option(error.getMessage).getOrElse("rpc-invalid"))
    case _: IllegalStateException =>
      ProductionRagRoleJson.safeCode(Option(error.getMessage).getOrElse("rpc-failed"))
    case _ => "rpc-failed"
  }
}

private def invokeRead[A](
    rpc: ProductionRagRpc,
    bounds: ProductionRagRpcBounds,
    role: String,
    operation: String,
    payload: Value,
    deadline: Instant,
    jobDeadline: Instant,
    decode: Value => A
): BoundedRead[A] =
  try {
    val response =
      ProductionRagRpcClient.call(rpc, bounds, role, operation, payload, deadline, jobDeadline)
    ProductionRagRoleJson.decodeRead(response, decode)
  } catch {
    case NonFatal(error) =>
      BoundedRead.Failed(
        StorageFailure(ProductionRagRpcClient.code(error), "remote read failed", false)
      )
  }
