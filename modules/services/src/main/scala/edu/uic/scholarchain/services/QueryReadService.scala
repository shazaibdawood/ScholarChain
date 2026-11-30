package edu.uic.scholarchain.services

import edu.uic.scholarchain.storage.*
import ujson.*

/** Caller-scoped projections over the durable query/job state. */
final class QueryReadService(
    query: QueryApplicationService,
    links: ServiceLinkBases = ServiceLinkBases.sameProcess
) {
  def job(caller: Caller, jobId: String, traceId: String): Either[ApiError, Value] =
    query.getJob(caller, jobId).flatMap {
      case None    => Left(ApiError(404, "NOT_FOUND", "Job was not found."))
      case Some(r) =>
        val resultUrl: Value =
          if (r.state == StoredJobState.Succeeded)
            Str(links.jobs(s"/v1/query-results/${r.queryId}"))
          else Null
        Right(
          Obj(
            "jobId" -> r.jobId,
            "queryId" -> r.queryId,
            "state" -> r.state.toString.toUpperCase(java.util.Locale.ROOT),
            "stage" -> r.stage.map(Str(_)).getOrElse(Null),
            "createdAt" -> r.createdAt.toString,
            "updatedAt" -> r.updatedAt.toString,
            "resultUrl" -> resultUrl,
            "error" -> r.errorCode
              .map(code => Str(code.toUpperCase(java.util.Locale.ROOT).replace('-', '_')))
              .getOrElse(Null),
            "traceId" -> traceId
          )
        )
    }

  def jobResult(caller: Caller, jobId: String, traceId: String): Either[ApiError, Value] =
    query.getJob(caller, jobId).flatMap {
      case None => Left(ApiError(404, "NOT_FOUND", "Job was not found."))
      case Some(r) if r.state != StoredJobState.Succeeded =>
        Left(stateError(r.state, "Job result"))
      case Some(r) => Right(queryResponse(r, traceId))
    }

  def result(caller: Caller, queryId: String, traceId: String): Either[ApiError, Value] =
    query.getQuery(caller, queryId).flatMap {
      case None => Left(ApiError(404, "NOT_FOUND", "Query was not found."))
      case Some(r) if r.state != StoredJobState.Succeeded =>
        Left(stateError(r.state, "Query result"))
      case Some(r) => Right(queryResponse(r, traceId))
    }

  def explain(caller: Caller, queryId: String, traceId: String): Either[ApiError, Value] =
    query.getQuery(caller, queryId).flatMap {
      case None => Left(ApiError(404, "NOT_FOUND", "Query was not found."))
      case Some(r) if r.state != StoredJobState.Succeeded =>
        Left(stateError(r.state, "Query explanation"))
      case Some(r) =>
        Right(
          Obj(
            "queryId" -> queryId,
            "explain" -> r.completion.map(_.result("explain")).getOrElse(Null),
            "traceId" -> traceId
          )
        )
    }

  def queryEvidence(caller: Caller, queryId: String, traceId: String): Either[ApiError, Value] =
    query.getQuery(caller, queryId).flatMap {
      case None => Left(ApiError(404, "NOT_FOUND", "Query was not found."))
      case Some(r) if r.state != StoredJobState.Succeeded =>
        Left(stateError(r.state, "Query evidence"))
      case Some(r) =>
        Right(
          Obj(
            "queryId" -> queryId,
            "evidence" -> Arr.from(
              r.completion.toVector
                .flatMap(_.evidence.toVector.sortBy(_._1).map(p => EvidenceProjection.safe(p._2)))
            ),
            "traceId" -> traceId
          )
        )
    }

  def evidence(caller: Caller, evidenceId: String, traceId: String): Either[ApiError, Value] =
    query.readEvidence(caller, evidenceId).flatMap {
      case None        => Left(ApiError(404, "NOT_FOUND", "Evidence was not found."))
      case Some(value) =>
        Right(
          Obj(
            "evidenceId" -> evidenceId,
            "evidence" -> EvidenceProjection.safe(value),
            "traceId" -> traceId
          )
        )
    }

  private def queryResponse(r: ServiceReservation, requestTraceId: String): Value = {
    val internal = r.completion.map(_.result)
    val answer = internal.map(_("outcome")).getOrElse(Null)
    val includeUncertainty =
      internal.flatMap(_.objOpt.flatMap(_.get("includeUncertainty"))).contains(Bool(true))
    val includeEvidence =
      internal.flatMap(_.objOpt.flatMap(_.get("includeEvidence"))).contains(Bool(true))
    val projected = if (includeUncertainty) answer else stripUncertainty(answer)
    val claims = projected.objOpt
      .flatMap(_.get("response"))
      .flatMap(_.objOpt)
      .flatMap(_.get("claims"))
      .getOrElse(Arr())
    val obj = Obj(
      "queryId" -> r.queryId,
      "mode" -> "synchronous",
      "answer" -> projected,
      "claims" -> claims,
      "links" -> Obj(
        "evidence" -> links.evidence(s"/v1/queries/${r.queryId}/evidence"),
        "explain" -> links.explain(s"/v1/explain/${r.queryId}")
      ),
      "traceId" -> Str(requestTraceId)
    )
    if (includeEvidence)
      internal
        .flatMap(_.objOpt.flatMap(_.get("evidenceBundle")))
        .filter(_ != Null)
        .foreach(value => obj("evidence") = EvidenceProjection.safe(value))
    obj
  }

  private def stateError(state: StoredJobState, resource: String): ApiError = state match {
    case StoredJobState.Queued | StoredJobState.Running =>
      ApiError(409, "RESULT_NOT_READY", s"$resource is still pending.", retryable = true)
    case StoredJobState.Failed =>
      ApiError(502, "WORKFLOW_FAILED", s"$resource failed.", retryable = false)
    case StoredJobState.Uncertain =>
      ApiError(
        504,
        "OUTCOME_UNCERTAIN",
        s"$resource outcome is uncertain; inspect job status before retrying.",
        retryable = false
      )
    case StoredJobState.Succeeded =>
      ApiError(500, "INTERNAL_ERROR", "Completed result projection was inconsistent.")
  }

  private def stripUncertainty(value: Value): Value = {
    val copy = ujson.read(ujson.write(value))
    copy.objOpt
      .flatMap(_.get("response"))
      .flatMap(_.objOpt)
      .flatMap(_.get("claims"))
      .foreach(_.arr.foreach(_.obj.remove("uncertainty")))
    copy
  }
}
