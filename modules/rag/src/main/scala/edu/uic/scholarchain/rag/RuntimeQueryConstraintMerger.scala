package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*

/** Applies explicit HTTP constraints to a natural-language plan without weakening them. */
private[rag] object RuntimeQueryConstraintMerger {
  final case class Failure(code: String, clarification: String)

  def merge(
      plan: QueryPlan,
      constraints: RuntimeQueryConstraints,
      config: RuntimeWorkflowConfig
  ): Either[Failure, QueryPlan] = {
    def conflict[A](provided: Option[A], planned: A): Option[Failure] =
      provided
        .filter(_ != planned)
        .map(_ =>
          Failure(
            "constraint-conflict",
            "Your explicit constraints conflict with the interpreted request. Please revise them."
          )
        )

    def strings[A](
        provided: Option[Vector[A]],
        planned: Vector[A]
    ): Either[Failure, Vector[A]] =
      provided match {
        case None                                                           => Right(planned)
        case Some(value) if planned.isEmpty || value.toSet == planned.toSet => Right(value)
        case Some(value)                                                    =>
          conflict(Some(value), planned) match {
            case Some(failure) => Left(failure)
            case None          => Right(value)
          }
      }

    def option[A](provided: Option[A], planned: Option[A]): Either[Failure, Option[A]] =
      provided match {
        case None        => Right(planned)
        case Some(value) =>
          planned match {
            case Some(existing) if existing != value =>
              Left(
                Failure(
                  "constraint-conflict",
                  "Your explicit constraints conflict with the interpreted request. Please revise them."
                )
              )
            case _ => Right(Some(value))
          }
      }

    def limit(
        name: String,
        requested: Option[Int],
        planned: Int,
        ceiling: Int
    ): Either[Failure, Int] =
      requested match {
        case None                      => Right(planned)
        case Some(value) if value <= 0 =>
          Left(Failure("constraint-limit-invalid", s"The requested $name limit is invalid."))
        case Some(value) if value > planned || value > ceiling =>
          Left(
            Failure(
              "constraint-limit-unavailable",
              s"The requested $name limit exceeds this runtime's supported bound."
            )
          )
        case Some(value) => Right(value)
      }

    val required = constraints.requiredOperations.distinct
    val forbidden = constraints.forbiddenOperations.distinct
    val requestedOperations = (plan.operations ++ required).distinct
    val graphOperations = requestedOperations.exists(
      Set(
        QueryOperation.RankResearchers,
        QueryOperation.TeamSize,
        QueryOperation.DirectCollaborators,
        QueryOperation.ShortestPath,
        QueryOperation.Component,
        QueryOperation.Community,
        QueryOperation.BridgeRanking,
        QueryOperation.TemporalComparison
      ).contains
    )
    val semanticOperation = requestedOperations.contains(QueryOperation.SemanticContext)
    val requiredGraphOperation = constraints.requiredOperations.exists(
      Set(
        QueryOperation.RankResearchers,
        QueryOperation.TeamSize,
        QueryOperation.DirectCollaborators,
        QueryOperation.ShortestPath,
        QueryOperation.Component,
        QueryOperation.Community,
        QueryOperation.BridgeRanking,
        QueryOperation.TemporalComparison
      ).contains
    )
    val requiredSemanticOperation =
      constraints.requiredOperations.contains(QueryOperation.SemanticContext)
    val modeFailure = constraints.retrievalMode match {
      case Some(RetrievalMode.GraphOnly) if !graphOperations =>
        Some("graph-only retrieval requires a graph operation")
      case Some(RetrievalMode.GraphOnly) if requiredSemanticOperation =>
        Some("graph-only retrieval conflicts with a required SemanticContext operation")
      case Some(RetrievalMode.S3VectorsOnly) if !semanticOperation =>
        Some("S3 Vectors-only retrieval requires a SemanticContext operation")
      case Some(RetrievalMode.S3VectorsOnly) if requiredGraphOperation =>
        Some("S3 Vectors-only retrieval conflicts with a required graph operation")
      case Some(RetrievalMode.Fused) if !graphOperations || !semanticOperation =>
        Some("fused retrieval requires both graph and SemanticContext operations")
      case _ => None
    }
    if (modeFailure.nonEmpty)
      return Left(
        Failure(
          "retrieval-mode-conflict",
          modeFailure.get
        )
      )
    val requiredForbiddenConflict = required.exists(forbidden.contains)
    val forbiddenPlannedConflict = plan.operations.exists(forbidden.contains)
    if (requiredForbiddenConflict || forbiddenPlannedConflict)
      return Left(
        Failure(
          "constraint-conflict",
          "Your explicit constraints conflict with the interpreted request. Please revise them."
        )
      )

    for {
      window <- option(constraints.window, plan.window)
      topics <- strings(constraints.topics, plan.topics)
      institutions <- strings(constraints.institutions, plan.institutions)
      venues <- strings(constraints.venues, plan.venues)
      metric <- option(constraints.requestedMetric, plan.requestedMetric)
      graphLimit <- limit("graph", constraints.graphLimit, plan.graphLimit, config.maxResults)
      vectorLimit <- limit("vector", constraints.vectorLimit, plan.vectorLimit, plan.vectorLimit)
      maxPathDepth <- limit(
        "path depth",
        constraints.maxPathDepth,
        plan.maxPathDepth,
        config.maxPathDepth
      )
      merged <- {
        val implicitOperations =
          (if (
             constraints.topics
               .exists(_.nonEmpty) && !plan.operations.contains(QueryOperation.TopicFilter)
           )
             Vector(QueryOperation.TopicFilter)
           else Vector.empty) ++
            (if (
               constraints.institutions.exists(_.nonEmpty) &&
               !plan.operations.contains(QueryOperation.InstitutionFilter)
             ) Vector(QueryOperation.InstitutionFilter)
             else Vector.empty)
        val operations = (plan.operations ++ required ++ implicitOperations).distinct
        if (operations.exists(forbidden.contains))
          Left(
            Failure(
              "constraint-conflict",
              "Your explicit constraints conflict with the interpreted request. Please revise them."
            )
          )
        else
          Right(
            plan.copy(
              operations = operations,
              window = window,
              topics = topics,
              institutions = institutions,
              venues = venues,
              requestedMetric = metric,
              graphLimit = graphLimit,
              vectorLimit = vectorLimit,
              maxPathDepth = maxPathDepth
            )
          )
      }
    } yield merged
  }
}
