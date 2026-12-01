package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import scala.util.control.NonFatal
import ujson.*

final case class QueryPlanLimits(graphLimit: Int, vectorLimit: Int, maxPathDepth: Int) {
  require(
    graphLimit > 0 && graphLimit <= 100 && vectorLimit > 0 && vectorLimit <= 100 && maxPathDepth > 0 && maxPathDepth <= 32
  )
}

final case class QueryPlanningFailure(
    code: String,
    attempts: Int,
    usage: Option[RuntimeTokenUsage],
    requestedModelId: Option[String] = None,
    contract: Option[RuntimeContractVersion] = None
)
final case class PlannedQuery(
    plan: QueryPlan,
    requestedModelId: String,
    exposedModelId: Option[String],
    contract: RuntimeContractVersion,
    attempts: Int,
    usage: Option[RuntimeTokenUsage]
)

/** Natural-language plan stage. Its output is restricted to core allowlisted enum values. */
final class QueryPlannerAgent(
    model: BoundedJsonModelStage,
    provenance: Provenance,
    limits: QueryPlanLimits,
    contract: RuntimeContractVersion = RuntimeContractVersion(
      "query-planner",
      "v2",
      "query-plan-json",
      "v1"
    )
) {
  private val prompt = RuntimePromptCatalog.queryPlannerV2.replace(
    "{maxPathDepth}",
    limits.maxPathDepth.toString
  )

  def plan(question: String): Either[QueryPlanningFailure, QueryPlan] =
    planDetailed(question).map(_.plan)

  def planDetailed(
      question: String,
      aggregateBudget: Option[RuntimeModelBudgetLedger] = None
  ): Either[QueryPlanningFailure, PlannedQuery] = {
    if (question == null || question.trim.isEmpty)
      return Left(
        QueryPlanningFailure(
          "empty-question",
          0,
          None,
          Some(model.requestedModelId),
          Some(contract)
        )
      )
    val result = model.invoke(
      contract,
      prompt,
      question,
      Set(
        "operations",
        "researcherNames",
        "window",
        "comparisonWindow",
        "topics",
        "institutions",
        "requestedMetric",
        "venues",
        "maxPathDepth"
      ),
      Set.empty,
      validateOutput = value => scala.util.Try(decode(value)).isSuccess,
      aggregateBudget = aggregateBudget
    )
    result.left
      .map(failure =>
        QueryPlanningFailure(
          if (failure.code == "invalid-output-schema") "invalid-query-plan" else failure.code,
          failure.attempts,
          failure.usage,
          Some(model.requestedModelId),
          Some(contract)
        )
      )
      .flatMap { success =>
        try
          Right(
            PlannedQuery(
              decode(success.value),
              success.requestedModelId,
              success.exposedModelId,
              success.contract,
              success.attempts,
              success.usage
            )
          )
        catch {
          case NonFatal(_) =>
            Left(
              QueryPlanningFailure(
                "invalid-query-plan",
                success.attempts,
                success.usage,
                Some(model.requestedModelId),
                Some(contract)
              )
            )
        }
      }
  }

  private def decode(value: Value): QueryPlan = {
    val obj = value.obj
    def strings(key: String, max: Int): Vector[String] = {
      val values = obj(key).arr.toVector.map(_.str.trim)
      require(values.size <= max && values.forall(v => v.nonEmpty && v.length <= 256))
      require(values.distinct.size == values.size)
      values
    }
    def enumValues[A](key: String, allowed: Map[String, A], max: Int): Vector[A] = {
      val raw = obj(key).arr.toVector.map(_.str)
      require(raw.nonEmpty && raw.size <= max && raw.distinct.size == raw.size)
      raw.map(value =>
        allowed.getOrElse(value, throw new IllegalArgumentException("unsupported enum"))
      )
    }
    val operations = enumValues(
      "operations",
      QueryOperation.values.map(v => v.toString -> v).toMap,
      11
    )
    val researcherNames = strings("researcherNames", 20)
    val topics = strings("topics", 20)
    val institutions = strings("institutions", 20)
    val venues = strings("venues", 20)
    val window = obj("window") match {
      case Null       => None
      case value: Obj =>
        require(value.obj.keySet == Set("start", "end"))
        val start = exactInt(value("start"))
        val end = exactInt(value("end"))
        Some(YearWindow(start, end))
      case _ => throw new IllegalArgumentException("invalid window")
    }
    val comparisonWindow = obj("comparisonWindow") match {
      case Null       => None
      case value: Obj =>
        require(value.obj.keySet == Set("start", "end"))
        Some(YearWindow(exactInt(value("start")), exactInt(value("end"))))
      case _ => throw new IllegalArgumentException("invalid comparison window")
    }
    val metric = obj("requestedMetric") match {
      case Null      => None
      case Str(name) =>
        Some(
          CollaborationMetric.values
            .find(_.toString == name)
            .getOrElse(throw new IllegalArgumentException("unsupported metric"))
        )
      case _ => throw new IllegalArgumentException("invalid metric")
    }
    val maxPathDepth = exactInt(obj("maxPathDepth"))
    require(comparisonWindow.isEmpty || window.forall(_ != comparisonWindow.get))
    require(maxPathDepth <= limits.maxPathDepth)
    require(maxPathDepth > 0)
    QueryPlan(
      operations,
      researcherNames,
      window,
      topics,
      institutions,
      metric,
      venues,
      limits.graphLimit,
      limits.vectorLimit,
      maxPathDepth,
      provenance,
      comparisonWindow = comparisonWindow
    )
  }

  private def exactInt(value: Value): Int = value match {
    case Num(number) if number.isWhole && number >= Int.MinValue && number <= Int.MaxValue =>
      number.toInt
    case _ => throw new IllegalArgumentException("expected integer")
  }
}
