package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.Hashing
import ujson.*

final case class GroundedAnswerFact(evidenceId: String, fact: ClaimFact, groundedText: String) {
  require(Identifiers.validEvidenceId(evidenceId) && groundedText.trim.nonEmpty)
}
final case class SynthesisResult(
    summary: String,
    claims: Vector[AnswerClaim],
    usage: Option[RuntimeTokenUsage],
    requestedModelId: String,
    modelId: Option[String],
    promptVersion: String,
    schemaVersion: String
)
final case class SynthesisFailure(
    code: String,
    usage: Option[RuntimeTokenUsage],
    requestedModelId: String,
    modelId: Option[String]
)

/** The model selects typed facts and ordering; factual prose is rendered from verified values
  * locally.
  */
final class AnswerSynthesisAgent(
    model: BoundedJsonModelStage,
    provenance: Provenance,
    contract: RuntimeContractVersion = RuntimeContractVersion(
      "answer-synthesis",
      "v1",
      "answer-fact-selection",
      "v1"
    )
) {
  private val prompt = RuntimePromptCatalog.answerSynthesisV1

  def synthesize(
      question: String,
      bundle: EvidenceBundle,
      facts: Vector[GroundedAnswerFact],
      aggregateBudget: Option[RuntimeModelBudgetLedger] = None
  ): Either[SynthesisFailure, SynthesisResult] = {
    val factById = facts.map(f => f.evidenceId -> f).toMap
    val input = Obj(
      "question" -> Str(question),
      "facts" -> Arr.from(
        facts.map(f => Obj("evidenceId" -> Str(f.evidenceId), "text" -> Str(f.groundedText)))
      )
    ).render()
    val response = model.invoke(
      contract,
      prompt,
      input,
      Set("selectedEvidenceIds", "style"),
      Set.empty,
      validateOutput = value =>
        scala.util
          .Try {
            val obj = value.obj
            obj("style") == Str("concise") && {
              val ids = obj("selectedEvidenceIds").arr.toVector.map(_.str)
              ids.size <= 20 && ids.distinct.size == ids.size && ids
                .forall(id => factById.contains(id) && bundle.items.exists(_.evidenceId == id))
            }
          }
          .getOrElse(false),
      aggregateBudget = aggregateBudget
    )
    response.left
      .map(f => SynthesisFailure(f.code, f.usage, model.requestedModelId, None))
      .flatMap { generated =>
        try {
          val obj = generated.value.obj
          require(obj("style") == Str("concise"))
          val ids = obj("selectedEvidenceIds").arr.toVector.map(_.str)
          require(ids.size <= 20 && ids.distinct.size == ids.size && ids.forall(factById.contains))
          val selectedIds = ids.toSet
          val selected = facts.filter(fact => selectedIds.contains(fact.evidenceId))
          val claims = selected.map { fact =>
            val evidence = bundle.items.find(_.evidenceId == fact.evidenceId).get
            val claimText = ClaimTextRenderer
              .render(fact.fact, evidence)
              .getOrElse(
                throw new IllegalArgumentException("fact does not match cited evidence")
              )
            AnswerClaim(
              claimId = "claim:rag:" + Hashing.sha256(fact.evidenceId + ":" + claimText),
              text = claimText,
              evidenceIds = Vector(fact.evidenceId),
              verificationStatus = VerificationStatus.PartiallySupported,
              uncertainty = None,
              provenance = provenance,
              fact = Some(fact.fact)
            )
          }
          Right(
            SynthesisResult(
              claims.map(_.text).mkString(" "),
              claims,
              generated.usage,
              generated.requestedModelId,
              generated.exposedModelId,
              contract.promptVersion,
              contract.schemaVersion
            )
          )
        } catch {
          case _: Exception =>
            Left(
              SynthesisFailure(
                "invalid-synthesis-selection",
                generated.usage,
                generated.requestedModelId,
                generated.exposedModelId
              )
            )
        }
      }
  }
}
