package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.time.{Clock, Duration}
import ujson.*

/** Public canonical JSON boundary for service RPCs. Decoding rejects non object payloads. */
object RagStageRpcCodec {
  def encode(value: Value): String = value.render()
  def decode(value: String): Either[String, Obj] =
    try
      ujson.read(value) match {
        case obj: Obj => Right(obj)
        case _        => Left("rpc-payload-not-object")
      }
    catch { case _: ujson.ParseException => Left("rpc-payload-invalid-json") }
}

/** Typed dependencies needed to construct the canonical nine-stage collaboration workflow. */
final case class ProductionRagDependencies(
    provenance: Provenance,
    plannerProvider: RuntimeModelProvider,
    synthesisProvider: RuntimeModelProvider,
    plannerModelId: String,
    synthesisModelId: String,
    allowedModelIds: Set[String],
    researcherReads: ResearcherResolutionReadPort,
    metricReads: MetricReadPort,
    graphReads: ResearchGraphReadPort,
    communityReads: CommunityReadPort,
    semantic: Option[SemanticContextStage],
    audit: RuntimeAuditPort,
    workflowConfig: RuntimeWorkflowConfig,
    verification: (AnswerClaim, EvidenceBundle) => VerificationStatus =
      ClaimVerificationAgent.verify,
    clock: Clock = Clock.systemUTC(),
    attemptObserver: RuntimeModelAttemptObserver = RuntimeModelAttemptObserver.noop
) {
  require(plannerModelId.nonEmpty && synthesisModelId.nonEmpty)
  require(allowedModelIds.contains(plannerModelId) && allowedModelIds.contains(synthesisModelId))
}

object ProductionRagFactory {

  /** Construct the role pipeline with injected model and storage boundaries. */
  def create(d: ProductionRagDependencies): RuntimeCollaborationWorkflow =
    createWithModelDeadline(d, Duration.ofSeconds(45))

  /** Construct the role pipeline with an explicit, bounded model-stage deadline. */
  def createWithModelDeadline(
      d: ProductionRagDependencies,
      modelDeadline: Duration
  ): RuntimeCollaborationWorkflow = {
    require(
      !modelDeadline.isNegative && !modelDeadline.isZero &&
        modelDeadline.compareTo(Duration.ofSeconds(120)) <= 0,
      "model-stage deadline must be between 1 and 120 seconds"
    )
    val plannerStage = new BoundedJsonModelStage(
      d.plannerProvider,
      d.plannerModelId,
      RuntimeCallBudget(1, modelDeadline, 128 * 1024, 32 * 1024, 4096, 65536),
      d.clock,
      d.attemptObserver,
      RuntimeModelStageKind.Planner
    )
    val synthesisStage = new BoundedJsonModelStage(
      d.synthesisProvider,
      d.synthesisModelId,
      RuntimeCallBudget(1, modelDeadline, 128 * 1024, 32 * 1024, 4096, 65536),
      d.clock,
      d.attemptObserver,
      RuntimeModelStageKind.Synthesis
    )
    val planner = new QueryPlannerAgent(
      plannerStage,
      d.provenance,
      QueryPlanLimits(
        d.workflowConfig.maxResults,
        d.workflowConfig.maxResults,
        d.workflowConfig.maxPathDepth
      )
    )
    val synthesis = new AnswerSynthesisAgent(synthesisStage, d.provenance)
    new RuntimeCollaborationWorkflow(
      d.workflowConfig,
      planner,
      new ResearcherResolverAgent(d.researcherReads, 32),
      new CollaborationMetricsAgent(d.metricReads),
      new PathFinderAgent(d.graphReads, d.workflowConfig.maxExpandedNodes),
      new CommunityAnalystAgent(d.communityReads),
      d.semantic,
      synthesis,
      d.audit,
      d.verification
    )
  }
}
