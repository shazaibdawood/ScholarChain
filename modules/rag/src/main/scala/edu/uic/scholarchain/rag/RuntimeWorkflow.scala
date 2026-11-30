package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.time.{Duration, Instant}
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal
import ujson.*
import upickle.default.write

final case class RuntimeWorkflowConfig(
    graphRunId: String,
    identityRunId: String,
    maxResults: Int,
    maxExpandedNodes: Int,
    maxPathDepth: Int,
    stageDeadline: Duration,
    defaultWindow: Option[YearWindow],
    auditProvenance: Provenance,
    maxEvidenceItems: Int = 100,
    maxEvidenceBytes: Long = 256 * 1024,
    maxModelCalls: Int = 8,
    maxModelInputUtf8Bytes: Long = 512 * 1024,
    maxModelOutputTokens: Long = 8192
) {
  require(Identifiers.validRun(graphRunId) && Identifiers.validRun(identityRunId))
  require(maxResults > 0 && maxResults <= 100 && maxExpandedNodes > 0 && maxPathDepth > 0)
  require(
    maxEvidenceItems > 0 && maxEvidenceItems <= 500 && maxEvidenceBytes > 0 && maxEvidenceBytes <= 4L * 1024 * 1024
  )
  require(
    maxModelCalls > 0 && maxModelCalls <= 32 && maxModelInputUtf8Bytes > 0 && maxModelInputUtf8Bytes <= 4L * 1024 * 1024 && maxModelOutputTokens > 0 && maxModelOutputTokens <= 65536
  )
  require(
    !stageDeadline.isNegative && !stageDeadline.isZero && stageDeadline.compareTo(
      Duration.ofMinutes(2)
    ) <= 0
  )
}

final case class RuntimeQueryRequest(
    requestId: String,
    traceId: String,
    queryId: String,
    question: String,
    constraints: RuntimeQueryConstraints = RuntimeQueryConstraints()
) {
  require(requestId.trim.nonEmpty && traceId.trim.nonEmpty && Identifiers.validQueryId(queryId))
}

final case class RuntimeWorkflowResult(
    outcome: Option[AnswerOutcome],
    auditReceipt: Option[AuditReceipt],
    auditFailure: Option[String],
    stageOutcomes: Vector[RuntimeStageOutcome],
    evidenceBundle: Option[EvidenceBundle]
)

/** Bounded nine-stage composition with fail-closed audit persistence. */
final class RuntimeCollaborationWorkflow(
    config: RuntimeWorkflowConfig,
    planner: QueryPlannerAgent,
    resolver: ResearcherResolverAgent,
    metrics: CollaborationMetricsAgent,
    pathFinder: PathFinderAgent,
    communityAnalyst: CommunityAnalystAgent,
    semanticContext: Option[SemanticContextStage],
    synthesis: AnswerSynthesisAgent,
    audit: RuntimeAuditPort,
    verifyClaim: (AnswerClaim, EvidenceBundle) => VerificationStatus = ClaimVerificationAgent.verify
) {
  def execute(request: RuntimeQueryRequest): RuntimeWorkflowResult = {
    val started = System.nanoTime()
    val stages = ArrayBuffer.empty[RuntimeStageOutcome]
    val allEvidence = ArrayBuffer.empty[EvidenceItem]
    val answerFacts = ArrayBuffer.empty[GroundedAnswerFact]
    val resolvedIds = ArrayBuffer.empty[String]
    val clarificationCandidateIds = ArrayBuffer.empty[String]
    var ambiguityCandidatesTruncated = false
    val bindings = ArrayBuffer.empty[MetricRunBinding]
    val requiredEvidenceIds = scala.collection.mutable.Set.empty[String]
    val promptVersions = ArrayBuffer.empty[String]
    val modelVersions = ArrayBuffer.empty[String]
    val usageRecords = ArrayBuffer.empty[Option[RuntimeTokenUsage]]
    val missingEvidence = ArrayBuffer.empty[ExplicitlyMissingEvidence]
    val modelBudget = new RuntimeModelBudgetLedger(
      config.maxModelCalls,
      config.maxModelInputUtf8Bytes,
      config.maxModelOutputTokens
    )
    var plan: Option[QueryPlan] = None
    var disposition = AnswerDisposition.Abstained
    var clarification: Option[String] = None
    var reasonCode = "runtime-failure"
    var verificationStatus: Option[VerificationStatus] = None
    var finalResponse: Option[AnswerResponse] = None
    var bundle: Option[EvidenceBundle] = None
    var requiredConclusionMissing = false
    var defaultWindowDisclosure: Option[String] = None

    def mark(name: String, status: RuntimeStageStatus, detail: Option[String] = None): Unit =
      stages += RuntimeStageOutcome(name, status, detail)

    def addMetric(metric: StoredMetric): Boolean = {
      if (
        metric.binding.runId != config.graphRunId || metric.binding.researcherId != metric.researcherId ||
        metric.binding.metric != metric.metric || metric.binding.metricDefinitionVersion != metric.definitionVersion
      )
        return false
      val item = EvidenceBuilderAgent.metricItem(metric)
      if (!allEvidence.exists(_.evidenceId == item.evidenceId)) allEvidence += item
      bindings += metric.binding
      EvidenceBuilderAgent.metricFact(metric, item) match {
        case Some(fact) => answerFacts += fact; true
        case None       =>
          missingEvidence += ExplicitlyMissingEvidence("metric", "non-numeric-stored-value"); false
      }
    }

    def addMetricFor(id: String, metric: CollaborationMetric, window: YearWindow): Boolean =
      metrics.read(
        id,
        metric,
        window,
        config.graphRunId,
        Instant.now().plus(config.stageDeadline)
      ) match {
        case RuntimeReadResult.Found(value, _, true) => addMetric(value.metric)
        case RuntimeReadResult.Found(_, _, false)    =>
          missingEvidence += ExplicitlyMissingEvidence("metric", "metric-source-incomplete"); false
        case RuntimeReadResult.Partial(_, reason) =>
          missingEvidence += ExplicitlyMissingEvidence("metric", reason); false
        case RuntimeReadResult.Missing(reason) =>
          missingEvidence += ExplicitlyMissingEvidence("metric", reason); false
        case RuntimeReadResult.Failed(code) =>
          missingEvidence += ExplicitlyMissingEvidence("metric", code); false
        case RuntimeReadResult.NoPath => false
      }

    def addIdentity(candidate: ResolvedCandidate): Unit = {
      if (!resolvedIds.contains(candidate.candidate.researcherId))
        resolvedIds += candidate.candidate.researcherId
      val item = EvidenceBuilderAgent.identityItem(candidate)
      if (!allEvidence.exists(_.evidenceId == item.evidenceId)) allEvidence += item
    }

    def runSemantic(currentPlan: QueryPlan, researcherId: Option[String]): Unit =
      semanticContext match {
        case None =>
          mark(
            "SemanticContextAgent",
            RuntimeStageStatus.Failed,
            Some("embedding-provider-unavailable")
          )
          reasonCode = "semantic-provider-unavailable"
        case Some(agent) =>
          agent.retrieve(
            request.question,
            currentPlan,
            researcherId,
            Instant.now().plus(config.stageDeadline)
          ) match {
            case Right(result) =>
              allEvidence ++= result.evidence
              result.evidence.headOption.foreach(item => requiredEvidenceIds += item.evidenceId)
              if (result.evidence.isEmpty) {
                requiredConclusionMissing = true
                missingEvidence += ExplicitlyMissingEvidence("semantic-context", "no-semantic-hits")
              }
              result.evidence.foreach(item =>
                EvidenceBuilderAgent.descriptiveFact(item).foreach(answerFacts += _)
              )
              usageRecords += result.tokenUsage
              modelVersions += s"embedding:${result.modelVersion}"
              mark("SemanticContextAgent", RuntimeStageStatus.Succeeded)
            case Left(code) =>
              mark("SemanticContextAgent", RuntimeStageStatus.Failed, Some(code.take(128)))
              reasonCode = "semantic-retrieval-failed"
          }
      }

    def resolveIdentity(
        name: String,
        window: YearWindow
    ): Either[(AnswerDisposition, String, Option[String]), ResolvedCandidate] =
      resolver.resolve(
        name,
        window,
        config.graphRunId,
        Some(config.identityRunId),
        Instant.now().plus(config.stageDeadline)
      ) match {
        case ResolutionResult.Resolved(candidate) =>
          if (
            candidate.candidate.displayName.equalsIgnoreCase(
              name
            ) || candidate.candidate.researcherId == name
          ) Right(candidate)
          else
            Left(
              (AnswerDisposition.ClarificationRequired, "identity-candidate-mismatch", Some(name))
            )
        case ResolutionResult.Ambiguous(candidates) =>
          candidates.foreach(c =>
            val id = c.candidate.researcherId
            if (!resolvedIds.contains(id) && !clarificationCandidateIds.contains(id)) {
              if (clarificationCandidateIds.size < 32) clarificationCandidateIds += id
              else ambiguityCandidatesTruncated = true
            }
          )
          Left((AnswerDisposition.ClarificationRequired, "ambiguous-researcher", Some(name)))
        case ResolutionResult.Unresolved(code) =>
          Left((AnswerDisposition.ClarificationRequired, code, Some(name)))
        case ResolutionResult.Failed(code) => Left((AnswerDisposition.Abstained, code, None))
      }

    var planned: Option[PlannedQuery] = None
    try {
      planner.planDetailed(request.question, Some(modelBudget)) match {
        case Left(failure) =>
          usageRecords += failure.usage
          failure.requestedModelId.foreach(id => modelVersions += s"requested:$id")
          failure.contract.foreach(version =>
            promptVersions += s"${version.promptId}:${version.promptVersion}/${version.schemaId}:${version.schemaVersion}"
          )
          mark("QueryPlannerAgent", RuntimeStageStatus.Failed, Some(failure.code))
          reasonCode = failure.code
        case Right(value) =>
          planned = Some(value)
          val parsed = value.plan
          promptVersions += s"${value.contract.promptId}:${value.contract.promptVersion}/${value.contract.schemaId}:${value.contract.schemaVersion}"
          modelVersions += s"requested:${value.requestedModelId}"
          value.exposedModelId.foreach(id => modelVersions += s"served:$id")
          usageRecords += value.usage
          mark("QueryPlannerAgent", RuntimeStageStatus.Succeeded)
          RuntimeQueryConstraintMerger.merge(parsed, request.constraints, config) match {
            case Left(failure) =>
              // Preserve the proposed plan for audit while preventing any retrieval from it.
              planned = None
              plan = Some(parsed)
              disposition = AnswerDisposition.ClarificationRequired
              clarification = Some(failure.clarification)
              reasonCode = failure.code
              missingEvidence += ExplicitlyMissingEvidence("query-constraints", failure.code)
              mark("ResearcherResolverAgent", RuntimeStageStatus.Skipped, Some(failure.code))
            case Right(merged) =>
              val planWithDefault = if (merged.window.isEmpty && config.defaultWindow.nonEmpty) {
                defaultWindowDisclosure = Some(
                  s"Using configured window ${config.defaultWindow.get.start}-${config.defaultWindow.get.end}."
                )
                merged.copy(window = config.defaultWindow)
              } else merged
              plan = Some(planWithDefault)
              planned = Some(value.copy(plan = planWithDefault))
              reasonCode = "no-supported-evidence"
          }
      }

      planned.foreach { _ =>
        val currentPlan = plan.get
        val retrievalMode = request.constraints.retrievalMode
        retrievalMode.foreach(mode =>
          mark(
            "RetrievalSelection",
            RuntimeStageStatus.Succeeded,
            Some(s"requested=${mode.wireName}")
          )
        )
        if (retrievalMode.contains(RetrievalMode.GraphOnly))
          mark("SemanticContextAgent", RuntimeStageStatus.Skipped, Some("mode-excluded:graph-only"))
        if (retrievalMode.contains(RetrievalMode.S3VectorsOnly)) {
          mark(
            "ResearcherResolverAgent",
            RuntimeStageStatus.Skipped,
            Some("mode-excluded:s3-vectors-only")
          )
          mark(
            "CollaborationMetricsAgent",
            RuntimeStageStatus.Skipped,
            Some("mode-excluded:s3-vectors-only")
          )
          mark("PathFinderAgent", RuntimeStageStatus.Skipped, Some("mode-excluded:s3-vectors-only"))
          mark(
            "CommunityAnalystAgent",
            RuntimeStageStatus.Skipped,
            Some("mode-excluded:s3-vectors-only")
          )
          runSemantic(currentPlan, None)
        } else {
          val graphOps = currentPlan.operations.exists(_ != QueryOperation.SemanticContext)
          val filterOperationMissingValue =
            currentPlan.operations.contains(
              QueryOperation.TopicFilter
            ) && currentPlan.topics.isEmpty ||
              currentPlan.operations.contains(
                QueryOperation.InstitutionFilter
              ) && currentPlan.institutions.isEmpty
          val multiFilter =
            currentPlan.topics.size > 1 || currentPlan.institutions.size > 1 || currentPlan.venues.size > 1 ||
              filterOperationMissingValue
          val namedMetricWithFilter =
            currentPlan.researcherNames.nonEmpty && currentPlan.operations.exists(op =>
              Set(
                QueryOperation.RankResearchers,
                QueryOperation.TeamSize,
                QueryOperation.BridgeRanking,
                QueryOperation.TemporalComparison
              ).contains(op)
            ) && (currentPlan.topics.nonEmpty || currentPlan.institutions.nonEmpty || currentPlan.venues.nonEmpty)
          val shortestNameCountInvalid = currentPlan.operations.contains(
            QueryOperation.ShortestPath
          ) && currentPlan.researcherNames.size != 2
          val componentNameCountInvalid = currentPlan.operations.contains(
            QueryOperation.Component
          ) && currentPlan.researcherNames.size != 1
          val temporalNameCountInvalid = currentPlan.operations.contains(
            QueryOperation.TemporalComparison
          ) && currentPlan.researcherNames.size != 1
          val temporalMetricMissing = currentPlan.operations.contains(
            QueryOperation.TemporalComparison
          ) && currentPlan.requestedMetric.isEmpty
          val teamMetricMissing = currentPlan.operations.contains(QueryOperation.TeamSize) &&
            currentPlan.requestedMetric.isEmpty
          val graphFilterUnsupported = currentPlan.operations.exists(
            Set(
              QueryOperation.DirectCollaborators,
              QueryOperation.ShortestPath,
              QueryOperation.Component,
              QueryOperation.Community
            ).contains
          ) && (currentPlan.topics.nonEmpty || currentPlan.institutions.nonEmpty || currentPlan.venues.nonEmpty)
          val filterWithoutRanking = currentPlan.operations.exists(op =>
            Set(QueryOperation.TopicFilter, QueryOperation.InstitutionFilter).contains(op)
          ) &&
            !currentPlan.operations.exists(op =>
              Set(
                QueryOperation.RankResearchers,
                QueryOperation.TeamSize,
                QueryOperation.BridgeRanking,
                QueryOperation.TemporalComparison
              ).contains(op)
            )
          if (
            multiFilter || graphFilterUnsupported || filterWithoutRanking || namedMetricWithFilter || shortestNameCountInvalid || componentNameCountInvalid || temporalNameCountInvalid || temporalMetricMissing || teamMetricMissing
          ) {
            disposition =
              if (
                shortestNameCountInvalid || componentNameCountInvalid || temporalNameCountInvalid || temporalMetricMissing || teamMetricMissing
              ) AnswerDisposition.ClarificationRequired
              else AnswerDisposition.Abstained
            reasonCode =
              if (multiFilter) "multiple-filters-unsupported"
              else if (graphFilterUnsupported) "filter-not-supported-by-graph-operation"
              else if (namedMetricWithFilter) "named-filtered-metric-read-unsupported"
              else if (shortestNameCountInvalid) "shortest-path-requires-two-researchers"
              else if (componentNameCountInvalid) "component-lookup-requires-one-researcher"
              else if (temporalNameCountInvalid) "temporal-comparison-requires-one-researcher"
              else if (temporalMetricMissing) "temporal-comparison-requires-metric"
              else if (teamMetricMissing) "team-size-definition-required"
              else "filter-requires-ranking-operation"
            if (
              shortestNameCountInvalid || componentNameCountInvalid || temporalNameCountInvalid || temporalMetricMissing || teamMetricMissing
            )
              clarification = Some(
                if (shortestNameCountInvalid)
                  "Please identify exactly two researchers for a path query."
                else if (componentNameCountInvalid)
                  "Please identify one researcher for a component lookup."
                else if (temporalNameCountInvalid)
                  "Please identify one researcher to compare across the two periods."
                else if (teamMetricMissing)
                  "Which team-size measure should I use: maximum or average?"
                else "Which collaboration metric should I compare?"
              )
            missingEvidence += ExplicitlyMissingEvidence("query-constraints", reasonCode)
            mark("ResearcherResolverAgent", RuntimeStageStatus.Skipped, Some(reasonCode))
          } else if (graphOps && currentPlan.window.isEmpty) {
            disposition = AnswerDisposition.ClarificationRequired
            clarification = Some("Which time window should I use?")
            reasonCode = "window-required"
            mark("ResearcherResolverAgent", RuntimeStageStatus.Skipped, Some("window-required"))
          } else {
            val window = currentPlan.window.getOrElse(YearWindow(0, 3000))
            val resultLimit = math.min(currentPlan.graphLimit, config.maxResults)
            val needsNamed = currentPlan.operations.exists(
              Set(
                QueryOperation.DirectCollaborators,
                QueryOperation.ShortestPath,
                QueryOperation.Component,
                QueryOperation.Community
              ).contains
            )
            val minimumNames =
              if (
                currentPlan.operations.contains(QueryOperation.ShortestPath) ||
                currentPlan.operations.contains(
                  QueryOperation.Community
                ) && currentPlan.researcherNames.size >= 2
              ) 2
              else if (needsNamed) 1
              else 0
            if (currentPlan.researcherNames.size < minimumNames) {
              disposition = AnswerDisposition.ClarificationRequired
              clarification = Some(
                if (minimumNames == 2) "Please identify both researchers."
                else "Please identify the researcher."
              )
              reasonCode = "researcher-names-required"
              mark(
                "ResearcherResolverAgent",
                RuntimeStageStatus.Skipped,
                Some("researcher-names-required")
              )
            } else {
              val resolved = currentPlan.researcherNames.map(name => resolveIdentity(name, window))
              val failedResolution = resolved.collectFirst { case Left(problem) => problem }
              failedResolution match {
                case Some((kind, code, requested)) =>
                  disposition = kind
                  clarification =
                    requested.map(name => s"Which researcher named $name did you mean?")
                  reasonCode = code
                  mark(
                    "ResearcherResolverAgent",
                    if (kind == AnswerDisposition.ClarificationRequired) RuntimeStageStatus.Partial
                    else RuntimeStageStatus.Failed,
                    Some(
                      if (ambiguityCandidatesTruncated) "ambiguity-candidates-truncated" else code
                    )
                  )
                case None =>
                  val selected = resolved.collect { case Right(candidate) => candidate }
                  selected.foreach(addIdentity)
                  mark("ResearcherResolverAgent", RuntimeStageStatus.Succeeded)
                  currentPlan.operations.foreach {
                    case op
                        if Set(
                          QueryOperation.RankResearchers,
                          QueryOperation.TeamSize,
                          QueryOperation.BridgeRanking
                        ).contains(op) =>
                      val metric = currentPlan.requestedMetric.getOrElse(
                        if (op == QueryOperation.BridgeRanking) CollaborationMetric.BridgeScore
                        else CollaborationMetric.MaximumTeamSize
                      )
                      if (
                        op == QueryOperation.TeamSize && !Set(
                          CollaborationMetric.MaximumTeamSize,
                          CollaborationMetric.AverageTeamSize
                        ).contains(metric)
                      ) {
                        mark(
                          "CollaborationMetricsAgent",
                          RuntimeStageStatus.Failed,
                          Some("team-size-metric-required")
                        )
                        reasonCode = "team-size-metric-unavailable"
                      } else if (
                        op == QueryOperation.BridgeRanking && metric != CollaborationMetric.BridgeScore
                      ) {
                        mark(
                          "CollaborationMetricsAgent",
                          RuntimeStageStatus.Failed,
                          Some("bridge-metric-required")
                        )
                        reasonCode = "bridge-metric-unavailable"
                      } else if (selected.nonEmpty) {
                        val succeeded = selected
                          .map(candidate =>
                            addMetricFor(candidate.candidate.researcherId, metric, window)
                          )
                          .forall(identity)
                        if (succeeded)
                          selected.foreach(candidate =>
                            metrics.read(
                              candidate.candidate.researcherId,
                              metric,
                              window,
                              config.graphRunId,
                              Instant.now().plus(config.stageDeadline)
                            ) match {
                              case RuntimeReadResult.Found(value, _, true) =>
                                requiredEvidenceIds += EvidenceBuilderAgent
                                  .metricItem(value.metric)
                                  .evidenceId
                              case _ => ()
                            }
                          )
                        mark(
                          "CollaborationMetricsAgent",
                          if (succeeded) RuntimeStageStatus.Succeeded
                          else RuntimeStageStatus.Partial,
                          if (succeeded) None else Some("requested-metric-unavailable")
                        )
                        if (!succeeded) reasonCode = "requested-metric-unavailable"
                      } else {
                        metrics.rank(
                          metric,
                          window,
                          config.graphRunId,
                          resultLimit,
                          currentPlan.topics.headOption,
                          currentPlan.institutions.headOption,
                          currentPlan.venues.headOption,
                          Instant.now().plus(config.stageDeadline)
                        ) match {
                          case RuntimeReadResult.Found(ranking, _, true) =>
                            val validated = ranking.rows.map(row =>
                              resolveIdentity(row.metric.researcherId, window)
                            )
                            if (validated.exists(_.isLeft)) {
                              mark(
                                "CollaborationMetricsAgent",
                                RuntimeStageStatus.Failed,
                                Some("ranked-identity-unresolved")
                              )
                              reasonCode = "ranked-identity-unresolved"
                            } else {
                              validated
                                .collect { case Right(candidate) => candidate }
                                .foreach(addIdentity)
                              ranking.rows.foreach(row =>
                                requiredEvidenceIds += EvidenceBuilderAgent
                                  .metricItem(row.metric)
                                  .evidenceId
                              )
                              ranking.rows.foreach(row =>
                                if (!addMetric(row.metric)) reasonCode = "metric-binding-mismatch"
                              )
                              if (ranking.rows.isEmpty) {
                                requiredConclusionMissing = true
                                missingEvidence += ExplicitlyMissingEvidence(
                                  "ranking",
                                  "complete-empty-ranking"
                                )
                                mark(
                                  "CollaborationMetricsAgent",
                                  RuntimeStageStatus.Succeeded,
                                  Some("complete-empty-ranking")
                                )
                              } else mark("CollaborationMetricsAgent", RuntimeStageStatus.Succeeded)
                              if (reasonCode == "metric-binding-mismatch")
                                mark(
                                  "EvidenceBuilderAgent",
                                  RuntimeStageStatus.Failed,
                                  Some(reasonCode)
                                )
                            }
                          case RuntimeReadResult.Found(_, _, false) =>
                            mark(
                              "CollaborationMetricsAgent",
                              RuntimeStageStatus.Partial,
                              Some("source-incomplete")
                            )
                            reasonCode = "incomplete-ranking"
                          case RuntimeReadResult.Partial(_, code) =>
                            mark(
                              "CollaborationMetricsAgent",
                              RuntimeStageStatus.Partial,
                              Some(code)
                            )
                            reasonCode = "incomplete-ranking"
                          case RuntimeReadResult.Failed(code) =>
                            mark(
                              "CollaborationMetricsAgent",
                              RuntimeStageStatus.Failed,
                              Some(code)
                            );
                            reasonCode = code
                          case RuntimeReadResult.Missing(code) =>
                            mark(
                              "CollaborationMetricsAgent",
                              RuntimeStageStatus.Skipped,
                              Some(code)
                            );
                            reasonCode = code
                          case RuntimeReadResult.NoPath => ()
                        }
                      }
                    case QueryOperation.TemporalComparison =>
                      val metric = currentPlan.requestedMetric.get
                      val first = currentPlan.window.get
                      val second = currentPlan.comparisonWindow.get
                      Vector(first, second).foreach { period =>
                        if (selected.nonEmpty) {
                          val complete = selected
                            .map(candidate =>
                              addMetricFor(candidate.candidate.researcherId, metric, period)
                            )
                            .forall(identity)
                          if (complete)
                            selected.foreach(candidate =>
                              metrics.read(
                                candidate.candidate.researcherId,
                                metric,
                                period,
                                config.graphRunId,
                                Instant.now().plus(config.stageDeadline)
                              ) match {
                                case RuntimeReadResult.Found(value, _, true) =>
                                  requiredEvidenceIds += EvidenceBuilderAgent
                                    .metricItem(value.metric)
                                    .evidenceId
                                case _ => ()
                              }
                            )
                          mark(
                            "CollaborationMetricsAgent",
                            if (complete) RuntimeStageStatus.Succeeded
                            else RuntimeStageStatus.Partial,
                            if (complete) None else Some("temporal-metric-unavailable")
                          )
                          if (!complete) reasonCode = "temporal-metric-unavailable"
                        } else {
                          metrics.rank(
                            metric,
                            period,
                            config.graphRunId,
                            resultLimit,
                            currentPlan.topics.headOption,
                            currentPlan.institutions.headOption,
                            currentPlan.venues.headOption,
                            Instant.now().plus(config.stageDeadline)
                          ) match {
                            case RuntimeReadResult.Found(ranking, _, true) =>
                              val identities = ranking.rows.map(row =>
                                resolveIdentity(row.metric.researcherId, period)
                              )
                              if (identities.exists(_.isLeft)) {
                                reasonCode = "ranked-identity-unresolved"
                                mark(
                                  "ResearcherResolverAgent",
                                  RuntimeStageStatus.Partial,
                                  Some(reasonCode)
                                )
                              } else {
                                identities
                                  .collect { case Right(candidate) => candidate }
                                  .foreach(addIdentity)
                                ranking.rows.foreach(row =>
                                  requiredEvidenceIds += EvidenceBuilderAgent
                                    .metricItem(row.metric)
                                    .evidenceId
                                )
                                if (ranking.rows.exists(row => !addMetric(row.metric)))
                                  reasonCode = "metric-binding-mismatch"
                                if (ranking.rows.isEmpty) {
                                  requiredConclusionMissing = true
                                  missingEvidence += ExplicitlyMissingEvidence(
                                    "temporal-ranking",
                                    "complete-empty-ranking"
                                  )
                                  mark(
                                    "CollaborationMetricsAgent",
                                    RuntimeStageStatus.Succeeded,
                                    Some("complete-empty-ranking")
                                  )
                                } else
                                  mark("CollaborationMetricsAgent", RuntimeStageStatus.Succeeded)
                              }
                            case RuntimeReadResult.Found(_, _, false) =>
                              mark(
                                "CollaborationMetricsAgent",
                                RuntimeStageStatus.Partial,
                                Some("source-incomplete")
                              )
                              reasonCode = "incomplete-temporal-ranking"
                            case RuntimeReadResult.Partial(_, code) =>
                              reasonCode = "incomplete-temporal-ranking";
                              mark(
                                "CollaborationMetricsAgent",
                                RuntimeStageStatus.Partial,
                                Some(code)
                              )
                            case RuntimeReadResult.Failed(code) =>
                              reasonCode = code;
                              mark(
                                "CollaborationMetricsAgent",
                                RuntimeStageStatus.Failed,
                                Some(code)
                              )
                            case RuntimeReadResult.Missing(code) =>
                              reasonCode = code;
                              mark(
                                "CollaborationMetricsAgent",
                                RuntimeStageStatus.Skipped,
                                Some(code)
                              )
                            case RuntimeReadResult.NoPath => ()
                          }
                        }
                      }
                    case QueryOperation.ShortestPath if selected.size >= 2 =>
                      pathFinder.shortestPath(
                        selected.head.candidate.researcherId,
                        selected(1).candidate.researcherId,
                        window,
                        config.graphRunId,
                        math.min(currentPlan.maxPathDepth, config.maxPathDepth),
                        resultLimit,
                        Instant.now().plus(config.stageDeadline)
                      ) match {
                        case RuntimeReadResult.Found(path, _, true) =>
                          val item = EvidenceBuilderAgent.pathItem(path)
                          item.foreach { value =>
                            allEvidence += value; requiredEvidenceIds += value.evidenceId;
                            EvidenceBuilderAgent.pathFact(path, value).foreach(answerFacts += _)
                          }
                          if (item.nonEmpty) mark("PathFinderAgent", RuntimeStageStatus.Succeeded)
                          else {
                            mark(
                              "PathFinderAgent",
                              RuntimeStageStatus.Partial,
                              Some("path-evidence-incomplete")
                            )
                            requiredConclusionMissing = true
                            missingEvidence += ExplicitlyMissingEvidence(
                              "path",
                              "supporting-publication-years-or-provenance-missing"
                            )
                          }
                        case RuntimeReadResult.Found(path, _, false) =>
                          EvidenceBuilderAgent.pathItem(path).foreach(allEvidence += _)
                          mark(
                            "PathFinderAgent",
                            RuntimeStageStatus.Partial,
                            Some("source-incomplete")
                          )
                          missingEvidence += ExplicitlyMissingEvidence("path", "source-incomplete")
                          requiredConclusionMissing = true
                        case RuntimeReadResult.NoPath =>
                          mark(
                            "PathFinderAgent",
                            RuntimeStageStatus.Succeeded,
                            Some("complete-no-path")
                          )
                          requiredConclusionMissing = true
                          missingEvidence += ExplicitlyMissingEvidence("path", "complete-no-path")
                          reasonCode = "no-path"
                        case RuntimeReadResult.Partial(_, code) =>
                          mark("PathFinderAgent", RuntimeStageStatus.Partial, Some(code));
                          reasonCode = "path-search-incomplete"
                        case RuntimeReadResult.Failed(code) =>
                          mark("PathFinderAgent", RuntimeStageStatus.Failed, Some(code));
                          reasonCode = code
                        case RuntimeReadResult.Missing(code) =>
                          mark("PathFinderAgent", RuntimeStageStatus.Skipped, Some(code));
                          reasonCode = code
                      }
                    case QueryOperation.DirectCollaborators if selected.nonEmpty =>
                      pathFinder.directCollaborators(
                        selected.head.candidate.researcherId,
                        window,
                        config.graphRunId,
                        resultLimit,
                        Instant.now().plus(config.stageDeadline)
                      ) match {
                        case RuntimeReadResult.Found(neighbors, _, true) =>
                          val targetIds =
                            if (selected.size >= 2)
                              selected.drop(1).map(_.candidate.researcherId).toSet
                            else Set.empty[String]
                          val requestedHops =
                            if (targetIds.nonEmpty)
                              neighbors.hops.filter(hop => targetIds.contains(hop.toResearcherId))
                            else neighbors.hops
                          val evidenceCountBefore = requiredEvidenceIds.size
                          requestedHops.foreach { hop =>
                            resolveIdentity(hop.toResearcherId, window) match {
                              case Right(candidate) =>
                                addIdentity(candidate)
                                val path = RetrievedPath(
                                  PathSearch(
                                    Vector(hop.fromResearcherId, hop.toResearcherId),
                                    Vector(hop),
                                    PathSearchStatus.GloballyShortest,
                                    0,
                                    None,
                                    Some(neighbors.provenance)
                                  ),
                                  window,
                                  config.graphRunId,
                                  Some(neighbors.provenance)
                                )
                                EvidenceBuilderAgent.pathItem(path).foreach { item =>
                                  allEvidence += item; requiredEvidenceIds += item.evidenceId;
                                  EvidenceBuilderAgent
                                    .pathFact(path, item)
                                    .foreach(answerFacts += _)
                                }
                              case _ =>
                                reasonCode = "neighbor-identity-unresolved";
                                requiredConclusionMissing = true
                            }
                          }
                          if (
                            requestedHops.isEmpty || requiredEvidenceIds.size - evidenceCountBefore != requestedHops.size
                          ) {
                            requiredConclusionMissing = true
                            missingEvidence += ExplicitlyMissingEvidence(
                              "direct-collaborators",
                              if (requestedHops.isEmpty) "no-matching-direct-edge"
                              else "one-or-more-edges-lacked-complete-support"
                            )
                            mark(
                              "PathFinderAgent",
                              RuntimeStageStatus.Partial,
                              Some("direct-collaborator-evidence-incomplete")
                            )
                          } else mark("PathFinderAgent", RuntimeStageStatus.Succeeded)
                        case RuntimeReadResult.Found(_, _, false) =>
                          mark(
                            "PathFinderAgent",
                            RuntimeStageStatus.Partial,
                            Some("source-incomplete")
                          )
                          missingEvidence += ExplicitlyMissingEvidence(
                            "direct-collaborators",
                            "source-incomplete"
                          )
                          requiredConclusionMissing = true
                        case RuntimeReadResult.Partial(_, code) =>
                          mark("PathFinderAgent", RuntimeStageStatus.Partial, Some(code));
                          reasonCode = "neighbors-incomplete"
                        case RuntimeReadResult.Failed(code) =>
                          mark("PathFinderAgent", RuntimeStageStatus.Failed, Some(code));
                          reasonCode = code
                        case RuntimeReadResult.Missing(code) =>
                          mark("PathFinderAgent", RuntimeStageStatus.Skipped, Some(code));
                          reasonCode = code
                        case RuntimeReadResult.NoPath => ()
                      }
                    case operation @ (QueryOperation.Community | QueryOperation.Component)
                        if selected.nonEmpty =>
                      val targets =
                        if (operation == QueryOperation.Community && selected.size >= 2) selected
                        else selected.take(1)
                      targets.foreach { target =>
                        communityAnalyst.read(
                          target.candidate.researcherId,
                          window,
                          config.graphRunId,
                          resultLimit,
                          Instant.now().plus(config.stageDeadline)
                        ) match {
                          case RuntimeReadResult.Found(value, provenance, true) =>
                            val item = EvidenceBuilderAgent.communityItem(
                              value,
                              window,
                              config.graphRunId,
                              provenance
                            )
                            allEvidence += item
                            val communityFact =
                              if (operation == QueryOperation.Component)
                                EvidenceBuilderAgent.componentFact(
                                  value,
                                  item,
                                  window,
                                  config.graphRunId
                                )
                              else
                                EvidenceBuilderAgent.communityFact(
                                  value,
                                  item,
                                  window,
                                  config.graphRunId
                                )
                            communityFact.foreach(answerFacts += _)
                            if (communityFact.nonEmpty) requiredEvidenceIds += item.evidenceId
                            else {
                              requiredConclusionMissing = true
                              missingEvidence += ExplicitlyMissingEvidence(
                                "community",
                                "membership-or-component-id-missing"
                              )
                            }
                            if (operation == QueryOperation.Component) {
                              val componentAvailable = addMetricFor(
                                target.candidate.researcherId,
                                CollaborationMetric.ComponentSize,
                                window
                              )
                              if (componentAvailable)
                                metrics.read(
                                  target.candidate.researcherId,
                                  CollaborationMetric.ComponentSize,
                                  window,
                                  config.graphRunId,
                                  Instant.now().plus(config.stageDeadline)
                                ) match {
                                  case RuntimeReadResult.Found(metric, _, true) =>
                                    requiredEvidenceIds += EvidenceBuilderAgent
                                      .metricItem(metric.metric)
                                      .evidenceId
                                  case _ => ()
                                }
                              if (componentAvailable)
                                mark("CollaborationMetricsAgent", RuntimeStageStatus.Succeeded)
                              if (!componentAvailable) {
                                requiredConclusionMissing = true
                                mark(
                                  "CollaborationMetricsAgent",
                                  RuntimeStageStatus.Partial,
                                  Some("component-size-unavailable")
                                )
                              }
                            }
                            mark("CommunityAnalystAgent", RuntimeStageStatus.Succeeded)
                          case RuntimeReadResult.Found(value, provenance, false) =>
                            allEvidence += EvidenceBuilderAgent.communityItem(
                              value,
                              window,
                              config.graphRunId,
                              provenance
                            )
                            mark(
                              "CommunityAnalystAgent",
                              RuntimeStageStatus.Partial,
                              Some("community-read-incomplete")
                            );
                            reasonCode = "community-read-incomplete"
                          case RuntimeReadResult.Partial(_, code) =>
                            mark("CommunityAnalystAgent", RuntimeStageStatus.Partial, Some(code));
                            reasonCode = code
                          case RuntimeReadResult.Failed(code) =>
                            mark("CommunityAnalystAgent", RuntimeStageStatus.Failed, Some(code));
                            reasonCode = code
                          case RuntimeReadResult.Missing(code) =>
                            mark("CommunityAnalystAgent", RuntimeStageStatus.Skipped, Some(code));
                            reasonCode = code
                          case RuntimeReadResult.NoPath => ()
                        }
                      }
                    case QueryOperation.SemanticContext
                        if retrievalMode.contains(RetrievalMode.GraphOnly) =>
                      ()
                    case QueryOperation.SemanticContext =>
                      runSemantic(currentPlan, selected.headOption.map(_.candidate.researcherId))
                    case QueryOperation.TopicFilter | QueryOperation.InstitutionFilter => ()
                    case QueryOperation.Community if selected.size >= 2                => ()
                    case _                                                             => ()
                  }
                  val incompleteRetrieval = requiredConclusionMissing || stages.exists(stage =>
                    Set(
                      RuntimeStageStatus.Failed,
                      RuntimeStageStatus.Partial,
                      RuntimeStageStatus.Skipped
                    ).contains(stage.status)
                  )
                  if (
                    !incompleteRetrieval && reasonCode != "metric-binding-mismatch" && answerFacts.nonEmpty
                  ) {
                    val bundleId = "evidence-bundle:rag:" + Hashing.sha256(
                      request.queryId + ":" + config.graphRunId
                    )
                    val groupedEvidence = allEvidence.toVector.groupBy(_.evidenceId)
                    val conflictingIds = groupedEvidence.values.exists(_.distinct.size != 1)
                    if (conflictingIds) {
                      mark(
                        "EvidenceBuilderAgent",
                        RuntimeStageStatus.Failed,
                        Some("conflicting-evidence-id")
                      )
                      reasonCode = "conflicting-evidence-id"
                    }
                    val uniqueEvidence = groupedEvidence.toVector.sortBy(_._1).map(_._2.head)
                    val built =
                      if (conflictingIds) EvidenceBuildResult(None, missingEvidence.toVector)
                      else
                        EvidenceBuilderAgent.build(
                          bundleId,
                          config.graphRunId,
                          Some("rag-evidence-v1"),
                          modelVersions
                            .find(_.startsWith("embedding:"))
                            .orElse(
                              planned.map(p => p.exposedModelId.getOrElse(p.requestedModelId))
                            ),
                          config.auditProvenance,
                          uniqueEvidence,
                          missingEvidence.toVector,
                          EvidenceBuilderAgent
                            .Bounds(config.maxEvidenceItems, config.maxEvidenceBytes)
                        )
                    bundle = built.bundle
                    bundle.foreach { evidenceBundle =>
                      mark("EvidenceBuilderAgent", RuntimeStageStatus.Succeeded)
                      synthesis.synthesize(
                        request.question,
                        evidenceBundle,
                        answerFacts.toVector,
                        Some(modelBudget)
                      ) match {
                        case Left(failure) =>
                          usageRecords += failure.usage
                          modelVersions += s"requested:${failure.requestedModelId}"
                          failure.modelId.foreach(id => modelVersions += s"served:$id")
                          mark(
                            "AnswerSynthesisAgent",
                            RuntimeStageStatus.Failed,
                            Some(failure.code)
                          )
                          reasonCode = failure.code
                        case Right(result) =>
                          usageRecords += result.usage
                          modelVersions += s"requested:${result.requestedModelId}"
                          result.modelId.foreach(id => modelVersions += s"served:$id")
                          promptVersions += s"${result.promptVersion}/${result.schemaVersion}"
                          val selectedIds = result.claims.flatMap(_.evidenceIds).toSet
                          val selectionCoversRequest = requiredEvidenceIds.subsetOf(selectedIds)
                          if (selectionCoversRequest)
                            mark("AnswerSynthesisAgent", RuntimeStageStatus.Succeeded)
                          else {
                            mark(
                              "AnswerSynthesisAgent",
                              RuntimeStageStatus.Partial,
                              Some("required-evidence-omitted")
                            )
                            reasonCode = "required-evidence-omitted"
                          }
                          val checked =
                            if (selectionCoversRequest)
                              result.claims.map(claim =>
                                claim.copy(verificationStatus = verifyClaim(claim, evidenceBundle))
                              )
                            else Vector.empty
                          val verified =
                            checked.filter(_.verificationStatus == VerificationStatus.Verified)
                          val verifiedEvidenceIds = verified.flatMap(_.evidenceIds).toSet
                          val verifiedCoversRequest =
                            requiredEvidenceIds.subsetOf(verifiedEvidenceIds)
                          val allVerified = verified.size == checked.size && checked.nonEmpty
                          verificationStatus = Some(
                            if (allVerified) VerificationStatus.Verified
                            else if (verified.nonEmpty) VerificationStatus.PartiallySupported
                            else VerificationStatus.Unsupported
                          )
                          mark(
                            "ClaimVerificationAgent",
                            if (allVerified) RuntimeStageStatus.Succeeded
                            else RuntimeStageStatus.Partial,
                            if (allVerified) None else Some("unsupported-claims-removed")
                          )
                          if (verified.nonEmpty && verifiedCoversRequest) {
                            val summaryPrefix = defaultWindowDisclosure.map(_ + " ").getOrElse("")
                            finalResponse = Some(
                              AnswerResponse(
                                request.queryId,
                                summaryPrefix + verified.map(_.text).mkString(" "),
                                verified,
                                Vector.empty,
                                evidenceBundle.bundleId,
                                config.auditProvenance
                              )
                            )
                            disposition = AnswerDisposition.Answered
                            reasonCode = "supported"
                          } else if (verified.nonEmpty) reasonCode = "required-claims-unverified"
                          else reasonCode = "insufficient-verified-evidence"
                      }
                    }
                  } else if (allEvidence.nonEmpty) {
                    val bundleId = "evidence-bundle:rag:" + Hashing.sha256(
                      request.queryId + ":" + config.graphRunId
                    )
                    val groupedEvidence = allEvidence.toVector.groupBy(_.evidenceId)
                    val conflictingIds = groupedEvidence.values.exists(_.distinct.size != 1)
                    val uniqueEvidence = groupedEvidence.toVector.sortBy(_._1).map(_._2.head)
                    val built =
                      if (conflictingIds) EvidenceBuildResult(None, missingEvidence.toVector)
                      else
                        EvidenceBuilderAgent.build(
                          bundleId,
                          config.graphRunId,
                          Some("rag-evidence-v1"),
                          modelVersions
                            .find(_.startsWith("embedding:"))
                            .orElse(
                              planned.map(p => p.exposedModelId.getOrElse(p.requestedModelId))
                            ),
                          config.auditProvenance,
                          uniqueEvidence,
                          missingEvidence.toVector,
                          EvidenceBuilderAgent
                            .Bounds(config.maxEvidenceItems, config.maxEvidenceBytes)
                        )
                    bundle = built.bundle
                    if (bundle.nonEmpty) mark("EvidenceBuilderAgent", RuntimeStageStatus.Succeeded)
                    else
                      mark(
                        "EvidenceBuilderAgent",
                        RuntimeStageStatus.Failed,
                        Some("partial-bundle-build-failed")
                      )
                    mark(
                      "AnswerSynthesisAgent",
                      RuntimeStageStatus.Skipped,
                      Some("requested-conclusion-incomplete")
                    )
                    mark(
                      "ClaimVerificationAgent",
                      RuntimeStageStatus.Skipped,
                      Some("no-answer-claims")
                    )
                  } else if (answerFacts.isEmpty) {
                    mark(
                      "EvidenceBuilderAgent",
                      RuntimeStageStatus.Skipped,
                      Some("no-typed-factual-evidence")
                    )
                    mark(
                      "AnswerSynthesisAgent",
                      RuntimeStageStatus.Skipped,
                      Some("no-supported-facts")
                    )
                    mark("ClaimVerificationAgent", RuntimeStageStatus.Skipped, Some("no-claims"))
                  }
              }
            }
          }
        }
      }
    } catch {
      case NonFatal(_) =>
        mark("RuntimeWorkflow", RuntimeStageStatus.Failed, Some("stage-failure"))
        if (reasonCode == "runtime-failure") reasonCode = "stage-failure"
    }

    if (finalResponse.nonEmpty) {
      disposition = AnswerDisposition.Answered
      reasonCode = "supported"
    }
    val outcome = finalResponse match {
      case Some(response) => AnswerOutcome(AnswerDisposition.Answered, Some(response), None, None)
      case None if disposition == AnswerDisposition.ClarificationRequired =>
        AnswerOutcome(
          AnswerDisposition.ClarificationRequired,
          None,
          clarification.orElse(Some("Please clarify your request.")),
          Some(reasonCode)
        )
      case None => AnswerOutcome(AnswerDisposition.Abstained, None, None, Some(reasonCode))
    }
    val responseHash = Hashing.sha256(write(outcome))
    val elapsedMillis = math.max(0L, (System.nanoTime() - started) / 1000000L)
    val aggregatedUsage = aggregateUsage(usageRecords.toVector)
    val record = RuntimeAuditRecord(
      request.requestId,
      request.traceId,
      request.queryId,
      plan,
      resolvedIds.toVector.distinct,
      allEvidence.map(_.evidenceId).toVector.distinct,
      bindings.toVector.distinct,
      Some(config.graphRunId),
      promptVersions.toVector.distinct,
      modelVersions.toVector.distinct,
      aggregatedUsage,
      elapsedMillis,
      stages.toVector,
      verificationStatus,
      Some(responseHash),
      disposition,
      config.auditProvenance,
      clarificationCandidateResearcherIds = clarificationCandidateIds.toVector.distinct
    )
    val requiredStages = Vector(
      "QueryPlannerAgent",
      "ResearcherResolverAgent",
      "CollaborationMetricsAgent",
      "PathFinderAgent",
      "CommunityAnalystAgent",
      "SemanticContextAgent",
      "EvidenceBuilderAgent",
      "AnswerSynthesisAgent",
      "ClaimVerificationAgent"
    )
    requiredStages
      .filterNot(name => stages.exists(_.stage == name))
      .foreach(name => mark(name, RuntimeStageStatus.Skipped, Some("not-required-or-not-reached")))
    val completedRecord = record.copy(stageOutcomes = stages.toVector)
    try
      RuntimeDependencyWait.either(Instant.now().plus(config.stageDeadline), write = true) {
        audit.append(completedRecord)
      } match {
        case Left(failure) =>
          RuntimeWorkflowResult(None, None, Some(failure.code), stages.toVector, bundle)
        case Right(receipt) =>
          RuntimeDependencyWait.either(
            Instant.now().plus(config.stageDeadline),
            write = false
          ) { audit.read(receipt) } match {
            case Right(readBack) if readBack == completedRecord =>
              RuntimeWorkflowResult(Some(outcome), Some(receipt), None, stages.toVector, bundle)
            case Right(_) =>
              RuntimeWorkflowResult(
                None,
                Some(receipt),
                Some("audit-readback-mismatch"),
                stages.toVector,
                bundle
              )
            case Left(failure) =>
              RuntimeWorkflowResult(
                None,
                Some(receipt),
                Some(failure.code),
                stages.toVector,
                bundle
              )
          }
      }
    catch {
      case NonFatal(_) =>
        RuntimeWorkflowResult(None, None, Some("audit-persistence-failed"), stages.toVector, bundle)
    }
  }

  private def aggregateUsage(
      records: Vector[Option[RuntimeTokenUsage]]
  ): Option[RuntimeTokenUsage] = {
    if (records.isEmpty || records.exists(_.isEmpty)) None
    else {
      val all = records.flatten
      def sum(values: Vector[Option[Long]]): Option[Long] =
        if (values.exists(_.isEmpty)) None
        else Some(values.flatten.foldLeft(0L)((total, value) => Math.addExact(total, value)))
      Some(RuntimeTokenUsage(sum(all.map(_.inputTokens)), sum(all.map(_.outputTokens))))
    }
  }
}
