package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.nio.file.{Files, LinkOption, Path}
import java.time.{Clock, Duration, Instant}
import ujson.*

/** Explicit, deterministic protocol fixture for local API wiring. This does not implement or
  * measure natural-language generation quality.
  */
object LocalFixtureComposition {
  private val ProtocolModelId = "synthetic-fixture-protocol-v1"

  private final class FixtureProtocolProvider extends RuntimeModelProvider {
    override def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse = {
      val result = request.contract.promptId match {
        case "query-planner" =>
          val question = request.untrustedUserText
            .toLowerCase(java.util.Locale.ROOT)
            .trim
            .replaceAll("\\s+", " ")
            .stripSuffix(".")
          val boundedIntent = question == "rank researchers by publication count from 1840 to 1850"
          if (boundedIntent)
            Obj(
              "operations" -> Arr("RankResearchers"),
              "researcherNames" -> Arr(),
              "window" -> Obj("start" -> 1840, "end" -> 1850),
              "comparisonWindow" -> Null,
              "topics" -> Arr(),
              "institutions" -> Arr(),
              "requestedMetric" -> "PublicationCount",
              "venues" -> Arr(),
              "maxPathDepth" -> 4
            )
          else Obj("unsupportedFixtureQuestion" -> true)
        case "answer-synthesis" =>
          val input = ujson.read(request.untrustedUserText)
          val ids = input.obj.get("facts").toVector.flatMap(_.arr).flatMap { fact =>
            fact.obj.get("evidenceId").collect { case Str(id) => Str(id) }
          }
          Obj("selectedEvidenceIds" -> Arr.from(ids), "style" -> "concise")
        case _ => Obj("unsupportedFixtureStage" -> true)
      }
      RuntimeModelResponse(result.render(), Some(ProtocolModelId), None)
    }
  }

  final case class Composition(
      workflow: RuntimeCollaborationWorkflow,
      audit: LocalRuntimeAuditStore,
      state: LocalServiceStateStore,
      fixture: Phase10SyntheticReadFixture
  )

  def create(dataDirectory: Path, role: String = "all"): Composition = {
    if (Set("all", "query", "jobs", "evidence", "explain").contains(role))
      Files.createDirectories(dataDirectory.resolve("state"))
    if (Set("all", "query").contains(role))
      Files.createDirectories(dataDirectory.resolve("audit"))
    val fixture = new Phase10SyntheticReadFixture
    val audit = new LocalRuntimeAuditStore(dataDirectory.resolve("audit"))
    val state = new LocalServiceStateStore(dataDirectory.resolve("state"))
    val protocol = new FixtureProtocolProvider
    val provenance = Provenance(
      SourceType.ScholarChain,
      "synthetic-phase10-fixture",
      "local-runtime-composition",
      "synthetic-v1",
      None,
      Schema.Current,
      fixture.runId,
      "local-fixture-composition",
      "synthetic-only",
      Vector.empty,
      Instant.now(Clock.systemUTC()).toString
    )
    val stageBudget = RuntimeCallBudget(
      maxAttempts = 1,
      deadline = Duration.ofSeconds(2),
      maxInputUtf8Bytes = 16 * 1024,
      maxOutputUtf8Bytes = 16 * 1024,
      maxOutputTokens = 256,
      maxReportedTokens = 1024
    )
    val planner = new QueryPlannerAgent(
      new BoundedJsonModelStage(protocol, ProtocolModelId, stageBudget),
      provenance,
      QueryPlanLimits(graphLimit = 20, vectorLimit = 20, maxPathDepth = 4)
    )
    val synthesis = new AnswerSynthesisAgent(
      new BoundedJsonModelStage(protocol, ProtocolModelId, stageBudget),
      provenance
    )
    val workflow = new RuntimeCollaborationWorkflow(
      RuntimeWorkflowConfig(
        graphRunId = fixture.runId,
        identityRunId = fixture.runId,
        maxResults = 10,
        maxExpandedNodes = 32,
        maxPathDepth = 4,
        stageDeadline = Duration.ofSeconds(3),
        defaultWindow = Some(fixture.window),
        auditProvenance = provenance
      ),
      planner,
      new ResearcherResolverAgent(fixture, maxCandidates = 8),
      new CollaborationMetricsAgent(fixture),
      new PathFinderAgent(fixture, maxExpanded = 32),
      new CommunityAnalystAgent(fixture),
      None,
      synthesis,
      audit
    )
    Composition(workflow, audit, state, fixture)
  }

  /** Role-specific readiness inspects required local dependencies without creating or probing
    * files.
    */
  def ready(
      role: String,
      dataDirectory: Path,
      state: LocalServiceStateStore,
      audit: LocalRuntimeAuditStore
  ): Boolean = try {
    def auditWritable: Boolean = {
      val path = dataDirectory.resolve("audit")
      Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) && Files.isReadable(path) && Files
        .isWritable(path)
    }
    def stateReady(forWrites: Boolean): Boolean = state.readiness(forWrites).toOption.contains(true)
    def auditReady(forWrites: Boolean): Boolean = audit.readiness(forWrites).toOption.contains(true)

    role match {
      case "all" | "query" =>
        auditWritable && auditReady(forWrites = true) && stateReady(forWrites = true)
      case "jobs" | "evidence" | "explain" => stateReady(forWrites = false)
      case "graph"                         => true
      case _                               => false
    }
  } catch { case _: SecurityException => false }
}
