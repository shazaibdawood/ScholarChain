package edu.uic.scholarchain.services

import com.typesafe.config.ConfigFactory
import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.{Clock, Duration, Instant, ZoneId}
import java.util.Base64
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.util.control.NonFatal
import ujson.*

class ServiceFoundationSuite extends munit.FunSuite {
  // MUnit 1.1.1 exposes only a suite-wide timeout. Bound: 25s setup observation +
  // 30s synchronous app deadline + 10s deadline settlement + one 10s state/query readback +
  // 2s app close + 3s configured MUnit margin. Setup is checked after return, not preempted;
  // the SBT stage supervisor is the strict 1800s focused / 3600s full-invocation cap.
  override val munitTimeout = 80.seconds
  private val foundationSetupObservationBudgetMillis = 25000L
  private val validRequest =
    """{"question":"rank researchers by publication count","constraints":{"yearFrom":1840,"yearTo":1850,"topics":[],"institutions":[],"venues":[]},"analysis":{"rankingMetric":"PUBLICATION_COUNT","includeTeamSize":false,"includeBridgeMetrics":false,"includeCommunities":false,"includePaths":false},"retrieval":{"graphLimit":20,"vectorLimit":20,"maxPathDepth":4},"output":{"includeEvidence":true,"includeScores":false,"includeUncertainty":true},"mode":"synchronous"}"""

  test("representative query maps into typed workflow constraints") {
    val decoded =
      ApiContract.decodeQuery(validRequest.getBytes(java.nio.charset.StandardCharsets.UTF_8), 65536)
    assert(decoded.isRight)
    val query = decoded.toOption.get
    assertEquals(query.constraints.window.map(w => (w.start, w.end)), Some((1840, 1850)))
    assertEquals(
      query.constraints.requestedMetric,
      Some(edu.uic.scholarchain.core.CollaborationMetric.PublicationCount)
    )
    assertEquals(query.constraints.graphLimit, Some(20))
    assertEquals(query.constraints.forbiddenOperations.size, 4)
    assert(query.includeEvidence)
    assert(!query.includeScores)
  }

  test("retrieval mode decodes exactly and preserves omitted defaults and positive bounds") {
    val defaultQuery = ApiContract
      .decodeQuery(validRequest.getBytes(StandardCharsets.UTF_8), 65536)
      .toOption
      .get
    assertEquals(defaultQuery.constraints.retrievalMode, None)
    assertEquals(defaultQuery.constraints.graphLimit, Some(20))
    assert(!upickle.default.write(defaultQuery.constraints).contains("retrievalMode"))

    val supported = Vector(
      "graph-only" -> RetrievalMode.GraphOnly,
      "s3-vectors-only" -> RetrievalMode.S3VectorsOnly,
      "fused" -> RetrievalMode.Fused
    )
    val queries = supported.map { case (wire, mode) =>
      val body = validRequest.replace(
        "\"graphLimit\":20",
        s"\"graphLimit\":20,\"mode\":\"$wire\""
      )
      val query =
        ApiContract.decodeQuery(body.getBytes(StandardCharsets.UTF_8), 65536).toOption.get
      assertEquals(query.constraints.retrievalMode, Some(mode))
      assertEquals(query.constraints.vectorLimit, Some(20))
      assertEquals(query.constraints.maxPathDepth, Some(4))
      query
    }
    val identities = (defaultQuery +: queries).map(QueryRequestIdentity.digest)
    assertEquals(identities.distinct.size, identities.size)

    val unsupported = validRequest.replace(
      "\"graphLimit\":20",
      "\"graphLimit\":20,\"mode\":\"graph\""
    )
    val wrongType = validRequest.replace("\"graphLimit\":20", "\"graphLimit\":20,\"mode\":false")
    val invalidBound = validRequest.replace(
      "\"graphLimit\":20",
      "\"graphLimit\":0,\"mode\":\"graph-only\""
    )
    assertEquals(
      ApiContract.decodeQuery(unsupported.getBytes("UTF-8"), 65536).left.toOption.map(_.code),
      Some("INVALID_RETRIEVAL_MODE")
    )
    assertEquals(
      ApiContract.decodeQuery(wrongType.getBytes("UTF-8"), 65536).left.toOption.map(_.code),
      Some("INVALID_RETRIEVAL_MODE")
    )
    assertEquals(
      ApiContract.decodeQuery(invalidBound.getBytes("UTF-8"), 65536).left.toOption.map(_.code),
      Some("INVALID_QUERY")
    )
  }

  test("retrieval stage projection preserves only RAG backend outcomes for explicit mode") {
    val outcomes = Vector(
      RuntimeStageOutcome(
        "RetrievalSelection",
        RuntimeStageStatus.Succeeded,
        Some("requested=fused")
      ),
      RuntimeStageOutcome(
        "SemanticContextAgent",
        RuntimeStageStatus.Failed,
        Some("semantic-timeout")
      ),
      RuntimeStageOutcome(
        "PathFinderAgent",
        RuntimeStageStatus.Skipped,
        Some("mode-excluded:s3-vectors-only")
      ),
      RuntimeStageOutcome("CommunityAnalystAgent", RuntimeStageStatus.Succeeded),
      RuntimeStageOutcome("AnswerSynthesisAgent", RuntimeStageStatus.Succeeded)
    )
    val projected = RetrievalStageProjection
      .actualRetrievalStages(outcomes, Some(RetrievalMode.Fused))
      .get
    assertEquals(
      projected.arr.toVector,
      outcomes.slice(1, 4).map(upickle.default.writeJs)
    )
    assertEquals(
      RetrievalStageProjection.actualRetrievalStages(outcomes, None),
      None
    )
    assertEquals(
      RetrievalStageProjection.actualRetrievalStages(
        Vector(outcomes.head, outcomes.last),
        Some(RetrievalMode.Fused)
      ),
      None
    )
  }

  test("graph cursor expiry is an exact JSON number in a signed round trip") {
    val instant = Instant.parse("2026-11-17T12:00:00Z")
    val clock = new MutableClock(instant)
    val key = "phase10-cursor-signing-secret-012345".getBytes(StandardCharsets.UTF_8)
    val cursor = new GraphCursor(key, clock)
    val request = GraphQuery(
      YearWindow(1840, 1850),
      limit = 1,
      offset = 1,
      direction = "both",
      depth = 1,
      edgeTypes = Vector("COAUTHORED_WITH")
    )
    val expiry = instant.plusSeconds(300)
    val token = cursor.encode("phase10-caller", "researcher:ada", "run-phase10", request, expiry)
    val payloadPart = token.takeWhile(_ != '.')
    val payload = ujson.read(
      new String(Base64.getUrlDecoder.decode(payloadPart), StandardCharsets.UTF_8)
    )
    assert(payload("expiresAt").isInstanceOf[Num])
    assertEquals(payload("expiresAt").num.toLong, expiry.getEpochSecond)
    assertEquals(
      cursor.decode(
        token,
        "phase10-caller",
        "researcher:ada",
        "run-phase10",
        request.copy(offset = 0)
      ),
      Right(request)
    )
  }

  test("strict JSON preflight rejects duplicate keys, excessive nesting, and unknown fields") {
    val duplicate = validRequest.replace(
      "\"question\":\"rank researchers by publication count\"",
      "\"question\":\"rank researchers by publication count\",\"question\":\"second\""
    )
    assertEquals(
      ApiContract.decodeQuery(duplicate.getBytes("UTF-8"), 65536).left.toOption.map(_.code),
      Some("DUPLICATE_JSON_KEY")
    )
    val deep = "[" * 20 + "null" + "]" * 20
    assertEquals(
      ApiContract.decodeQuery(deep.getBytes("UTF-8"), 65536).left.toOption.map(_.code),
      Some("JSON_TOO_DEEP")
    )
    val unknown = validRequest.replace("\"question\":", "\"ignored\":0,\"question\":")
    assertEquals(
      ApiContract.decodeQuery(unknown.getBytes("UTF-8"), 65536).left.toOption.map(_.code),
      Some("UNKNOWN_FIELD")
    )
  }

  test("configuration rejects non-loopback binds and unknown settings") {
    val remote = ConfigFactory.parseString("scholarchain.service.bindHost = \"0.0.0.0\"")
    assert(ServiceConfig.load(remote).isLeft)
    val unknown = ConfigFactory.parseString("scholarchain.service.unreviewedSetting = 1")
    assert(ServiceConfig.load(unknown).isLeft)
    assert(ServiceConfig.isLoopback("127.0.0.1"))
    assert(!ServiceConfig.isLoopback("192.0.2.10"))
    val validLink = ConfigFactory.parseString(
      "scholarchain.service.evidenceBaseUrl = \"http://127.0.0.1:18083\""
    )
    assert(ServiceConfig.load(validLink).isRight)
    Vector(
      "http://user@127.0.0.1:18083",
      "http://127.0.0.1:18083/path",
      "http://localhost:18083",
      "http://192.0.2.1:18083",
      "https://127.0.0.1:18083",
      "http://127.0.0.1:18083?token=x"
    ).foreach { base =>
      val invalid = ConfigFactory.parseString(
        s"scholarchain.service.evidenceBaseUrl = \"$base\""
      )
      assert(ServiceConfig.load(invalid).isLeft)
    }
    val defaults = ServiceConfig.load().toOption.get
    assert(!new ServiceLinkBases("query", defaults).ready)
    assert(new ServiceLinkBases("query", defaults).missingLinksFor("POST", "/v1/query"))
    assert(ServiceLinkBases.sameProcess.ready)
    val jobsLinks = new ServiceLinkBases(
      "jobs",
      defaults.copy(
        evidenceBaseUrl = "http://127.0.0.1:18083",
        explainBaseUrl = "http://127.0.0.1:18084"
      )
    )
    assert(jobsLinks.ready)
  }

  test("bearer authentication is injected, caller scoped, and fail closed") {
    val token = "t" * 40
    val auth = LocalBearerAuthenticator.fromToken(token, "alice", Set("query:read")).toOption.get
    assertEquals(auth.authenticate(Some(s"Bearer $token")).toOption.get.principalId, "alice")
    assert(auth.authenticate(Some(s"Bearer ${token}x")).isLeft)
    assert(auth.authenticate(None).isLeft)
    assert(!auth.authenticate(Some(s"Bearer $token")).toOption.get.permits("query:write"))
    assert(UnconfiguredAuthenticator.authenticate(Some(s"Bearer $token")).isLeft)
    assert(LocalBearerAuthenticator.fromToken("x" * 4090, "alice", Set("query:read")).isLeft)
    assert(LocalBearerAuthenticator.fromToken("x" * 32 + "\r\n", "alice", Set("query:read")).isLeft)
  }

  test("published query example executes through the real synthetic workflow and audited state") {
    val testStartedNanos = System.nanoTime()
    var currentPhase = "fixture-setup"
    var currentPhaseStartedNanos = testStartedNanos
    def markPhase(name: String): Long = {
      val now = System.nanoTime()
      currentPhase = name
      currentPhaseStartedNanos = now
      val totalElapsedMs = TimeUnit.NANOSECONDS.toMillis(now - testStartedNanos)
      try println(s"foundation-example-phase=$name elapsedMs=$totalElapsedMs")
      catch { case NonFatal(_) => () }
      now
    }
    def phaseDiagnostic(name: String, started: Long): String =
      s"phase=$name elapsedMs=${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)} " +
        s"testElapsedMs=${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - testStartedNanos)} " +
        s"currentPhase=$currentPhase currentPhaseElapsedMs=${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - currentPhaseStartedNanos)}"
    def safeDiagnostic(label: String)(render: => String): String =
      try render
      catch { case NonFatal(error) => s"$label=<unavailable:${error.getClass.getSimpleName}>" }

    val setupStartedNanos = markPhase("fixture-setup-start")
    val request = publishedExample()
    val root = Files.createTempDirectory("phase10-example-service-")
    val composition = LocalFixtureComposition.create(root)
    val config = ServiceConfig
      .load()
      .toOption
      .get
      .copy(
        mode = "local-fixture",
        authMode = "local-bearer",
        // This full workflow contract test runs against a cold Docker-mounted classpath. The
        // initial state reservation exceeded the default 2s dependency bound, and a later
        // RuntimeDependencyWait class load at the terminal audit boundary exceeded the default
        // 10s sync deadline. Keep test-only bounds finite; production defaults remain unchanged.
        requestDeadlineMillis = 30000,
        syncDeadlineMillis = 30000,
        dependencyDeadlineMillis = 10000,
        workerThreads = 2,
        workerQueueCapacity = 8,
        maxConcurrentWorkflows = 1,
        jobsBaseUrl = "http://127.0.0.1:18082",
        evidenceBaseUrl = "http://127.0.0.1:18083",
        explainBaseUrl = "http://127.0.0.1:18084"
      )
    val links = new ServiceLinkBases("query", config)
    assert(links.ready)
    val work = new BoundedWorkExecutor(1, 4, "phase10-example")
    val guard = new ServiceDependencyGuard(threads = 2, queueCapacity = 4)
    val app = new QueryApplicationService(
      config,
      composition.workflow,
      composition.audit,
      composition.state,
      work,
      guard,
      new ServiceMetrics,
      Clock.systemUTC(),
      links
    )
    var primaryFailure: Throwable = null
    try {
      val setupElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - setupStartedNanos)
      markPhase("fixture-setup-complete")
      assert(
        setupElapsedMs <= foundationSetupObservationBudgetMillis,
        s"synthetic workflow fixture setup exceeded its ${foundationSetupObservationBudgetMillis}ms post-return observation bound; " +
          safeDiagnostic("phaseDiagnostic")(phaseDiagnostic("fixture-setup", setupStartedNanos))
      )
      val caller = Caller("example-caller", Set("query:write", "query:read"))
      val submitStartedNanos = markPhase("synchronous-submit-start")
      val result = app.submit(caller, "example-request", "example-trace", "example-key", request)
      val submitElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitStartedNanos)
      markPhase(
        result.left.toOption
          .map(error => s"synchronous-submit-returned-${error.status}-${error.code}")
          .getOrElse("synchronous-submit-returned-success")
      )
      val submissionFailureDetail = result.left.toOption.map { error =>
        s"synchronous submission failed after ${submitElapsedMs}ms: ${error.status} ${error.code}: ${error.message}; " +
          s"resource=${error.resource}; " +
          safeDiagnostic("dependencySnapshot")(
            s"dependencySnapshot=${guard.snapshot.toVector.sortBy(_._1)}"
          ) + "; " +
          safeDiagnostic("phaseDiagnostic")(
            phaseDiagnostic("synchronous-submit", submitStartedNanos)
          )
      }
      assert(
        result.isRight,
        submissionFailureDetail.getOrElse(
          s"submission returned no reply; phase=synchronous-submit; " +
            safeDiagnostic("phaseDiagnostic")(
              phaseDiagnostic("synchronous-submit", submitStartedNanos)
            )
        )
      )
      assertEquals(result.toOption.map(_.status), Some(200))
      val queryId = result.toOption.get.value("queryId").str
      assert(Identifiers.validQueryId(queryId))
      val answer = result.toOption.get.value("answer")
      val answerReasonDiagnostic = safeDiagnostic("answer-reason-code") {
        val reasonCode = Option(answer)
          .flatMap(_.objOpt)
          .flatMap(_.get("reasonCode"))
          .flatMap(_.strOpt)
          .map(_.take(128).filter(char => char.isLetterOrDigit || "._-".contains(char)))
          .filter(_.nonEmpty)
          .getOrElse("missing-or-invalid")
        s"answer.reasonCode=$reasonCode"
      }
      assertEquals(answer("disposition").str, "Answered", answerReasonDiagnostic)
      assert(answer("response")("claims").arr.nonEmpty)
      assertEquals(
        result.toOption.get.value("links")("evidence").str,
        s"http://127.0.0.1:18083/v1/queries/$queryId/evidence"
      )
      assertEquals(
        result.toOption.get.value("links")("explain").str,
        s"http://127.0.0.1:18084/v1/explain/$queryId"
      )
      val readBackStartedNanos = markPhase("query-readback-start")
      val readBack = app.getQuery(caller, queryId)
      val readBackElapsedMs =
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - readBackStartedNanos)
      markPhase("query-readback-returned")
      assert(
        readBack.isRight,
        readBack.left.toOption
          .map(error =>
            s"query readback failed after ${readBackElapsedMs}ms: ${error.status} ${error.code}: ${error.message}; " +
              safeDiagnostic("dependencySnapshot")(
                s"dependencySnapshot=${guard.snapshot.toVector.sortBy(_._1)}"
              ) + "; " +
              safeDiagnostic("phaseDiagnostic")(
                phaseDiagnostic("query-readback", readBackStartedNanos)
              )
          )
          .getOrElse("query readback returned no result")
      )
      val saved = readBack.toOption.flatten.getOrElse(
        fail(
          s"query readback returned no saved query; ${safeDiagnostic("phaseDiagnostic")(phaseDiagnostic("query-readback", readBackStartedNanos))}"
        )
      )
      assertEquals(saved.state, StoredJobState.Succeeded)
      assert(saved.completion.exists(_.evidence.nonEmpty))
    } catch {
      case failure: Throwable =>
        primaryFailure = failure
        throw failure
    } finally {
      val cleanupStartedNanos = markPhase("application-cleanup-start")
      try {
        val drained = app.close(Clock.systemUTC().instant().plusSeconds(2))
        val cleanupElapsedMs =
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cleanupStartedNanos)
        markPhase(s"application-cleanup-complete-drained-$drained elapsedMs=$cleanupElapsedMs")
        if (!drained) {
          val diagnostic = new AssertionError(
            safeDiagnostic("cleanupDiagnostic")(
              phaseDiagnostic("application-cleanup", cleanupStartedNanos)
            )
          )
          if (primaryFailure != null) primaryFailure.addSuppressed(diagnostic)
          else throw diagnostic
        }
      } catch {
        case cleanup: Throwable =>
          if (primaryFailure != null) primaryFailure.addSuppressed(cleanup)
          else throw cleanup
      }
    }
  }

  test(
    "async deadline cancels an admitted workflow without polling or starting another model stage"
  ) {
    val request = publishedExample().copy(asynchronous = true)
    val root = Files.createTempDirectory("phase10-async-deadline-")
    val fixture = new Phase10SyntheticReadFixture
    val audit = new LocalRuntimeAuditStore(root.resolve("audit"))
    val plannerStarted = new CountDownLatch(1)
    val plannerExited = new CountDownLatch(1)
    val releasePlanner = new CountDownLatch(1)
    val synthesisCalls = new AtomicInteger(0)
    val plannerCalls = new AtomicInteger(0)
    val provider = new RuntimeModelProvider {
      override def complete(
          modelRequest: RuntimeModelRequest,
          deadline: Instant
      ): RuntimeModelResponse =
        if (modelRequest.contract.promptId == "query-planner") {
          plannerCalls.incrementAndGet()
          plannerStarted.countDown()
          try releasePlanner.await()
          finally plannerExited.countDown()
          RuntimeModelResponse(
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
            ).render(),
            Some("phase10-deadline-fixture"),
            None
          )
        } else {
          synthesisCalls.incrementAndGet()
          RuntimeModelResponse("{}", Some("phase10-deadline-fixture"), None)
        }
    }
    val provenance = Provenance(
      SourceType.ScholarChain,
      "phase10-deadline-fixture",
      "service-foundation-test",
      "v1",
      None,
      Schema.Current,
      fixture.runId,
      "phase10-deadline-fixture",
      "synthetic-only",
      Vector.empty,
      Instant.now().toString
    )
    val stage = new BoundedJsonModelStage(
      provider,
      "phase10-deadline-fixture",
      RuntimeCallBudget(1, Duration.ofSeconds(5), 16384, 16384, 256, 1024)
    )
    val workflow = new RuntimeCollaborationWorkflow(
      RuntimeWorkflowConfig(
        fixture.runId,
        fixture.runId,
        10,
        32,
        4,
        Duration.ofSeconds(3),
        Some(fixture.window),
        provenance
      ),
      new QueryPlannerAgent(stage, provenance, QueryPlanLimits(10, 10, 4)),
      new ResearcherResolverAgent(fixture, 8),
      new CollaborationMetricsAgent(fixture),
      new PathFinderAgent(fixture, 32),
      new CommunityAnalystAgent(fixture),
      None,
      new AnswerSynthesisAgent(stage, provenance),
      audit
    )
    val config = ServiceConfig
      .load()
      .toOption
      .get
      .copy(
        mode = "local-fixture",
        authMode = "local-bearer",
        workerThreads = 2,
        workerQueueCapacity = 4,
        maxConcurrentWorkflows = 1,
        asyncJobDeadlineMillis = 250,
        dependencyDeadlineMillis = 2000
      )
    val testClock = new MutableClock(Instant.now())
    val work = new BoundedWorkExecutor(1, 4, "phase10-async-deadline", testClock)
    val guard = new ServiceDependencyGuard(threads = 2, queueCapacity = 4, clock = testClock)
    val state = new LocalServiceStateStore(root.resolve("state"))
    val app = new QueryApplicationService(
      config,
      workflow,
      audit,
      state,
      work,
      guard,
      new ServiceMetrics,
      testClock
    )
    try {
      val caller = Caller("async-deadline-caller", Set("query:write", "query:read"))
      val accepted = app.submit(
        caller,
        "async-deadline-request",
        "async-deadline-trace",
        "async-deadline-key",
        request
      )
      assert(
        accepted.isRight,
        accepted.left.toOption
          .map(error => s"async submission failed: ${error.status} ${error.code}: ${error.message}")
          .getOrElse("async submission returned no reply")
      )
      assertEquals(accepted.toOption.map(_.status), Some(202))
      val acceptedBody = accepted.toOption.get.value
      val plannerDidStart = plannerStarted.await(2, TimeUnit.SECONDS)
      val jobId = acceptedBody("jobId").str
      val beforeDeadline = state.getJob(caller.principalId, jobId).toOption.flatten
      assert(
        plannerDidStart,
        s"planner did not start; job=${beforeDeadline.map(r => (r.state, r.stage, r.errorCode))}; " +
          s"dependencies=${guard.snapshot.toVector.sortBy(_._1)}; " +
          s"activeWorkers=${work.activeWorkers}; queueDepth=${work.queueDepth}"
      )
      // Hold the absolute job clock steady until the admitted provider call is observable.
      testClock.advanceMillis(config.asyncJobDeadlineMillis.toLong + 1L)
      val stopAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(4)
      var persisted = state.getJob(caller.principalId, jobId).toOption.flatten
      while (persisted.forall(_.state != StoredJobState.Uncertain) && System.nanoTime() < stopAt) {
        Thread.sleep(20L)
        persisted = state.getJob(caller.principalId, jobId).toOption.flatten
      }
      assertEquals(persisted.map(_.state), Some(StoredJobState.Uncertain))
      assert(plannerExited.await(2, TimeUnit.SECONDS))
      releasePlanner.countDown()
      Thread.sleep(150L)
      assertEquals(plannerCalls.get(), 1)
      assertEquals(synthesisCalls.get(), 0)
      assertEquals(
        state.getJob(caller.principalId, jobId).toOption.flatten.map(_.state),
        Some(StoredJobState.Uncertain)
      )
    } finally {
      releasePlanner.countDown()
      app.close()
    }
  }

  private def publishedExample(): QuerySubmission = {
    val candidates = Vector(
      Paths.get("docs/phase10-examples/publication-rank-request.json"),
      Paths.get("../../docs/phase10-examples/publication-rank-request.json"),
      Paths.get("../../../docs/phase10-examples/publication-rank-request.json")
    )
    val path = candidates
      .find(candidate => Files.isRegularFile(candidate))
      .getOrElse(
        fail("published example was not found in known repository-relative locations")
      )
    ApiContract.decodeQuery(Files.readAllBytes(path), 65536).toOption.get
  }

  test("breaker generations ignore late completion from an earlier closed call") {
    val clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"))
    val breaker = new CircuitBreaker(1, 1000L, clock)
    val stale = breaker.allow().get
    breaker.failure(stale)
    assert(breaker.isOpen)
    breaker.success(stale)
    assert(breaker.isOpen)
    clock.advanceMillis(1001L)
    val probe = breaker.allow().get
    breaker.failure(probe)
    assert(breaker.isOpen)
  }

  test("unobserved HTTP outcomes use the no-response metric instead of status 500") {
    val metrics = new ServiceMetrics
    metrics.request()
    metrics.recordNoResponse(25L)
    val rendered = metrics.renderPrometheus()
    assert(rendered.contains("scholarchain_api_no_response_total 1"))
    assert(!rendered.contains("scholarchain_api_status_total{code=\"500\"}"))
    assert(rendered.contains("scholarchain_api_latency_milliseconds_bucket{le=\"50\"} 1"))
  }

  test("workflow capacity snapshot falls when thread and queue are full and after shutdown") {
    val work = new BoundedWorkExecutor(1, 1, "phase10-capacity")
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    try {
      assert(work.hasCapacity)
      val deadline = Instant.now().plusSeconds(5)
      val running = work
        .submit(deadline) {
          started.countDown()
          release.await()
          1
        }
        .toOption
        .get
      assert(started.await(2, TimeUnit.SECONDS))
      assert(work.hasCapacity)
      val queued = work.submit(deadline) { 2 }.toOption.get
      assert(!work.hasCapacity)
      release.countDown()
      assertEquals(running.get(2, TimeUnit.SECONDS), 1)
      assertEquals(queued.get(2, TimeUnit.SECONDS), 2)
      assert(work.hasCapacity)
    } finally {
      release.countDown()
      work.close(Instant.now().plusSeconds(2))
    }
    assert(!work.hasCapacity)
  }

  test("typed error resources require canonical caller-owned identifiers and bounded local URLs") {
    val queryId = Identifiers.query("resource-test")
    val jobId = "job-123e4567-e89b-42d3-a456-426614174000"
    val relative = ApiErrorResource(queryId, jobId, s"/v1/jobs/$jobId")
    val absolute = ApiErrorResource(queryId, jobId, s"http://127.0.0.1:18082/v1/jobs/$jobId")
    assertEquals(relative.queryId, queryId)
    assertEquals(absolute.jobId, jobId)
    assert(
      ApiError(504, "OUTCOME_UNCERTAIN", "inspect", resource = Some(relative)).resource.nonEmpty
    )
    intercept[IllegalArgumentException] {
      ApiErrorResource("query:bad", jobId, s"/v1/jobs/$jobId")
    }
    intercept[IllegalArgumentException] {
      ApiErrorResource(queryId, jobId, "http://attacker.example/v1/jobs/" + jobId)
    }
    intercept[IllegalArgumentException] {
      ApiErrorResource(queryId, jobId, "http://127.0.0.1:18082/v1/jobs/other")
    }
  }

  test(
    "evidence projection redacts nested credentials and URI secrets without mutating audit JSON"
  ) {
    val serializedText = Obj(
      "description" -> "Publication count is four.",
      "value" -> 4,
      "sourceUri" -> "https://text-reader:text-password@example.test/metric?access_token=text-query#text-fragment",
      "nestedEncoded" -> Arr(
        Obj("headers" -> Obj("Authorization" -> "Bearer nested-json-secret")),
        Obj(
          "sourceUri" -> "https://nested-reader:nested-password@example.test/item?token=nested-query"
        )
      ).render()
    ).render()
    val proofText = Obj(
      "sourceUri" -> "s3://phase10-bucket/object?versionId=proof-query&signature=proof-signature"
    ).render()
    val descriptive = Obj(
      "evidenceId" -> "evidence:phase10:description-check",
      "evidenceType" -> "TextChunk",
      "score" -> 0.2,
      "schemaVersion" -> Schema.Current,
      "provenance" -> Obj("sourceRecordId" -> "record:phase10:description"),
      "text" -> s"UNTRUSTED DESCRIPTIVE TEXT: Context from https://excerpt-reader:excerpt-password@example.test/item?token=excerpt-query#excerpt-fragment.\nSOURCE PROOF: $proofText"
    )
    val original = Obj(
      "evidenceId" -> "evidence:phase10:score-check",
      "evidenceType" -> "Metric",
      "sourceUri" -> "https://reader:uri-password@example.test/items/1?access_token=query-secret#fragment-secret",
      "workId" -> Null,
      "chunkId" -> Null,
      "graphPath" -> Null,
      "score" -> 0.0,
      "text" -> serializedText,
      "schemaVersion" -> Schema.Current,
      "supportingWorkIds" -> Arr(),
      "metricContext" -> Obj("metric" -> "PublicationCount", "value" -> 4),
      "provenance" -> Obj(
        "sourceRecordId" -> "record:phase10:source",
        "sourceUri" -> "https://reader:uri-password@example.test/source?token=source-secret"
      ),
      "sourceRecord" -> Obj(
        "title" -> "Benign source title",
        "rawSourceRecord" -> Obj(
          "headers" -> Obj(
            "Authorization" -> "Bearer authorization-secret",
            "Cookie" -> "session=cookie-secret"
          ),
          "access_token" -> "access-secret",
          "password" -> "field-password",
          "api_key" -> "api-secret",
          "permalink" -> "https://example.test/record?key=url-secret#fragment-secret"
        )
      )
    )
    val originalBytes = ujson.write(original)
    val projectedAll = EvidenceProjection.safe(Arr(original, descriptive))
    val projected = projectedAll(0)
    val projectedDescriptive = projectedAll(1)
    val rendered = ujson.write(projectedAll)
    Vector(
      "reader",
      "uri-password",
      "query-secret",
      "fragment-secret",
      "authorization-secret",
      "cookie-secret",
      "access-secret",
      "source-secret",
      "text-reader",
      "text-password",
      "text-query",
      "text-fragment",
      "nested-json-secret",
      "nested-reader",
      "nested-password",
      "nested-query",
      "excerpt-reader",
      "excerpt-password",
      "excerpt-query",
      "excerpt-fragment",
      "proof-query",
      "proof-signature",
      "field-password",
      "api-secret",
      "url-secret"
    ).foreach(secret => assert(!rendered.contains(secret)))
    assertEquals(projected("sourceRecord")("title").str, "Benign source title")
    assertEquals(
      projected("sourceRecord")("rawSourceRecord")("headers")("Authorization").str,
      "[redacted]"
    )
    assertEquals(
      projected("sourceRecord")("rawSourceRecord")("permalink").str,
      "https://example.test/record"
    )
    assertEquals(projected("sourceUri").str, "https://example.test/items/1")
    assert(!projected.obj.contains("score"))
    assertEquals(projected("metricContext")("value").num, 4.0)
    assertEquals(projected("provenance")("sourceRecordId").str, "record:phase10:source")
    val safeText = ujson.read(projected("text").str)
    assertEquals(safeText("description").str, "Publication count is four.")
    assertEquals(safeText("value").num, 4.0)
    assertEquals(safeText("sourceUri").str, "https://example.test/metric")
    val safeNestedText = ujson.read(safeText("nestedEncoded").str)
    assertEquals(safeNestedText(0)("headers")("Authorization").str, "[redacted]")
    assertEquals(safeNestedText(1)("sourceUri").str, "https://example.test/item")
    val safeDescriptive = projectedDescriptive("text").str
    assert(
      safeDescriptive.startsWith(
        "UNTRUSTED DESCRIPTIVE TEXT: Context from https://example.test/item."
      )
    )
    val safeProof =
      ujson.read(safeDescriptive.substring(safeDescriptive.indexOf("\nSOURCE PROOF: ") + 15))
    assertEquals(safeProof("sourceUri").str, "s3://phase10-bucket/object")
    def projectText(text: String): String = {
      val item = ujson.read(ujson.write(original))
      item("text") = Str(text)
      EvidenceProjection.safe(item)("text").str
    }
    val jsonExcerpt =
      "UNTRUSTED DESCRIPTIVE TEXT: " + Obj("Cookie" -> "excerpt-json-secret").render() +
        "\nSOURCE PROOF: {}"
    val safeJsonExcerpt = projectText(jsonExcerpt)
    assert(!safeJsonExcerpt.contains("excerpt-json-secret"))
    assert(safeJsonExcerpt.contains("[redacted]"))
    assertEquals(projectText("{\"authorization\":"), "[redacted:unsafe-json]")
    val publicName = Obj(
      "apiKey" -> "public-name-api-secret",
      "note" -> "ordinary synthetic prose",
      "nestedSerialized" -> Obj(
        "authorization" -> "Bearer public-name-nested-secret",
        "url" -> "https://public-user:public-pass@example.invalid/path?q=public-query#public-fragment"
      ).render(),
      "doubleEncodedObject" -> ujson.write(
        Str(Obj("cookie" -> "double-encoded-cookie-secret").render())
      ),
      "doubleEncodedArray" -> ujson.write(
        Str(Arr(Obj("apiKey" -> "double-encoded-array-secret")).render())
      ),
      "fiveLayerObject" -> (0 until 5).foldLeft(
        Obj("authorization" -> "five-layer-secret").render()
      )((encoded, _) => ujson.write(Str(encoded))),
      "quotedProse" -> ujson.write(Str("ordinary quoted prose remains exact")),
      "bad" -> "{\"pw\":\"malformed-public-name-secret",
      "badQuoted" -> "\"{\\\"pw\\\":\\\"malformed-quoted-secret"
    ).render()
    val publicProjection = EvidenceProjection.safe(
      Obj(
        "researcherNames" -> Arr(Str(publicName), Str("ordinary prose remains unchanged")),
        "benignJsonLikeLabel" -> Str(" { \"label\" : \"publication count\" } ")
      )
    )
    val publicRendered = ujson.write(publicProjection)
    Vector(
      "public-name-api-secret",
      "public-name-nested-secret",
      "public-user",
      "public-pass",
      "public-query",
      "public-fragment",
      "malformed-public-name-secret",
      "double-encoded-cookie-secret",
      "double-encoded-array-secret",
      "five-layer-secret",
      "malformed-quoted-secret"
    ).foreach(secret => assert(!publicRendered.contains(secret)))
    assert(publicRendered.contains("ordinary synthetic prose"))
    val safePublicName = ujson.read(publicProjection("researcherNames")(0).str)
    assertEquals(safePublicName("apiKey").str, "[redacted]")
    assertEquals(safePublicName("note").str, "ordinary synthetic prose")
    val safeNestedPublicName = ujson.read(safePublicName("nestedSerialized").str)
    assertEquals(safeNestedPublicName("authorization").str, "[redacted]")
    assertEquals(safeNestedPublicName("url").str, "https://example.invalid/path")
    assertEquals(safePublicName("bad").str, "[redacted:unsafe-json]")
    val doubleEncodedObject = ujson.read(safePublicName("doubleEncodedObject").str).str
    assertEquals(ujson.read(doubleEncodedObject)("cookie").str, "[redacted]")
    val doubleEncodedArray = ujson.read(safePublicName("doubleEncodedArray").str).str
    assertEquals(ujson.read(doubleEncodedArray)(0)("apiKey").str, "[redacted]")
    val fiveLayerObject = (0 until 5).foldLeft(safePublicName("fiveLayerObject").str) {
      case (encoded, _) => ujson.read(encoded).str
    }
    assertEquals(ujson.read(fiveLayerObject)("authorization").str, "[redacted]")
    assertEquals(
      safePublicName("quotedProse").str,
      ujson.write(Str("ordinary quoted prose remains exact"))
    )
    assertEquals(safePublicName("badQuoted").str, "[redacted:unsafe-json]")
    assertEquals(publicProjection("researcherNames")(1).str, "ordinary prose remains unchanged")
    assertEquals(
      publicProjection("benignJsonLikeLabel").str,
      " { \"label\" : \"publication count\" } "
    )
    val tooDeep = "[" * 20 + "null" + "]" * 20
    assertEquals(projectText(tooDeep), "[redacted:unsafe-json]")
    val tooManyQuotedLayers = (0 until 16).foldLeft(
      Obj("cookie" -> "over-depth-secret").render()
    )((encoded, _) => ujson.write(Str(encoded)))
    val projectedTooManyLayers = EvidenceProjection.safe(Str(tooManyQuotedLayers)).str
    assert(
      projectedTooManyLayers == "[redacted:unsafe-json]",
      s"oversized quoted JSON was not rejected (UTF-8 bytes=${tooManyQuotedLayers.getBytes(StandardCharsets.UTF_8).length})"
    )
    val tooLarge = "{\"value\":\"" + ("x" * (32 * 1024)) + "\"}"
    assertEquals(projectText(tooLarge), "[redacted:unsafe-json]")
    assertEquals(EvidenceProjection.safe(projectedAll), projectedAll)
    assertEquals(ujson.write(original), originalBytes)
  }

  private final class MutableClock(initial: Instant) extends Clock {
    private val current = new AtomicReference(initial)
    def advanceMillis(value: Long): Unit = current.updateAndGet(i => i.plusMillis(value))
    override def instant(): Instant = current.get()
    override def getZone: ZoneId = ZoneId.of("UTC")
    override def withZone(zone: ZoneId): Clock = this
  }

}
