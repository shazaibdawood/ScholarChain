package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat
import java.net.URI
import java.net.URLEncoder
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Clock, Duration, Instant, ZoneId}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.logging.{Handler, Level, LogRecord, Logger}
import munit.FunSuite
import scala.collection.mutable.ArrayBuffer
import ujson.*

/** Frozen cross-module API/state adversaries. Synthetic values are deliberately explicit test oracles. */
final class Phase10ApiAdversarialSuite extends FunSuite {
  private def body(
      constraints: String = "{}",
      analysis: String = "{\"includeTeamSize\":false,\"includeBridgeMetrics\":false,\"includeCommunities\":false,\"includePaths\":false}",
      retrieval: String = "{\"graphLimit\":10,\"vectorLimit\":10,\"maxPathDepth\":4}",
      output: String = "{\"includeEvidence\":true,\"includeScores\":false,\"includeUncertainty\":true}",
      mode: String = "\"synchronous\""
  ): String =
    s"""{"question":"How many publications?","constraints":$constraints,"analysis":$analysis,"retrieval":$retrieval,"output":$output,"mode":$mode}"""

  private def sanitizeSynthetic(value: String): String = value
    .replace("phase10-loopback-test-token-0123456789", "[redacted]")
    .replace("phase10-split-roles-token-0123456789", "[redacted]")
    .take(8192)

  private def auditFileHashes(root: Path): Map[String, String] = {
    val files = Files.walk(root)
    try {
      val result = Map.newBuilder[String, String]
      val paths = files.iterator()
      while (paths.hasNext) {
        val path = paths.next()
        if (Files.isRegularFile(path)) {
          val relative = root.relativize(path).toString
          val hash = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path))
          result += relative -> HexFormat.of().formatHex(hash)
        }
      }
      result.result()
    } finally files.close()
  }
  private def assertVerifiedAnswer(json: Value, rawBody: String, context: String): Unit = {
    val diagnostic = s"Expected an Answered result with nonempty Verified claims ($context): ${sanitizeSynthetic(rawBody)}"
    val answer = json.objOpt.flatMap(_.get("answer")).filter(_.objOpt.nonEmpty)
    val answered = answer.exists { value =>
      value.obj.get("disposition").contains(Str("Answered")) &&
        value.obj.get("response").exists(_.objOpt.nonEmpty)
    }
    assert(answered, diagnostic)
    val claims = answer.toVector.flatMap(_.obj.get("response")).flatMap(_.objOpt)
      .flatMap(_.get("claims")).flatMap(_.arrOpt).toVector.flatten
    assert(claims.nonEmpty && claims.forall(_.objOpt.exists(
      _.get("verificationStatus").contains(Str("Verified")))), diagnostic)
  }
  private def httpBody(mode: String): String =
    body(constraints = "{\"yearFrom\":1840,\"yearTo\":1850}",
      analysis = "{\"rankingMetric\":\"PUBLICATION_COUNT\",\"includeTeamSize\":false,\"includeBridgeMetrics\":false,\"includeCommunities\":false,\"includePaths\":false}",
      mode = s"\"$mode\"").replace("How many publications?", "Rank researchers by publication count from 1840 to 1850")

  private def realSyntheticWorkflow(fixture: Phase10SyntheticReadFixture, audit: RuntimeAuditPort,
      executions: AtomicInteger, providerGate: Option[(CountDownLatch, CountDownLatch)],
      interruptibleProviderGate: Boolean, synthesisCounter: Option[AtomicInteger],
      perStageOutputTokens: Int = 256, provenanceUri: Option[String] = None,
      evidenceDisplayName: Option[String] = None): RuntimeCollaborationWorkflow = {
    val plannedResearcherNames = evidenceDisplayName match {
      case Some(displayName) => Vector(displayName, "Synthetic Charles Babbage")
      case None => Vector.empty
    }
    val plannerJson = Obj(
      "operations" -> Arr("RankResearchers"),
      "researcherNames" -> Arr.from(plannedResearcherNames.map(Str(_))),
      "window" -> Obj("start" -> 1840, "end" -> 1850),
      "comparisonWindow" -> Null,
      "topics" -> Arr(),
      "institutions" -> Arr(),
      "requestedMetric" -> "PublicationCount",
      "venues" -> Arr(),
      "maxPathDepth" -> 4
    ).render()
    val provider = new RuntimeModelProvider {
      def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse =
        if (request.contract.promptId == "query-planner") {
          executions.incrementAndGet()
          providerGate.foreach { case (started, release) =>
            started.countDown()
            if (interruptibleProviderGate) release.await(5, TimeUnit.SECONDS)
            else {
              var open = false
              while (!open) {
                try open = release.await(50, TimeUnit.MILLISECONDS)
                catch { case _: InterruptedException => () }
              }
            }
          }
          RuntimeModelResponse(plannerJson, Some("phase10-scripted-contract"), None)
        }
        else if (request.contract.promptId == "answer-synthesis") {
          synthesisCounter.foreach(_.incrementAndGet())
          val factIds = ujson.read(request.untrustedUserText)("facts").arr.map(_("evidenceId"))
          RuntimeModelResponse(Obj("selectedEvidenceIds" -> Arr.from(factIds), "style" -> "concise").render(),
            Some("phase10-scripted-contract"), None)
        } else RuntimeModelResponse("{}", None, None)
    }
    val stage = new BoundedJsonModelStage(provider, "phase10-scripted-contract",
      RuntimeCallBudget(1, Duration.ofSeconds(3), 128 * 1024, 64 * 1024, perStageOutputTokens, 10000))
    val provenance = Provenance(SourceType.ScholarChain, "phase10-loopback-test", "test-fixture", "v1", provenanceUri,
      Schema.Current, fixture.runId, "phase10-loopback-test", "synthetic-only", Vector.empty,
      "2026-11-17T00:00:00Z")
    val config = RuntimeWorkflowConfig(fixture.runId, fixture.runId, 10, 100, 4,
      Duration.ofSeconds(5), Some(fixture.window), provenance)
    val identityPort: ResearcherResolutionReadPort = evidenceDisplayName match {
      case None => fixture
      case Some(displayName) => new ResearcherResolutionReadPort {
        override def candidates(name: String, window: YearWindow, runId: String, limit: Int): BoundedRead[Vector[ResearcherCandidate]] =
          if (name == displayName)
            fixture.candidates("Synthetic Ada Lovelace", window, runId, limit) match {
              case BoundedRead.Found(values, source, complete) =>
                BoundedRead.Found(values.map(_.copy(displayName = displayName)), source, complete)
              case other => other
            }
          else fixture.candidates(name, window, runId, limit)
      }
    }
    new RuntimeCollaborationWorkflow(config,
      new QueryPlannerAgent(stage, provenance, QueryPlanLimits(10, 10, 4)),
      new ResearcherResolverAgent(identityPort, 10), new CollaborationMetricsAgent(fixture),
      new PathFinderAgent(fixture, 100), new CommunityAnalystAgent(fixture), None,
      new AnswerSynthesisAgent(stage, provenance), audit)
  }

  private def withLoopback[A](graphPort: Option[ResearchGraphReadPort] = None,
      authOverride: Option[CallerAuthenticator] = None,
      auditOverride: Option[RuntimeAuditPort] = None,
      ready: Boolean = true,
      mode: String = "local-fixture",
      providerGate: Option[(CountDownLatch, CountDownLatch)] = None,
      interruptibleProviderGate: Boolean = false,
      synthesisCounter: Option[AtomicInteger] = None,
      clock: Clock = Clock.systemUTC(),
      syncDeadlineMillis: Int = 10000,
      asyncDeadlineMillis: Int = 120000,
      stateMaxEvents: Int = 10000,
      includeGraph: Boolean = true,
      maxResponseBytes: Int = 512 * 1024,
      perStageOutputTokens: Int = 256,
      provenanceUri: Option[String] = None,
      evidenceDisplayName: Option[String] = None)(f: (HttpClient, URI, String, AtomicInteger) => A): A = {
    val fixture = new Phase10SyntheticReadFixture
    val root = Files.createTempDirectory("phase10-http-")
    val audit = auditOverride.getOrElse(new LocalRuntimeAuditStore(root.resolve("audit")))
    val state = new LocalServiceStateStore(root.resolve("state"), maxEvents = stateMaxEvents)
    val executions = new AtomicInteger(0)
    val config = ServiceConfig.load().toOption.get.copy(port = 0, workerThreads = 2,
      workerQueueCapacity = 8, maxConcurrentWorkflows = 1, authMode = "local-bearer",
      mode = "local-fixture", syncDeadlineMillis = syncDeadlineMillis,
      asyncJobDeadlineMillis = asyncDeadlineMillis,
      maxResponseBytes = maxResponseBytes)
    val token = "phase10-loopback-test-token-0123456789"
    val authenticator = LocalBearerAuthenticator.fromToken(token, "loopback-caller",
      Set("query:read", "query:write", "graph:read", "metrics:read")).toOption.get
    val api = new ServiceHttpApi(config, realSyntheticWorkflow(fixture, audit, executions,
      providerGate, interruptibleProviderGate, synthesisCounter, perStageOutputTokens, provenanceUri, evidenceDisplayName), audit, state,
      authOverride.getOrElse(authenticator), if (includeGraph) graphPort.orElse(Some(fixture)) else None, fixture.runId, Some(fixture.window), () => ready,
      clock = clock, role = "all", mode = mode,
      cursorSecret = "phase10-cursor-secret-0123456789".getBytes(StandardCharsets.UTF_8))
    val server = api.start().toOption.get
    val base = URI.create(s"http://127.0.0.1:${server.address.getPort}")
    val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
    try f(client, base, token, executions)
    finally server.close()
  }

  private final case class SplitRoleEndpoints(
      client: HttpClient,
      token: String,
      query: URI,
      jobs: URI,
      evidence: URI,
      explain: URI,
      missingLinksQuery: URI,
      plannerCalls: AtomicInteger
  )

  private def withSplitRoles[A](f: SplitRoleEndpoints => A): A = {
    val fixture = new Phase10SyntheticReadFixture
    val root = Files.createTempDirectory("phase10-split-roles-")
    val audit = new LocalRuntimeAuditStore(root.resolve("audit"))
    val state = new LocalServiceStateStore(root.resolve("state"))
    val plannerCalls = new AtomicInteger(0)
    val workflow = realSyntheticWorkflow(fixture, audit, plannerCalls, None,
      interruptibleProviderGate = false, synthesisCounter = None)
    val token = "phase10-split-roles-token-0123456789"
    val authenticator = LocalBearerAuthenticator.fromToken(token, "split-role-caller",
      Set("query:read", "query:write", "graph:read", "metrics:read")).toOption.get
    val cursorSecret = "phase10-cursor-secret-0123456789".getBytes(StandardCharsets.UTF_8)
    val baseConfig = ServiceConfig.load().toOption.get.copy(port = 0, workerThreads = 2,
      workerQueueCapacity = 8, maxConcurrentWorkflows = 1, authMode = "local-bearer",
      mode = "local-fixture")
    val started = ArrayBuffer.empty[ApiServerHandle]

    def launch(role: String, config: ServiceConfig): URI = {
      val api = new ServiceHttpApi(config, workflow, audit, state, authenticator,
        Some(fixture), fixture.runId, Some(fixture.window), () => true,
        role = role, mode = "local-fixture", cursorSecret = cursorSecret)
      val handle = api.start().toOption.get
      started += handle
      URI.create(s"http://127.0.0.1:${handle.address.getPort}")
    }

    try {
      // Evidence and explain listeners provide origins needed to start the jobs role.
      val evidence = launch("evidence", baseConfig)
      val explain = launch("explain", baseConfig)
      val jobs = launch("jobs", baseConfig.copy(
        evidenceBaseUrl = evidence.toString, explainBaseUrl = explain.toString))
      val linkReadyQuery = launch("query", baseConfig.copy(
        jobsBaseUrl = jobs.toString, evidenceBaseUrl = evidence.toString,
        explainBaseUrl = explain.toString))
      val missingLinksQuery = launch("query", baseConfig.copy(
        jobsBaseUrl = "", evidenceBaseUrl = "", explainBaseUrl = ""))
      val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
      f(SplitRoleEndpoints(client, token, linkReadyQuery, jobs, evidence, explain,
        missingLinksQuery, plannerCalls))
    } finally started.reverseIterator.foreach(_.close())
  }

  private def send(client: HttpClient, uri: URI, token: String, method: String,
      bodyText: Option[String] = None, idempotencyKey: Option[String] = None): HttpResponse[String] = {
    val builder = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10))
      .header("Authorization", s"Bearer $token")
      .header("Accept", "application/json")
    idempotencyKey.foreach(k => builder.header("Idempotency-Key", k))
    bodyText match {
      case Some(value) => builder.header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(value, StandardCharsets.UTF_8))
      case None if method == "GET" => builder.GET()
      case None => builder.method(method, HttpRequest.BodyPublishers.noBody())
    }
    client.send(builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
  }

  private val graphAda = "researcher:semantic-scholar:synthetic-graph-ada"
  private val graphNeighbors = Vector(
    "researcher:semantic-scholar:synthetic-graph-one",
    "researcher:semantic-scholar:synthetic-graph-two",
    "researcher:semantic-scholar:synthetic-graph-three"
  )
  private val expectedSortedGraphNeighbors = Vector(
    "researcher:semantic-scholar:synthetic-graph-one",
    "researcher:semantic-scholar:synthetic-graph-three",
    "researcher:semantic-scholar:synthetic-graph-two"
  )

  private def cursorDiagnostic(cursor: String): String = try {
    val parts = cursor.split("\\.", -1)
    val bytes = Base64.getUrlDecoder.decode(parts(0))
    val suppliedMac = Base64.getUrlDecoder.decode(parts(1))
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec("phase10-cursor-secret-0123456789".getBytes(StandardCharsets.UTF_8), "HmacSHA256"))
    val matchesFixtureKey = java.security.MessageDigest.isEqual(mac.doFinal(bytes), suppliedMac)
    val payload = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    val expected = Obj(
      "caller" -> "caller-alice", "node" -> graphAda,
      "runId" -> "run-00000000-0000-4000-8000-000000000010",
      "yearFrom" -> 1840, "yearTo" -> 1850, "limit" -> 1, "offset" -> 1,
      "direction" -> "both", "depth" -> 1, "edgeTypes" -> Arr("COAUTHORED_WITH")
    )
    Obj("decodedPayload" -> payload, "expectedContext" -> expected,
      "macMatchesFixedTestKey" -> matchesFixtureKey).render()
  } catch { case _: Exception => "cursor payload could not be decoded" }
  private def threeNeighborGraph(largeSupportIds: Boolean = false,
      provenanceUri: Option[String] = None): ResearchGraphReadPort = new ResearchGraphReadPort {
    private val run = "run-00000000-0000-4000-8000-000000000010"
    private val window = YearWindow(1840, 1850)
    private val provenance = Provenance(SourceType.ScholarChain, "phase10-graph-fixture", "graph-row",
      "synthetic-v1", provenanceUri, Schema.Current, run, "synthetic-graph-edge", "synthetic-only", Vector.empty,
      "2026-11-17T00:00:00Z")
    private val hops = graphNeighbors.zipWithIndex.map { case (neighbor, index) =>
      val support = if (largeSupportIds) "work:synthetic:" + ("x" * 2048)
        else s"work:crossref:10.5555/graph.$index"
      PathHop(graphAda, neighbor, 1L, Vector(support), Vector(1843),
        Some(1843), Some(1843), Obj("fixture" -> true, "edge" -> index))
    }
    def neighbors(id: String, requested: YearWindow, requestedRun: String, maxResults: Int,
        deadline: Instant): BoundedRead[Vector[PathHop]] =
      if (requested != window || requestedRun != run || id != graphAda) BoundedRead.Missing
      else BoundedRead.Found(hops, provenance, complete = true)
    def researcherIds(requested: YearWindow, requestedRun: String, maxResults: Int,
        deadline: Instant): BoundedRead[Vector[String]] =
      if (requested != window || requestedRun != run) BoundedRead.Missing
      else BoundedRead.Found(graphAda +: graphNeighbors, provenance, complete = true)
    def shortestPath(sourceId: String, targetId: String, requested: YearWindow, requestedRun: String,
        maxDepth: Int, maxExpanded: Int, deadline: Instant): BoundedRead[PathSearch] = BoundedRead.Missing
  }

  private val aliceToken = "phase10-alice-token-0123456789-abcdef"
  private val bobToken = "phase10-bob-token-0123456789-abcdef"
  private def twoCallerAuth: CallerAuthenticator = {
    val alice = LocalBearerAuthenticator.fromToken(aliceToken, "caller-alice",
      Set("query:read", "query:write", "graph:read")).toOption.get
    val bob = LocalBearerAuthenticator.fromToken(bobToken, "caller-bob",
      Set("query:read", "query:write", "graph:read")).toOption.get
    new CallerAuthenticator {
      def authenticate(header: Option[String]): Either[ApiError, Caller] =
        if (header.contains(s"Bearer $aliceToken")) alice.authenticate(header)
        else if (header.contains(s"Bearer $bobToken")) bob.authenticate(header)
        else Left(ApiError(401, "UNAUTHENTICATED", "A valid bearer token is required."))
    }
  }

  private def encodedPath(value: String): String =
    URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20")

  private final class MutableClock(initial: Instant) extends Clock {
    private val current = new AtomicReference(initial)
    def advance(duration: Duration): Unit = { current.set(current.get().plus(duration)); () }
    def getZone: ZoneId = ZoneId.of("UTC")
    override def withZone(zone: ZoneId): Clock = this
    def instant(): Instant = current.get()
  }

  test("API decoder enforces the byte boundary and strict UTF-8") {
    val valid = body().getBytes(StandardCharsets.UTF_8)
    assert(ApiContract.decodeQuery(valid, valid.length).isRight)
    assertEquals(ApiContract.decodeQuery(valid, valid.length - 1).left.toOption.map(_.code),
      Some("REQUEST_TOO_LARGE"))
    assertEquals(ApiContract.decodeQuery(Array(0xc3.toByte, 0x28.toByte), 32).left.toOption.map(_.code),
      Some("INVALID_UTF8"))
  }

  test("API decoder rejects duplicate keys, excessive nesting, unknown fields and invalid limits") {
    val duplicate = body().replace("\"question\":\"How many publications?\"",
      "\"question\":\"first\",\"question\":\"second\"")
    assertEquals(ApiContract.decodeQuery(duplicate.getBytes(StandardCharsets.UTF_8), 4096)
      .left.toOption.map(_.code), Some("DUPLICATE_JSON_KEY"))
    val tooDeep = body(constraints = "{" + ("\"x\":{" * 16) + "\"a\":1" + ("}" * 16) + "}")
    assertEquals(ApiContract.decodeQuery(tooDeep.getBytes(StandardCharsets.UTF_8), 4096)
      .left.toOption.map(_.code), Some("JSON_TOO_DEEP"))
    assertEquals(ApiContract.decodeQuery(body(constraints = "{\"unknown\":true}")
      .getBytes(StandardCharsets.UTF_8), 4096).left.toOption.map(_.code), Some("UNKNOWN_FIELD"))
    assert(ApiContract.decodeQuery(body(retrieval = "{\"graphLimit\":0,\"vectorLimit\":1,\"maxPathDepth\":1}")
      .getBytes(StandardCharsets.UTF_8), 4096).isLeft)
    assert(ApiContract.decodeQuery(body(constraints = "{\"yearFrom\":1850}")
      .getBytes(StandardCharsets.UTF_8), 4096).isLeft)
  }

  test("API decoder preserves explicit empty filters and distinguishes modes") {
    val sync = ApiContract.decodeQuery(body(constraints = "{\"topics\":[]}")
      .getBytes(StandardCharsets.UTF_8), 4096).toOption.get
    val async = ApiContract.decodeQuery(body(mode = "\"asynchronous\"")
      .getBytes(StandardCharsets.UTF_8), 4096).toOption.get
    assertEquals(sync.constraints.topics, Some(Vector.empty))
    assert(!sync.asynchronous)
    assert(async.asynchronous)
    assert(ApiContract.decodeQuery(body(mode = "\"later\"").getBytes(StandardCharsets.UTF_8), 4096).isLeft)
    val unsupportedScore = ApiContract.decodeQuery(body(output =
      "{\"includeEvidence\":true,\"includeScores\":true,\"includeUncertainty\":true}")
      .getBytes(StandardCharsets.UTF_8), 4096)
    assertEquals(unsupportedScore.left.toOption.map(_.code), Some("UNSUPPORTED_OUTPUT"))
  }

  test("local bearer auth is scope-ready and never returns token material") {
    val token = "0123456789abcdef0123456789abcdef"
    val auth = LocalBearerAuthenticator.fromToken(token, "caller-a", Set("query:write", "query:read")).toOption.get
    val caller = auth.authenticate(Some("Bearer " + token)).toOption.get
    assert(caller.permits("query:write"))
    assert(!caller.permits("metrics:read"))
    assertEquals(auth.authenticate(None).left.toOption.map(_.status), Some(401))
    assertEquals(auth.authenticate(Some("Bearer " + token + "x")).left.toOption.map(_.code), Some("UNAUTHENTICATED"))
    assert(!auth.authenticate(None).left.toOption.get.message.contains(token))
    assert(LocalBearerAuthenticator.fromToken("short", "caller-a", Set("query:read")).isLeft)
    assertEquals(UnconfiguredAuthenticator.authenticate(None).left.toOption.map(_.status), Some(503))
  }

  test("durable reservations are atomic, caller scoped, digest-bound, and legal-state only") {
    val root = Files.createTempDirectory("phase10-state-")
    val now = Instant.parse("2026-11-17T00:00:00Z")
    val store = new LocalServiceStateStore(root)
    val digest = "a" * 64
    val gate = new CountDownLatch(1)
    val pool = Executors.newFixedThreadPool(2)
    try {
      val attempts = Vector("caller-a", "caller-a").map { _ => pool.submit(() => {
        gate.await(2, TimeUnit.SECONDS)
        store.reserve("caller-a", "query", "same-key", digest,
          "query-atomic", "job-atomic", now, now.plusSeconds(60))
      }) }
      gate.countDown()
      val outcomes = attempts.map(_.get(3, TimeUnit.SECONDS))
      assertEquals(outcomes.count(_.isInstanceOf[ReserveResult.Created]), 1)
      assertEquals(outcomes.count(_.isInstanceOf[ReserveResult.Replay]), 1)
      assert(store.reserve("caller-a", "query", "same-key", "b" * 64,
        "query-other", "job-other", now, now.plusSeconds(60)) == ReserveResult.Conflict)
      assert(store.reserve("caller-b", "query", "same-key", digest,
        "query-other", "job-other", now, now.plusSeconds(60)).isInstanceOf[ReserveResult.Created])
      assert(store.transition("caller-a", "job-atomic", StoredJobState.Queued,
        StoredJobState.Succeeded, now.plusSeconds(1), Some(StoredCompletion(Obj("ok" -> true), Map.empty)))
        == TransitionResult.Conflict)
      assert(store.transition("caller-a", "job-atomic", StoredJobState.Queued,
        StoredJobState.Running, now.plusSeconds(1)).isInstanceOf[TransitionResult.Updated])
      val evidence = Obj("factId" -> "fact-independent", "value" -> 4)
      val completion = StoredCompletion(Obj("status" -> "answered"), Map("evidence-independent" -> evidence))
      assert(store.transition("caller-a", "job-atomic", StoredJobState.Running,
        StoredJobState.Succeeded, now.plusSeconds(2), Some(completion)).isInstanceOf[TransitionResult.Updated])

      val restarted = new LocalServiceStateStore(root)
      assertEquals(restarted.getJob("caller-a", "job-atomic").toOption.flatten.map(_.state),
        Some(StoredJobState.Succeeded))
      assertEquals(restarted.getJob("caller-b", "job-atomic").toOption.flatten, None)
      assertEquals(restarted.readEvidence("caller-a", "evidence-independent").toOption.flatten, Some(evidence))
      assertEquals(restarted.readEvidence("caller-b", "evidence-independent").toOption.flatten, None)
      assert(store.reserve("caller-a", "query", "uncertain-key", "c" * 64,
        "query-uncertain", "job-uncertain", now, now.plusSeconds(60)).isInstanceOf[ReserveResult.Created])
      assert(store.transition("caller-a", "job-uncertain", StoredJobState.Queued,
        StoredJobState.Uncertain, now.plusSeconds(1), stage = Some("deadline"))
        .isInstanceOf[TransitionResult.Updated])
      assertEquals(store.transition("caller-a", "job-uncertain", StoredJobState.Uncertain,
        StoredJobState.Running, now.plusSeconds(2)), TransitionResult.Conflict)
      assertEquals(restarted.getJob("caller-a", "job-uncertain").toOption.flatten.map(_.state),
        Some(StoredJobState.Uncertain))
    } finally {
      pool.shutdownNow()
      pool.awaitTermination(2, TimeUnit.SECONDS)
    }
  }

  test("synthetic API fixture publishes frozen values only for its declared run/window") {
    val fixture = new Phase10SyntheticReadFixture
    assertEquals(fixture.runId, "run-00000000-0000-4000-8000-000000000010")
    assertEquals(fixture.window, YearWindow(1840, 1850))
    assertEquals(fixture.adaId, "researcher:semantic-scholar:synthetic-ada-lovelace")
    assertEquals(fixture.babbageId, "researcher:semantic-scholar:synthetic-charles-babbage")
    val ada = fixture.read(fixture.adaId, CollaborationMetric.PublicationCount,
      fixture.window, fixture.runId)
    val babbage = fixture.read(fixture.babbageId, CollaborationMetric.PublicationCount,
      fixture.window, fixture.runId)
    assertEquals(ada.asInstanceOf[BoundedRead.Found[StoredMetric]].value.exactValue, Num(4))
    assertEquals(babbage.asInstanceOf[BoundedRead.Found[StoredMetric]].value.exactValue, Num(3))
    assert(fixture.read(fixture.adaId, CollaborationMetric.PublicationCount,
      fixture.window, "wrong-run") == BoundedRead.Missing)
    assert(fixture.candidates("Ada", fixture.window, fixture.runId, 10)
      .asInstanceOf[BoundedRead.Found[Vector[ResearcherCandidate]]].value.forall(_.policyVersion == "synthetic-only"))
  }

  test("breaker admits one half-open probe and ignores stale completions") {
    val now = new AtomicReference(Instant.parse("2026-11-17T00:00:00Z"))
    val clock = new Clock {
      def getZone: ZoneId = ZoneId.of("UTC")
      override def withZone(zone: ZoneId): Clock = this
      def instant(): Instant = now.get()
    }
    val breaker = new CircuitBreaker(failureThreshold = 1, openForMillis = 1000, clock = clock)
    val initial = breaker.allow().get
    breaker.failure(initial)
    assert(breaker.isOpen)
    assertEquals(breaker.allow(), None)
    now.set(now.get().plusMillis(1000))
    val probe = breaker.allow().get
    assertEquals(breaker.allow(), None)
    breaker.success(probe)
    assert(!breaker.isOpen)
    breaker.failure(initial) // stale generation cannot reopen the recovered breaker
    assert(!breaker.isOpen)
  }

  test("metrics use fixed labels and executor rejects work beyond its queue bound") {
    val metrics = new ServiceMetrics
    metrics.request(); metrics.reject(); metrics.timeout(); metrics.auditFailure(); metrics.setQueueDepth(3)
    val exposition = metrics.renderPrometheus()
    assert(exposition.contains("scholarchain_api_requests_total 1"))
    assert(exposition.contains("scholarchain_api_queue_depth 3"))
    assert(!exposition.contains("caller-secret"))
    val executor = new BoundedWorkExecutor(threads = 1, queueCapacity = 1, threadPrefix = "phase10-test")
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    try {
      val deadline = Instant.now().plusSeconds(5)
      val running = executor.submit(deadline) { started.countDown(); release.await(2, TimeUnit.SECONDS); "done" }
      assert(running.isRight)
      assert(started.await(1, TimeUnit.SECONDS))
      assert(executor.submit(deadline) { "queued" }.isRight)
      assertEquals(executor.submit(deadline) { "rejected" }.left.toOption.map(_.code), Some("CAPACITY_EXCEEDED"))
    } finally {
      release.countDown()
      executor.close()
    }
  }

  test("loopback synchronous query returns independently checked verified evidence and explain") {
    withLoopback() { (client, base, token, _) =>
      val response = send(client, base.resolve("/v1/query"), token, "POST",
        Some(httpBody("synchronous")), Some("sync-independent"))
      assertEquals(response.statusCode(), 200)
      val json = ujson.read(response.body())
      assertVerifiedAnswer(json, response.body(), "synchronous query")
      assert(json("queryId").str.startsWith("query:"))
      assert(json("traceId").str.nonEmpty)
      val evidence = json("evidence")("items").arr.toVector
      assert(evidence.nonEmpty)
      assert(evidence.forall(item => !item.obj.contains("score")))
      evidence.foreach { item =>
        assert(item("provenance")("sourceRecordId").str.nonEmpty)
      }
      val metricEvidence = evidence.filter(_("evidenceType").str == "Metric")
      assertEquals(metricEvidence.map { item =>
        val context = item("metricContext")
        assertEquals(context("metric").str, "PublicationCount")
        assertEquals(context("runId").str, "run-00000000-0000-4000-8000-000000000010")
        val window = context("window")
        assertEquals(window("start").num.toInt, 1840)
        assertEquals(window("end").num.toInt, 1850)
        context("researcherId").str
      }.toSet, Set(
        "researcher:semantic-scholar:synthetic-ada-lovelace",
        "researcher:semantic-scholar:synthetic-charles-babbage"
      ))
      val expectedValues = Map(
        "researcher:semantic-scholar:synthetic-ada-lovelace" -> 4.0,
        "researcher:semantic-scholar:synthetic-charles-babbage" -> 3.0
      )
      val claims = json("answer")("response")("claims").arr.toVector
      val metricClaims = claims.filter(_.objOpt.flatMap(_.get("fact")).exists(_ != Null))
        .map(claim => claim("fact"))
        .filter(fact => fact("factType").str == "Metric")
      val observed = metricClaims.map(fact => fact("researcherId").str -> fact("metricValue").num).toMap
      assertEquals(observed, expectedValues)
      assert(claims.forall(_("verificationStatus").str == "Verified"))
      assert(evidence.forall(item => item("provenance").toString.contains("synthetic")))
      val id = json("queryId").str
      val replay = send(client, base.resolve("/v1/query"), token, "POST",
        Some(httpBody("synchronous")), Some("sync-independent"))
      assertEquals(replay.statusCode(), 200)
      assertEquals(ujson.read(replay.body())("queryId").str, id)
      val conflicting = send(client, base.resolve("/v1/query"), token, "POST",
        Some(httpBody("synchronous").replace("Rank researchers by publication count from 1840 to 1850", "Different question")),
        Some("sync-independent"))
      assertEquals(conflicting.statusCode(), 409)
      val explained = send(client, base.resolve(s"/v1/explain/$id"), token, "GET")
      assertEquals(explained.statusCode(), 200)
      assertEquals(ujson.read(explained.body())("explain")("verificationStatus").str, "Verified")
      val auditReadback = send(client, base.resolve(s"/v1/queries/$id/evidence"), token, "GET")
      assertEquals(auditReadback.statusCode(), 200)
      evidence.foreach { item =>
        val evidenceId = item("evidenceId").str
        val readback = send(client, base.resolve(s"/v1/evidence/${encodedPath(evidenceId)}"), token, "GET")
        assertEquals(readback.statusCode(), 200)
        val readEvidence = ujson.read(readback.body())("evidence")
        assert(!readEvidence.obj.contains("score"))
        assert(readEvidence("provenance")("sourceRecordId").str.nonEmpty)
        assertEquals(readEvidence, item)
      }
      val unauthenticated = client.send(HttpRequest.newBuilder(base.resolve(s"/v1/explain/$id"))
        .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
      assertEquals(unauthenticated.statusCode(), 401)
    }
  }

  test("HTTP audits clarification and aggregate-budget abstention outcomes") {
    withLoopback() { (client, base, token, plannerCalls) =>
      val conflictBody = httpBody("synchronous").replace("\"yearFrom\":1840", "\"yearFrom\":1841")
      val clarification = send(client, base.resolve("/v1/query"), token, "POST",
        Some(conflictBody), Some("clarification-outcome"))
      assertEquals(clarification.statusCode(), 200, sanitizeSynthetic(clarification.body()))
      val clarificationJson = ujson.read(clarification.body())
      val clarificationId = clarificationJson("queryId").str
      val clarificationAnswer = clarificationJson("answer")
      assertEquals(clarificationAnswer("disposition").str, "ClarificationRequired")
      assertEquals(clarificationAnswer("response"), Null)
      assert(clarificationAnswer("clarification").str.nonEmpty)
      val clarificationExplain = send(client, base.resolve(s"/v1/explain/$clarificationId"), token, "GET")
      assertEquals(clarificationExplain.statusCode(), 200)
      assertEquals(ujson.read(clarificationExplain.body())("explain")("verificationStatus"), Null)
      val clarificationReplay = send(client, base.resolve("/v1/query"), token, "POST",
        Some(conflictBody), Some("clarification-outcome"))
      assertEquals(clarificationReplay.statusCode(), 200)
      assertEquals(ujson.read(clarificationReplay.body())("queryId").str, clarificationId)
      assertEquals(plannerCalls.get(), 1)
    }

    val synthesisCalls = new AtomicInteger(0)
    withLoopback(synthesisCounter = Some(synthesisCalls), perStageOutputTokens = 8192) {
      (client, base, token, plannerCalls) =>
        val submitted = send(client, base.resolve("/v1/query"), token, "POST",
          Some(httpBody("synchronous")), Some("budget-abstention"))
        assertEquals(submitted.statusCode(), 200, sanitizeSynthetic(submitted.body()))
        val json = ujson.read(submitted.body())
        val queryId = json("queryId").str
        val answer = json("answer")
        assertEquals(answer("disposition").str, "Abstained")
        assertEquals(answer("reasonCode").str, "aggregate-budget-exhausted")
        assertEquals(answer("response"), Null)
        val explained = send(client, base.resolve(s"/v1/explain/$queryId"), token, "GET")
        assertEquals(explained.statusCode(), 200)
        assertEquals(ujson.read(explained.body())("explain")("verificationStatus"), Null)
        val replay = send(client, base.resolve("/v1/query"), token, "POST",
          Some(httpBody("synchronous")), Some("budget-abstention"))
        assertEquals(replay.statusCode(), 200)
        assertEquals(ujson.read(replay.body())("queryId").str, queryId)
        assertEquals(plannerCalls.get(), 1)
        assertEquals(synthesisCalls.get(), 0)
    }
  }
  test("HTTP JSON redacts credentialed synthetic provenance without changing audit bytes") {
    val auditDirectory = Files.createTempDirectory("phase10-redaction-audit-")
    val audit = new LocalRuntimeAuditStore(auditDirectory)
    val credentialedUri = "https://fixture-user:fixture-password@synthetic.example/source/path?credential=fixture-query-secret#fixture-fragment-secret"
    val embeddedUri = "https://uri-user:uri-pass@synthetic.invalid/a?q=query-leak#frag-leak"
    val malformedSerialized = """{"pw":"malformed-leak"""
    val nestedJson = Obj(
      "authorization" -> "Bearer nested-token-leak",
      "url" -> embeddedUri
    ).render()
    val quotedNestedJson = ujson.write(Str(nestedJson))
    assert(quotedNestedJson.startsWith("\"{"))
    val evidenceDisplayName = Obj(
      "apiKey" -> "api-key-leak",
      "note" -> "ordinary synthetic prose",
      "encoded" -> quotedNestedJson,
      "bad" -> malformedSerialized
    ).render()
    assert(evidenceDisplayName.length <= 256)
    val ordinaryEvidenceNote = "ordinary synthetic prose"
    val forbidden = Vector("fixture-user", "fixture-password", "fixture-query-secret", "fixture-fragment-secret",
      "api-key-leak", "nested-token-leak", "uri-user", "uri-pass", "query-leak", "frag-leak", "malformed-leak")
    def assertRedacted(json: String): Unit = forbidden.foreach(secret => assert(!json.contains(secret)))

    withLoopback(
      graphPort = Some(threeNeighborGraph(provenanceUri = Some(credentialedUri))),
      auditOverride = Some(audit),
      provenanceUri = Some(credentialedUri),
      evidenceDisplayName = Some(evidenceDisplayName)
    ) { (client, base, token, _) =>
      val synchronous = send(client, base.resolve("/v1/query"), token, "POST",
        Some(httpBody("synchronous")), Some("redaction-sync"))
      assertEquals(synchronous.statusCode(), 200, sanitizeSynthetic(synchronous.body()))
      assertRedacted(synchronous.body())
      val synchronousJson = ujson.read(synchronous.body())
      assertVerifiedAnswer(synchronousJson, synchronous.body(), "redaction synchronous result")
      val synchronousEvidence = synchronousJson("evidence")("items").arr.toVector
      val synchronousIdentity = synchronousEvidence.find { item =>
        item("evidenceType").str == "IdentityDecision" &&
          ujson.read(item("text").str)("researcherId").str ==
            "researcher:semantic-scholar:synthetic-ada-lovelace"
      }.get
      assert(synchronousIdentity("text").str.contains(ordinaryEvidenceNote))

      val accepted = send(client, base.resolve("/v1/query"), token, "POST",
        Some(httpBody("asynchronous")), Some("redaction-async"))
      assertEquals(accepted.statusCode(), 202, sanitizeSynthetic(accepted.body()))
      assertRedacted(accepted.body())
      val statusPath = ujson.read(accepted.body())("statusUrl").str
      val statusDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      var job = ujson.read(send(client, base.resolve(statusPath), token, "GET").body())
      while (Set("QUEUED", "RUNNING").contains(job("state").str) && System.nanoTime() < statusDeadline) {
        Thread.sleep(10)
        job = ujson.read(send(client, base.resolve(statusPath), token, "GET").body())
      }
      assertEquals(job("state").str, "SUCCEEDED")
      val queryId = job("queryId").str
      val beforeReads = auditFileHashes(auditDirectory)
      assert(beforeReads.nonEmpty)


      val result = send(client, base.resolve(s"$statusPath/result"), token, "GET")
      assertEquals(result.statusCode(), 200, sanitizeSynthetic(result.body()))
      assertRedacted(result.body())
      val resultJson = ujson.read(result.body())
      assertVerifiedAnswer(resultJson, result.body(), "redaction async result")
      assertEquals(resultJson("queryId").str, queryId)
      val expectedMetricClaims = Map(
        "researcher:semantic-scholar:synthetic-ada-lovelace" -> 4.0,
        "researcher:semantic-scholar:synthetic-charles-babbage" -> 3.0
      )
      val claims = resultJson("answer")("response")("claims").arr.toVector
        .flatMap(_.objOpt.flatMap(_.get("fact")).filter(_ != Null))
        .filter(_("factType").str == "Metric")
      assertEquals(claims.map(f => f("researcherId").str -> f("metricValue").num).toMap,
        expectedMetricClaims)
      val evidence = resultJson("evidence")("items").arr.toVector
      assert(evidence.forall(item => item("provenance")("sourceRecordId").str.nonEmpty))
      val identityEvidenceItems = evidence.filter(_("evidenceType").str == "IdentityDecision")
      assertEquals(identityEvidenceItems.size, 2)
      val identityEvidencePayloads = identityEvidenceItems.map(item => ujson.read(item("text").str))
      assertEquals(identityEvidencePayloads.map(_("researcherId").str).toSet, Set(
        "researcher:semantic-scholar:synthetic-ada-lovelace",
        "researcher:semantic-scholar:synthetic-charles-babbage"
      ))
      assert(identityEvidenceItems.exists(_("text").str.contains(ordinaryEvidenceNote)))
      assert(evidence.filter(_("evidenceType").str == "Metric").forall { item =>
        item("metricContext")("runId").str == "run-00000000-0000-4000-8000-000000000010"
      })

      val queryEvidence = send(client, base.resolve(s"/v1/queries/$queryId/evidence"), token, "GET")
      assertEquals(queryEvidence.statusCode(), 200)
      assertRedacted(queryEvidence.body())
      val queryEvidenceItems = ujson.read(queryEvidence.body())("evidence").arr.toVector
      assert(queryEvidenceItems.exists(item => item("evidenceType").str == "IdentityDecision" &&
        item("text").str.contains(ordinaryEvidenceNote)))
      evidence.foreach { item =>
        val id = item("evidenceId").str
        val readback = send(client, base.resolve(s"/v1/evidence/${encodedPath(id)}"), token, "GET")
        assertEquals(readback.statusCode(), 200)
        assertRedacted(readback.body())
        if item("evidenceType").str == "IdentityDecision" then {
          val readEvidence = ujson.read(readback.body())("evidence")
          val identityPayload = ujson.read(readEvidence("text").str)
          identityPayload("researcherId").str match {
            case "researcher:semantic-scholar:synthetic-ada-lovelace" =>
              assert(readEvidence("text").str.contains(ordinaryEvidenceNote))
            case "researcher:semantic-scholar:synthetic-charles-babbage" =>
              assertEquals(identityPayload("displayName").str, "Synthetic Charles Babbage")
            case other => fail(s"Unexpected synthetic identity in evidence readback: $other")
          }
        }
      }

      val explanation = send(client, base.resolve(s"/v1/explain/$queryId"), token, "GET")
      assertEquals(explanation.statusCode(), 200)
      assertRedacted(explanation.body())
      val explainJson = ujson.read(explanation.body())("explain")
      assertEquals(explainJson("queryPlan")("provenance")("runId").str,
        "run-00000000-0000-4000-8000-000000000010")
      val plannedNames = explainJson("queryPlan")("researcherNames").arr.map(_.str).toVector
      assertEquals(plannedNames.size, 2)
      assert(plannedNames.contains("Synthetic Charles Babbage"))
      assert(plannedNames.exists(_.contains(ordinaryEvidenceNote)))

      val node = send(client, base.resolve(s"/v1/graph/nodes/${encodedPath(graphAda)}"), token, "GET")
      assertEquals(node.statusCode(), 200)
      assertRedacted(node.body())
      val nodeJson = ujson.read(node.body())
      assertEquals(nodeJson("nodeId").str, graphAda)
      assertEquals(nodeJson("runId").str, "run-00000000-0000-4000-8000-000000000010")
      val neighbors = send(client, base.resolve(
        s"/v1/graph/nodes/${encodedPath(graphAda)}/neighbors?yearFrom=1840&yearTo=1850&limit=3"), token, "GET")
      assertEquals(neighbors.statusCode(), 200)
      assertRedacted(neighbors.body())
      assertEquals(ujson.read(neighbors.body())("neighbors").arr.map(_("toResearcherId").str).toVector,
        expectedSortedGraphNeighbors)
      assertEquals(auditFileHashes(auditDirectory), beforeReads)
    }
  }
  test("loopback asynchronous query has a separate durable job and result/evidence readback") {
    withLoopback(authOverride = Some(twoCallerAuth)) { (client, base, _, _) =>
      val accepted = send(client, base.resolve("/v1/query"), aliceToken, "POST",
        Some(httpBody("asynchronous")), Some("async-independent"))
      assertEquals(accepted.statusCode(), 202)
      val ack = ujson.read(accepted.body())
      val jobPath = ack("statusUrl").str
      assert(jobPath.startsWith("/v1/jobs/"))
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      var job = ujson.read(send(client, base.resolve(jobPath), aliceToken, "GET").body())
      while (job("state").str == "QUEUED" || job("state").str == "RUNNING") && System.nanoTime() < deadline do {
        Thread.sleep(10)
        job = ujson.read(send(client, base.resolve(jobPath), aliceToken, "GET").body())
      }
      assertEquals(job("state").str, "SUCCEEDED")
      val queryId = job("queryId").str
      val result = send(client, base.resolve(s"$jobPath/result"), aliceToken, "GET")
      assertEquals(result.statusCode(), 200)
      val resultJson = ujson.read(result.body())
      assertVerifiedAnswer(resultJson, result.body(), "asynchronous result")
      assertEquals(resultJson("queryId").str, queryId)
      assert(send(client, base.resolve(s"/v1/queries/$queryId/evidence"), aliceToken, "GET").statusCode() == 200)
      val resultEvidence = ujson.read(result.body())("evidence")("items").arr.toVector
      resultEvidence.foreach { item =>
        val evidenceId = item("evidenceId").str
        val readback = send(client, base.resolve(s"/v1/evidence/${encodedPath(evidenceId)}"), aliceToken, "GET")
        assertEquals(readback.statusCode(), 200)
        val readEvidence = ujson.read(readback.body())("evidence")
        assert(!readEvidence.obj.contains("score"))
        assert(readEvidence("provenance")("sourceRecordId").str.nonEmpty)
        assertEquals(readEvidence, item)
      }
      val explained = send(client, base.resolve(s"/v1/explain/$queryId"), aliceToken, "GET")
      assertEquals(explained.statusCode(), 200)
      assertEquals(ujson.read(explained.body())("explain")("verificationStatus").str, "Verified")
      assertEquals(send(client, base.resolve(jobPath), bobToken, "GET").statusCode(), 404)
      assertEquals(send(client, base.resolve(s"$jobPath/result"), bobToken, "GET").statusCode(), 404)
      assertEquals(send(client, base.resolve(s"/v1/query-results/$queryId"), bobToken, "GET").statusCode(), 404)
      assertEquals(send(client, base.resolve(s"/v1/queries/$queryId/evidence"), bobToken, "GET").statusCode(), 404)
      assertEquals(send(client, base.resolve(s"/v1/explain/$queryId"), bobToken, "GET").statusCode(), 404)
    }
  }

  test("split query, jobs, evidence and explain listeners follow configured same-host links") {
    withSplitRoles { endpoints =>
      val accepted = send(endpoints.client, endpoints.query.resolve("/v1/query"), endpoints.token,
        "POST", Some(httpBody("asynchronous")), Some("split-role-query"))
      assertEquals(accepted.statusCode(), 202)
      val ack = ujson.read(accepted.body())
      val statusUrl = URI.create(ack("statusUrl").str)
      assertEquals(statusUrl.getHost, endpoints.jobs.getHost)
      assertEquals(statusUrl.getPort, endpoints.jobs.getPort)
      assert(statusUrl.getPath.startsWith("/v1/jobs/"))

      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      var job = ujson.read(send(endpoints.client, statusUrl, endpoints.token, "GET").body())
      while (Set("QUEUED", "RUNNING").contains(job("state").str) && System.nanoTime() < deadline) {
        Thread.sleep(10)
        job = ujson.read(send(endpoints.client, statusUrl, endpoints.token, "GET").body())
      }
      assertEquals(job("state").str, "SUCCEEDED")

      val jobResultUrl = URI.create(statusUrl.toString + "/result")
      val result = send(endpoints.client, jobResultUrl, endpoints.token, "GET")
      assertEquals(result.statusCode(), 200)
      val json = ujson.read(result.body())
      assertVerifiedAnswer(json, result.body(), "split-role result")
      val expectedValues = Map(
        "researcher:semantic-scholar:synthetic-ada-lovelace" -> 4.0,
        "researcher:semantic-scholar:synthetic-charles-babbage" -> 3.0
      )
      val claims = json("answer")("response")("claims").arr.toVector
      val metricFacts = claims.flatMap(_.objOpt.flatMap(_.get("fact")).filter(_ != Null))
        .filter(_("factType").str == "Metric")
      assertEquals(metricFacts.map(f => f("researcherId").str -> f("metricValue").num).toMap,
        expectedValues)

      val evidenceUrl = URI.create(json("links")("evidence").str)
      val explainUrl = URI.create(json("links")("explain").str)
      assertEquals(evidenceUrl.getHost, endpoints.evidence.getHost)
      assertEquals(evidenceUrl.getPort, endpoints.evidence.getPort)
      assertEquals(explainUrl.getHost, endpoints.explain.getHost)
      assertEquals(explainUrl.getPort, endpoints.explain.getPort)
      assertEquals(send(endpoints.client, evidenceUrl, endpoints.token, "GET").statusCode(), 200)
      val evidenceItems = json("evidence")("items").arr.toVector
      evidenceItems.foreach { item =>
        val evidenceId = item("evidenceId").str
        val itemUrl = endpoints.evidence.resolve(s"/v1/evidence/${encodedPath(evidenceId)}")
        val readback = send(endpoints.client, itemUrl, endpoints.token, "GET")
        assertEquals(readback.statusCode(), 200)
        val readEvidence = ujson.read(readback.body())("evidence")
        assert(!readEvidence.obj.contains("score"))
        assert(readEvidence("provenance")("sourceRecordId").str.nonEmpty)
        assertEquals(readEvidence, item)
      }
      val explanation = send(endpoints.client, explainUrl, endpoints.token, "GET")
      assertEquals(explanation.statusCode(), 200)
      assertEquals(ujson.read(explanation.body())("explain")("verificationStatus").str, "Verified")

      val jobId = job("jobId").str
      val queryId = json("queryId").str
      assertEquals(send(endpoints.client, endpoints.query.resolve(s"/v1/jobs/$jobId"),
        endpoints.token, "GET").statusCode(), 404)
      assertEquals(send(endpoints.client, endpoints.query.resolve(s"/v1/evidence/${encodedPath(evidenceItems.head("evidenceId").str)}"),
        endpoints.token, "GET").statusCode(), 404)
      assertEquals(send(endpoints.client, endpoints.query.resolve(s"/v1/explain/$queryId"),
        endpoints.token, "GET").statusCode(), 404)

      val callsBeforeMissingLinks = endpoints.plannerCalls.get()
      assertEquals(send(endpoints.client, endpoints.missingLinksQuery.resolve("/readyz"),
        endpoints.token, "GET").statusCode(), 503)
      val unreadySubmit = send(endpoints.client, endpoints.missingLinksQuery.resolve("/v1/query"),
        endpoints.token, "POST", Some(httpBody("asynchronous")), Some("missing-link-query"))
      assertEquals(unreadySubmit.statusCode(), 503)
      assertEquals(endpoints.plannerCalls.get(), callsBeforeMissingLinks)
    }
  }

  test("graph HTTP pagination binds cursor to caller, node, window, limit and supported filters") {
    withLoopback(graphPort = Some(threeNeighborGraph()), authOverride = Some(twoCallerAuth)) {
      (client, base, _, _) =>
        val prefix = s"/v1/graph/nodes/${encodedPath(graphAda)}/neighbors"
        val first = send(client, base.resolve(prefix + "?yearFrom=1840&yearTo=1850&limit=1"), aliceToken, "GET")
        assertEquals(first.statusCode(), 200)
        val firstJson = ujson.read(first.body())
        assertEquals(firstJson("neighbors").arr.size, 1)
        assertEquals(firstJson("neighbors")(0)("toResearcherId").str, expectedSortedGraphNeighbors(0))
        val cursor = firstJson("nextCursor").str
        assert(cursor.nonEmpty)
        val nextQuery = s"?yearFrom=1840&yearTo=1850&limit=1&cursor=${encodedPath(cursor)}"
        val second = send(client, base.resolve(prefix + nextQuery), aliceToken, "GET")
        assertEquals(second.statusCode(), 200, s"Cursor continuation rejected: ${sanitizeSynthetic(second.body())}; cursor=${cursorDiagnostic(cursor)}")
        val secondJson = ujson.read(second.body())
        assertEquals(secondJson("neighbors").arr.size, 1)
        assertEquals(secondJson("neighbors")(0)("toResearcherId").str, expectedSortedGraphNeighbors(1))
        assert(firstJson("nextCursor").str != secondJson("nextCursor").str)
        assertEquals(firstJson("pageHasMore").bool, true)
        assertEquals(secondJson("pageHasMore").bool, true)
        val third = send(client, base.resolve(prefix + s"?yearFrom=1840&yearTo=1850&limit=1&cursor=${encodedPath(secondJson("nextCursor").str)}"), aliceToken, "GET")
        assertEquals(third.statusCode(), 200, s"Third cursor page rejected: ${sanitizeSynthetic(third.body())}")
        val thirdJson = ujson.read(third.body())
        assertEquals(thirdJson("neighbors").arr.size, 1)
        assertEquals(thirdJson("neighbors")(0)("toResearcherId").str, expectedSortedGraphNeighbors(2))
        assertEquals(thirdJson("pageHasMore").bool, false)
        assertEquals(thirdJson("complete").bool, true)
        assertEquals(thirdJson("nextCursor"), Null)

        val tampered = (if (cursor.head == 'A') "B" else "A") + cursor.drop(1)
        assertEquals(send(client, base.resolve(prefix + s"?yearFrom=1840&yearTo=1850&limit=1&cursor=${encodedPath(tampered)}"), aliceToken, "GET").statusCode(), 400)
        assertEquals(send(client, base.resolve(prefix + s"?yearFrom=1840&yearTo=1850&limit=2&cursor=${encodedPath(cursor)}"), aliceToken, "GET").statusCode(), 400)
        assertEquals(send(client, base.resolve(s"/v1/graph/nodes/${encodedPath(graphNeighbors.head)}/neighbors?yearFrom=1840&yearTo=1850&limit=1&cursor=${encodedPath(cursor)}"), aliceToken, "GET").statusCode(), 400)
        assertEquals(send(client, base.resolve(prefix + s"?yearFrom=1841&yearTo=1850&limit=1&cursor=${encodedPath(cursor)}"), aliceToken, "GET").statusCode(), 400)
        assertEquals(send(client, base.resolve(prefix + nextQuery), bobToken, "GET").statusCode(), 400)
        assertEquals(send(client, base.resolve(s"/v1/graph/nodes/${encodedPath(graphAda)}"), aliceToken, "GET").statusCode(), 200)
        assertEquals(send(client, base.resolve(prefix + "?yearFrom=1840&yearTo=1850&limit=1&depth=2"), aliceToken, "GET").statusCode(), 422)
        assertEquals(send(client, base.resolve(prefix + "?yearFrom=1840&yearTo=1850&limit=1&edgeTypes=AUTHORED"), aliceToken, "GET").statusCode(), 422)
    }
  }

  test("health remains available while unconfigured or unready roles fail readiness and protected work") {
    withLoopback(ready = false, includeGraph = false) { (client, base, token, _) =>
      assertEquals(send(client, base.resolve("/healthz"), token, "GET").statusCode(), 200)
      assertEquals(send(client, base.resolve("/readyz"), token, "GET").statusCode(), 503)
      assertEquals(send(client, base.resolve("/v1/graph/nodes/researcher%3Asemantic-scholar%3Asynthetic-ada-lovelace"), token, "GET").statusCode(), 503)
      val malformedCorrelation = client.send(HttpRequest.newBuilder(base.resolve("/healthz"))
        .header("X-Trace-Id", "not a valid id").GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
      assertEquals(malformedCorrelation.statusCode(), 400)
      assert(malformedCorrelation.headers().firstValue("X-Trace-Id").isPresent)
      assert(malformedCorrelation.headers().firstValue("X-Request-Id").isPresent)
      assertEquals(ujson.read(malformedCorrelation.body())("traceId").str,
        malformedCorrelation.headers().firstValue("X-Trace-Id").get())
    }
    withLoopback(mode = "unconfigured") { (client, base, token, _) =>
      assertEquals(send(client, base.resolve("/healthz"), token, "GET").statusCode(), 200)
      assertEquals(send(client, base.resolve("/readyz"), token, "GET").statusCode(), 503)
      assertEquals(send(client, base.resolve("/v1/graph/nodes/researcher%3Asemantic-scholar%3Asynthetic-ada-lovelace"), token, "GET").statusCode(), 503)
    }
  }

  test("HTTP enforces request body and response byte ceilings with bounded error envelopes") {
    withLoopback(graphPort = Some(threeNeighborGraph(largeSupportIds = true)), maxResponseBytes = 1024) {
      (client, base, token, _) =>
      val oversized = body() + (" " * 70000)
      val tooLarge = send(client, base.resolve("/v1/query"), token, "POST",
        Some(oversized), Some("oversized-body"))
      assertEquals(tooLarge.statusCode(), 413)
      assert(ujson.read(tooLarge.body())("error").str == "REQUEST_TOO_LARGE")

      val response = send(client, base.resolve(s"/v1/graph/nodes/${encodedPath(graphAda)}/neighbors?yearFrom=1840&yearTo=1850&limit=3"),
        token, "GET")
      assertEquals(response.statusCode(), 500)
      assert(response.body().getBytes(StandardCharsets.UTF_8).length <= 1024)
      assertEquals(ujson.read(response.body())("error").str, "RESPONSE_TOO_LARGE")
    }
  }

  test("audit persistence failure never returns an answer body") {
    val failedAudit = new RuntimeAuditPort {
      def append(record: RuntimeAuditRecord): Either[StorageFailure, AuditReceipt] =
        Left(StorageFailure("SyntheticAuditFailure", "test failure", retryable = false))
      def read(receipt: AuditReceipt): Either[StorageFailure, RuntimeAuditRecord] =
        Left(StorageFailure("SyntheticAuditFailure", "test failure", retryable = false))
    }
    withLoopback(auditOverride = Some(failedAudit)) { (client, base, token, _) =>
      val response = send(client, base.resolve("/v1/query"), token, "POST",
        Some(httpBody("synchronous")), Some("audit-must-fail"))
      assert(response.statusCode() >= 400)
      assert(!ujson.read(response.body()).obj.contains("answer"))
    }
  }

  test("concurrent identical HTTP submissions execute the real workflow once") {
    withLoopback() { (client, base, token, executions) =>
      val ready = new CountDownLatch(1)
      val start = new CountDownLatch(1)
      val pool = Executors.newFixedThreadPool(2)
      try {
        val submits = Vector.fill(2) { pool.submit(() => {
          ready.countDown()
          start.await(2, TimeUnit.SECONDS)
          send(client, base.resolve("/v1/query"), token, "POST",
            Some(httpBody("synchronous")), Some("concurrent-identical"))
        }) }
        assert(ready.await(2, TimeUnit.SECONDS))
        start.countDown()
        val responses = submits.map(_.get(8, TimeUnit.SECONDS))
        assert(responses.forall(r => Set(200, 202).contains(r.statusCode())))
        val ids = responses.map(r => ujson.read(r.body())("queryId").str).distinct
        assertEquals(ids.size, 1)
        assertEquals(executions.get(), 1)
        val result = send(client, base.resolve(s"/v1/query-results/${ids.head}"), token, "GET")
        assertEquals(result.statusCode(), 200)
      } finally {
        pool.shutdownNow()
        pool.awaitTermination(2, TimeUnit.SECONDS)
      }
    }
  }

  test("state capacity reserves a full lifecycle and preserves completed reads at the cap") {
    val providerStarted = new CountDownLatch(1)
    val releaseProvider = new CountDownLatch(1)
    withLoopback(providerGate = Some(providerStarted -> releaseProvider), stateMaxEvents = 3) {
      (client, base, token, executions) =>
        var jobPath = ""
        try {
          val accepted = send(client, base.resolve("/v1/query"), token, "POST",
            Some(httpBody("asynchronous")), Some("capacity-first"))
          assertEquals(accepted.statusCode(), 202)
          assert(providerStarted.await(2, TimeUnit.SECONDS))
          val ack = ujson.read(accepted.body())
          jobPath = ack("statusUrl").str
          val rejected = send(client, base.resolve("/v1/query"), token, "POST",
            Some(httpBody("asynchronous")), Some("capacity-second"))
          assertEquals(rejected.statusCode(), 429)
          assertEquals(ujson.read(rejected.body())("error").str, "STATE_CAPACITY_EXCEEDED")
          assertEquals(executions.get(), 1)
        } finally releaseProvider.countDown()
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        var job = ujson.read(send(client, base.resolve(jobPath), token, "GET").body())
        while (Set("QUEUED", "RUNNING").contains(job("state").str) && System.nanoTime() < deadline) {
          Thread.sleep(10)
          job = ujson.read(send(client, base.resolve(jobPath), token, "GET").body())
        }
        assertEquals(job("state").str, "SUCCEEDED")
        val result = send(client, base.resolve(s"$jobPath/result"), token, "GET")
        assertEquals(result.statusCode(), 200)
        val response = ujson.read(result.body())
        assertVerifiedAnswer(response, result.body(), "capacity result")
        val queryId = response("queryId").str
        val facts = response("answer")("response")("claims").arr.toVector
          .flatMap(_.objOpt.flatMap(_.get("fact")).filter(_ != Null))
          .filter(_("factType").str == "Metric")
          .map(f => f("researcherId").str -> f("metricValue").num).toMap
        assertEquals(facts, Map(
          "researcher:semantic-scholar:synthetic-ada-lovelace" -> 4.0,
          "researcher:semantic-scholar:synthetic-charles-babbage" -> 3.0
        ))
        val evidence = response("evidence")("items").arr.toVector
        evidence.foreach { item =>
          val id = item("evidenceId").str
          val served = send(client, base.resolve(s"/v1/evidence/${encodedPath(id)}"), token, "GET")
          assertEquals(served.statusCode(), 200)
          assertEquals(ujson.read(served.body())("evidence"), item)
        }
        val replay = send(client, base.resolve("/v1/query"), token, "POST",
          Some(httpBody("asynchronous")), Some("capacity-first"))
        assertEquals(replay.statusCode(), 200)
        assertEquals(ujson.read(replay.body())("queryId").str, queryId)
        assertEquals(executions.get(), 1)
    }
  }

  test("asynchronous status and result remain pending until the workflow completes") {
    val providerStarted = new CountDownLatch(1)
    val releaseProvider = new CountDownLatch(1)
    withLoopback(providerGate = Some(providerStarted -> releaseProvider)) { (client, base, token, _) =>
      var jobPath = ""
      try {
        val accepted = send(client, base.resolve("/v1/query"), token, "POST",
          Some(httpBody("asynchronous")), Some("poll-before-complete"))
        assertEquals(accepted.statusCode(), 202)
        assert(providerStarted.await(2, TimeUnit.SECONDS))
        val ack = ujson.read(accepted.body())
        jobPath = ack("statusUrl").str
        val status = ujson.read(send(client, base.resolve(jobPath), token, "GET").body())
        assert(Set("QUEUED", "RUNNING").contains(status("state").str))
        assertEquals(send(client, base.resolve(s"$jobPath/result"), token, "GET").statusCode(), 409)
      } finally releaseProvider.countDown()
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      var job = ujson.read(send(client, base.resolve(jobPath), token, "GET").body())
      while (Set("QUEUED", "RUNNING").contains(job("state").str) && System.nanoTime() < deadline) {
        Thread.sleep(10)
        job = ujson.read(send(client, base.resolve(jobPath), token, "GET").body())
      }
      assertEquals(job("state").str, "SUCCEEDED")
    }
  }

  test("expired synchronous work is uncertain and an idempotent retry cannot start a duplicate") {
    val providerStarted = new CountDownLatch(1)
    val releaseProvider = new CountDownLatch(1)
    val clock = new MutableClock(Instant.now().plusSeconds(5))
    withLoopback(authOverride = Some(twoCallerAuth),
      providerGate = Some(providerStarted -> releaseProvider), clock = clock,
      syncDeadlineMillis = 200) { (client, base, _, executions) =>
      val pool = Executors.newSingleThreadExecutor()
      try {
        val pending = pool.submit(() => send(client, base.resolve("/v1/query"), aliceToken, "POST",
          Some(httpBody("synchronous")), Some("uncertain-once")))
        assert(providerStarted.await(3, TimeUnit.SECONDS))
        clock.advance(Duration.ofSeconds(1))
        val timedOut = pending.get(3, TimeUnit.SECONDS)
        assertEquals(timedOut.statusCode(), 504)
        val timeoutJson = ujson.read(timedOut.body())
        assertEquals(timeoutJson("error").str, "OUTCOME_UNCERTAIN")
        assertEquals(timeoutJson("traceId").str,
          timedOut.headers().firstValue("X-Trace-Id").orElse("missing-trace-id"))
        val resource = timeoutJson("resource")
        val queryId = resource("queryId").str
        val jobId = resource("jobId").str
        val statusUrl = resource("statusUrl").str
        assert(queryId.startsWith("query:"))
        assert(jobId.startsWith("job-"))
        assert(statusUrl.endsWith(s"/v1/jobs/$jobId"))
        val status = send(client, base.resolve(statusUrl), aliceToken, "GET")
        assertEquals(status.statusCode(), 200)
        assertEquals(ujson.read(status.body())("state").str, "UNCERTAIN")
        assertEquals(send(client, base.resolve(statusUrl), bobToken, "GET").statusCode(), 404)

        val replay = send(client, base.resolve("/v1/query"), aliceToken, "POST",
          Some(httpBody("synchronous")), Some("uncertain-once"))
        assertEquals(replay.statusCode(), 504)
        val replayJson = ujson.read(replay.body())
        assertEquals(replayJson("error").str, "OUTCOME_UNCERTAIN")
        assertEquals(replayJson("resource")("queryId").str, queryId)
        assertEquals(replayJson("resource")("jobId").str, jobId)
        assertEquals(replayJson("resource")("statusUrl").str, statusUrl)
        assertEquals(replayJson("traceId").str,
          replay.headers().firstValue("X-Trace-Id").orElse("missing-trace-id"))

        val conflict = send(client, base.resolve("/v1/query"), aliceToken, "POST",
          Some(httpBody("synchronous").replace("Rank researchers by publication count from 1840 to 1850", "Different question")),
          Some("uncertain-once"))
        assertEquals(conflict.statusCode(), 409)
        assert(!ujson.read(conflict.body()).obj.contains("resource"))
        assertEquals(executions.get(), 1)
      } finally {
        releaseProvider.countDown()
        pool.shutdownNow()
        pool.awaitTermination(2, TimeUnit.SECONDS)
      }
    }
  }

  test("request logs contain bounded metadata without bearer, query, or idempotency values") {
    withLoopback() { (client, base, token, _) =>
      val logger = Logger.getLogger("edu.uic.scholarchain.services.Api")
      val records = new ConcurrentLinkedQueue[String]()
      val handler = new Handler {
        def publish(record: LogRecord): Unit = { records.add(record.getMessage); () }
        def flush(): Unit = ()
        def close(): Unit = ()
      }
      handler.setLevel(Level.ALL)
      logger.addHandler(handler)
      try {
        val response = send(client, base.resolve("/v1/query"), token, "POST",
          Some(httpBody("synchronous").replace("Rank researchers by publication count from 1840 to 1850", "PRIVATE QUESTION MARKER")),
          Some("private-idempotency-marker"))
        assertEquals(response.statusCode(), 200)
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1)
        while (records.isEmpty && System.nanoTime() < deadline) Thread.sleep(10)
        val log = records.toArray.toVector.mkString("\n")
        assert(log.contains("event=api_request"))
        assert(log.contains("route=query"))
        assert(!log.contains(token))
        assert(!log.contains("PRIVATE QUESTION MARKER"))
        assert(!log.contains("private-idempotency-marker"))
      } finally logger.removeHandler(handler)
    }
  }

  test("correlation IDs never echo bearer, proxy, or cookie credentials") {
    withLoopback() { (_, base, token, _) =>
      final case class LocalResponse(
          status: Int,
          body: String,
          headers: String,
          traceId: String,
          requestId: String
      )
      val logger = Logger.getLogger("edu.uic.scholarchain.services.Api")
      val records = new ConcurrentLinkedQueue[String]()
      val handler = new Handler {
        def publish(record: LogRecord): Unit = { records.add(record.getMessage); () }
        def flush(): Unit = ()
        def close(): Unit = ()
      }
      handler.setLevel(Level.ALL)
      logger.addHandler(handler)
      def rawGet(path: String, headers: Vector[(String, String)]): LocalResponse = {
        val socket = new java.net.Socket()
        socket.connect(new java.net.InetSocketAddress("127.0.0.1", base.getPort), 5000)
        socket.setSoTimeout(10000)
        try {
          val requestHeaders = Vector(
            "Host" -> s"127.0.0.1:${base.getPort}",
            "Connection" -> "close",
            "Accept" -> "application/json"
          ) ++ headers
          val request = (s"GET $path HTTP/1.1\r\n" +
            requestHeaders.map { case (name, value) => s"$name: $value\r\n" }.mkString + "\r\n")
            .getBytes(StandardCharsets.UTF_8)
          socket.getOutputStream.write(request)
          socket.getOutputStream.flush()
          val responseText = new String(socket.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
          val separator = "\r\n\r\n"
          val boundary = responseText.indexOf(separator)
          assert(boundary >= 0, "loopback HTTP response must include a header/body boundary")
          val headerText = responseText.substring(0, boundary)
          val headerLines = headerText.split("\r\n").toVector
          val status = headerLines.headOption.toVector.flatMap(_.split(" ").lift(1)).head.toInt
          def header(name: String): String = headerLines.drop(1)
            .find(_.takeWhile(_ != ':').equalsIgnoreCase(name))
            .map(_.dropWhile(_ != ':').drop(1).trim).getOrElse("")
          LocalResponse(status, responseText.substring(boundary + separator.length), headerText,
            header("X-Trace-Id"), header("X-Request-Id"))
        } finally socket.close()
      }
      val presentedSecrets = Vector(
        token,
        "sh0rtTok",
        "phase10-invalid-bearer-secret-0123456789",
        "duplicate-auth-secret-0123456789",
        "proxy-credential-secret-0123456789",
        "cookie-credential-secret-0123456789"
      )
      def assertNoCredentialLeak(response: LocalResponse): Unit = {
        val observed = Vector(response.body, response.headers, response.traceId, response.requestId)
        presentedSecrets.foreach(secret => observed.foreach(value => assert(!value.contains(secret))))
      }
      def assertSafeCorrelation400(
          response: LocalResponse,
          unsafeTrace: Option[String] = None,
          unsafeRequest: Option[String] = None
      ): Unit = {
        assertEquals(response.status, 400)
        val json = ujson.read(response.body)
        assertEquals(json("error").str, "INVALID_CORRELATION_ID")
        assert(response.traceId.nonEmpty && response.requestId.nonEmpty)
        assertEquals(json("traceId").str, response.traceId)
        unsafeTrace.foreach { value =>
          assertNotEquals(response.traceId, value)
          assert(response.traceId.startsWith("trace-"))
        }
        unsafeRequest.foreach { value =>
          assertNotEquals(response.requestId, value)
          assert(response.requestId.startsWith("request-"))
        }
        assertNoCredentialLeak(response)
      }
      try {
        val normalTrace = "safe-trace-phase10-001"
        val normalRequest = "safe-request-phase10-001"
        val normal = rawGet("/healthz", Vector(
          "X-Trace-Id" -> normalTrace, "X-Request-Id" -> normalRequest))
        assertEquals(normal.status, 200)
        assertEquals(normal.traceId, normalTrace)
        assertEquals(normal.requestId, normalRequest)
        assertEquals(ujson.read(normal.body)("traceId").str, normalTrace)
        assertSafeCorrelation400(rawGet("/healthz", Vector(
          "X-Trace-Id" -> token, "X-Request-Id" -> "safe-request-configured-token-trace")),
          unsafeTrace = Some(token))
        assertSafeCorrelation400(rawGet("/healthz", Vector(
          "X-Trace-Id" -> "safe-trace-configured-token-request", "X-Request-Id" -> token)),
          unsafeRequest = Some(token))
        val configuredTokenPrefix = s"public-$token"
        assertSafeCorrelation400(rawGet("/healthz", Vector(
          "X-Trace-Id" -> configuredTokenPrefix, "X-Request-Id" -> "safe-request-configured-prefix")),
          unsafeTrace = Some(configuredTokenPrefix))
        assertSafeCorrelation400(rawGet("/metrics", Vector(
          "X-Trace-Id" -> token, "X-Request-Id" -> "safe-request-protected-no-auth")),
          unsafeTrace = Some(token))
        val shortBearer = "sh0rtTok"
        assertSafeCorrelation400(rawGet("/metrics", Vector(
          "Authorization" -> s"Bearer $shortBearer", "X-Trace-Id" -> shortBearer,
          "X-Request-Id" -> "safe-request-short-component")), unsafeTrace = Some(shortBearer))

        assertSafeCorrelation400(rawGet("/metrics", Vector(
          "Authorization" -> s"Bearer $token", "X-Trace-Id" -> token,
          "X-Request-Id" -> "safe-request-valid-token-trace")), unsafeTrace = Some(token))
        val prefixedRequestId = s"req-$token"
        assertSafeCorrelation400(rawGet("/metrics", Vector(
          "Authorization" -> s"Bearer $token", "X-Trace-Id" -> "safe-trace-valid-token-prefix",
          "X-Request-Id" -> prefixedRequestId)), unsafeRequest = Some(prefixedRequestId))
        val invalidBearer = "phase10-invalid-bearer-secret-0123456789"
        assertSafeCorrelation400(rawGet("/metrics", Vector(
          "Authorization" -> s"Bearer $invalidBearer", "X-Trace-Id" -> invalidBearer,
          "X-Request-Id" -> "safe-request-invalid-token-trace")), unsafeTrace = Some(invalidBearer))

        val duplicate = rawGet("/metrics", Vector(
          "Authorization" -> s"Bearer $token",
          "Authorization" -> "Bearer duplicate-auth-secret-0123456789",
          "X-Trace-Id" -> "safe-trace-duplicate-auth",
          "X-Request-Id" -> "safe-request-duplicate-auth"))
        assertEquals(duplicate.status, 400)
        assertEquals(ujson.read(duplicate.body)("error").str, "INVALID_AUTH_HEADER")
        assertNoCredentialLeak(duplicate)

        val proxySecret = "proxy-credential-secret-0123456789"
        val proxyRequestId = s"req-$proxySecret"
        assertSafeCorrelation400(rawGet("/metrics", Vector(
          "Authorization" -> s"Bearer $token", "Proxy-Authorization" -> s"Basic $proxySecret",
          "X-Trace-Id" -> "safe-trace-proxy", "X-Request-Id" -> proxyRequestId)),
          unsafeRequest = Some(proxyRequestId))
        val cookieSecret = "cookie-credential-secret-0123456789"
        val cookieTraceId = s"trace-$cookieSecret"
        assertSafeCorrelation400(rawGet("/metrics", Vector(
          "Authorization" -> s"Bearer $token", "Cookie" -> s"session=$cookieSecret",
          "X-Trace-Id" -> cookieTraceId, "X-Request-Id" -> "safe-request-cookie")),
          unsafeTrace = Some(cookieTraceId))

        val logged = records.toArray.toVector.mkString("\n")
        assert(logged.contains("event=api_request"))
        presentedSecrets.foreach(secret => assert(!logged.contains(secret)))
      } finally logger.removeHandler(handler)
    }
  }
  test("async deadline cancels unobserved planner work before it can start synthesis") {
    val providerStarted = new CountDownLatch(1)
    val releaseProvider = new CountDownLatch(1)
    val synthesisCalls = new AtomicInteger(0)
    val clock = new MutableClock(Instant.now().plusSeconds(5))
    withLoopback(providerGate = Some(providerStarted -> releaseProvider),
      interruptibleProviderGate = true, synthesisCounter = Some(synthesisCalls),
      clock = clock, asyncDeadlineMillis = 200) { (client, base, token, plannerCalls) =>
      var jobPath = ""
      try {
        val accepted = send(client, base.resolve("/v1/query"), token, "POST",
          Some(httpBody("asynchronous")), Some("async-deadline-no-poll"))
        assertEquals(accepted.statusCode(), 202)
        val ack = ujson.read(accepted.body())
        jobPath = ack("statusUrl").str
        assert(providerStarted.await(2, TimeUnit.SECONDS))
        // Do not poll the job while its deadline expires.
        clock.advance(Duration.ofSeconds(1))
        Thread.sleep(300)
      } finally releaseProvider.countDown()
      val status = send(client, base.resolve(jobPath), token, "GET")
      if (status.statusCode() == 200) assertEquals(ujson.read(status.body())("state").str, "UNCERTAIN")
      else assertEquals(status.statusCode(), 504)
      val result = send(client, base.resolve(s"$jobPath/result"), token, "GET")
      assertEquals(result.statusCode(), 504)
      val replay = send(client, base.resolve("/v1/query"), token, "POST",
        Some(httpBody("asynchronous")), Some("async-deadline-no-poll"))
      assertEquals(replay.statusCode(), 504)
      assertEquals(ujson.read(replay.body())("error").str, "OUTCOME_UNCERTAIN")
      assertEquals(plannerCalls.get(), 1)
      assertEquals(synthesisCalls.get(), 0)
    }
  }

  test("a completed evidence ID cannot be rebound to conflicting bytes") {
    val store = new LocalServiceStateStore(Files.createTempDirectory("phase10-evidence-identity-"))
    val now = Instant.now()
    val evidenceId = "evidence:" + ("f" * 64)
    val firstEvidence = Obj("evidenceId" -> evidenceId, "value" -> "frozen-first-payload")
    val secondEvidence = Obj("evidenceId" -> evidenceId, "value" -> "conflicting-payload")
    def reserve(key: String, suffix: String): String = {
      val result = store.reserve("caller-evidence", "query", key,
        if (key == "evidence-first") "a" * 64 else "b" * 64,
        s"query-$suffix", s"job-$suffix", now, now.plusSeconds(60))
      assert(result.isInstanceOf[ReserveResult.Created])
      s"job-$suffix"
    }
    def running(job: String): Unit = assert(store.transition("caller-evidence", job,
      StoredJobState.Queued, StoredJobState.Running, now.plusSeconds(1)).isInstanceOf[TransitionResult.Updated])
    val firstJob = reserve("evidence-first", "first")
    running(firstJob)
    val firstCompletion = StoredCompletion(Obj("status" -> "complete"), Map(evidenceId -> firstEvidence))
    assert(store.transition("caller-evidence", firstJob, StoredJobState.Running,
      StoredJobState.Succeeded, now.plusSeconds(2), Some(firstCompletion)).isInstanceOf[TransitionResult.Updated])
    val secondJob = reserve("evidence-second", "second")
    running(secondJob)
    val secondCompletion = StoredCompletion(Obj("status" -> "complete"), Map(evidenceId -> secondEvidence))
    assertEquals(store.transition("caller-evidence", secondJob, StoredJobState.Running,
      StoredJobState.Succeeded, now.plusSeconds(2), Some(secondCompletion)), TransitionResult.Conflict)
    assertEquals(store.getJob("caller-evidence", secondJob).toOption.flatten.map(_.state),
      Some(StoredJobState.Running))
    assertEquals(store.getJob("caller-evidence", firstJob).toOption.flatten.map(_.state),
      Some(StoredJobState.Succeeded))
    assertEquals(store.readEvidence("caller-evidence", evidenceId).toOption.flatten, Some(firstEvidence))
  }
}
