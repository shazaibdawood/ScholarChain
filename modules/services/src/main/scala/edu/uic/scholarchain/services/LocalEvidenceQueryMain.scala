package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path}
import java.time.{Duration, Instant}
import java.net.{InetSocketAddress, URI}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, Executors, Semaphore}
import scala.util.control.NonFatal
import ujson.*
import upickle.default.writeJs

/** Local, bounded composition of the production RAG workflow over explicitly supplied
  * module-owned real-data read ports. This is deliberately separate from
  * LocalFixtureComposition: it never creates synthetic records or a scripted model response.
  */
object LocalEvidenceQueryMain {
  private final case class AppConfig(
      data: Obj,
      semantic: Obj,
      model: Obj,
      miniLm: Obj,
      service: Obj
  )

  def main(args: Array[String]): Unit = {
    try {
      require(args.length == 2 && args(0) == "--config", "usage: LocalEvidenceQueryMain --config <json>")
      val configPath = Path.of(args(1))
      val configBytes = readBounded(configPath, 64 * 1024)
      val configText = new String(configBytes, StandardCharsets.UTF_8)
      require(StrictJsonPreflight.validate(configText, maxDepth = 8).isRight, "config-json-invalid")
      val root = ujson.read(configText) match {
        case value: Obj => value
        case _ => throw new IllegalArgumentException("config-object-required")
      }
      require(root.obj.keySet == Set("schema", "data", "semantic", "model", "minilm", "service"), "config-fields-invalid")
      require(root("schema") == Str("scholarchain.local-real-query.v1"), "config-schema-invalid")
      val config = AppConfig(
      section(root, "data", Set("papersPath", "papersSha256", "worksPath", "worksSha256", "sourceHash", "runId", "sourceSnapshot", "policyVersion", "identityResolutionHash", "policyHash", "codeHash", "buildHash", "windowStart", "windowEnd")),
        section(root, "semantic", Set("indexPath", "indexSha256", "textRoot", "maxEntries", "maxTotalTextBytes")),
        section(root, "model", Set("endpoint", "modelId")),
        section(root, "minilm", Set("prlimitExecutable", "prlimitSha256", "pythonExecutable", "workerScript", "workerScriptSha256", "assetRoot", "workingDirectory", "processTimeoutMillis", "maxRequestBytes", "maxResponseBytes", "maxStderrBytes", "maximumMemoryBytes", "maximumWorkerCpuSeconds", "maximumWorkerProcesses")),
        section(root, "service", Set("bindHost", "port", "outputDirectory", "stageDeadlineSeconds", "maxResults", "maxEvidenceItems", "maxEvidenceBytes"))
      )
      val paths = checkedInputs(config)
      val outputBase = prepareOutputDirectory(Path.of(str(config.service, "outputDirectory")))
      val modelTraceDirectory = outputBase.resolve("model-calls")
      Files.createDirectories(modelTraceDirectory)
      require(!Files.isSymbolicLink(modelTraceDirectory), "model-trace-directory-symlink-refused")
      val run = RunProvenance(
        str(config.data, "runId"), str(config.data, "sourceSnapshot"), str(config.data, "policyVersion"),
        Some(s"${int(config.data, "windowStart")}-${int(config.data, "windowEnd")}"),
        Some(int(config.data, "windowStart")), Some(int(config.data, "windowEnd")),
        str(config.data, "papersSha256"), str(config.data, "identityResolutionHash"),
        str(config.data, "policyHash"), str(config.data, "codeHash"), str(config.data, "buildHash")
      )
      val cohort = new LocalCohortReadAdapter(paths.papers, run)
      val cohortRoot = ujson.read(new String(readBounded(paths.papers, 8L * 1024 * 1024), StandardCharsets.UTF_8))
      val cohortSchema = cohortRoot("schema").str
      val isCrossref = cohortSchema == "bounded-real-collaboration-papers-v1"
      val isDblp = cohortSchema == "bounded-real-dblp-collaboration-papers-v1"
      require(isCrossref || isDblp, "unsupported-local-cohort-schema")
      val recordCount = cohortRoot("records").arr.size
      val cohortLabel = if isCrossref then "Crossref" else "DBLP"
      val cohortDataset = if isCrossref then "Crossref acquired DOI records" else "DBLP bounded work records"
      val miniLmBinding = MiniLmWorkerBinding(
        Path.of(str(config.miniLm, "prlimitExecutable")), str(config.miniLm, "prlimitSha256"),
        Path.of(str(config.miniLm, "pythonExecutable")), Path.of(str(config.miniLm, "workerScript")),
        Path.of(str(config.miniLm, "assetRoot")), Path.of(str(config.miniLm, "workingDirectory")),
        str(config.miniLm, "workerScriptSha256"), long(config.miniLm, "processTimeoutMillis"),
        int(config.miniLm, "maxRequestBytes"), int(config.miniLm, "maxResponseBytes"),
        int(config.miniLm, "maxStderrBytes"), long(config.miniLm, "maximumMemoryBytes"),
        int(config.miniLm, "maximumWorkerCpuSeconds"), int(config.miniLm, "maximumWorkerProcesses")
      )
      val embeddings = ProductionMiniLmProcessEmbeddingProvider.create(miniLmBinding)
      val retriever = LocalCosineSemanticRetriever.load(
        paths.index, paths.textRoot, embeddings.model, embeddings.settings,
        int(config.semantic, "maxEntries"), long(config.semantic, "maxTotalTextBytes")
      )
      val semantic = new SemanticContextAgent(
        new StorageQueryEmbeddingProvider(embeddings, embeddings.model, embeddings.settings),
        retriever,
        embeddings.model,
        embeddings.settings,
        maxResultsPerRoute = 2,
        maxTotalTextBytes = long(config.semantic, "maxTotalTextBytes")
      )
      val modelId = str(config.model, "modelId")
      val localModel = new LocalOllamaModelProvider(
        URI.create(str(config.model, "endpoint")), modelId,
        maxPathDepthLimit = 5,
        traceDirectory = Some(modelTraceDirectory)
      )
      val provenance = Provenance(
        (if isCrossref then SourceType.Crossref else SourceType.Dblp), s"bounded-$recordCount-record-$cohortLabel-cohort", run.runId, run.sourceSnapshot,
        Some(paths.papers.toUri.toString), Schema.Current, run.runId,
        "local-exact-name-cohort-and-phase8-title-author-semantic-retrieval",
        run.policyVersion, Vector(run.sourceHash, run.identityResolutionHash, run.policyHash, run.codeHash),
        Instant.now().toString
      )
      val source = ReadBindings(
        run, provenance, cohort, cohort, cohort, cohort,
        Obj(
          "kind" -> (if isCrossref then "bounded-real-crossref-doi-cohort" else "bounded-real-dblp-cohort"),
          "dataset" -> cohortDataset,
          "recordCount" -> recordCount,
          "papersPath" -> paths.papers.toUri.toString,
          "papersSha256" -> str(config.data, "papersSha256"),
          "worksPath" -> paths.works.toUri.toString,
          "worksSha256" -> str(config.data, "worksSha256"),
          "worksUse" -> "retained provenance input; not consumed by LocalCohortReadAdapter",
          "semanticIndexSha256" -> str(config.semantic, "indexSha256"),
          "semanticTextRoot" -> paths.textRoot.toUri.toString,
          "semanticTextDescription" -> "paper route contains title/author/year/DOI text; not abstracts; other four routes are empty",
          "identityLimitation" -> "exact normalized author-name keys; homonyms are not resolved; subset is not a global collaboration graph",
          "graphResultLimit" -> 3,
          "semanticRouteLimit" -> int(config.service, "maxResults")
        ),
        Some(semantic)
      )
      val deadlineSeconds = int(config.service, "stageDeadlineSeconds")
      val inputs = Inputs(
        outputBase,
        s"Within this bounded $recordCount-record $cohortLabel cohort, which authors coauthored the selected paper?",
        modelId, modelId, Set(modelId),
        int(config.service, "maxResults"), int(config.service, "maxEvidenceItems"),
        long(config.service, "maxEvidenceBytes"), Duration.ofSeconds(deadlineSeconds.toLong)
      )
      val host = str(config.service, "bindHost")
      val port = int(config.service, "port")
      val server = serveDemo(host, port, inputs, RuntimeBindings(localModel, localModel), source)
      val stopped = new CountDownLatch(1)
      val hook = new Thread(() => { server.stop(0); stopped.countDown() }, "local-real-query-shutdown")
      Runtime.getRuntime.addShutdownHook(hook)
      System.out.println(s"ScholarChain real-data local query at http://${host}:${server.getAddress.getPort}/demo runId=${run.runId}")
      try stopped.await()
      catch { case _: InterruptedException => Thread.currentThread().interrupt() }
      finally {
        server.stop(0)
        try Runtime.getRuntime.removeShutdownHook(hook)
        catch { case _: IllegalStateException => () }
      }
    } catch {
      case NonFatal(error) =>
        val message = Option(error.getMessage).getOrElse("").replaceAll("[\\r\\n\\t]", " ").take(180)
        System.err.println(s"Local real-data query refused or failed: ${error.getClass.getSimpleName}: $message")
        sys.exit(2)
    }
  }

  private final case class InputPaths(papers: Path, works: Path, index: Path, textRoot: Path)

  private def checkedInputs(config: AppConfig): InputPaths = {
    val papers = absolutePath(str(config.data, "papersPath"))
    val works = absolutePath(str(config.data, "worksPath"))
    val index = absolutePath(str(config.semantic, "indexPath"))
    val textRoot = absolutePath(str(config.semantic, "textRoot"))
    require(Hashing.sha256(Files.readAllBytes(papers)) == str(config.data, "papersSha256"), "papers-sha-mismatch")
    require(Hashing.sha256(Files.readAllBytes(works)) == str(config.data, "worksSha256"), "works-sha-mismatch")
    require(Hashing.sha256(Files.readAllBytes(index)) == str(config.semantic, "indexSha256"), "semantic-index-sha-mismatch")
    require(str(config.data, "sourceHash") == str(config.data, "papersSha256"), "run-source-hash-must-bind-papers-input")
    require(Files.isDirectory(textRoot, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(textRoot))
    require(int(config.data, "windowStart") >= 1600 && int(config.data, "windowEnd") <= 2100 && int(config.data, "windowStart") <= int(config.data, "windowEnd"))
    InputPaths(papers, works, index, textRoot)
  }

  private def absolutePath(value: String): Path = {
    val path = Path.of(value)
    require(path.isAbsolute && !Files.isSymbolicLink(path), "absolute-nonsymlink-path-required")
    val real = path.toRealPath(LinkOption.NOFOLLOW_LINKS)
    require(real == path.normalize(), "input-path-must-be-canonical")
    real
  }

  private def prepareOutputDirectory(path: Path): Path = {
    val base = path.toAbsolutePath.normalize()
    Files.createDirectories(base)
    require(!Files.isSymbolicLink(base), "output-base-symlink-refused")
    val real = base.toRealPath(LinkOption.NOFOLLOW_LINKS)
    require(real == base, "output-base-must-be-canonical")
    real
  }

  private def section(root: Obj, name: String, fields: Set[String]): Obj = root(name) match {
    case value: Obj if value.obj.keySet == fields => value
    case _ => throw new IllegalArgumentException("config-section-fields-invalid")
  }
  private def str(obj: Obj, key: String): String = obj(key) match {
    case Str(value) if value.nonEmpty => value
    case _ => throw new IllegalArgumentException("config-string-invalid")
  }
  private def int(obj: Obj, key: String): Int = obj(key) match {
    case Num(value) if value.isWhole && value >= Int.MinValue && value <= Int.MaxValue => value.toInt
    case _ => throw new IllegalArgumentException("config-integer-invalid")
  }
  private def long(obj: Obj, key: String): Long = obj(key) match {
    case Num(value) if value.isWhole && value >= 0 && value <= 9007199254740991d => value.toLong
    case _ => throw new IllegalArgumentException("config-long-invalid")
  }

  final case class Inputs(
      outputDirectory: Path,
      question: String,
      plannerModelId: String,
      synthesisModelId: String,
      allowedModelIds: Set[String],
      maxResults: Int = 5,
      maxEvidenceItems: Int = 20,
      maxEvidenceBytes: Long = 128L * 1024,
      stageDeadline: Duration = Duration.ofSeconds(90)
  ) {
    require(question.trim.nonEmpty && question.getBytes(StandardCharsets.UTF_8).length <= 4096)
    require(plannerModelId.nonEmpty && synthesisModelId.nonEmpty)
    require(allowedModelIds.contains(plannerModelId) && allowedModelIds.contains(synthesisModelId))
    require(maxResults > 0 && maxResults <= 20 && maxEvidenceItems > 0 && maxEvidenceItems <= 100)
    require(maxEvidenceBytes > 0 && maxEvidenceBytes <= 512L * 1024)
    require(!stageDeadline.isZero && !stageDeadline.isNegative && stageDeadline.compareTo(Duration.ofSeconds(110)) <= 0)
  }

  final case class Phase6Inputs(
      query: Inputs,
      fixturePath: Path,
      fixtureSha256: String,
      sourceProofPath: Path,
      sourceRoot: Path,
      maxFixtureBytes: Long = 64L * 1024 * 1024,
      maxProofFileBytes: Long = 256L * 1024 * 1024
  ) {
    require(fixtureSha256.matches("[0-9a-f]{64}"))
    require(maxFixtureBytes > 0 && maxFixtureBytes <= 64L * 1024 * 1024)
    require(maxProofFileBytes > 0 && maxProofFileBytes <= 256L * 1024 * 1024)
  }

  final case class RuntimeBindings(
      planner: RuntimeModelProvider,
      synthesis: RuntimeModelProvider
  )

  /** Read-only module-owned ports and their exact dataset/run provenance. A storage owner may
    * construct these from either the strict Phase 6 fixture or a separately pinned local cohort;
    * service composition does not derive graph or vector facts itself.
    */
  final case class ReadBindings(
      run: RunProvenance,
      provenance: Provenance,
      researchers: ResearcherResolutionReadPort,
      metrics: MetricReadPort,
      graph: ResearchGraphReadPort,
      communities: CommunityReadPort,
      sourceDescription: Value,
      semantic: Option[SemanticContextStage]
  )

  final case class Execution(
      runId: String,
      queryId: String,
      fixtureSha256: Option[String],
      workflow: RuntimeWorkflowResult,
      outputPath: Path
  )

  /** Executes one query against an exact fixture SHA and its pinned raw-source proof. Every
    * source receipt is verified beneath sourceRoot before any workflow/model call is made.
    */
  def execute(inputs: Phase6Inputs, bindings: RuntimeBindings): Execution = {
    val fixture = readBounded(inputs.fixturePath, inputs.maxFixtureBytes)
    require(Hashing.sha256(fixture) == inputs.fixtureSha256, "fixture-sha256-mismatch")
    val expectedProof = readSourceProof(inputs.sourceProofPath)
    val validated = Phase6FixtureDecoder.decodeAndValidate(
      fixture,
      inputs.fixtureSha256,
      expectedProof,
      new FixtureFileVerifier.LocalPath(inputs.sourceRoot, inputs.maxProofFileBytes),
      inputs.maxFixtureBytes
    )
    val reads = new AcceptedPhase6ReadAdapter(validated)
    executeBound(inputs.query, bindings, ReadBindings(
      validated.run,
      Provenance(
        SourceType.ScholarChain,
        "accepted-phase6-producer",
        validated.run.runId,
        validated.run.sourceSnapshot,
        None,
        Schema.Current,
        validated.run.runId,
        "local-query-over-exact-validated-phase6-read-adapter",
        validated.run.policyVersion,
        Vector(validated.run.sourceHash, validated.run.identityResolutionHash,
          validated.run.policyHash, validated.run.codeHash),
        Instant.now().toString
      ),
      reads,
      reads,
      reads,
      reads,
      Obj("kind" -> "phase6-validated-fixture", "fixtureSha256" -> inputs.fixtureSha256,
        "rows" -> validated.rowCount),
      None
    ), Some(inputs.fixtureSha256))
  }

  /** Run the unchanged production RAG workflow over caller-supplied owner-built read ports. */
  def executeBound(
      inputs: Inputs,
      bindings: RuntimeBindings,
      source: ReadBindings,
      fixtureSha256: Option[String] = None
  ): Execution = {
    require(inputs != null && bindings != null && source != null)
    require(bindings.planner != null && bindings.synthesis != null)
    require(source.run != null && source.researchers != null && source.metrics != null &&
      source.graph != null && source.communities != null && source.sourceDescription != null)
    val run = source.run
    val queryId = s"query:local:${Hashing.sha256(UUID.randomUUID().toString)}"
    val realBase = prepareOutputDirectory(inputs.outputDirectory)
    val outputRoot = realBase.resolve(queryId)
    Files.createDirectory(outputRoot)
    val outputDirectory = outputRoot.toRealPath(LinkOption.NOFOLLOW_LINKS)
    val output = outputDirectory.resolve("query-result.json")
    require(!Files.exists(output, LinkOption.NOFOLLOW_LINKS), "query-result-already-exists")
    val audit = new LocalRuntimeAuditStore(outputDirectory.resolve("audit"))
    val traceRoot = realBase.resolve("model-calls")
    Files.createDirectories(traceRoot)
    require(!Files.isSymbolicLink(traceRoot), "model-trace-directory-symlink-refused")
    val priorTraceNames = directoryNames(traceRoot)
    val provenance = source.provenance
    val workflowConfig = RuntimeWorkflowConfig(
      graphRunId = run.runId,
      identityRunId = run.runId,
      maxResults = inputs.maxResults,
      maxExpandedNodes = 128,
      maxPathDepth = 5,
      stageDeadline = inputs.stageDeadline,
      defaultWindow = run.windowStart.zip(run.windowEnd).headOption.map { case (start, end) =>
        YearWindow(start, end)
      },
      auditProvenance = provenance,
      maxEvidenceItems = inputs.maxEvidenceItems,
      maxEvidenceBytes = inputs.maxEvidenceBytes,
      maxModelCalls = 8,
      maxModelInputUtf8Bytes = 512 * 1024,
      maxModelOutputTokens = 8192
    )
    val workflow = ProductionRagFactory.createWithModelDeadline(
      ProductionRagDependencies(
        provenance = provenance,
        plannerProvider = bindings.planner,
        synthesisProvider = bindings.synthesis,
        plannerModelId = inputs.plannerModelId,
        synthesisModelId = inputs.synthesisModelId,
        allowedModelIds = inputs.allowedModelIds,
        researcherReads = source.researchers,
        metricReads = source.metrics,
        graphReads = source.graph,
        communityReads = source.communities,
        semantic = source.semantic,
        audit = audit,
        workflowConfig = workflowConfig
      ),
      inputs.stageDeadline
    )
    val result = workflow.execute(
      RuntimeQueryRequest(
        requestId = UUID.randomUUID().toString,
        traceId = UUID.randomUUID().toString,
        queryId = queryId,
        question = inputs.question,
        constraints = RuntimeQueryConstraints(
          graphLimit = Some(math.min(3, inputs.maxResults)),
          vectorLimit = Some(inputs.maxResults)
        )
      )
    )
    val modelTraces = directoryNames(traceRoot).diff(priorTraceNames).toVector.sorted.flatMap { name =>
      val trace = traceRoot.resolve(name).resolve("trace.json")
      if Files.isRegularFile(trace, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(trace) then {
        val bytes = readBounded(trace, 2L * 1024 * 1024)
        Some(Obj("path" -> s"model-calls/$name/trace.json", "sha256" -> Hashing.sha256(bytes), "bytes" -> bytes.length))
      } else None
    }
    writeResult(output, run, queryId, fixtureSha256, source.sourceDescription, modelTraces, result)
    Execution(run.runId, queryId, fixtureSha256, result, output)
  }

  private def directoryNames(path: Path): Set[String] = {
    val stream = Files.list(path)
    try {
      import scala.jdk.CollectionConverters.*
      stream.iterator().asScala.map(_.getFileName.toString).toSet
    } finally stream.close()
  }

  /** Same-origin demo plus a small query/evidence API. The listener may bind 0.0.0.0 only inside
    * the bounded app container; the Docker host publication must remain 127.0.0.1-only.
    */
  def serveDemo(
      host: String,
      port: Int,
      inputs: Inputs,
      runtime: RuntimeBindings,
      source: ReadBindings
  ): HttpServer = {
    require(Set("127.0.0.1", "localhost", "0.0.0.0").contains(host) && port >= 0 && port <= 65535)
    val server = HttpServer.create(new InetSocketAddress(host, port), 0)
    val threadFactory = new java.util.concurrent.ThreadFactory {
      private val sequence = new java.util.concurrent.atomic.AtomicInteger(0)
      def newThread(task: Runnable): Thread = {
        val thread = new Thread(task, s"local-query-http-${sequence.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    }
    server.setExecutor(Executors.newFixedThreadPool(4, threadFactory))
    val inFlight = new Semaphore(1, true)
    val results = new ConcurrentHashMap[String, Path]()
    server.createContext("/", (exchange: HttpExchange) => {
      try {
        val path = exchange.getRequestURI.getPath
        if (exchange.getRequestMethod == "GET" && path == "/healthz")
          respond(exchange, 200, "application/json; charset=utf-8", "{\"status\":\"alive\"}")
        else if (exchange.getRequestMethod == "GET" && path == "/demo")
          respond(exchange, 200, "text/html; charset=utf-8", demoHtml)
        else if (exchange.getRequestMethod == "POST" && path == "/v1/query") {
          val bytes = exchange.getRequestBody.readNBytes(8193)
          if (bytes.length > 8192) respond(exchange, 413, "text/plain; charset=utf-8", "request too large")
          else if (results.size() >= 100) respond(exchange, 503, "text/plain; charset=utf-8", "local evidence retention limit reached")
          else if (!inFlight.tryAcquire()) respond(exchange, 409, "text/plain; charset=utf-8", "another query is running")
          else {
            try {
              val request = new String(bytes, StandardCharsets.UTF_8)
              StrictJsonPreflight.validate(request, maxDepth = 2) match {
                case Left(_) => respond(exchange, 400, "text/plain; charset=utf-8", "invalid query JSON")
                case Right(_) =>
                  val parsed = try Some(ujson.read(request)) catch { case NonFatal(_) => None }
                  val question = parsed.collect {
                    case value: Obj if value.obj.keySet == Set("question") => value.obj.get("question")
                  }.flatten.collect { case Str(text) => text.trim }
                  question match {
                    case None => respond(exchange, 400, "text/plain; charset=utf-8", "expected exactly one string field: question")
                    case Some(text) if text.isEmpty || text.getBytes(StandardCharsets.UTF_8).length > 4096 =>
                      respond(exchange, 400, "text/plain; charset=utf-8", "question must contain 1 to 4096 UTF-8 bytes")
                    case Some(text) =>
                      val result = executeBound(inputs.copy(question = text), runtime, source)
                      results.put(result.queryId, result.outputPath)
                      respond(exchange, 200, "application/json; charset=utf-8", Files.readString(result.outputPath, StandardCharsets.UTF_8))
                  }
              }
            } finally inFlight.release()
          }
        } else if (exchange.getRequestMethod == "GET" && path.startsWith("/v1/queries/") && path.endsWith("/evidence")) {
          val queryId = path.stripPrefix("/v1/queries/").stripSuffix("/evidence").stripSuffix("/")
          Option(results.get(queryId)) match {
            case Some(resultPath) => respond(exchange, 200, "application/json; charset=utf-8", Files.readString(resultPath, StandardCharsets.UTF_8))
            case None => respond(exchange, 404, "application/json; charset=utf-8", "{\"error\":\"query-not-found\"}")
          }
        } else respond(exchange, 404, "text/plain; charset=utf-8", "not found")
      } catch {
        case NonFatal(_) =>
          try respond(exchange, 500, "application/json; charset=utf-8", "{\"error\":\"query-failed\"}")
          catch { case NonFatal(_) => () }
      } finally exchange.close()
    })
    server.start()
    server
  }

  private def respond(exchange: HttpExchange, status: Int, contentType: String, body: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.add("Content-Type", contentType)
    exchange.getResponseHeaders.add("Cache-Control", "no-store")
    exchange.sendResponseHeaders(status, bytes.length.toLong)
    val out = exchange.getResponseBody
    try out.write(bytes) finally out.close()
  }

  private val demoHtml = """<!doctype html><html><head><meta charset="utf-8"><title>ScholarChain local real-data query</title>
    |<style>body{font:16px system-ui;max-width:900px;margin:3rem auto;padding:0 1rem;color:#172033}textarea{width:100%;min-height:5rem}button{padding:.6rem 1rem}pre{white-space:pre-wrap;background:#f3f5f8;padding:1rem}</style></head>
    |<body><h1>ScholarChain local real-data query</h1><p>Bounded local graph (up to 3 results), semantic retrieval (up to 6 per configured route limit), synthesis, and claim verification over the loaded scholarly cohort. Author links use exact normalized names, do not resolve homonyms, and do not represent a global collaboration graph. Semantic paper text uses titles, authors, years, and DOI or DBLP source identifiers; it does not include abstracts.</p>
    |<form id="q"><textarea name="question" required maxlength="1000" placeholder="Ask a collaboration question within this cohort"></textarea><p><button>Run query</button></p></form><h2>Answer</h2><pre id="answer">Waiting for a query.</pre><h2>Trace and evidence</h2><pre id="trace"></pre>
    |<script>document.getElementById('q').addEventListener('submit',async e=>{e.preventDefault();let b=document.querySelector('button');b.disabled=true;try{let r=await fetch('/v1/query',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({question:new FormData(e.target).get('question')})});let t=await r.text();if(!r.ok)throw Error(t);let j=JSON.parse(t);let o=j.outcome||{};let a=o.response||{};let claims=(a.claims||[]).map((c,i)=>`${i+1}. ${c.text||JSON.stringify(c)} [${c.verificationStatus||'unverified'}; evidence: ${(c.evidenceIds||[]).join(', ')}]`).join('\\n');document.getElementById('answer').textContent=(a.summary||o.clarification||o.reasonCode||'No supported answer')+(claims?'\\n\\nClaims:\\n'+claims:'')+'\\n\\nQuery ID: '+j.queryId+'\\nEvidence: '+j.evidenceUrl;document.getElementById('trace').textContent=JSON.stringify(j,null,2)}catch(x){document.getElementById('answer').textContent='Query failed: '+x.message}finally{b.disabled=false}})</script></body></html>""".stripMargin

  private def readBounded(path: Path, maximum: Long): Array[Byte] = {
    require(path != null && Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS), "input-file-required")
    require(!Files.isSymbolicLink(path), "input-file-symlink-refused")
    val size = Files.size(path)
    require(size > 0 && size <= maximum && size <= Int.MaxValue, "input-file-size-refused")
    Files.readAllBytes(path)
  }

  private def readSourceProof(path: Path): Phase6SourceProof = {
    val bytes = readBounded(path, 1024 * 1024)
    val value = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    require(value.isInstanceOf[Obj], "source-proof-object-required")
    val obj = value.obj
    val expected = Set(
      "evidenceRun", "runId", "bindingFileSha256", "relationInventorySha256",
      "artifactInventorySha256", "storageAuditSha256", "files"
    )
    require(obj.keySet == expected, "source-proof-fields-invalid")
    val files = obj("files").arr.toVector.map { item =>
      require(item.isInstanceOf[Obj] && item.obj.keySet == Set("path", "bytes", "sha256"), "source-proof-file-fields-invalid")
      InputFileDigest(item("path").str, item("bytes").num.toLong, item("sha256").str)
    }
    Phase6SourceProof(
      obj("evidenceRun").str,
      obj("runId").str,
      obj("bindingFileSha256").str,
      obj("relationInventorySha256").str,
      obj("artifactInventorySha256").str,
      obj("storageAuditSha256").str,
      files
    )
  }

  private def writeResult(path: Path, run: RunProvenance, queryId: String, fixtureSha256: Option[String], sourceDescription: Value, modelTraces: Vector[Value], result: RuntimeWorkflowResult): Unit = {
    val outcome = result.outcome.map(writeJs(_)).getOrElse(Null)
    val evidence = result.evidenceBundle.map(writeJs(_)).getOrElse(Null)
    val audit = result.auditReceipt.map { receipt =>
      Obj("recordId" -> receipt.recordId, "sha256" -> receipt.sha256, "bytes" -> receipt.bytes)
    }.getOrElse(Null)
    val value = Obj(
      "schema" -> "scholarchain.local-real-query-result.v1",
      "queryId" -> queryId,
      "evidenceUrl" -> s"/v1/queries/$queryId/evidence",
      "runId" -> run.runId,
      "sourceSnapshot" -> run.sourceSnapshot,
      "sourceHash" -> run.sourceHash,
      "identityResolutionHash" -> run.identityResolutionHash,
      "policyVersion" -> run.policyVersion,
      "fixtureSha256" -> fixtureSha256.map(Str(_)).getOrElse(Null),
      "source" -> sourceDescription,
      "modelTraces" -> Arr.from(modelTraces),
      "outcome" -> outcome,
      "evidenceBundle" -> evidence,
      "auditReceipt" -> audit,
      "auditFailure" -> result.auditFailure.map(Str(_)).getOrElse(Null),
      "stageOutcomes" -> writeJs(result.stageOutcomes),
      "recordedAt" -> Instant.now().toString
    )
    val bytes = value.render(indent = 2).getBytes(StandardCharsets.UTF_8)
    val tmp = Files.createTempFile(path.getParent, ".query-result-", ".tmp")
    try {
      Files.write(tmp, bytes)
      try Files.move(tmp, path, java.nio.file.StandardCopyOption.ATOMIC_MOVE)
      catch {
        case _: java.nio.file.AtomicMoveNotSupportedException =>
          Files.move(tmp, path)
      }
    } finally Files.deleteIfExists(tmp)
  }
}
