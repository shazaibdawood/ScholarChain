package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.services.*
import java.net.{InetSocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.{Clock, Duration, Instant, ZoneId}
import java.util.concurrent.{
  ArrayBlockingQueue,
  Callable,
  CountDownLatch,
  Executors,
  ThreadPoolExecutor,
  TimeUnit
}
import java.util.concurrent.atomic.AtomicInteger
import munit.FunSuite
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import ujson.*

/** Cross-module local protocol test. DynamoDB and SQS protocol requests traverse bounded HTTP
  * clients to explicit loopback servers; the scholarly inputs and model outputs are synthetic.
  */
final class ProductionDurableHttpWorkerIntegrationSuite extends FunSuite {
  private final class MutableClock(initial: Instant) extends Clock {
    private val offset = new java.util.concurrent.atomic.AtomicReference[Duration](
      Duration.between(Instant.now(), initial)
    )
    override def getZone: ZoneId = ZoneId.of("UTC")
    override def withZone(zone: ZoneId): Clock = this
    override def instant(): Instant = Instant.now().plus(offset.get())
    def advance(duration: Duration): Unit = { offset.updateAndGet(_.plus(duration)); () }
  }
  private val userToken = "synthetic-alice-bearer-token-1234567890123456"
  private val otherToken = "synthetic-bob-bearer-token-12345678901234567"
  private val businessId = "phase13-synthetic-business"
  private val sourceId = "phase10-synthetic-source"
  private val fixture = new Phase10SyntheticReadFixture
  private val apiBody =
    """{"question":"Rank Synthetic Ada Lovelace by publication count","constraints":{"yearFrom":1840,"yearTo":1850,"topics":[],"institutions":[],"venues":[]},"analysis":{"rankingMetric":"PUBLICATION_COUNT","includeTeamSize":false,"includeBridgeMetrics":false,"includeCommunities":false,"includePaths":false},"retrieval":{"graphLimit":10,"vectorLimit":10,"maxPathDepth":4},"output":{"includeEvidence":true,"includeScores":false,"includeUncertainty":true},"mode":"asynchronous"}"""
  private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()

  private final class HttpExchangeClient extends StorageHttpExchange {
    private val client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build()
    override def send(
        request: StorageHttpRequest,
        timeoutMillis: Long,
        maxResponseBodyBytes: Long
    ): StorageHttpResponse = {
      val builder = HttpRequest.newBuilder(request.uri).timeout(Duration.ofMillis(timeoutMillis))
      request.headers.foreach { case (name, value) => builder.header(name, value) }
      val response = client.send(
        builder.POST(HttpRequest.BodyPublishers.ofByteArray(request.body)).build(),
        HttpResponse.BodyHandlers.ofByteArray()
      )
      require(
        response.body().length.toLong <= maxResponseBodyBytes,
        "loopback response exceeded caller bound"
      )
      StorageHttpResponse(response.statusCode(), Map.empty, response.body())
    }
  }

  private final class DynamoProtocolFixture extends AutoCloseable {
    private val rows = mutable.Map.empty[(String, String, String), Value]
    val events = mutable.ArrayBuffer.empty[String]
    private val physicalTables = Map(
      "RunLedger" -> "phase13-RunLedger",
      "EntityLinkCache" -> "phase13-EntityLinkCache",
      "QuerySession" -> "phase13-QuerySession",
      "EvidenceBundle" -> "phase13-EvidenceBundle",
      "ArtifactRegistry" -> "phase13-ArtifactRegistry"
    )
    private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    private val executor = new ThreadPoolExecutor(
      2,
      2,
      0L,
      TimeUnit.MILLISECONDS,
      new ArrayBlockingQueue[Runnable](8),
      new ThreadPoolExecutor.AbortPolicy()
    )
    server.setExecutor(executor)
    server.createContext("/", exchange => handle(exchange))
    server.start()
    private val endpoint = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")
    private val endpoints = ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", endpoint)
    private val client = new ProductionBoundedStorageHttpClient(
      endpoints,
      None,
      new HttpExchangeClient,
      maxRequestBytes = 1024 * 1024,
      maxResponseBytes = 1024 * 1024,
      maxRequests = 512,
      overallDeadlineEpochMillis = System.currentTimeMillis() + 120000L,
      perRequestTimeoutMillis = 2000L
    )
    val transport = new ProductionDynamoHttpTransport(client, endpoints, physicalTables)
    def eventCounts: Map[String, Int] = synchronized {
      events.toVector.groupMapReduce(identity)(_ => 1)(_ + _)
    }

    private def handle(exchange: HttpExchange): Unit = {
      val operation = Option(exchange.getRequestHeaders.getFirst("X-Amz-Target")).getOrElse("")
      val input =
        ujson.read(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
      val table = input("TableName").str
      val pkName = DdbTable.ArtifactRegistry.partitionKey
      val skName = DdbTable.ArtifactRegistry.sortKey
      val (status, output) = synchronized {
        operation match {
          case value if value.endsWith("PutItem") =>
            val item = input("Item")
            val pk = item(pkName)("S").str
            val sk = item(skName)("S").str
            val key = (table, pk, sk)
            val current = rows.get(key)
            val expected = input.obj.get("ExpressionAttributeValues").map(_(":observed")("S").str)
            val allowed = expected match {
              case None       => current.isEmpty
              case Some(hash) => current.exists(item => item("content_hash")("S").str == hash)
            }
            if (!allowed)
              400 -> Obj(
                "__type" -> "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
                "message" -> "condition rejected"
              )
            else {
              require(rows.size < 128, "local Dynamo fixture reached its row bound")
              rows.update(key, item); events += "dynamo:put"; 200 -> Obj()
            }
          case value if value.endsWith("GetItem") =>
            val key = input("Key")
            val pk = key(pkName)("S").str
            val sk = key(skName)("S").str
            val sort =
              if (sk.startsWith("runtime-audit#")) "dynamo:get-audit" else "dynamo:get-state"
            require(events.size < 4096, "local Dynamo fixture reached its event bound")
            events += sort
            200 -> rows.get((table, pk, sk)).map(item => Obj("Item" -> item)).getOrElse(Obj())
          case value if value.endsWith("Query") =>
            val names = input("ExpressionAttributeNames")
            val pk = input("ExpressionAttributeValues")(":pk")("S").str
            val keyName = names("#pk").str
            require(keyName == pkName, "fixture only supports caller partition queries")
            require(events.size < 4096, "local Dynamo fixture reached its event bound")
            events += "dynamo:query"
            200 -> Obj(
              "Items" -> Arr.from(rows.collect {
                case ((t, partition, _), item) if t == table && partition == pk => item
              }),
              "LastEvaluatedKey" -> Null
            )
          case _ =>
            400 -> Obj(
              "__type" -> "com.amazonaws.dynamodb.v20120810#ValidationException",
              "message" -> "unsupported"
            )
        }
      }
      val bytes = output.render().getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.set("Content-Type", "application/x-amz-json-1.0")
      exchange.sendResponseHeaders(status, bytes.length.toLong)
      exchange.getResponseBody.write(bytes)
      exchange.close()
    }

    override def close(): Unit = {
      client.close(); server.stop(0); executor.shutdownNow();
      executor.awaitTermination(2, TimeUnit.SECONDS); ()
    }
  }

  private final class SqsProtocolFixture extends AutoCloseable {
    @volatile private var messageBody: Option[String] = None
    @volatile private var deleted = false
    @volatile private var visibleAfterNanos = 0L
    @volatile private var currentReceipt: Option[String] = None
    @volatile private var failNextDeleteUncertain = false
    private val receiveCounter = new AtomicInteger(0)
    private val deleteCounter = new AtomicInteger(0)
    private val exchangeClientCreations = new AtomicInteger(0)
    private val exchangeFactoryCalls = new AtomicInteger(0)
    private val exchangeClient = {
      exchangeClientCreations.incrementAndGet()
      new HttpExchangeClient
    }
    val actions = mutable.ArrayBuffer.empty[String]
    def actionCounts: Map[String, Int] = synchronized {
      actions.toVector.groupMapReduce(identity)(_ => 1)(_ + _)
    }
    def publish(body: String): Unit = synchronized {
      messageBody = Some(body); deleted = false; visibleAfterNanos = 0L; currentReceipt = None;
      notifyAll()
    }
    def expireVisibilityForTest(): Unit = synchronized {
      require(
        messageBody.nonEmpty && !deleted,
        "cannot expire visibility without a live fixture message"
      )
      visibleAfterNanos = 0L; notifyAll()
    }
    def makeNextDeleteUncertain(): Unit = synchronized { failNextDeleteUncertain = true }
    def deletes: Int = deleteCounter.get()
    private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    private val executor = new ThreadPoolExecutor(
      2,
      2,
      0L,
      TimeUnit.MILLISECONDS,
      new ArrayBlockingQueue[Runnable](8),
      new ThreadPoolExecutor.AbortPolicy()
    )
    server.setExecutor(executor)
    server.createContext("/", exchange => handle(exchange))
    server.start()
    val queueUrl =
      URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/123456789012/phase13-worker.fifo")
    private val binding = DurableSqsQueueBinding(
      "us-east-2",
      "123456789012",
      "phase13-worker.fifo",
      queueUrl,
      sourceId,
      fixture.runId,
      allowLoopbackForTests = true,
      maxBatchSize = 5,
      waitTimeSeconds = 1,
      visibilityTimeoutSeconds = 30,
      requestTimeoutMillis = 2000L,
      operationTimeoutMillis = 3000L
    )
    val queue = new ProductionSqsJobDeliveryTransport(
      binding,
      None,
      () => {
        exchangeFactoryCalls.incrementAndGet()
        exchangeClient
      }
    )

    private def esc(value: String): String =
      value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    private def handle(exchange: HttpExchange): Unit = {
      val form = java.net.URLDecoder.decode(
        new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8),
        StandardCharsets.UTF_8
      )
      val fields = form
        .split("&")
        .iterator
        .map { pair =>
          val parts = pair.split("=", 2); parts(0) -> (if (parts.length == 2) parts(1) else "")
        }
        .toMap
      val action = fields.getOrElse("Action", "")
      var responseStatus = 200
      val response = synchronized {
        require(actions.size < 128, "local SQS fixture reached its action bound")
        actions += action
        action match {
          case "ReceiveMessage" =>
            val stopAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(750)
            while (
              (messageBody.isEmpty || deleted || System.nanoTime() < visibleAfterNanos) &&
              System.nanoTime() < stopAt
            ) {
              val now = System.nanoTime()
              val untilVisible =
                if (visibleAfterNanos > now) visibleAfterNanos - now else Long.MaxValue
              TimeUnit.NANOSECONDS.timedWait(
                this,
                math.max(1L, math.min(stopAt - now, untilVisible))
              )
            }
            if (messageBody.nonEmpty && !deleted && System.nanoTime() >= visibleAfterNanos) {
              val n = receiveCounter.incrementAndGet()
              val receipt = s"receipt-$n"
              currentReceipt = Some(receipt)
              val visibilitySeconds = fields
                .get("VisibilityTimeout")
                .flatMap(_.toIntOption)
                .filter(seconds => seconds >= 0 && seconds <= 43200)
                .getOrElse(30)
              visibleAfterNanos =
                System.nanoTime() + TimeUnit.SECONDS.toNanos(visibilitySeconds.toLong)
              s"<ReceiveMessageResponse><ReceiveMessageResult><Message><Body>${esc(messageBody.get)}</Body><ReceiptHandle>$receipt</ReceiptHandle></Message></ReceiveMessageResult></ReceiveMessageResponse>"
            } else
              "<ReceiveMessageResponse><ReceiveMessageResult></ReceiveMessageResult></ReceiveMessageResponse>"
          case "DeleteMessage" if failNextDeleteUncertain =>
            failNextDeleteUncertain = false; responseStatus = 500; "<ErrorResponse/>"
          case "DeleteMessage" if currentReceipt.contains(fields.getOrElse("ReceiptHandle", "")) =>
            deleted = true; deleteCounter.incrementAndGet(); "<DeleteMessageResponse/>"
          case "DeleteMessage" => responseStatus = 400; "<ErrorResponse/>"
          case "ChangeMessageVisibility"
              if currentReceipt.contains(fields.getOrElse("ReceiptHandle", "")) =>
            val seconds = fields
              .get("VisibilityTimeout")
              .flatMap(_.toIntOption)
              .filter(value => value >= 0 && value <= 43200)
            seconds match {
              case Some(value) =>
                visibleAfterNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(value.toLong)
                "<ChangeMessageVisibilityResponse/>"
              case None => responseStatus = 400; "<ErrorResponse/>"
            }
          case "ChangeMessageVisibility" => responseStatus = 400; "<ErrorResponse/>"
          case "GetQueueAttributes"      =>
            val visible = messageBody.nonEmpty && !deleted && System.nanoTime() >= visibleAfterNanos
            val inFlight = messageBody.nonEmpty && !deleted && !visible
            s"<GetQueueAttributesResponse><GetQueueAttributesResult><Attribute><Name>ApproximateNumberOfMessages</Name><Value>${
                if (visible) 1 else 0
              }</Value></Attribute><Attribute><Name>ApproximateNumberOfMessagesNotVisible</Name><Value>${
                if (inFlight) 1 else 0
              }</Value></Attribute><Attribute><Name>ApproximateNumberOfMessagesDelayed</Name><Value>0</Value></Attribute><Attribute><Name>VisibilityTimeout</Name><Value>30</Value></Attribute><Attribute><Name>FifoQueue</Name><Value>true</Value></Attribute></GetQueueAttributesResult></GetQueueAttributesResponse>"
          case _ => responseStatus = 400; "<ErrorResponse/>"
        }
      }
      val bytes = response.getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.set("Content-Type", "text/xml")
      exchange.sendResponseHeaders(responseStatus, bytes.length.toLong)
      exchange.getResponseBody.write(bytes)
      exchange.close()
    }
    override def close(): Unit = {
      queue.close(); server.stop(0); executor.shutdownNow();
      executor.awaitTermination(2, TimeUnit.SECONDS); ()
    }
    def exchangeClientsCreated: Int = exchangeClientCreations.get()
    def exchangeCalls: Int = exchangeFactoryCalls.get()
  }

  private def runProvenance = RunProvenance(
    fixture.runId,
    "phase10-synthetic-fixture",
    "synthetic-only",
    Some("1840-1850"),
    Some(1840),
    Some(1850),
    "a" * 64,
    "b" * 64,
    "c" * 64,
    "d" * 64,
    "e" * 64
  )
  private def modelProvenance = Provenance(
    SourceType.ScholarChain,
    "phase10-synthetic-fixture",
    "runtime-integration",
    "synthetic-v1",
    None,
    Schema.Current,
    fixture.runId,
    "synthetic-local-runtime",
    "synthetic-only",
    Vector.empty,
    "2026-11-20T12:00:00Z"
  )

  private def workflow(
      audit: RuntimeAuditPort,
      plannerStarted: CountDownLatch,
      releasePlanner: CountDownLatch,
      calls: AtomicInteger
  ): RuntimeCollaborationWorkflow = {
    val provider = new RuntimeModelProvider {
      override def complete(
          request: RuntimeModelRequest,
          deadline: Instant
      ): RuntimeModelResponse = {
        calls.incrementAndGet()
        if (request.contract.promptId == "query-planner") {
          plannerStarted.countDown()
          if (!releasePlanner.await(5, TimeUnit.SECONDS))
            throw new IllegalStateException("synthetic test gate timed out")
          RuntimeModelResponse(
            Obj(
              "operations" -> Arr("RankResearchers"),
              "researcherNames" -> Arr("Synthetic Ada Lovelace"),
              "window" -> Obj("start" -> 1840, "end" -> 1850),
              "comparisonWindow" -> Null,
              "topics" -> Arr(),
              "institutions" -> Arr(),
              "requestedMetric" -> "PublicationCount",
              "venues" -> Arr(),
              "maxPathDepth" -> 4
            ).render(),
            Some("synthetic-phase10-model"),
            None
          )
        } else if (request.contract.promptId == "answer-synthesis") {
          val facts = ujson.read(request.untrustedUserText)("facts").arr.toVector
          RuntimeModelResponse(
            Obj("selectedEvidenceIds" -> Arr.from(facts.map(_("evidenceId"))), "style" -> "concise")
              .render(),
            Some("synthetic-phase10-model"),
            None
          )
        } else throw new IllegalArgumentException("unexpected synthetic model contract")
      }
    }
    val stage = new BoundedJsonModelStage(
      provider,
      "synthetic-phase10-model",
      RuntimeCallBudget(1, Duration.ofSeconds(10), 128 * 1024, 32 * 1024, 256, 2048)
    )
    new RuntimeCollaborationWorkflow(
      RuntimeWorkflowConfig(
        fixture.runId,
        fixture.runId,
        10,
        32,
        4,
        Duration.ofSeconds(8),
        Some(fixture.window),
        modelProvenance
      ),
      new QueryPlannerAgent(stage, modelProvenance, QueryPlanLimits(10, 10, 4)),
      new ResearcherResolverAgent(fixture, 8),
      new CollaborationMetricsAgent(fixture),
      new PathFinderAgent(fixture, 32),
      new CommunityAnalystAgent(fixture),
      None,
      new AnswerSynthesisAgent(stage, modelProvenance),
      audit
    )
  }

  private val queryWorkerToken = "synthetic-service-query-worker-token-12345678901234567890"

  private def queryConfig(port: Int, workerPort: Option[Int] = None): ProductionServiceConfig = {
    val targets = workerPort
      .map(value => Map(ProductionServiceRole.Worker -> s"http://127.0.0.1:$value"))
      .getOrElse(Map.empty)
    val hosts = if (workerPort.nonEmpty) Set("127.0.0.1") else Set.empty[String]
    ProductionServiceConfig(
      ProductionServiceRole.Query,
      "127.0.0.1",
      port,
      false,
      targets,
      hosts,
      Vector(
        ProductionCredentialBinding(
          "SCHOLARCHAIN_ALICE",
          "alice",
          Set("query:write", "query:read")
        ),
        ProductionCredentialBinding("SCHOLARCHAIN_BOB", "bob", Set("query:read")),
        ProductionCredentialBinding(
          "SCHOLARCHAIN_QUERY_WORKER",
          "service:query",
          Set("internal:worker", "rpc:delegate:query")
        ),
        ProductionCredentialBinding(
          "SCHOLARCHAIN_WORKER_STAGES",
          "service:worker",
          Set(
            "internal:graph",
            "internal:vector",
            "internal:ranking",
            "internal:synthesis",
            "internal:verification",
            "rpc:delegate:worker"
          )
        )
      ),
      "us-east-2",
      Map(
        "RunLedger" -> "phase13-RunLedger",
        "EntityLinkCache" -> "phase13-EntityLinkCache",
        "QuerySession" -> "phase13-QuerySession",
        "EvidenceBundle" -> "phase13-EvidenceBundle",
        "ArtifactRegistry" -> "phase13-ArtifactRegistry"
      ),
      RequiredVectorIndexes.names.map(name => name -> name).toMap,
      "sentence-transformers/all-MiniLM-L6-v2",
      "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "Apache-2.0",
      384,
      Map(
        "normalization" -> "l2",
        "pooling" -> "attention-mask-mean",
        "inputLimitTokens" -> "256",
        "chunkerVersion" -> "unicode-utf8-codepoint-v1",
        "templateVersion" -> "phase8-template-v1",
        "settingsHash" -> "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
      )
    )
  }

  private def remoteQueryOperations(
      config: ProductionServiceConfig,
      credentials: OpaqueBearerCredentials
  ) =
    new ProductionRemoteQueryOperations(
      new ProductionHttpRagRpc(
        config,
        credentials,
        Caller("service:query", Set("rpc:delegate:query")),
        () => ProductionDelegationContext.current.orNull
      )
    )

  private def roleConfig(
      role: ProductionServiceRole,
      port: Int,
      targets: Map[ProductionServiceRole, String] = Map.empty
  ): ProductionServiceConfig = {
    val hosts = targets.values.map(value => URI.create(value).getHost).toSet
    queryConfig(port).copy(role = role, rpcTargets = targets, rpcTargetHosts = hosts)
  }

  private def request(
      port: Int,
      method: String,
      path: String,
      token: String,
      body: Option[String] = None,
      key: Option[String] = None,
      trace: String = "trace-synthetic",
      requestId: String = "request-synthetic",
      delegatedPrincipal: Option[String] = None
  ): HttpResponse[String] = {
    val builder = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .timeout(Duration.ofSeconds(5))
      .header("Authorization", s"Bearer $token")
      .header("X-Trace-Id", trace)
      .header("X-Request-Id", requestId)
    delegatedPrincipal.foreach(value => builder.header("X-Delegated-Principal", value))
    key.foreach(value => builder.header("Idempotency-Key", value))
    val req = body match {
      case Some(value) =>
        builder
          .header("Content-Type", "application/json")
          .method(method, HttpRequest.BodyPublishers.ofString(value))
      case None => builder.method(method, HttpRequest.BodyPublishers.noBody())
    }
    http.send(req.build(), HttpResponse.BodyHandlers.ofString())
  }

  test(
    "public HTTP submit, durable replay, competing SQS deliveries, citation, audit readback and tenant isolation"
  ) {
    val ddb = new DynamoProtocolFixture
    val sqs = new SqsProtocolFixture
    val run = runProvenance
    val state = new DynamoFencedServiceStateStore(ddb.transport, run)
    val audit = new DynamoRuntimeAuditPort(ddb.transport, run)
    val dispatchCalls = new AtomicInteger(0)
    val dispatch = new ProductionWorkflowDispatchPort {
      override def ensureDispatched(
          callerId: String,
          jobId: String,
          queryId: String,
          requestDigest: String,
          reservationCreatedAt: Instant,
          deadline: Instant
      ): Either[String, Unit] = { dispatchCalls.incrementAndGet(); Right(()) }
    }
    val coordinator = new ProductionDurableQueryCoordinator(
      state,
      dispatch,
      Duration.ofDays(4),
      Duration.ofMinutes(3)
    )
    val credentials = OpaqueBearerCredentials
      .fromInjected(
        Vector(
          (userToken, "alice", Set("query:write", "query:read")),
          (otherToken, "bob", Set("query:read")),
          (queryWorkerToken, "service:query", Set("internal:worker", "rpc:delegate:query"))
        )
      )
      .fold(error => fail(error), identity)
    val modelCalls = new AtomicInteger(0)
    val plannerStarted = new CountDownLatch(1)
    val releasePlanner = new CountDownLatch(1)
    val workerA = new ProductionDurableWorkerCoordinator(
      state,
      (_, _) => workflow(audit, plannerStarted, releasePlanner, modelCalls),
      audit,
      "synthetic-worker-a",
      Duration.ofSeconds(15)
    )
    val workerB = new ProductionDurableWorkerCoordinator(
      new DynamoFencedServiceStateStore(ddb.transport, run),
      (_, _) =>
        workflow(
          new DynamoRuntimeAuditPort(ddb.transport, run),
          plannerStarted,
          releasePlanner,
          modelCalls
        ),
      new DynamoRuntimeAuditPort(ddb.transport, run),
      "synthetic-worker-b",
      Duration.ofSeconds(15)
    )
    val workerPort = freePort()
    val workerConfig = queryConfig(workerPort).copy(role = ProductionServiceRole.Worker)
    val workerOperations = new ProductionWorkerRpcOperations(workerA, Some(coordinator))
    val workerApp = new ProductionRoleApplication(
      ProductionServiceRole.Worker,
      None,
      None,
      Some(workerOperations)
    )
    val workerServer = new ProductionRoleHttpServer(
      workerConfig,
      credentials,
      workerApp,
      new ProductionDependencyReadiness { override def isReady(): Boolean = true },
      new BoundedProductionTelemetry
    )
    workerServer.start()
    assertEquals(
      request(
        workerServer.address.getPort,
        "POST",
        "/internal/rpc/worker",
        userToken,
        Some("{}"),
        delegatedPrincipal = Some("alice")
      ).statusCode(),
      403,
      "a user bearer cannot authorize the worker delegation header"
    )
    val queryServiceConfig = queryConfig(freePort(), Some(workerServer.address.getPort))
    val app = new ProductionRoleApplication(
      ProductionServiceRole.Query,
      None,
      Some(remoteQueryOperations(queryServiceConfig, credentials)),
      None
    )
    val httpServer = new ProductionRoleHttpServer(
      queryServiceConfig,
      credentials,
      app,
      new ProductionDependencyReadiness { override def isReady(): Boolean = true },
      new BoundedProductionTelemetry
    )
    httpServer.start()
    try {
      val port = httpServer.address.getPort
      val first = request(
        port,
        "POST",
        "/v1/query",
        userToken,
        Some(apiBody),
        Some("stable-key-1"),
        "trace-one",
        "request-one"
      )
      val replay = request(
        port,
        "POST",
        "/v1/query",
        userToken,
        Some(apiBody),
        Some("stable-key-1"),
        "trace-two",
        "request-two"
      )
      assertEquals(
        request(
          port,
          "POST",
          "/v1/query",
          userToken,
          Some(apiBody),
          Some("delegation-probe"),
          delegatedPrincipal = Some("bob")
        ).statusCode(),
        403,
        "public caller cannot set delegated owner"
      )
      assertEquals(first.statusCode(), 202)
      assertEquals(replay.statusCode(), 202)
      val accepted = ujson.read(first.body())
      val replayed = ujson.read(replay.body())
      assertEquals(accepted("jobId"), replayed("jobId"))
      assertEquals(accepted("queryId"), replayed("queryId"))
      assertEquals(dispatchCalls.get(), 2)
      val jobId = accepted("jobId").str
      val queryId = accepted("queryId").str
      val reservation = new DynamoFencedServiceStateStore(ddb.transport, run)
        .getJob("alice", jobId)
        .toOption
        .flatten
        .get
      assertEquals(reservation.state, StoredJobState.Queued)
      assertEquals(
        request(
          port,
          "POST",
          "/v1/query",
          userToken,
          Some(apiBody.replace("Synthetic Ada Lovelace", "Synthetic Babbage")),
          Some("stable-key-1")
        ).statusCode(),
        409
      )
      assertEquals(
        request(
          port,
          "POST",
          "/v1/query",
          userToken,
          Some(
            apiBody.replace(
              "\"mode\":\"asynchronous\"",
              "\"ownerId\":\"bob\",\"mode\":\"asynchronous\""
            )
          ),
          Some("owner-body-probe")
        ).statusCode(),
        400,
        "query body cannot override delegated owner"
      )
      assertEquals(request(port, "GET", s"/v1/jobs/$jobId", otherToken).statusCode(), 404)

      val deliveryBusinessId = ProductionWorkflowBusinessId.forReservation(
        businessId,
        "alice",
        jobId,
        reservation.requestDigest,
        sourceId,
        fixture.runId
      )
      val deliveryJson = Obj(
        "businessId" -> deliveryBusinessId,
        "jobId" -> jobId,
        "callerId" -> "alice",
        "requestDigest" -> reservation.requestDigest,
        "sourceId" -> sourceId,
        "runId" -> fixture.runId,
        "infraGate" -> Obj("productionReady" -> true)
      ).render()
      sqs.publish(deliveryJson)
      val deliveryOne = sqs.queue.receive().asInstanceOf[DurableDeliveryPoll.Batch].deliveries.head
      assertEquals(
        sqs.queue.receive(),
        DurableDeliveryPoll.Empty,
        "an in-flight message remains hidden for its visibility timeout"
      )
      sqs.expireVisibilityForTest()
      val deliveryTwo = sqs.queue.receive().asInstanceOf[DurableDeliveryPoll.Batch].deliveries.head
      assertNotEquals(
        deliveryOne.receipt,
        deliveryTwo.receipt,
        "redelivery after visibility expiry receives a fresh receipt handle"
      )
      assertEquals(sqs.deletes, 0)

      val pool = Executors.newFixedThreadPool(2)
      try {
        val firstWork = pool.submit(new Callable[Either[String, Option[StoredJobState]]] {
          override def call(): Either[String, Option[StoredJobState]] =
            workerA.processDelivery(deliveryOne, sqs.queue, businessId, sourceId, fixture.runId)
        })
        assert(
          plannerStarted.await(3, TimeUnit.SECONDS),
          "worker A never entered the synthetic planner"
        )
        val competing =
          workerB.processDelivery(deliveryTwo, sqs.queue, businessId, sourceId, fixture.runId)
        assertEquals(competing, Right(None))
        assertEquals(sqs.deletes, 0, "an unsettled competing delivery must remain available")
        releasePlanner.countDown()
        assertEquals(
          firstWork.get(12, TimeUnit.SECONDS),
          Left("queue-acknowledgement-failed"),
          "a stale receipt cannot acknowledge a later visibility delivery"
        )
        assert(
          ddb.events.count(_ == "dynamo:get-audit") > 0,
          "the durable terminal state still verifies its audit receipt before stale acknowledgement"
        )
        assertEquals(sqs.deletes, 0)
      } finally {
        releasePlanner.countDown(); pool.shutdownNow(); pool.awaitTermination(2, TimeUnit.SECONDS)
      }

      val retained = new DynamoFencedServiceStateStore(ddb.transport, run)
        .getQuery("alice", queryId)
        .toOption
        .flatten
        .get
      assertEquals(retained.state, StoredJobState.Succeeded)
      val completion = retained.completion.get
      val answer = completion.result("outcome")
      val claims = answer("response")("claims").arr.toVector
      assert(claims.nonEmpty, "synthetic workflow should yield at least one cited claim")
      val cited = claims.flatMap(_("evidenceIds").arr.toVector.map(_.str)).toSet
      assert(cited.nonEmpty && cited.subsetOf(completion.evidence.keySet))
      assertEquals(
        modelCalls.get(),
        2,
        "duplicate submit and competing SQS delivery must not duplicate provider work"
      )
      val receiptJson = completion.result("explain")("auditReceipt")
      val receipt = AuditReceipt(
        receiptJson("recordId").str,
        receiptJson("sha256").str,
        receiptJson("bytes").num.toLong
      )
      val persistedAudit = new DynamoRuntimeAuditPort(ddb.transport, run).read(receipt).toOption.get
      assertEquals(persistedAudit.queryPlan.flatMap(_.window), Some(fixture.window))
      assertEquals(persistedAudit.graphRunId, Some(fixture.runId))
      assert(persistedAudit.modelVersions.contains("requested:synthetic-phase10-model"))
      assert(cited.subsetOf(persistedAudit.evidenceIds.toSet))
      assertEquals(completion.evidence.keySet, persistedAudit.evidenceIds.toSet)

      // A terminal redelivery after an uncertain delete verifies the receipt before acknowledgement.
      val auditGetsBefore = ddb.events.count(_ == "dynamo:get-audit")
      sqs.expireVisibilityForTest()
      val uncertainDelivery =
        sqs.queue.receive().asInstanceOf[DurableDeliveryPoll.Batch].deliveries.head
      sqs.makeNextDeleteUncertain()
      assertEquals(
        workerB.processDelivery(uncertainDelivery, sqs.queue, businessId, sourceId, fixture.runId),
        Left("queue-acknowledgement-uncertain")
      )
      assertEquals(sqs.deletes, 0)
      sqs.expireVisibilityForTest()
      val terminalRedelivery =
        sqs.queue.receive().asInstanceOf[DurableDeliveryPoll.Batch].deliveries.head
      assertNotEquals(uncertainDelivery.receipt, terminalRedelivery.receipt)
      assertEquals(
        workerB.processDelivery(terminalRedelivery, sqs.queue, businessId, sourceId, fixture.runId),
        Right(Some(StoredJobState.Succeeded))
      )
      assertEquals(sqs.deletes, 1)
      assert(ddb.events.count(_ == "dynamo:get-audit") > auditGetsBefore)
      assertEquals(modelCalls.get(), 2)

      val restartedState = new DynamoFencedServiceStateStore(ddb.transport, run)
      val restartedCoordinator = new ProductionDurableQueryCoordinator(
        restartedState,
        dispatch,
        Duration.ofDays(4),
        Duration.ofMinutes(3)
      )
      val restartedConfig = queryConfig(freePort(), Some(workerServer.address.getPort))
      val restartedApp = new ProductionRoleApplication(
        ProductionServiceRole.Query,
        None,
        Some(remoteQueryOperations(restartedConfig, credentials)),
        None
      )
      val restartedServer = new ProductionRoleHttpServer(
        restartedConfig,
        credentials,
        restartedApp,
        new ProductionDependencyReadiness { override def isReady(): Boolean = true },
        new BoundedProductionTelemetry
      )
      restartedServer.start()
      try {
        val result =
          request(restartedServer.address.getPort, "GET", s"/v1/query-results/$queryId", userToken)
        val evidence = request(
          restartedServer.address.getPort,
          "GET",
          s"/v1/queries/$queryId/evidence",
          userToken
        )
        assertEquals(result.statusCode(), 200)
        assertEquals(evidence.statusCode(), 200)
        val publicClaims = ujson.read(result.body())("claims").arr.toVector
        val publicEvidence = ujson.read(evidence.body())("evidence").arr.toVector
        val publicEvidenceIds =
          publicEvidence.flatMap(_.obj.get("evidenceId").collect { case Str(id) => id }).toSet
        assert(
          publicClaims.nonEmpty && publicClaims
            .flatMap(_("evidenceIds").arr.toVector.map(_.str))
            .toSet
            .subsetOf(publicEvidenceIds)
        )
        assertEquals(
          request(restartedServer.address.getPort, "GET", s"/v1/query-results/$queryId", otherToken)
            .statusCode(),
          404
        )
      } finally restartedServer.close()
    } finally {
      httpServer.close()
      workerServer.close()
      workerA.close(); workerB.close()
      sqs.close(); ddb.close()
    }
  }

  test("all seven factory-built roles start on loopback with truthful readiness and role auth") {
    val ddb = new DynamoProtocolFixture
    val sqs = new SqsProtocolFixture
    val run = runProvenance
    val state = new DynamoFencedServiceStateStore(ddb.transport, run)
    val audit = new DynamoRuntimeAuditPort(ddb.transport, run)
    val dispatchCalls = new AtomicInteger(0)
    val publishSynchronousDelivery = new java.util.concurrent.atomic.AtomicBoolean(false)
    val dispatch = new ProductionWorkflowDispatchPort {
      override def ensureDispatched(
          callerId: String,
          jobId: String,
          queryId: String,
          requestDigest: String,
          reservationCreatedAt: Instant,
          deadline: Instant
      ): Either[String, Unit] = {
        dispatchCalls.incrementAndGet()
        if (publishSynchronousDelivery.get()) {
          val deliveryBusinessId = ProductionWorkflowBusinessId.forReservation(
            businessId,
            callerId,
            jobId,
            requestDigest,
            sourceId,
            fixture.runId
          )
          sqs.publish(
            Obj(
              "businessId" -> deliveryBusinessId,
              "jobId" -> jobId,
              "callerId" -> callerId,
              "requestDigest" -> requestDigest,
              "sourceId" -> sourceId,
              "runId" -> fixture.runId,
              "infraGate" -> Obj("productionReady" -> true)
            ).render()
          )
        }
        Right(())
      }
    }
    val coordinator = new ProductionDurableQueryCoordinator(
      state,
      dispatch,
      Duration.ofDays(4),
      Duration.ofSeconds(90)
    )
    val semantic = new SemanticRetriever {
      override def retrieve(query: SemanticQuery): Vector[SemanticHit] = Vector.empty
      override def readText(hit: SemanticHit): Vector[Byte] = Vector.empty
    }
    // Protocol-only deterministic output; this does not perform MiniLM inference.
    val modelIdentity = EmbeddingModelIdentity(
      "onnxruntime-cpu",
      "sentence-transformers/all-MiniLM-L6-v2",
      "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "Apache-2.0",
      384
    )
    val settingsIdentity = EmbeddingSettingsIdentity(
      "l2",
      "attention-mask-mean",
      256,
      "unicode-utf8-codepoint-v1",
      "phase8-template-v1",
      "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
    )
    val syntheticEmbedding = new EmbeddingProvider {
      override val model: EmbeddingModelIdentity = modelIdentity
      override val settings: EmbeddingSettingsIdentity = settingsIdentity
      override def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] =
        inputs.map(input =>
          EmbeddedVector(input.textHash, Vector.fill(384)(1.0f / math.sqrt(384.0).toFloat))
        )
    }
    val modelCalls = new AtomicInteger(0)
    val scriptedModel = new RuntimeModelProvider {
      override def complete(
          request: RuntimeModelRequest,
          deadline: Instant
      ): RuntimeModelResponse = {
        modelCalls.incrementAndGet()
        if (request.contract.promptId == "query-planner")
          RuntimeModelResponse(
            Obj(
              "operations" -> Arr("RankResearchers"),
              "researcherNames" -> Arr("Synthetic Ada Lovelace"),
              "window" -> Obj("start" -> 1840, "end" -> 1850),
              "comparisonWindow" -> Null,
              "topics" -> Arr(),
              "institutions" -> Arr(),
              "requestedMetric" -> "PublicationCount",
              "venues" -> Arr(),
              "maxPathDepth" -> 4
            ).render(),
            Some(request.modelId),
            None
          )
        else if (request.contract.promptId == "answer-synthesis") {
          val facts = ujson.read(request.untrustedUserText)("facts").arr.toVector
          RuntimeModelResponse(
            Obj("selectedEvidenceIds" -> Arr.from(facts.map(_("evidenceId"))), "style" -> "concise")
              .render(),
            Some(request.modelId),
            None
          )
        } else throw new IllegalArgumentException("unexpected synthetic model contract")
      }
    }
    val evidenceObjects = new VersionedObjectStore(
      new S3Transport {
        override def head(key: String): Option[ExistingObject] = None
        override def putIfAbsent(
            key: String,
            bytes: Array[Byte],
            metadata: Map[String, String]
        ): PutObjectResult =
          PutObjectResult("synthetic-version", metadata.get("sha256"))
        override def get(key: String, versionId: String): Array[Byte] = Array.emptyByteArray
      },
      1024 * 1024
    )
    val storage = ProductionStorage(
      state,
      audit,
      evidenceObjects,
      fixture,
      fixture,
      fixture,
      fixture,
      Some(semantic)
    )
    val workflowConfig = RuntimeWorkflowConfig(
      fixture.runId,
      fixture.runId,
      10,
      32,
      4,
      Duration.ofSeconds(8),
      Some(fixture.window),
      modelProvenance
    )
    val workerStageRoles = Vector(
      ProductionServiceRole.Graph,
      ProductionServiceRole.Vector,
      ProductionServiceRole.Ranking,
      ProductionServiceRole.Synthesis,
      ProductionServiceRole.Verification
    )
    val credentialValues = ProductionServiceRole.all.toVector.map { role =>
      val scopes =
        if (role == ProductionServiceRole.Query) Set("query:read", "query:write")
        else Set("internal:" + role.wireName)
      (
        "synthetic-role-token-" + role.wireName + "-12345678901234567890",
        "role-user-" + role.wireName,
        scopes
      )
    } ++ Vector(
      (userToken, "alice", Set("query:read", "query:write", "metrics:read")),
      (otherToken, "bob", Set("query:read")),
      (queryWorkerToken, "service:query", Set("internal:worker", "rpc:delegate:query")),
      (
        "synthetic-service-worker-stages-token-12345678901234567890",
        "service:worker",
        workerStageRoles.map(role => "internal:" + role.wireName).toSet + "rpc:delegate:worker"
      )
    )
    val credentials =
      OpaqueBearerCredentials.fromInjected(credentialValues).fold(error => fail(error), identity)
    val stateProbeQuery = "query:production:" + ("0" * 64)
    val stagePorts = workerStageRoles.map(role => role -> freePort()).toMap
    val workerPort = freePort()
    val queryPort = freePort()
    val workerTargets = stagePorts.map { case (role, port) => role -> s"http://127.0.0.1:$port" }
    val queryTargets = Map(ProductionServiceRole.Worker -> s"http://127.0.0.1:$workerPort")
    val launched = mutable.ArrayBuffer.empty[RunningProductionService]

    try {
      val launchOrder =
        workerStageRoles ++ Vector(ProductionServiceRole.Worker, ProductionServiceRole.Query)
      launchOrder.foreach { role =>
        val port =
          if (role == ProductionServiceRole.Worker) workerPort
          else if (role == ProductionServiceRole.Query) queryPort
          else stagePorts(role)
        val targets =
          if (role == ProductionServiceRole.Worker) workerTargets
          else if (role == ProductionServiceRole.Query) queryTargets
          else Map.empty[ProductionServiceRole, String]
        val config = roleConfig(role, port, targets)
        val dependencyAvailable = new java.util.concurrent.atomic.AtomicBoolean(true)
        // The two readiness-cache advances below end at live wall time for business RPC deadlines.
        val readinessClock = new MutableClock(Instant.now().minusSeconds(12))
        val readinessChecks = Vector(() =>
          dependencyAvailable
            .get() && state.getQuery("synthetic-readiness", stateProbeQuery).isRight
        ) ++
          (if (role == ProductionServiceRole.Worker)
             Vector(() => sqs.queue.queueAttributes().isRight)
           else Vector.empty)
        val bindings = ProductionServiceRuntimeBindings(
          storage = Some(storage),
          workflowConfig = Some(workflowConfig),
          plannerModelId = Some("synthetic-phase13-planner"),
          synthesisModelId = Some("synthetic-phase13-synthesis"),
          allowedModelIds = Set("synthetic-phase13-planner", "synthetic-phase13-synthesis"),
          modelProvider = Some(scriptedModel),
          embeddingProvider = Some(syntheticEmbedding),
          dispatch = Some(dispatch),
          queue = if (role == ProductionServiceRole.Worker) Some(sqs.queue) else None,
          queryOperations =
            if (role == ProductionServiceRole.Query)
              Some(remoteQueryOperations(config, credentials))
            else None,
          queryCoordinator = if (role == ProductionServiceRole.Worker) Some(coordinator) else None,
          workflowDispatchReady = role == ProductionServiceRole.Query,
          workerBusinessId = businessId,
          sourceId = sourceId,
          runId = fixture.runId,
          queueVisibilitySeconds = 30,
          readinessChecks = readinessChecks,
          clock = readinessClock
        )
        val components = ProductionServiceRuntimeFactory
          .build(config, credentials, bindings)
          .fold(error => fail(s"${role.wireName} factory composition failed: $error"), identity)
        var startupDiagnostic: Option[ProductionServiceStartupFailureDiagnostic] = None
        val startup = ProductionServiceMain.startObserved(
          config,
          components,
          ProductionHttpLimits(),
          diagnostic => startupDiagnostic = Some(diagnostic)
        )
        val running = startup.fold(
          refusal => {
            val refusalCode = refusal match {
              case "production role service failed to start"                => "role-start-failed"
              case "production role dependencies are missing or mismatched" =>
                "role-dependencies-missing-or-mismatched"
              case _ => "unknown-refusal"
            }
            val primaryRefusal =
              s"startup refusal code=$refusalCode attemptedRole=${role.wireName}"
            val failureAssertion = try {
              val loopbackPortInventory =
                (stagePorts.toVector ++ Vector(
                  ProductionServiceRole.Worker -> workerPort,
                  ProductionServiceRole.Query -> queryPort
                )).sortBy(_._1.wireName)
                  .map { case (observedRole, port) =>
                    s"${observedRole.wireName}=127.0.0.1:$port"
                  }
                  .mkString(",")
              def boundedExceptionClass(value: String): String =
                if (
                  value != null && value.length <= 160 &&
                  value.matches("[A-Za-z_$][A-Za-z0-9_$.]{0,159}")
                ) value
                else "<invalid-class>"
              val diagnosticFields = startupDiagnostic match {
                case Some(diagnostic) =>
                  val cleanupClasses = diagnostic.cleanupExceptionClasses
                    .take(4)
                    .map(boundedExceptionClass)
                    .mkString("[", ",", "]")
                  s"observedRole=${diagnostic.role.wireName} phase=${diagnostic.phase} " +
                    s"exceptionClass=${boundedExceptionClass(diagnostic.exceptionClass)} " +
                    s"cleanupExceptionClasses=$cleanupClasses "
                case None =>
                  "observedRole=unknown phase=unknown exceptionClass=unknown " +
                    "cleanupExceptionClasses=unknown "
              }
              val suffix = diagnosticFields + s"loopbackPortInventory=$loopbackPortInventory"
              val available = (1024 - primaryRefusal.length - 1).max(0)
              if (available == 0) primaryRefusal
              else s"$primaryRefusal ${suffix.take(available)}"
            } catch {
              case scala.util.control.NonFatal(_) => primaryRefusal
            }
            fail(failureAssertion)
          },
          identity
        )
        launched += running
        val serverPort = running.server.address.getPort
        assertEquals(
          request(serverPort, "GET", "/healthz", userToken).statusCode(),
          200,
          role.wireName
        )
        assertEquals(
          request(serverPort, "GET", "/readyz", userToken).statusCode(),
          200,
          role.wireName
        )
        dependencyAvailable.set(false)
        readinessClock.advance(Duration.ofSeconds(6))
        assertEquals(
          request(serverPort, "GET", "/healthz", userToken).statusCode(),
          200,
          role.wireName
        )
        assertEquals(
          request(serverPort, "GET", "/readyz", userToken).statusCode(),
          503,
          role.wireName
        )
        dependencyAvailable.set(true)
        readinessClock.advance(Duration.ofSeconds(6))
        assertEquals(
          request(serverPort, "GET", "/readyz", userToken).statusCode(),
          200,
          role.wireName
        )
        if (role != ProductionServiceRole.Query) {
          val roleToken = credentialValues.find(_._2 == "role-user-" + role.wireName).get._1
          assertEquals(
            request(
              serverPort,
              "POST",
              "/internal/rpc/" + role.wireName,
              "unmapped-role-token-12345678901234567890",
              Some("{}")
            ).statusCode(),
            401,
            role.wireName
          )
          assertEquals(
            request(serverPort, "POST", "/internal/rpc/" + role.wireName, roleToken, Some("{}"))
              .statusCode(),
            400,
            role.wireName
          )
        } else {
          val queryToken = credentialValues.find(_._2 == "role-user-query").get._1
          assertEquals(
            request(serverPort, "POST", "/v1/query", queryToken, Some("{}"), Some("startup-check"))
              .statusCode(),
            400
          )
        }
      }

      val publicPort = launched.last.server.address.getPort
      val submit =
        request(publicPort, "POST", "/v1/query", userToken, Some(apiBody), Some("cluster-query-1"))
      assertEquals(submit.statusCode(), 202)
      val accepted = ujson.read(submit.body())
      val jobId = accepted("jobId").str
      val queryId = accepted("queryId").str
      assertEquals(
        request(
          publicPort,
          "POST",
          "/v1/query",
          userToken,
          Some(apiBody),
          Some("cluster-query-1"),
          delegatedPrincipal = Some("bob")
        ).statusCode(),
        403,
        "public caller cannot set worker delegation"
      )
      assertEquals(
        request(
          publicPort,
          "POST",
          "/v1/query",
          userToken,
          Some(
            apiBody.replace(
              "\"mode\":\"asynchronous\"",
              "\"ownerId\":\"bob\",\"mode\":\"asynchronous\""
            )
          ),
          Some("cluster-owner-body-probe")
        ).statusCode(),
        400,
        "request body cannot choose durable owner"
      )
      val reservation = state.getJob("alice", jobId).toOption.flatten.get
      val deliveryBusinessId = ProductionWorkflowBusinessId.forReservation(
        businessId,
        "alice",
        jobId,
        reservation.requestDigest,
        sourceId,
        fixture.runId
      )
      sqs.publish(
        Obj(
          "businessId" -> deliveryBusinessId,
          "jobId" -> jobId,
          "callerId" -> "alice",
          "requestDigest" -> reservation.requestDigest,
          "sourceId" -> sourceId,
          "runId" -> fixture.runId,
          "infraGate" -> Obj("productionReady" -> true)
        ).render()
      )
      val completionDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
      var retainedRead = state.getQuery("alice", queryId)
      var retained = retainedRead.toOption.flatten
      while (
        !retained
          .exists(_.state == StoredJobState.Succeeded) && System.nanoTime() < completionDeadline
      ) {
        Thread.sleep(250)
        retainedRead = state.getQuery("alice", queryId)
        retained = retainedRead.toOption.flatten
      }
      def readOutcome[A](read: Either[StorageFailure, Option[A]]): String = read match {
        case Left(error) =>
          val code = Option(error.code)
            .filter(_.matches("[A-Za-z0-9_.-]{1,128}"))
            .getOrElse("unknown")
          s"left:$code"
        case Right(None)    => "missing"
        case Right(Some(_)) => "present"
      }
      def workerThreadSummary(): String = {
        val prefixes = Vector(
          "scholarchain-production-sqs-worker",
          "scholarchain-production-sqs-delivery",
          "scholarchain-model-",
          "scholarchain-dependency-"
        )
        def safeToken(value: String, max: Int): String =
          value.replaceAll("[^A-Za-z0-9_.$<>-]", "_").take(max)
        val summaries = Thread.getAllStackTraces.asScala.iterator
          .filter { case (thread, _) => prefixes.exists(thread.getName.startsWith) }
          .toVector
          .sortBy(_._1.getName)
          .take(8)
          .map { case (thread, frames) =>
            val prefix = prefixes.find(thread.getName.startsWith).get
            val name = prefix + safeToken(thread.getName.drop(prefix.length), 96)
            val safeFrames = frames.take(8).map { frame =>
              s"${safeToken(frame.getClassName, 160)}#${safeToken(frame.getMethodName, 96)}:${frame.getLineNumber}"
            }
            s"$name[${safeFrames.mkString(",")}]"
          }
        summaries.mkString(";")
      }
      lazy val failureContext: String = {
        val jobRead = state.getJob("alice", jobId)
        val workerFailureContext = jobRead match {
          case Left(error) =>
            val code = Option(error.code)
              .filter(_.matches("[A-Za-z0-9_.-]{1,128}"))
              .getOrElse("unknown")
            s"job=left:$code"
          case Right(None)      => "job=missing"
          case Right(Some(job)) =>
            val safeStage =
              job.stage.filter(_.matches("[A-Za-z0-9_.-]{1,64}")).getOrElse("unknown")
            val safeCode =
              job.errorCode.filter(_.matches("[A-Za-z0-9_.-]{1,128}")).getOrElse("unknown")
            s"job=${job.state},stage=$safeStage,errorCode=$safeCode"
        }
        val safeQueueActions = sqs.actionCounts.filter { case (name, _) =>
          Set("ReceiveMessage", "DeleteMessage", "ChangeMessageVisibility", "GetQueueAttributes")
            .contains(name)
        }
        val safeDynamoEvents = ddb.eventCounts.filter { case (name, _) =>
          Set("dynamo:put", "dynamo:get-audit", "dynamo:get-state", "dynamo:query").contains(name)
        }
        val summary =
          s"$workerFailureContext,queryRead=${readOutcome(retainedRead)},queueActions=$safeQueueActions,dynamoEvents=$safeDynamoEvents,queueAcks=${sqs.deletes},modelCalls=${modelCalls.get()},threads=${workerThreadSummary()}"
        summary.take(4096)
      }
      assertEquals(
        retained.map(_.state),
        Some(StoredJobState.Succeeded),
        s"worker RPC pipeline did not complete in its local bound ($failureContext)"
      )
      val result = request(publicPort, "GET", s"/v1/query-results/$queryId", userToken)
      val evidence = request(publicPort, "GET", s"/v1/queries/$queryId/evidence", userToken)
      assertEquals(result.statusCode(), 200)
      assertEquals(evidence.statusCode(), 200)
      val claims = ujson.read(result.body())("claims").arr.toVector
      val evidenceRows = ujson.read(evidence.body())("evidence").arr.toVector
      val evidenceIds =
        evidenceRows.flatMap(_.obj.get("evidenceId").collect { case Str(id) => id }).toSet
      assert(claims.nonEmpty)
      assert(
        evidenceIds.nonEmpty && claims
          .flatMap(_("evidenceIds").arr.toVector.map(_.str))
          .toSet
          .subsetOf(evidenceIds)
      )
      assertEquals(
        request(publicPort, "GET", s"/v1/query-results/$queryId", otherToken).statusCode(),
        404
      )
      val replay =
        request(publicPort, "POST", "/v1/query", userToken, Some(apiBody), Some("cluster-query-1"))
      assertEquals(replay.statusCode(), 202)
      assertEquals(ujson.read(replay.body())("jobId"), accepted("jobId"))
      assertEquals(ujson.read(replay.body())("queryId"), accepted("queryId"))
      assertEquals(sqs.deletes, 1)
      assertEquals(modelCalls.get(), 2, "durable replay must not rerun scripted provider stages")

      val synchronousBody =
        apiBody.replace("\"mode\":\"asynchronous\"", "\"mode\":\"synchronous\"")
      val dispatchesBeforeSync = dispatchCalls.get()
      publishSynchronousDelivery.set(true)
      val synchronous = try
        request(
          publicPort,
          "POST",
          "/v1/query",
          userToken,
          Some(synchronousBody),
          Some("cluster-query-sync-1"),
          trace = "trace-sync-first",
          requestId = "request-sync-first"
        )
      finally publishSynchronousDelivery.set(false)
      assertEquals(synchronous.statusCode(), 200, "synchronous submit returns the completed answer")
      val synchronousResult = ujson.read(synchronous.body())
      assertEquals(synchronousResult("mode").str, "synchronous")
      val synchronousQueryId = synchronousResult("queryId").str
      val synchronousClaims = synchronousResult("claims").arr.toVector
      assert(synchronousClaims.nonEmpty, "synchronous response must contain evidence-backed claims")
      val synchronousEvidenceResponse =
        request(publicPort, "GET", s"/v1/queries/$synchronousQueryId/evidence", userToken)
      assertEquals(synchronousEvidenceResponse.statusCode(), 200)
      val synchronousEvidenceIds = ujson
        .read(synchronousEvidenceResponse.body())("evidence")
        .arr
        .toVector
        .flatMap(_.obj.get("evidenceId").collect { case Str(id) => id })
        .toSet
      val synchronousCitedIds =
        synchronousClaims.flatMap(_("evidenceIds").arr.toVector.map(_.str)).toSet
      assert(
        synchronousCitedIds.nonEmpty && synchronousCitedIds.subsetOf(synchronousEvidenceIds),
        "synchronous claims must cite evidence fetched from the durable query endpoint"
      )
      assertEquals(
        request(publicPort, "GET", s"/v1/query-results/$synchronousQueryId", otherToken)
          .statusCode(),
        404,
        "synchronous result remains caller-owned"
      )
      assertEquals(dispatchCalls.get(), dispatchesBeforeSync + 1)
      assertEquals(sqs.deletes, 2, "worker must acknowledge the synchronous reservation")
      assertEquals(
        modelCalls.get(),
        4,
        "the scripted planner and synthesis run once per distinct query"
      )

      val synchronousReplay = request(
        publicPort,
        "POST",
        "/v1/query",
        userToken,
        Some(synchronousBody),
        Some("cluster-query-sync-1"),
        trace = "trace-sync-replay",
        requestId = "request-sync-replay"
      )
      assertEquals(
        synchronousReplay.statusCode(),
        200,
        "synchronous idempotent replay returns the answer"
      )
      val synchronousReplayedResult = ujson.read(synchronousReplay.body())
      assertEquals(synchronousReplayedResult("mode").str, "synchronous")
      assertEquals(synchronousReplayedResult("queryId").str, synchronousQueryId)
      assertEquals(synchronousReplayedResult("claims"), synchronousResult("claims"))
      assertEquals(synchronousReplayedResult("answer"), synchronousResult("answer"))
      assertEquals(
        dispatchCalls.get(),
        dispatchesBeforeSync + 1,
        "synchronous replay must not dispatch again"
      )
      assertEquals(
        sqs.deletes,
        2,
        "synchronous replay must not publish or acknowledge another delivery"
      )
      assertEquals(modelCalls.get(), 4, "synchronous replay must not rerun scripted model stages")

      val workerServer = launched.find(_.roleName == ProductionServiceRole.Worker.wireName).get
      val workerMetricsForbidden =
        request(workerServer.server.address.getPort, "GET", "/metrics", otherToken)
      assertEquals(
        workerMetricsForbidden.statusCode(),
        403,
        "read-only tenant cannot scrape worker metrics"
      )
      val workerMetricsResponse =
        request(workerServer.server.address.getPort, "GET", "/metrics", userToken)
      assertEquals(workerMetricsResponse.statusCode(), 200)
      val workerMetrics = workerMetricsResponse.body()
      assert(workerMetrics.getBytes(StandardCharsets.UTF_8).length <= 64 * 1024)
      def metricValue(sample: String): Long = {
        val line = workerMetrics.linesIterator
          .find(_.startsWith(sample + " "))
          .getOrElse(fail(s"worker metrics missing bounded sample: $sample"))
        line.substring(sample.length + 1).toLong
      }
      def modelSample(name: String, stage: String): String =
        s"$name{stage=\"$stage\",model_id=\"synthetic-phase13-${
            if (stage == "planner_model") "planner" else "synthesis"
          }\",outcome=\"2xx\"}"
      val plannerRequests =
        metricValue(modelSample("scholarchain_llm_requests_total", "planner_model"))
      val synthesisRequests =
        metricValue(modelSample("scholarchain_llm_requests_total", "synthesis_model"))
      assertEquals(plannerRequests, 2L, "two distinct queries each admit one planner attempt")
      assertEquals(synthesisRequests, 2L, "two distinct queries each admit one synthesis attempt")
      val plannerRetries =
        metricValue(modelSample("scholarchain_llm_retries_total", "planner_model"))
      val synthesisRetries =
        metricValue(modelSample("scholarchain_llm_retries_total", "synthesis_model"))
      assertEquals(plannerRetries, 0L)
      assertEquals(synthesisRetries, 0L)
      def unknownUsageSample(stage: String): String =
        s"scholarchain_llm_token_usage_events_total{stage=\"$stage\",model_id=\"synthetic-phase13-${
            if (stage == "planner_model") "planner" else "synthesis"
          }\",outcome=\"2xx\",known=\"false\"}"
      assertEquals(metricValue(unknownUsageSample("planner_model")), 2L)
      assertEquals(metricValue(unknownUsageSample("synthesis_model")), 2L)
      assert(
        metricValue(modelSample("scholarchain_llm_latency_milliseconds_sum", "planner_model")) >= 0L
      )
      assert(
        metricValue(
          modelSample("scholarchain_llm_latency_milliseconds_sum", "synthesis_model")
        ) >= 0L
      )
      val workerHistogramInf = workerMetrics.linesIterator
        .find(line =>
          line.startsWith("scholarchain_http_latency_milliseconds_bucket{role=\"worker\",") &&
            line.contains("le=\"+Inf\"} ")
        )
        .map(line => line.substring(line.lastIndexOf(' ') + 1).toLong)
        .getOrElse(fail("worker metrics missing the fixed +Inf HTTP latency bucket"))
      assert(workerHistogramInf > 0L)

      val verificationServer = launched
        .find(_.roleName == ProductionServiceRole.Verification.wireName)
        .get
      val verificationMetricsResponse = request(
        verificationServer.server.address.getPort,
        "GET",
        "/metrics",
        userToken
      )
      assertEquals(verificationMetricsResponse.statusCode(), 200)
      val verificationMetrics = verificationMetricsResponse.body()
      assert(verificationMetrics.getBytes(StandardCharsets.UTF_8).length <= 64 * 1024)
      val verificationCounts = Vector(
        "Verified",
        "PartiallySupported",
        "Unsupported",
        "Conflicting"
      )
        .map { status =>
          val sample =
            s"scholarchain_verification_claims_total{role=\"verification\",verification_status=\"$status\"}"
          val count = verificationMetrics.linesIterator
            .find(_.startsWith(sample + " "))
            .map(line => line.substring(sample.length + 1).toLong)
            .getOrElse(0L)
          status -> count
        }
      assert(
        verificationCounts.exists(_._2 > 0L),
        "verification metrics must report observed claim outcomes"
      )
      val metricReceipt = Obj(
        "plannerAttempts" -> plannerRequests,
        "synthesisAttempts" -> synthesisRequests,
        "plannerRetries" -> plannerRetries,
        "synthesisRetries" -> synthesisRetries,
        "plannerUnknownUsageEvents" -> metricValue(unknownUsageSample("planner_model")),
        "synthesisUnknownUsageEvents" -> metricValue(unknownUsageSample("synthesis_model")),
        "workerHttpLatencyPlusInf" -> workerHistogramInf,
        "verificationClaims" -> Obj.from(
          verificationCounts.map { case (status, count) => status -> Num(count.toDouble) }
        )
      )
      assert(sqs.exchangeCalls > 1, "worker queue exercises the shared SQS exchange repeatedly")
      assertEquals(
        sqs.exchangeClientsCreated,
        1,
        "loopback SQS fixture owns one reusable HTTP client"
      )

      val publicationValue = claims.iterator
        .flatMap(
          _.obj
            .get("fact")
            .flatMap(_.objOpt)
            .flatMap(_.get("metricValue"))
            .collect { case value: Num => value }
        )
        .take(1)
        .toVector
        .headOption
        .getOrElse(Null)
      val sampledClaim = claims.head
      val sampledEvidenceId = sampledClaim("evidenceIds").arr.head.str
      val sampledEvidence =
        evidenceRows.find(_.obj.get("evidenceId").contains(Str(sampledEvidenceId))).get
      val sampledEvidenceText = sampledEvidence.obj
        .get("text")
        .collect { case Str(text) if text.nonEmpty => text }
        .getOrElse(fail("fetched supporting evidence must include its synthetic source text"))
      val sampledFact = sampledClaim.obj
        .get("fact")
        .flatMap(_.objOpt)
        .map { fact =>
          val allowed = Set(
            "factType",
            "researcherId",
            "metric",
            "metricValue",
            "metricDefinitionVersion",
            "window",
            "runId",
            "workId",
            "title",
            "supportingWorkIds",
            "communityId",
            "componentId"
          )
          Obj.from(fact.value.toVector.filter { case (key, _) => allowed.contains(key) })
        }
        .getOrElse(Null)
      val sampledProvenance = sampledEvidence.obj
        .get("provenance")
        .flatMap(_.objOpt)
        .map { provenance =>
          val allowed = Set(
            "sourceType",
            "sourceName",
            "sourceRecordId",
            "snapshotVersion",
            "schemaVersion",
            "runId",
            "derivation",
            "policyVersion"
          )
          Obj.from(provenance.value.toVector.filter { case (key, _) => allowed.contains(key) })
        }
        .getOrElse(Obj())
      assert(
        Set("sourceType", "sourceName", "sourceRecordId", "runId").subsetOf(
          sampledProvenance.obj.keySet
        ),
        "fetched evidence sample must include source and run provenance"
      )
      val evidenceSample = Obj(
        "evidenceId" -> sampledEvidenceId,
        "evidenceType" -> sampledEvidence.obj.getOrElse("evidenceType", Null),
        "text" -> sampledEvidenceText.take(256),
        "provenance" -> sampledProvenance
      )
      val claimSample = Obj(
        "claimId" -> sampledClaim.obj.getOrElse("claimId", Null),
        "text" -> sampledClaim.obj
          .get("text")
          .collect { case Str(text) => Str(text.take(256)) }
          .getOrElse(Null),
        "fact" -> sampledFact,
        "evidenceIds" -> Arr.from(sampledClaim("evidenceIds").arr.take(8))
      )
      val receipt = Obj(
        "queryHash" -> Hashing.sha256(apiBody),
        "jobId" -> jobId,
        "queryId" -> queryId,
        "claimCount" -> claims.size,
        "evidenceIdCount" -> evidenceIds.size,
        "evidenceIds" -> Arr.from(evidenceIds.toVector.sorted.take(16)),
        "publicationValue" -> publicationValue,
        "claimSample" -> claimSample,
        "fetchedEvidenceSample" -> evidenceSample,
        "modelCalls" -> modelCalls.get(),
        "workerModelMetrics" -> metricReceipt,
        "fixture" -> "synthetic-loopback",
        "embedding" -> "protocol-only",
        "generation" -> "scripted"
      )
      val receiptJson = receipt.render()
      assert(
        receiptJson.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 4096,
        "sanitized local evidence receipt must remain within 4 KiB"
      )
      System.err.println("PHASE13_LOCAL_QUERY_EVIDENCE " + receiptJson)
    } finally {
      launched.reverseIterator.foreach(service =>
        try service.close()
        catch { case _: Throwable => () }
      )
      sqs.close(); ddb.close()
    }
  }

  private def freePort(): Int = {
    val socket = new java.net.ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }
}
