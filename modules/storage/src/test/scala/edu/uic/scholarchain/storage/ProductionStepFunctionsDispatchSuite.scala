package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.{InetSocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import ujson.*

/** Actual loopback Step Functions protocol fixture; no AWS endpoint or credentials are used. */
final class ProductionStepFunctionsDispatchSuite extends FunSuite {
  private val region = "us-east-2"
  private val account = "123456789012"
  private val stateMachine = s"arn:aws:states:$region:$account:stateMachine:phase13-bounded"
  private def definitionFor(ready: Boolean): Value = Obj(
    "Comment" -> "synthetic state machine",
    "StartAt" -> "ProductionWorkerGate",
    "States" -> Obj(
      "ProductionWorkerGate" -> Obj(
        "Type" -> "Pass",
        "Result" -> Obj("productionReady" -> Bool(ready)),
        "ResultPath" -> "$.infraGate",
        "Next" -> "WorkerAvailable"
      ),
      "WorkerAvailable" -> Obj(
        "Type" -> "Choice",
        "Choices" -> Arr(
          Obj(
            "Variable" -> "$.infraGate.productionReady",
            "BooleanEquals" -> true,
            "Next" -> "Dispatch"
          )
        ),
        "Default" -> "Blocked"
      ),
      "Blocked" -> Obj("Type" -> "Fail"),
      "Dispatch" -> Obj("Type" -> "Task", "Resource" -> "arn:aws:states:::sqs:sendMessage")
    )
  )
  private val definition = definitionFor(ready = true)
  private val closedDefinition = definitionFor(ready = false)
  private val missingGateDefinition = definitionFor(ready = true)
  missingGateDefinition("States")("ProductionWorkerGate")("Result") = Obj()
  private val definitionSha = Hashing.sha256(CanonicalJson.render(definition))
  private val closedDefinitionSha = Hashing.sha256(CanonicalJson.render(closedDefinition))
  private val missingGateDefinitionSha = Hashing.sha256(CanonicalJson.render(missingGateDefinition))
  private val request = WorkflowDispatchRequest(
    "business-id-1",
    "job-00000000-0000-4000-8000-000000000001",
    "caller-a",
    "a" * 64,
    "source-001",
    "run-001",
    System.currentTimeMillis()
  )
  private val name = "job-" + Hashing.sha256(request.businessId)
  private val executionArn = stateMachine.replace(":stateMachine:", ":execution:") + ":" + name
  private def binding(endpoint: URI, hash: String = definitionSha) = StepFunctionsExecutionBinding(
    region,
    account,
    stateMachine,
    hash,
    "source-001",
    "run-001",
    loopbackEndpointForTests = Some(endpoint)
  )

  private final class LoopbackExchange extends StorageHttpExchange {
    private val client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build()
    def send(
        request: StorageHttpRequest,
        timeoutMillis: Long,
        maxResponseBodyBytes: Long
    ): StorageHttpResponse = {
      val builder =
        HttpRequest.newBuilder(request.uri).timeout(java.time.Duration.ofMillis(timeoutMillis))
      request.headers.foreach { case (key, value) => builder.header(key, value) }
      val http = builder.POST(HttpRequest.BodyPublishers.ofByteArray(request.body)).build()
      val response = client.send(http, HttpResponse.BodyHandlers.ofByteArray())
      require(response.body().length.toLong <= maxResponseBodyBytes)
      StorageHttpResponse(
        response.statusCode(),
        response
          .headers()
          .map()
          .asScala
          .iterator
          .map { case (k, v) =>
            k.toLowerCase(java.util.Locale.ROOT) -> v.asScala.mkString(",")
          }
          .toMap,
        response.body()
      )
    }
  }

  private final class Fixture(
      state: String = "RUNNING",
      duplicate: Boolean = false,
      wrongInput: Boolean = false,
      wrongDefinition: Boolean = false,
      wrongDefinitionHash: Boolean = false,
      wrongType: Boolean = false,
      gateClosed: Boolean = false,
      gateMissing: Boolean = false,
      abortStart: Boolean = false
  ) {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    var starts = 0
    var describes = 0
    var definitionReads = 0
    var observedInput = ""
    var signedHeaders = true
    server.createContext(
      "/",
      (exchange: HttpExchange) => {
        val action = exchange.getRequestHeaders.getFirst("X-Amz-Target")
        signedHeaders = signedHeaders && exchange.getRequestHeaders.getFirst(
          "Authorization"
        ) == "synthetic-signature"
        val body =
          ujson.read(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
        val (status, response, headers) = action match {
          case "AWSStepFunctions.DescribeStateMachine" =>
            definitionReads += 1
            (
              200,
              Obj(
                "stateMachineArn" -> (if (wrongDefinition) stateMachine + "-other"
                                      else stateMachine),
                "type" -> (if (wrongType) "EXPRESS" else "STANDARD"),
                "definition" -> CanonicalJson.render(
                  if (wrongDefinitionHash) Obj("StartAt" -> "other")
                  else if (gateClosed) closedDefinition
                  else if (gateMissing) missingGateDefinition
                  else definition
                )
              ),
              Map.empty[String, String]
            )
          case "AWSStepFunctions.StartExecution" =>
            starts += 1
            observedInput = body("input").str
            if (abortStart) (-1, Obj(), Map.empty[String, String])
            else if (duplicate)
              (
                400,
                Obj("__type" -> "ExecutionAlreadyExists"),
                Map("X-Amzn-Errortype" -> "ExecutionAlreadyExists")
              )
            else
              (
                200,
                Obj("executionArn" -> executionArn, "startDate" -> 1),
                Map.empty[String, String]
              )
          case "AWSStepFunctions.DescribeExecution" =>
            describes += 1
            var retainedInput = observedInput
            if (retainedInput.isEmpty)
              retainedInput = CanonicalJson.render(
                Obj(
                  "businessId" -> request.businessId,
                  "jobId" -> request.jobId,
                  "callerId" -> request.callerId,
                  "requestDigest" -> request.requestDigest,
                  "sourceId" -> request.sourceId,
                  "runId" -> request.runId
                )
              )
            if (wrongInput) retainedInput = retainedInput.replace("source-001", "source-other")
            (
              200,
              Obj(
                "executionArn" -> executionArn,
                "stateMachineArn" -> stateMachine,
                "name" -> name,
                "status" -> state,
                "input" -> retainedInput
              ),
              Map.empty[String, String]
            )
          case _ => (400, Obj("code" -> "UnknownAction"), Map.empty[String, String])
        }
        if (status < 0) exchange.close()
        else {
          headers.foreach { case (key, value) => exchange.getResponseHeaders.add(key, value) }
          val bytes = response.render().getBytes(StandardCharsets.UTF_8)
          exchange.sendResponseHeaders(status, bytes.length.toLong)
          exchange.getResponseBody.write(bytes)
          exchange.close()
        }
      }
    )
    server.start()
    val endpoint = URI.create("http://127.0.0.1:" + server.getAddress.getPort)
    val signer = new StorageHttpSigner {
      def sign(value: StorageHttpRequest): StorageHttpRequest =
        value.copy(headers = value.headers + ("Authorization" -> "synthetic-signature"))
    }
    val bindingSha =
      if (gateClosed) closedDefinitionSha
      else if (gateMissing) missingGateDefinitionSha
      else definitionSha
    val client = ProductionStepFunctionsDispatchTransport.create(
      binding(endpoint, bindingSha),
      signer,
      () => new LoopbackExchange
    )
    def close(): Unit = server.stop(0)
  }

  test("canonical stable dispatch accepts a new execution and records source/run binding") {
    val fixture = new Fixture()
    try {
      val result = fixture.client.dispatch(request)
      val inputHash = Hashing.sha256(
        CanonicalJson.render(
          Obj(
            "businessId" -> request.businessId,
            "jobId" -> request.jobId,
            "callerId" -> request.callerId,
            "requestDigest" -> request.requestDigest,
            "sourceId" -> request.sourceId,
            "runId" -> request.runId
          )
        )
      )
      assertEquals(result, WorkflowDispatchResult.Accepted(executionArn, inputHash))
      assertEquals(fixture.starts, 1)
      assertEquals(fixture.describes, 0)
      assertEquals(fixture.definitionReads, 1)
      assert(fixture.client.probeProductionWorkerGate().productionReady)
      assert(fixture.signedHeaders)
      assertEquals(
        ujson.read(fixture.observedInput).obj.keySet.toSet,
        Set("businessId", "jobId", "callerId", "requestDigest", "sourceId", "runId")
      )
    } finally fixture.close()
  }

  test(
    "ExecutionAlreadyExists is resolved by exact Describe readback and closed success means dispatched"
  ) {
    val fixture = new Fixture(state = "SUCCEEDED", duplicate = true)
    try {
      val result = fixture.client.dispatch(request)
      assertEquals(
        result,
        WorkflowDispatchResult.AlreadyDispatched(
          executionArn,
          "SUCCEEDED",
          Hashing.sha256(fixture.observedInput)
        )
      )
      assertEquals(fixture.starts, 1)
      assertEquals(fixture.describes, 1)
    } finally fixture.close()
  }

  test(
    "wrong retained input, definition, account, source/run, or failed terminal execution fail closed"
  ) {
    val wrongInput = new Fixture(duplicate = true, wrongInput = true)
    val wrongDefinition = new Fixture(wrongDefinition = true)
    val wrongDefinitionHash = new Fixture(wrongDefinitionHash = true)
    val wrongType = new Fixture(wrongType = true)
    val failed = new Fixture(state = "FAILED", duplicate = true)
    try {
      assertEquals(
        wrongInput.client.dispatch(request),
        WorkflowDispatchResult.Rejected("ExecutionBindingConflict")
      )
      assertEquals(wrongInput.starts, 1)
      assertEquals(
        wrongDefinition.client.dispatch(request),
        WorkflowDispatchResult.Rejected("StateMachineDefinitionMismatch")
      )
      assertEquals(wrongDefinition.starts, 0)
      assertEquals(
        wrongDefinitionHash.client.dispatch(request),
        WorkflowDispatchResult.Rejected("StateMachineDefinitionMismatch")
      )
      assertEquals(wrongDefinitionHash.starts, 0)
      assertEquals(
        wrongType.client.dispatch(request),
        WorkflowDispatchResult.Rejected("StateMachineDefinitionMismatch")
      )
      assertEquals(wrongType.starts, 0)
      assertEquals(
        failed.client.dispatch(request),
        WorkflowDispatchResult.Rejected("PriorExecutionFailed")
      )
      assertEquals(failed.starts, 1)
    } finally {
      wrongInput.close(); wrongDefinition.close(); wrongDefinitionHash.close(); wrongType.close();
      failed.close()
    }
    val fixture = new Fixture()
    try {
      assertEquals(
        fixture.client.dispatch(request.copy(sourceId = "source-other")),
        WorkflowDispatchResult.Rejected("SourceRunBindingConflict")
      )
      assertEquals(fixture.definitionReads, 0)
    } finally fixture.close()
    intercept[IllegalArgumentException] {
      StepFunctionsExecutionBinding(
        region,
        "999999999999",
        stateMachine,
        definitionSha,
        "source-001",
        "run-001"
      )
    }
  }

  test("uncertain StartExecution is never automatically retried") {
    val fixture = new Fixture(abortStart = true)
    try {
      val result = fixture.client.dispatch(request)
      assert(result.isInstanceOf[WorkflowDispatchResult.Uncertain])
      assertEquals(fixture.starts, 1)
      assertEquals(fixture.describes, 0)
    } finally fixture.close()
  }

  test("permanent reservation cannot reuse a Step Functions name after the 90 day name horizon") {
    val fixture = new Fixture()
    try {
      val old = request.copy(reservationCreatedAtEpochMillis =
        System.currentTimeMillis() - 90L * 24 * 60 * 60 * 1000
      )
      assertEquals(
        fixture.client.dispatch(old),
        WorkflowDispatchResult.Rejected("PermanentReservationDispatchWindowElapsed")
      )
      assertEquals(fixture.definitionReads, 0)
      assertEquals(fixture.starts, 0)
    } finally fixture.close()
  }

  test(
    "verified false productionReady gate prevents StartExecution and true requires the exact workflow shape"
  ) {
    val closed = new Fixture(gateClosed = true)
    try {
      assertEquals(closed.client.probeProductionWorkerGate(), ProductionWorkerGate.Result.Closed)
      assertEquals(
        closed.client.dispatch(request),
        WorkflowDispatchResult.Rejected("ProductionGateClosed")
      )
      assertEquals(closed.starts, 0)
    } finally closed.close()
    val missing = new Fixture(wrongDefinitionHash = true)
    try {
      assertEquals(
        missing.client.probeProductionWorkerGate(),
        ProductionWorkerGate.Result.StateMachineDefinitionMismatch
      )
      assertEquals(missing.starts, 0)
    } finally missing.close()
    val absent = new Fixture(gateMissing = true)
    try {
      assertEquals(absent.client.probeProductionWorkerGate(), ProductionWorkerGate.Result.Missing)
      assertEquals(
        absent.client.dispatch(request),
        WorkflowDispatchResult.Rejected("ProductionGateMissing")
      )
      assertEquals(absent.starts, 0)
    } finally absent.close()
  }
}
