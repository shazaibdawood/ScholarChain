package edu.uic.scholarchain.storage

import java.net.URI
import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal
import ujson.*

final case class StepFunctionsExecutionBinding(
    region: String,
    accountId: String,
    stateMachineArn: String,
    stateMachineDefinitionSha256: String,
    sourceId: String,
    runId: String,
    maxRequestBytes: Int = 64 * 1024,
    maxResponseBytes: Int = 64 * 1024,
    requestTimeoutMillis: Long = 5000L,
    operationTimeoutMillis: Long = 10000L,
    loopbackEndpointForTests: Option[URI] = None
) {
  require(region.matches("[a-z]{2}(-[a-z]+)+-[0-9]+") && accountId.matches("[0-9]{12}"))
  require(
    stateMachineArn.matches(s"arn:aws:states:$region:$accountId:stateMachine:[A-Za-z0-9_-]{1,80}")
  )
  require(stateMachineDefinitionSha256.matches("[0-9a-f]{64}"))
  require(
    sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}") && runId.matches(
      "[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
    )
  )
  require(
    maxRequestBytes >= 1024 && maxRequestBytes <= 256 * 1024 && maxResponseBytes >= 1024 && maxResponseBytes <= 256 * 1024
  )
  require(
    requestTimeoutMillis > 0 && operationTimeoutMillis >= requestTimeoutMillis && operationTimeoutMillis <= 30000L
  )
  loopbackEndpointForTests.foreach { endpoint =>
    require(
      endpoint.isAbsolute && endpoint.getScheme == "http" && Set("127.0.0.1", "::1").contains(
        endpoint.getHost
      ) &&
        endpoint.getPort > 0 && endpoint.getUserInfo == null && endpoint.getRawPath.isEmpty && endpoint.getRawQuery == null && endpoint.getFragment == null
    )
  }
  override def toString: String =
    s"StepFunctionsExecutionBinding(region=$region,stateMachine=<configured>,definition=<pinned>)"
}

final case class WorkflowDispatchRequest(
    businessId: String,
    jobId: String,
    callerId: String,
    requestDigest: String,
    sourceId: String,
    runId: String,
    reservationCreatedAtEpochMillis: Long
) {
  require(businessId.nonEmpty && businessId.length <= 512 && !businessId.exists(_.isControl))
  require(
    jobId.matches(
      "job-[A-Za-z0-9-]{1,80}"
    ) && callerId.nonEmpty && callerId.length <= 256 && !callerId.exists(_.isControl)
  )
  require(requestDigest.matches("[0-9a-f]{64}"))
  require(
    sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}") && runId.matches(
      "[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
    )
  )
  require(reservationCreatedAtEpochMillis > 0L)
  override def toString: String =
    "WorkflowDispatchRequest(businessId=<redacted>,callerId=<redacted>,sourceId=<configured>,runId=<configured>)"
}

sealed trait WorkflowDispatchResult
object WorkflowDispatchResult {
  final case class Accepted(executionArn: String, inputSha256: String)
      extends WorkflowDispatchResult
  final case class AlreadyDispatched(executionArn: String, state: String, inputSha256: String)
      extends WorkflowDispatchResult
  final case class Rejected(code: String) extends WorkflowDispatchResult
  final case class Uncertain(inputSha256: String) extends WorkflowDispatchResult
}
trait ProductionWorkflowDispatchPort {
  def dispatch(request: WorkflowDispatchRequest): WorkflowDispatchResult
}

object ProductionWorkerGate {
  enum Result {
    case VerifiedOpen(stateMachineArn: String, definitionSha256: String, checkedAtEpochMillis: Long)
    case Closed
    case Missing
    case StateMachineDefinitionMismatch
    case Invalid
    case Unavailable
    def productionReady: Boolean = this match {
      case Result.VerifiedOpen(_, _, _) => true
      case _                            => false
    }
  }
}
trait ProductionWorkerGateProbe { def probeProductionWorkerGate(): ProductionWorkerGate.Result }

/** Bounded AWS Step Functions JSON protocol. It never retries StartExecution; duplicates are
  * accepted only after exact DescribeExecution readback. A success here proves dispatch only.
  */
final class ProductionStepFunctionsDispatchTransport private (
    binding: StepFunctionsExecutionBinding,
    signer: Option[StorageHttpSigner],
    exchangeFactory: () => StorageHttpExchange,
    clockMillis: () => Long
) extends ProductionWorkflowDispatchPort
    with ProductionWorkerGateProbe {
  require(binding != null && exchangeFactory != null && clockMillis != null)
  require(
    binding.loopbackEndpointForTests.nonEmpty || signer.nonEmpty,
    "explicit AWS signer is required"
  )
  private val endpoint = binding.loopbackEndpointForTests.getOrElse(
    URI.create("https://states." + binding.region + ".amazonaws.com")
  )
  private val executionPrefix =
    binding.stateMachineArn.replace(":stateMachine:", ":execution:") + ":"

  private def executionName(businessId: String): String = "job-" + Hashing.sha256(businessId)
  private def canonicalInput(request: WorkflowDispatchRequest): String = CanonicalJson.render(
    Obj(
      "businessId" -> request.businessId,
      "jobId" -> request.jobId,
      "callerId" -> request.callerId,
      "requestDigest" -> request.requestDigest,
      "sourceId" -> request.sourceId,
      "runId" -> request.runId
    )
  )
  private def signAndSend(
      operation: StorageHttpOperation,
      body: Value,
      resource: String
  ): StorageHttpResponse = {
    val bytes = AwsHttpEncoding.jsonBody(body)
    require(bytes.length <= binding.maxRequestBytes, "Step Functions request exceeds byte bound")
    val deadline = Math.addExact(clockMillis(), binding.operationTimeoutMillis)
    val guard = new StorageCallGuard(
      1,
      binding.maxRequestBytes.toLong + binding.maxResponseBytes.toLong,
      deadline,
      binding.requestTimeoutMillis,
      clockMillis
    )
    val exchange = exchangeFactory()
    try {
      val action = operation match {
        case StorageHttpOperation.StepFunctionsStartExecution       => "StartExecution"
        case StorageHttpOperation.StepFunctionsDescribeExecution    => "DescribeExecution"
        case StorageHttpOperation.StepFunctionsDescribeStateMachine => "DescribeStateMachine"
        case _                                                      =>
          throw StorageFailure("UnsupportedOperation", "not a Step Functions request", false)
      }
      val req = StorageHttpRequest(
        operation,
        endpoint.resolve("/"),
        resource,
        Map(
          "Content-Type" -> "application/x-amz-json-1.0",
          "X-Amz-Target" -> s"AWSStepFunctions.$action"
        ),
        bytes
      )
      guard.request { permit =>
        permit.checkActive()
        val signed = signer match {
          case Some(value)                                       => value.sign(req)
          case None if binding.loopbackEndpointForTests.nonEmpty => req
          case None                                              =>
            throw StorageFailure("SignerRequired", "Step Functions signing is required", false)
        }
        require(
          signed.uri == req.uri && signed.operation == req.operation && signed.resource == req.resource && signed.method == req.method &&
            java.util.Arrays.equals(signed.body, req.body),
          "signer changed Step Functions request semantics"
        )
        if (binding.loopbackEndpointForTests.isEmpty)
          require(
            signed.headers.keys.exists(_.equalsIgnoreCase("authorization")) && signed.headers.keys
              .exists(_.equalsIgnoreCase("x-amz-date")),
            "signed AWS headers are required"
          )
        val remaining = deadline - clockMillis()
        if (remaining <= 0L)
          throw StorageFailure(
            "StepFunctionsDeadline",
            "workflow dispatch deadline elapsed",
            false,
            outcomeUncertain = operation == StorageHttpOperation.StepFunctionsStartExecution
          )
        val response = try
          exchange.send(
            signed,
            math.min(binding.requestTimeoutMillis, remaining),
            binding.maxResponseBytes.toLong
          )
        catch {
          case NonFatal(_) =>
            throw StorageFailure(
              if (
                operation == StorageHttpOperation.StepFunctionsDescribeExecution || operation == StorageHttpOperation.StepFunctionsDescribeStateMachine
              ) "StepFunctionsReadFailed"
              else "StepFunctionsOutcomeUncertain",
              "Step Functions request failed after dispatch",
              operation != StorageHttpOperation.StepFunctionsStartExecution,
              outcomeUncertain = operation == StorageHttpOperation.StepFunctionsStartExecution
            )
        }
        require(
          response.body.length <= binding.maxResponseBytes,
          "Step Functions response exceeds byte bound"
        )
        if (response.status >= 300 && response.status < 400)
          throw StorageFailure(
            "RedirectRejected",
            "Step Functions redirects are disabled",
            false,
            outcomeUncertain = operation == StorageHttpOperation.StepFunctionsStartExecution
          )
        response
      }
    } finally {
      guard.close()
      exchange match { case closeable: AutoCloseable => closeable.close(); case _ => () }
    }
  }

  private def errorCode(response: StorageHttpResponse): String = {
    val header =
      response.headers.get("x-amzn-errortype").orElse(response.headers.get("x-amz-errortype"))
    val body = scala.util
      .Try(ujson.read(new String(response.body, StandardCharsets.UTF_8)))
      .toOption
      .filter(_.isInstanceOf[Obj])
      .flatMap(v => v.obj.get("__type").orElse(v.obj.get("code")))
      .collect { case Str(s) if s.length <= 256 => s }
    header
      .orElse(body)
      .getOrElse("Http" + response.status.toString)
      .takeWhile(_ != ':')
      .split("#")
      .last
      .split("\\.")
      .last
  }
  private def json(response: StorageHttpResponse): Value = {
    if (response.status < 200 || response.status >= 300)
      throw StorageFailure(errorCode(response), "Step Functions returned an error", false)
    ujson.read(new String(response.body, StandardCharsets.UTF_8))
  }
  private def validOpenCodedWorkflow(
      definition: Value
  ): Either[ProductionWorkerGate.Result, Boolean] = {
    definition.objOpt.flatMap(_.get("States")) match {
      case None              => Left(ProductionWorkerGate.Result.Missing)
      case Some(statesValue) =>
        statesValue.objOpt match {
          case None         => Left(ProductionWorkerGate.Result.Invalid)
          case Some(states) =>
            states.get("ProductionWorkerGate") match {
              case None            => Left(ProductionWorkerGate.Result.Missing)
              case Some(gateValue) =>
                gateValue.objOpt match {
                  case None       => Left(ProductionWorkerGate.Result.Invalid)
                  case Some(gate) =>
                    gate.get("Result") match {
                      case None              => Left(ProductionWorkerGate.Result.Missing)
                      case Some(resultValue) =>
                        resultValue.objOpt match {
                          case None         => Left(ProductionWorkerGate.Result.Invalid)
                          case Some(result) =>
                            result.get("productionReady") match {
                              case None              => Left(ProductionWorkerGate.Result.Missing)
                              case Some(Bool(ready)) =>
                                val choice = states.get("WorkerAvailable").flatMap(_.objOpt)
                                val choices = choice.flatMap(_.get("Choices")).collect {
                                  case a: Arr => a.arr.toVector
                                }
                                val acceptedChoice = choices.exists(
                                  _.contains(
                                    Obj(
                                      "Variable" -> "$.infraGate.productionReady",
                                      "BooleanEquals" -> true,
                                      "Next" -> "Dispatch"
                                    )
                                  )
                                )
                                val shapeValid = definition.objOpt
                                  .flatMap(_.get("StartAt"))
                                  .contains(Str("ProductionWorkerGate")) &&
                                  gate.get("Type").contains(Str("Pass")) && gate
                                    .get("ResultPath")
                                    .contains(Str("$.infraGate")) &&
                                  gate
                                    .get("Next")
                                    .contains(Str("WorkerAvailable")) && result.keySet == Set(
                                    "productionReady"
                                  ) &&
                                  choice.exists(
                                    _.get("Type").contains(Str("Choice"))
                                  ) && acceptedChoice &&
                                  choice.exists(_.get("Default").contains(Str("Blocked"))) &&
                                  states
                                    .get("Blocked")
                                    .flatMap(_.objOpt)
                                    .exists(_.get("Type").contains(Str("Fail"))) &&
                                  states
                                    .get("Dispatch")
                                    .flatMap(_.objOpt)
                                    .exists(s =>
                                      s.get("Type").contains(Str("Task")) &&
                                        s.get("Resource")
                                          .contains(Str("arn:aws:states:::sqs:sendMessage"))
                                    )
                                if (shapeValid) Right(ready)
                                else Left(ProductionWorkerGate.Result.Invalid)
                              case Some(_) => Left(ProductionWorkerGate.Result.Invalid)
                            }
                        }
                    }
                }
            }
        }
    }
  }
  def probeProductionWorkerGate(): ProductionWorkerGate.Result = {
    val response = signAndSend(
      StorageHttpOperation.StepFunctionsDescribeStateMachine,
      Obj("stateMachineArn" -> binding.stateMachineArn),
      binding.stateMachineArn
    )
    try {
      val value = json(response)
      if (
        !value.obj.get("stateMachineArn").contains(Str(binding.stateMachineArn)) || !value.obj
          .get("type")
          .contains(Str("STANDARD"))
      )
        ProductionWorkerGate.Result.StateMachineDefinitionMismatch
      else {
        val definition = ujson.read(value("definition").str)
        val digest = Hashing.sha256(CanonicalJson.render(definition))
        if (digest != binding.stateMachineDefinitionSha256)
          ProductionWorkerGate.Result.StateMachineDefinitionMismatch
        else
          validOpenCodedWorkflow(definition) match {
            case Left(result) => result
            case Right(false) => ProductionWorkerGate.Result.Closed
            case Right(true)  =>
              ProductionWorkerGate.Result.VerifiedOpen(
                binding.stateMachineArn,
                digest,
                clockMillis()
              )
          }
      }
    } catch {
      case _: StorageFailure => ProductionWorkerGate.Result.Unavailable;
      case NonFatal(_)       => ProductionWorkerGate.Result.Invalid
    }
  }
  private def describe(
      name: String,
      expectedInput: String,
      inputHash: String
  ): WorkflowDispatchResult = {
    val arn = executionPrefix + name
    val response = try
      signAndSend(
        StorageHttpOperation.StepFunctionsDescribeExecution,
        Obj("executionArn" -> arn),
        arn
      )
    catch { case NonFatal(_) => return WorkflowDispatchResult.Uncertain(inputHash) }
    val value = try json(response)
    catch { case NonFatal(_) => return WorkflowDispatchResult.Uncertain(inputHash) }
    val exact = value.obj.get("executionArn").contains(Str(arn)) && value.obj
      .get("stateMachineArn")
      .contains(Str(binding.stateMachineArn)) &&
      value.obj.get("name").contains(Str(name)) && value.obj.get("input").exists {
        case Str(input) => input == expectedInput && Hashing.sha256(input) == inputHash
        case _          => false
      }
    if (!exact) WorkflowDispatchResult.Rejected("ExecutionBindingConflict")
    else
      value.obj.get("status") match {
        case Some(Str("RUNNING")) =>
          WorkflowDispatchResult.AlreadyDispatched(arn, "RUNNING", inputHash)
        case Some(Str("SUCCEEDED")) =>
          WorkflowDispatchResult.AlreadyDispatched(arn, "SUCCEEDED", inputHash)
        case Some(Str("FAILED" | "TIMED_OUT" | "ABORTED")) =>
          WorkflowDispatchResult.Rejected("PriorExecutionFailed")
        case _ => WorkflowDispatchResult.Rejected("ExecutionStateConflict")
      }
  }
  def dispatch(request: WorkflowDispatchRequest): WorkflowDispatchResult = {
    val name = executionName(request.businessId)
    val input = canonicalInput(request)
    val hash = Hashing.sha256(input)
    val age = clockMillis() - request.reservationCreatedAtEpochMillis
    if (age < 0L || age >= 90L * 24 * 60 * 60 * 1000)
      return WorkflowDispatchResult.Rejected("PermanentReservationDispatchWindowElapsed")
    if (request.sourceId != binding.sourceId || request.runId != binding.runId)
      return WorkflowDispatchResult.Rejected("SourceRunBindingConflict")
    probeProductionWorkerGate() match {
      case ProductionWorkerGate.Result.VerifiedOpen(_, _, _) => ()
      case ProductionWorkerGate.Result.Closed                =>
        return WorkflowDispatchResult.Rejected("ProductionGateClosed")
      case ProductionWorkerGate.Result.Missing =>
        return WorkflowDispatchResult.Rejected("ProductionGateMissing")
      case ProductionWorkerGate.Result.StateMachineDefinitionMismatch =>
        return WorkflowDispatchResult.Rejected("StateMachineDefinitionMismatch")
      case ProductionWorkerGate.Result.Invalid =>
        return WorkflowDispatchResult.Rejected("ProductionGateInvalid")
      case ProductionWorkerGate.Result.Unavailable =>
        return WorkflowDispatchResult.Rejected("ProductionGateUnavailable")
    }
    val start = try
      signAndSend(
        StorageHttpOperation.StepFunctionsStartExecution,
        Obj("stateMachineArn" -> binding.stateMachineArn, "name" -> name, "input" -> input),
        binding.stateMachineArn
      )
    catch {
      case failure: StorageFailure =>
        if (failure.outcomeUncertain) return WorkflowDispatchResult.Uncertain(hash)
        return WorkflowDispatchResult.Rejected(failure.code)
    }
    if (start.status >= 200 && start.status < 300) {
      val value = try ujson.read(new String(start.body, StandardCharsets.UTF_8))
      catch { case NonFatal(_) => return WorkflowDispatchResult.Uncertain(hash) }
      value.obj.get("executionArn") match {
        case Some(Str(arn)) if arn != executionPrefix + name =>
          WorkflowDispatchResult.Rejected("ExecutionArnMismatch")
        case Some(Str(arn)) => WorkflowDispatchResult.Accepted(arn, hash)
        case _              => WorkflowDispatchResult.Uncertain(hash)
      }
    } else if (
      Set("ExecutionAlreadyExists", "ExecutionAlreadyExistsException").contains(errorCode(start))
    ) describe(name, input, hash)
    else if (start.status >= 500 || start.status == 408 || start.status == 429)
      WorkflowDispatchResult.Uncertain(hash)
    else WorkflowDispatchResult.Rejected(errorCode(start))
  }
}

object ProductionStepFunctionsDispatchTransport {
  def create(
      binding: StepFunctionsExecutionBinding,
      signer: StorageHttpSigner,
      exchangeFactory: () => StorageHttpExchange,
      clockMillis: () => Long = () => System.currentTimeMillis()
  ): ProductionStepFunctionsDispatchTransport =
    new ProductionStepFunctionsDispatchTransport(
      binding,
      Option(signer),
      exchangeFactory,
      clockMillis
    )
  private[storage] def loopbackForTests(
      binding: StepFunctionsExecutionBinding,
      exchangeFactory: () => StorageHttpExchange,
      clockMillis: () => Long = () => System.currentTimeMillis()
  ): ProductionStepFunctionsDispatchTransport =
    new ProductionStepFunctionsDispatchTransport(binding, None, exchangeFactory, clockMillis)
}
