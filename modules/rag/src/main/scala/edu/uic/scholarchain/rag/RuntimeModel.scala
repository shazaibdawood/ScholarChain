package edu.uic.scholarchain.rag

import java.time.{Clock, Duration, Instant}
import java.util.concurrent.{
  Callable,
  ExecutionException,
  FutureTask,
  Semaphore,
  TimeUnit,
  TimeoutException
}
import edu.uic.scholarchain.core.RuntimeTokenUsage
import scala.util.control.NonFatal

import ujson.*

/** Immutable identifiers for an application prompt and its strict JSON contract. */
final case class RuntimeContractVersion(
    promptId: String,
    promptVersion: String,
    schemaId: String,
    schemaVersion: String
) {
  require(
    Vector(promptId, promptVersion, schemaId, schemaVersion).forall(v =>
      v.trim.nonEmpty && v.length <= 128
    )
  )
}

/** Per-stage call limits. Missing provider token accounting stays missing. */
final case class RuntimeCallBudget(
    maxAttempts: Int,
    deadline: Duration,
    maxInputUtf8Bytes: Int,
    maxOutputUtf8Bytes: Int,
    maxOutputTokens: Int,
    maxReportedTokens: Long
) {
  require(maxAttempts >= 1 && maxAttempts <= 4)
  require(
    !deadline.isNegative && !deadline.isZero && deadline.compareTo(Duration.ofMinutes(2)) <= 0
  )
  require(maxInputUtf8Bytes > 0 && maxInputUtf8Bytes <= 128 * 1024)
  require(maxOutputUtf8Bytes > 0 && maxOutputUtf8Bytes <= 64 * 1024)
  require(maxOutputTokens > 0 && maxOutputTokens <= 16 * 1024 && maxReportedTokens > 0)
}

/** Mutable only within one workflow invocation; reservations include malformed-output retries. */
final class RuntimeModelBudgetLedger(
    val maxCalls: Int,
    val maxInputUtf8Bytes: Long,
    val maxOutputTokens: Long
) {
  require(
    maxCalls > 0 && maxCalls <= 32 && maxInputUtf8Bytes > 0 && maxInputUtf8Bytes <= 4L * 1024 * 1024
  )
  require(maxOutputTokens > 0 && maxOutputTokens <= 65536)
  private var calls = 0
  private var inputBytes = 0L
  private var outputTokens = 0L

  def reserve(inputUtf8Bytes: Long, requestedOutputTokens: Int): Boolean = synchronized {
    if (
      inputUtf8Bytes < 0 || requestedOutputTokens <= 0 || calls >= maxCalls ||
      inputUtf8Bytes > maxInputUtf8Bytes - inputBytes || requestedOutputTokens.toLong > maxOutputTokens - outputTokens
    ) false
    else {
      calls += 1
      inputBytes += inputUtf8Bytes
      outputTokens += requestedOutputTokens.toLong
      true
    }
  }

  def reserved: (Int, Long, Long) = synchronized((calls, inputBytes, outputTokens))
}

final case class RuntimeModelRequest(
    contract: RuntimeContractVersion,
    modelId: String,
    systemPrompt: String,
    untrustedUserText: String,
    maxOutputTokens: Int
) {
  require(modelId.trim.nonEmpty && systemPrompt.trim.nonEmpty && maxOutputTokens > 0)
}

final case class RuntimeModelResponse(
    content: String,
    exposedModelId: Option[String],
    usage: Option[RuntimeTokenUsage]
)

enum RuntimeModelStageKind { case Planner, Synthesis, Other }
enum RuntimeModelAttemptOutcome { case ResponseReceived, Failed, Uncertain }

/** Safe, bounded metadata for one provider invocation. Never includes request content or IDs. */
final case class RuntimeModelAttemptEvent(
    stage: RuntimeModelStageKind,
    modelId: String,
    attemptIndex: Int,
    outcome: RuntimeModelAttemptOutcome,
    code: String,
    latencyMillis: Long,
    usage: Option[RuntimeTokenUsage]
) {
  require(modelId.nonEmpty && modelId.length <= 2048)
  require(attemptIndex > 0 && latencyMillis >= 0 && code.matches("[a-z0-9-]{1,48}"))
}

/** Implementations should be bounded and nonblocking. NonFatal failures and interruption are
  * isolated from calls; fatal errors and callbacks that block cannot be isolated here.
  */
trait RuntimeModelAttemptObserver {
  def onAttempt(event: RuntimeModelAttemptEvent): Unit
}
object RuntimeModelAttemptObserver {
  val noop: RuntimeModelAttemptObserver = new RuntimeModelAttemptObserver {
    def onAttempt(event: RuntimeModelAttemptEvent): Unit = ()
  }
}

/** Implementations are application runtime providers, never development-worker identities. */
trait RuntimeModelProvider {
  def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse
}

final case class RuntimeModelFailure(code: String, attempts: Int, usage: Option[RuntimeTokenUsage])
    extends RuntimeException(code) {
  require(code.nonEmpty && attempts >= 0)
}

final case class RuntimeModelSuccess(
    value: Value,
    requestedModelId: String,
    exposedModelId: Option[String],
    contract: RuntimeContractVersion,
    attempts: Int,
    usage: Option[RuntimeTokenUsage],
    latency: Duration
)

final case class BoundedProviderCallFailure(code: String) extends RuntimeException(code)

/** Shared bounded-call gate: at most eight provider calls can remain alive, including ignored
  * interrupts.
  */
object BoundedProviderExecutor {
  private val slots = new Semaphore(8)
  private val threadIds = new java.util.concurrent.atomic.AtomicLong(0L)

  def invoke[A](deadline: Instant, clock: Clock)(call: => A): A = {
    val remaining = Duration.between(clock.instant(), deadline).toNanos
    if (remaining <= 0L || !slots.tryAcquire(remaining, TimeUnit.NANOSECONDS))
      throw BoundedProviderCallFailure("deadline-exhausted")
    val operation = () => call
    val task = new FutureTask[A](new Callable[A] {
      def call(): A = operation()
    })
    val thread = new Thread(
      () =>
        try task.run()
        finally slots.release(),
      s"scholarchain-model-${threadIds.incrementAndGet()}"
    )
    thread.setDaemon(true)
    try thread.start()
    catch {
      case scala.util.control.NonFatal(error) =>
        slots.release()
        throw error
    }
    try task.get(remaining, TimeUnit.NANOSECONDS)
    catch {
      case _: TimeoutException =>
        task.cancel(true)
        throw BoundedProviderCallFailure("deadline-exhausted")
      case _: InterruptedException =>
        task.cancel(true)
        Thread.currentThread().interrupt()
        throw BoundedProviderCallFailure("provider-interrupted")
      case error: ExecutionException => throw Option(error.getCause).getOrElse(error)
    }
  }
}

/** Serializes provider-start admission against timeout finalization. */
private final class RuntimeProviderStartGate {
  private var closed = false
  private var admitted = false

  def admit(): Boolean = synchronized {
    if (closed) false
    else {
      admitted = true
      true
    }
  }

  def close(): Boolean = synchronized {
    closed = true
    admitted
  }
}

/** Strict bounded wrapper for JSON-only model stages. Unknown top-level fields are rejected. */
final class BoundedJsonModelStage(
    provider: RuntimeModelProvider,
    val requestedModelId: String,
    budget: RuntimeCallBudget,
    clock: Clock = Clock.systemUTC(),
    attemptObserver: RuntimeModelAttemptObserver = RuntimeModelAttemptObserver.noop,
    stageKind: RuntimeModelStageKind = RuntimeModelStageKind.Other,
    nanoTime: () => Long = () => System.nanoTime()
) {
  require(requestedModelId.trim.nonEmpty)

  def invoke(
      contract: RuntimeContractVersion,
      systemPrompt: String,
      untrustedUserText: String,
      requiredFields: Set[String],
      optionalFields: Set[String],
      validateOutput: Value => Boolean = _ => true,
      aggregateBudget: Option[RuntimeModelBudgetLedger] = None
  ): Either[RuntimeModelFailure, RuntimeModelSuccess] = {
    var observerInterrupted = false
    try {
      invokeInternal(
        contract,
        systemPrompt,
        untrustedUserText,
        requiredFields,
        optionalFields,
        validateOutput,
        aggregateBudget,
        () => observerInterrupted = true
      )
    } finally {
      if (observerInterrupted) Thread.currentThread().interrupt()
    }
  }

  private def invokeInternal(
      contract: RuntimeContractVersion,
      systemPrompt: String,
      untrustedUserText: String,
      requiredFields: Set[String],
      optionalFields: Set[String],
      validateOutput: Value => Boolean,
      aggregateBudget: Option[RuntimeModelBudgetLedger],
      onObserverInterrupted: () => Unit
  ): Either[RuntimeModelFailure, RuntimeModelSuccess] = {
    require(requiredFields.nonEmpty && requiredFields.intersect(optionalFields).isEmpty)
    val inputBytes = systemPrompt.getBytes("UTF-8").length.toLong + untrustedUserText
      .getBytes("UTF-8")
      .length
      .toLong
    if (inputBytes > budget.maxInputUtf8Bytes)
      return Left(RuntimeModelFailure("input-budget-exceeded", 0, None))

    val started = clock.instant()
    val deadline = started.plus(budget.deadline)
    var attempts = 0
    var usage: Option[RuntimeTokenUsage] = None
    var usageAvailable = true
    var lastCode = "malformed-json"
    var exposedModelId: Option[String] = None
    while (attempts < budget.maxAttempts && clock.instant().isBefore(deadline)) {
      if (aggregateBudget.exists(ledger => !ledger.reserve(inputBytes, budget.maxOutputTokens)))
        return Left(
          RuntimeModelFailure(
            "aggregate-budget-exhausted",
            attempts,
            if (usageAvailable) usage else None
          )
        )
      attempts += 1
      var responseReceived = false
      val attemptStartedNanos = nanoTime()
      val providerStartGate = new RuntimeProviderStartGate
      var attemptOutcome = RuntimeModelAttemptOutcome.Uncertain
      var attemptCode = "provider-uncertain"
      var attemptUsage: Option[RuntimeTokenUsage] = None
      try {
        val response = BoundedProviderExecutor.invoke(deadline, clock) {
          if (!providerStartGate.admit()) throw BoundedProviderCallFailure("deadline-exhausted")
          provider.complete(
            RuntimeModelRequest(
              contract,
              requestedModelId,
              systemPrompt,
              untrustedUserText,
              budget.maxOutputTokens
            ),
            deadline
          )
        }
        responseReceived = true
        attemptOutcome = RuntimeModelAttemptOutcome.ResponseReceived
        attemptCode = "schema-rejected"
        exposedModelId = response.exposedModelId
        if (response.usage.isEmpty) usageAvailable = false
        if (response.usage.exists(value => !usageWithinBudget(value, budget.maxReportedTokens))) {
          usageAvailable = false
          usage = None
          attemptCode = "token-budget-exceeded"
          return Left(RuntimeModelFailure("token-budget-exceeded", attempts, None))
        }
        usage = combineUsage(usage, response.usage)
        if (usage.exists(value => !usageWithinBudget(value, budget.maxReportedTokens))) {
          attemptCode = "token-budget-exceeded"
          return Left(
            RuntimeModelFailure(
              "token-budget-exceeded",
              attempts,
              if (usageAvailable) usage else None
            )
          )
        }
        attemptUsage = response.usage
        if (!clock.instant().isBefore(deadline)) {
          attemptCode = "deadline-exhausted"
          return Left(
            RuntimeModelFailure("deadline-exhausted", attempts, if (usageAvailable) usage else None)
          )
        }
        if (response.content.getBytes("UTF-8").length > budget.maxOutputUtf8Bytes) {
          lastCode = "output-budget-exceeded"
        } else {
          val value = ujson.read(response.content)
          value match {
            case obj: Obj =>
              val keys = obj.obj.keySet
              val allowed = requiredFields ++ optionalFields
              if (!requiredFields.subsetOf(keys)) lastCode = "missing-output-field"
              else if (!keys.subsetOf(allowed)) lastCode = "unknown-output-field"
              else if (!validateOutput(obj)) lastCode = "invalid-output-schema"
              else {
                attemptCode = "schema-accepted"
                return Right(
                  RuntimeModelSuccess(
                    obj,
                    requestedModelId,
                    exposedModelId,
                    contract,
                    attempts,
                    if (usageAvailable) usage else None,
                    Duration.between(started, clock.instant())
                  )
                )
              }
            case _ => lastCode = "output-not-object"
          }
        }
        attemptCode = lastCode
      } catch {
        case failure: BoundedProviderCallFailure =>
          usageAvailable = false
          attemptOutcome =
            if (
              Set(
                "deadline-exhausted",
                "rpc-model-outcome-unknown",
                "transport-outcome-unknown",
                "provider-interrupted"
              )
                .contains(failure.code)
            )
              RuntimeModelAttemptOutcome.Uncertain
            else RuntimeModelAttemptOutcome.Failed
          attemptCode = safeAttemptCode(failure.code)
          return Left(
            RuntimeModelFailure(failure.code, attempts, None)
          )
        case _: ujson.ParseException =>
          lastCode = "malformed-json"
          attemptOutcome = RuntimeModelAttemptOutcome.ResponseReceived
          attemptCode = lastCode
        case _: InterruptedException =>
          usageAvailable = false
          attemptOutcome = RuntimeModelAttemptOutcome.Uncertain
          attemptCode = "provider-interrupted"
          Thread.currentThread().interrupt()
          return Left(RuntimeModelFailure("provider-interrupted", attempts, None))
        case NonFatal(_) =>
          if (!responseReceived) usageAvailable = false
          lastCode = "provider-failure"
          attemptOutcome =
            if (responseReceived) RuntimeModelAttemptOutcome.ResponseReceived
            else RuntimeModelAttemptOutcome.Uncertain
          attemptCode = lastCode
      } finally {
        val providerWasAdmitted = providerStartGate.close()
        val elapsed =
          try math.max(0L, nanoTime() - attemptStartedNanos)
          catch { case NonFatal(_) => 0L }
        val interruptedBeforeObserver = Thread.currentThread().isInterrupted
        try
          if (providerWasAdmitted) {
            attemptObserver.onAttempt(
              RuntimeModelAttemptEvent(
                stageKind,
                requestedModelId,
                attempts,
                attemptOutcome,
                safeAttemptCode(attemptCode),
                TimeUnit.NANOSECONDS.toMillis(elapsed),
                attemptUsage
              )
            )
          }
        catch {
          case _: InterruptedException =>
            onObserverInterrupted()
            if (interruptedBeforeObserver) Thread.currentThread().interrupt()
            else Thread.interrupted()
          case NonFatal(_) => ()
        }
      }
    }
    val code = if (!clock.instant().isBefore(deadline)) "deadline-exhausted" else lastCode
    Left(RuntimeModelFailure(code, attempts, if (usageAvailable) usage else None))
  }

  private def safeAttemptCode(code: String): String =
    Set(
      "schema-accepted",
      "schema-rejected",
      "accepted",
      "provider-uncertain",
      "deadline-exhausted",
      "provider-interrupted",
      "rpc-model-outcome-unknown",
      "transport-outcome-unknown",
      "provider-failure",
      "malformed-json",
      "output-budget-exceeded",
      "missing-output-field",
      "unknown-output-field",
      "invalid-output-schema",
      "output-not-object",
      "token-budget-exceeded"
    ).find(_ == code).getOrElse("provider-failure")

  private def usageWithinBudget(usage: RuntimeTokenUsage, maximum: Long): Boolean =
    !usage.inputTokens.exists(_ > maximum) &&
      !usage.outputTokens.exists(_ > maximum) &&
      !usage.inputTokens.zip(usage.outputTokens).exists { case (input, output) =>
        input > maximum - output
      }

  /** Aggregate only when both calls report a value; otherwise preserve unknown usage. */
  private def combineUsage(previous: Option[RuntimeTokenUsage], next: Option[RuntimeTokenUsage]) =
    (previous, next) match {
      case (None, Some(value)) => Some(value)
      case (Some(a), Some(b))  =>
        Some(
          RuntimeTokenUsage(
            addIfKnown(a.inputTokens, b.inputTokens),
            addIfKnown(a.outputTokens, b.outputTokens)
          )
        )
      case _ => None
    }

  private def addIfKnown(left: Option[Long], right: Option[Long]): Option[Long] =
    left.zip(right).headOption.map { case (a, b) => Math.addExact(a, b) }
}
