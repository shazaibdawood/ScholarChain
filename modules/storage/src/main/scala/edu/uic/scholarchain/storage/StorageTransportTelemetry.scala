package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal
import ujson.*

/** Fixed outcome labels safe for bounded-cardinality storage transport metrics. */
enum StorageHttpOutcome {
  case Success, ClientFailure, ServerFailure, Throttled, ConditionalFailure, Uncertain,
    TransportFailure
}

/** Contains only finite operation/outcome labels and bounded numeric measurements. */
final case class StorageTransportObservation(
    operation: StorageHttpOperation,
    outcome: StorageHttpOutcome,
    httpStatus: Option[Int],
    elapsedMillis: Long,
    requestBytes: Long,
    responseBytes: Long
)

trait StorageTransportTelemetrySink {

  /** Implementations must be trusted, bounded-cardinality, nonblocking, and must not retain
    * observations or payload data. Observer failures are isolated by the exchange wrapper.
    */
  def record(observation: StorageTransportObservation): Unit
}

/** Optional observer around the already configured exchange. It never retries or changes requests.
  * Metrics intentionally omit endpoint, resource, caller, payload, headers, and exception details.
  */
final class InstrumentedStorageHttpExchange(
    delegate: StorageHttpExchange,
    sink: StorageTransportTelemetrySink
) extends StorageHttpExchange
    with AutoCloseable {
  private val maxObservedBytes = 1024L * 1024L * 1024L

  private def boundedBytes(size: Int): Long = math.min(size.toLong, maxObservedBytes)

  private def errorTokens(response: StorageHttpResponse): Set[String] = {
    val header = response.headers.collectFirst {
      case (name, value) if name.equalsIgnoreCase("x-amzn-errortype") => value
    }
    val bodyCode = try {
      val value = ujson.read(new String(response.body.take(4096), StandardCharsets.UTF_8))
      value.obj.get("__type").orElse(value.obj.get("code")).collect { case Str(code) => code }
    } catch { case NonFatal(_) => None }
    (header.toVector ++ bodyCode.toVector).flatMap { raw =>
      val bounded = raw.take(128)
      val withoutNamespace = bounded.split("#", -1).lastOption.getOrElse("")
      val token = withoutNamespace.takeWhile(_ != ':')
      if (token.nonEmpty && token.forall(ch => ch.isLetterOrDigit || ch == '_' || ch == '-'))
        Some(token.toLowerCase(java.util.Locale.ROOT))
      else None
    }.toSet
  }

  private def conditionalFailure(
      response: StorageHttpResponse,
      request: StorageHttpRequest
  ): Boolean =
    request.operation == StorageHttpOperation.DynamoPutItem &&
      errorTokens(response).contains("conditionalcheckfailedexception")

  private def throttled(response: StorageHttpResponse): Boolean = {
    val throttleCodes = Set(
      "throttling",
      "throttlingexception",
      "provisionedthroughputexceededexception",
      "requestlimitexceeded",
      "toomanyrequestsexception",
      "slowdown",
      "requestthrottled",
      "requestthrottledexception"
    )
    response.status == 429 || errorTokens(response).exists(throttleCodes.contains)
  }

  private def classify(
      response: StorageHttpResponse,
      request: StorageHttpRequest
  ): StorageHttpOutcome = {
    if (response.status >= 200 && response.status < 300) StorageHttpOutcome.Success
    else if (throttled(response)) StorageHttpOutcome.Throttled
    else if (conditionalFailure(response, request)) StorageHttpOutcome.ConditionalFailure
    else if (response.status >= 500) StorageHttpOutcome.ServerFailure
    else StorageHttpOutcome.ClientFailure
  }

  private def observe(value: StorageTransportObservation, preserveInterrupt: Boolean): Unit = {
    var restoreInterrupt = preserveInterrupt || Thread.currentThread().isInterrupted
    try sink.record(value)
    catch {
      case _: InterruptedException => restoreInterrupt = true
      case _: Throwable            => ()
    } finally if (restoreInterrupt) Thread.currentThread().interrupt()
  }

  def send(
      request: StorageHttpRequest,
      timeoutMillis: Long,
      maxResponseBodyBytes: Long
  ): StorageHttpResponse = {
    val started = System.nanoTime()
    var response: Option[StorageHttpResponse] = None
    var failure: Throwable = null
    try {
      val result = delegate.send(request, timeoutMillis, maxResponseBodyBytes)
      response = Some(result)
      result
    } catch {
      case error: Throwable =>
        failure = error
        throw error
    } finally {
      val elapsed = math.max(0L, (System.nanoTime() - started) / 1000000L)
      val result = response
      val uncertain = failure match {
        case storageFailure: StorageFailure => storageFailure.outcomeUncertain
        case _                              => false
      }
      val outcome = result match {
        case Some(value)       => classify(value, request)
        case None if uncertain => StorageHttpOutcome.Uncertain
        case None              => StorageHttpOutcome.TransportFailure
      }
      val preserveInterrupt = failure.isInstanceOf[InterruptedException] ||
        Thread.currentThread().isInterrupted
      observe(
        StorageTransportObservation(
          request.operation,
          outcome,
          result.map(_.status).filter(status => status >= 100 && status <= 599),
          math.min(elapsed, 24L * 60L * 60L * 1000L),
          boundedBytes(request.body.length),
          result.map(value => boundedBytes(value.body.length)).getOrElse(0L)
        ),
        preserveInterrupt
      )
    }
  }

  def close(): Unit = delegate match {
    case closeable: AutoCloseable => closeable.close()
    case _                        => ()
  }
}
