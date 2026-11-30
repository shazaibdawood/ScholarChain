package edu.uic.scholarchain.storage

import java.net.URI
import java.nio.charset.StandardCharsets
import munit.FunSuite

final class StorageTransportTelemetrySuite extends FunSuite {
  private val request = StorageHttpRequest(
    StorageHttpOperation.DynamoPutItem,
    URI.create("https://example.invalid/"),
    "sensitive-table-name",
    Map("Authorization" -> "sensitive-auth"),
    "sensitive-request-body".getBytes(StandardCharsets.UTF_8)
  )

  private final class FixtureExchange(result: Either[Throwable, StorageHttpResponse])
      extends StorageHttpExchange
      with AutoCloseable {
    var closed = false
    def send(
        value: StorageHttpRequest,
        timeoutMillis: Long,
        maxResponseBodyBytes: Long
    ): StorageHttpResponse = result match {
      case Right(value) => value
      case Left(error)  => throw error
    }
    def close(): Unit = { closed = true }
  }

  private final class RecordingSink extends StorageTransportTelemetrySink {
    var observed = Vector.empty[StorageTransportObservation]
    def record(value: StorageTransportObservation): Unit = { observed :+= value }
  }

  test("records fixed operation, success, status, elapsed time, and byte counts") {
    val response = StorageHttpResponse(204, Map.empty, Array[Byte](1, 2))
    val sink = new RecordingSink
    val wrapped = new InstrumentedStorageHttpExchange(
      new FixtureExchange(Right(response)),
      sink
    )

    assertEquals(wrapped.send(request, 1000, 1024), response)
    assertEquals(sink.observed.size, 1)
    val event = sink.observed.head
    assertEquals(event.operation, StorageHttpOperation.DynamoPutItem)
    assertEquals(event.outcome, StorageHttpOutcome.Success)
    assertEquals(event.httpStatus, Some(204))
    assert(event.elapsedMillis >= 0)
    assertEquals(event.requestBytes, request.body.length.toLong)
    assertEquals(event.responseBytes, 2L)
    assert(!event.toString.contains("sensitive"))
  }

  test("classifies only protocol-identifiable throttles and conditional conflicts") {
    def observe(status: Int, headers: Map[String, String], body: String): StorageHttpOutcome = {
      val sink = new RecordingSink
      val response = StorageHttpResponse(status, headers, body.getBytes(StandardCharsets.UTF_8))
      new InstrumentedStorageHttpExchange(new FixtureExchange(Right(response)), sink)
        .send(request, 1000, 1024)
      sink.observed.head.outcome
    }
    assertEquals(
      observe(400, Map("x-amzn-errortype" -> "ConditionalCheckFailedException"), "{}"),
      StorageHttpOutcome.ConditionalFailure
    )
    assertEquals(
      observe(400, Map("x-amzn-errortype" -> "ProvisionedThroughputExceededException"), "{}"),
      StorageHttpOutcome.Throttled
    )
    assertEquals(
      observe(
        400,
        Map.empty,
        "{\"__type\":\"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException\"}"
      ),
      StorageHttpOutcome.ConditionalFailure
    )
    assertEquals(
      observe(400, Map.empty, "{\"__type\":\"NotConditionalCheckFailedException\"}"),
      StorageHttpOutcome.ClientFailure
    )
    assertEquals(
      observe(400, Map.empty, "{\"code\":\"PleaseThrottleMe\"}"),
      StorageHttpOutcome.ClientFailure
    )
    assertEquals(observe(400, Map.empty, "unrecognized"), StorageHttpOutcome.ClientFailure)
    assertEquals(observe(503, Map.empty, "unrecognized"), StorageHttpOutcome.ServerFailure)
  }

  test("emits uncertain failure while preserving the original exception") {
    val failure = StorageFailure(
      "HttpOutcomeUncertain",
      "private detail",
      false,
      outcomeUncertain = true
    )
    val sink = new RecordingSink
    val wrapped = new InstrumentedStorageHttpExchange(new FixtureExchange(Left(failure)), sink)
    val thrown = intercept[StorageFailure] { wrapped.send(request, 1000, 1024) }
    assert(thrown eq failure)
    assertEquals(sink.observed.head.outcome, StorageHttpOutcome.Uncertain)
    assertEquals(sink.observed.head.httpStatus, None)
  }

  test("observer failures cannot alter delegate result or exception; close forwards") {
    val response = StorageHttpResponse(200, Map.empty, Array.emptyByteArray)
    val delegate = new FixtureExchange(Right(response))
    val brokenSink = new StorageTransportTelemetrySink {
      def record(value: StorageTransportObservation): Unit = throw new IllegalStateException("sink")
    }
    val wrapped = new InstrumentedStorageHttpExchange(delegate, brokenSink)
    assertEquals(wrapped.send(request, 1000, 1024), response)
    wrapped.close()
    assert(delegate.closed)

    val failure = new IllegalArgumentException("delegate")
    val brokenDelegate = new FixtureExchange(Left(failure))
    val thrown = intercept[IllegalArgumentException] {
      new InstrumentedStorageHttpExchange(brokenDelegate, brokenSink).send(request, 1000, 1024)
    }
    assert(thrown eq failure)
  }

  test("observer interruption preserves the delegate exception and restores thread interrupt") {
    val failure = new IllegalStateException("delegate")
    val sink = new StorageTransportTelemetrySink {
      def record(value: StorageTransportObservation): Unit = {
        Thread.interrupted()
        throw new InterruptedException("observer")
      }
    }
    try {
      val thrown = intercept[IllegalStateException] {
        new InstrumentedStorageHttpExchange(new FixtureExchange(Left(failure)), sink)
          .send(request, 1000, 1024)
      }
      assert(thrown eq failure)
      assert(Thread.currentThread().isInterrupted)
    } finally Thread.interrupted()
  }
}
