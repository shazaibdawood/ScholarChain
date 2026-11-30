package edu.uic.scholarchain.storage

import munit.FunSuite
import ujson.*

import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

/** Timeout regression for the production Neptune protocol adapter using only local fixtures. */
class Phase11NeptuneProtocolSuite extends FunSuite {
  private val endpoint =
    URI.create("https://neptune-fixture.cluster-synthetic.us-east-1.neptune.amazonaws.com:8182")
  private val resource = endpoint.getAuthority
  private val query = NeptuneQueries.collaborators
  private val parameters = Obj(
    "researcherId" -> "researcher:synthetic-001",
    "windowLabel" -> "inclusive2020-2023",
    "runId" -> "run-synthetic-timeout-001",
    "sourceHash" -> ("a" * 64)
  )

  test(
    "Neptune adapter timeout is uncertain, dispatches once, and never fabricates query results"
  ) {
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val finished = new CountDownLatch(1)
    val dispatches = new AtomicInteger(0)
    val captured = new AtomicReference[StorageHttpRequest]()
    val signer = new StorageHttpSigner {
      override def sign(request: StorageHttpRequest): StorageHttpRequest = request
    }
    val exchange = new StorageHttpExchange {
      override def send(
          request: StorageHttpRequest,
          timeoutMillis: Long,
          maxResponseBodyBytes: Long
      ): StorageHttpResponse = {
        dispatches.incrementAndGet()
        captured.set(request.copy(body = request.body.clone()))
        started.countDown()
        var released = false
        while (!released) {
          try released = release.await(20, TimeUnit.MILLISECONDS)
          catch { case _: InterruptedException => () }
        }
        finished.countDown()
        // This success-shaped response must not reach the timed-out caller.
        StorageHttpResponse(
          200,
          Map("Content-Type" -> "application/json"),
          "{\"results\":[{\"researcherId\":\"researcher:synthetic-response\"}]}"
            .getBytes(StandardCharsets.UTF_8)
        )
      }
    }
    val guard = new StorageCallGuard(
      maxRequests = 4,
      maxBytes = 64 * 1024,
      deadlineEpochMillis = System.currentTimeMillis() + 10000,
      perCallTimeoutMillis = 150,
      () => System.currentTimeMillis()
    )
    val dispatcher = new BoundedHttpDispatcher(
      Map(
        "s3" -> URI.create("https://s3.us-east-1.amazonaws.com"),
        "dynamodb" -> URI.create("https://dynamodb.us-east-1.amazonaws.com"),
        "s3vectors" -> URI.create("https://s3vectors.us-east-1.api.aws"),
        "neptune-db" -> endpoint
      ),
      Set(resource),
      Set("/synthetic/"),
      64 * 1024,
      150,
      guard,
      signer,
      exchange
    )
    val targets = AwsStorageTargets(
      "synthetic-bucket",
      "synthetic-vector-bucket",
      "us-east-1",
      "arn:aws:iam::000000000000:role/synthetic-fixture",
      endpoint,
      Vector.empty
    )
    val adapter = new AwsNeptuneQueryTransport(dispatcher, targets)
    val result = new AtomicReference[Either[Throwable, Value]]()
    val caller = new Thread(
      () => {
        try result.set(Right(adapter.executeReadOnlyOpenCypher(query, parameters)))
        catch { case error: Throwable => result.set(Left(error)) }
      },
      "phase11-neptune-timeout-caller"
    )

    caller.start()
    try {
      assert(started.await(2, TimeUnit.SECONDS), "fake Neptune exchange did not start")
      caller.join(2000)
      assert(!caller.isAlive, "Neptune adapter did not return after bounded timeout")
      val failure = result.get().left.toOption.get.asInstanceOf[StorageFailure]
      assertEquals(failure.code, "ContractTimeout")
      assert(failure.retryable)
      assert(failure.outcomeUncertain)
      assert(failure.getMessage.toLowerCase.contains("uncertain"))
      assertEquals(result.get().isRight, false)
      val request = captured.get()
      assert(request != null, "dispatcher did not capture the signed fixture request")
      assertEquals(request.operation, StorageHttpOperation.NeptuneOpenCypherRead)
      assertEquals(request.method, "POST")
      assertEquals(request.uri, endpoint.resolve("/opencypher"))
      assertEquals(request.resource, resource)
      val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
      assertEquals(body("query").str, query)
      assertEquals(body("parameters").str, CanonicalJson.render(parameters))
      assertEquals(dispatches.get(), 1)
      assertEquals(guard.requestCount, 1)
    } finally {
      release.countDown()
      caller.join(2000)
      val exchangeStopped = finished.await(2, TimeUnit.SECONDS)
      dispatcher.close()
      assert(!caller.isAlive, "test-owned Neptune caller thread did not stop")
      assert(exchangeStopped, "interruption-ignoring exchange did not stop after release")
    }
    assertEquals(dispatches.get(), 1, "timeout must not cause an adapter retry")
    assert(result.get().isLeft, "late success-shaped response must not become caller success")
  }
}
