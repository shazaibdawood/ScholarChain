package edu.uic.scholarchain.services

import com.typesafe.config.ConfigFactory
import java.io.{ByteArrayOutputStream, InputStream}
import java.net.{InetSocketAddress, Socket}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.{Clock, Instant, ZoneId}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Service-owned transport and dependency-boundary regression coverage. */
class ServiceTransportSuite extends munit.FunSuite {
  // 25s startup + 25s operations + 5s teardown + up to 9s bounded child/capture cleanup + 6s runner margin.
  override val munitTimeout = 70.seconds
  private val transportStartupBudgetMillis = 25000L
  private val transportOperationBudgetMillis = 25000L
  private val transportTeardownBudgetMillis = 5000L
  private val transportCleanupBudgetMillis = 5000L
  private val captureFixtureStartupBudgetMillis = 10000L

  test("JDK HTTP server expires stalled headers and bodies, then shuts down cleanly") {
    val directory = Files.createTempDirectory("service-transport-child-")
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val command = Vector(
      java,
      "-cp",
      ServiceTransportProcessHelper.classpath,
      "edu.uic.scholarchain.services.ServiceTransportProcessHelper",
      directory.toString
    )
    val startupClock = System.nanoTime()
    val process = new ProcessBuilder(command*).start()
    val capture = new ChildOutputCapture(process)
    val parentStartedNanos = System.nanoTime()
    var primaryFailure: Throwable = null
    var stage = "child-started"
    try {
      stage = "startup-waiting-for-server-started"
      val startupDeadline = new TestPhaseDeadline(
        "startup",
        transportStartupBudgetMillis,
        () => System.nanoTime(),
        startupClock
      )
      if (
        !capture.awaitStdoutTextUntil(
          "transport-probe-stage=server-started",
          startupDeadline.deadlineNanos
        )
      )
        throw new AssertionError(
          s"isolated HTTP transport probe startup exceeded ${transportStartupBudgetMillis}ms; stage=$stage; " +
            s"parentElapsedMs=${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - parentStartedNanos)}; " +
            capture.diagnostic
        )
      startupDeadline.ensure("server-started")
      stage = "operation-waiting-for-shutdown-start"
      val operationDeadline = new TestPhaseDeadline(
        "operation",
        transportOperationBudgetMillis,
        () => System.nanoTime()
      )
      if (
        !capture.awaitStdoutTextUntil(
          "transport-probe-stage=server-shutdown-start",
          operationDeadline.deadlineNanos
        )
      )
        throw new AssertionError(
          s"isolated HTTP transport operations exceeded ${transportOperationBudgetMillis}ms; stage=$stage; " +
            s"parentElapsedMs=${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - parentStartedNanos)}; " +
            capture.diagnostic
        )
      operationDeadline.ensure("server-shutdown-start")
      stage = "teardown-waiting-for-child-exit"
      val teardownDeadline = new TestPhaseDeadline(
        "teardown",
        transportTeardownBudgetMillis,
        () => System.nanoTime()
      )
      if (!process.waitFor(teardownDeadline.remainingNanos, TimeUnit.NANOSECONDS))
        throw new AssertionError(
          s"isolated HTTP transport teardown exceeded ${transportTeardownBudgetMillis}ms; stage=$stage; " +
            s"parentElapsedMs=${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - parentStartedNanos)}; " +
            capture.diagnostic
        )
      teardownDeadline.ensure("child-exited")
      stage = "child-exited"
      val drained = capture.await(transportCleanupBudgetMillis)
      val snapshot = capture.snapshot
      val output = snapshot.diagnostic
      assert(snapshot.readerFailures.isEmpty, output)
      assert(drained, s"child exited but output drain did not finish within 1000ms; $output")
      println(
        s"transport-child-result exitCode=${process.exitValue()} " +
          s"parentElapsedMs=${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - parentStartedNanos)}; $output"
      )
      assertEquals(process.exitValue(), 0, output)
      assert(output.contains("transport-probe-passed"), output)
    } catch {
      case failure: Throwable =>
        primaryFailure = failure
        throw failure
    } finally {
      val cleanupFailures = scala.collection.mutable.ArrayBuffer.empty[Throwable]
      try {
        if (process.isAlive) {
          stage = "graceful-child-stop"
          process.destroy()
          if (!process.waitFor(2, TimeUnit.SECONDS)) {
            stage = "forced-child-stop"
            process.destroyForcibly()
            if (!process.waitFor(2, TimeUnit.SECONDS))
              throw new AssertionError("child remained alive after bounded forcible termination")
          }
        }
      } catch { case cleanup: Throwable => cleanupFailures += cleanup }
      try {
        if (!capture.await(transportCleanupBudgetMillis))
          throw new AssertionError(
            s"child output readers did not stop within ${transportCleanupBudgetMillis}ms"
          )
        if (primaryFailure != null)
          primaryFailure.addSuppressed(
            new AssertionError(s"final child output after stage=$stage; ${capture.diagnostic}")
          )
      } catch { case cleanup: Throwable => cleanupFailures += cleanup }
      try deleteTree(directory)
      catch { case cleanup: Throwable => cleanupFailures += cleanup }
      if (primaryFailure != null) cleanupFailures.foreach(ProcessCleanup.attach(primaryFailure, _))
      else if (cleanupFailures.nonEmpty) {
        val failure = new AssertionError("transport child cleanup failed")
        cleanupFailures.foreach(failure.addSuppressed)
        throw failure
      }
    }
  }

  test("transport phase deadlines are independent and cannot borrow time") {
    val clock = new AtomicLong(1000000000L)
    val startup = new TestPhaseDeadline("startup", 25000L, () => clock.get())
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(21300L))
    assert(startup.remainingMillis > 0L)
    val operation = new TestPhaseDeadline("operation", 25000L, () => clock.get())
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(24999L))
    assert(!operation.expired)
    assert(startup.expired, "startup time must not extend or reset its own deadline")
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1L))
    assert(operation.expired, "operation deadline must expire independently")
    val teardown = new TestPhaseDeadline("teardown", 5000L, () => clock.get())
    assertEquals(teardown.remainingMillis, 5000L)
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(5000L))
    assert(teardown.expired, "teardown receives only its explicit finite budget")
  }

  test("missing child stage marker reports early exit without consuming another phase") {
    val capture = new BoundedProcessCapture(
      new java.io.ByteArrayInputStream(
        "transport-probe-stage=child-exited\n".getBytes(StandardCharsets.UTF_8)
      ),
      maxBytes = 1024
    )
    assert(capture.await(1000))
    assert(!capture.awaitText("transport-probe-stage=server-started", 1000L))
    assert(capture.snapshot.complete)
  }

  test("operation and teardown phase deadlines fail independently at their own bounds") {
    val clock = new AtomicLong(2000000000L)
    val operation = new TestPhaseDeadline("operation", 10L, () => clock.get())
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(10L))
    val operationFailure = intercept[AssertionError](operation.ensure("health-check"))
    assert(operationFailure.getMessage.contains("phase=operation"), operationFailure.getMessage)

    val teardown = new TestPhaseDeadline("teardown", 5L, () => clock.get())
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(5L))
    val teardownFailure = intercept[AssertionError](teardown.ensure("server-close"))
    assert(teardownFailure.getMessage.contains("phase=teardown"), teardownFailure.getMessage)
  }

  test("bounded transport child capture retains leading and trailing bytes") {
    val input = new java.io.ByteArrayInputStream(Array.tabulate[Byte](100000)(_.toByte))
    val capture = new BoundedProcessCapture(input, maxBytes = 1024)
    assert(capture.await(1000), "capture reader did not finish")
    val snapshot = capture.snapshot
    assertEquals(snapshot.totalBytes, 100000L)
    assertEquals(snapshot.truncatedBytes, 100000L - 1024L)
    assertEquals(snapshot.bytes.take(512).toSeq, Array.tabulate[Byte](512)(_.toByte).toSeq)
    assertEquals(
      snapshot.bytes.takeRight(512).toSeq,
      Array.tabulate[Byte](512)(i => (100000 - 512 + i).toByte).toSeq
    )
  }

  test("reader failure after the success marker is rejected as incomplete capture") {
    val marker = "transport-probe-passed\n".getBytes(StandardCharsets.UTF_8)
    val input = new InputStream {
      private var index = 0
      override def read(): Int =
        if (index < marker.length) {
          val value = marker(index) & 0xff
          index += 1
          value
        } else throw new java.io.IOException("synthetic reader failure after marker")
    }
    val capture = new BoundedProcessCapture(input, maxBytes = 1024)
    assert(!capture.await(1000), "reader failure must not count as a successful drain")
    val snapshot = capture.snapshot
    assert(snapshot.text.contains("transport-probe-passed"), snapshot.diagnostic)
    assert(
      snapshot.readerFailure.exists(_.contains("synthetic reader failure")),
      snapshot.diagnostic
    )
    assert(!snapshot.complete, snapshot.diagnostic)
  }

  test("child output is drained concurrently, bounded, separated, and retained on nonzero exit") {
    val process = startCaptureFixture("volume-nonzero")
    val capture = new ChildOutputCapture(process, maxBytes = 4096)
    var primary: Throwable = null
    try {
      assert(
        process.waitFor(captureFixtureStartupBudgetMillis, TimeUnit.MILLISECONDS),
        "output fixture child did not exit"
      )
      assert(capture.await(1000), capture.diagnostic)
      assertEquals(process.exitValue(), 7, capture.diagnostic)
      val output = capture.snapshot
      assert(output.stdout.text.contains("stdout-head"), output.diagnostic)
      assert(output.stdout.text.contains("stdout-tail"), output.diagnostic)
      assert(output.stderr.text.contains("stderr-head"), output.diagnostic)
      assert(output.stderr.text.contains("stderr-tail"), output.diagnostic)
      assert(output.stdout.truncatedBytes > 0, output.diagnostic)
      assert(output.stderr.truncatedBytes > 0, output.diagnostic)
    } catch {
      case failure: Throwable =>
        primary = failure
        throw failure
    } finally finishFixture(process, capture, primary)
  }

  test("timeout capture keeps a child progress marker and boundedly reaps the child") {
    val process = startCaptureFixture("marker-stall")
    val capture = new ChildOutputCapture(process, maxBytes = 4096)
    var primary: Throwable = null
    var timeoutFailure: Throwable = null
    try {
      assert(
        capture.awaitStdoutText("fixture-progress-before-stall", captureFixtureStartupBudgetMillis),
        capture.diagnostic
      )
      timeoutFailure = try {
        if (!process.waitFor(250, TimeUnit.MILLISECONDS))
          throw new AssertionError(s"fixture timeout; ${capture.diagnostic}")
        throw new AssertionError("stall fixture unexpectedly exited")
      } catch { case failure: Throwable => failure }
      assert(
        timeoutFailure.getMessage.contains("fixture-progress-before-stall"),
        timeoutFailure.getMessage
      )
    } catch {
      case failure: Throwable =>
        primary = failure
        throw failure
    } finally {
      finishFixture(process, capture, Option(primary).orElse(Option(timeoutFailure)).orNull)
    }
    assert(!process.isAlive, "timed-out fixture remains alive")
    assert(timeoutFailure.getSuppressed.nonEmpty)
  }

  test("stdout and stderr drains consume one deterministic finite wait budget") {
    val clock = new AtomicLong(1000000000L)
    val offered = scala.collection.mutable.ArrayBuffer.empty[Long]
    val consumed = scala.collection.mutable.ArrayBuffer.empty[Long]
    val waiter = new CaptureWait {
      override def nanoTime(): Long = clock.get()
      override def join(reader: Thread, remainingNanos: Long): Unit = {
        if (offered.size >= 2) {
          reader.join(remainingNanos / 1000000L, (remainingNanos % 1000000L).toInt)
          return
        }
        offered += remainingNanos
        val elapsed = if (consumed.isEmpty) 150000000L else remainingNanos
        consumed += elapsed
        clock.addAndGet(elapsed)
      }
    }
    val (capture, outputs) = newBlockingCapture(waiter)
    try {
      assert(!capture.await(400), capture.diagnostic)
      assertEquals(offered.toVector, Vector(400000000L, 250000000L))
      assertEquals(consumed.toVector, Vector(150000000L, 250000000L))
      assertEquals(consumed.sum, 400000000L)
      assertEquals(clock.get(), 1400000000L)
    } finally closeBlockingCapture(capture, outputs)
  }

  test("expired shared capture budget skips the second reader wait") {
    val clock = new AtomicLong(3000000000L)
    var joinCalls = 0
    val waiter = new CaptureWait {
      override def nanoTime(): Long = clock.get()
      override def join(reader: Thread, remainingNanos: Long): Unit = {
        joinCalls += 1
        if (joinCalls > 1) {
          SystemCaptureWait.join(reader, remainingNanos)
          return
        }
        assert(remainingNanos > 0)
        clock.addAndGet(remainingNanos)
      }
    }
    val (capture, outputs) = newBlockingCapture(waiter)
    try {
      assert(!capture.await(400), capture.diagnostic)
      assertEquals(joinCalls, 1, "the exhausted aggregate budget must skip the stderr join")
      assertEquals(clock.get(), 3400000000L)
    } finally closeBlockingCapture(capture, outputs)
  }

  test(
    "expired capture deadlines skip zero or negative waits and cleanup wait failures are contained"
  ) {
    val clock = new AtomicLong(2000000000L)
    var waitCalls = 0
    var failFirstWait = true
    val waiter = new CaptureWait {
      override def nanoTime(): Long = clock.get()
      override def join(reader: Thread, remainingNanos: Long): Unit = {
        waitCalls += 1
        assert(remainingNanos > 0, "expired deadline must not reach join")
        if (failFirstWait) {
          failFirstWait = false
          throw new IllegalStateException("synthetic wait failure")
        }
        val millis = remainingNanos / 1000000L
        val nanos = (remainingNanos % 1000000L).toInt
        reader.join(millis, nanos)
      }
    }
    val (capture, outputs) = newBlockingCapture(waiter)
    try {
      assert(!capture.await(0), "zero budget must return without waiting")
      assertEquals(waitCalls, 0)
      intercept[IllegalArgumentException](capture.await(-1))
      assert(!capture.stdoutAwaitUntil(clock.get()), "exact deadline must return without waiting")
      assert(
        !capture.stdoutAwaitUntil(clock.get() - 1),
        "negative remaining time must return promptly"
      )
      assertEquals(waitCalls, 0)
      val failure = intercept[IllegalStateException](capture.await(10))
      assertEquals(failure.getMessage, "synthetic wait failure")
      assertEquals(waitCalls, 1)
    } finally closeBlockingCapture(capture, outputs)
    assert(waitCalls >= 1, "controlled wait failure should have been exercised")
  }

  private def newBlockingCapture(
      waiter: CaptureWait
  ): (ChildOutputCapture, Vector[java.io.PipedOutputStream]) = {
    def channel(): (java.io.PipedInputStream, java.io.PipedOutputStream) = {
      val input = new java.io.PipedInputStream()
      val output = new java.io.PipedOutputStream(input)
      (input, output)
    }
    val (stdout, stdoutWriter) = channel()
    val (stderr, stderrWriter) = channel()
    (new ChildOutputCapture(stdout, stderr, 4096, waiter), Vector(stdoutWriter, stderrWriter))
  }

  private def closeBlockingCapture(
      capture: ChildOutputCapture,
      outputs: Vector[java.io.PipedOutputStream]
  ): Unit = {
    outputs.foreach(_.close())
    assert(capture.await(1000), "closed synthetic streams should drain during cleanup")
  }

  private def finishFixture(
      process: Process,
      capture: ChildOutputCapture,
      primary: Throwable,
      extraCleanup: () => Unit = () => ()
  ): Unit = {
    val cleanupFailures = scala.collection.mutable.ArrayBuffer.empty[Throwable]
    try {
      if (process.isAlive) {
        process.destroy()
        if (!process.waitFor(500, TimeUnit.MILLISECONDS)) {
          process.destroyForcibly()
          if (!process.waitFor(2, TimeUnit.SECONDS))
            throw new AssertionError("fixture child was not reaped")
        }
      }
    } catch { case cleanup: Throwable => cleanupFailures += cleanup }
    try {
      if (!capture.await(1000)) throw new AssertionError("fixture output readers did not stop")
      if (primary != null)
        ProcessCleanup.attach(
          primary,
          new AssertionError(s"final fixture output; ${capture.diagnostic}")
        )
    } catch { case cleanup: Throwable => cleanupFailures += cleanup }
    try extraCleanup()
    catch { case cleanup: Throwable => cleanupFailures += cleanup }
    if (primary != null) cleanupFailures.foreach(ProcessCleanup.attach(primary, _))
    else if (cleanupFailures.nonEmpty) {
      val failure = new AssertionError("fixture cleanup failed")
      cleanupFailures.foreach(failure.addSuppressed)
      throw failure
    }
  }

  test("fixture cleanup failure preserves the primary child failure") {
    val process = startCaptureFixture("marker-stall")
    val capture = new ChildOutputCapture(process, maxBytes = 4096)
    val primary = new AssertionError("primary-timeout")
    val cleanup = new AssertionError("cleanup-failure")
    var primaryFailure: Throwable = null
    val observed = try {
      assert(
        capture.awaitStdoutText("fixture-progress-before-stall", captureFixtureStartupBudgetMillis),
        capture.diagnostic
      )
      throw primary
    } catch {
      case caught: Throwable =>
        primaryFailure = caught
        caught
    } finally {
      finishFixture(process, capture, primaryFailure, () => throw cleanup)
    }
    assert(observed eq primary, s"unexpected primary failure: $observed")
    assertEquals(primary.getMessage, "primary-timeout")
    assert(primary.getSuppressed.contains(cleanup), primary.getSuppressed.toSeq.toString)
    assert(!process.isAlive, "fixture child should still be reaped despite cleanup failure")
  }

  private def startCaptureFixture(mode: String): Process = {
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    new ProcessBuilder(
      java,
      "-cp",
      ServiceTransportProcessHelper.classpath,
      "edu.uic.scholarchain.services.ServiceTransportProcessHelper",
      s"--capture-fixture-$mode"
    ).start()
  }

  test(
    "dependency guard retries eligible transient reads once and never retries uncertain effects"
  ) {
    val guard = new ServiceDependencyGuard(threads = 1, queueCapacity = 2)
    try {
      val readAttempts = new java.util.concurrent.atomic.AtomicInteger()
      val read = guard.call(
        "graph",
        Instant.now().plusSeconds(2),
        maxAttempts = 2,
        isFailure = (value: String) => value == "temporary",
        retryable = (value: String) => value == "temporary"
      ) {
        if (readAttempts.incrementAndGet() == 1) "temporary" else "available"
      }
      assertEquals(read, Right("available"))
      assertEquals(readAttempts.get(), 2)

      val effectAttempts = new java.util.concurrent.atomic.AtomicInteger()
      val effect = guard.call(
        "audit",
        Instant.now().plusSeconds(2),
        maxAttempts = 2,
        isFailure = (value: String) => value == "uncertain",
        retryable = (_: String) => false
      ) {
        effectAttempts.incrementAndGet()
        "uncertain"
      }
      assertEquals(effect, Right("uncertain"))
      assertEquals(effectAttempts.get(), 1)
      assertEquals(guard.snapshot.apply("graph")._1, 2L)
      assertEquals(guard.snapshot.apply("graph")._2, 1L)
      assertEquals(guard.snapshot.apply("audit")._1, 1L)
    } finally guard.close()
  }

  test("dependency breaker admits one half-open recovery probe and ignores stale completion") {
    val clock = new ServiceTransportMutableClock(Instant.parse("2026-01-01T00:00:00Z"))
    val breaker = new CircuitBreaker(failureThreshold = 1, openForMillis = 100, clock = clock)
    val stale = breaker.allow().get
    breaker.failure(stale)
    assert(breaker.isOpen)
    assertEquals(breaker.allow(), None)
    clock.advanceMillis(101)
    val probe = breaker.allow().get
    assertEquals(breaker.allow(), None, "only one half-open probe may run")
    breaker.success(probe)
    assert(!breaker.isOpen)
    breaker.failure(stale)
    assert(
      !breaker.isOpen,
      "late failure from the old generation must not reopen the recovered breaker"
    )
  }

  test("dependency guard opens, admits one half-open call, and closes after recovery") {
    val clock = new ServiceTransportMutableClock(Instant.parse("2026-01-01T00:00:00Z"))
    val guard = new ServiceDependencyGuard(
      threads = 1,
      queueCapacity = 2,
      failureThreshold = 1,
      openForMillis = 100,
      clock = clock
    )
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val callers = Executors.newFixedThreadPool(2)
    val deadline = () => clock.instant().plusSeconds(2)
    try {
      val failed = guard.call(
        "graph",
        deadline(),
        maxAttempts = 1,
        isFailure = (value: String) => value == "failed"
      ) { "failed" }
      assertEquals(failed, Right("failed"))
      var rejectedInvocations = 0
      val open = guard.call("graph", deadline(), maxAttempts = 1) {
        rejectedInvocations += 1
        "unexpected"
      }
      assert(open.left.toOption.exists(_.code == "DEPENDENCY_CIRCUIT_OPEN"))
      assertEquals(rejectedInvocations, 0)

      clock.advanceMillis(101)
      val recovery = callers.submit(() =>
        guard.call("graph", deadline(), maxAttempts = 1) {
          entered.countDown()
          release.await(2, TimeUnit.SECONDS)
          "recovered"
        }
      )
      assert(entered.await(2, TimeUnit.SECONDS))
      val concurrentProbe = guard.call("graph", deadline(), maxAttempts = 1) { "extra-probe" }
      assert(concurrentProbe.left.toOption.exists(_.code == "DEPENDENCY_CIRCUIT_OPEN"))
      release.countDown()
      assertEquals(recovery.get(2, TimeUnit.SECONDS), Right("recovered"))
      assertEquals(guard.call("graph", deadline(), maxAttempts = 1) { "closed" }, Right("closed"))
    } finally {
      release.countDown()
      callers.shutdownNow()
      callers.awaitTermination(2, TimeUnit.SECONDS)
      guard.close()
    }
  }

  test("interrupt-resistant dependency work remains bounded and rejects excess callers") {
    val guard = new ServiceDependencyGuard(threads = 1, queueCapacity = 1)
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val callers = Executors.newFixedThreadPool(3)
    def blockedCall(): Either[ApiError, String] =
      guard.call("state", Instant.now().plusMillis(180), maxAttempts = 1) {
        entered.countDown()
        var released = false
        while (!released) {
          try released = release.await(5, TimeUnit.SECONDS)
          catch { case _: InterruptedException => () }
        }
        "released"
      }
    try {
      val first = callers.submit(() => blockedCall())
      assert(entered.await(2, TimeUnit.SECONDS), "first dependency call did not enter")
      assert(first.get(2, TimeUnit.SECONDS).left.toOption.exists(_.code == "DEPENDENCY_DEADLINE"))

      val queued = callers.submit(() =>
        guard.call("state", Instant.now().plusSeconds(2), maxAttempts = 1) {
          "queued"
        }
      )
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
      while (guard.snapshot.apply("state")._1 < 2L && System.nanoTime() < deadline) Thread.sleep(5L)
      val rejected = guard.call("state", Instant.now().plusSeconds(2), maxAttempts = 1) {
        "unexpected"
      }
      assert(
        rejected.left.toOption.exists(_.code == "DEPENDENCY_CAPACITY"),
        s"unexpected result: $rejected"
      )
      assert(queued.get(3, TimeUnit.SECONDS).left.toOption.exists(_.code == "DEPENDENCY_DEADLINE"))
    } finally {
      release.countDown()
      callers.shutdownNow()
      callers.awaitTermination(2, TimeUnit.SECONDS)
      guard.close()
    }
  }

  private def deleteTree(path: Path): Unit = {
    if (Files.exists(path)) {
      val stream = Files.walk(path)
      try
        stream
          .iterator()
          .asScala
          .toVector
          .sortBy(_.getNameCount)
          .reverse
          .foreach(Files.deleteIfExists)
      finally stream.close()
    }
  }
}

private final case class BoundedCaptureSnapshot(
    bytes: Array[Byte],
    totalBytes: Long,
    complete: Boolean,
    readerFailure: Option[String],
    truncatedBytes: Long,
    firstByteElapsedMs: Option[Long]
) {
  def text: String = new String(bytes, StandardCharsets.UTF_8)
  def diagnostic: String =
    s"capturedBytes=$totalBytes, retainedBytes=${bytes.length}, truncatedBytes=$truncatedBytes, " +
      s"firstByteParentElapsedMs=${firstByteElapsedMs.map(_.toString).getOrElse("none")}, " +
      s"drainComplete=$complete, readerFailure=${readerFailure.getOrElse("none")}, output=\n$text"
}

private object ProcessCleanup {
  def attach(primary: Throwable, cleanup: Throwable): Unit = primary.addSuppressed(cleanup)
}

private final case class ChildOutputSnapshot(
    stdout: BoundedCaptureSnapshot,
    stderr: BoundedCaptureSnapshot
) {
  def diagnostic: String = s"stdout={${stdout.diagnostic}}\nstderr={${stderr.diagnostic}}"
  def readerFailures: Vector[String] =
    stdout.readerFailure.map(value => s"stdout: $value").toVector ++
      stderr.readerFailure.map(value => s"stderr: $value")
}

private[services] trait CaptureWait {
  def nanoTime(): Long
  def join(reader: Thread, remainingNanos: Long): Unit
}

private[services] final class TestPhaseDeadline(
    val phase: String,
    budgetMillis: Long,
    nanoTime: () => Long = () => System.nanoTime(),
    startNanos: Long = Long.MinValue
) {
  require(phase.nonEmpty)
  require(budgetMillis > 0L)
  val startedNanos = if (startNanos == Long.MinValue) nanoTime() else startNanos
  val deadlineNanos = startedNanos + TimeUnit.MILLISECONDS.toNanos(budgetMillis)
  def remainingNanos: Long = math.max(0L, deadlineNanos - nanoTime())
  def remainingMillis: Long = TimeUnit.NANOSECONDS.toMillis(remainingNanos)
  def expired: Boolean = remainingNanos == 0L
  def ensure(stage: String): Unit =
    assert(
      !expired,
      s"phase=$phase exceeded its ${TimeUnit.NANOSECONDS.toMillis(deadlineNanos - startedNanos)}ms budget at stage=$stage"
    )
}

private object SystemCaptureWait extends CaptureWait {
  override def nanoTime(): Long = System.nanoTime()
  override def join(reader: Thread, remainingNanos: Long): Unit = {
    val millis = remainingNanos / 1000000L
    val nanos = (remainingNanos % 1000000L).toInt
    reader.join(millis, nanos)
  }
}

private[services] final class ChildOutputCapture(
    stdoutInput: InputStream,
    stderrInput: InputStream,
    maxBytes: Int,
    waiter: CaptureWait
) {
  def this(process: Process) =
    this(process.getInputStream, process.getErrorStream, 65536, SystemCaptureWait)
  def this(process: Process, maxBytes: Int) =
    this(process.getInputStream, process.getErrorStream, maxBytes, SystemCaptureWait)

  private val stdout = new BoundedProcessCapture(stdoutInput, maxBytes, waiter)
  private val stderr = new BoundedProcessCapture(stderrInput, maxBytes, waiter)
  def awaitStdoutText(value: String, timeoutMillis: Long): Boolean =
    stdout.awaitText(value, timeoutMillis)
  def awaitStdoutTextUntil(value: String, deadlineNanos: Long): Boolean =
    stdout.awaitTextUntil(value, deadlineNanos)
  def await(timeoutMillis: Long): Boolean = {
    require(timeoutMillis >= 0)
    val deadline = waiter.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
    val stdoutDone = stdout.awaitUntil(deadline)
    val stderrDone = stderr.awaitUntil(deadline)
    stdoutDone && stderrDone && snapshot.readerFailures.isEmpty
  }
  def stdoutAwaitUntil(deadlineNanos: Long): Boolean = stdout.awaitUntil(deadlineNanos)
  def snapshot: ChildOutputSnapshot = ChildOutputSnapshot(stdout.snapshot, stderr.snapshot)
  def diagnostic: String = snapshot.diagnostic
}

/** Drains a child continuously while retaining only a bounded head and tail. */
private final class BoundedProcessCapture(
    input: InputStream,
    maxBytes: Int = 65536,
    waiter: CaptureWait = SystemCaptureWait
) {
  require(maxBytes >= 2)
  private val headLimit = maxBytes / 2
  private val tailLimit = maxBytes - headLimit
  private val head = new ByteArrayOutputStream(headLimit)
  private val tail = new Array[Byte](tailLimit)
  private var tailSize = 0
  private var tailNext = 0
  private var total = 0L
  private val startedNanos = System.nanoTime()
  private var firstByteElapsedMs: Option[Long] = None
  private var finished = false
  private var failure: Option[String] = None

  private val reader = new Thread(() => drain(), "service-transport-child-output")
  reader.setDaemon(true)
  reader.start()

  private def drain(): Unit = {
    val chunk = new Array[Byte](8192)
    try {
      var count = input.read(chunk)
      while (count >= 0) {
        append(chunk, count)
        count = input.read(chunk)
      }
    } catch {
      case error: Throwable =>
        synchronized { failure = Some(s"${error.getClass.getName}: ${error.getMessage}") }
    } finally synchronized { finished = true; notifyAll() }
  }

  private def append(chunk: Array[Byte], count: Int): Unit = synchronized {
    if (count > 0 && total == 0L)
      firstByteElapsedMs = Some(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos))
    var index = 0
    while (index < count) {
      val value = chunk(index)
      if (total < headLimit) head.write(value)
      else {
        tail(tailNext) = value
        tailNext = (tailNext + 1) % tailLimit
        if (tailSize < tailLimit) tailSize += 1
      }
      total += 1
      index += 1
    }
    notifyAll()
  }

  def await(timeoutMillis: Long): Boolean = {
    require(timeoutMillis >= 0)
    awaitUntil(waiter.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis))
  }

  def awaitUntil(deadlineNanos: Long): Boolean = {
    val remainingNanos = deadlineNanos - waiter.nanoTime()
    if (remainingNanos > 0 && reader.isAlive) waiter.join(reader, remainingNanos)
    !reader.isAlive && synchronized(failure.isEmpty)
  }

  def awaitText(value: String, timeoutMillis: Long): Boolean = {
    awaitTextUntil(value, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis))
  }

  def awaitTextUntil(value: String, deadline: Long): Boolean = {
    synchronized {
      while (!snapshot.text.contains(value) && !finished) {
        val remaining = deadline - System.nanoTime()
        if (remaining <= 0) return false
        TimeUnit.NANOSECONDS.timedWait(this, remaining)
      }
      snapshot.text.contains(value)
    }
  }

  def snapshot: BoundedCaptureSnapshot = synchronized {
    val headBytes = head.toByteArray
    val tailBytes = new Array[Byte](tailSize)
    val tailStart = if (tailSize == tailLimit) tailNext else 0
    var i = 0
    while (i < tailSize) {
      tailBytes(i) = tail((tailStart + i) % tailLimit)
      i += 1
    }
    val retainedTail = if (total > headLimit) tailBytes else Array.emptyByteArray
    val retained = headBytes ++ retainedTail
    BoundedCaptureSnapshot(
      retained,
      total,
      finished && failure.isEmpty,
      failure,
      math.max(0L, total - retained.length),
      firstByteElapsedMs
    )
  }

  def diagnostic: String = snapshot.diagnostic
}

private[services] object ServiceTransportProcessHelper {
  private val startedNanos = System.nanoTime()

  private def progress(stage: String): Unit = {
    val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos)
    System.out.println(s"transport-probe-stage=$stage elapsedMs=$elapsedMillis")
    System.out.flush()
  }

  def classpath: String = {
    val inherited = Option(System.getProperty("java.class.path")).toVector
    val discovered = Iterator
      .iterate(getClass.getClassLoader)(loader => if (loader == null) null else loader.getParent)
      .takeWhile(_ != null)
      .collect { case loader: java.net.URLClassLoader => loader.getURLs.toVector }
      .flatten
      .map(url => Paths.get(url.toURI).toString)
      .toVector
    (inherited ++ discovered).distinct.mkString(java.io.File.pathSeparator)
  }

  def main(args: Array[String]): Unit = {
    if (args.length == 1 && args(0).startsWith("--capture-fixture-")) {
      runCaptureFixture(args(0).stripPrefix("--capture-fixture-"))
      return
    }
    progress("child-entered")
    require(args.length == 1)
    val directory = Paths.get(args(0))
    val configText = ("""scholarchain.service {
        |  bindHost = "127.0.0.1"
        |  port = 0
        |  requestDeadlineMillis = 1000
        |  syncDeadlineMillis = 500
        |  dependencyDeadlineMillis = 200
        |  workerThreads = 2
        |  workerQueueCapacity = 4
        |  maxConcurrentWorkflows = 1
        |  mode = "local-fixture"
        |  authMode = "local-bearer"
        |  dataDirectory = """ + "\"" + directory.toString.replace("\\", "\\\\") + "\"" + """
        |}""").stripMargin
    val config = ServiceConfig
      .load(ConfigFactory.parseString(configText))
      .fold(error => throw new AssertionError(error), identity)
    progress("config-loaded")
    val composition = LocalFixtureComposition.create(directory)
    progress("composition-created")
    val token = "s" * 40
    val authenticator = LocalBearerAuthenticator
      .fromToken(token, "transport-probe", Set("query:write"))
      .fold(error => throw new AssertionError(error), identity)
    val metrics = new ServiceMetrics
    val api = new ServiceHttpApi(
      config,
      composition.workflow,
      composition.audit,
      composition.state,
      authenticator,
      Some(composition.fixture),
      composition.fixture.runId,
      Some(composition.fixture.window),
      () => true,
      metrics = metrics,
      role = "all",
      mode = "local-fixture"
    )
    val handle = api.start().fold(error => throw new AssertionError(error), identity)
    progress("server-started")
    var primaryFailure: Throwable = null
    try {
      val address = handle.address
      progress("stalled-header-start")
      val stalledHeaderMillis = assertClosedWithin(
        address,
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\n"
      )
      progress(s"stalled-header-complete elapsedMs=$stalledHeaderMillis")
      val stateFilesBefore = regularFileCount(directory.resolve("state"))
      progress("stalled-body-start")
      val stalledBodyMillis = assertClosedWithin(
        address,
        s"POST /v1/query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer $token\r\nIdempotency-Key: transport-body-probe\r\nContent-Type: application/json\r\nContent-Length: 1024\r\n\r\n{"
      )
      progress(s"stalled-body-complete elapsedMs=$stalledBodyMillis")
      val stateFilesAfter = regularFileCount(directory.resolve("state"))
      assert(
        stateFilesAfter == stateFilesBefore,
        s"an incomplete request body changed state file count from $stateFilesBefore to $stateFilesAfter"
      )
      progress("health-check-start")
      assertHealthy(address, metrics, stalledHeaderMillis, stalledBodyMillis)
      progress("health-check-complete")
    } catch {
      case failure: Throwable =>
        primaryFailure = failure
        throw failure
    } finally {
      progress("server-shutdown-start")
      try {
        handle.close()
        assert(handle.terminationComplete, "server and owned work pools did not terminate")
        progress("server-shutdown-complete")
      } catch {
        case cleanup: Throwable =>
          if (primaryFailure != null) primaryFailure.addSuppressed(cleanup)
          else throw cleanup
      }
    }
    progress("probe-passed")
    println("transport-probe-passed")
  }

  private def runCaptureFixture(mode: String): Unit = mode match {
    case "volume-nonzero" =>
      System.out.println("stdout-head")
      System.out.print("o" * 131072)
      System.out.println("stdout-tail")
      System.out.flush()
      System.err.println("stderr-head")
      System.err.print("e" * 131072)
      System.err.println("stderr-tail")
      System.err.flush()
      System.exit(7)
    case "marker-stall" =>
      System.out.println("fixture-progress-before-stall")
      System.out.flush()
      Thread.sleep(60000)
    case other => throw new IllegalArgumentException(s"unknown capture fixture: $other")
  }

  private def assertClosedWithin(address: InetSocketAddress, request: String): Long = {
    val socket = new Socket()
    socket.setSoTimeout(6000)
    try {
      socket.connect(address, 2000)
      socket.getOutputStream.write(request.getBytes(StandardCharsets.US_ASCII))
      socket.getOutputStream.flush()
      val started = System.nanoTime()
      val first = try socket.getInputStream.read()
      catch {
        case _: java.net.SocketTimeoutException =>
          throw new AssertionError("JDK did not close the stalled request within six seconds")
        case _: java.io.IOException => -1
      }
      val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)
      assert(first == -1, "incomplete request unexpectedly received an HTTP response")
      assert(elapsedMillis <= 5000, s"JDK request timeout took ${elapsedMillis}ms")
      elapsedMillis
    } finally socket.close()
  }

  private def regularFileCount(directory: Path): Long = {
    val stream = Files.walk(directory)
    try stream.iterator().asScala.count(path => Files.isRegularFile(path)).toLong
    finally stream.close()
  }

  private def assertHealthy(
      address: InetSocketAddress,
      metrics: ServiceMetrics,
      stalledHeaderMillis: Long,
      stalledBodyMillis: Long
  ): Unit = {
    val socket = new Socket()
    socket.setSoTimeout(3000)
    try {
      val metricsBefore = transportMetrics(metrics)
      socket.connect(address, 2000)
      socket.getOutputStream.write(
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(
          StandardCharsets.US_ASCII
        )
      )
      socket.getOutputStream.flush()
      val started = System.nanoTime()
      val firstByte = try socket.getInputStream.read()
      catch {
        case _: java.net.SocketTimeoutException =>
          val elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)
          throw new AssertionError(
            s"health response first byte timed out; elapsedMs=$elapsed, " +
              s"stalledHeaderMs=$stalledHeaderMillis, stalledBodyMs=$stalledBodyMillis, " +
              s"metricsBefore=$metricsBefore, metricsAfter=${transportMetrics(metrics)}"
          )
      }
      val firstByteMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)
      val rest = if (firstByte < 0) Array.emptyByteArray else socket.getInputStream.readAllBytes()
      val responseBytes = if (firstByte < 0) rest else Array(firstByte.toByte) ++ rest
      val response = new String(responseBytes, StandardCharsets.UTF_8)
      val statusLine = response.takeWhile(_ != '\n').take(96).trim
      val diagnostic =
        s"firstByte=$firstByte, firstByteMs=$firstByteMillis, responseBytes=${responseBytes.length}, " +
          s"statusLine=$statusLine, stalledHeaderMs=$stalledHeaderMillis, " +
          s"stalledBodyMs=$stalledBodyMillis, metricsBefore=$metricsBefore, " +
          s"metricsAfter=${transportMetrics(metrics)}"
      assert(response.startsWith("HTTP/1.1 200"), diagnostic)
      assert(response.contains("alive"), diagnostic)
    } finally socket.close()
  }

  private def transportMetrics(metrics: ServiceMetrics): String =
    metrics
      .renderPrometheus()
      .linesIterator
      .filter(line =>
        line.startsWith("scholarchain_api_requests_total ") ||
          line.startsWith("scholarchain_api_no_response_total ") ||
          line.startsWith("scholarchain_api_timeouts_total ") ||
          line.startsWith("scholarchain_api_status_total{code=\"200\"}")
      )
      .mkString(";")
}

private final class ServiceTransportMutableClock(initial: Instant) extends Clock {
  private val current = new AtomicReference(initial)
  def advanceMillis(value: Long): Unit = current.updateAndGet(i => i.plusMillis(value))
  override def instant(): Instant = current.get()
  override def getZone: ZoneId = ZoneId.of("UTC")
  override def withZone(zone: ZoneId): Clock = this
}
