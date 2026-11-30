package edu.uic.scholarchain.tests.phase13

import java.util.concurrent.{ExecutionException, Executors, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.util.control.NonFatal
import sbt.testing.{
  Event,
  EventHandler,
  Logger,
  Runner,
  Selector,
  SubclassFingerprint,
  SuiteSelector,
  Task,
  TaskDef
}

/** Fixed, bounded test-scope entry point for the Phase 13 production-image checks. */
object ProductionImageTestRunner {
  private val suites = Vector(
    "edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite",
    "edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite"
  )
  private val maxTasks = 512
  private val maxEvents = 512

  def main(args: Array[String]): Unit = {
    val summaryOutput = System.out
    val counts = mutable.Map(
      "Success" -> 0,
      "Failure" -> 0,
      "Error" -> 0,
      "Canceled" -> 0,
      "Pending" -> 0,
      "Skipped" -> 0,
      "Ignored" -> 0
    )
    val events = new AtomicInteger(0)
    val suiteEvents = mutable.Map.from(suites.map(_ -> 0))
    val failedNames = mutable.ArrayBuffer.empty[String]
    var exitCode = 0
    var errorType = ""
    val deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(170)
    val executor = Executors.newSingleThreadExecutor(r => {
      val thread = new Thread(r, "phase13-test-runner")
      thread.setDaemon(true)
      thread
    })
    var runner: Runner = null
    var runnerDone = false
    try {
      System.setOut(System.err)
      scala.Console.withOut(System.err) {
        try {
          require(args.isEmpty, "fixed suite runner accepts no arguments")
          val framework = new munit.Framework
          val fingerprint = framework.fingerprints
            .collectFirst {
              case fp: SubclassFingerprint
                  if !fp.isModule && fp.superclassName().contains("munit.Suite") =>
                fp
            }
            .getOrElse(throw new IllegalStateException("MUnit suite fingerprint unavailable"))
          runner =
            framework.runner(Array.empty[String], Array.empty[String], getClass.getClassLoader)
          val definitions = suites
            .map(name => new TaskDef(name, fingerprint, true, Array[Selector](new SuiteSelector())))
            .toArray
          val pending = mutable.Queue.from(runner.tasks(definitions))
          val handler = new EventHandler {
            override def handle(event: Event): Unit = {
              require(events.incrementAndGet() <= maxEvents, "test event bound exceeded")
              val status = event.status().toString
              val name = event.fullyQualifiedName()
              synchronized {
                counts.update(status, counts.getOrElse(status, 0) + 1)
                suites.find(suite => name == suite || name.startsWith(suite + ".")).foreach {
                  suite =>
                    suiteEvents.update(suite, suiteEvents(suite) + 1)
                }
                if (status != "Success" && failedNames.size < 16)
                  failedNames += safeName(name)
              }
            }
          }
          val quietLogger = new Logger {
            override def ansiCodesSupported(): Boolean = false
            override def error(message: String): Unit = ()
            override def warn(message: String): Unit = ()
            override def info(message: String): Unit = ()
            override def debug(message: String): Unit = ()
            override def trace(cause: Throwable): Unit = ()
          }
          val loggers = Array[Logger](quietLogger)
          var executed = 0
          while (pending.nonEmpty) {
            require(System.nanoTime() < deadlineNanos, "test deadline exceeded")
            executed += 1
            require(executed <= maxTasks, "nested test task bound exceeded")
            val task = pending.dequeue()
            val future = executor.submit(() => task.execute(handler, loggers))
            try
              pending.enqueueAll(
                future.get(
                  math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime())),
                  TimeUnit.MILLISECONDS
                )
              )
            catch {
              case _: TimeoutException =>
                future.cancel(true)
                throw new IllegalStateException("test deadline exceeded")
              case e: ExecutionException =>
                throw new IllegalStateException(
                  Option(e.getCause).fold("task failed")(_.getClass.getSimpleName)
                )
            }
          }
          val done = executor.submit(() => runner.done())
          done.get(
            math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime())),
            TimeUnit.MILLISECONDS
          )
          runnerDone = true
          if (
            events.get() == 0 || suiteEvents.values.exists(_ == 0) ||
            counts.exists { case (status, count) => status != "Success" && count > 0 }
          )
            exitCode = 1
        } catch {
          case _: InterruptedException =>
            Thread.currentThread().interrupt()
            exitCode = 2
            errorType = "InterruptedException"
          case NonFatal(e) =>
            exitCode = 2
            errorType = e.getClass.getSimpleName
        } finally {
          if (runner != null && !runnerDone) {
            val remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime())
            if (remainingMillis > 0) {
              try {
                executor.submit(() => runner.done()).get(remainingMillis, TimeUnit.MILLISECONDS)
                runnerDone = true
              } catch {
                case _: InterruptedException => Thread.currentThread().interrupt()
                case NonFatal(_)             => ()
              }
            }
          }
          executor.shutdownNow()
          try executor.awaitTermination(2, TimeUnit.SECONDS)
          catch { case _: InterruptedException => Thread.currentThread().interrupt() }
        }
      }
    } finally {
      System.setOut(summaryOutput)
    }
    val perSuite =
      suites.map(name => s"\"${safeName(name)}\":${suiteEvents(name)}").mkString("{", ",", "}")
    val failed = failedNames.map(name => s"\"$name\"").mkString("[", ",", "]")
    val summary = s"{\"runner\":\"phase13-production-image-tests\",\"suites\":${suites.size}," +
      s"\"suiteEvents\":$perSuite,\"events\":${events.get()},\"success\":${counts("Success")},\"failure\":${counts("Failure")}," +
      s"\"error\":${counts("Error")},\"canceled\":${counts("Canceled")}," +
      s"\"pending\":${counts("Pending")},\"skipped\":${counts("Skipped")}," +
      s"\"ignored\":${counts("Ignored")},\"fixture\":\"loopback-synthetic\"," +
      s"\"aws\":\"none\",\"failed\":$failed,\"errorType\":\"$errorType\",\"exitCode\":$exitCode}"
    summaryOutput.println(summary)
    summaryOutput.flush()
    if (exitCode != 0) sys.exit(exitCode)
  }

  private def safeName(value: String): String = value.take(200).map {
    case c if c.isLetterOrDigit || c == '_' || c == '.' || c == '$' || c == '-' => c
    case _                                                                      => '_'
  }
}
