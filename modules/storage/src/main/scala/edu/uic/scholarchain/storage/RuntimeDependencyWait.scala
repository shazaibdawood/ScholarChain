package edu.uic.scholarchain.storage

import java.time.Instant
import java.util.concurrent.{
  FutureTask,
  SynchronousQueue,
  ThreadFactory,
  ThreadPoolExecutor,
  TimeUnit
}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.Semaphore
import scala.util.control.NonFatal

/** Hard-wait boundary for synchronous storage dependencies. Worker capacity is process-wide and
  * remains occupied until the actual operation exits, even after the caller times out.
  */
object RuntimeDependencyWait {
  val maxActiveWork: Int = 8
  private val permits = new Semaphore(maxActiveWork)
  private val threadFactory = new ThreadFactory {
    private val sequence = new java.util.concurrent.atomic.AtomicInteger(0)
    override def newThread(runnable: Runnable): Thread = {
      val thread = new Thread(runnable, "scholarchain-dependency-" + sequence.incrementAndGet())
      thread.setDaemon(true)
      thread
    }
  }
  private val executor = new ThreadPoolExecutor(
    0,
    maxActiveWork,
    0L,
    TimeUnit.MILLISECONDS,
    new SynchronousQueue[Runnable](),
    threadFactory,
    new ThreadPoolExecutor.AbortPolicy()
  )

  private def failure(code: String, retryable: Boolean, uncertain: Boolean = false) =
    StorageFailure(code, "bounded dependency operation did not complete", retryable, uncertain)

  private def execute[A](deadline: Instant, write: Boolean)(
      operation: => A
  ): Either[StorageFailure, A] = {
    val remainingMillis = deadline.toEpochMilli - System.currentTimeMillis()
    if remainingMillis <= 0 then
      return Left(failure("DependencyDeadlineExceeded", retryable = true))
    if !permits.tryAcquire() then
      return Left(failure("DependencyCapacityExceeded", retryable = true))

    val started = new AtomicBoolean(false)
    val future = new FutureTask[A](() => {
      started.set(true)
      operation
    })
    val worker = new Runnable {
      override def run(): Unit =
        try future.run()
        finally permits.release()
    }

    try executor.execute(worker)
    catch {
      case NonFatal(_) =>
        permits.release()
        return Left(failure("DependencyCapacityExceeded", retryable = true))
    }

    val waitMillis = deadline.toEpochMilli - System.currentTimeMillis()
    if waitMillis <= 0 then {
      future.cancel(true)
      return Left(
        failure("DependencyTimeout", retryable = true, uncertain = write && started.get())
      )
    }
    try Right(future.get(waitMillis, TimeUnit.MILLISECONDS))
    catch {
      case _: java.util.concurrent.TimeoutException =>
        future.cancel(true)
        Left(failure("DependencyTimeout", retryable = true, uncertain = write && started.get()))
      case _: InterruptedException =>
        future.cancel(true)
        Thread.currentThread().interrupt()
        Left(failure("DependencyInterrupted", retryable = true, uncertain = write && started.get()))
      case e: java.util.concurrent.ExecutionException =>
        e.getCause match {
          case storage: StorageFailure =>
            Left(
              StorageFailure(
                storage.code,
                "bounded dependency operation failed",
                storage.retryable,
                storage.outcomeUncertain || (write && started.get())
              )
            )
          case _ =>
            Left(failure("DependencyFailed", retryable = false, uncertain = write && started.get()))
        }
    }
  }

  /** Generic bounded call for semantic reads and other synchronous dependencies. */
  def within[A](deadline: Instant)(operation: => A): Either[StorageFailure, A] =
    execute(deadline, write = false)(operation)

  /** Maps a bounded dependency call into the storage read algebra without turning timeout into
    * missing.
    */
  def read[A](deadline: Instant)(operation: => BoundedRead[A]): BoundedRead[A] =
    within(deadline)(operation) match {
      case Right(value) => value
      case Left(error)  => BoundedRead.Failed(error)
    }

  /** For writes, a timeout after dispatch is explicitly uncertain and callers must fail closed. */
  def either[A](deadline: Instant, write: Boolean = false)(
      operation: => Either[StorageFailure, A]
  ): Either[StorageFailure, A] =
    execute(deadline, write)(operation).flatten
}
