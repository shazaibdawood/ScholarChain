package edu.uic.scholarchain.storage

import java.util.concurrent.{
  Callable,
  ExecutionException,
  Future,
  FutureTask,
  RejectedExecutionException,
  SynchronousQueue,
  Semaphore,
  ThreadPoolExecutor,
  ThreadFactory,
  TimeUnit,
  TimeoutException
}

/** Cooperative permit for one bounded operation. Check before any effect after a blocking wait. */
final class StorageCallPermit private[storage] (isActive: () => Boolean) {
  def checkActive(): Unit =
    if (Thread.currentThread().isInterrupted || !isActive())
      throw StorageFailure(
        "ContractCallRevoked",
        "bounded storage operation was cancelled or expired",
        true
      )
}

/** Shared hard-wait pool. A timed-out uncooperative call retains its permit until it really exits.
  */
private[storage] object StorageCallGuardPool {
  private val maxActive = 8
  private val permits = new Semaphore(maxActive)
  private val threadFactory = new ThreadFactory {
    private val sequence = new java.util.concurrent.atomic.AtomicInteger(0)
    override def newThread(runnable: Runnable): Thread = {
      val thread = new Thread(runnable, "bounded-storage-contract-" + sequence.incrementAndGet())
      thread.setDaemon(true)
      thread
    }
  }
  private val executor = new ThreadPoolExecutor(
    0,
    maxActive,
    0L,
    TimeUnit.MILLISECONDS,
    new SynchronousQueue[Runnable](),
    threadFactory,
    new ThreadPoolExecutor.AbortPolicy()
  )

  def submit[A](call: Callable[A]): Future[A] = {
    if !permits.tryAcquire() then
      throw StorageFailure(
        "ContractCapacityExceeded",
        "bounded storage request capacity is full",
        true
      )
    val future = new FutureTask[A](call)
    try
      executor.execute(new Runnable {
        override def run(): Unit =
          try future.run()
          finally permits.release()
      })
    catch {
      case _: RejectedExecutionException =>
        permits.release()
        throw StorageFailure(
          "ContractCapacityExceeded",
          "bounded storage request capacity is full",
          true
        )
    }
    future
  }
}

/** Dependency-free request, byte, deadline and hard-wait guard shared by local contract tests and
  * the separately enabled AWS integration profile. It contains no clients or credential lookup.
  */
final class StorageCallGuard(
    maxRequests: Int,
    maxBytes: Long,
    deadlineEpochMillis: Long,
    perCallTimeoutMillis: Long,
    clock: () => Long
) extends AutoCloseable {
  require(maxRequests > 0 && maxBytes > 0 && deadlineEpochMillis > 0 && perCallTimeoutMillis > 0)
  private var requests = 0
  private var bytes = 0L
  private var closed = false
  def requestCount: Int = synchronized(requests)
  def byteCount: Long = synchronized(bytes)
  def remainingBytes: Long = synchronized(maxBytes - bytes)
  def isClosed: Boolean = synchronized(closed)
  private def active: Boolean = synchronized(!closed) && clock() < deadlineEpochMillis
  def addBytes(count: Long): Unit = synchronized {
    require(!closed, "storage call guard is closed")
    require(count >= 0 && count <= maxBytes - bytes, "storage contract byte budget exceeded")
    require(clock() < deadlineEpochMillis, "storage contract overall deadline exceeded")
    bytes += count
  }
  def request[A](operation: StorageCallPermit => A): A = {
    synchronized {
      require(!closed, "storage call guard is closed")
      require(clock() < deadlineEpochMillis, "storage contract overall deadline exceeded")
      require(requests < maxRequests, "storage contract request budget exceeded")
      requests += 1
    }
    val permit = new StorageCallPermit(() => active)
    val future = StorageCallGuardPool.submit(new Callable[A] {
      def call(): A = {
        permit.checkActive()
        operation(permit)
      }
    })
    val remaining = deadlineEpochMillis - clock()
    val waitMillis = math.min(perCallTimeoutMillis, remaining)
    try future.get(waitMillis, TimeUnit.MILLISECONDS)
    catch {
      case _: TimeoutException =>
        synchronized { closed = true }
        future.cancel(true)
        throw StorageFailure(
          "ContractTimeout",
          "bounded storage operation timed out; a dispatched remote effect has uncertain outcome and cannot be rolled back",
          true,
          outcomeUncertain = true
        )
      case e: ExecutionException =>
        e.getCause match {
          case runtime: RuntimeException => throw runtime
          case cause                     =>
            throw StorageFailure(
              "ContractOperationFailure",
              Option(cause.getMessage).getOrElse(cause.toString),
              false
            )
        }
      case e: InterruptedException =>
        synchronized { closed = true }
        future.cancel(true)
        Thread.currentThread().interrupt()
        throw StorageFailure(
          "ContractInterrupted",
          "bounded storage operation was interrupted",
          true,
          outcomeUncertain = true
        )
    }
  }
  def close(): Unit = synchronized {
    closed = true
  }
}
