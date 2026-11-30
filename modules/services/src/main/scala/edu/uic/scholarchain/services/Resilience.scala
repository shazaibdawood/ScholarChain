package edu.uic.scholarchain.services

import java.time.{Clock, Instant}
import java.util.concurrent.{
  ArrayBlockingQueue,
  CancellationException,
  Callable,
  ExecutionException,
  Future,
  RejectedExecutionException,
  ThreadFactory,
  ThreadPoolExecutor,
  TimeUnit,
  TimeoutException
}
import java.util.concurrent.atomic.AtomicLong

/** Fixed-size worker pool with an explicit queue ceiling and fail-fast admission. */
final class BoundedWorkExecutor(
    threads: Int,
    queueCapacity: Int,
    threadPrefix: String = "scholarchain-service",
    clock: Clock = Clock.systemUTC()
) extends AutoCloseable {
  require(threads > 0 && queueCapacity > 0)
  private val ids = new AtomicLong(0L)
  private val factory = new ThreadFactory {
    def newThread(task: Runnable): Thread = {
      val thread = new Thread(task, s"$threadPrefix-${ids.incrementAndGet()}")
      thread.setDaemon(true)
      thread
    }
  }
  private val pool = new ThreadPoolExecutor(
    threads,
    threads,
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](queueCapacity),
    factory,
    new ThreadPoolExecutor.AbortPolicy()
  )

  def submit[A](deadline: Instant, clock: Clock = Clock.systemUTC())(
      operation: => A
  ): Either[ApiError, Future[A]] = {
    if (!clock.instant().isBefore(deadline))
      Left(ApiError(504, "DEADLINE_EXCEEDED", "Request deadline has expired.", retryable = true))
    else
      try
        Right(pool.submit(new Callable[A] {
          def call(): A = {
            if (!clock.instant().isBefore(deadline))
              throw new java.util.concurrent.TimeoutException("deadline")
            operation
          }
        }))
      catch {
        case _: RejectedExecutionException =>
          Left(
            ApiError(429, "CAPACITY_EXCEEDED", "Service work capacity is full.", retryable = true)
          )
      }
  }

  def await[A](
      future: Future[A],
      deadline: Instant,
      clock: Clock = Clock.systemUTC()
  ): Either[ApiError, A] = {
    val millis = java.time.Duration.between(clock.instant(), deadline).toMillis
    if (millis <= 0L) {
      future.cancel(true)
      Left(ApiError(504, "DEADLINE_EXCEEDED", "Request deadline has expired.", retryable = true))
    } else
      try Right(future.get(millis, TimeUnit.MILLISECONDS))
      catch {
        case _: TimeoutException =>
          future.cancel(true)
          Left(
            ApiError(504, "DEADLINE_EXCEEDED", "Request deadline has expired.", retryable = true)
          )
        case _: CancellationException =>
          Left(
            ApiError(504, "DEADLINE_EXCEEDED", "Request deadline has expired.", retryable = true)
          )
        case _: InterruptedException =>
          future.cancel(true)
          Thread.currentThread().interrupt()
          Left(ApiError(503, "REQUEST_INTERRUPTED", "Request was interrupted.", retryable = true))
        case error: ExecutionException if error.getCause.isInstanceOf[TimeoutException] =>
          future.cancel(true)
          Left(
            ApiError(504, "DEADLINE_EXCEEDED", "Request deadline has expired.", retryable = true)
          )
        case _: ExecutionException =>
          Left(ApiError(502, "WORKFLOW_FAILED", "The query workflow failed.", retryable = true))
      }
  }

  def queueDepth: Int = pool.getQueue.size()
  def activeWorkers: Int = pool.getActiveCount
  def hasCapacity: Boolean =
    !pool.isShutdown && !pool.isTerminating && !pool.isTerminated &&
      (pool.getActiveCount < pool.getMaximumPoolSize || pool.getQueue.remainingCapacity() > 0)
  def close(deadline: Instant): Boolean = {
    pool.shutdownNow()
    val remaining = java.time.Duration.between(clock.instant(), deadline).toNanos
    try remaining > 0L && pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)
    catch { case _: InterruptedException => Thread.currentThread().interrupt(); false }
  }

  def close(): Unit = { close(clock.instant().plusSeconds(2)); () }
  def isTerminated: Boolean = pool.isTerminated
}

/** Small independent pool for graph/audit reads. Timed-out calls retain their worker until their
  * underlying operation actually exits; a late return cannot change the request result.
  */
final class ServiceDependencyGuard(
    threads: Int = 4,
    queueCapacity: Int = 16,
    failureThreshold: Int = 3,
    openForMillis: Long = 5000L,
    clock: Clock = Clock.systemUTC()
) extends AutoCloseable {
  require(threads > 0 && queueCapacity > 0)
  private val ids = new AtomicLong(0L)
  private val pool = new ThreadPoolExecutor(
    threads,
    threads,
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](queueCapacity),
    new ThreadFactory {
      def newThread(task: Runnable): Thread = {
        val thread = new Thread(task, s"scholarchain-dependency-${ids.incrementAndGet()}")
        thread.setDaemon(true); thread
      }
    },
    new ThreadPoolExecutor.AbortPolicy()
  )
  private val breakers = Map(
    "graph" -> new CircuitBreaker(failureThreshold, openForMillis, clock),
    "audit" -> new CircuitBreaker(failureThreshold, openForMillis, clock),
    "state" -> new CircuitBreaker(failureThreshold, openForMillis, clock)
  )
  private val attempts = Map.from(breakers.keys.map(_ -> new AtomicLong(0L)))
  private val retries = Map.from(breakers.keys.map(_ -> new AtomicLong(0L)))
  private val failures = Map.from(breakers.keys.map(_ -> new AtomicLong(0L)))

  def call[A](
      name: String,
      deadline: Instant,
      maxAttempts: Int = 1,
      isFailure: A => Boolean = (_: A) => false,
      retryable: A => Boolean = (_: A) => false
  )(operation: => A): Either[ApiError, A] = {
    require(maxAttempts >= 1 && maxAttempts <= 2, "service dependency retries are capped at one")
    val breaker = breakers.get(name) match {
      case Some(value) => value
      case None        =>
        return Left(ApiError(503, "DEPENDENCY_UNAVAILABLE", "Dependency is not configured."))
    }
    var attempt = 0
    while (attempt < maxAttempts) {
      val permit = breaker.allow() match {
        case Some(value) => value
        case None        =>
          return Left(
            ApiError(
              503,
              "DEPENDENCY_CIRCUIT_OPEN",
              "Dependency is temporarily unavailable.",
              retryable = true
            )
          )
      }
      attempts(name).incrementAndGet()
      if (attempt > 0) retries(name).incrementAndGet()
      val remaining = java.time.Duration.between(clock.instant(), deadline).toNanos
      if (remaining <= 0L) {
        breaker.failure(permit)
        failures(name).incrementAndGet()
        return Left(
          ApiError(504, "DEPENDENCY_DEADLINE", "Dependency deadline expired.", retryable = true)
        )
      }
      val future = try
        pool.submit(new Callable[A] {
          def call(): A = {
            if (!clock.instant().isBefore(deadline)) throw new TimeoutException("deadline")
            operation
          }
        })
      catch {
        case _: RejectedExecutionException =>
          breaker.failure(permit)
          failures(name).incrementAndGet()
          return Left(
            ApiError(503, "DEPENDENCY_CAPACITY", "Dependency capacity is full.", retryable = true)
          )
      }
      try {
        val value = future.get(remaining, TimeUnit.NANOSECONDS)
        if (isFailure(value)) { breaker.failure(permit); failures(name).incrementAndGet() }
        else breaker.success(permit)
        if (attempt + 1 >= maxAttempts || !retryable(value) || !clock.instant().isBefore(deadline))
          return Right(value)
      } catch {
        case _: TimeoutException =>
          future.cancel(true)
          breaker.failure(permit)
          failures(name).incrementAndGet()
          return Left(
            ApiError(504, "DEPENDENCY_DEADLINE", "Dependency deadline expired.", retryable = true)
          )
        case _: InterruptedException =>
          future.cancel(true)
          Thread.currentThread().interrupt()
          breaker.failure(permit)
          failures(name).incrementAndGet()
          return Left(
            ApiError(
              503,
              "DEPENDENCY_INTERRUPTED",
              "Dependency call was interrupted.",
              retryable = true
            )
          )
        case _: ExecutionException =>
          breaker.failure(permit)
          failures(name).incrementAndGet()
          return Left(
            ApiError(502, "DEPENDENCY_FAILED", "Dependency call failed.", retryable = true)
          )
      }
      attempt += 1
    }
    Left(ApiError(502, "DEPENDENCY_FAILED", "Dependency call failed.", retryable = true))
  }

  def snapshot: Map[String, (Long, Long, Long, Boolean)] = breakers.keys.map { name =>
    name -> (attempts(name).get(), retries(name).get(), failures(name).get(), breakers(name).isOpen)
  }.toMap

  def close(deadline: Instant): Boolean = {
    pool.shutdownNow()
    val remaining = java.time.Duration.between(clock.instant(), deadline).toNanos
    try remaining > 0L && pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)
    catch { case _: InterruptedException => Thread.currentThread().interrupt(); false }
  }
  def close(): Unit = { close(clock.instant().plusSeconds(2)); () }
  def isTerminated: Boolean = pool.isTerminated
}

/** Bounded per-instance breaker with one half-open probe. */
final class CircuitBreaker(
    failureThreshold: Int,
    openForMillis: Long,
    clock: Clock = Clock.systemUTC()
) {
  require(failureThreshold >= 1 && failureThreshold <= 100 && openForMillis >= 1)
  final case class Permit private[services] (generation: Long)
  private enum State { case Closed, Open, HalfOpen }
  private var state = State.Closed
  private var consecutiveFailures = 0
  private var openedAt = Instant.MIN
  private var generation = 0L
  private var probeInFlight = false

  def allow(): Option[Permit] = synchronized {
    state match {
      case State.Closed => Some(Permit(generation))
      case State.Open
          if java.time.Duration.between(openedAt, clock.instant()).toMillis >= openForMillis =>
        state = State.HalfOpen
        generation += 1
        probeInFlight = true
        Some(Permit(generation))
      case State.Open                       => None
      case State.HalfOpen if !probeInFlight =>
        probeInFlight = true
        Some(Permit(generation))
      case State.HalfOpen => None
    }
  }

  def success(permit: Permit): Unit = synchronized {
    if (permit.generation == generation) {
      state = State.Closed
      consecutiveFailures = 0
      probeInFlight = false
    }
  }

  def failure(permit: Permit): Unit = synchronized {
    if (permit.generation == generation) {
      state match {
        case State.HalfOpen => open()
        case State.Open     => ()
        case State.Closed   =>
          consecutiveFailures += 1
          if (consecutiveFailures >= failureThreshold) open()
      }
    }
  }

  def isOpen: Boolean = synchronized(state == State.Open)

  private def open(): Unit = {
    state = State.Open
    openedAt = clock.instant()
    generation += 1
    probeInFlight = false
  }
}

/** Fixed label vocabulary prevents caller, query, or evidence IDs from becoming metric labels. */
final class ServiceMetrics {
  private val requests = new AtomicLong(0L)
  private val rejected = new AtomicLong(0L)
  private val noResponse = new AtomicLong(0L)
  private val timedOut = new AtomicLong(0L)
  private val auditFailures = new AtomicLong(0L)
  private val queueDepth = new AtomicLong(0L)
  private val status2xx = new AtomicLong(0L)
  private val status4xx = new AtomicLong(0L)
  private val status5xx = new AtomicLong(0L)
  private val statusCodes = Array.fill(600)(new AtomicLong(0L))
  private val latencyBuckets = Array.fill(7)(new AtomicLong(0L))
  private val verified = new AtomicLong(0L)
  private val abstained = new AtomicLong(0L)
  private val uncertain = new AtomicLong(0L)
  private val clarification = new AtomicLong(0L)
  private val evidenceBytes = new AtomicLong(0L)
  private val activeWorkers = new AtomicLong(0L)

  def request(): Unit = { requests.incrementAndGet(); () }
  def reject(): Unit = { rejected.incrementAndGet(); () }
  def timeout(): Unit = { timedOut.incrementAndGet(); () }
  def auditFailure(): Unit = { auditFailures.incrementAndGet(); () }
  def setQueueDepth(value: Int): Unit = { queueDepth.set(math.max(0, value).toLong); () }
  def setActiveWorkers(value: Int): Unit = { activeWorkers.set(math.max(0, value).toLong); () }
  def record(status: Int, latencyMillis: Long): Unit = {
    if (status >= 100 && status < statusCodes.length) statusCodes(status).incrementAndGet()
    if (status >= 200 && status < 300) status2xx.incrementAndGet()
    else if (status >= 400 && status < 500) status4xx.incrementAndGet()
    else if (status >= 500) status5xx.incrementAndGet()
    recordLatency(latencyMillis)
    ()
  }
  def recordNoResponse(latencyMillis: Long): Unit = {
    noResponse.incrementAndGet()
    recordLatency(latencyMillis)
    ()
  }
  def disposition(
      disposition: edu.uic.scholarchain.core.AnswerDisposition,
      isUncertain: Boolean
  ): Unit = {
    if (isUncertain) uncertain.incrementAndGet()
    else
      disposition match {
        case edu.uic.scholarchain.core.AnswerDisposition.Answered  => verified.incrementAndGet()
        case edu.uic.scholarchain.core.AnswerDisposition.Abstained => abstained.incrementAndGet()
        case edu.uic.scholarchain.core.AnswerDisposition.ClarificationRequired =>
          clarification.incrementAndGet()
      }
    ()
  }

  def addEvidenceBytes(value: Long): Unit = { if (value > 0L) evidenceBytes.addAndGet(value); () }

  private def recordLatency(latencyMillis: Long): Unit = {
    val bounds = Vector(10L, 50L, 100L, 500L, 1000L, 5000L)
    val first = bounds.indexWhere(latencyMillis <= _) match { case -1 => 6; case n => n }
    (first to 6).foreach(index => latencyBuckets(index).incrementAndGet())
  }

  def renderPrometheus(
      dependencies: Map[String, (Long, Long, Long, Boolean)] = Map.empty
  ): String = {
    val codeLines = (100 until statusCodes.length)
      .filter(statusCodes(_).get() > 0L)
      .map(code => s"scholarchain_api_status_total{code=\"$code\"} ${statusCodes(code).get()}")
      .mkString("\n")
    val dependencyLines = dependencies.toVector
      .sortBy(_._1)
      .map { case (name, (count, retry, errors, open)) =>
        s"""scholarchain_dependency_attempts_total{dependency="$name"} $count
         |scholarchain_dependency_retries_total{dependency="$name"} $retry
         |scholarchain_dependency_errors_total{dependency="$name"} $errors
         |scholarchain_dependency_breaker_open{dependency="$name"} ${
            if (open) 1 else 0
          }""".stripMargin
      }
      .mkString("\n")
    s"""# TYPE scholarchain_api_requests_total counter
       |scholarchain_api_requests_total ${requests.get()}
       |# TYPE scholarchain_api_rejected_total counter
       |scholarchain_api_rejected_total ${rejected.get()}
       |# TYPE scholarchain_api_no_response_total counter
       |scholarchain_api_no_response_total ${noResponse.get()}
       |# TYPE scholarchain_api_timeouts_total counter
       |scholarchain_api_timeouts_total ${timedOut.get()}
       |# TYPE scholarchain_audit_failures_total counter
       |scholarchain_audit_failures_total ${auditFailures.get()}
       |# TYPE scholarchain_api_queue_depth gauge
       |scholarchain_api_queue_depth ${queueDepth.get()}
       |# TYPE scholarchain_api_active_workers gauge
       |scholarchain_api_active_workers ${activeWorkers.get()}
       |# TYPE scholarchain_api_status_total counter
       |$codeLines
       |# TYPE scholarchain_api_responses_total counter
       |scholarchain_api_responses_total{class="2xx"} ${status2xx.get()}
       |scholarchain_api_responses_total{class="4xx"} ${status4xx.get()}
       |scholarchain_api_responses_total{class="5xx"} ${status5xx.get()}
       |# TYPE scholarchain_api_latency_milliseconds_bucket counter
       |scholarchain_api_latency_milliseconds_bucket{le="10"} ${latencyBuckets(0).get()}
       |scholarchain_api_latency_milliseconds_bucket{le="50"} ${latencyBuckets(1).get()}
       |scholarchain_api_latency_milliseconds_bucket{le="100"} ${latencyBuckets(2).get()}
       |scholarchain_api_latency_milliseconds_bucket{le="500"} ${latencyBuckets(3).get()}
       |scholarchain_api_latency_milliseconds_bucket{le="1000"} ${latencyBuckets(4).get()}
       |scholarchain_api_latency_milliseconds_bucket{le="5000"} ${latencyBuckets(5).get()}
       |scholarchain_api_latency_milliseconds_bucket{le="+Inf"} ${latencyBuckets(6).get()}
       |# TYPE scholarchain_answers_total counter
       |scholarchain_answers_total{disposition="answered"} ${verified.get()}
       |scholarchain_answers_total{disposition="abstained"} ${abstained.get()}
       |scholarchain_answers_total{disposition="clarification_required"} ${clarification.get()}
       |scholarchain_answers_total{disposition="uncertain"} ${uncertain.get()}
       |# TYPE scholarchain_evidence_bytes_total counter
       |scholarchain_evidence_bytes_total ${evidenceBytes.get()}
       |$dependencyLines
       |""".stripMargin
  }
}
