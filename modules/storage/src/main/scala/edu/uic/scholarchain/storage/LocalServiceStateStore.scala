package edu.uic.scholarchain.storage

import java.nio.ByteBuffer
import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path, StandardOpenOption}
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{Semaphore, TimeUnit}
import scala.jdk.CollectionConverters.*
import ujson.*

enum StoredJobState {
  case Queued, Running, Succeeded, Failed, Uncertain
}

final case class StoredCompletion(result: Value, evidence: Map[String, Value]) {
  require(evidence.keys.forall(_.nonEmpty))
}
final case class ServiceReservation(
    callerId: String,
    operation: String,
    requestDigest: String,
    queryId: String,
    jobId: String,
    state: StoredJobState,
    createdAt: Instant,
    updatedAt: Instant,
    expiresAt: Instant,
    completion: Option[StoredCompletion],
    deadlineAt: Option[Instant] = None,
    stage: Option[String] = None,
    errorCode: Option[String] = None
)
enum ReserveResult {
  case Created(value: ServiceReservation)
  case Replay(value: ServiceReservation)
  case Conflict
  case Capacity
  case Failed
}
enum TransitionResult {
  case Updated(value: ServiceReservation)
  case Conflict
  case Missing
  case Capacity
  case Failed
}

/** Durable state boundary for local service composition. Idempotency reservations are retained
  * until the store is explicitly retired; expiry is metadata and never permits unsafe key reuse.
  */
trait ServiceStatePort {
  def reserve(
      callerId: String,
      operation: String,
      idempotencyKey: String,
      requestDigest: String,
      proposedQueryId: String,
      proposedJobId: String,
      now: Instant,
      expiresAt: Instant,
      deadlineAt: Option[Instant] = None
  ): ReserveResult
  def transition(
      callerId: String,
      jobId: String,
      expected: StoredJobState,
      next: StoredJobState,
      updatedAt: Instant,
      completion: Option[StoredCompletion] = None,
      stage: Option[String] = None,
      errorCode: Option[String] = None
  ): TransitionResult
  def getJob(callerId: String, jobId: String): Either[StorageFailure, Option[ServiceReservation]]
  def getQuery(
      callerId: String,
      queryId: String
  ): Either[StorageFailure, Option[ServiceReservation]]
  def readEvidence(callerId: String, evidenceId: String): Either[StorageFailure, Option[Value]]
}

private object LocalServiceStateJvmGate {
  val semaphore = new Semaphore(1, true)
}

/** Append-only bounded journal. A committed event is published by no-replace hard link only after
  * complete write and fsync. The stable lock coordinates independent instances and processes;
  * cooperating instances must use the same count and byte limits to preserve admission credits.
  */
final class LocalServiceStateStore(
    directory: Path,
    maxEvents: Int = 10000,
    maxBytes: Long = 64L * 1024 * 1024,
    maxEventBytes: Int = 1024 * 1024,
    lockTimeoutMillis: Long = 5000L
) extends ServiceStatePort {
  require(maxEvents > 0 && maxBytes > 0 && maxEventBytes > 0)
  require(lockTimeoutMillis > 0 && lockTimeoutMillis <= 5000L)

  private val lockName = ".service-state.lock"
  private def root: Path = {
    Files.createDirectories(directory)
    val real = directory.toRealPath()
    require(Files.isDirectory(real, LinkOption.NOFOLLOW_LINKS))
    real
  }
  private def withLock[A](f: Path => A): A = {
    val dir = root
    val lockPath = dir.resolve(lockName)
    require(!Files.isSymbolicLink(lockPath))
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(lockTimeoutMillis)
    var held = false
    var channel: FileChannel = null
    var lock: FileLock = null
    try {
      held = LocalServiceStateJvmGate.semaphore.tryAcquire(
        math.max(0L, deadline - System.nanoTime()),
        TimeUnit.NANOSECONDS
      )
      if (!held) throw new IllegalStateException("state lock timeout")
      channel = FileChannel.open(
        lockPath,
        StandardOpenOption.CREATE,
        StandardOpenOption.WRITE,
        LinkOption.NOFOLLOW_LINKS
      )
      while (lock == null && System.nanoTime() < deadline) {
        try lock = channel.tryLock()
        catch { case _: OverlappingFileLockException => () }
        if (lock == null) Thread.sleep(5L)
      }
      if (lock == null) throw new IllegalStateException("state lock timeout")
      f(dir)
    } finally {
      try { if (lock != null) lock.release() }
      finally {
        try { if (channel != null) channel.close() }
        finally { if (held) LocalServiceStateJvmGate.semaphore.release() }
      }
    }
  }

  private def events(dir: Path): Vector[Value] = {
    val stream = Files.newDirectoryStream(dir, "*.json")
    try {
      val iterator = stream.iterator().asScala
      val builder = Vector.newBuilder[Path]
      var count = 0
      while (iterator.hasNext && count <= maxEvents) { builder += iterator.next(); count += 1 }
      val paths = builder.result().sortBy(_.getFileName.toString)
      require(paths.size <= maxEvents, "state event cap exceeded")
      var total = 0L
      paths.map { path =>
        require(
          path.getParent == dir && !Files.isSymbolicLink(path) &&
            Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS),
          "invalid state journal entry"
        )
        val size = Files.size(path)
        require(size <= maxEventBytes, "state event too large")
        total = Math.addExact(total, size)
        require(total <= maxBytes, "state journal byte cap exceeded")
        val bytes = Files.readAllBytes(path)
        require(bytes.length == size.toInt)
        ujson.read(new String(bytes, StandardCharsets.UTF_8))
      }
    } finally stream.close()
  }

  /** Read-only bounded readiness snapshot. Read readiness remains true at capacity when the
    * committed journal is valid; write readiness requires room for reserve, start and completion.
    */
  def readiness(forWrites: Boolean): Either[StorageFailure, Boolean] =
    try {
      require(
        Files.exists(directory, LinkOption.NOFOLLOW_LINKS) &&
          !Files.isSymbolicLink(directory),
        "service-state directory is unavailable"
      )
      val dir = directory.toRealPath()
      require(
        Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS),
        "service-state path is not a directory"
      )
      val committed = events(dir)
      if !forWrites then Right(true)
      else {
        val bytes = committed
          .map(v => CanonicalJson.render(v).getBytes(StandardCharsets.UTF_8).length.toLong)
          .sum
        val outstanding = latest(committed).map { case (_, r) =>
          r.state match {
            case StoredJobState.Queued  => 2L
            case StoredJobState.Running => 1L
            case _                      => 0L
          }
        }.sum
        val requiredEvents = Math.addExact(outstanding, 3L)
        val requiredBytes = Math.multiplyExact(requiredEvents, maxEventBytes.toLong)
        Right(
          committed.size.toLong + requiredEvents <= maxEvents &&
            bytes <= maxBytes - requiredBytes
        )
      }
    } catch {
      case _: Exception =>
        Left(
          StorageFailure(
            "LocalServiceStateUnavailable",
            "durable service state is unavailable",
            true
          )
        )
    }

  private def stateName(state: StoredJobState): String =
    state.toString.toUpperCase(java.util.Locale.ROOT)
  private def decodeState(s: String): StoredJobState = s match {
    case "QUEUED"    => StoredJobState.Queued
    case "RUNNING"   => StoredJobState.Running
    case "SUCCEEDED" => StoredJobState.Succeeded
    case "FAILED"    => StoredJobState.Failed
    case "UNCERTAIN" => StoredJobState.Uncertain
    case _           => throw new IllegalArgumentException("unknown service job state")
  }
  private def decodeCompletion(v: Value): Option[StoredCompletion] = v match {
    case Null => None
    case x    => Some(StoredCompletion(x("result"), x("evidence").obj.toMap))
  }
  private def reservation(v: Value): ServiceReservation = ServiceReservation(
    v("caller").str,
    v("operation").str,
    v("digest").str,
    v("queryId").str,
    v("jobId").str,
    decodeState(v("state").str),
    Instant.parse(v("createdAt").str),
    Instant.parse(v("updatedAt").str),
    Instant.parse(v("expiresAt").str),
    decodeCompletion(v("completion")),
    v.obj.get("deadlineAt").filter(_ != Null).map(x => Instant.parse(x.str)),
    v.obj.get("stage").filter(_ != Null).map(_.str),
    v.obj.get("errorCode").filter(_ != Null).map(_.str)
  )
  private def latest(all: Vector[Value]): Vector[(String, ServiceReservation)] = {
    val map = scala.collection.mutable.LinkedHashMap.empty[String, ServiceReservation]
    all.foreach { event =>
      val key = event("key").str
      map.update(key, reservation(event("record")))
    }
    map.toVector
  }
  private def eventKey(caller: String, operation: String, idempotencyKey: String): String =
    Hashing.sha256(s"$caller\u0000$operation\u0000$idempotencyKey")
  private def validId(s: String): Boolean = s.nonEmpty && s.length <= 256 && !s.exists(_.isControl)
  private def recordJson(r: ServiceReservation): Value = Obj(
    "caller" -> Str(r.callerId),
    "operation" -> Str(r.operation),
    "digest" -> Str(r.requestDigest),
    "queryId" -> Str(r.queryId),
    "jobId" -> Str(r.jobId),
    "state" -> Str(stateName(r.state)),
    "createdAt" -> Str(r.createdAt.toString),
    "updatedAt" -> Str(r.updatedAt.toString),
    "expiresAt" -> Str(r.expiresAt.toString),
    "completion" -> r.completion
      .map(c => Obj("result" -> c.result, "evidence" -> Obj.from(c.evidence)))
      .getOrElse(Null),
    "deadlineAt" -> r.deadlineAt.map(d => Str(d.toString)).getOrElse(Null),
    "stage" -> r.stage.map(Str(_)).getOrElse(Null),
    "errorCode" -> r.errorCode.map(Str(_)).getOrElse(Null)
  )
  private def append(dir: Path, key: String, record: ServiceReservation): Boolean = {
    val bytes = CanonicalJson
      .render(Obj("key" -> Str(key), "record" -> recordJson(record)))
      .getBytes(StandardCharsets.UTF_8)
    require(bytes.nonEmpty && bytes.length <= maxEventBytes)
    val current = events(dir)
    val currentLatest = latest(current)
    val nextLatest = currentLatest.filterNot(_._1 == key) :+ (key -> record)
    val outstanding = nextLatest.map { case (_, r) =>
      r.state match {
        case StoredJobState.Queued  => 2L
        case StoredJobState.Running => 1L
        case _                      => 0L
      }
    }.sum
    val total =
      current.map(v => CanonicalJson.render(v).getBytes(StandardCharsets.UTF_8).length.toLong).sum
    val reservedBytes = Math.multiplyExact(outstanding, maxEventBytes.toLong)
    if (
      current.size.toLong + 1L + outstanding > maxEvents.toLong ||
      Math.addExact(total, Math.addExact(bytes.length.toLong, reservedBytes)) > maxBytes
    )
      return false
    val id =
      String.format(java.util.Locale.ROOT, "%08d-%s", Int.box(current.size), UUID.randomUUID())
    val temp = Files.createTempFile(dir, ".service-state-", ".tmp")
    try {
      val ch =
        FileChannel.open(temp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)
      try { val b = ByteBuffer.wrap(bytes); while (b.hasRemaining) ch.write(b); ch.force(true) }
      finally ch.close()
      val target = dir.resolve(id + ".json")
      Files.createLink(target, temp)
      require(
        !Files.isSymbolicLink(target) && Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)
      )
      require(
        Files.size(target) == bytes.length && Files.readAllBytes(target).sameElements(bytes),
        "published service state did not pass exact readback"
      )
      true
    } finally Files.deleteIfExists(temp)
  }

  private def hasEvidenceConflict(dir: Path, completion: StoredCompletion): Boolean = {
    val prior = latest(events(dir))
      .map(_._2)
      .filter(_.state == StoredJobState.Succeeded)
      .flatMap(_.completion.toVector.flatMap(_.evidence))
      .groupMap(_._1)(_._2)
    completion.evidence.exists { case (id, value) =>
      prior
        .getOrElse(id, Vector.empty)
        .exists(existing => CanonicalJson.render(existing) != CanonicalJson.render(value))
    }
  }

  def reserve(
      callerId: String,
      operation: String,
      idempotencyKey: String,
      requestDigest: String,
      proposedQueryId: String,
      proposedJobId: String,
      now: Instant,
      expiresAt: Instant,
      deadlineAt: Option[Instant] = None
  ): ReserveResult = try
    withLock { dir =>
      require(
        Vector(callerId, operation, idempotencyKey, proposedQueryId, proposedJobId).forall(validId)
      )
      require(requestDigest.matches("[0-9a-f]{64}") && !expiresAt.isBefore(now))
      require(deadlineAt.forall(d => !d.isBefore(now)))
      val key = eventKey(callerId, operation, idempotencyKey)
      val previous = latest(events(dir))
      val existing = previous.toMap.get(key)
      existing match {
        case Some(r) if r.requestDigest == requestDigest => ReserveResult.Replay(r)
        case Some(_)                                     => ReserveResult.Conflict
        case None                                        =>
          if previous.exists { case (_, r) =>
              r.queryId == proposedQueryId || r.jobId == proposedJobId
            }
          then ReserveResult.Conflict
          else {
            val r = ServiceReservation(
              callerId,
              operation,
              requestDigest,
              proposedQueryId,
              proposedJobId,
              StoredJobState.Queued,
              now,
              now,
              expiresAt,
              None,
              deadlineAt
            )
            if append(dir, key, r) then ReserveResult.Created(r) else ReserveResult.Capacity
          }
      }
    }
  catch {
    case _: InterruptedException => Thread.currentThread().interrupt(); ReserveResult.Failed
    case _: Exception            => ReserveResult.Failed
  }

  def transition(
      callerId: String,
      jobId: String,
      expected: StoredJobState,
      next: StoredJobState,
      updatedAt: Instant,
      completion: Option[StoredCompletion] = None,
      stage: Option[String] = None,
      errorCode: Option[String] = None
  ): TransitionResult = try
    withLock { dir =>
      val allowed = (expected, next) match {
        case (
              StoredJobState.Queued,
              StoredJobState.Running | StoredJobState.Failed | StoredJobState.Uncertain
            ) =>
          true
        case (
              StoredJobState.Running,
              StoredJobState.Succeeded | StoredJobState.Failed | StoredJobState.Uncertain
            ) =>
          true
        case _ => false
      }
      if !allowed then TransitionResult.Conflict
      else {
        require((next == StoredJobState.Succeeded) == completion.nonEmpty)
        require(stage.forall(_.matches("[A-Za-z0-9_.-]{1,128}")))
        require(errorCode.forall(_.matches("[A-Za-z0-9_.-]{1,128}")))
        latest(events(dir)).find { case (_, r) =>
          r.callerId == callerId && r.jobId == jobId
        } match {
          case None                                            => TransitionResult.Missing
          case Some((key, r)) if r.state != expected           => TransitionResult.Conflict
          case Some((_, r)) if updatedAt.isBefore(r.updatedAt) => TransitionResult.Conflict
          case Some((key, r))                                  =>
            val updated = r.copy(
              state = next,
              updatedAt = updatedAt,
              completion = completion,
              stage = stage.orElse(r.stage),
              errorCode = errorCode
            )
            if next == StoredJobState.Succeeded && hasEvidenceConflict(dir, updated.completion.get)
            then TransitionResult.Conflict
            else if append(dir, key, updated) then TransitionResult.Updated(updated)
            else TransitionResult.Capacity
        }
      }
    }
  catch {
    case _: InterruptedException => Thread.currentThread().interrupt(); TransitionResult.Failed
    case _: Exception            => TransitionResult.Failed
  }

  private def find(
      callerId: String
  )(select: ServiceReservation => Boolean): Either[StorageFailure, Option[ServiceReservation]] =
    try
      Right(
        withLock(dir =>
          latest(events(dir))
            .map(_._2)
            .find(r => r.callerId == callerId && select(r))
        )
      )
    catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        Left(
          StorageFailure("LocalServiceStateReadFailed", "durable service state read failed", true)
        )
      case _: Exception =>
        Left(
          StorageFailure("LocalServiceStateReadFailed", "durable service state read failed", true)
        )
    }
  def getJob(callerId: String, jobId: String): Either[StorageFailure, Option[ServiceReservation]] =
    find(callerId)(_.jobId == jobId)
  def getQuery(
      callerId: String,
      queryId: String
  ): Either[StorageFailure, Option[ServiceReservation]] =
    find(callerId)(_.queryId == queryId)
  def readEvidence(callerId: String, evidenceId: String): Either[StorageFailure, Option[Value]] =
    try {
      val matches = withLock { dir =>
        latest(events(dir))
          .map(_._2)
          .filter(r => r.callerId == callerId && r.state == StoredJobState.Succeeded)
          .flatMap(_.completion.flatMap(_.evidence.get(evidenceId)))
          .distinct
      }
      if matches.size > 1 then
        Left(
          StorageFailure("ConflictingEvidence", "evidence identity has conflicting payloads", false)
        )
      else Right(matches.headOption)
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        Left(
          StorageFailure("LocalServiceStateReadFailed", "durable service state read failed", true)
        )
      case _: Exception =>
        Left(
          StorageFailure("LocalServiceStateReadFailed", "durable service state read failed", true)
        )
    }
}
