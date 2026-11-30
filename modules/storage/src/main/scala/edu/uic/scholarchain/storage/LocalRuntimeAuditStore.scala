package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.RuntimeAuditRecord
import java.nio.ByteBuffer
import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path, StandardOpenOption}
import java.util.concurrent.{Semaphore, TimeUnit}
import upickle.default.{read => decode, write}

private[storage] trait RuntimeAuditPublisher {
  def publish(completeTemporaryFile: Path, immutableTarget: Path): Unit
}

private[storage] object AtomicLinkRuntimeAuditPublisher extends RuntimeAuditPublisher {
  def publish(completeTemporaryFile: Path, immutableTarget: Path): Unit =
    Files.createLink(immutableTarget, completeTemporaryFile)
}

private object RuntimeAuditJvmCapacityGate {
  val semaphore = new Semaphore(1, true)
}

/** Durable local audit adapter. It deliberately does not represent DynamoDB persistence. */
final class LocalRuntimeAuditStore(
    directory: Path,
    maxRecordBytes: Int = 1024 * 1024,
    maxTotalBytes: Long = 64L * 1024 * 1024,
    maxRecords: Int = 10000,
    publisher: RuntimeAuditPublisher = AtomicLinkRuntimeAuditPublisher,
    lockTimeoutMillis: Long = 5000L
) extends RuntimeAuditPort {
  require(
    maxRecordBytes > 0 && maxTotalBytes >= maxRecordBytes && maxRecords > 0 &&
      lockTimeoutMillis > 0 && lockTimeoutMillis <= 5000L
  )

  private def ensureDirectory(): Path = {
    Files.createDirectories(directory)
    val root = directory.toRealPath()
    require(Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS), "audit path must be a directory")
    root
  }

  private def withCapacityLock[A](root: Path)(operation: => A): A = {
    val lockPath = root.resolve(".runtime-audit.lock")
    require(!Files.isSymbolicLink(lockPath), "audit lock cannot be a symbolic link")
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(lockTimeoutMillis)
    var gateAcquired = false
    var channel: FileChannel = null
    var fileLock: FileLock = null
    try {
      val gateWait = deadline - System.nanoTime()
      gateAcquired = gateWait > 0L && RuntimeAuditJvmCapacityGate.semaphore.tryAcquire(
        gateWait,
        TimeUnit.NANOSECONDS
      )
      if (!gateAcquired) throw new IllegalStateException("audit capacity lock timed out")
      channel = FileChannel.open(
        lockPath,
        StandardOpenOption.CREATE,
        StandardOpenOption.WRITE,
        LinkOption.NOFOLLOW_LINKS
      )
      while (fileLock == null && System.nanoTime() < deadline) {
        if (Thread.currentThread().isInterrupted)
          throw new IllegalStateException("audit capacity lock interrupted")
        try fileLock = channel.tryLock()
        catch { case _: OverlappingFileLockException => () }
        if (fileLock == null) Thread.sleep(10L)
      }
      if (fileLock == null) throw new IllegalStateException("audit capacity lock timed out")
      operation
    } finally {
      try {
        if (fileLock != null) fileLock.release()
      } finally {
        try {
          if (channel != null) channel.close()
        } finally {
          if (gateAcquired) RuntimeAuditJvmCapacityGate.semaphore.release()
        }
      }
    }
  }

  private final case class AuditCapacitySnapshot(
      recordsSeen: Long,
      totalBytes: Long,
      moreEntries: Boolean
  )

  /** Acquire the same coordination boundary without creating the lock file. */
  private def withReadOnlyCapacityLock[A](root: Path, deadline: Long)(operation: => A): A = {
    val lockPath = root.resolve(".runtime-audit.lock")
    var gateAcquired = false
    var channel: FileChannel = null
    var fileLock: FileLock = null
    try {
      val gateWait = deadline - System.nanoTime()
      gateAcquired = gateWait > 0L && RuntimeAuditJvmCapacityGate.semaphore.tryAcquire(
        gateWait,
        TimeUnit.NANOSECONDS
      )
      if (!gateAcquired) throw new IllegalStateException("audit capacity lock timed out")
      if (Thread.currentThread().isInterrupted)
        throw new InterruptedException("audit readiness interrupted")
      if (!Files.exists(lockPath, LinkOption.NOFOLLOW_LINKS)) operation
      else {
        require(!Files.isSymbolicLink(lockPath), "audit lock cannot be a symbolic link")
        channel = FileChannel.open(
          lockPath,
          StandardOpenOption.READ,
          StandardOpenOption.WRITE,
          LinkOption.NOFOLLOW_LINKS
        )
        while (fileLock == null && System.nanoTime() < deadline) {
          if (Thread.currentThread().isInterrupted)
            throw new IllegalStateException("audit capacity lock interrupted")
          try fileLock = channel.tryLock()
          catch { case _: OverlappingFileLockException => () }
          if (fileLock == null) Thread.sleep(10L)
        }
        if (fileLock == null) throw new IllegalStateException("audit capacity lock timed out")
        operation
      }
    } finally {
      try {
        if (fileLock != null) fileLock.release()
      } finally {
        try {
          if (channel != null) channel.close()
        } finally {
          if (gateAcquired) RuntimeAuditJvmCapacityGate.semaphore.release()
        }
      }
    }
  }

  private def capacitySnapshot(root: Path, deadline: Long): AuditCapacitySnapshot = {
    val entries = Files.newDirectoryStream(root, "*.json")
    try {
      val iterator = entries.iterator()
      var count = 0L
      var total = 0L
      while (iterator.hasNext && count <= maxRecords.toLong && System.nanoTime() < deadline) {
        if (Thread.currentThread().isInterrupted)
          throw new InterruptedException("audit capacity scan interrupted")
        val entry = iterator.next()
        require(
          entry.getFileName.toString.matches("[0-9a-f]{64}\\.json"),
          "invalid audit filename"
        )
        require(
          !Files.isSymbolicLink(entry) && Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS),
          "audit directory contains a nonregular record"
        )
        val size = Files.size(entry)
        require(size <= maxRecordBytes, "audit record exceeds local byte cap")
        total = Math.addExact(total, size)
        count += 1
      }
      require(System.nanoTime() < deadline, "audit capacity scan timed out")
      AuditCapacitySnapshot(count, total, iterator.hasNext)
    } finally entries.close()
  }

  /** Read-only bounded readiness. Write readiness reserves room for one maximum-sized record; exact
    * idempotent replay may still succeed at capacity. This method never creates a directory, lock,
    * staging file, or audit record.
    */
  def readiness(forWrites: Boolean): Either[StorageFailure, Boolean] =
    try {
      val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(lockTimeoutMillis)
      require(
        Files.exists(directory, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(directory),
        "audit directory is unavailable"
      )
      val root = directory.toRealPath()
      require(Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS) && Files.isReadable(root))
      val ready = withReadOnlyCapacityLock(root, deadline) {
        val snapshot = capacitySnapshot(root, deadline)
        if !forWrites then true
        else
          Files.isWritable(root) && !snapshot.moreEntries &&
          snapshot.recordsSeen < maxRecords &&
          snapshot.totalBytes <= maxTotalBytes - maxRecordBytes
      }
      Right(ready)
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        Left(StorageFailure("LocalAuditReadinessFailed", "audit readiness check failed", true))
      case _: Exception =>
        Left(StorageFailure("LocalAuditReadinessFailed", "audit readiness check failed", true))
    }

  private def path(id: String): Path = {
    require(id.matches("[0-9a-f]{64}"), "audit receipt ID must be SHA-256 hex")
    val root = directory.toRealPath()
    val target = root.resolve(id + ".json").normalize()
    require(target.getParent == root, "audit path escapes configured directory")
    target
  }

  def append(record: RuntimeAuditRecord): Either[StorageFailure, AuditReceipt] = {
    try {
      val bytes = write(record).getBytes(StandardCharsets.UTF_8)
      require(
        bytes.nonEmpty && bytes.length <= maxRecordBytes,
        "audit record exceeds local byte cap"
      )
      val id = Hashing.sha256(s"${record.requestId}|${record.traceId}|${record.queryId}")
      val root = ensureDirectory()
      val target = root.resolve(id + ".json").normalize()
      require(target.getParent == root, "audit path escapes configured directory")
      withCapacityLock(root) {
        if Files.exists(target, LinkOption.NOFOLLOW_LINKS) then {
          require(!Files.isSymbolicLink(target), "audit target cannot be a symbolic link")
          require(
            Files.size(target) <= maxRecordBytes,
            "existing audit record exceeds local byte cap"
          )
          val existing = Files.readAllBytes(target)
          require(existing.sameElements(bytes), "audit identity collision with different record")
        } else {
          val existingFiles = Files.newDirectoryStream(root, "*.json")
          try {
            var count = 0
            var total = 0L
            val iterator = existingFiles.iterator()
            while (iterator.hasNext && count < maxRecords && total <= maxTotalBytes) {
              val entry = iterator.next()
              require(
                entry.getFileName.toString.matches("[0-9a-f]{64}\\.json"),
                "invalid audit filename"
              )
              require(
                !Files
                  .isSymbolicLink(entry) && Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS),
                "audit directory contains a nonregular record"
              )
              count += 1
              total = Math.addExact(total, Files.size(entry))
            }
            require(count < maxRecords, "audit record count cap reached")
            require(
              total <= maxTotalBytes && bytes.length.toLong <= maxTotalBytes - total,
              "audit storage byte cap reached"
            )
          } finally existingFiles.close()
          val temporary = Files.createTempFile(root, ".audit-", ".tmp")
          try {
            val channel = FileChannel.open(
              temporary,
              StandardOpenOption.WRITE,
              StandardOpenOption.TRUNCATE_EXISTING
            )
            try {
              val buffer = ByteBuffer.wrap(bytes)
              while buffer.hasRemaining do channel.write(buffer)
              channel.force(true)
            } finally channel.close()
            try publisher.publish(temporary, target)
            catch {
              case _: java.nio.file.FileAlreadyExistsException =>
                require(
                  !Files.isSymbolicLink(target) && Files
                    .isRegularFile(target, LinkOption.NOFOLLOW_LINKS),
                  "audit target is not a regular file"
                )
                require(
                  Files.size(target) <= maxRecordBytes,
                  "existing audit record exceeds local byte cap"
                )
                val existing = Files.readAllBytes(target)
                require(
                  existing.sameElements(bytes),
                  "audit identity collision with different record"
                )
              case _: UnsupportedOperationException =>
                throw new IllegalStateException("atomic no-replace audit publication unavailable")
            }
          } finally Files.deleteIfExists(temporary)
        }
      }
      val receipt = AuditReceipt(id, Hashing.sha256(bytes), bytes.length.toLong)
      read(receipt).map(_ => receipt)
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        Left(
          StorageFailure(
            "LocalAuditWriteFailed",
            "durable audit persistence/readback failed",
            false
          )
        )
      case _: Exception =>
        Left(
          StorageFailure(
            "LocalAuditWriteFailed",
            "durable audit persistence/readback failed",
            false
          )
        )
    }
  }

  def read(receipt: AuditReceipt): Either[StorageFailure, RuntimeAuditRecord] =
    try {
      require(
        receipt.bytes <= maxRecordBytes && receipt.bytes <= maxTotalBytes,
        "audit receipt exceeds local byte cap"
      )
      val target = path(receipt.recordId)
      require(
        !Files.isSymbolicLink(target) && Files
          .isRegularFile(target, java.nio.file.LinkOption.NOFOLLOW_LINKS),
        "audit record is not a regular local file"
      )
      require(Files.size(target) <= maxRecordBytes, "audit record exceeds local byte cap")
      val bytes = Files.readAllBytes(target)
      require(
        bytes.length == receipt.bytes && Hashing.sha256(bytes) == receipt.sha256,
        "audit readback differs from receipt"
      )
      Right(decode[RuntimeAuditRecord](new String(bytes, StandardCharsets.UTF_8)))
    } catch {
      case _: Exception =>
        Left(StorageFailure("LocalAuditReadFailed", "audit readback failed", false))
    }
}
