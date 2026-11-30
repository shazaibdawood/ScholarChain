package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.nio.charset.StandardCharsets
import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Instant
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import java.net.URLClassLoader
import java.nio.file.Paths

final class RuntimeStorageSuite extends FunSuite {
  private val provenance = Provenance(
    SourceType.ScholarChain,
    "storage-test",
    "audit-record",
    "fixture-v1",
    None,
    Schema.Current,
    "run-00000000-0000-4000-8000-000000000000",
    "test-readback",
    "policy-v1",
    Vector("source-fixture"),
    Instant.parse("2026-11-16T12:00:00Z").toString
  )

  private val audit = RuntimeAuditRecord(
    "request-1",
    "trace-1",
    "query:phase9:" + ("a" * 64),
    None,
    Vector.empty,
    Vector.empty,
    Vector.empty,
    None,
    Vector("prompt-v1"),
    Vector("model-v1"),
    Some(RuntimeTokenUsage(None, None)),
    2L,
    Vector(RuntimeStageOutcome("audit", RuntimeStageStatus.Succeeded)),
    None,
    None,
    AnswerDisposition.Abstained,
    provenance
  )

  private def countFiles(directory: Path, glob: String): Int = {
    val entries = Files.newDirectoryStream(directory, glob)
    try entries.iterator().asScala.size
    finally entries.close()
  }

  private def totalBytes(directory: Path, glob: String): Long = {
    val entries = Files.newDirectoryStream(directory, glob)
    try entries.iterator().asScala.map(path => Files.size(path)).sum
    finally entries.close()
  }

  private def deleteTree(directory: Path): Unit = {
    val paths = Files.walk(directory)
    try
      paths.sorted(java.util.Comparator.reverseOrder()).forEach(path => Files.deleteIfExists(path))
    finally paths.close()
  }

  test("local audit append succeeds only after bounded durable readback") {
    val directory = Files.createTempDirectory("scholarchain-audit-test")
    val store = new LocalRuntimeAuditStore(
      directory,
      maxRecordBytes = 8192,
      maxTotalBytes = 16384,
      maxRecords = 1
    )
    val receipt = store.append(audit).toOption.get
    assertEquals(store.read(receipt), Right(audit))
    assertEquals(store.append(audit), Right(receipt))
    assert(store.append(audit.copy(traceId = "different-trace")).isLeft)
    val badReceipt = receipt.copy(recordId = "../escape")
    assert(store.read(badReceipt).isLeft)
  }

  test("local audit readiness is bounded and never creates missing storage or lock files") {
    val parent = Files.createTempDirectory("scholarchain-audit-readiness")
    try {
      val missing = parent.resolve("missing")
      val absentStore = new LocalRuntimeAuditStore(missing)
      assert(absentStore.readiness(forWrites = true).isLeft)
      assert(!Files.exists(missing), "readiness must not create the configured directory")

      val empty = parent.resolve("empty")
      Files.createDirectory(empty)
      val emptyStore = new LocalRuntimeAuditStore(empty, 8192, 16384, 1)
      assertEquals(emptyStore.readiness(forWrites = false), Right(true))
      assertEquals(emptyStore.readiness(forWrites = true), Right(true))
      assert(
        !Files.exists(empty.resolve(".runtime-audit.lock")),
        "readiness must not create the coordination lock"
      )
      assertEquals(countFiles(empty, "*.json"), 0)
      assertEquals(countFiles(empty, ".audit-*.tmp"), 0)
    } finally deleteTree(parent)
  }

  test("audit readiness reflects capacity while preserving immutable at-capacity replay") {
    val directory = Files.createTempDirectory("scholarchain-audit-readiness-capacity")
    try {
      val store = new LocalRuntimeAuditStore(directory, 8192, 16384, 1)
      val receipt = store.append(audit).toOption.get
      val original = Files.readAllBytes(directory.resolve(receipt.recordId + ".json"))
      assertEquals(store.readiness(forWrites = false), Right(true))
      assertEquals(store.readiness(forWrites = true), Right(false))
      assertEquals(store.append(audit), Right(receipt))
      assert(
        Files.readAllBytes(directory.resolve(receipt.recordId + ".json")).sameElements(original)
      )
      assertEquals(countFiles(directory, "*.json"), 1)
      assertEquals(countFiles(directory, ".audit-*.tmp"), 0)
    } finally deleteTree(directory)
  }

  test("audit readiness uses a bounded wait on an existing writer lock") {
    val directory = Files.createTempDirectory("scholarchain-audit-readiness-lock")
    val publisherEntered = new CountDownLatch(1)
    val releasePublisher = new CountDownLatch(1)
    val publisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        publisherEntered.countDown()
        require(releasePublisher.await(3, TimeUnit.SECONDS), "publisher release timed out")
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val store = new LocalRuntimeAuditStore(directory, 8192, 16384, 2, publisher, 100L)
    val appendResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val writer = new Thread(() => appendResult.set(store.append(audit)))
    try {
      writer.start()
      assert(publisherEntered.await(2, TimeUnit.SECONDS))
      val started = System.nanoTime()
      assert(store.readiness(forWrites = true).isLeft)
      assert(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 2000L)
      assert(writer.isAlive, "readiness timeout must not release or close the writer lock")
    } finally {
      releasePublisher.countDown()
      writer.join(4000L)
      if (writer.isAlive) {
        writer.interrupt()
        writer.join(1000L)
      }
      deleteTree(directory)
    }
    assert(appendResult.get().isRight)
  }

  test("local audit adapter refuses oversized records and missing readbacks") {
    val directory = Files.createTempDirectory("scholarchain-audit-small")
    val store =
      new LocalRuntimeAuditStore(directory, maxRecordBytes = 32, maxTotalBytes = 32, maxRecords = 1)
    assert(store.append(audit).isLeft)
    val missing = AuditReceipt("a" * 64, "b" * 64, 1L)
    assert(store.read(missing).isLeft)
  }

  test("interrupted same-JVM audit contender returns failure and restores interrupt status") {
    val directory = Files.createTempDirectory("scholarchain-audit-interrupted-lock")
    val seed = audit.copy(requestId = "seed-existing")
    val seedStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 3)
    val seedReceipt = seedStore.append(seed).toOption.get
    val seedBytes = Files.readAllBytes(directory.resolve(seedReceipt.recordId + ".json"))
    val publisherEntered = new CountDownLatch(1)
    val releasePublisher = new CountDownLatch(1)
    val contenderStarted = new CountDownLatch(1)
    val contenderPublisherEntered = new CountDownLatch(1)
    val firstResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val contenderResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val contenderInterrupted = new AtomicBoolean(false)
    val firstPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        publisherEntered.countDown()
        require(releasePublisher.await(8, TimeUnit.SECONDS), "first publisher release timed out")
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val contenderPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        contenderPublisherEntered.countDown()
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val firstStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 3, firstPublisher)
    val contenderStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 3, contenderPublisher)
    val firstWriter = new Thread(() => firstResult.set(firstStore.append(audit)))
    val contender = new Thread(() => {
      contenderStarted.countDown()
      contenderResult.set(contenderStore.append(audit.copy(requestId = "interrupted-contender")))
      contenderInterrupted.set(Thread.currentThread().isInterrupted)
    })
    try {
      firstWriter.start()
      assert(publisherEntered.await(2, TimeUnit.SECONDS), "first publisher did not enter")
      contender.start()
      assert(contenderStarted.await(1, TimeUnit.SECONDS))
      val waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
      while (contender.getState != Thread.State.TIMED_WAITING && System.nanoTime() < waitDeadline)
        Thread.sleep(5L)
      assertEquals(contender.getState, Thread.State.TIMED_WAITING)
      contender.interrupt()
      contender.join(1000L)
      assert(!contender.isAlive, "interrupted audit contender must return promptly")
      assert(contenderResult.get().isLeft)
      assert(contenderInterrupted.get(), "append must restore the interrupted status")
      assertEquals(contenderPublisherEntered.getCount, 1L)
      assertEquals(countFiles(directory, "*.json"), 1)
      assert(
        Files
          .readAllBytes(directory.resolve(seedReceipt.recordId + ".json"))
          .sameElements(seedBytes)
      )
      assertEquals(seedStore.read(seedReceipt), Right(seed))

      releasePublisher.countDown()
      firstWriter.join(3000L)
      assert(!firstWriter.isAlive, "winning audit writer must finish within the bound")
      val receipt = firstResult.get().toOption.get
      val raw = Files.readAllBytes(directory.resolve(receipt.recordId + ".json"))
      assert(raw.sameElements(upickle.default.write(audit).getBytes(StandardCharsets.UTF_8)))
      assertEquals(firstStore.read(receipt), Right(audit))
      assertEquals(countFiles(directory, "*.json"), 2)
      assert(
        Files
          .readAllBytes(directory.resolve(seedReceipt.recordId + ".json"))
          .sameElements(seedBytes)
      )
      assertEquals(seedStore.read(seedReceipt), Right(seed))
    } finally {
      releasePublisher.countDown()
      val writers = Vector(firstWriter, contender)
      writers.foreach(thread => if (thread.isAlive) thread.interrupt())
      writers.foreach(_.join(1000L))
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("independent audit store instances publish an identical identity idempotently") {
    val directory = Files.createTempDirectory("scholarchain-audit-identical")
    val publisherEntered = new CountDownLatch(1)
    val releasePublisher = new CountDownLatch(1)
    val secondPublisherEntered = new CountDownLatch(1)
    val secondStarted = new CountDownLatch(1)
    val firstResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val secondResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val firstPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        publisherEntered.countDown()
        require(releasePublisher.await(3, TimeUnit.SECONDS), "first publisher release timed out")
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val secondPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        secondPublisherEntered.countDown()
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val firstStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 1, firstPublisher)
    val secondStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 1, secondPublisher)
    val first = new Thread(() => firstResult.set(firstStore.append(audit)))
    val second = new Thread(() => {
      secondStarted.countDown()
      secondResult.set(secondStore.append(audit))
    })
    try {
      first.start()
      assert(publisherEntered.await(2, TimeUnit.SECONDS), "first publisher did not enter")
      second.start()
      assert(secondStarted.await(1, TimeUnit.SECONDS))
      assert(
        !secondPublisherEntered.await(300, TimeUnit.MILLISECONDS),
        "second writer passed held lock"
      )
      releasePublisher.countDown()
      first.join(3000L)
      second.join(3000L)
      assert(!first.isAlive && !second.isAlive, "audit lock must remain bounded")
      val firstReceipt = firstResult.get().toOption.get
      val secondReceipt = secondResult.get().toOption.get
      assertEquals(firstReceipt, secondReceipt)
      assertEquals(firstStore.read(firstReceipt), Right(audit))
      val raw = Files.readAllBytes(directory.resolve(firstReceipt.recordId + ".json"))
      assert(raw.sameElements(upickle.default.write(audit).getBytes(StandardCharsets.UTF_8)))
      assertEquals(countFiles(directory, "*.json"), 1)
    } finally {
      releasePublisher.countDown()
      Vector(first, second).foreach(t => if (t.isAlive) t.interrupt())
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("independent audit store instances reject a conflicting identity without changing winner") {
    val directory = Files.createTempDirectory("scholarchain-audit-conflict")
    val publisherEntered = new CountDownLatch(1)
    val releasePublisher = new CountDownLatch(1)
    val secondPublisherEntered = new CountDownLatch(1)
    val secondStarted = new CountDownLatch(1)
    val variants = Vector(audit, audit.copy(latencyMillis = audit.latencyMillis + 1L))
    val firstResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val secondResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val firstPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        publisherEntered.countDown()
        require(releasePublisher.await(3, TimeUnit.SECONDS), "first publisher release timed out")
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val secondPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        secondPublisherEntered.countDown()
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val firstStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 4, firstPublisher)
    val secondStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 4, secondPublisher)
    val first = new Thread(() => firstResult.set(firstStore.append(variants.head)))
    val second = new Thread(() => {
      secondStarted.countDown()
      secondResult.set(secondStore.append(variants.last))
    })
    try {
      first.start()
      assert(publisherEntered.await(2, TimeUnit.SECONDS), "first publisher did not enter")
      second.start()
      assert(secondStarted.await(1, TimeUnit.SECONDS))
      assert(
        !secondPublisherEntered.await(300, TimeUnit.MILLISECONDS),
        "second writer passed held lock"
      )
      releasePublisher.countDown()
      first.join(3000L)
      second.join(3000L)
      assert(!first.isAlive && !second.isAlive, "audit lock must remain bounded")
      assert(firstResult.get().isRight)
      assert(secondResult.get().isLeft)
      val receipt = firstResult.get().toOption.get
      val expected = upickle.default.write(variants.head).getBytes(StandardCharsets.UTF_8)
      val rawBefore = Files.readAllBytes(directory.resolve(receipt.recordId + ".json"))
      assert(rawBefore.sameElements(expected))
      assertEquals(firstStore.read(receipt), Right(variants.head))
      assertEquals(secondStore.append(variants.last).isLeft, true)
      val rawAfter = Files.readAllBytes(directory.resolve(receipt.recordId + ".json"))
      assert(rawAfter.sameElements(rawBefore))
      assertEquals(firstStore.read(receipt), Right(variants.head))
    } finally {
      releasePublisher.countDown()
      Vector(first, second).foreach(t => if (t.isAlive) t.interrupt())
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("independent audit store instances coordinate the shared record capacity") {
    val directory = Files.createTempDirectory("scholarchain-audit-capacity")
    val records = Vector(audit, audit.copy(requestId = "request-2"))
    val firstEntered = new CountDownLatch(1)
    val releaseFirst = new CountDownLatch(1)
    val secondPublisherEntered = new CountDownLatch(1)
    val secondStarted = new CountDownLatch(1)
    val firstResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val secondResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val firstPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        firstEntered.countDown()
        require(releaseFirst.await(3, TimeUnit.SECONDS), "first publisher release timed out")
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val secondPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        secondPublisherEntered.countDown()
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val firstStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 1, firstPublisher)
    val secondStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 1, secondPublisher)
    val first = new Thread(() => firstResult.set(firstStore.append(records.head)))
    val second = new Thread(() => {
      secondStarted.countDown()
      secondResult.set(secondStore.append(records.last))
    })
    try {
      first.start()
      assert(firstEntered.await(2, TimeUnit.SECONDS), "first publisher did not enter")
      second.start()
      assert(secondStarted.await(1, TimeUnit.SECONDS))
      assert(
        !secondPublisherEntered.await(300, TimeUnit.MILLISECONDS),
        "second writer passed held lock"
      )
      releaseFirst.countDown()
      first.join(3000L)
      second.join(3000L)
      assert(!first.isAlive && !second.isAlive, "audit lock must remain bounded")
      assert(firstResult.get().isRight)
      assert(secondResult.get().isLeft)
      assertEquals(countFiles(directory, "*.json"), 1)
      val receipt = firstResult.get().toOption.get
      val raw = Files.readAllBytes(directory.resolve(receipt.recordId + ".json"))
      assert(raw.sameElements(upickle.default.write(records.head).getBytes(StandardCharsets.UTF_8)))
      assertEquals(firstStore.read(receipt), Right(records.head))
    } finally {
      releaseFirst.countDown()
      Vector(first, second).foreach(t => if (t.isAlive) t.interrupt())
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("local audit storage enforces shared byte capacity independently of record count") {
    val directory = Files.createTempDirectory("scholarchain-audit-byte-capacity")
    val first = audit
    val second = audit.copy(requestId = "request-2")
    val recordBytes = upickle.default.write(first).getBytes(StandardCharsets.UTF_8).length
    assertEquals(upickle.default.write(second).getBytes(StandardCharsets.UTF_8).length, recordBytes)
    val firstEntered = new CountDownLatch(1)
    val releaseFirst = new CountDownLatch(1)
    val secondPublisherEntered = new CountDownLatch(1)
    val secondStarted = new CountDownLatch(1)
    val firstResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val secondResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val firstPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        firstEntered.countDown()
        require(releaseFirst.await(3, TimeUnit.SECONDS), "first publisher release timed out")
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val secondPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        secondPublisherEntered.countDown()
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val maxBytes = recordBytes.toLong * 2 - 1
    val firstStore = new LocalRuntimeAuditStore(
      directory,
      maxRecordBytes = recordBytes,
      maxTotalBytes = maxBytes,
      maxRecords = 10,
      publisher = firstPublisher
    )
    val secondStore = new LocalRuntimeAuditStore(
      directory,
      maxRecordBytes = recordBytes,
      maxTotalBytes = maxBytes,
      maxRecords = 10,
      publisher = secondPublisher
    )
    val firstWriter = new Thread(() => firstResult.set(firstStore.append(first)))
    val secondWriter = new Thread(() => {
      secondStarted.countDown()
      secondResult.set(secondStore.append(second))
    })
    try {
      firstWriter.start()
      assert(firstEntered.await(2, TimeUnit.SECONDS), "first publisher did not enter")
      secondWriter.start()
      assert(secondStarted.await(1, TimeUnit.SECONDS))
      assert(
        !secondPublisherEntered.await(300, TimeUnit.MILLISECONDS),
        "second writer passed held lock"
      )
      releaseFirst.countDown()
      firstWriter.join(3000L)
      secondWriter.join(3000L)
      assert(!firstWriter.isAlive && !secondWriter.isAlive, "audit lock must remain bounded")
      val receipt = firstResult.get().toOption.get
      assert(secondResult.get().isLeft)
      assertEquals(countFiles(directory, "*.json"), 1)
      assertEquals(totalBytes(directory, "*.json"), receipt.bytes)
      assert(totalBytes(directory, "*.json") <= maxBytes)
      assertEquals(firstStore.readiness(forWrites = false), Right(true))
      assertEquals(firstStore.readiness(forWrites = true), Right(false))
      val raw = Files.readAllBytes(directory.resolve(receipt.recordId + ".json"))
      assert(raw.sameElements(upickle.default.write(first).getBytes(StandardCharsets.UTF_8)))
      assertEquals(firstStore.read(receipt), Right(first))
    } finally {
      releaseFirst.countDown()
      Vector(firstWriter, secondWriter).foreach(thread => if (thread.isAlive) thread.interrupt())
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("audit publication failure is fail closed and leaves no partial record") {
    val directory = Files.createTempDirectory("scholarchain-audit-publish-failure")
    val normalStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 2)
    val existingReceipt = normalStore.append(audit).toOption.get
    val existingBytes = Files.readAllBytes(directory.resolve(existingReceipt.recordId + ".json"))
    val unavailable = new RuntimeAuditPublisher {
      def publish(completeTemporaryFile: Path, immutableTarget: Path): Unit =
        throw new UnsupportedOperationException("hard links unavailable")
    }
    try {
      val store = new LocalRuntimeAuditStore(directory, 8192, 16384, 2, unavailable)
      assert(store.append(audit.copy(requestId = "request-2")).isLeft)
      assertEquals(countFiles(directory, "*.json"), 1)
      assert(
        Files
          .readAllBytes(directory.resolve(existingReceipt.recordId + ".json"))
          .sameElements(existingBytes)
      )
      assertEquals(normalStore.read(existingReceipt), Right(audit))
      assertEquals(countFiles(directory, ".audit-*.tmp"), 0)
    } finally {
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("separate JVM audit writers coordinate shared record capacity") {
    val directory = Files.createTempDirectory("scholarchain-audit-process-capacity")
    val barrier = directory.resolve("start")
    val classpath = RuntimeAuditProcessHelper.classpath
    val javaExecutable = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val processes = Vector("process-a", "process-b").map { requestId =>
      new ProcessBuilder(
        javaExecutable,
        "-XX:ActiveProcessorCount=2",
        "-cp",
        classpath,
        "edu.uic.scholarchain.storage.RuntimeAuditProcessHelper",
        directory.toString,
        barrier.toString,
        requestId
      ).redirectErrorStream(true).start()
    }
    try {
      val readyFiles = Vector("process-a", "process-b").map(id => directory.resolve(id + ".ready"))
      val readyDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      while (!readyFiles.forall(path => Files.exists(path)) && System.nanoTime() < readyDeadline)
        Thread.sleep(5L)
      assert(
        readyFiles.forall(path => Files.exists(path)),
        "audit writer JVMs must reach the overlap barrier"
      )
      Files.createFile(barrier)
      val exits = processes.map(_.waitFor(10, TimeUnit.SECONDS))
      assert(exits.forall(identity), "audit writer JVMs must finish within the bound")
      assertEquals(processes.map(_.exitValue()).count(_ == 0), 1)
      assertEquals(countFiles(directory, "*.json"), 1)
    } finally {
      processes.foreach(p => if (p.isAlive) p.destroyForcibly())
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("same-JVM lock timeout cannot release another writer's cross-process capacity lock") {
    val directory = Files.createTempDirectory("scholarchain-audit-jvm-lock-guard")
    val barrier = directory.resolve("process-start")
    val publisherEntered = new CountDownLatch(1)
    val releasePublisher = new CountDownLatch(1)
    val firstResult = new AtomicReference[Either[StorageFailure, AuditReceipt]]()
    val firstPublisher = new RuntimeAuditPublisher {
      def publish(temporary: Path, target: Path): Unit = {
        publisherEntered.countDown()
        require(releasePublisher.await(8, TimeUnit.SECONDS), "first publisher release timed out")
        AtomicLinkRuntimeAuditPublisher.publish(temporary, target)
      }
    }
    val firstStore = new LocalRuntimeAuditStore(directory, 8192, 16384, 1, firstPublisher)
    val firstWriter = new Thread(() => firstResult.set(firstStore.append(audit)))
    val classpath = RuntimeAuditProcessHelper.classpath
    val javaExecutable = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    var process: Process = null
    try {
      process = new ProcessBuilder(
        javaExecutable,
        "-XX:ActiveProcessorCount=2",
        "-cp",
        classpath,
        "edu.uic.scholarchain.storage.RuntimeAuditProcessHelper",
        directory.toString,
        barrier.toString,
        "process-c",
        "probe-lock"
      ).redirectErrorStream(true).start()
      val ready = directory.resolve("process-c.ready")
      val readyDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      while (!Files.exists(ready) && System.nanoTime() < readyDeadline) Thread.sleep(5L)
      assert(Files.exists(ready), "cross-process writer did not reach its barrier")

      firstWriter.start()
      assert(publisherEntered.await(2, TimeUnit.SECONDS), "first publisher did not enter")

      val sameJvmStart = System.nanoTime()
      val timedOut = new LocalRuntimeAuditStore(
        directory,
        maxRecordBytes = 8192,
        maxTotalBytes = 16384,
        maxRecords = 1,
        lockTimeoutMillis = 100L
      ).append(audit.copy(requestId = "same-jvm-contender"))
      assert(timedOut.isLeft)
      assert(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sameJvmStart) < 2000L)
      assert(firstWriter.isAlive, "first publisher should still hold the capacity lock")

      Files.createFile(barrier)
      val attempt = directory.resolve("process-c.attempt")
      val blocked = directory.resolve("process-c.lock-blocked")
      val escaped = directory.resolve("process-c.lock-escaped")
      val attemptDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      while (!Files.exists(attempt) && System.nanoTime() < attemptDeadline) Thread.sleep(5L)
      assert(Files.exists(attempt), "cross-process writer did not start its append")
      val probeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      while (!Files.exists(blocked) && !Files.exists(escaped) && System.nanoTime() < probeDeadline)
        Thread.sleep(5L)
      assert(Files.exists(blocked), "cross-process lock probe did not observe the held lock")
      assert(!Files.exists(escaped), "cross-process writer acquired the lock before release")

      releasePublisher.countDown()
      firstWriter.join(3000L)
      assert(!firstWriter.isAlive, "first audit writer must finish within the bound")
      assert(
        process.waitFor(5, TimeUnit.SECONDS),
        "cross-process writer did not finish within the bound"
      )
      assertEquals(process.exitValue(), 1, "later writer should lose the committed capacity race")

      val receipt = firstResult.get().toOption.get
      val expected = upickle.default.write(audit).getBytes(StandardCharsets.UTF_8)
      val raw = Files.readAllBytes(directory.resolve(receipt.recordId + ".json"))
      assert(raw.sameElements(expected))
      assertEquals(firstStore.read(receipt), Right(audit))
      assertEquals(countFiles(directory, "*.json"), 1)
    } finally {
      releasePublisher.countDown()
      if (firstWriter.isAlive) firstWriter.interrupt()
      if (process != null && process.isAlive) process.destroyForcibly()
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test(
    "synthetic accepted-shape rows preserve team metric and canonical identity lookup"
  ) {
    val storageRun = RunProvenance(
      provenance.runId,
      "snapshot-v1",
      "policy-v1",
      Some("inclusive2000-2020"),
      Some(2000),
      Some(2020),
      "a" * 64,
      "b" * 64,
      "c" * 64,
      "d" * 64,
      "e" * 64
    )
    val id = "researcher:scholarchain:phase6:" + ("f" * 64)
    val metricRow = ujson.Obj(
      "researcher_id" -> id,
      "run_id" -> storageRun.runId,
      "window_start" -> 2000,
      "window_end" -> 2020,
      "maximum_team_size" -> 7,
      "M_r" -> 6,
      "A_r" -> 2.5
    )
    val researcher = ujson.Obj(
      "researcher_id" -> id,
      "label" -> "Ada Researcher",
      "native_identity" -> "mention:ada",
      "is_profile_only" -> false,
      "status" -> "accepted",
      "decision_run_id" -> storageRun.runId,
      "decision_policy_version" -> "policy-v1",
      "decision_provenance_ref" -> "resolution:proof"
    )
    val validated = ValidatedPhase6Run(
      storageRun,
      Map(
        "metrics" -> RelationRows("metrics", Vector.empty, Vector(metricRow)),
        "researchers" -> RelationRows("researchers", Vector.empty, Vector(researcher))
      ),
      Vector.empty,
      2
    )
    val adapter = new AcceptedPhase6ReadAdapter(validated)
    val window = YearWindow(2000, 2020)
    val maxTeam = adapter
      .read(id, CollaborationMetric.MaximumTeamSize, window, storageRun.runId)
      .asInstanceOf[BoundedRead.Found[StoredMetric]]
      .value
    assertEquals(maxTeam.exactValue.num, 7.0)
    assertEquals(maxTeam.definitionVersion, "phase6-maximum_team_size-v1")
    assertEquals(
      adapter.read(id, CollaborationMetric.AverageTeamSize, window, storageRun.runId),
      BoundedRead.Missing
    )
    val resolved = adapter
      .candidates(id, window, storageRun.runId, 5)
      .asInstanceOf[BoundedRead.Found[Vector[ResearcherCandidate]]]
    assert(resolved.complete)
    assertEquals(resolved.value.head.decisionStatus, "accepted")
    assertEquals(resolved.value.head.decisionProvenanceRef, Some("resolution:proof"))
  }

  test(
    "synthetic accepted-shape adjacency orients reverse-endpoint hops to the requested researcher"
  ) {
    val runId = provenance.runId
    val a = "researcher:scholarchain:phase6:" + ("1" * 64)
    val b = "researcher:scholarchain:phase6:" + ("2" * 64)
    val work = "work:scholarchain:phase6:" + ("3" * 64)
    val storageRun = RunProvenance(
      runId,
      "snapshot-v1",
      "policy-v1",
      Some("inclusive2000-2020"),
      Some(2000),
      Some(2020),
      "a" * 64,
      "b" * 64,
      "c" * 64,
      "d" * 64,
      "e" * 64
    )
    val edge = ujson.Obj(
      "researcher_a" -> a,
      "researcher_b" -> b,
      "joint_publication_count" -> 1,
      "first_year" -> 2010,
      "last_year" -> 2010,
      "window_start" -> 2000,
      "window_end" -> 2020,
      "window_label" -> "inclusive2000-2020",
      "run_id" -> runId
    )
    val evidence = ujson.Obj(
      "researcher_a" -> a,
      "researcher_b" -> b,
      "work_id" -> work,
      "year" -> 2010,
      "window_start" -> 2000,
      "window_end" -> 2020,
      "window_label" -> "inclusive2000-2020",
      "run_id" -> runId
    )
    val validated = ValidatedPhase6Run(
      storageRun,
      Map(
        "edges" -> RelationRows("edges", Vector.empty, Vector(edge)),
        "edge-evidence" -> RelationRows("edge-evidence", Vector.empty, Vector(evidence))
      ),
      Vector.empty,
      2
    )
    val result = new AcceptedPhase6ReadAdapter(validated)
      .neighbors(b, YearWindow(2000, 2020), runId, 10, Instant.now().plusSeconds(10))
      .asInstanceOf[BoundedRead.Found[Vector[PathHop]]]
    assertEquals(result.value.size, 1)
    assertEquals(result.value.head.fromResearcherId, b)
    assertEquals(result.value.head.toResearcherId, a)
    assertEquals(result.value.head.supportingWorkIds, Vector(work))
    assertEquals(result.value.head.years, Vector(2010))
  }

  test("dependency write timeout is marked uncertain after dispatch") {
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val finished = new CountDownLatch(1)
    val caller = Executors.newSingleThreadExecutor()
    try {
      val call = caller.submit(() =>
        RuntimeDependencyWait.either(Instant.now().plusSeconds(5), write = true) {
          started.countDown()
          try {
            var done = false
            while !done do {
              try done = release.await(20, TimeUnit.MILLISECONDS)
              catch { case _: InterruptedException => () }
            }
            Right("completed")
          } finally finished.countDown()
        }
      )
      assert(started.await(2, TimeUnit.SECONDS))
      val result = call.get(6, TimeUnit.SECONDS)
      assert(
        result.left.toOption.exists(error =>
          error.code == "DependencyTimeout" && error.outcomeUncertain
        )
      )
    } finally {
      release.countDown()
      if started.getCount == 0 then assert(finished.await(2, TimeUnit.SECONDS))
      caller.shutdownNow()
    }
  }

  test("dispatched write exception is uncertain while an unstarted capacity rejection is certain") {
    val wrote = new java.util.concurrent.atomic.AtomicBoolean(false)
    val failed = RuntimeDependencyWait.either(Instant.now().plusSeconds(2), write = true) {
      wrote.set(true)
      throw new IllegalStateException("transport failure")
    }
    assert(wrote.get())
    assert(
      failed.left.toOption.exists(error =>
        error.code == "DependencyFailed" && error.outcomeUncertain
      )
    )
  }

  test("uncooperative timed out dependencies retain the global active-work cap") {
    val started = new CountDownLatch(RuntimeDependencyWait.maxActiveWork)
    val release = new CountDownLatch(1)
    val finished = new CountDownLatch(RuntimeDependencyWait.maxActiveWork)
    val callers = Executors.newFixedThreadPool(RuntimeDependencyWait.maxActiveWork)
    try {
      val deadline = Instant.now().plusMillis(150)
      val calls = (1 to RuntimeDependencyWait.maxActiveWork).map { _ =>
        callers.submit(() =>
          RuntimeDependencyWait.within(deadline) {
            started.countDown()
            try {
              var done = false
              while !done do {
                try done = release.await(20, TimeUnit.MILLISECONDS)
                catch { case _: InterruptedException => () }
              }
              "completed"
            } finally finished.countDown()
          }
        )
      }
      assert(started.await(2, TimeUnit.SECONDS))
      calls.foreach(call =>
        assert(call.get(2, TimeUnit.SECONDS).left.toOption.exists(_.code == "DependencyTimeout"))
      )
      val rejected = RuntimeDependencyWait.within(Instant.now().plusSeconds(1)) { "must-not-start" }
      assert(
        rejected.left.toOption.exists(error =>
          error.code == "DependencyCapacityExceeded" && !error.outcomeUncertain
        )
      )
      release.countDown()
      assert(finished.await(2, TimeUnit.SECONDS))
      assertEquals(
        RuntimeDependencyWait.within(Instant.now().plusSeconds(1)) { "available" },
        Right("available")
      )
    } finally {
      release.countDown()
      callers.shutdownNow()
    }
  }
}

private[storage] object RuntimeAuditProcessHelper {
  def classpath: String = {
    val inherited = Option(System.getProperty("java.class.path")).toVector
    val discovered = Iterator
      .iterate(getClass.getClassLoader)(loader => if (loader == null) null else loader.getParent)
      .takeWhile(_ != null)
      .collect { case loader: URLClassLoader => loader.getURLs.toVector }
      .flatten
      .map(url => Paths.get(url.toURI).toString)
      .toVector
    (inherited ++ discovered).distinct.mkString(java.io.File.pathSeparator)
  }

  def main(args: Array[String]): Unit = {
    val directory = Paths.get(args(0))
    val barrier = Paths.get(args(1))
    Files.createFile(directory.resolve(args(2) + ".ready"))
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
    while (!Files.exists(barrier) && System.nanoTime() < deadline) Thread.sleep(5L)
    if (!Files.exists(barrier)) System.exit(2)
    val provenance = Provenance(
      SourceType.ScholarChain,
      "storage-test",
      "audit-record",
      "fixture-v1",
      None,
      Schema.Current,
      "run-00000000-0000-4000-8000-000000000000",
      "test-readback",
      "policy-v1",
      Vector("source-fixture"),
      Instant.parse("2026-11-16T12:00:00Z").toString
    )
    val record = RuntimeAuditRecord(
      args(2),
      "trace-process",
      "query:phase9:" + ("a" * 64),
      None,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      None,
      Vector("prompt-v1"),
      Vector("model-v1"),
      Some(RuntimeTokenUsage(None, None)),
      2L,
      Vector(RuntimeStageOutcome("audit", RuntimeStageStatus.Succeeded)),
      None,
      None,
      AnswerDisposition.Abstained,
      provenance
    )
    Files.createFile(directory.resolve(args(2) + ".attempt"))
    if (args.length >= 4 && args(3) == "probe-lock") {
      val channel = FileChannel.open(
        directory.resolve(".runtime-audit.lock"),
        StandardOpenOption.WRITE,
        LinkOption.NOFOLLOW_LINKS
      )
      var lock: FileLock = null
      try {
        try lock = channel.tryLock()
        catch { case _: OverlappingFileLockException => () }
        val outcome = if (lock == null) ".lock-blocked" else ".lock-escaped"
        Files.createFile(directory.resolve(args(2) + outcome))
      } finally {
        try {
          if (lock != null) lock.release()
        } finally channel.close()
      }
    }
    if (new LocalRuntimeAuditStore(directory, 8192, 16384, 1).append(record).isLeft)
      System.exit(1)
  }
}
