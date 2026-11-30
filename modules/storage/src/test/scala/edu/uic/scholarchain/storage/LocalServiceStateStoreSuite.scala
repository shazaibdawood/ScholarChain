package edu.uic.scholarchain.storage

import java.nio.file.Files
import java.time.Instant
import java.nio.charset.StandardCharsets
import java.nio.file.{Path, Paths}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.jdk.CollectionConverters.*
import ujson.*

class LocalServiceStateStoreSuite extends munit.FunSuite {
  private val now = Instant.parse("2026-01-01T00:00:00Z")
  private val digest = "a" * 64
  private def key(id: String): String = s"key-$id"
  private def reserve(store: ServiceStatePort, id: String, body: String = digest) =
    store.reserve("caller", "query", key(id), body, s"q-$id", s"j-$id", now, now.plusSeconds(3600))

  private def startChild(directory: Path, arguments: String*): Process = {
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    new ProcessBuilder(
      (Vector(
        java,
        "-XX:ActiveProcessorCount=2",
        "-cp",
        RuntimeAuditProcessHelper.classpath,
        "edu.uic.scholarchain.storage.LocalServiceStateProcessHelper"
      ) ++
        Vector(directory.toString) ++ arguments).toArray*
    )
      .redirectErrorStream(true)
      .start()
  }

  private def finishChild(process: Process, timeoutSeconds: Long = 7L): String = {
    try {
      assert(process.waitFor(timeoutSeconds, TimeUnit.SECONDS), "child JVM exceeded its time bound")
      val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
      assertEquals(process.exitValue(), 0, output)
      output
    } finally {
      if (process.isAlive) {
        process.destroyForcibly()
        process.waitFor(2, TimeUnit.SECONDS)
      }
    }
  }

  test("independent store instances serialize same-key reservations and preserve winner") {
    val dir = Files.createTempDirectory("service-state-race")
    val a = new LocalServiceStateStore(dir)
    val b = new LocalServiceStateStore(dir)
    val ready = new CountDownLatch(2)
    val start = new CountDownLatch(1)
    val pool = Executors.newFixedThreadPool(2)
    try {
      val results = Vector(a, b).map { store =>
        pool.submit(() => {
          ready.countDown(); start.await(5, TimeUnit.SECONDS); reserve(store, "same")
        })
      }
      assert(ready.await(5, TimeUnit.SECONDS)); start.countDown()
      val got = results.map(_.get(10, TimeUnit.SECONDS))
      assertEquals(got.count(_.isInstanceOf[ReserveResult.Created]), 1)
      assertEquals(got.count(_.isInstanceOf[ReserveResult.Replay]), 1)
      val created = got.collectFirst { case ReserveResult.Created(r) => r }.get
      assertEquals(created.jobId, "j-same")
    } finally pool.shutdownNow()
  }

  test("digest mismatch conflicts; state transitions are compare-and-set") {
    val dir = Files.createTempDirectory("service-state-cas")
    val store = new LocalServiceStateStore(dir)
    assert(reserve(store, "x").isInstanceOf[ReserveResult.Created])
    assertEquals(reserve(store, "x", "b" * 64), ReserveResult.Conflict)
    assertEquals(
      store.transition(
        "caller",
        "j-x",
        StoredJobState.Queued,
        StoredJobState.Running,
        now.minusSeconds(1)
      ),
      TransitionResult.Conflict
    )
    assert(
      store
        .transition(
          "caller",
          "j-x",
          StoredJobState.Queued,
          StoredJobState.Running,
          now.plusSeconds(1)
        )
        .isInstanceOf[TransitionResult.Updated]
    )
    val complete = StoredCompletion(Obj("answer" -> "ok"), Map("e-1" -> Obj("proof" -> true)))
    assert(
      store
        .transition(
          "caller",
          "j-x",
          StoredJobState.Running,
          StoredJobState.Succeeded,
          now.plusSeconds(2),
          Some(complete)
        )
        .isInstanceOf[TransitionResult.Updated]
    )
    assertEquals(
      store.transition(
        "caller",
        "j-x",
        StoredJobState.Running,
        StoredJobState.Failed,
        now.plusSeconds(3)
      ),
      TransitionResult.Conflict
    )
    assertEquals(store.readEvidence("other", "e-1").toOption.flatten, None)
    assertEquals(store.readEvidence("caller", "e-1").toOption.flatten, Some(Obj("proof" -> true)))
  }

  test("completed result and evidence survive a new store after restart") {
    val dir = Files.createTempDirectory("service-state-restart")
    val first = new LocalServiceStateStore(dir)
    reserve(first, "r")
    first.transition(
      "caller",
      "j-r",
      StoredJobState.Queued,
      StoredJobState.Running,
      now.plusSeconds(1)
    )
    val result = StoredCompletion(Obj("value" -> 9), Map("ev-r" -> Obj("source" -> "fixture")))
    first.transition(
      "caller",
      "j-r",
      StoredJobState.Running,
      StoredJobState.Succeeded,
      now.plusSeconds(2),
      Some(result)
    )
    val restarted = new LocalServiceStateStore(dir)
    assertEquals(
      restarted.getJob("caller", "j-r").toOption.flatten.map(_.state),
      Some(StoredJobState.Succeeded)
    )
    assertEquals(
      restarted.getQuery("caller", "q-r").toOption.flatten.flatMap(_.completion).map(_.result),
      Some(Obj("value" -> 9))
    )
    assertEquals(
      restarted.readEvidence("caller", "ev-r").toOption.flatten,
      Some(Obj("source" -> "fixture"))
    )
  }

  test("evidence lookup scans all authorized successful jobs and deadline round-trips") {
    val dir = Files.createTempDirectory("service-state-evidence")
    val first = new LocalServiceStateStore(dir)
    first.reserve(
      "caller",
      "query",
      "k-one",
      digest,
      "q-one",
      "j-one",
      now,
      now.plusSeconds(86400),
      Some(now.plusSeconds(30))
    )
    first.reserve(
      "caller",
      "query",
      "k-two",
      "b" * 64,
      "q-two",
      "j-two",
      now,
      now.plusSeconds(86400),
      Some(now.plusSeconds(60))
    )
    Vector("j-one", "j-two").foreach { id =>
      first.transition(
        "caller",
        id,
        StoredJobState.Queued,
        StoredJobState.Running,
        now.plusSeconds(1)
      )
    }
    first.transition(
      "caller",
      "j-one",
      StoredJobState.Running,
      StoredJobState.Succeeded,
      now.plusSeconds(2),
      Some(StoredCompletion(Obj("answer" -> 1), Map("ev-one" -> Obj("x" -> 1))))
    )
    first.transition(
      "caller",
      "j-two",
      StoredJobState.Running,
      StoredJobState.Succeeded,
      now.plusSeconds(2),
      Some(StoredCompletion(Obj("answer" -> 2), Map("ev-two" -> Obj("x" -> 2))))
    )
    val restarted = new LocalServiceStateStore(dir)
    assertEquals(restarted.readEvidence("caller", "ev-two").toOption.flatten, Some(Obj("x" -> 2)))
    assertEquals(
      restarted.getJob("caller", "j-two").toOption.flatten.flatMap(_.deadlineAt),
      Some(now.plusSeconds(60))
    )
    assertEquals(
      restarted.transition(
        "caller",
        "j-two",
        StoredJobState.Succeeded,
        StoredJobState.Failed,
        now.plusSeconds(3)
      ),
      TransitionResult.Conflict
    )
  }

  test("conflicting evidence identity cannot hide a previously completed query") {
    val dir = Files.createTempDirectory("service-state-evidence-conflict")
    val store = new LocalServiceStateStore(dir, maxEvents = 6)
    reserve(store, "old")
    store.transition(
      "caller",
      "j-old",
      StoredJobState.Queued,
      StoredJobState.Running,
      now.plusSeconds(1)
    )
    val original = Obj("source" -> "original")
    store.transition(
      "caller",
      "j-old",
      StoredJobState.Running,
      StoredJobState.Succeeded,
      now.plusSeconds(2),
      Some(StoredCompletion(Obj("answer" -> "old"), Map("ev-shared" -> original)))
    )
    assertEquals(store.readEvidence("caller", "ev-shared").toOption.flatten, Some(original))

    reserve(store, "new", "b" * 64)
    store.transition(
      "caller",
      "j-new",
      StoredJobState.Queued,
      StoredJobState.Running,
      now.plusSeconds(3)
    )
    val conflict =
      StoredCompletion(Obj("answer" -> "new"), Map("ev-shared" -> Obj("source" -> "different")))
    assertEquals(
      store.transition(
        "caller",
        "j-new",
        StoredJobState.Running,
        StoredJobState.Succeeded,
        now.plusSeconds(4),
        Some(conflict)
      ),
      TransitionResult.Conflict
    )
    assertEquals(
      store.getJob("caller", "j-new").toOption.flatten.map(_.state),
      Some(StoredJobState.Running)
    )
    assertEquals(store.readEvidence("caller", "ev-shared").toOption.flatten, Some(original))
    assert(
      store
        .transition(
          "caller",
          "j-new",
          StoredJobState.Running,
          StoredJobState.Failed,
          now.plusSeconds(5)
        )
        .isInstanceOf[TransitionResult.Updated]
    )
    assertEquals(store.readEvidence("caller", "ev-shared").toOption.flatten, Some(original))
  }

  test("synthetic Phase 10 read fixture exposes bounded Ada and Babbage evidence") {
    val fixture = new Phase10SyntheticReadFixture
    val deadline = Instant.now().plusSeconds(60)
    val candidateResult = fixture.candidates("Ada", fixture.window, fixture.runId, 2)
    assert(candidateResult.isInstanceOf[BoundedRead.Found[?]])
    candidateResult match {
      case BoundedRead.Found(values, provenance, complete) =>
        assert(complete)
        assertEquals(values.map(_.displayName), Vector("Synthetic Ada Lovelace"))
        assertEquals(values.head.decisionStatus, "Accepted")
        assert(values.head.decisionProvenanceRef.exists(_.startsWith("synthetic-fixture://")))
        assertEquals(provenance.runId, fixture.runId)
      case _ => fail("synthetic Ada candidate was not available")
    }
    assert(edu.uic.scholarchain.core.Identifiers.validRun(fixture.runId))
    assert(
      fixture
        .candidates("Babbage", fixture.window, fixture.runId, 2)
        .isInstanceOf[BoundedRead.Found[?]]
    )
    fixture.candidates(fixture.adaId, fixture.window, fixture.runId, 2) match {
      case BoundedRead.Found(values, _, true) =>
        assertEquals(values.map(_.researcherId), Vector(fixture.adaId))
        assertEquals(values.head.decisionStatus, "Accepted")
      case _ => fail("canonical researcher ID did not resolve to its synthetic candidate")
    }
    assert(
      fixture
        .rank(
          edu.uic.scholarchain.core.CollaborationMetric.PublicationCount,
          fixture.window,
          fixture.runId,
          2,
          None,
          None,
          None,
          deadline
        )
        .isInstanceOf[BoundedRead.Found[?]]
    )
    assert(
      fixture
        .rank(
          edu.uic.scholarchain.core.CollaborationMetric.PublicationCount,
          fixture.window,
          fixture.runId,
          2,
          Some("physics"),
          None,
          None,
          deadline
        )
        .isInstanceOf[BoundedRead.Failed]
    )
    assert(
      fixture
        .shortestPath(
          fixture.adaId,
          fixture.babbageId,
          fixture.window,
          fixture.runId,
          2,
          10,
          deadline
        )
        .isInstanceOf[BoundedRead.Found[?]]
    )
    assertEquals(
      fixture.shortestPath(
        "researcher:semantic-scholar:unknown",
        fixture.babbageId,
        fixture.window,
        fixture.runId,
        2,
        10,
        deadline
      ),
      BoundedRead.Missing
    )
    assertEquals(
      fixture.neighbors(
        "researcher:semantic-scholar:unknown",
        fixture.window,
        fixture.runId,
        10,
        deadline
      ),
      BoundedRead.Missing
    )
  }

  test("event and byte caps reject additional writes without overwriting committed state") {
    val dir = Files.createTempDirectory("service-state-cap")
    val store =
      new LocalServiceStateStore(dir, maxEvents = 3, maxBytes = 100000, maxEventBytes = 1024)
    assert(reserve(store, "one").isInstanceOf[ReserveResult.Created])
    assertEquals(reserve(store, "two"), ReserveResult.Capacity)
    assertEquals(reserve(store, "one", "c" * 64), ReserveResult.Conflict)
    assert(
      store
        .transition(
          "caller",
          "j-one",
          StoredJobState.Queued,
          StoredJobState.Running,
          now.plusSeconds(1)
        )
        .isInstanceOf[TransitionResult.Updated]
    )
    val completion = StoredCompletion(Obj("done" -> true), Map("ev-one" -> Obj("proof" -> "ok")))
    assert(
      store
        .transition(
          "caller",
          "j-one",
          StoredJobState.Running,
          StoredJobState.Succeeded,
          now.plusSeconds(2),
          Some(completion)
        )
        .isInstanceOf[TransitionResult.Updated]
    )
    assertEquals(
      store.getJob("caller", "j-one").toOption.flatten.map(_.state),
      Some(StoredJobState.Succeeded)
    )
    assert(reserve(store, "one").isInstanceOf[ReserveResult.Replay])
  }

  test("readiness distinguishes valid reads from insufficient write capacity without writing") {
    val dir = Files.createTempDirectory("service-state-ready")
    val store = new LocalServiceStateStore(dir, maxEvents = 3, maxBytes = 10L * 1024 * 1024)
    assertEquals(store.readiness(forWrites = false), Right(true))
    assertEquals(store.readiness(forWrites = true), Right(true))
    reserve(store, "ready")
    assertEquals(store.readiness(forWrites = false), Right(true))
    assertEquals(store.readiness(forWrites = true), Right(false))
  }

  test("byte admission preserves space for an outstanding job to terminalize") {
    val dir = Files.createTempDirectory("service-state-byte-credit")
    val store =
      new LocalServiceStateStore(dir, maxEvents = 10, maxBytes = 1600, maxEventBytes = 512)
    assert(reserve(store, "byte-one").isInstanceOf[ReserveResult.Created])
    assertEquals(reserve(store, "byte-two"), ReserveResult.Capacity)
    assert(
      store
        .transition(
          "caller",
          "j-byte-one",
          StoredJobState.Queued,
          StoredJobState.Running,
          now.plusSeconds(1)
        )
        .isInstanceOf[TransitionResult.Updated]
    )
    val done = StoredCompletion(Obj("done" -> true), Map.empty[String, Value])
    assert(
      store
        .transition(
          "caller",
          "j-byte-one",
          StoredJobState.Running,
          StoredJobState.Succeeded,
          now.plusSeconds(2),
          Some(done)
        )
        .isInstanceOf[TransitionResult.Updated]
    )
  }

  test("separate JVM restart reads completed result and replays original reservation") {
    val dir = Files.createTempDirectory("service-state-process-restart")
    try {
      finishChild(startChild(dir, "complete"))
      finishChild(startChild(dir, "verify"))
      val store = new LocalServiceStateStore(dir)
      assertEquals(
        store.getQuery("caller", "q-process").toOption.flatten.map(_.jobId),
        Some("j-process")
      )
      assertEquals(
        store.readEvidence("caller", "ev-process").toOption.flatten,
        Some(Obj("source" -> "separate-jvm"))
      )
      assertEquals(committedEventCount(dir), 3)
    } finally deleteTree(dir)
  }

  test("separate JVM same-key race creates one reservation under a shared count cap") {
    val dir = Files.createTempDirectory("service-state-process-race")
    val barrier = dir.resolve("start")
    val workers = Vector("worker-a", "worker-b")
    var children = Vector.empty[Process]
    try {
      children = workers.map(worker => startChild(dir, "race", worker, barrier.toString))
      val ready = workers.map(worker => dir.resolve(worker + ".ready"))
      val readyUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
      while (!ready.forall(path => Files.exists(path)) && System.nanoTime() < readyUntil)
        Thread.sleep(5L)
      assert(
        ready.forall(path => Files.exists(path)),
        "child JVMs did not reach the reserve barrier"
      )
      Files.createFile(barrier)
      children.foreach(finishChild(_))
      val outcomes = workers.map(worker =>
        Files.readString(dir.resolve(worker + ".result"), StandardCharsets.UTF_8).trim.split("\\|")
      )
      assertEquals(outcomes.count(_(0) == "Created"), 1)
      assertEquals(outcomes.count(_(0) == "Replay"), 1)
      assertEquals(outcomes.map(_(1)).distinct.size, 1)
      assertEquals(outcomes.map(_(2)).distinct.size, 1)
      assertEquals(committedEventCount(dir), 1)
      val store = new LocalServiceStateStore(dir, maxEvents = 3)
      assertEquals(
        store.getQuery("caller", outcomes.head(1)).toOption.flatten.map(_.state),
        Some(StoredJobState.Queued)
      )
      val replay = store.reserve(
        "caller",
        "query",
        "race-key",
        digest,
        "q-replay",
        "j-replay",
        now.plusSeconds(1),
        now.plusSeconds(3600)
      )
      assertEquals(
        replay,
        ReserveResult.Replay(store.getQuery("caller", outcomes.head(1)).toOption.flatten.get)
      )
      assertEquals(
        store.getJob("caller", outcomes.head(2)).toOption.flatten.map(_.queryId),
        Some(outcomes.head(1))
      )
      assertEquals(
        store.reserve(
          "caller",
          "query",
          "race-extra-key",
          digest,
          "q-extra",
          "j-extra",
          now,
          now.plusSeconds(3600)
        ),
        ReserveResult.Capacity
      )
    } finally {
      children.foreach(p => if (p.isAlive) p.destroyForcibly())
      children.foreach(_.waitFor(2, TimeUnit.SECONDS))
      deleteTree(dir)
    }
  }

  private def deleteTree(directory: Path): Unit = {
    val paths = Files.walk(directory)
    try
      paths.sorted(java.util.Comparator.reverseOrder()).forEach(path => Files.deleteIfExists(path))
    finally paths.close()
  }

  private def committedEventCount(directory: Path): Int = {
    val stream = Files.newDirectoryStream(directory, "*.json")
    try stream.iterator().asScala.size
    finally stream.close()
  }
}

private[storage] object LocalServiceStateProcessHelper {
  private val now = Instant.parse("2026-01-01T00:00:00Z")
  private val digest = "a" * 64

  def main(args: Array[String]): Unit = {
    val directory = Paths.get(args(0))
    val store =
      if (args.lift(1).contains("race")) new LocalServiceStateStore(directory, maxEvents = 3)
      else new LocalServiceStateStore(directory)
    args(1) match {
      case "complete" =>
        val reservation = store.reserve(
          "caller",
          "query",
          "process-key",
          digest,
          "q-process",
          "j-process",
          now,
          now.plusSeconds(3600),
          Some(now.plusSeconds(30))
        )
        require(reservation.isInstanceOf[ReserveResult.Created])
        require(
          store
            .transition(
              "caller",
              "j-process",
              StoredJobState.Queued,
              StoredJobState.Running,
              now.plusSeconds(1)
            )
            .isInstanceOf[TransitionResult.Updated]
        )
        val completion = StoredCompletion(
          Obj("answer" -> "persisted"),
          Map("ev-process" -> Obj("source" -> "separate-jvm"))
        )
        require(
          store
            .transition(
              "caller",
              "j-process",
              StoredJobState.Running,
              StoredJobState.Succeeded,
              now.plusSeconds(2),
              Some(completion),
              Some("complete")
            )
            .isInstanceOf[TransitionResult.Updated]
        )
      case "verify" =>
        val reservation = store.getJob("caller", "j-process").toOption.flatten.get
        require(reservation.state == StoredJobState.Succeeded)
        require(reservation.completion.exists(_.result == Obj("answer" -> "persisted")))
        require(
          store
            .readEvidence("caller", "ev-process")
            .toOption
            .flatten
            .contains(Obj("source" -> "separate-jvm"))
        )
        require(reservation.deadlineAt.contains(now.plusSeconds(30)))
        require(
          store
            .reserve(
              "caller",
              "query",
              "process-key",
              digest,
              "q-duplicate",
              "j-duplicate",
              now.plusSeconds(3),
              now.plusSeconds(3600)
            )
            .isInstanceOf[ReserveResult.Replay]
        )
      case "race" =>
        val worker = args(2)
        val barrier = Paths.get(args(3))
        Files.createFile(directory.resolve(worker + ".ready"))
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (!Files.exists(barrier) && System.nanoTime() < deadline) Thread.sleep(5L)
        require(Files.exists(barrier), "cross-process reserve barrier timed out")
        val result = store.reserve(
          "caller",
          "query",
          "race-key",
          digest,
          s"q-$worker",
          s"j-$worker",
          now,
          now.plusSeconds(3600)
        )
        val line = result match {
          case ReserveResult.Created(value) => s"Created|${value.queryId}|${value.jobId}"
          case ReserveResult.Replay(value)  => s"Replay|${value.queryId}|${value.jobId}"
          case other => throw new IllegalStateException(s"reserve failed: $other")
        }
        Files.writeString(directory.resolve(worker + ".result"), line, StandardCharsets.UTF_8)
      case other => throw new IllegalArgumentException(s"unknown process mode: $other")
    }
  }
}
