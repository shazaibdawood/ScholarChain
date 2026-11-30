package edu.uic.scholarchain.entityresolution

import munit.FunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Spliterator
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Consumer
import java.util.stream.{Stream, StreamSupport}

/** Independent adversarial coverage for bounded Phase 4 file discovery. */
final class Phase11DiscoveryBoundarySuite extends FunSuite {
  private final case class ObservedWalk(
      stream: Stream[Path],
      consumed: AtomicInteger,
      closed: AtomicInteger
  )

  private def fixture(): (Path, Vector[Path]) = {
    val root = Files.createTempDirectory("phase11-discovery-")
    val paths = Vector("a.json", "b.json", "c.json").map { name =>
      val path = root.resolve(name)
      Files.writeString(path, "{}\n", StandardCharsets.UTF_8)
      path
    }
    (root, paths)
  }

  private def observed(
      paths: IterableOnce[Path],
      poisonAfter: Option[Int] = None
  ): ObservedWalk = {
    val consumed = new AtomicInteger(0)
    val closed = new AtomicInteger(0)
    val iterator = paths.iterator
    val spliterator = new Spliterator[Path] {
      override def tryAdvance(action: Consumer[? >: Path]): Boolean = {
        val n = consumed.get()
        if (poisonAfter.contains(n))
          throw new AssertionError(s"traversal advanced beyond budget at $n")
        if (!iterator.hasNext) false
        else {
          action.accept(iterator.next())
          consumed.incrementAndGet()
          true
        }
      }
      override def trySplit(): Spliterator[Path] = null
      override def estimateSize(): Long = Long.MaxValue
      override def characteristics(): Int = Spliterator.ORDERED
    }
    val stream = StreamSupport.stream(spliterator, false).onClose(() => closed.incrementAndGet())
    ObservedWalk(stream, consumed, closed)
  }

  private def json(path: Path): String = s"${path.toAbsolutePath.normalize()}"

  test("exact eligible file limit succeeds; one over reports the typed count and closes walk") {
    val (root, paths) = fixture()
    try {
      val exact = observed(paths.take(2))
      val accepted = Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 2, _ => exact.stream)
      assert(accepted.isRight)
      assertEquals(accepted.toOption.get.sourceRecords.map(_.sourcePath), paths.take(2).map(json))
      assertEquals(exact.consumed.get(), 2)
      assertEquals(exact.closed.get(), 1)

      val over = observed(paths)
      val rejected = Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 2, _ => over.stream)
      assertEquals(rejected, Left("file-bound-exceeded:3:maxFiles=2"))
      assertEquals(over.consumed.get(), 3)
      assertEquals(over.closed.get(), 1)
    } finally {
      paths.foreach(Files.deleteIfExists)
      Files.deleteIfExists(root)
    }
  }

  test("one file budget is shared across roots and stops at the first global excess") {
    val (firstRoot, first) = fixture()
    val (secondRoot, second) = fixture()
    val thirdRoot = firstRoot.resolve("missing-third-root")
    try {
      val firstWalk = observed(first.take(2))
      val secondWalk = observed(second.take(1))
      var thirdRootWalks = 0
      val result = Phase4Loader.loadArtifactsWithWalk(
        Seq(firstRoot, secondRoot, thirdRoot),
        4096,
        20,
        2,
        p =>
          if (p == firstRoot) firstWalk.stream
          else if (p == secondRoot) secondWalk.stream
          else { thirdRootWalks += 1; observed(Vector.empty).stream }
      )
      assertEquals(result, Left("file-bound-exceeded:3:maxFiles=2"))
      assertEquals(firstWalk.consumed.get(), 2)
      assertEquals(firstWalk.closed.get(), 1)
      assertEquals(secondWalk.consumed.get(), 1)
      assertEquals(secondWalk.closed.get(), 1)
      assertEquals(thirdRootWalks, 0)
    } finally {
      (first ++ second).foreach(Files.deleteIfExists)
      Files.deleteIfExists(firstRoot)
      Files.deleteIfExists(secondRoot)
    }
  }

  test("zero limit accepts ignored and empty traversal but rejects first eligible file") {
    val (root, paths) = fixture()
    val hidden = Files.writeString(root.resolve(".skip.json"), "{}\n")
    val wrongSuffix = Files.writeString(root.resolve("ignored.txt"), "{}\n")
    val successWalk = observed(Vector(root, hidden, wrongSuffix))
    val emptyWalk = observed(Vector.empty)
    val rejectWalk = observed(Vector(paths.head))
    try {
      val ok = Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 0, _ => successWalk.stream)
      assert(ok.isRight)
      assertEquals(successWalk.closed.get(), 1)
      assert(
        Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 0, _ => emptyWalk.stream).isRight
      )
      assertEquals(emptyWalk.consumed.get(), 0)
      assertEquals(emptyWalk.closed.get(), 1)
      val over = Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 0, _ => rejectWalk.stream)
      assertEquals(over, Left("file-bound-exceeded:1:maxFiles=0"))
      assertEquals(rejectWalk.consumed.get(), 1)
      assertEquals(rejectWalk.closed.get(), 1)
    } finally {
      Files.deleteIfExists(hidden)
      Files.deleteIfExists(wrongSuffix)
      paths.foreach(Files.deleteIfExists)
      Files.deleteIfExists(root)
    }
  }

  test("large lazy traversal stops on exactly limit plus one without probing its poisoned tail") {
    val (root, paths) = fixture()
    try {
      val generatedTail = new AtomicInteger(0)
      val lazyTail = Iterator.continually {
        generatedTail.incrementAndGet()
        paths(0)
      }
      val prefix = Iterator(paths(2), paths(1), paths(0))
      val walk = observed(prefix ++ lazyTail, Some(3))
      val result = Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 2, _ => walk.stream)
      assertEquals(result, Left("file-bound-exceeded:3:maxFiles=2"))
      assertEquals(walk.consumed.get(), 3)
      assertEquals(generatedTail.get(), 0)
      assertEquals(walk.closed.get(), 1)
    } finally {
      paths.foreach(Files.deleteIfExists)
      Files.deleteIfExists(root)
    }
  }

  test("public Files.walk path is bounded and explicit files retain suffix and hidden semantics") {
    val (root, paths) = fixture()
    val explicit = Files.writeString(root.resolve(".explicit.bin"), "{}\n")
    try {
      assertEquals(
        Phase4Loader.loadArtifacts(Seq(root), 4096, 20, 2),
        Left("file-bound-exceeded:3:maxFiles=2")
      )
      val explicitResult = Phase4Loader.loadArtifacts(Seq(explicit), 4096, 20, 1)
      assertEquals(
        explicitResult.toOption.get.sourceRecords.map(_.sourcePath),
        Vector(json(explicit))
      )
      assertEquals(
        Phase4Loader.loadArtifacts(Seq(paths.head), maxBytes = 1, maxRecords = 20, maxFiles = 1),
        Left(s"byte-bound-exceeded:${paths.head}:0:maxBytes=1")
      )
      assertEquals(
        Phase4Loader.loadArtifacts(Seq(paths.head), maxBytes = 4096, maxRecords = 0, maxFiles = 1),
        Left(s"record-bound-exceeded:${paths.head}:1:maxRecords=0")
      )

      val input = observed(Vector(paths(1), paths(0)))
      val ordered = Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 2, _ => input.stream)
      assertEquals(ordered.toOption.get.sourceRecords.map(_.sourcePath), paths.take(2).map(json))
      assertEquals(input.closed.get(), 1)
    } finally {
      Files.deleteIfExists(explicit)
      paths.foreach(Files.deleteIfExists)
      Files.deleteIfExists(root)
    }
  }

  test("duplicate roots count globally and iterator exceptions still close the opened stream") {
    val (root, paths) = fixture()
    try {
      val duplicate = Phase4Loader.loadArtifactsWithWalk(
        Seq(paths.head, paths.head),
        4096,
        20,
        1,
        _ => throw new AssertionError("explicit files must not be walked")
      )
      assertEquals(duplicate, Left("file-bound-exceeded:2:maxFiles=1"))

      val broken = observed(paths, Some(1))
      val error = Phase4Loader.loadArtifactsWithWalk(Seq(root), 4096, 20, 2, _ => broken.stream)
      assert(error.isLeft)
      assertEquals(broken.consumed.get(), 1)
      assertEquals(broken.closed.get(), 1)
    } finally {
      paths.foreach(Files.deleteIfExists)
      Files.deleteIfExists(root)
    }
  }
}
