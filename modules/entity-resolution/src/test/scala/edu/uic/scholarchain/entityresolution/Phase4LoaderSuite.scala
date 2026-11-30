package edu.uic.scholarchain.entityresolution

import munit.FunSuite
import java.nio.charset.StandardCharsets
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{Files, Path}
import java.nio.file.StandardOpenOption
import java.util.Spliterator
import java.util.function.Consumer
import java.util.stream.{Stream, StreamSupport}
import java.lang.reflect.{InvocationHandler, Method, Proxy}

class Phase4LoaderSuite extends FunSuite {
  private def repoRoot: Path = {
    var current: Path = Path.of("").toAbsolutePath.normalize()
    while (
      current != null && !(Files
        .exists(current.resolve("build.sbt")) && Files.isDirectory(current.resolve("modules/core")))
    ) current = current.getParent
    assert(current != null, "repository root with build.sbt and modules/core is required")
    current
  }

  private def tempFile(lines: String*): Path = {
    val p = Files.createTempFile("phase4-loader-", ".jsonl")
    Files.write(p, lines.mkString("\n").getBytes(StandardCharsets.UTF_8)); p
  }

  private def observedWalk(
      entries: Vector[Path],
      consumed: Array[Int],
      closed: Array[Int],
      throwAt: Option[Int] = None,
      poisonAfter: Option[Int] = None
  ): Path => Stream[Path] = _ => {
    val spliterator = new Spliterator[Path] {
      private var index = 0
      override def tryAdvance(action: Consumer[? >: Path]): Boolean = {
        if (poisonAfter.exists(consumed(0) >= _))
          throw IllegalStateException("stream consumed past first excess")
        if (throwAt.contains(index)) throw IllegalStateException("injected iterator failure")
        if (index >= entries.size) false
        else {
          val value = entries(index); index += 1; consumed(0) += 1
          action.accept(value); true
        }
      }
      override def trySplit(): Spliterator[Path] = null
      override def estimateSize(): Long = Long.MaxValue
      override def characteristics(): Int = Spliterator.ORDERED
    }
    StreamSupport.stream(spliterator, false).onClose(() => closed(0) += 1)
  }

  test("file budget accepts exact limit and reports first excess across roots") {
    val rootA = Files.createTempDirectory("phase4-walk-a-")
    val rootB = Files.createTempDirectory("phase4-walk-b-")
    val a = Files.writeString(rootA.resolve("a.jsonl"), "{}")
    val b = Files.writeString(rootB.resolve("b.jsonl"), "{}")
    val exact = Phase4Loader.loadArtifacts(Seq(rootA, rootB), maxFiles = 2)
    assert(exact.isRight)
    assertEquals(
      exact.toOption.get.sourceRecords.map(_.sourcePath),
      Vector(a, b).sortBy(_.toAbsolutePath.normalize().toString).map(_.toString)
    )

    val consumed = Array(0); val closed = Array(0)
    val result = Phase4Loader.loadArtifactsWithWalk(
      Seq(rootA, rootB),
      1024L,
      10,
      1,
      path =>
        observedWalk(
          if (path == rootA) Vector(a) else Vector(b, a),
          consumed,
          closed,
          poisonAfter = Some(2)
        )(path)
    )
    assertEquals(result.left.toOption.get, "file-bound-exceeded:2:maxFiles=1")
    assertEquals(consumed(0), 2)
    assertEquals(closed(0), 2)
  }

  test("file discovery ignores directory entries by existing suffix and basename rules") {
    val root = Files.createTempDirectory("phase4-filter-")
    val visible = Files.writeString(root.resolve("visible.json"), "{}")
    Files.writeString(root.resolve(".hidden.json"), "{}")
    Files.writeString(root.resolve("ignored.txt"), "{}")
    Files.writeString(root.resolve("_SUCCESS"), "{}")
    val empty = Files.createDirectory(root.resolve("empty.jsonl"))
    val loaded = Phase4Loader.loadArtifacts(Seq(root), maxFiles = 1)
    assert(loaded.isRight)
    assertEquals(loaded.toOption.get.sourceRecords.map(_.sourcePath), Vector(visible.toString))
    assertEquals(
      Phase4Loader.loadArtifacts(Seq(root), maxFiles = 0).left.toOption,
      Some("file-bound-exceeded:1:maxFiles=0")
    )
    assert(Files.isDirectory(empty))
  }

  test("explicit paths retain suffix and hidden-file acceptance; empty directory allows zero") {
    val root = Files.createTempDirectory("phase4-zero-")
    val empty = Files.createDirectory(root.resolve("nested"))
    assert(Phase4Loader.loadArtifacts(Seq(empty), maxFiles = 0).isRight)
    val explicit = Files.writeString(root.resolve(".explicit.bin"), "{}")
    assert(Phase4Loader.loadArtifacts(Seq(explicit), maxFiles = 1).isRight)
    assertEquals(
      Phase4Loader.loadArtifacts(Seq(explicit), maxFiles = 0).left.toOption,
      Some("file-bound-exceeded:1:maxFiles=0")
    )
  }

  test("negative loader bounds retain their typed error") {
    val root = Files.createTempDirectory("phase4-negative-bound-")
    assertEquals(
      Phase4Loader.loadArtifacts(Seq(root), maxFiles = -1).left.toOption,
      Some("invalid-loader-bounds")
    )
  }

  test("directory streams close after successful discovery and iterator failure") {
    val root = Files.createTempDirectory("phase4-close-")
    val first = Files.writeString(root.resolve("one.json"), "{}")
    val second = Files.writeString(root.resolve("two.json"), "{}")
    val consumed = Array(0); val closed = Array(0)
    assert(
      Phase4Loader
        .loadArtifactsWithWalk(
          Seq(root),
          1024L,
          10,
          2,
          observedWalk(Vector(first, second), consumed, closed)
        )
        .isRight
    )
    assertEquals(consumed(0), 2)
    assertEquals(closed(0), 1)

    val failedConsumed = Array(0); val failedClosed = Array(0)
    val failed = Phase4Loader.loadArtifactsWithWalk(
      Seq(root),
      1024L,
      10,
      2,
      observedWalk(Vector(first, second), failedConsumed, failedClosed, throwAt = Some(1))
    )
    assert(failed.isLeft)
    assertEquals(failedClosed(0), 1)

    val creationClosed = Array(0)
    val badStream = Proxy
      .newProxyInstance(
        classOf[Stream[?]].getClassLoader,
        Array(classOf[Stream[?]]),
        new InvocationHandler {
          override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
            method.getName match {
              case "iterator" => throw IllegalStateException("injected iterator creation failure")
              case "close"    => creationClosed(0) += 1; null
              case other      => throw UnsupportedOperationException(other)
            }
        }
      )
      .asInstanceOf[Stream[Path]]
    val creationFailure = Phase4Loader.loadArtifactsWithWalk(
      Seq(root),
      1024L,
      10,
      2,
      _ => badStream
    )
    assert(creationFailure.isLeft)
    assertEquals(creationClosed(0), 1)
  }

  test("malformed JSON is visible with stable file and line") {
    val p = tempFile("{\"schemaVersion\":1}", "not-json")
    val loaded = Phase4Loader.loadArtifacts(Seq(p))
    assert(loaded.isLeft)
    assert(loaded.left.toOption.exists(_.contains(s"${p}:2")))
  }

  test("record and byte bounds fail before returning partial success") {
    val p = tempFile("{}", "{}")
    val byRecords = Phase4Loader.loadArtifacts(Seq(p), maxRecords = 1)
    assert(byRecords.left.toOption.exists(_.contains("record-bound-exceeded")))
    val byBytes = Phase4Loader.loadArtifacts(Seq(p), maxBytes = 3)
    assert(byBytes.left.toOption.exists(_.contains("byte-bound-exceeded")))
  }

  test("load convenience method enforces its configured byte bound") {
    val p = tempFile("{}", "{}")
    val loaded = Phase4Loader.load(Seq(p), maxBytes = 3)
    assert(loaded.left.toOption.exists(_.contains("byte-bound-exceeded")))
  }

  test("load convenience method keeps the finite default byte bound") {
    val p = Files.createTempFile("phase4-loader-large-", ".jsonl")
    val channel = FileChannel.open(p, StandardOpenOption.WRITE)
    try {
      channel.position(64L * 1024L * 1024L)
      channel.write(ByteBuffer.wrap(Array[Byte](0x0a)))
    } finally channel.close()
    val loaded = Phase4Loader.load(Seq(p))
    assert(loaded.left.toOption.exists(_.contains("byte-bound-exceeded")))
  }

  test("repaired reducer output retains candidate and every block-report variant") {
    val root =
      repoRoot.resolve("docs/agent-runs/phase-04/repair-01/local-output/candidates-v4-order-0")
    val companion = repoRoot.resolve("tests/phase4/repair01/fixtures/candidates-v4-order-0.jsonl")
    assert(Files.exists(root), s"accepted repaired reducer output missing: $root")
    assert(Files.exists(companion), s"declared companion source fixture missing: $companion")
    val loaded = Phase4Loader.loadArtifacts(Seq(root, companion))
    assert(loaded.isRight, loaded.left.toOption.getOrElse("loader failed"))
    val result = loaded.toOption.get
    assertEquals(result.candidates.size, 5)
    assertEquals(result.sourceRecords.count(_.kind == "block-report"), 2)
    val context = Phase4Loader.typedContext(result)
    assert(context.isRight)
    val typed = context.toOption.get
    assert(typed.works.nonEmpty)
    assert(typed.mentions.exists(_.affiliations.contains("UIC")))
    assert(typed.mentions.exists(_.affiliations.contains("MIT")))
    assert(typed.blockReports.count(_.kind == "block-report") == 2)
    assert(typed.works.groupBy(_.workId).values.exists { variants =>
      variants.size >= 2 && variants.map(w => (w.title, w.year)).distinct.size >= 2
    })
  }

  test("accepted Phase 4 graph export loads all typed context counts") {
    val graph = repoRoot.resolve(
      "docs/agent-runs/phase-04/local-output/acquired/run=run-c241111a-9085-4764-a348-bbf951506d2f/snapshot=bounded-371e65562601f337/graph-export"
    )
    assert(Files.exists(graph), s"accepted Phase 4 graph export missing: $graph")
    val loaded = Phase4Loader.loadArtifacts(Seq(graph), maxFiles = 100)
    assert(loaded.isRight, loaded.left.toOption.getOrElse("loader failed"))
    val typedResult = Phase4Loader.typedContext(loaded.toOption.get)
    assert(typedResult.isRight, typedResult.left.toOption.getOrElse("typed context failed"))
    val typed = typedResult.toOption.get
    assertEquals(typed.works.size, 12)
    assertEquals(typed.metadata.size, 12)
    assertEquals(typed.profiles.size, 1)
    assertEquals(typed.exactIndex.size, 23)
    assertEquals(typed.mentions.map(_.mentionId).toSet.size, 14)
    assert(
      typed.exactIndex.exists(index => index.conflict && index.refs.nonEmpty),
      "authoritative exact-index conflict must survive loading"
    )
  }

  test("pipeline C retains opaque upstream rejects while loading typed context") {
    val graph = repoRoot.resolve(
      "docs/agent-runs/phase-04/repair-01/local-output/pipeline/run=run-04311c5f-de16-498d-9558-5910cf682682/snapshot=synthetic-repair01-v1/graph-export"
    )
    assert(Files.exists(graph), s"pipeline C graph export missing: $graph")
    val loaded = Phase4Loader.loadArtifacts(Seq(graph), maxFiles = 100)
    assert(loaded.isRight, loaded.left.toOption.getOrElse("loader failed"))
    val result = loaded.toOption.get
    assertEquals(result.sourceRecords.count(_.kind == "reject"), 8)
    val typedResult = Phase4Loader.typedContext(result)
    assert(typedResult.isRight, typedResult.left.toOption.getOrElse("typed context failed"))
    assertEquals(typedResult.toOption.get.works.size, 4)
  }
}
