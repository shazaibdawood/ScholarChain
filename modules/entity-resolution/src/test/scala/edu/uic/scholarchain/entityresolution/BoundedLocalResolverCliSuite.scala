package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.zip.GZIPOutputStream
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import upickle.default.*

class BoundedLocalResolverCliSuite extends FunSuite {
  private val runId = "run-00000000-0000-4000-8000-000000000001"
  private val policyText =
    """policyVersion = "fixture-policy-v1"
      |featureVersion = "fixture-features-v1"
      |acceptedThreshold = 0.90
      |rejectedThreshold = 0.30
      |adjudicationBand = 0.10
      |maxAdjudicationCases = 0
      |maxRetries = 0
      |maxGlobalRequests = 0
      |maxResponseBytes = 1024
      |minAdjudicationBand = 0.0
      |maxAdjudicationBand = 0.10
      |""".stripMargin

  private def withRoot[A](f: Path => A): A = {
    val root = Files.createTempDirectory("phase5-bounded-cli-")
    try f(root)
    finally {
      val walk = Files.walk(root)
      try walk.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(Files.deleteIfExists(_))
      finally walk.close()
    }
  }

  private def provenance(id: String): Provenance = Provenance(
    SourceType.Dblp, "phase5-bounded-cli-test", id, "fixture-snapshot", None,
    Schema.Current, runId, "synthetic-actual-schema-fixture", "fixture-policy-v1",
    Vector.empty, Instant.parse("2026-11-26T12:00:00Z").toString
  )

  private def args(input: Path, output: Path, policy: Path, overrides: Map[String, String] = Map.empty): Array[String] = {
    val base = Map(
      "--input" -> input.toString,
      "--output" -> output.toString,
      "--policy" -> policy.toString,
      "--run-id" -> runId,
      "--max-uncompressed-bytes" -> "1048576",
      "--max-records" -> "100",
      "--max-files" -> "10",
      "--max-output-bytes" -> "1048576"
    ) ++ overrides
    base.toVector.flatMap { case (k, v) => Vector(k, v) }.toArray
  }

  private def writeGzip(path: Path, content: String): Unit = {
    Files.createDirectories(path.getParent)
    val out = new GZIPOutputStream(Files.newOutputStream(path))
    try out.write(content.getBytes(StandardCharsets.UTF_8)) finally out.close()
  }

  private def graph(root: Path): Path = {
    val graph = root.resolve("graph-export")
    val left = Identifiers.researcher("scholarchain", None, "fixture", "left")
    val right = Identifiers.researcher("scholarchain", None, "fixture", "right")
    val candidates = Vector("feature-v1", "feature-v2").map { feature =>
      MatchCandidate(
        Identifiers.candidateId(MatchEntityType.Researcher, left, right, "fixture-policy-v1", feature),
        MatchEntityType.Researcher, left, right, None, None, None, None, Map.empty,
        feature, "fixture-policy-v1", provenance(feature)
      )
    }
    writeGzip(
      graph.resolve("schema_version=1/kind=match-candidate/part-00000.jsonl.gz"),
      candidates.map(write(_)).mkString("", "\n", "\n")
    )
    val workId = Identifiers.work("dblp", "fixture-work-1")
    val work = WorkRecord(
      workId, SourceType.Dblp, "fixture-work-1", "A valid fixture title", "a valid fixture title",
      Some(2020), None, None, None, Vector.empty, None, provenance("fixture-work-1")
    )
    writeGzip(
      graph.resolve("schema_version=1/kind=work/part-00000.jsonl.gz"),
      write(work) + "\n"
    )
    graph
  }

  private def policy(root: Path): Path = {
    val path = root.resolve("policy.conf")
    Files.writeString(path, policyText, StandardCharsets.UTF_8)
    path
  }

  test("bounded CLI reuses typed Phase4 context, frozen policy and resolver output with aliases") {
    withRoot { root =>
      val input = graph(root)
      val policyPath = policy(root)
      val output = root.resolve("resolution.json")
      val result = BoundedLocalResolverCli.run(args(input, output, policyPath))
      assert(result.isRight, result.left.toOption.getOrElse("bounded CLI failed"))
      val summary = result.toOption.get
      assertEquals(summary.runId, runId)
      assert(summary.records > 0)
      assert(summary.bytes > 0)
      assert(summary.outputBytes > 0)
      assert(Files.exists(output))
      val parsed = read[CliResolutionOutput](Files.readString(output))
      assertEquals(parsed.runId, runId)
      assertEquals(parsed.policyVersion, "fixture-policy-v1")
      assertEquals(parsed.originalCandidates.size, 2)
      assertEquals(parsed.retainedCandidates.size, 1)
      assert(parsed.candidateAliases.values.exists(_.size == 2))
      assert(parsed.unresolved.nonEmpty)
    }
  }

  test("explicit measured byte, record, file, and serialized output bounds fail closed") {
    withRoot { root =>
      val input = graph(root)
      val policyPath = policy(root)
      val output = root.resolve("resolution.json")
      assert(BoundedLocalResolverCli.run(args(input, output, policyPath,
        Map("--max-uncompressed-bytes" -> "1"))).isLeft)
      assert(BoundedLocalResolverCli.run(args(input, output, policyPath,
        Map("--max-records" -> "1"))).isLeft)
      val fileBound = BoundedLocalResolverCli.run(args(input, output, policyPath,
        Map("--max-files" -> "1")))
      assertEquals(fileBound.left.toOption, Some("input-file-bound-exceeded:2:maxFiles=1"))
      assert(BoundedLocalResolverCli.run(args(input, output, policyPath,
        Map("--max-output-bytes" -> "1"))).isLeft)
      assert(!Files.exists(output))
    }
  }

  test("unsafe limits, malformed option sets, and existing outputs are refused") {
    withRoot { root =>
      val input = graph(root)
      val policyPath = policy(root)
      val output = root.resolve("resolution.json")
      assert(BoundedLocalResolverCli.run(args(input, output, policyPath,
        Map("--max-records" -> "1000001"))).isLeft)
      assert(BoundedLocalResolverCli.run(args(input, output, policyPath).dropRight(2)).isLeft)
      Files.writeString(output, "preserve", StandardCharsets.UTF_8)
      assert(BoundedLocalResolverCli.run(args(input, output, policyPath)).isLeft)
      assertEquals(Files.readString(output), "preserve")
    }
  }
}
