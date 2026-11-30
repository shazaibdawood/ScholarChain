package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import munit.FunSuite
import ujson.*

/** Uses the committed Phase 6 producer fixture, with a synthetic one-file proof projection. */
final class PublishedPhase6RunLoaderSuite extends FunSuite {
  private val bucket = "phase13-proof-fixture"
  private val prefix = "published/run-7d0441a3/"
  private val manifestBytes = "synthetic source manifest receipt\n".getBytes(StandardCharsets.UTF_8)
  private val manifestRef = SourceReference(
    s"s3://$bucket/$prefix/manifests/run.json",
    "source-v1",
    Hashing.sha256(manifestBytes),
    manifestBytes.length.toLong
  )
  private val fixtureKey = prefix + "normalized.json"

  private def committedFixture(): Value = {
    var directory = Path.of(System.getProperty("user.dir")).toAbsolutePath.normalize()
    val relative = Path.of("tests", "phase7", "fixtures", "acquired-connected-phase6.json")
    var found: Option[Path] = None
    while (found.isEmpty && directory != null) {
      val candidate = directory.resolve(relative)
      if (Files.isRegularFile(candidate)) found = Some(candidate)
      else directory = directory.getParent
    }
    val path = found.getOrElse(
      throw new IllegalStateException(
        "committed Phase 6 fixture is unavailable from test working directory"
      )
    )
    ujson.read(Files.readString(path, StandardCharsets.UTF_8))
  }

  private def runOf(value: Value): RunProvenance = {
    val run = value("run")
    RunProvenance(
      run("runId").str,
      run("sourceSnapshot").str,
      run("policyVersion").str,
      run.obj.get("windowLabel").filter(_ != Null).map(_.str),
      run.obj.get("windowStart").filter(_ != Null).map(_.num.toInt),
      run.obj.get("windowEnd").filter(_ != Null).map(_.num.toInt),
      run("sourceHash").str,
      run("identityResolutionHash").str,
      run("policyHash").str,
      run("codeHash").str,
      run("buildHash").str
    )
  }

  private final case class Prepared(
      bytes: Array[Byte],
      run: RunProvenance,
      proof: Phase6SourceProof,
      binding: PublishedPhase6RunBinding
  )
  private def prepared(): Prepared = {
    val root = committedFixture()
    root("relations").arr.foreach(relation => relation("sourceArtifacts") = Arr())
    val original = root("sourceProof")
    val file = Obj(
      "path" -> "manifests/run.json",
      "bytes" -> manifestBytes.length,
      "sha256" -> manifestRef.sha256
    )
    original("files") = Arr(file)
    val proof = Phase6SourceProof(
      original("evidenceRun").str,
      original("runId").str,
      original("bindingFileSha256").str,
      original("relationInventorySha256").str,
      original("artifactInventorySha256").str,
      original("storageAuditSha256").str,
      Vector(InputFileDigest("manifests/run.json", manifestBytes.length.toLong, manifestRef.sha256))
    )
    val normalized = ujson.write(root).getBytes(StandardCharsets.UTF_8)
    val run = runOf(root)
    val hash = Hashing.sha256(normalized)
    val manifest = S3ObjectManifest(
      fixtureKey,
      "fixture-v1",
      hash,
      normalized.length.toLong,
      run,
      Vector(manifestRef)
    )
    val binding = PublishedPhase6RunBinding(
      bucket,
      prefix,
      manifest,
      hash,
      run,
      proof,
      Map("manifests/run.json" -> manifestRef),
      normalized.length.toLong + 1,
      manifestBytes.length.toLong + 1
    )
    Prepared(normalized, run, proof, binding)
  }

  private final class FakeS3(p: Prepared, clock: () => Long) extends StartupDeadlineS3Transport {
    var seenDeadlines = Vector.empty[Long]
    var calls = Vector.empty[(String, String)]
    var afterRead: () => Unit = () => ()
    private val exactObjects = Map(
      (p.binding.fixture.key, p.binding.fixture.versionId) -> p.bytes
    ) ++ p.binding.proofObjectsByPath.valuesIterator.map { ref =>
      (ref.uri.stripPrefix(s"s3://$bucket/"), ref.versionId) -> manifestBytes
    }
    def head(key: String): Option[ExistingObject] = throw new AssertionError(
      "published loader must not inspect latest-object metadata"
    )
    def putIfAbsent(
        key: String,
        bytes: Array[Byte],
        metadata: Map[String, String]
    ): PutObjectResult =
      throw new AssertionError("published loader is read-only")
    def get(key: String, versionId: String): Array[Byte] = getUntil(key, versionId, Long.MaxValue)
    def getUntil(key: String, versionId: String, deadlineEpochMillis: Long): Array[Byte] = {
      calls :+= (key -> versionId)
      seenDeadlines :+= deadlineEpochMillis
      val bytes = exactObjects.getOrElse(
        key -> versionId,
        throw new IllegalArgumentException("unexpected object binding")
      )
      afterRead()
      bytes.clone()
    }
  }

  test(
    "published projection verifies fixture plus exact versioned proof under one startup deadline"
  ) {
    val p = prepared()
    var now = 1000L
    val s3 = new FakeS3(p, () => now)
    val result = PublishedPhase6RunLoader.load(p.binding, s3, () => now)
    assertEquals(result.run, p.run)
    val proofObjectCalls = p.binding.proofObjectsByPath.valuesIterator
      .map(ref => ref.uri.stripPrefix(s"s3://$bucket/") -> ref.versionId)
      .toVector
    assertEquals(
      s3.calls,
      Vector((p.binding.fixture.key -> p.binding.fixture.versionId)) ++ proofObjectCalls
    )
    assert(s3.seenDeadlines.forall(_ == 121000L))
  }

  test("missing, mismatched, escaped and aggregate-over-cap proof bindings fail before reads") {
    val p = prepared()
    intercept[IllegalArgumentException](p.binding.copy(proofObjectsByPath = Map.empty))
    intercept[IllegalArgumentException](
      p.binding.copy(expectedRun = p.run.copy(runId = "run-other"))
    )
    intercept[IllegalArgumentException](p.binding.copy(maxTotalReadBytes = 1L))
    intercept[IllegalArgumentException](InputFileDigest("../outside", 0L, "a" * 64))
    val modified = p.binding.copy(proofObjectsByPath =
      Map("manifests/run.json" -> manifestRef.copy(uri = s"s3://$bucket/elsewhere/run.json"))
    )
    intercept[IllegalArgumentException](
      PublishedPhase6RunLoader.load(modified, new FakeS3(p, () => 1000L), () => 1000L)
    )
  }

  test("one aggregate deadline is passed to every version read and elapsed reads fail") {
    val p = prepared()
    var now = 5000L
    val s3 = new FakeS3(p, () => now)
    s3.afterRead = () => { now = 125001L }
    intercept[IllegalArgumentException](PublishedPhase6RunLoader.load(p.binding, s3, () => now))
    assert(s3.seenDeadlines.nonEmpty && s3.seenDeadlines.forall(_ == 125000L))
  }
}
