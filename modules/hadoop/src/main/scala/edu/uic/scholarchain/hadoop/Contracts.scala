package edu.uic.scholarchain.hadoop

import edu.uic.scholarchain.core.*
import upickle.default.{ReadWriter, read, write}
import java.time.Instant
import java.nio.file.Path
import com.typesafe.config.ConfigFactory

@upickle.implicits.serializeDefaults(true)
final case class SourceMetadata(
    workId: String,
    source: SourceType,
    sourceRecordId: String,
    recordType: Option[String],
    urls: Vector[String],
    eeLinks: Vector[String],
    venue: Option[String],
    abstractText: Option[String],
    topics: Vector[String],
    institutions: Vector[String],
    rawIdentifiers: Map[String, String],
    provenance: Provenance,
    schemaVersion: Int = 1
) derives ReadWriter
@upickle.implicits.serializeDefaults(true)
final case class RejectRecord(
    source: String,
    sourceRecordId: Option[String],
    reason: String,
    detail: String,
    inputUri: String,
    lineNumber: Option[Long],
    provenance: Provenance,
    schemaVersion: Int = 1
) derives ReadWriter
final case class NormalizedRecord(
    work: WorkRecord,
    mentions: Vector[AuthorMention],
    metadata: SourceMetadata
) derives ReadWriter
@upickle.implicits.serializeDefaults(true)
final case class BlockEntity(
    work: Option[WorkRecord],
    mentions: Vector[AuthorMention],
    metadata: Option[SourceMetadata],
    source: String,
    provenance: Provenance,
    schemaVersion: Int = 1
) derives ReadWriter
final case class HadoopConfig(
    runId: String,
    snapshot: String,
    inputUri: String,
    outputRoot: String,
    schemaVersion: Int,
    featureVersion: String,
    policyVersion: String,
    maxBlockSize: Int,
    maxTeamSize: Int,
    partitionCount: Int,
    compression: Boolean,
    openAlexInput: String = "",
    crossrefInput: String = "",
    orcidInput: String = "",
    maxInputBytes: Long = 0L,
    maxRecords: Long = 0L,
    maxRecordBytes: Int = 0,
    splitBytes: Long = 0L,
    observedAt: String = "",
    inputManifest: String = "",
    dblpSidecar: String = "",
    openAlexSidecar: String = "",
    orcidSidecar: String = "",
    crossrefSidecar: String = "",
    frameworkName: String = "local",
    executionBinding: Option[NativeExecutionBinding] = None
) {
  require(
    Identifiers.validRun(
      runId
    ) && snapshot.nonEmpty && inputUri.nonEmpty && outputRoot.nonEmpty && schemaVersion == 1 && featureVersion.nonEmpty && policyVersion.nonEmpty && maxBlockSize > 0 && maxTeamSize > 0 && partitionCount > 0 && maxInputBytes > 0 && maxRecords > 0 && maxRecordBytes > 0 && splitBytes > 0 && observedAt.nonEmpty
  )
  java.time.Instant.parse(observedAt)
  executionBinding.foreach(b =>
    require(b.runId == runId, "binding runId does not match configured runId")
  )
  require(
    frameworkName == "local" || frameworkName == "yarn",
    "frameworkName must be local or yarn"
  )
}

/** Optional caller supplied qualification identity. Digests are validated as declarations; the
  * producer independently verifies the manifest digest before emitting this binding.
  */
final case class NativeExecutionBinding(
    sourceCommit: String,
    candidateSha256: String,
    inputManifestSha256: String,
    configSha256: String,
    executionId: String,
    runId: String
) {
  require(sourceCommit.matches("(?i)[0-9a-f]{40}"), "invalid source commit")
  require(candidateSha256.matches("(?i)[0-9a-f]{64}"), "invalid candidate SHA-256")
  require(inputManifestSha256.matches("(?i)[0-9a-f]{64}"), "invalid manifest SHA-256")
  require(configSha256.matches("(?i)[0-9a-f]{64}"), "invalid config SHA-256")
  require(
    executionId.nonEmpty && executionId.length <= 128 && runId.nonEmpty,
    "execution and run IDs are required"
  )
}
object NativeExecutionBinding {
  private val MaxBindingBytes = 64L * 1024L

  /** Loads the separately supplied binding and verifies identities against the actual stage
    * configuration and bounded input manifest bytes.
    */
  def loadExternal(
      bindingPath: String,
      configBytes: Array[Byte],
      configuredManifestPath: String,
      maxInputBytes: Long,
      actualRunId: String
  ): NativeExecutionBinding = {
    val bytes = HadoopFiles.bytes(bindingPath, MaxBindingBytes)
    require(bytes.nonEmpty, "external binding is empty")
    val json = ujson.read(new String(bytes, java.nio.charset.StandardCharsets.UTF_8))
    val manifestPath = json("inputManifestPath").str
    require(manifestPath == configuredManifestPath, "binding manifest path mismatch")
    val binding = NativeExecutionBinding(
      json("sourceCommit").str,
      json("candidateSha256").str,
      json("inputManifestSha256").str,
      json("configSha256").str,
      json("executionId").str,
      json("runId").str
    )
    require(
      binding.configSha256.equalsIgnoreCase(HadoopFiles.sha256(configBytes)),
      "config SHA-256 mismatch"
    )
    val actualManifestSha = HadoopFiles.sha256(HadoopFiles.bytes(manifestPath, maxInputBytes))
    summary(binding, actualRunId, actualManifestSha)
    binding
  }

  def summary(
      binding: NativeExecutionBinding,
      actualRunId: String,
      actualManifestSha256: String
  ): ujson.Obj = {
    require(binding.runId == actualRunId, "binding runId does not match execution runId")
    require(
      binding.inputManifestSha256.equalsIgnoreCase(actualManifestSha256),
      "input manifest SHA-256 mismatch"
    )
    ujson.Obj(
      "schemaVersion" -> 1,
      "sourceCommit" -> binding.sourceCommit.toLowerCase(java.util.Locale.ROOT),
      "candidateSha256" -> binding.candidateSha256.toLowerCase(java.util.Locale.ROOT),
      "inputManifestSha256" -> actualManifestSha256,
      "configSha256" -> binding.configSha256.toLowerCase(java.util.Locale.ROOT),
      "executionId" -> binding.executionId,
      "runId" -> actualRunId
    )
  }
}
object HadoopFiles {
  def path(uri: String) = new org.apache.hadoop.fs.Path(uri)
  def exists(uri: String): Boolean = {
    val p = path(uri); p.getFileSystem(new org.apache.hadoop.conf.Configuration()).exists(p)
  }
  def bytes(uri: String, maxBytes: Long): Array[Byte] = {
    require(uri.nonEmpty && maxBytes > 0 && maxBytes <= Int.MaxValue); val p = path(uri);
    val fs = p.getFileSystem(new org.apache.hadoop.conf.Configuration());
    val size = fs.getFileStatus(p).getLen; require(size <= maxBytes); val in = fs.open(p);
    try {
      val out = new java.io.ByteArrayOutputStream(size.toInt); val buf = new Array[Byte](8192);
      var n = 0; var total = 0L;
      while ({ n = in.read(buf); n >= 0 }) {
        total += n; require(total <= maxBytes); if (n > 0) out.write(buf, 0, n)
      };
      out.toByteArray
    } finally in.close()
  }
  def text(uri: String, maxBytes: Long): String =
    new String(bytes(uri, maxBytes), java.nio.charset.StandardCharsets.UTF_8)
  def sha256(b: Array[Byte]): String =
    java.security.MessageDigest.getInstance("SHA-256").digest(b).map("%02x".format(_)).mkString
  def verify(
      uri: String,
      expectedSha256: String,
      expectedBytes: Long,
      maxBytes: Long
  ): Array[Byte] = {
    require(
      expectedBytes > 0 && expectedBytes <= maxBytes && expectedBytes <= Int.MaxValue && expectedSha256
        .matches("[0-9a-fA-F]{64}")
    );
    val b = bytes(uri, expectedBytes);
    require(b.length == expectedBytes && sha256(b).equalsIgnoreCase(expectedSha256)); b
  }
}
object JsonLine {
  def encode[A: ReadWriter](a: A): String = write(a);
  def decode[A: ReadWriter](s: String): Either[String, A] = try Right(read[A](s))
  catch case _: Exception => Left("invalid json record")
}
object ProvenanceFactory {
  def apply(
      source: SourceType,
      sourceName: String,
      sourceRecordId: String,
      snapshot: String,
      uri: String,
      runId: String,
      derivation: String,
      policy: String,
      observedAt: String,
      parents: Vector[String] = Vector.empty
  ): Provenance = Provenance(
    source,
    sourceName,
    sourceRecordId,
    snapshot,
    Some(uri),
    1,
    runId,
    derivation,
    policy,
    parents,
    observedAt
  )
}
object IdentifierNormalizer {
  def canonical(kind: String, raw: String): Option[String] = Option(raw)
    .map(_.trim)
    .filter(_.nonEmpty)
    .flatMap(x => Identifiers.canonicalIdentifier(kind, x));
  def all(raw: Map[String, String]): Map[String, String] =
    raw.toVector.flatMap((k, v) => canonical(k, v).map(k -> _)).toMap
}
object CandidateFeatures {
  private def tokens(s: String) = java.text.Normalizer
    .normalize(s, java.text.Normalizer.Form.NFC)
    .toLowerCase(java.util.Locale.ROOT)
    .replaceAll("[\\p{Z}\\s]+", " ")
    .trim
    .split("""[^\p{L}\p{N}]+""")
    .filter(_.nonEmpty)
    .toSet
  def titleSimilarity(a: String, b: String): Double = {
    val x = tokens(a); val y = tokens(b);
    if x.isEmpty || y.isEmpty then 0.0 else x.intersect(y).size.toDouble / x.union(y).size
  }
  def nameSimilarity(a: String, b: String): Double = {
    val x = tokens(a); val y = tokens(b);
    if x == y && x.nonEmpty then 1.0 else if x.intersect(y).nonEmpty then .5 else 0.0
  }
  def initialSimilarity(a: String, b: String): Double = {
    def first(s: String) = java.text.Normalizer
      .normalize(s, java.text.Normalizer.Form.NFC)
      .toLowerCase(java.util.Locale.ROOT)
      .split("""[^\p{L}\p{N}]+""")
      .find(_.nonEmpty)
      .flatMap(_.headOption);
    val x = first(a); val y = first(b); if x.nonEmpty && x == y then 1.0 else 0.0
  }
  def overlap(a: Vector[String], b: Vector[String]): Double = {
    val x = a.flatMap(tokens).toSet; val y = b.flatMap(tokens).toSet;
    if x.isEmpty || y.isEmpty then 0.0 else x.intersect(y).size.toDouble / x.union(y).size
  }
}
object HadoopConfigLoader {
  def load(path: Path, env: Map[String, String] = sys.env): Either[String, HadoopConfig] = try {
    val c = ConfigFactory.parseFile(path.toFile).resolve();
    def ek(k: String) =
      "SCHOLARCHAIN_HADOOP_" + k.replaceAll("([a-z])([A-Z])", "$1_$2").toUpperCase;
    def s(k: String) = env.get(ek(k)).getOrElse(c.getString(k));
    def i(k: String) = env.get(ek(k)).map(_.toInt).getOrElse(c.getInt(k));
    val out = HadoopConfig(
      s("runId"),
      s("snapshot"),
      s("dblpInput"),
      s("outputRoot"),
      i("schemaVersion"),
      s("featureVersion"),
      s("policyVersion"),
      i("maxBlockSize"),
      i("maxTeamSize"),
      i("partitions"),
      env
        .get(ek("compression"))
        .map(v =>
          v match {
            case "true" => true; case "false" => false;
            case _      => throw IllegalArgumentException("invalid boolean")
          }
        )
        .getOrElse(c.getBoolean("compression")),
      s("openAlexInput"),
      s("crossrefInput"),
      s("orcidInput"),
      s("maxInputBytes").toLong,
      s("maxRecords").toLong,
      i("maxRecordBytes"),
      s("splitBytes").toLong,
      s("observedAt"),
      s("inputManifest"),
      s("dblpSidecar"),
      s("openAlexSidecar"),
      s("orcidSidecar"),
      s("crossrefSidecar"),
      env
        .get(ek("frameworkName"))
        .orElse(if c.hasPath("frameworkName") then Some(c.getString("frameworkName")) else None)
        .getOrElse("local"),
      if c.hasPath("executionBinding") then
        throw IllegalArgumentException(
          "inline executionBinding is unsupported; use executionBindingFile"
        )
      else if c.hasPath("executionBindingFile") then {
        val configSize = java.nio.file.Files.size(path)
        require(configSize > 0 && configSize <= 1024L * 1024L, "bound config exceeds 1 MiB")
        val configBytes = java.nio.file.Files.readAllBytes(path)
        Some(
          NativeExecutionBinding.loadExternal(
            c.getString("executionBindingFile"),
            configBytes,
            s("inputManifest"),
            s("maxInputBytes").toLong,
            s("runId")
          )
        )
      } else None
    );
    require(
      Vector(
        out.inputManifest,
        out.dblpSidecar,
        out.openAlexSidecar,
        out.orcidSidecar,
        out.crossrefSidecar
      ).forall(_.nonEmpty)
    );
    Right(out)
  } catch case _: Exception => Left("invalid Hadoop configuration")
}
