package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.net.URI
import java.security.MessageDigest
import ujson.*

/** Storage contracts intentionally contain no SDK clients, credentials, or ambient endpoint lookup.
  */
final case class RunProvenance(
    runId: String,
    sourceSnapshot: String,
    policyVersion: String,
    windowLabel: Option[String],
    windowStart: Option[Int],
    windowEnd: Option[Int],
    sourceHash: String,
    identityResolutionHash: String,
    policyHash: String,
    codeHash: String,
    buildHash: String
) {
  require(runId.nonEmpty && sourceSnapshot.nonEmpty && policyVersion.nonEmpty)
  require(
    Vector(sourceHash, identityResolutionHash, policyHash, codeHash, buildHash)
      .forall(_.matches("[0-9a-f]{64}"))
  )
  require(windowStart.isEmpty == windowEnd.isEmpty)
  require(windowStart.zip(windowEnd).forall { case (a, b) => a <= b })
}

final case class SourceReference(uri: String, versionId: String, sha256: String, bytes: Long) {
  require(
    SourceReference.validS3Uri(uri) ||
      (SourceReference.validLocalFileUri(uri) && versionId == s"sha256:$sha256"),
    "source reference must be an S3 object or a content-versioned local file"
  )
  require(
    versionId.nonEmpty && sha256.matches("[0-9a-f]{64}") && bytes >= 0 &&
      bytes <= JsonNumbers.maxExactInteger,
    "source object size must fit exact JSON integer range"
  )
}
object SourceReference {
  private[storage] def validS3Uri(value: String): Boolean =
    value.matches("s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/[^\u0000-\u001f]+")

  private[storage] def validLocalFileUri(value: String): Boolean =
    try {
      val parsed = URI.create(value)
      parsed.getScheme == "file" && parsed.getAuthority == null && parsed.getQuery == null &&
      parsed.getFragment == null && java.nio.file.Path.of(parsed).isAbsolute &&
      !value.exists(c => Character.isISOControl(c))
    } catch { case _: Exception => false }
}

final case class StorageFailure(
    code: String,
    message: String,
    retryable: Boolean,
    outcomeUncertain: Boolean = false
) extends RuntimeException(s"$code: $message")

object Hashing {
  def sha256(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 0xff}%02x").mkString
  def sha256(text: String): String = sha256(text.getBytes(StandardCharsets.UTF_8))
}

object JsonNumbers {
  val maxExactInteger: Long = 9007199254740991L
  def exactLong(value: Long): ujson.Num = {
    require(
      value >= -maxExactInteger && value <= maxExactInteger,
      "integer exceeds exact JSON number range"
    )
    ujson.Num(value.toDouble)
  }
}

object CanonicalJson {
  def render(value: ujson.Value): String = value match {
    case obj: ujson.Obj =>
      obj.obj.toVector
        .sortBy(_._1)
        .map { case (key, v) =>
          ujson.Str(key).render() + ":" + render(v)
        }
        .mkString("{", ",", "}")
    case arr: ujson.Arr => arr.value.map(render).mkString("[", ",", "]")
    case other          => other.render()
  }
  def sha256(value: ujson.Value): String = Hashing.sha256(render(value))
}

enum S3Prefix(val segment: String) {
  case Raw extends S3Prefix("raw")
  case Curated extends S3Prefix("curated")
  case Graph extends S3Prefix("graph")
  case SemanticContext extends S3Prefix("semantic-context")
  case Reports extends S3Prefix("reports")
  case Logs extends S3Prefix("logs")
}

final case class VersionedObjectKey(
    prefix: S3Prefix,
    product: String,
    runId: String,
    name: String
) {
  require(
    Seq(product, runId, name).forall(s =>
      s.nonEmpty && !s.contains("..") && !s.startsWith("/") &&
        !s.contains("\\") && !s.exists(_.isControl)
    )
  )
  def value: String = s"${prefix.segment}/$product/run_id=$runId/$name"
}

final case class S3ObjectManifest(
    key: String,
    versionId: String,
    sha256: String,
    bytes: Long,
    run: RunProvenance,
    sources: Vector[SourceReference]
) {
  require(
    key.nonEmpty && versionId.nonEmpty && versionId != "null" &&
      sha256.matches("[0-9a-f]{64}") && bytes >= 0 && bytes <= JsonNumbers.maxExactInteger
  )
}

final case class RelationDescriptor(
    name: String,
    rowCount: Long,
    fields: Vector[String],
    source: String
) {
  require(name.nonEmpty && rowCount >= 0 && fields.distinct == fields && fields.forall(_.nonEmpty))
}

/** Enforces the bounded Phase 6 fixture contract before any consumer adapter is called. */
final case class BoundedRunPlan(
    run: RunProvenance,
    maxFiles: Int,
    maxRows: Long,
    relations: Vector[RelationDescriptor]
) {
  require(maxFiles > 0 && maxRows > 0 && relations.size == 29)
  require(relations.map(_.name).distinct.size == relations.size)
  require(relations.map(_.rowCount).sum <= maxRows)
  require(relations.forall(_.source.nonEmpty))
}

enum DdbTable(
    val name: String,
    val partitionKey: String,
    val sortKey: String,
    val ttl: Option[String]
) {
  case RunLedger extends DdbTable("RunLedger", "run_id", "record_type#record_id", None)
  case EntityLinkCache
      extends DdbTable("EntityLinkCache", "source_id", "policy_version#target_id", None)
  case QuerySession
      extends DdbTable("QuerySession", "session_id", "event_time#event_id", Some("expires_at"))
  case EvidenceBundle extends DdbTable("EvidenceBundle", "bundle_id", "version#evidence_id", None)
  case ArtifactRegistry extends DdbTable("ArtifactRegistry", "artifact_id", "version#run_id", None)
  case ResearcherMetricCache
      extends DdbTable("ResearcherMetricCache", "researcher_id", "window#run_id", None)
}

final case class DdbItem(
    table: DdbTable,
    pk: String,
    sk: String,
    payload: Value,
    contentHash: String,
    ttlExpiresAt: Option[Long] = None
) {
  require(
    pk.nonEmpty && sk.nonEmpty && contentHash == DdbItem.fingerprint(
      table,
      pk,
      sk,
      payload,
      ttlExpiresAt
    )
  )
  require(
    ttlExpiresAt.forall(_ > 0) && (ttlExpiresAt.isEmpty || table == DdbTable.QuerySession),
    "TTL is allowed only on disposable QuerySession items"
  )
  def key: (String, String) = pk -> sk
}
object DdbItem {
  def fingerprint(
      table: DdbTable,
      pk: String,
      sk: String,
      payload: Value,
      ttlExpiresAt: Option[Long] = None
  ): String =
    Hashing.sha256(
      CanonicalJson.render(
        ujson.Obj(
          "table" -> table.name,
          "pk" -> pk,
          "sk" -> sk,
          "payload" -> payload,
          // String encoding keeps the fingerprint exact for all Long TTL values.
          "ttlExpiresAt" -> ttlExpiresAt
            .map(value => ujson.Str(value.toString))
            .getOrElse(ujson.Null)
        )
      )
    )
  def apply(table: DdbTable, pk: String, sk: String, payload: Value): DdbItem =
    new DdbItem(table, pk, sk, payload, fingerprint(table, pk, sk, payload), None)
  def withTtl(table: DdbTable, pk: String, sk: String, payload: Value, expiresAt: Long): DdbItem =
    new DdbItem(
      table,
      pk,
      sk,
      payload,
      fingerprint(table, pk, sk, payload, Some(expiresAt)),
      Some(expiresAt)
    )
}

enum ConditionalWriteResult { case Inserted, AlreadyPresentSame, Conflict }
enum DdbFailureKind { case ConditionalConflict, Transient, Rejected }

object DdbFailureKind {
  def classify(rawCode: String): DdbFailureKind =
    rawCode.take(256).takeWhile(_ != ':').split("#").last match {
      case "ConditionalCheckFailedException" => ConditionalConflict
      case "ProvisionedThroughputExceededException" | "ThrottlingException" |
          "RequestLimitExceeded" | "InternalServerError" | "ServiceUnavailable" =>
        Transient
      case _ => Rejected
    }
}

object ContractJson {
  def provenance(p: RunProvenance): Value = Obj(
    "runId" -> p.runId,
    "sourceSnapshot" -> p.sourceSnapshot,
    "policyVersion" -> p.policyVersion,
    "windowLabel" -> p.windowLabel.map(Str(_)).getOrElse(Null),
    "windowStart" -> p.windowStart.map(Num(_)).getOrElse(Null),
    "windowEnd" -> p.windowEnd.map(Num(_)).getOrElse(Null),
    "sourceHash" -> p.sourceHash,
    "identityResolutionHash" -> p.identityResolutionHash,
    "policyHash" -> p.policyHash,
    "codeHash" -> p.codeHash,
    "buildHash" -> p.buildHash
  )
}
