package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import ujson.*

final case class PutObjectResult(versionId: String, returnedSha256: Option[String])
final case class ExistingObject(
    versionId: String,
    sha256: String,
    contractHash: String,
    bytes: Long
)

/** Explicit injected boundary. Implementations must target a versioned bucket and return VersionId.
  */
trait S3Transport {
  def head(key: String): Option[ExistingObject]

  /** Must send PutObject If-None-Match: *; ETag is never treated as SHA-256. */
  def putIfAbsent(key: String, bytes: Array[Byte], metadata: Map[String, String]): PutObjectResult
  def get(key: String, versionId: String): Array[Byte]
}

final case class S3HttpError(code: String, message: String) extends RuntimeException(message)
trait S3RestApi {
  def headObject(bucket: String, key: String): Option[Value]
  def putObject(
      bucket: String,
      key: String,
      headers: Map[String, String],
      metadata: Map[String, String],
      bytes: Array[Byte]
  ): PutObjectResult
  def getObject(bucket: String, key: String, versionId: String): Array[Byte]
}

/** Concrete AWS request mapping. The injected REST/SDK client must use an explicitly configured
  * bucket and signer; this adapter never creates an AWS client or reads default credentials.
  */
final class S3ApiTransport(api: S3RestApi, bucketName: String) extends StartupDeadlineS3Transport {
  require(bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
  private def objectKey(value: String): String = {
    if (!value.startsWith("s3://")) value
    else {
      val prefix = s"s3://$bucketName/"
      require(value.startsWith(prefix), "source S3 URI belongs to a different explicit bucket")
      value.substring(prefix.length)
    }
  }
  def head(key: String): Option[ExistingObject] = try {
    api.headObject(bucketName, objectKey(key)).map { result =>
      val version = result.obj.getOrElse("VersionId", Null).str
      val metadata = result.obj.getOrElse("Metadata", Obj()).obj
      val sha = metadata.getOrElse("sha256", Null).str
      val contract = metadata.getOrElse("contract-sha256", Null).str
      require(
        version.nonEmpty && sha.matches("[0-9a-f]{64}") && contract.matches("[0-9a-f]{64}"),
        "versioned object lacks required version ID or SHA-256 user metadata"
      )
      ExistingObject(version, sha, contract, result.obj.getOrElse("ContentLength", Null).num.toLong)
    }
  } catch {
    case e: S3HttpError => throw AwsErrorMapping.s3(e.code, e.getMessage)
  }
  def putIfAbsent(key: String, bytes: Array[Byte], metadata: Map[String, String]): PutObjectResult =
    try {
      api.putObject(bucketName, objectKey(key), Map("If-None-Match" -> "*"), metadata, bytes)
    } catch {
      case e: S3HttpError => throw AwsErrorMapping.s3(e.code, e.getMessage)
    }
  def get(key: String, versionId: String): Array[Byte] = try {
    api.getObject(bucketName, objectKey(key), versionId)
  } catch {
    case e: S3HttpError => throw AwsErrorMapping.s3(e.code, e.getMessage)
  }
  def getUntil(key: String, versionId: String, deadlineEpochMillis: Long): Array[Byte] = try {
    api match {
      case bounded: StartupDeadlineS3RestApi =>
        bounded.getObjectUntil(bucketName, objectKey(key), versionId, deadlineEpochMillis)
      case _ =>
        throw StorageFailure(
          "StartupDeadlineUnsupported",
          "S3 transport lacks an enforced startup deadline",
          false
        )
    }
  } catch {
    case e: S3HttpError => throw AwsErrorMapping.s3(e.code, e.getMessage)
  }
}

final class VersionedObjectStore(transport: S3Transport, maxObjectBytes: Long) {
  require(maxObjectBytes > 0)

  def put(
      key: VersionedObjectKey,
      bytes: Array[Byte],
      run: RunProvenance,
      sources: Vector[SourceReference]
  ): S3ObjectManifest = {
    require(sources.forall(ref => SourceReference.validS3Uri(ref.uri)),
      "S3 object provenance accepts only S3 source references")
    if (bytes.length > maxObjectBytes)
      throw StorageFailure("ObjectTooLarge", s"${bytes.length} exceeds $maxObjectBytes", false)
    val digest = Hashing.sha256(bytes)
    val objectKey = key.value
    require(key.runId == run.runId, "object key run ID differs from provenance")
    val contract = contractHash(digest, bytes.length, run, sources)
    def accept(existing: ExistingObject): S3ObjectManifest = {
      if (existing.versionId.isEmpty || existing.versionId == "null")
        throw StorageFailure(
          "VersioningRequired",
          s"$objectKey is not bound to an immutable S3 object version",
          false
        )
      if (
        existing.sha256 != digest || existing.bytes != bytes.length || existing.contractHash != contract
      )
        throw StorageFailure(
          "IdempotencyConflict",
          s"$objectKey already has different content or provenance",
          false
        )
      val restored = transport.get(objectKey, existing.versionId)
      if (restored.length != bytes.length || Hashing.sha256(restored) != digest)
        throw StorageFailure(
          "IntegrityMismatch",
          s"stored version ${existing.versionId} failed SHA-256",
          false
        )
      S3ObjectManifest(objectKey, existing.versionId, digest, bytes.length, run, sources)
    }
    val existingObject = transport.head(objectKey)
    if (existingObject.nonEmpty) return accept(existingObject.get)
    val result = try
      transport.putIfAbsent(
        objectKey,
        bytes,
        Map(
          "sha256" -> digest,
          "contract-sha256" -> contract,
          "run-id" -> run.runId,
          "source-snapshot" -> run.sourceSnapshot,
          "policy-version" -> run.policyVersion
        )
      )
    catch {
      case e: StorageFailure
          if Set("PreconditionFailed", "ConditionalRequestConflict").contains(e.code) =>
        transport.head(objectKey) match {
          case Some(existing) => return accept(existing)
          case None           =>
            throw StorageFailure(
              "ConditionalWriteRace",
              "object changed while resolving conditional write",
              true
            )
        }
    }
    if (result.versionId == "ALREADY_PRESENT")
      return transport
        .head(objectKey)
        .map(accept)
        .getOrElse(
          throw StorageFailure(
            "ConditionalWriteRace",
            "object vanished after conditional collision",
            true
          )
        )
    if (result.versionId.isEmpty || result.versionId == "null")
      throw StorageFailure(
        "VersioningRequired",
        "PutObject response omitted an immutable VersionId",
        false
      )
    if (result.returnedSha256.exists(_ != digest))
      throw StorageFailure(
        "IntegrityMismatch",
        "transport digest did not match request bytes",
        false
      )
    S3ObjectManifest(objectKey, result.versionId, digest, bytes.length, run, sources)
  }

  private def contractHash(
      digest: String,
      size: Long,
      run: RunProvenance,
      sources: Vector[SourceReference]
  ): String = {
    val json = ujson.Obj(
      "sha256" -> digest,
      "bytes" -> JsonNumbers.exactLong(size),
      "run" -> ContractJson.provenance(run),
      "sources" -> ujson.Arr.from(
        sources
          .sortBy(s => (s.uri, s.versionId))
          .map(s =>
            ujson.Obj(
              "uri" -> s.uri,
              "versionId" -> s.versionId,
              "sha256" -> s.sha256,
              "bytes" -> JsonNumbers.exactLong(s.bytes)
            )
          )
      )
    )
    Hashing.sha256(json.render())
  }

  def loadManifest(bucketName: String, objects: Vector[S3ObjectManifest]): Array[Byte] = {
    require(bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
    val json = ujson.Obj(
      "schemaVersion" -> "scholarchain.s3-run-manifest.v1",
      "bucket" -> bucketName,
      "objects" -> ujson.Arr.from(objects.sortBy(_.key).map { o =>
        ujson.Obj(
          "uri" -> s"s3://$bucketName/${o.key}",
          "key" -> o.key,
          "versionId" -> o.versionId,
          "sha256" -> o.sha256,
          "bytes" -> JsonNumbers.exactLong(o.bytes),
          "run" -> ContractJson.provenance(o.run),
          "sources" -> ujson.Arr.from(o.sources.map(NeptuneManifestJson.source))
        )
      })
    )
    json.render().getBytes(StandardCharsets.UTF_8)
  }

  def sourceReference(manifest: S3ObjectManifest, bucketName: String): SourceReference = {
    require(bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
    SourceReference(
      s"s3://$bucketName/${manifest.key}",
      manifest.versionId,
      manifest.sha256,
      manifest.bytes
    )
  }

  def get(reference: SourceReference): Array[Byte] = {
    require(SourceReference.validS3Uri(reference.uri), "S3 object reads accept only S3 source references")
    val bytes = transport.get(reference.uri, reference.versionId)
    if (bytes.length != reference.bytes || Hashing.sha256(bytes) != reference.sha256)
      throw StorageFailure("IntegrityMismatch", s"${reference.uri}@${reference.versionId}", false)
    bytes
  }
}
