package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import ujson.*

final case class VectorIndexConfig(
    name: String,
    dimension: Int,
    modelVersion: String,
    distanceMetric: String
) {
  require(name.matches("[a-z0-9.-]{3,63}") && dimension >= 1 && dimension <= 4096)
  require(modelVersion.nonEmpty && Set("cosine", "euclidean").contains(distanceMetric))
}
object RequiredVectorIndexes {
  val names = Vector(
    "researcher-profile-v1",
    "collaboration-community-v1",
    "paper-abstract-v1",
    "collaboration-path-v1",
    "topic-institution-summary-v1"
  )
  def requireComplete(configs: Vector[VectorIndexConfig]): Unit =
    require(
      configs.map(_.name).toSet == names.toSet && configs.size == names.size,
      "all five versioned S3 Vectors indexes must be configured exactly once"
    )
}

final case class VectorMetadata(
    researcherId: Option[String],
    windowStartYear: Option[Int],
    windowEndYear: Option[Int],
    source: String,
    topicId: Option[String],
    institutionId: Option[String],
    communityId: Option[String],
    documentType: String,
    run: RunProvenance,
    modelVersion: String,
    text: SourceReference,
    templateVersion: String = "unspecified",
    chunkerVersion: String = "unspecified",
    chunkOrdinal: Int = 0,
    entityId: Option[String] = None,
    documentId: Option[String] = None
) {
  require(source.nonEmpty && documentType.nonEmpty && modelVersion.nonEmpty)
  require(
    text.uri.startsWith("s3://") && text.versionId.nonEmpty && text.versionId != "null",
    "authoritative vector text requires an immutable S3 version reference"
  )
  require(windowStartYear.isEmpty == windowEndYear.isEmpty)
  require(windowStartYear.zip(windowEndYear).forall { case (a, b) => a <= b })
  require(run.windowStart == windowStartYear && run.windowEnd == windowEndYear)
  require(templateVersion.nonEmpty && chunkerVersion.nonEmpty && chunkOrdinal >= 0)
}
final case class VectorRecord(
    index: String,
    key: String,
    vector: Vector[Float],
    metadata: VectorMetadata
) {
  require(index.nonEmpty && key.nonEmpty && vector.nonEmpty && vector.forall(_.isFinite))
  require(key.length <= 1024, "vector key exceeds S3 Vectors 1,024-character service limit")
  def fingerprint: String =
    VectorRecord.fingerprintFromWire(index, key, vector, VectorsJson.metadata(metadata))
}
object VectorRecord {
  def fingerprintFromWire(
      index: String,
      key: String,
      vector: Vector[Float],
      metadata: Value
  ): String =
    Hashing.sha256(
      CanonicalJson.render(
        Obj(
          "index" -> index,
          "key" -> key,
          "vectorHash" -> Hashing.sha256(vector.map(java.lang.Float.toHexString).mkString(",")),
          "metadata" -> metadata
        )
      )
    )
  def stableKey(
      index: String,
      entityId: String,
      windowLabel: String,
      documentType: String,
      modelVersion: String,
      textHash: String,
      run: RunProvenance
  ): String = {
    require(index.nonEmpty && entityId.nonEmpty && documentType.nonEmpty && modelVersion.nonEmpty)
    require(textHash.matches("[0-9a-f]{64}"))
    val identity = ujson.Obj(
      "entityId" -> entityId,
      "windowLabel" -> windowLabel,
      "documentType" -> documentType,
      "modelVersion" -> modelVersion,
      "textHash" -> textHash,
      "run" -> ContractJson.provenance(run)
    )
    s"$index:${Hashing.sha256(CanonicalJson.render(identity))}"
  }
}
final case class VectorFilter(
    researcherId: Option[String] = None,
    windowStartYear: Option[Int] = None,
    windowEndYear: Option[Int] = None,
    source: Option[String] = None,
    topicId: Option[String] = None,
    institutionId: Option[String] = None,
    communityId: Option[String] = None,
    documentType: Option[String] = None
) {
  require(windowStartYear.isEmpty == windowEndYear.isEmpty)
  require(windowStartYear.zip(windowEndYear).forall { case (a, b) => a <= b })
}
final case class VectorHit(key: String, distance: Double, metadata: Value)
final case class VectorRejection(index: String, key: String, reason: String)
sealed trait VectorTerminalKind
object VectorTerminalKind {
  case object Permanent extends VectorTerminalKind
  case object Transient extends VectorTerminalKind
  case object Uncertain extends VectorTerminalKind
}

/** `rejected` is the legacy terminal non-write summary on `S3VectorsAdapter.write`; it does not
  * assert a remote permanent rejection. `failureKindsByKey` preserves the precise outcome kind
  * without adding duplicate terminal records. The Phase 8 path uses `writeWithin` and reads its
  * partitioned typed fields directly.
  */
final case class VectorWriteReport(
    written: Int,
    alreadyPresent: Int,
    rejected: Vector[VectorRejection],
    retriedCalls: Int,
    unresolved: Vector[VectorRejection] = Vector.empty,
    attemptsByKey: Map[(String, String), Int] = Map.empty,
    alreadyPresentKeys: Set[(String, String)] = Set.empty,
    failureCodesByKey: Map[(String, String), Vector[String]] = Map.empty,
    transientFailures: Vector[VectorRejection] = Vector.empty,
    failureKindsByKey: Map[(String, String), VectorTerminalKind] = Map.empty
)

final case class VectorQuery(index: String, vector: Vector[Float], k: Int, filter: VectorFilter) {
  require(index.nonEmpty && vector.nonEmpty && vector.forall(_.isFinite) && k >= 1 && k <= 100)
}
trait S3VectorsTransport {
  def createVectorBucket(request: Value): Unit
  def createIndex(request: Value): Unit

  /** Issues GetVectors; fingerprint must cover the returned float32 data and all metadata. */
  def getFingerprint(vectorBucketName: String, index: String, key: String): Option[String]
  def putVectors(request: Value): Vector[VectorRejection]
  def queryVectors(request: Value): Vector[VectorHit]
}
final case class S3VectorsHttpError(code: String, message: String) extends RuntimeException(message)

/** Injected protocol/signing boundary for the S3 Vectors JSON REST API. */
trait S3VectorsRestApi {
  def createVectorBucket(request: Value): Unit
  def createIndex(request: Value): Unit
  def putVectors(request: Value): Unit
  def getVectors(request: Value): Value
  def queryVectors(request: Value): Value
}
final class S3VectorsApiTransport(api: S3VectorsRestApi) extends S3VectorsTransport {
  private def aws[A](call: => A): A = try call
  catch {
    case e: S3VectorsHttpError => throw AwsErrorMapping.vectors(e.code, e.getMessage)
  }
  def createVectorBucket(request: Value): Unit = aws(api.createVectorBucket(request))
  def createIndex(request: Value): Unit = aws(api.createIndex(request))
  def putVectors(request: Value): Vector[VectorRejection] = {
    aws(api.putVectors(request))
    Vector.empty
  }
  def getFingerprint(bucket: String, index: String, key: String): Option[String] = {
    val response = aws(
      api.getVectors(
        Obj(
          "vectorBucketName" -> bucket,
          "indexName" -> index,
          "keys" -> Arr(key),
          "returnData" -> true,
          "returnMetadata" -> true
        )
      )
    )
    response.obj
      .get("vectors")
      .collect { case vectors: Arr => vectors.value.headOption }
      .flatten
      .map { vector =>
        val vectorKey = vector("key").str
        require(vectorKey == key, "GetVectors returned the wrong key")
        val values = vector("data")("float32").arr.map(_.num.toFloat).toVector
        val metadata = Obj.from(vector("metadata").obj.toSeq)
        val claimed = metadata.obj.getOrElse("identityFingerprint", Null).str
        metadata.obj.remove("identityFingerprint")
        val computed = VectorRecord.fingerprintFromWire(index, key, values, metadata)
        require(claimed == computed, s"stored vector $index/$key failed content fingerprint")
        computed
      }
  }
  def queryVectors(request: Value): Vector[VectorHit] = {
    val response = aws(api.queryVectors(request))
    response.obj
      .get("vectors")
      .collect { case values: Arr => values.value }
      .getOrElse(Seq.empty)
      .map { vector =>
        VectorHit(
          vector("key").str,
          vector("distance").num,
          vector.obj.getOrElse("metadata", Obj())
        )
      }
      .toVector
  }
}
enum VectorReservation { case Reserved, SameFingerprint, Conflict }
trait VectorIdentityRegistry {
  def reserve(vectorBucketName: String, record: VectorRecord): VectorReservation
}
final class DynamoVectorIdentityRegistry(store: ConditionalDynamoStore)
    extends VectorIdentityRegistry {
  def reserve(vectorBucketName: String, record: VectorRecord): VectorReservation = {
    require(vectorBucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
    val identity = Hashing.sha256(s"$vectorBucketName|${record.index}|${record.key}")
    val text = record.metadata.text
    val data = Obj(
      "artifactType" -> "vector-identity",
      "fingerprint" -> record.fingerprint,
      "sourceReferences" -> Arr(NeptuneManifestJson.source(text)),
      "producerRow" -> Obj(
        "vectorBucketName" -> vectorBucketName,
        "index" -> record.index,
        "key" -> record.key,
        "modelVersion" -> record.metadata.modelVersion,
        "textHash" -> text.sha256
      )
    )
    store.put(
      DdbItem(
        DdbTable.ArtifactRegistry,
        s"vector:$identity",
        "identity#vector",
        DdbPayloadSchema.payload(
          DdbTable.ArtifactRegistry,
          "vector-identity",
          record.metadata.run,
          data,
          Vector(text)
        )
      )
    ) match {
      case ConditionalWriteResult.Inserted           => VectorReservation.Reserved
      case ConditionalWriteResult.AlreadyPresentSame => VectorReservation.SameFingerprint
      case ConditionalWriteResult.Conflict           => VectorReservation.Conflict
    }
  }
}
trait RetrySleeper { def sleepMillis(millis: Long): Unit }
object NoopRetrySleeper extends RetrySleeper { def sleepMillis(millis: Long): Unit = () }

object VectorsJson {
  def metadata(m: VectorMetadata): Obj = {
    val fields = Vector(
      "researcherId" -> m.researcherId.map(Str(_)),
      "windowStartYear" -> m.windowStartYear.map(Num(_)),
      "windowEndYear" -> m.windowEndYear.map(Num(_)),
      "windowLabel" -> m.run.windowLabel.map(Str(_)),
      "source" -> Some(Str(m.source)),
      "topicId" -> m.topicId.map(Str(_)),
      "institutionId" -> m.institutionId.map(Str(_)),
      "communityId" -> m.communityId.map(Str(_)),
      "documentType" -> Some(Str(m.documentType)),
      "runId" -> Some(Str(m.run.runId)),
      "sourceSnapshot" -> Some(Str(m.run.sourceSnapshot)),
      "policyVersion" -> Some(Str(m.run.policyVersion)),
      "identityResolutionHash" -> Some(Str(m.run.identityResolutionHash)),
      "sourceHash" -> Some(Str(m.run.sourceHash)),
      "policyHash" -> Some(Str(m.run.policyHash)),
      "codeHash" -> Some(Str(m.run.codeHash)),
      "buildHash" -> Some(Str(m.run.buildHash)),
      "modelVersion" -> Some(Str(m.modelVersion)),
      "templateVersion" -> Some(Str(m.templateVersion)),
      "chunkerVersion" -> Some(Str(m.chunkerVersion)),
      "chunkOrdinal" -> Some(Num(m.chunkOrdinal)),
      "entityId" -> m.entityId.map(Str(_)),
      "documentId" -> m.documentId.map(Str(_)),
      "textS3Uri" -> Some(Str(m.text.uri)),
      "textVersionId" -> Some(Str(m.text.versionId)),
      "textHash" -> Some(Str(m.text.sha256)),
      "textBytes" -> Some(JsonNumbers.exactLong(m.text.bytes))
    )
    Obj.from(fields.collect { case (key, Some(value)) => key -> value })
  }
  def filter(f: VectorFilter): Value = {
    val pairs = Vector(
      "researcherId" -> f.researcherId.map(Str(_)),
      "windowStartYear" -> f.windowStartYear.map(Num(_)),
      "windowEndYear" -> f.windowEndYear.map(Num(_)),
      "source" -> f.source.map(Str(_)),
      "topicId" -> f.topicId.map(Str(_)),
      "institutionId" -> f.institutionId.map(Str(_)),
      "communityId" -> f.communityId.map(Str(_)),
      "documentType" -> f.documentType.map(Str(_))
    )
    if (pairs.forall(_._2.isEmpty)) Null
    else Obj("$and" -> Arr.from(pairs.collect { case (k, Some(v)) => Obj(k -> Obj("$eq" -> v)) }))
  }
  def putRequest(index: String, records: Vector[VectorRecord], bucket: String): Value = Obj(
    "vectorBucketName" -> bucket,
    "indexName" -> index,
    "vectors" -> Arr.from(
      records.map(r =>
        Obj(
          "key" -> r.key,
          "data" -> Obj("float32" -> Arr.from(r.vector.map(v => Num(v.toDouble)))),
          "metadata" -> {
            val value = metadata(r.metadata)
            value("identityFingerprint") = r.fingerprint
            value
          }
        )
      )
    )
  )
}

/** Adapter chooses app bounds below service maxima and protects overwrites with a read-before-write
  * content fingerprint check. No embedding generation occurs in this module.
  */
final class S3VectorsAdapter(
    transport: S3VectorsTransport,
    registry: VectorIdentityRegistry,
    val vectorBucketName: String,
    val configs: Vector[VectorIndexConfig],
    sleeper: RetrySleeper,
    val maxBatchVectors: Int = 100,
    maxFilterableMetadataBytes: Int = 1500,
    val maxAttempts: Int = 3,
    val maxRecordsPerCall: Int = 1000,
    maxRequestBytes: Int = 10 * 1024 * 1024
) {
  RequiredVectorIndexes.requireComplete(configs)
  require(maxBatchVectors >= 1 && maxBatchVectors <= 500 && maxFilterableMetadataBytes <= 2048)
  require(maxAttempts >= 1 && maxAttempts <= 5)
  require(vectorBucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
  require(maxRecordsPerCall > 0 && maxRequestBytes > 0 && maxRequestBytes <= 20 * 1024 * 1024)
  private val byName = configs.map(c => c.name -> c).toMap

  def createVectorBucket(): Unit =
    transport.createVectorBucket(Obj("vectorBucketName" -> vectorBucketName))

  def createIndexes(): Unit = configs.foreach { c =>
    transport.createIndex(
      Obj(
        "vectorBucketName" -> vectorBucketName,
        "indexName" -> c.name,
        "dimension" -> c.dimension,
        "distanceMetric" -> c.distanceMetric,
        "dataType" -> "float32"
      )
    )
  }

  /** Phase 7 compatibility API: all terminal non-writes appear once in the legacy `rejected`
    * summary. `failureKindsByKey` records whether each outcome was permanent, transient, or
    * uncertain; this summary does not claim remote permanent rejection. New bounded ingestion
    * should call `writeWithin` directly for partitioned outcome collections.
    */
  def write(records: Vector[VectorRecord]): VectorWriteReport = {
    val report = writeWithin(records, maxAttempts, Long.MaxValue, () => System.currentTimeMillis())
    val failureKinds = report.failureKindsByKey ++
      report.rejected.map(r => (r.index -> r.key) -> VectorTerminalKind.Permanent) ++
      report.transientFailures.map(r => (r.index -> r.key) -> VectorTerminalKind.Transient) ++
      report.unresolved.map(r => (r.index -> r.key) -> VectorTerminalKind.Uncertain)
    report.copy(
      rejected = (report.rejected ++ report.transientFailures ++ report.unresolved)
        .distinctBy(rejection => rejection.index -> rejection.key),
      unresolved = Vector.empty,
      transientFailures = Vector.empty,
      failureKindsByKey = failureKinds
    )
  }

  def writeWithin(
      records: Vector[VectorRecord],
      attemptLimit: Int,
      deadlineEpochMillis: Long,
      nowMillis: () => Long
  ): VectorWriteReport = {
    require(attemptLimit >= 1 && attemptLimit <= maxAttempts)
    if (nowMillis() >= deadlineEpochMillis)
      throw StorageFailure("DeadlineExceeded", "deadline elapsed before vector preflight", true)
    val seen = scala.collection.mutable.Map.empty[(String, String), String]
    records.foreach { r =>
      val config = byName.getOrElse(r.index, throw StorageFailure("UnknownIndex", r.index, false))
      require(
        r.vector.size == config.dimension,
        s"${r.index} requires ${config.dimension} dimensions"
      )
      require(
        r.metadata.modelVersion == config.modelVersion,
        s"model version mismatch for ${r.index}"
      )
      val wireMetadata =
        VectorsJson.putRequest(r.index, Vector(r), vectorBucketName)("vectors")(0)("metadata")
      val metaBytes = CanonicalJson.render(wireMetadata).getBytes(StandardCharsets.UTF_8).length
      require(
        metaBytes <= maxFilterableMetadataBytes,
        s"filterable metadata exceeds app limit: $metaBytes"
      )
      val tuple = r.index -> r.key
      seen
        .get(tuple)
        .foreach(old =>
          if (old != r.fingerprint)
            throw StorageFailure(
              "VectorKeyConflict",
              s"duplicate input key ${r.index}/${r.key}",
              false
            )
        )
      seen.update(tuple, r.fingerprint)
    }
    require(
      records.size <= maxRecordsPerCall,
      s"vector call exceeds app record cap $maxRecordsPerCall"
    )
    val unique = records.distinctBy(r => r.index -> r.key)
    require(unique.size == records.size, "duplicate vector keys in one write call")
    unique.groupBy(_.index).foreach { case (index, indexRecords) =>
      indexRecords.grouped(maxBatchVectors).foreach { batch =>
        val request = VectorsJson.putRequest(index, batch, vectorBucketName)
        require(
          CanonicalJson.render(request).getBytes(StandardCharsets.UTF_8).length <= maxRequestBytes,
          s"vector request exceeds app byte cap $maxRequestBytes"
        )
      }
    }
    val alreadyPresent = scala.collection.mutable.Set.empty[(String, String)]
    val conflictSafe = unique.filter { r =>
      if (Thread.currentThread().isInterrupted)
        throw StorageFailure(
          "ContractCallRevoked",
          "bounded vector preflight was interrupted",
          true,
          outcomeUncertain = true
        )
      if (nowMillis() >= deadlineEpochMillis)
        throw StorageFailure(
          "DeadlineExceeded",
          "deadline elapsed before vector identity reservation",
          true
        )
      registry.reserve(vectorBucketName, r) match {
        case VectorReservation.Conflict =>
          throw StorageFailure(
            "VectorKeyConflict",
            s"registered key ${r.index}/${r.key} has different content",
            false
          )
        case VectorReservation.Reserved | VectorReservation.SameFingerprint =>
          transport.getFingerprint(vectorBucketName, r.index, r.key) match {
            case Some(value) if value != r.fingerprint =>
              throw StorageFailure(
                "VectorKeyConflict",
                s"existing key ${r.index}/${r.key} has different content",
                false
              )
            case Some(_) => alreadyPresent += (r.index -> r.key); false
            case None    => true
          }
      }
    }
    var retries = 0
    val rejected = Vector.newBuilder[VectorRejection]
    val unresolved = Vector.newBuilder[VectorRejection]
    val transientFailures = Vector.newBuilder[VectorRejection]
    val attemptsByKey = scala.collection.mutable.Map.empty[(String, String), Int]
    val failureCodesByKey = scala.collection.mutable.Map
      .empty[(String, String), Vector[String]]
      .withDefaultValue(Vector.empty)
    var written = 0
    conflictSafe.groupBy(_.index).toVector.sortBy(_._1).foreach { case (index, indexRecords) =>
      indexRecords.grouped(maxBatchVectors).foreach { batch =>
        val request = VectorsJson.putRequest(batch.head.index, batch, vectorBucketName)
        require(
          request.render().getBytes("UTF-8").length <= maxRequestBytes,
          s"vector request exceeds app byte cap $maxRequestBytes"
        )
        var attempt = 1
        var complete = false
        while (!complete) {
          if (Thread.currentThread().isInterrupted) {
            unresolved ++= batch.map(r =>
              VectorRejection(
                r.index,
                r.key,
                "ContractCallRevoked after dispatch; outcome uncertain"
              )
            )
            batch.foreach(r => attemptsByKey.update(r.index -> r.key, attempt))
            complete = true
          } else if (nowMillis() >= deadlineEpochMillis) {
            transientFailures ++= batch
              .map(r => VectorRejection(r.index, r.key, "DeadlineExceeded before vector request"))
            batch.foreach(r => attemptsByKey.update(r.index -> r.key, attempt - 1))
            complete = true
          } else {
            try {
              val errors = transport.putVectors(request)
              if (Thread.currentThread().isInterrupted)
                throw StorageFailure(
                  "ContractCallRevoked",
                  "bounded vector request was interrupted after dispatch",
                  true,
                  outcomeUncertain = true
                )
              require(
                errors.forall(e => e.index == index && batch.exists(_.key == e.key)),
                "transport returned a rejection for an unrequested vector"
              )
              require(
                errors.map(e => e.index -> e.key).distinct.size == errors.size,
                "duplicate vector rejection"
              )
              rejected ++= errors
              errors.foreach(e =>
                failureCodesByKey
                  .update(e.index -> e.key, failureCodesByKey(e.index -> e.key) :+ "VectorRejected")
              )
              batch.foreach(r => attemptsByKey.update(r.index -> r.key, attempt))
              written += batch.size - errors.size
              complete = true
            } catch {
              case e: StorageFailure if e.outcomeUncertain =>
                batch.foreach(r =>
                  failureCodesByKey
                    .update(r.index -> r.key, failureCodesByKey(r.index -> r.key) :+ e.code)
                )
                unresolved ++= batch
                  .map(r => VectorRejection(r.index, r.key, s"${e.code}: ${e.getMessage}"))
                batch.foreach(r => attemptsByKey.update(r.index -> r.key, attempt))
                complete = true
              case e: StorageFailure if e.retryable && attempt < attemptLimit =>
                batch.foreach(r =>
                  failureCodesByKey
                    .update(r.index -> r.key, failureCodesByKey(r.index -> r.key) :+ e.code)
                )
                retries += 1
                val delay = 100L << (attempt - 1)
                if (
                  nowMillis() >= deadlineEpochMillis || delay >= deadlineEpochMillis - nowMillis()
                ) {
                  transientFailures ++= batch
                    .map(r => VectorRejection(r.index, r.key, s"${e.code}: deadline elapsed"))
                  batch.foreach(r => attemptsByKey.update(r.index -> r.key, attempt))
                  complete = true
                } else {
                  sleeper.sleepMillis(delay)
                  attempt += 1
                }
              case e: StorageFailure =>
                batch.foreach(r =>
                  failureCodesByKey
                    .update(r.index -> r.key, failureCodesByKey(r.index -> r.key) :+ e.code)
                )
                val target = if (e.retryable) transientFailures else rejected
                target ++= batch
                  .map(r => VectorRejection(r.index, r.key, s"${e.code}: ${e.getMessage}"))
                batch.foreach(r => attemptsByKey.update(r.index -> r.key, attempt))
                complete = true
              case e: Exception =>
                batch.foreach(r =>
                  failureCodesByKey.update(
                    r.index -> r.key,
                    failureCodesByKey(r.index -> r.key) :+ e.getClass.getSimpleName
                  )
                )
                unresolved ++= batch.map(r =>
                  VectorRejection(r.index, r.key, s"VectorTransportFailure: ${e.getMessage}")
                )
                batch.foreach(r => attemptsByKey.update(r.index -> r.key, attempt))
                complete = true
            }
          }
        }
        batch.foreach(r =>
          if (!attemptsByKey.contains(r.index -> r.key)) attemptsByKey.update(r.index -> r.key, 0)
        )
      }
    }
    val permanentResults = rejected.result()
    val uncertainResults = unresolved.result()
    val transientResults = transientFailures.result()
    val terminalKinds =
      permanentResults.map(r => (r.index -> r.key) -> VectorTerminalKind.Permanent) ++
        transientResults.map(r => (r.index -> r.key) -> VectorTerminalKind.Transient) ++
        uncertainResults.map(r => (r.index -> r.key) -> VectorTerminalKind.Uncertain)
    VectorWriteReport(
      written,
      unique.size - conflictSafe.size,
      permanentResults,
      retries,
      uncertainResults,
      attemptsByKey.toMap,
      alreadyPresent.toSet,
      failureCodesByKey.toMap,
      transientResults,
      terminalKinds.toMap
    )
  }

  def query(q: VectorQuery): Vector[VectorHit] = {
    val config = byName.getOrElse(q.index, throw StorageFailure("UnknownIndex", q.index, false))
    require(
      q.vector.size == config.dimension,
      s"${q.index} requires ${config.dimension} query dimensions"
    )
    val request = Obj(
      "vectorBucketName" -> vectorBucketName,
      "indexName" -> q.index,
      "queryVector" -> Obj("float32" -> Arr.from(q.vector.map(_.toDouble))),
      "topK" -> q.k,
      "returnDistance" -> true,
      "returnMetadata" -> true
    )
    val filter = VectorsJson.filter(q.filter)
    if (filter != Null) request("filter") = filter
    transport.queryVectors(request)
  }
}
