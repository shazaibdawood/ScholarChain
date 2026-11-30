package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal
import ujson.*

/** Finite hard ceilings for one manifest ingestion and exact-key reconciliation run.
  * Values are caller-selected at or below these limits; the absolute deadline is carried by the
  * manifest and is shared by ingestion, expected-vector lookup, and readback.
  */
final case class SemanticManifestOperatorLimits(
    maxManifestBytes: Int = 128 * 1024 * 1024,
    maxDocuments: Int = 10000,
    maxTotalTextBytes: Long = 64L * 1024 * 1024,
    maxBatchDocuments: Int = 50,
    maxBatchBytes: Long = 64L * 1024 * 1024,
    maxAttempts: Int = 5,
    maxStageCalls: Int = 80000,
    maxTotalGuardedCalls: Int = 100000,
    maxReadbackCalls: Int = 10000,
    maxExpectedVectorBytes: Long = 64L * 1024 * 1024,
    maxDurationMillis: Long = 7200000L,
    maxPerCallTimeoutMillis: Long = 30000L
) {
  require(maxManifestBytes > 0 && maxManifestBytes <= 128 * 1024 * 1024)
  require(maxDocuments > 0 && maxDocuments <= 10000)
  require(maxTotalTextBytes > 0 && maxTotalTextBytes <= 64L * 1024 * 1024)
  require(maxBatchDocuments > 0 && maxBatchDocuments <= 50)
  require(maxBatchBytes > 0 && maxBatchBytes <= 64L * 1024 * 1024)
  require(maxAttempts > 0 && maxAttempts <= 5)
  require(maxStageCalls > 0 && maxStageCalls <= 80000)
  require(maxTotalGuardedCalls > 0 && maxTotalGuardedCalls <= 100000)
  require(maxReadbackCalls > 0 && maxReadbackCalls <= 10000)
  require(maxExpectedVectorBytes > 0 && maxExpectedVectorBytes <= 64L * 1024 * 1024)
  require(maxDurationMillis > 0 && maxDurationMillis <= 7200000L)
  require(maxPerCallTimeoutMillis > 0 && maxPerCallTimeoutMillis <= 30000L)
}

/** Caller-supplied bindings from the selected, reviewed runtime. This type never discovers a
  * provider, credential, index, image, or ambient source manifest.
  */
final case class SemanticManifestOperatorBinding(
    manifestSha256: String,
    run: RunProvenance,
    model: EmbeddingModelIdentity,
    settings: EmbeddingSettingsIdentity,
    indexes: Map[String, VectorIndexConfig],
    vectorBucketName: String,
    limits: SemanticManifestOperatorLimits = SemanticManifestOperatorLimits()
) {
  require(manifestSha256.matches("[0-9a-f]{64}"))
  require(indexes.nonEmpty && indexes.forall { case (name, config) => name == config.name })
  require(vectorBucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
}

enum SemanticManifestReadbackState {
  case Verified, Missing, PresentUnverifiable, FingerprintMismatch, ReadFailed, NotAttempted
}

final case class SemanticManifestReadback(
    documentId: String,
    index: String,
    expectedKey: String,
    expectedDimension: Int,
    expectedTextHash: String,
    ingestionOutcome: Option[SemanticOutcome],
    state: SemanticManifestReadbackState,
    expectedFingerprint: Option[String],
    observedFingerprint: Option[String],
    failureCode: Option[String]
)

/** Source-level upper bounds; transport-level physical attempts remain owned by the injected transports. */
final case class SemanticManifestCallBounds(
    maxGuardedIngestionCalls: Int,
    maxExpectedVectorCacheReads: Int,
    maxExactVectorReadbacks: Int,
    maxGuardedCallsTotal: Int,
    maxTitanInvokeModelAttempts: Int,
    maxTextObjectWrites: Int,
    maxExactTextReads: Int,
    maxVectorIdentityReservations: Int,
    maxVectorIdentityPreflights: Int,
    maxPutVectorsAttempts: Int,
    maxLedgerOutcomes: Int
)

final case class SemanticManifestOperatorReport(
    manifestId: String,
    manifestSha256: String,
    runId: String,
    modelVersion: String,
    dimension: Int,
    expectedKeySetSha256: String,
    ingestion: Option[SemanticIngestionReport],
    ingestionFailureCode: Option[String],
    readbacks: Vector[SemanticManifestReadback],
    verifiedExpectedKeys: Int,
    allExpectedKeysVerified: Boolean,
    callBounds: SemanticManifestCallBounds
)

/** Storage-owned, caller-injected manifest execution and exact-key reconciliation.
  *
  * It accepts the existing strict manifest codec, ingester, cache and vector transport ports. It
  * does not construct credentials or clients, alter schemas, retry an uncertain operation, or
  * claim that the selected production factory already exposes a CLI for this entry point.
  */
final class BoundedSemanticManifestOperator(
    ingester: SemanticManifestIngester,
    vectors: S3VectorsTransport,
    cache: EmbeddingCache,
    nowMillis: () => Long = () => System.currentTimeMillis()
) {
  require(ingester != null && vectors != null && cache != null && nowMillis != null)

  private final case class ExpectedDocument(
      document: PreparedSemanticDocument,
      index: VectorIndexConfig,
      key: String
  )

  private def expectedKeySetDigest(
      manifest: SemanticManifest,
      manifestSha256: String,
      rows: Vector[ExpectedDocument]
  ): String = CanonicalJson.sha256(
    Obj(
      "manifestSha256" -> manifestSha256,
      "manifestId" -> manifest.manifestId,
      "runId" -> manifest.run.runId,
      "modelVersion" -> manifest.model.version(manifest.settings),
      "dimension" -> manifest.model.dimension,
      "settingsHash" -> manifest.settings.settingsHash,
      "expectedKeys" -> Arr.from(
        rows.sortBy(r => (r.index.name, r.key)).map { row =>
          Obj(
            "documentId" -> row.document.documentId,
            "index" -> row.index.name,
            "key" -> row.key,
            "textHash" -> row.document.textHash,
            "chunkOrdinal" -> row.document.chunkOrdinal
          )
        }
      )
    )
  )

  private def expectedRecord(
      document: PreparedSemanticDocument,
      index: VectorIndexConfig,
      key: String,
      reference: SourceReference,
      vector: Vector[Float],
      manifest: SemanticManifest
  ): VectorRecord = {
    val selectedRun = document.run.copy(
      windowLabel = document.windowLabel,
      windowStart = document.windowStartYear,
      windowEnd = document.windowEndYear
    )
    val metadata = VectorMetadata(
      document.researcherId,
      document.windowStartYear,
      document.windowEndYear,
      document.sourceDataset,
      document.topicId,
      document.institutionId,
      document.communityId,
      document.documentType,
      selectedRun,
      manifest.model.version(manifest.settings),
      reference,
      document.templateVersion,
      document.chunkerVersion,
      document.chunkOrdinal,
      Some(document.entityId),
      Some(document.documentId)
    )
    require(index.dimension == manifest.model.dimension)
    require(index.modelVersion == metadata.modelVersion)
    VectorRecord(index.name, key, vector, metadata)
  }

  private def validate(
      manifestBytes: Array[Byte],
      binding: SemanticManifestOperatorBinding
  ): SemanticManifest = {
    require(manifestBytes != null, "manifest bytes are required")
    require(
      manifestBytes.length <= binding.limits.maxManifestBytes,
      "manifest exceeds operator byte limit"
    )
    require(
      Hashing.sha256(manifestBytes) == binding.manifestSha256,
      "manifest bytes differ from caller-bound digest"
    )
    val manifest = SemanticManifestCodec.decode(manifestBytes, binding.limits.maxManifestBytes)
    require(manifest.run == binding.run, "manifest run differs from caller binding")
    require(manifest.model == binding.model, "manifest model differs from caller binding")
    require(manifest.settings == binding.settings, "manifest settings differ from caller binding")
    require(manifest.documents.nonEmpty, "manifest contains no documents")
    require(
      manifest.documents.size <= binding.limits.maxDocuments &&
        manifest.bounds.maxDocuments <= binding.limits.maxDocuments,
      "manifest document count exceeds operator limit"
    )
    val textBytes = manifest.documents.foldLeft(0L)((n, d) => Math.addExact(n, d.textUtf8.size.toLong))
    require(textBytes <= binding.limits.maxTotalTextBytes, "manifest text exceeds operator limit")
    require(
      manifest.bounds.maxTextBytes <= binding.limits.maxTotalTextBytes,
      "manifest text bound exceeds operator limit"
    )
    require(
      manifest.bounds.maxBatchDocuments <= binding.limits.maxBatchDocuments &&
        manifest.bounds.maxBatchBytes <= binding.limits.maxBatchBytes,
      "manifest batch bounds exceed operator limits"
    )
    require(manifest.bounds.maxAttempts <= binding.limits.maxAttempts)
    require(manifest.bounds.maxStageCalls <= binding.limits.maxStageCalls)
    require(manifest.bounds.perCallTimeoutMillis <= binding.limits.maxPerCallTimeoutMillis)
    val remaining = manifest.bounds.deadlineEpochMillis - nowMillis()
    require(remaining > 0L, "manifest absolute deadline has elapsed")
    require(remaining <= binding.limits.maxDurationMillis, "manifest exceeds operator duration ceiling")
    require(
      manifest.bounds.maxStageCalls.toLong + 2L * manifest.documents.size <=
        binding.limits.maxTotalGuardedCalls,
      "manifest stage calls plus reserved cache/readback calls exceed total call ceiling"
    )
    require(
      manifest.documents.size <= binding.limits.maxReadbackCalls,
      "exact singleton readback count exceeds operator limit"
    )
    val ids = manifest.documents.map(_.documentId).toSet
    require(ids.size == manifest.documents.size, "manifest document IDs are not unique")
    manifest
  }

  private def boundDocuments(
      manifest: SemanticManifest,
      binding: SemanticManifestOperatorBinding
  ): Vector[ExpectedDocument] = {
    val modelVersion = manifest.model.version(manifest.settings)
    manifest.documents.map { document =>
      val index = binding.indexes.getOrElse(
        document.index,
        throw new IllegalArgumentException("manifest index is outside caller binding")
      )
      require(index.dimension == manifest.model.dimension, "index dimension differs from model")
      require(index.modelVersion == modelVersion, "index model version differs from manifest")
      val key = VectorRecord.stableKey(
        document.index,
        document.documentIdentity,
        document.windowLabel.getOrElse("all"),
        document.documentType,
        modelVersion,
        document.textHash,
        document.run
      )
      ExpectedDocument(document, index, key)
    }
  }

  private def readbackRequestBytes(bucket: String, index: String, key: String): Long =
    CanonicalJson.render(
      Obj(
        "vectorBucketName" -> bucket,
        "indexName" -> index,
        "keys" -> Arr(key),
        "returnData" -> true,
        "returnMetadata" -> true
      )
    ).getBytes(StandardCharsets.UTF_8).length.toLong

  private def validTextReference(reference: SourceReference, document: PreparedSemanticDocument): Boolean =
    reference.uri.startsWith("s3://") && reference.versionId.nonEmpty && reference.versionId != "null" &&
      reference.sha256 == document.textHash && reference.bytes == document.textUtf8.size

  def execute(
      manifestBytes: Array[Byte],
      binding: SemanticManifestOperatorBinding
  ): SemanticManifestOperatorReport = {
    val manifest = validate(manifestBytes, binding)
    val rows = boundDocuments(manifest, binding)
    val manifestSha256 = binding.manifestSha256
    val keySetSha256 = expectedKeySetDigest(manifest, manifestSha256, rows)
    val modelVersion = manifest.model.version(manifest.settings)
    val count = rows.size
    require(
      rows.map(r => r.index.name -> r.key).distinct.size == count,
      "manifest expected vector keys are not unique"
    )
    val expectedVectorBytes = Math.multiplyExact(count.toLong, manifest.model.dimension.toLong * 4L)
    require(
      expectedVectorBytes <= binding.limits.maxExpectedVectorBytes,
      "expected cache-vector bytes exceed operator limit"
    )
    val callBounds = SemanticManifestCallBounds(
      manifest.bounds.maxStageCalls,
      count,
      count,
      manifest.bounds.maxStageCalls + 2 * count,
      Math.multiplyExact(count, manifest.bounds.maxAttempts),
      count,
      count,
      count,
      count,
      Math.multiplyExact(count, manifest.bounds.maxAttempts),
      count
    )

    var ingestion: Option[SemanticIngestionReport] = None
    var ingestionFailureCode: Option[String] = None
    try ingestion = Some(ingester.ingest(manifest))
    catch { case NonFatal(error) => ingestionFailureCode = Some(error.getClass.getSimpleName) }

    val reportById = ingestion.toVector.flatMap(_.results).groupBy(_.documentId)
    val reportShapeValid = ingestion.exists { value =>
      value.manifestId == manifest.manifestId &&
      value.results.size == count &&
      reportById.keySet == rows.map(_.document.documentId).toSet &&
      reportById.values.forall(_.size == 1) &&
      value.attempted == value.results.count(_.attempts > 0) &&
      value.completed == value.results.count(_.outcome == SemanticOutcome.Completed) &&
      value.skipped == value.results.count(_.outcome == SemanticOutcome.SkippedUnchanged) &&
      value.rejected == value.results.count(_.outcome == SemanticOutcome.RejectedPermanent) &&
      value.unresolved == value.results.count(r =>
        r.outcome == SemanticOutcome.FailedTransient || r.outcome == SemanticOutcome.OutcomeUncertain
      )
    }
    val results = rows.map { row =>
      val reportResult =
        if (reportShapeValid) reportById(row.document.documentId).headOption
        else None
      val receiptKeyValid = reportResult.forall { result =>
        result.vectorKey match {
          case Some(key) => key == row.key
          case None => result.outcome != SemanticOutcome.Completed && result.outcome != SemanticOutcome.SkippedUnchanged
        }
      }
      val reference = reportResult.flatMap(_.text).filter(validTextReference(_, row.document))
      var expectedFingerprint: Option[String] = None
      var expectedFailure: Option[String] = None
      val expectedVectorBytes = manifest.model.dimension.toLong * 4L
      val expectedCacheGuard = new StorageCallGuard(
        maxRequests = 1,
        maxBytes = expectedVectorBytes,
        deadlineEpochMillis = manifest.bounds.deadlineEpochMillis,
        perCallTimeoutMillis = manifest.bounds.perCallTimeoutMillis,
        clock = nowMillis
      )
      try {
        if (reference.isEmpty) expectedFailure = Some("trusted_text_reference_missing")
        else {
          expectedCacheGuard.addBytes(expectedVectorBytes)
          val cached = expectedCacheGuard.request(permit => {
            permit.checkActive()
            cache.get(EmbeddingCacheKey(row.document.textHash, manifest.model, manifest.settings))
          })
          cached match {
            case Some(vector) if vector.size == manifest.model.dimension && vector.forall(_.isFinite) =>
              val expected = expectedRecord(
                row.document,
                row.index,
                row.key,
                reference.get,
                vector,
                manifest
              )
              expectedFingerprint = Some(expected.fingerprint)
            case Some(_) => expectedFailure = Some("expected_cache_vector_invalid")
            case None => expectedFailure = Some("expected_cache_vector_missing_or_evicted")
          }
        }
      } catch {
        case NonFatal(error) => expectedFailure = Some(error.getClass.getSimpleName)
      } finally expectedCacheGuard.close()

      val readGuard = new StorageCallGuard(
        maxRequests = 1,
        maxBytes = readbackRequestBytes(binding.vectorBucketName, row.index.name, row.key),
        deadlineEpochMillis = manifest.bounds.deadlineEpochMillis,
        perCallTimeoutMillis = manifest.bounds.perCallTimeoutMillis,
        clock = nowMillis
      )
      var observedFingerprint: Option[String] = None
      var readFailure: Option[String] = None
      try {
        readGuard.addBytes(readbackRequestBytes(binding.vectorBucketName, row.index.name, row.key))
        observedFingerprint = readGuard.request(permit => {
          permit.checkActive()
          vectors.getFingerprint(binding.vectorBucketName, row.index.name, row.key)
        })
      } catch { case NonFatal(error) => readFailure = Some(error.getClass.getSimpleName) }
      finally readGuard.close()

      val state = if (readFailure.nonEmpty) SemanticManifestReadbackState.ReadFailed
      else if (observedFingerprint.isEmpty) SemanticManifestReadbackState.Missing
      else if (!reportShapeValid || !receiptKeyValid || expectedFingerprint.isEmpty)
        SemanticManifestReadbackState.PresentUnverifiable
      else if (observedFingerprint == expectedFingerprint) SemanticManifestReadbackState.Verified
      else SemanticManifestReadbackState.FingerprintMismatch
      SemanticManifestReadback(
        row.document.documentId,
        row.index.name,
        row.key,
        manifest.model.dimension,
        row.document.textHash,
        reportResult.map(_.outcome),
        state,
        expectedFingerprint,
        observedFingerprint,
        readFailure.orElse(expectedFailure)
      )
    }
    val verified = results.count(_.state == SemanticManifestReadbackState.Verified)
    SemanticManifestOperatorReport(
      manifest.manifestId,
      manifestSha256,
      manifest.run.runId,
      modelVersion,
      manifest.model.dimension,
      keySetSha256,
      ingestion,
      ingestionFailureCode,
      results,
      verified,
      verified == count,
      callBounds
    )
  }
}
