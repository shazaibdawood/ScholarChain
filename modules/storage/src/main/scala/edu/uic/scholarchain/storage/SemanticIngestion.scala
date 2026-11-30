package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import ujson.*

/** A small deterministic cache implementation for local runs and feature tests. Production cache
  * adapters can implement the same content-and-model identity contract without changing RAG.
  */
final class InMemoryEmbeddingCache extends EmbeddingCache {
  private val values = scala.collection.mutable.Map.empty[EmbeddingCacheKey, Vector[Float]]
  def get(key: EmbeddingCacheKey): Option[Vector[Float]] = synchronized(values.get(key))
  def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit = synchronized {
    require(vector.nonEmpty && vector.forall(_.isFinite))
    values.get(key) match {
      case Some(existing) if existing != vector =>
        throw StorageFailure("EmbeddingCacheConflict", key.textHash, false)
      case _ => values.update(key, vector)
    }
  }
}

/** Explicitly capacity-bounded production cache. FIFO eviction affects reuse only; cache misses
  * still use the caller-supplied provider and never change embedding identity.
  */
final class BoundedInMemoryEmbeddingCache(maxEntries: Int) extends EmbeddingCache {
  require(maxEntries > 0 && maxEntries <= 1000000)
  private val values = new java.util.LinkedHashMap[EmbeddingCacheKey, Vector[Float]]()

  def get(key: EmbeddingCacheKey): Option[Vector[Float]] = synchronized {
    Option(values.get(key))
  }

  def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit = synchronized {
    require(vector.nonEmpty && vector.forall(_.isFinite))
    val existing = values.get(key)
    if (existing != null && existing != vector)
      throw StorageFailure("EmbeddingCacheConflict", key.textHash, false)
    if (existing == null) {
      if (values.size() >= maxEntries) {
        val oldest = values.keySet().iterator()
        oldest.next()
        oldest.remove()
      }
      values.put(key, vector)
    }
  }
}

final class VersionedAuthoritativeTextStore(store: VersionedObjectStore, bucketName: String)
    extends AuthoritativeTextStore {
  require(bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))

  def persist(document: PreparedSemanticDocument): SourceReference = {
    val key = VersionedObjectKey(
      S3Prefix.SemanticContext,
      document.documentType,
      document.run.runId,
      s"${document.documentId}-${document.textHash}.txt"
    )
    val manifest = store.put(key, document.textUtf8.toArray, document.run, document.sources)
    store.sourceReference(manifest, bucketName)
  }

  def readExact(reference: SourceReference): Vector[Byte] = {
    if (reference.versionId.isEmpty || reference.versionId == "null")
      throw StorageFailure("VersioningRequired", reference.uri, false)
    val restored = store.get(reference)
    restored.toVector
  }
}

trait SemanticRunLedger {
  def record(
      manifest: SemanticManifest,
      document: PreparedSemanticDocument,
      result: SemanticDocumentResult
  ): Unit
}

/** Strict additive RunLedger event schema. Conditional duplicates are idempotent; conflicting
  * content under the same event key is surfaced by ConditionalDynamoStore.
  */
final class DynamoSemanticRunLedger(store: ConditionalDynamoStore) extends SemanticRunLedger {
  private def outcome(value: SemanticOutcome): String = value match {
    case SemanticOutcome.Completed         => "completed"
    case SemanticOutcome.SkippedUnchanged  => "skipped-unchanged"
    case SemanticOutcome.RejectedPermanent => "rejected-permanent"
    case SemanticOutcome.FailedTransient   => "failed-transient"
    case SemanticOutcome.OutcomeUncertain  => "outcome-uncertain"
  }

  def record(
      manifest: SemanticManifest,
      document: PreparedSemanticDocument,
      result: SemanticDocumentResult
  ): Unit = {
    val out = outcome(result.outcome)
    val event = Hashing.sha256(
      s"${manifest.manifestId}|${document.documentId}|${document.textHash}|$out|${result.attempts}|${result.retries}|${manifest.model.version(manifest.settings)}"
    )
    val row = Obj(
      "manifestId" -> manifest.manifestId,
      "documentId" -> document.documentId,
      "textHash" -> document.textHash,
      "outcome" -> out,
      "attempts" -> result.attempts,
      "retries" -> result.retries,
      "textReference" -> result.text.map(ref => NeptuneManifestJson.source(ref)).getOrElse(Null),
      "vectorIndex" -> result.vectorIndex,
      "vectorKey" -> result.vectorKey.map(Str(_)).getOrElse(Null),
      "detail" -> result.detail.map(Str(_)).getOrElse(Null),
      "sourceArtifacts" -> Arr.from(
        document.sourceArtifacts.map(a =>
          Obj(
            "path" -> a.path,
            "bytes" -> JsonNumbers.exactLong(a.bytes),
            "sha256" -> a.sha256
          )
        )
      ),
      "licenseEvidence" -> Arr.from(document.licenseEvidence.sorted),
      "templateVersion" -> document.templateVersion,
      "chunkerVersion" -> document.chunkerVersion,
      "chunkOrdinal" -> document.chunkOrdinal,
      "documentIdentity" -> document.documentIdentity,
      "failureCodes" -> Arr.from(result.failureCodes),
      "embeddingIdentity" -> Obj(
        "version" -> manifest.model.version(manifest.settings),
        "model" -> Obj(
          "provider" -> manifest.model.provider,
          "modelId" -> manifest.model.modelId,
          "revision" -> manifest.model.revision,
          "artifactSha256" -> manifest.model.artifactSha256,
          "licenseId" -> manifest.model.licenseId,
          "dimension" -> manifest.model.dimension
        ),
        "settings" -> Obj(
          "normalization" -> manifest.settings.normalization,
          "pooling" -> manifest.settings.pooling,
          "inputLimitTokens" -> manifest.settings.inputLimitTokens,
          "chunkerVersion" -> manifest.settings.chunkerVersion,
          "templateVersion" -> manifest.settings.templateVersion,
          "settingsHash" -> manifest.settings.settingsHash
        )
      )
    )
    if (manifest.model.artifactKind != "weights")
      row("embeddingIdentity")("model")("artifactKind") = manifest.model.artifactKind
    val item = DdbItem(
      DdbTable.RunLedger,
      manifest.run.runId,
      s"semantic-ingestion-progress#$event",
      DdbPayloadSchema.payload(
        DdbTable.RunLedger,
        "semantic-ingestion-progress",
        manifest.run,
        Obj(
          "recordType" -> "semantic-ingestion-progress",
          "recordId" -> event,
          "producerRow" -> row
        ),
        result.text.toVector
      )
    )
    store.put(item) match {
      case ConditionalWriteResult.Inserted | ConditionalWriteResult.AlreadyPresentSame => ()
      case ConditionalWriteResult.Conflict                                             =>
        throw StorageFailure("RunLedgerConflict", event, false)
    }
  }
}

/** Manifest-driven bounded embedding -> exact text -> vector workflow. This class has no cloud
  * client or credential lookup; all effects are injected through storage ports/adapters.
  */
final class BoundedSemanticManifestIngester(
    provider: EmbeddingProvider,
    cache: EmbeddingCache,
    texts: AuthoritativeTextStore,
    vectors: S3VectorsAdapter,
    ledger: SemanticRunLedger,
    nowMillis: () => Long = () => System.currentTimeMillis()
) extends SemanticManifestIngester {

  private def indexConfig(
      index: String,
      model: EmbeddingModelIdentity,
      settings: EmbeddingSettingsIdentity
  ): Unit = {
    require(RequiredVectorIndexes.names.contains(index), s"unknown semantic index $index")
    require(
      provider.model == model && provider.settings == settings,
      "manifest model/settings differ from embedding provider"
    )
    require(
      model.dimension == vectors.configs.find(_.name == index).map(_.dimension).getOrElse(-1),
      "index dimension mismatch"
    )
    require(
      model.version(settings) == vectors.configs
        .find(_.name == index)
        .map(_.modelVersion)
        .getOrElse(""),
      "index model/settings version mismatch"
    )
  }

  private def result(
      doc: PreparedSemanticDocument,
      outcome: SemanticOutcome,
      attempts: Int,
      ref: Option[SourceReference],
      key: Option[String],
      detail: Option[String],
      retries: Int = 0,
      failureCodes: Vector[String] = Vector.empty
  ) = SemanticDocumentResult(
    doc.documentId,
    outcome,
    attempts,
    ref,
    doc.index,
    key,
    detail,
    retries,
    failureCodes
  )

  def ingest(manifest: SemanticManifest): SemanticIngestionReport = {
    require(
      manifest.documents.size <= manifest.bounds.maxDocuments,
      "manifest exceeds document bound"
    )
    require(manifest.documents.map(_.run).forall(_ == manifest.run), "document provenance mismatch")
    manifest.documents.foreach(d => indexConfig(d.index, manifest.model, manifest.settings))
    val totalBytes =
      manifest.documents.foldLeft(0L)((n, d) => Math.addExact(n, d.textUtf8.size.toLong))
    require(totalBytes <= manifest.bounds.maxTextBytes, "manifest exceeds text byte bound")
    require(
      manifest.bounds.maxBatchDocuments <= vectors.maxRecordsPerCall,
      "manifest batch limit exceeds vector call record limit"
    )

    val version = manifest.model.version(manifest.settings)
    val keys = manifest.documents.map { d =>
      val k = VectorRecord.stableKey(
        d.index,
        d.documentIdentity,
        d.windowLabel.getOrElse("all"),
        d.documentType,
        version,
        d.textHash,
        d.run
      )
      (d.index, k, d.textHash)
    }
    val keyByDocument =
      manifest.documents.zip(keys).map { case (doc, key) => doc.documentId -> key._2 }.toMap
    val groupedKeys = keys.groupBy(k => k._1 -> k._2)
    require(
      groupedKeys.values.forall(_.map(_._3).distinct.size == 1),
      "conflicting duplicate vector keys in manifest"
    )
    require(groupedKeys.values.forall(_.size == 1), "duplicate vector key in manifest")
    require(
      manifest.documents.map(_.documentId).distinct.size == manifest.documents.size,
      "duplicate document ID in manifest"
    )

    val docs = manifest.documents.sortBy(d => (d.index, d.documentId))
    val boundedBytes = Math.addExact(
      Math.multiplyExact(manifest.bounds.maxTextBytes, 4L),
      Math.multiplyExact(
        manifest.bounds.maxDocuments.toLong,
        manifest.model.dimension.toLong * 4L + 8192L
      )
    )
    val stageGuard = new StorageCallGuard(
      manifest.bounds.maxStageCalls,
      boundedBytes,
      manifest.bounds.deadlineEpochMillis,
      manifest.bounds.perCallTimeoutMillis,
      nowMillis
    )
    val outcomes = scala.collection.mutable.Map.empty[String, SemanticDocumentResult]
    val effectDispatchedIds = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    val vectorDispatchedIds = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    val knownDispatchAttempts =
      docs.map(d => d.documentId -> new java.util.concurrent.atomic.AtomicInteger(0)).toMap
    val knownTextReferences = docs
      .map(d => d.documentId -> new java.util.concurrent.atomic.AtomicReference[SourceReference]())
      .toMap
    var retryCount = 0
    var processingFailure: Option[Throwable] = None
    try {
      val batches = Vector.newBuilder[Vector[PreparedSemanticDocument]]
      var batch = Vector.empty[PreparedSemanticDocument]
      var batchBytes = 0L
      docs.foreach { d =>
        val size = d.textUtf8.size.toLong
        require(
          size <= manifest.bounds.maxBatchBytes,
          s"document ${d.documentId} exceeds batch byte bound"
        )
        if (
          batch.nonEmpty && (batch.size >= manifest.bounds.maxBatchDocuments || batchBytes + size > manifest.bounds.maxBatchBytes)
        ) {
          batches += batch
          batch = Vector.empty
          batchBytes = 0L
        }
        batch :+= d
        batchBytes += size
      }
      if (batch.nonEmpty) batches += batch

      batches.result().foreach { docsBatch =>
        try {
          if (nowMillis() >= manifest.bounds.deadlineEpochMillis)
            docsBatch.foreach(d =>
              outcomes.update(
                d.documentId,
                result(
                  d,
                  SemanticOutcome.FailedTransient,
                  0,
                  None,
                  None,
                  Some("deadline elapsed before dispatch")
                )
              )
            )
          else {
            val cacheKeys =
              docsBatch
                .map(d => d -> EmbeddingCacheKey(d.textHash, manifest.model, manifest.settings))
            val cacheFailures =
              scala.collection.mutable.Map.empty[String, (SemanticOutcome, String)]
            val cached = cacheKeys.flatMap { case (d, key) =>
              try {
                val value = stageGuard.request(permit => { permit.checkActive(); cache.get(key) })
                value match {
                  case Some(v) if v.size != manifest.model.dimension || !v.forall(_.isFinite) =>
                    cacheFailures.update(
                      d.documentId,
                      (SemanticOutcome.RejectedPermanent, "InvalidCacheVector")
                    )
                    if (processingFailure.isEmpty)
                      processingFailure =
                        Some(new IllegalArgumentException("invalid cached vector"))
                    None
                  case _ => Some(d.documentId -> value)
                }
              } catch {
                case e: StorageFailure =>
                  if (processingFailure.isEmpty) processingFailure = Some(e)
                  val outcome =
                    if (e.retryable || e.outcomeUncertain) SemanticOutcome.FailedTransient
                    else SemanticOutcome.RejectedPermanent
                  cacheFailures.update(
                    d.documentId,
                    (
                      outcome,
                      if (e.code == "ContractTimeout" || e.code == "ContractInterrupted")
                        "CacheReadTimeout"
                      else "CacheReadFailure"
                    )
                  )
                  None
                case e: IllegalArgumentException if !stageGuard.isClosed =>
                  if (processingFailure.isEmpty) processingFailure = Some(e)
                  cacheFailures.update(
                    d.documentId,
                    (SemanticOutcome.RejectedPermanent, "CorruptCacheEntry")
                  )
                  None
                case e: IllegalArgumentException =>
                  if (processingFailure.isEmpty) processingFailure = Some(e)
                  cacheFailures.update(
                    d.documentId,
                    (SemanticOutcome.FailedTransient, "CacheReadFailure")
                  )
                  None
                case e: Exception =>
                  if (processingFailure.isEmpty) processingFailure = Some(e)
                  cacheFailures.update(
                    d.documentId,
                    (SemanticOutcome.FailedTransient, "CacheReadFailure")
                  )
                  None
              }
            }.toMap
            cacheFailures.foreach { case (id, (outcome, code)) =>
              val d = docsBatch.find(_.documentId == id).get
              outcomes.update(
                id,
                result(d, outcome, 0, None, None, Some(code), failureCodes = Vector(code))
              )
            }
            val cacheCandidates = docsBatch.filterNot(d => cacheFailures.contains(d.documentId))
            val cacheReadyDocs =
              if (stageGuard.isClosed) {
                cacheCandidates.foreach { d =>
                  outcomes.update(
                    d.documentId,
                    result(
                      d,
                      SemanticOutcome.FailedTransient,
                      0,
                      None,
                      None,
                      Some("CacheStageAborted"),
                      failureCodes = Vector("CacheStageAborted")
                    )
                  )
                }
                Vector.empty
              } else cacheCandidates
            val misses = cacheReadyDocs.filter(d => cached(d.documentId).isEmpty)
            val vectorsById =
              scala.collection.mutable.Map.from(cached.collect { case (id, Some(v)) => id -> v })
            var embedAttempts = 0
            val embeddingFailureCodes = scala.collection.mutable.ArrayBuffer.empty[String]
            var embeddingFailure: Option[(SemanticOutcome, String)] = None
            if (misses.nonEmpty) {
              var done = false
              while (
                !done && embedAttempts < manifest.bounds.maxAttempts && nowMillis() < manifest.bounds.deadlineEpochMillis
              ) {
                embedAttempts += 1
                try {
                  val inputs = misses.map(d => EmbeddingInput(d.textUtf8, d.textHash))
                  stageGuard.addBytes(inputs.map(_.textUtf8.size.toLong).sum)
                  val generated = stageGuard.request(permit => {
                    permit.checkActive()
                    misses.foreach(d => knownDispatchAttempts(d.documentId).incrementAndGet())
                    provider.embed(inputs)
                  })
                  require(
                    generated.size == misses.size && generated.map(_.textHash) == inputs
                      .map(_.textHash),
                    "embedding provider returned unmatched result order"
                  )
                  generated.zip(misses).foreach { case (v, d) =>
                    require(
                      v.values.size == manifest.model.dimension && v.values.forall(_.isFinite),
                      "embedding dimension or values invalid"
                    )
                    stageGuard.request(permit => {
                      permit.checkActive()
                      cache.putIfAbsent(
                        EmbeddingCacheKey(d.textHash, manifest.model, manifest.settings),
                        v.values
                      )
                    })
                    vectorsById.update(d.documentId, v.values)
                  }
                  done = true
                } catch {
                  case e: IllegalArgumentException =>
                    embeddingFailure =
                      Some((SemanticOutcome.RejectedPermanent, "InvalidEmbeddingResult"))
                    done = true
                  case e: StorageFailure if e.outcomeUncertain =>
                    embeddingFailureCodes += e.code
                    embeddingFailure = Some((SemanticOutcome.OutcomeUncertain, e.code))
                    done = true
                  case e: StorageFailure
                      if e.retryable && embedAttempts < manifest.bounds.maxAttempts =>
                    embeddingFailureCodes += e.code
                  case e: StorageFailure =>
                    embeddingFailureCodes += e.code
                    embeddingFailure = Some(
                      (
                        if (e.retryable) SemanticOutcome.FailedTransient
                        else SemanticOutcome.RejectedPermanent,
                        e.code
                      )
                    )
                    done = true
                  case e: Exception =>
                    embeddingFailureCodes += e.getClass.getSimpleName
                    embeddingFailure =
                      Some((SemanticOutcome.FailedTransient, e.getClass.getSimpleName))
                    done = true
                }
              }
              if (!done)
                embeddingFailure =
                  Some((SemanticOutcome.FailedTransient, "deadline or attempt bound reached"))
              retryCount += math.max(0, embedAttempts - 1)
            }
            embeddingFailure.foreach { case (failure, detail) =>
              misses
                .filterNot(d => vectorsById.contains(d.documentId))
                .foreach(d =>
                  outcomes.update(
                    d.documentId,
                    result(
                      d,
                      failure,
                      embedAttempts,
                      None,
                      None,
                      Some(detail),
                      math.max(0, embedAttempts - 1),
                      embeddingFailureCodes.toVector
                    )
                  )
                )
            }
            val readyDocs = cacheReadyDocs.filter(d => vectorsById.contains(d.documentId))
            val submittedIds = misses.map(_.documentId).toSet
            def providerCallsFor(d: PreparedSemanticDocument): Int =
              if (submittedIds(d.documentId)) embedAttempts else 0
            def providerRetriesFor(d: PreparedSemanticDocument): Int =
              math.max(0, providerCallsFor(d) - 1)
            def providerFailuresFor(d: PreparedSemanticDocument): Vector[String] =
              if (submittedIds(d.documentId)) embeddingFailureCodes.toVector else Vector.empty
            if (readyDocs.nonEmpty) {
              val references = scala.collection.mutable.Map.empty[String, SourceReference]
              val textFailures =
                scala.collection.mutable.Map.empty[String, (SemanticOutcome, String)]
              val textCalls = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
              readyDocs.foreach { d =>
                try {
                  if (nowMillis() >= manifest.bounds.deadlineEpochMillis)
                    throw StorageFailure(
                      "DeadlineExceeded",
                      "deadline elapsed before text persistence",
                      true
                    )
                  stageGuard.addBytes(d.textUtf8.size.toLong)
                  textCalls.update(d.documentId, 1)
                  val ref = stageGuard.request(permit => {
                    permit.checkActive()
                    effectDispatchedIds.add(d.documentId)
                    knownDispatchAttempts(d.documentId).incrementAndGet()
                    texts.persist(d)
                  })
                  require(
                    ref.sha256 == d.textHash && ref.bytes == d.textUtf8.size && ref.versionId.nonEmpty && ref.versionId != "null",
                    "text store returned invalid exact-version pointer"
                  )
                  references.update(d.documentId, ref)
                  knownTextReferences(d.documentId).set(ref)
                  if (nowMillis() >= manifest.bounds.deadlineEpochMillis)
                    throw StorageFailure(
                      "DeadlineExceeded",
                      "deadline elapsed before exact text readback",
                      true
                    )
                  stageGuard.addBytes(ref.bytes)
                  textCalls.update(d.documentId, 2)
                  val restored = stageGuard.request(permit => {
                    permit.checkActive()
                    knownDispatchAttempts(d.documentId).incrementAndGet()
                    texts.readExact(ref)
                  })
                  require(restored == d.textUtf8, "persisted source text failed exact readback")
                } catch {
                  case e: StorageFailure =>
                    textFailures.update(
                      d.documentId,
                      (
                        if (e.outcomeUncertain || e.retryable) SemanticOutcome.OutcomeUncertain
                        else SemanticOutcome.RejectedPermanent,
                        e.code
                      )
                    )
                  case e: Exception =>
                    textFailures.update(
                      d.documentId,
                      (
                        if (textCalls(d.documentId) > 0) SemanticOutcome.OutcomeUncertain
                        else SemanticOutcome.FailedTransient,
                        e.getClass.getSimpleName
                      )
                    )
                }
              }
              val records = readyDocs
                .filter(d =>
                  references.contains(d.documentId) && !textFailures.contains(d.documentId)
                )
                .map { d =>
                  val ref = references(d.documentId)
                  val selectedRun = d.run.copy(
                    windowLabel = d.windowLabel,
                    windowStart = d.windowStartYear,
                    windowEnd = d.windowEndYear
                  )
                  val metadata = VectorMetadata(
                    d.researcherId,
                    d.windowStartYear,
                    d.windowEndYear,
                    d.sourceDataset,
                    d.topicId,
                    d.institutionId,
                    d.communityId,
                    d.documentType,
                    selectedRun,
                    version,
                    ref,
                    d.templateVersion,
                    d.chunkerVersion,
                    d.chunkOrdinal,
                    Some(d.entityId),
                    Some(d.documentId)
                  )
                  VectorRecord(
                    d.index,
                    keyByDocument(d.documentId),
                    vectorsById(d.documentId),
                    metadata
                  )
                }
              records.groupBy(_.index).values.foreach { group =>
                group.grouped(vectors.maxBatchVectors).foreach { vectorBatch =>
                  stageGuard.addBytes(
                    CanonicalJson
                      .render(
                        VectorsJson
                          .putRequest(vectorBatch.head.index, vectorBatch, vectors.vectorBucketName)
                      )
                      .getBytes(StandardCharsets.UTF_8)
                      .length
                      .toLong
                  )
                }
              }
              val report = try {
                stageGuard.request(permit => {
                  permit.checkActive()
                  records.foreach { r =>
                    val id = readyDocs
                      .find(d => d.index == r.index && keyByDocument(d.documentId) == r.key)
                      .get
                      .documentId
                    effectDispatchedIds.add(id)
                    vectorDispatchedIds.add(id)
                  }
                  vectors.writeWithin(
                    records,
                    math.min(manifest.bounds.maxAttempts, vectors.maxAttempts),
                    manifest.bounds.deadlineEpochMillis,
                    nowMillis
                  )
                })
              } catch {
                case e: StorageFailure if e.outcomeUncertain =>
                  VectorWriteReport(
                    0,
                    0,
                    Vector.empty,
                    0,
                    records.map(r => VectorRejection(r.index, r.key, e.code)),
                    failureCodesByKey = records.map(r => (r.index -> r.key) -> Vector(e.code)).toMap
                  )
                case e: StorageFailure if e.retryable =>
                  VectorWriteReport(
                    0,
                    0,
                    Vector.empty,
                    0,
                    Vector.empty,
                    failureCodesByKey =
                      records.map(r => (r.index -> r.key) -> Vector(e.code)).toMap,
                    transientFailures = records.map(r => VectorRejection(r.index, r.key, e.code))
                  )
                case e: StorageFailure =>
                  VectorWriteReport(
                    0,
                    0,
                    records.map(r => VectorRejection(r.index, r.key, e.code)),
                    0,
                    failureCodesByKey = records.map(r => (r.index -> r.key) -> Vector(e.code)).toMap
                  )
                case _: IllegalArgumentException if !stageGuard.isClosed =>
                  VectorWriteReport(
                    0,
                    0,
                    records.map(r => VectorRejection(r.index, r.key, "InvalidVectorRequest")),
                    0,
                    failureCodesByKey =
                      records.map(r => (r.index -> r.key) -> Vector("InvalidVectorRequest")).toMap
                  )
                case e: Exception =>
                  VectorWriteReport(
                    0,
                    0,
                    Vector.empty,
                    0,
                    records.map(r => VectorRejection(r.index, r.key, e.getClass.getSimpleName)),
                    failureCodesByKey =
                      records.map(r => (r.index -> r.key) -> Vector(e.getClass.getSimpleName)).toMap
                  )
              }
              retryCount += report.retriedCalls
              records.foreach { r =>
                val id = readyDocs
                  .find(d => d.index == r.index && keyByDocument(d.documentId) == r.key)
                  .get
                  .documentId
                knownDispatchAttempts(id).addAndGet(
                  report.attemptsByKey.getOrElse(r.index -> r.key, 0)
                )
              }
              val rejected = report.rejected.map(r => r.index -> r.key).toSet
              val unresolved = report.unresolved.map(r => r.index -> r.key).toSet
              val transientFailures = report.transientFailures.map(r => r.index -> r.key).toSet
              records.foreach { r =>
                val d =
                  readyDocs
                    .find(x => x.index == r.index && keyByDocument(x.documentId) == r.key)
                    .get
                val key = Some(r.key)
                val outcome =
                  if (rejected(r.index -> r.key)) SemanticOutcome.RejectedPermanent
                  else if (unresolved(r.index -> r.key)) SemanticOutcome.OutcomeUncertain
                  else if (transientFailures(r.index -> r.key)) SemanticOutcome.FailedTransient
                  else if (report.alreadyPresentKeys(r.index -> r.key))
                    SemanticOutcome.SkippedUnchanged
                  else SemanticOutcome.Completed
                val vectorCalls = report.attemptsByKey.getOrElse(r.index -> r.key, 0)
                val docRetries = providerRetriesFor(d) + math.max(0, vectorCalls - 1)
                val failureCodes = providerFailuresFor(d) ++ report.failureCodesByKey
                  .getOrElse(r.index -> r.key, Vector.empty)
                outcomes.update(
                  d.documentId,
                  result(
                    d,
                    outcome,
                    providerCallsFor(d) + textCalls(d.documentId) + vectorCalls,
                    Some(references(d.documentId)),
                    key,
                    None,
                    docRetries,
                    failureCodes
                  )
                )
              }
              readyDocs.filter(d => textFailures.contains(d.documentId)).foreach { d =>
                val (o, msg) = textFailures(d.documentId)
                outcomes.update(
                  d.documentId,
                  result(
                    d,
                    o,
                    providerCallsFor(d) + textCalls(d.documentId),
                    references.get(d.documentId),
                    Some(keyByDocument(d.documentId)),
                    Some(msg),
                    providerRetriesFor(d),
                    providerFailuresFor(d) :+ msg
                  )
                )
              }
            }
          }
        } catch {
          case e: Exception =>
            if (processingFailure.isEmpty) processingFailure = Some(e)
            val (outcome, code) = e match {
              case failure: StorageFailure if failure.outcomeUncertain =>
                (SemanticOutcome.OutcomeUncertain, "BoundedOperationUncertain")
              case failure: StorageFailure if failure.retryable =>
                (SemanticOutcome.FailedTransient, "BoundedOperationFailure")
              case _: StorageFailure =>
                (SemanticOutcome.RejectedPermanent, "BoundedOperationFailure")
              case _: IllegalArgumentException =>
                (SemanticOutcome.RejectedPermanent, "InvalidBoundedOperation")
              case _ =>
                (SemanticOutcome.FailedTransient, "BoundedOperationFailure")
            }
            docsBatch.filterNot(d => outcomes.contains(d.documentId)).foreach { d =>
              val dispatched = effectDispatchedIds.contains(d.documentId)
              val knownReference = Option(knownTextReferences(d.documentId).get())
              val uncertain = vectorDispatchedIds.contains(d.documentId) ||
                (dispatched && knownReference.isEmpty)
              val selected = if (uncertain) SemanticOutcome.OutcomeUncertain else outcome
              val detail = if (uncertain) "DispatchedEffectUnresolved" else code
              outcomes.update(
                d.documentId,
                result(
                  d,
                  selected,
                  knownDispatchAttempts(d.documentId).get(),
                  knownReference,
                  if (dispatched) Some(keyByDocument(d.documentId)) else None,
                  Some(detail),
                  failureCodes = Vector(detail)
                )
              )
            }
        }
      }
    } catch {
      case e: Exception =>
        if (processingFailure.isEmpty) processingFailure = Some(e)
        docs.filterNot(d => outcomes.contains(d.documentId)).foreach { d =>
          outcomes.update(
            d.documentId,
            result(
              d,
              SemanticOutcome.FailedTransient,
              0,
              None,
              None,
              Some("PreDispatchFailure"),
              failureCodes = Vector("PreDispatchFailure")
            )
          )
        }
    } finally stageGuard.close()
    val finalResults = docs.map(d =>
      outcomes.getOrElse(
        d.documentId,
        result(d, SemanticOutcome.FailedTransient, 0, None, None, Some("no terminal result"))
      )
    )
    var ledgerFailure: Option[Throwable] = None
    def captureLedgerFailure(failure: Throwable): Unit = ledgerFailure match {
      case Some(original) if original ne failure => original.addSuppressed(failure)
      case Some(_)                               => ()
      case None                                  => ledgerFailure = Some(failure)
    }
    try {
      val ledgerGuard = new StorageCallGuard(
        math.max(1, manifest.bounds.maxDocuments),
        manifest.bounds.maxDocuments.toLong * 8192L,
        nowMillis() + manifest.bounds.perCallTimeoutMillis * 2L,
        manifest.bounds.perCallTimeoutMillis,
        nowMillis
      )
      try
        finalResults.foreach { r =>
          try {
            val doc = docs.find(_.documentId == r.documentId).get
            ledgerGuard.request(permit => { permit.checkActive(); ledger.record(manifest, doc, r) })
          } catch { case e: Exception => captureLedgerFailure(e) }
        }
      finally ledgerGuard.close()
    } catch { case e: Exception => captureLedgerFailure(e) }
    ledgerFailure.foreach { failure =>
      processingFailure match {
        case Some(original) =>
          if (original ne failure) original.addSuppressed(failure)
          throw original
        case None => throw failure
      }
    }
    SemanticIngestionReport(
      manifest.manifestId,
      attempted = finalResults.count(_.attempts > 0),
      completed = finalResults.count(_.outcome == SemanticOutcome.Completed),
      skipped = finalResults.count(_.outcome == SemanticOutcome.SkippedUnchanged),
      rejected = finalResults.count(_.outcome == SemanticOutcome.RejectedPermanent),
      unresolved = finalResults.count(r =>
        r.outcome == SemanticOutcome.FailedTransient || r.outcome == SemanticOutcome.OutcomeUncertain
      ),
      retries = retryCount,
      results = finalResults
    )
  }
}

final class S3VectorSemanticRetriever(
    adapter: S3VectorsAdapter,
    textStore: AuthoritativeTextStore
) extends SemanticRetriever {
  def retrieve(query: SemanticQuery): Vector[SemanticHit] = {
    val expectedVersion = query.expectedModel.version(query.expectedSettings)
    val config = adapter.configs
      .find(_.name == query.index)
      .getOrElse(
        throw StorageFailure("UnknownIndex", query.index, false)
      )
    require(
      config.dimension == query.expectedModel.dimension,
      "query model dimension differs from index"
    )
    require(
      config.modelVersion == expectedVersion,
      "query model/settings identity differs from index"
    )
    adapter.query(VectorQuery(query.index, query.vector, query.k, query.filter)).map { hit =>
      val metadata = hit.metadata.obj
      require(hit.key.nonEmpty && hit.distance.isFinite, "vector hit key or distance is invalid")
      def string(field: String): String = metadata.get(field) match {
        case Some(Str(value)) if value.nonEmpty => value
        case _ => throw StorageFailure("MalformedVectorMetadata", field, false)
      }
      require(string("modelVersion") == expectedVersion, "vector hit model version mismatch")
      require(string("templateVersion").nonEmpty && string("chunkerVersion").nonEmpty)
      require(string("entityId").nonEmpty && string("documentId").nonEmpty)
      Vector(
        "runId",
        "sourceSnapshot",
        "policyVersion",
        "identityResolutionHash",
        "sourceHash",
        "policyHash",
        "codeHash",
        "buildHash",
        "source",
        "documentType"
      )
        .foreach(string)
      require(
        metadata.get("chunkOrdinal").exists {
          case Num(n) =>
            n.isFinite && n.isWhole && n >= 0 && n <= Int.MaxValue && n.toInt.toDouble == n
          case _ => false
        },
        "vector hit chunk ordinal is invalid"
      )
      def requiredString(field: String): String = string(field)
      val bytes = metadata.get("textBytes") match {
        case Some(Num(n))
            if n.isFinite && n.isWhole && n >= 0 && n <= JsonNumbers.maxExactInteger && n.toLong.toDouble == n =>
          n.toLong
        case _ => throw StorageFailure("MalformedVectorMetadata", "textBytes", false)
      }
      val reference = SourceReference(
        requiredString("textS3Uri"),
        requiredString("textVersionId"),
        requiredString("textHash"),
        bytes
      )
      require(reference.versionId != "null", "vector hit lacks an immutable source-text version")
      SemanticHit(hit.key, hit.distance, hit.metadata, reference)
    }
  }

  def readText(hit: SemanticHit): Vector[Byte] = {
    val bytes = textStore.readExact(hit.sourceText)
    if (
      bytes.size != hit.sourceText.bytes || Hashing.sha256(bytes.toArray) != hit.sourceText.sha256
    )
      throw StorageFailure(
        "IntegrityMismatch",
        s"${hit.sourceText.uri}@${hit.sourceText.versionId}",
        false
      )
    bytes
  }
}
