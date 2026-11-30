package edu.uic.scholarchain.storage

import munit.FunSuite
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.collection.mutable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger
import ujson.*

final class SemanticPortsSuite extends FunSuite {
  private val digest = "a" * 64
  private val run = RunProvenance(
    "semantic-run",
    "snapshot",
    "policy",
    None,
    None,
    None,
    digest,
    digest,
    digest,
    digest,
    digest
  )
  private val model =
    EmbeddingModelIdentity("local", "fixture-model", "r1", digest, "fixture-license", 3)
  private val settings =
    EmbeddingSettingsIdentity("NFC", "mean", 256, "chunk-v1", "template-v1", digest)

  private def document(
      id: String,
      ordinal: Int = 0,
      bytes: Array[Byte] = "same text".getBytes(StandardCharsets.UTF_8)
  ) =
    PreparedSemanticDocument(
      "researcher-profile-v1",
      id,
      "researcher:1",
      bytes.toVector,
      "synthetic",
      "researcher",
      None,
      None,
      None,
      None,
      None,
      Some("researcher:1"),
      None,
      run,
      Vector.empty,
      "template-v1",
      "chunk-v1",
      ordinal,
      Vector(InputFileDigest("local/producer.jsonl", 91, digest)),
      Vector("CC-BY-4.0")
    )

  private def embeddingIdentity = Obj(
    "version" -> model.version(settings),
    "model" -> Obj(
      "provider" -> model.provider,
      "modelId" -> model.modelId,
      "revision" -> model.revision,
      "artifactSha256" -> model.artifactSha256,
      "licenseId" -> model.licenseId,
      "dimension" -> model.dimension
    ),
    "settings" -> Obj(
      "normalization" -> settings.normalization,
      "pooling" -> settings.pooling,
      "inputLimitTokens" -> settings.inputLimitTokens,
      "chunkerVersion" -> settings.chunkerVersion,
      "templateVersion" -> settings.templateVersion,
      "settingsHash" -> settings.settingsHash
    )
  )

  test("model version covers every output-affecting declared identity field") {
    val baseline = model.version(settings)
    assertEquals(baseline.length, 64)
    assertNotEquals(baseline, model.version(settings.copy(inputLimitTokens = 257)))
    assertNotEquals(baseline, model.copy(revision = "r2").version(settings))
    assertNotEquals(baseline, model.version(settings.copy(settingsHash = "b" * 64)))
  }

  test(
    "embedding cache identity reuses text across runs while document identity separates equal chunks"
  ) {
    val first = document("doc-a", ordinal = 0)
    val second = document("doc-b", ordinal = 1)
    assertNotEquals(first.documentIdentity, second.documentIdentity)
    val key = EmbeddingCacheKey(first.textHash, model, settings)
    val cache = new InMemoryEmbeddingCache
    cache.putIfAbsent(key, Vector(0.1f, 0.2f, 0.3f))
    assertEquals(
      cache.get(EmbeddingCacheKey(second.textHash, model, settings)),
      Some(Vector(0.1f, 0.2f, 0.3f))
    )
    assertEquals(
      cache.get(EmbeddingCacheKey(first.textHash, model.copy(revision = "r2"), settings)),
      None
    )
    intercept[StorageFailure](cache.putIfAbsent(key, Vector(0.3f, 0.2f, 0.1f)))
  }

  test(
    "provider-managed descriptor identities remain separate while legacy weights version is unchanged"
  ) {
    val legacy = EmbeddingModelIdentity(
      "onnxruntime-cpu",
      "sentence-transformers/all-MiniLM-L6-v2",
      "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "Apache-2.0",
      384
    )
    assertEquals(
      legacy.version(
        EmbeddingSettingsIdentity(
          "l2",
          "attention-mask-mean",
          256,
          "unicode-utf8-codepoint-v1",
          "phase8-template-v1",
          "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
        )
      ),
      "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"
    )
    val native = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
    assertEquals(native.artifactKind, "descriptor")
    assertEquals(native.dimension, 512)
    assertNotEquals(
      native.version(ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity),
      legacy.version(
        EmbeddingSettingsIdentity(
          "l2",
          "attention-mask-mean",
          256,
          "unicode-utf8-codepoint-v1",
          "phase8-template-v1",
          "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
        )
      )
    )
  }

  test(
    "native descriptor cache partition is 512D and mixed legacy weights manifest is rejected before effects"
  ) {
    val native = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
    val nativeSettings = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
    val legacyLabeled = native.copy(artifactKind = "weights")
    val nativeVersion = native.version(nativeSettings)
    assertEquals(native.dimension, 512)
    assertEquals(native.artifactKind, "descriptor")
    assertNotEquals(nativeVersion, legacyLabeled.version(nativeSettings))

    val cacheDir = Files.createTempDirectory("titan-descriptor-cache")
    val cache = new FileEmbeddingCache(cacheDir, 4, 1024 * 1024)
    val doc = document("native-cache").copy(
      templateVersion = nativeSettings.templateVersion,
      chunkerVersion = nativeSettings.chunkerVersion
    )
    val nativeKey = EmbeddingCacheKey(doc.textHash, native, nativeSettings)
    val legacyKey = EmbeddingCacheKey(doc.textHash, legacyLabeled, nativeSettings)
    val vector = Vector.fill(512)(1.0f / math.sqrt(512.0).toFloat)
    cache.putIfAbsent(nativeKey, vector)
    assertEquals(cache.get(nativeKey), Some(vector))
    assertEquals(cache.get(legacyKey), None)

    val provider = new FixedProvider(native, nativeSettings)
    val texts = new FakeTexts
    val vectors = new FakeVectors
    val ledger = new CountingLedger
    val mismatched =
      manifest(Vector(doc), selectedModel = legacyLabeled, selectedSettings = nativeSettings)
    intercept[IllegalArgumentException] {
      new BoundedSemanticManifestIngester(
        provider,
        cache,
        texts,
        vectorAdapter(nativeVersion, vectors, dimension = 512),
        ledger
      ).ingest(mismatched)
    }
    assertEquals(provider.calls, 0)
    assertEquals(texts.persistCalls, 0)
    assertEquals(vectors.putCalls, 0)
    assertEquals(ledger.records.size, 0)
  }

  test("bounded production embedding cache enforces its entry cap with FIFO eviction") {
    val cache = new BoundedInMemoryEmbeddingCache(1)
    val first = EmbeddingCacheKey("1" * 64, model, settings)
    val second = EmbeddingCacheKey("2" * 64, model, settings)
    cache.putIfAbsent(first, Vector(0.1f, 0.2f, 0.3f))
    cache.putIfAbsent(second, Vector(0.3f, 0.2f, 0.1f))
    assertEquals(cache.get(first), None)
    assertEquals(cache.get(second), Some(Vector(0.3f, 0.2f, 0.1f)))
  }

  test("durable semantic manifest round-trips complete documents and rejects tampering") {
    val manifest0 = manifest(Vector(document("doc-roundtrip", ordinal = 2)))
    val encoded = SemanticManifestCodec.encode(manifest0)
    val decoded = SemanticManifestCodec.decode(encoded)
    assertEquals(decoded, manifest0)
    val tampered =
      new String(encoded, StandardCharsets.UTF_8).replace("c2FtZSB0ZXh0", "d2FtZSB0ZXh0")
    intercept[IllegalArgumentException](
      SemanticManifestCodec.decode(tampered.getBytes(StandardCharsets.UTF_8))
    )
  }

  test("file embedding cache restores exact float32 vectors across fresh cache instances") {
    val directory = Files.createTempDirectory("semantic-cache-test-")
    try {
      val key = EmbeddingCacheKey(document("doc-cache").textHash, model, settings)
      new FileEmbeddingCache(directory, 4, 4096).putIfAbsent(key, Vector(0.1f, -0.25f, 1.5f))
      val restored = new FileEmbeddingCache(directory, 4, 4096).get(key)
      assertEquals(restored, Some(Vector(0.1f, -0.25f, 1.5f)))
      assertEquals(
        new FileEmbeddingCache(directory, 4, 4096)
          .get(EmbeddingCacheKey(key.textHash, model.copy(revision = "r2"), settings)),
        None
      )
    } finally {
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("cache publication fails closed when atomic no-replace links are unavailable") {
    val directory = Files.createTempDirectory("semantic-cache-no-atomic-")
    try {
      val key = EmbeddingCacheKey(document("doc-no-atomic").textHash, model, settings)
      val unsupportedPublisher = new EmbeddingCachePublisher {
        def publish(
            completeTemporaryFile: java.nio.file.Path,
            immutableTarget: java.nio.file.Path
        ): Unit =
          throw new UnsupportedOperationException("hard links unavailable")
      }
      val cache = new FileEmbeddingCache(directory, 4, 4096, unsupportedPublisher)
      val failure = intercept[StorageFailure](cache.putIfAbsent(key, Vector(0.1f, 0.2f, 0.3f)))
      assertEquals(failure.code, "AtomicPublicationUnavailable")
      assertEquals(cache.get(key), None)
    } finally {
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("separate cache instances coordinate entry capacity across concurrent writers") {
    val directory = Files.createTempDirectory("semantic-cache-capacity-")
    val start = new CountDownLatch(1)
    val successes = new AtomicInteger(0)
    val rejections = new AtomicInteger(0)
    val keyA = EmbeddingCacheKey("b" * 64, model, settings)
    val keyB = EmbeddingCacheKey("c" * 64, model, settings)
    val threads = Vector(keyA, keyB).map { key =>
      new Thread(new Runnable {
        override def run(): Unit = {
          start.await()
          try {
            new FileEmbeddingCache(directory, 1, 4096).putIfAbsent(key, Vector(0.1f, 0.2f, 0.3f))
            successes.incrementAndGet()
            ()
          } catch { case _: IllegalArgumentException => rejections.incrementAndGet(); () }
        }
      })
    }
    try {
      threads.foreach(_.start())
      start.countDown()
      threads.foreach(_.join(7000L))
      assert(threads.forall(thread => !thread.isAlive), "cache capacity lock must remain bounded")
      assertEquals(successes.get(), 1)
      assertEquals(rejections.get(), 1)
      val cache = new FileEmbeddingCache(directory, 1, 4096)
      assertEquals(cache.get(keyA).isDefined ^ cache.get(keyB).isDefined, true)
    } finally {
      threads.foreach(t => if (t.isAlive) t.interrupt())
      val paths = Files.walk(directory)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally paths.close()
    }
  }

  test("manifest rejects document provenance that differs from the complete manifest run") {
    val changed = document("doc-x").copy(run = run.copy(policyVersion = "another-policy"))
    intercept[IllegalArgumentException] {
      SemanticManifest(
        "m1",
        run,
        Vector(changed),
        model,
        settings,
        SemanticIngestionBounds(2, 1024, 2, 1024, 3, System.currentTimeMillis() + 10000)
      )
    }
  }

  test("semantic RunLedger progress uses a strict additive schema and preserves local proofs") {
    val doc = document("doc-ledger")
    val row = Obj(
      "manifestId" -> "manifest-1",
      "documentId" -> doc.documentId,
      "textHash" -> doc.textHash,
      "outcome" -> "completed",
      "attempts" -> 3,
      "retries" -> 1,
      "textReference" -> Null,
      "vectorIndex" -> doc.index,
      "vectorKey" -> "vector-key",
      "detail" -> Null,
      "sourceArtifacts" -> Arr(
        Obj("path" -> "local/producer.jsonl", "bytes" -> 91, "sha256" -> digest)
      ),
      "licenseEvidence" -> Arr("CC-BY-4.0"),
      "templateVersion" -> doc.templateVersion,
      "chunkerVersion" -> doc.chunkerVersion,
      "chunkOrdinal" -> doc.chunkOrdinal,
      "documentIdentity" -> doc.documentIdentity,
      "embeddingIdentity" -> embeddingIdentity,
      "failureCodes" -> Arr("Throttle")
    )
    val recordId = "event-1"
    val item = DdbItem(
      DdbTable.RunLedger,
      run.runId,
      s"semantic-ingestion-progress#$recordId",
      DdbPayloadSchema.payload(
        DdbTable.RunLedger,
        "semantic-ingestion-progress",
        run,
        Obj(
          "recordType" -> "semantic-ingestion-progress",
          "recordId" -> recordId,
          "producerRow" -> row
        )
      )
    )
    DdbPayloadSchema.validate(item)
    val malformedPayload =
      DdbPayloadSchema.payload(
        DdbTable.RunLedger,
        "semantic-ingestion-progress",
        run,
        Obj(
          "recordType" -> "semantic-ingestion-progress",
          "recordId" -> recordId,
          "producerRow" -> Obj.from(row.obj.toSeq :+ ("unexpected" -> Bool(true)))
        )
      )
    val malformed = DdbItem(
      DdbTable.RunLedger,
      run.runId,
      s"semantic-ingestion-progress#$recordId",
      malformedPayload,
      DdbItem.fingerprint(
        DdbTable.RunLedger,
        run.runId,
        s"semantic-ingestion-progress#$recordId",
        malformedPayload
      )
    )
    intercept[IllegalArgumentException](DdbPayloadSchema.validate(malformed))
  }

  test("manifest bounds cap attempts at five") {
    intercept[IllegalArgumentException] {
      SemanticIngestionBounds(1, 100, 1, 100, 6, System.currentTimeMillis() + 10000)
    }
  }

  private final class FakeVectors(uncertainOnce: Boolean = false) extends S3VectorsTransport {
    val stored = mutable.Map.empty[(String, String), String]
    var putCalls = 0
    var failNext = uncertainOnce
    var throttleAlways = false
    var nextRejections = Vector.empty[VectorRejection]
    def createVectorBucket(request: Value): Unit = ()
    def createIndex(request: Value): Unit = ()
    def getFingerprint(bucket: String, index: String, key: String): Option[String] =
      stored.get(index -> key)
    def putVectors(request: Value): Vector[VectorRejection] = {
      putCalls += 1
      if (failNext) {
        failNext = false
        throw new RuntimeException("connection closed after dispatch")
      }
      if (throttleAlways)
        throw StorageFailure("ThrottlingException", "temporary throttling", retryable = true)
      if (nextRejections.nonEmpty) {
        val rejected = nextRejections
        nextRejections = Vector.empty
        return rejected
      }
      request("vectors").arr.foreach { vector =>
        stored.update(
          request("indexName").str -> vector("key").str,
          vector("metadata")("identityFingerprint").str
        )
      }
      Vector.empty
    }
    def queryVectors(request: Value): Vector[VectorHit] = Vector.empty
  }

  private final class FakeTexts(
      corruptReadback: Boolean = false,
      afterRead: () => Unit = () => ()
  ) extends AuthoritativeTextStore {
    val stored = mutable.Map.empty[String, Vector[Byte]]
    var persistCalls = 0
    var readCalls = 0
    def persist(doc: PreparedSemanticDocument): SourceReference = {
      persistCalls += 1
      val ref = SourceReference(
        s"s3://fixture/${doc.documentId}-${doc.textHash}",
        "v1",
        doc.textHash,
        doc.textUtf8.size
      )
      stored.update(ref.uri, doc.textUtf8)
      ref
    }
    def readExact(ref: SourceReference): Vector[Byte] = {
      readCalls += 1
      val result = if (corruptReadback) Vector[Byte](0) else stored(ref.uri)
      afterRead()
      result
    }
  }

  private final class CountingLedger extends SemanticRunLedger {
    val records = mutable.ArrayBuffer.empty[SemanticDocumentResult]
    def record(
        manifest: SemanticManifest,
        document: PreparedSemanticDocument,
        result: SemanticDocumentResult
    ): Unit = records += result
  }

  /** Releases a test gate on every path and preserves the body failure if cleanup also fails. */
  private def withBoundedBlockedCallCleanup[A](
      release: java.util.concurrent.CountDownLatch,
      finished: java.util.concurrent.CountDownLatch
  )(body: => A): A = {
    var result: A = null.asInstanceOf[A]
    var primaryFailure: Throwable = null
    try result = body
    catch { case error: Throwable => primaryFailure = error }
    finally {
      release.countDown()
      try {
        if (!finished.await(2, java.util.concurrent.TimeUnit.SECONDS))
          throw new AssertionError("blocked fixture did not finish during bounded cleanup")
      } catch {
        case interrupted: InterruptedException =>
          Thread.currentThread().interrupt()
          if (primaryFailure == null) primaryFailure = interrupted
          else if (primaryFailure ne interrupted) primaryFailure.addSuppressed(interrupted)
        case cleanupFailure: Throwable =>
          if (primaryFailure == null) primaryFailure = cleanupFailure
          else if (primaryFailure ne cleanupFailure) primaryFailure.addSuppressed(cleanupFailure)
      }
    }
    if (primaryFailure != null) throw primaryFailure
    result
  }

  private def assertLedgerMatchesResults(
      report: SemanticIngestionReport,
      ledger: CountingLedger,
      expectedDocumentIds: Set[String]
  ): Unit = {
    assertEquals(ledger.records.size, expectedDocumentIds.size)
    assertEquals(report.results.size, expectedDocumentIds.size)
    assertEquals(report.results.map(_.documentId).toSet, expectedDocumentIds)
    assertEquals(ledger.records.map(_.documentId).toSet, expectedDocumentIds)
    assertEquals(ledger.records.map(_.documentId).distinct.size, expectedDocumentIds.size)
    expectedDocumentIds.foreach { documentId =>
      val reported = report.results.find(_.documentId == documentId).get
      val recorded = ledger.records.find(_.documentId == documentId).get
      assertEquals(recorded.outcome, reported.outcome)
      assertEquals(recorded.failureCodes, reported.failureCodes)
    }
  }

  private final class FixedProvider(
      val model: EmbeddingModelIdentity,
      val settings: EmbeddingSettingsIdentity,
      failOnce: Boolean = false,
      wrongDimension: Boolean = false,
      block: Boolean = false,
      blockRelease: java.util.concurrent.CountDownLatch =
        new java.util.concurrent.CountDownLatch(0),
      blockStarted: java.util.concurrent.CountDownLatch =
        new java.util.concurrent.CountDownLatch(0),
      blockInterrupted: java.util.concurrent.CountDownLatch =
        new java.util.concurrent.CountDownLatch(0),
      // Reaches the outermost finally after embedding output materialization; not pool-worker exit.
      blockFinished: java.util.concurrent.CountDownLatch =
        new java.util.concurrent.CountDownLatch(0)
  ) extends EmbeddingProvider {
    var calls = 0
    var shouldFail = failOnce
    def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = {
      calls += 1
      try {
        if (block) {
          blockStarted.countDown()
          try {
            if (!blockRelease.await(10, java.util.concurrent.TimeUnit.SECONDS))
              throw new AssertionError("provider fixture release was not signaled")
          } catch {
            case _: InterruptedException =>
              blockInterrupted.countDown()
              Thread.currentThread().interrupt()
          }
        }
        if (shouldFail) {
          shouldFail = false
          throw StorageFailure("Throttle", "temporary local-provider failure", true)
        }
        inputs.map(i =>
          EmbeddedVector(
            i.textHash,
            if (wrongDimension) Vector(1f) else Vector(0.1f, 0.2f, 0.3f)
          )
        )
      } finally {
        if (block) blockFinished.countDown()
      }
    }
  }

  private def vectorAdapter(
      modelVersion: String,
      transport: FakeVectors,
      metadataByteLimit: Int = 1500,
      attempts: Int = 3,
      dimension: Int = 3
  ) = {
    val registry = new VectorIdentityRegistry {
      def reserve(bucket: String, record: VectorRecord): VectorReservation =
        VectorReservation.Reserved
    }
    val configs =
      RequiredVectorIndexes.names.map(n => VectorIndexConfig(n, dimension, modelVersion, "cosine"))
    new S3VectorsAdapter(
      transport,
      registry,
      "fixture-bucket",
      configs,
      NoopRetrySleeper,
      maxFilterableMetadataBytes = metadataByteLimit,
      maxAttempts = attempts
    )
  }

  private def vectorRecord(key: String = "compatibility-key"): VectorRecord = {
    val doc = document("compatibility-document")
    val reference =
      SourceReference("s3://fixture-bucket/text.txt", "version-1", doc.textHash, doc.textUtf8.size)
    val metadata = VectorMetadata(
      Some(doc.entityId),
      None,
      None,
      doc.sourceDataset,
      None,
      None,
      None,
      doc.documentType,
      run,
      model.version(settings),
      reference,
      doc.templateVersion,
      doc.chunkerVersion,
      doc.chunkOrdinal,
      Some(doc.entityId),
      Some(doc.documentId)
    )
    VectorRecord("researcher-profile-v1", key, Vector(0.1f, 0.2f, 0.3f), metadata)
  }

  private def manifest(
      docs: Vector[PreparedSemanticDocument],
      selectedRun: RunProvenance = run,
      selectedModel: EmbeddingModelIdentity = model,
      selectedSettings: EmbeddingSettingsIdentity = settings,
      deadline: Long = System.currentTimeMillis() + 30000
  ) = SemanticManifest(
    "manifest-1",
    selectedRun,
    docs,
    selectedModel,
    selectedSettings,
    SemanticIngestionBounds(20, 65536, 20, 65536, 3, deadline)
  )

  test("legacy vector writes preserve terminal rejection counts while bounded writes stay typed") {
    val legacyThrottle = new FakeVectors
    legacyThrottle.throttleAlways = true
    val legacy = vectorAdapter(model.version(settings), legacyThrottle, attempts = 2)
      .write(Vector(vectorRecord()))
    assertEquals(legacy.written, 0)
    assertEquals(legacy.retriedCalls, 1)
    assertEquals(legacy.rejected.size, 1)
    assertEquals(legacy.transientFailures.size, 0)
    assertEquals(legacy.unresolved.size, 0)
    assert(legacy.rejected.head.reason.contains("ThrottlingException"))
    assertEquals(
      legacy.failureKindsByKey("researcher-profile-v1" -> "compatibility-key"),
      VectorTerminalKind.Transient
    )

    val typedThrottle = new FakeVectors
    typedThrottle.throttleAlways = true
    val typed = vectorAdapter(model.version(settings), typedThrottle, attempts = 2)
      .writeWithin(Vector(vectorRecord()), 2, Long.MaxValue, () => System.currentTimeMillis())
    assertEquals(typed.rejected.size, 0)
    assertEquals(typed.transientFailures.size, 1)
    assertEquals(typed.unresolved.size, 0)
    assertEquals(
      typed.rejected
        .map(r => r.index -> r.key)
        .toSet
        .intersect(
          typed.transientFailures.map(r => r.index -> r.key).toSet ++
            typed.unresolved.map(r => r.index -> r.key).toSet
        ),
      Set.empty
    )

    val malformedLegacyTransport = new FakeVectors
    malformedLegacyTransport.nextRejections =
      Vector(VectorRejection("other-index", "other-key", "forged"))
    val malformedLegacy = vectorAdapter(model.version(settings), malformedLegacyTransport)
      .write(Vector(vectorRecord()))
    assertEquals(malformedLegacy.rejected.size, 1)
    assert(malformedLegacy.rejected.head.reason.contains("unrequested vector"))
    assertEquals(malformedLegacy.unresolved.size, 0)
    assertEquals(
      malformedLegacy.failureKindsByKey("researcher-profile-v1" -> "compatibility-key"),
      VectorTerminalKind.Uncertain
    )

    val malformedTypedTransport = new FakeVectors
    malformedTypedTransport.nextRejections =
      Vector(VectorRejection("other-index", "other-key", "forged"))
    val malformedTyped = vectorAdapter(model.version(settings), malformedTypedTransport)
      .writeWithin(Vector(vectorRecord()), 3, Long.MaxValue, () => System.currentTimeMillis())
    assertEquals(malformedTyped.rejected.size, 0)
    assertEquals(malformedTyped.unresolved.size, 1)
  }

  test(
    "bounded ingestion caches embeddings, skips only an unchanged destination vector, and exact-reads text"
  ) {
    val transport = new FakeVectors
    val textStore = new FakeTexts
    val ledger = new CountingLedger
    val provider = new FixedProvider(model, settings)
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      new InMemoryEmbeddingCache,
      textStore,
      vectorAdapter(model.version(settings), transport),
      ledger
    )
    val doc = document("doc-same")
    val first = ingester.ingest(manifest(Vector(doc)))
    val repeated = ingester.ingest(manifest(Vector(doc)))
    assertEquals(first.completed, 1)
    assertEquals(repeated.skipped, 1)
    assertEquals(provider.calls, 1)
    assertEquals(transport.putCalls, 1)
    assertEquals(first.results.head.text.map(textStore.readExact), Some(doc.textUtf8))
  }

  test("bounded ingestion preserves distinct chunk identities and reuses embeddings across runs") {
    val transport = new FakeVectors
    val textStore = new FakeTexts
    val provider = new FixedProvider(model, settings)
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      new InMemoryEmbeddingCache,
      textStore,
      vectorAdapter(model.version(settings), transport),
      new CountingLedger
    )
    val chunk0 = document("same-entity-chunk-0", ordinal = 0)
    val chunk1 = document("same-entity-chunk-1", ordinal = 1)
    val first = ingester.ingest(manifest(Vector(chunk0, chunk1)))
    val nextRun = run.copy(runId = "semantic-run-2")
    val secondDoc = chunk0.copy(run = nextRun)
    val second = ingester.ingest(manifest(Vector(secondDoc), selectedRun = nextRun))
    assertEquals(first.completed, 2)
    assertEquals(second.completed, 1)
    assertEquals(provider.calls, 1)
    assertEquals(transport.putCalls, 2)
    assertEquals(transport.stored.size, 3)
    assertNotEquals(chunk0.documentIdentity, chunk1.documentIdentity)

    val changed = ingester.ingest(
      manifest(Vector(chunk0.copy(textUtf8 = "changed".getBytes(StandardCharsets.UTF_8).toVector)))
    )
    assertEquals(changed.completed, 1)
    assertEquals(provider.calls, 2)
    assertEquals(transport.putCalls, 3)
    assertEquals(transport.stored.size, 4)
  }

  test("provider retry accounting and deadline rejection are truthful") {
    val transport = new FakeVectors
    val textStore = new FakeTexts
    val ledger = new CountingLedger
    val provider = new FixedProvider(model, settings, failOnce = true)
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      new InMemoryEmbeddingCache,
      textStore,
      vectorAdapter(model.version(settings), transport),
      ledger
    )
    val retried = ingester.ingest(manifest(Vector(document("doc-retry"))))
    assertEquals(retried.retries, 1)
    assertEquals(retried.results.head.retries, 1)
    assertEquals(retried.results.head.attempts, 5)
    assertEquals(retried.results.head.failureCodes, Vector("Throttle"))
    assertEquals(transport.putCalls, 1)

    val beforeWrites = transport.putCalls
    val expired = ingester.ingest(
      manifest(Vector(document("doc-expired")), deadline = System.currentTimeMillis() - 1)
    )
    assertEquals(expired.unresolved, 1)
    assertEquals(transport.putCalls, beforeWrites)
  }

  test("provider stage-deadline hard timeout records outcome uncertainty in bounded RunLedger") {
    val transport = new FakeVectors
    val textStore = new FakeTexts
    val ledger = new CountingLedger
    val cachePutCalls = new java.util.concurrent.atomic.AtomicInteger(0)
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] = None
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit =
        cachePutCalls.incrementAndGet()
    }
    val blockStarted = new java.util.concurrent.CountDownLatch(1)
    val blockInterrupted = new java.util.concurrent.CountDownLatch(1)
    val blockFinished = new java.util.concurrent.CountDownLatch(1)
    val blockRelease = new java.util.concurrent.CountDownLatch(1)
    val provider = new FixedProvider(
      model,
      settings,
      block = true,
      blockRelease = blockRelease,
      blockStarted = blockStarted,
      blockInterrupted = blockInterrupted,
      blockFinished = blockFinished
    )
    val fixedNow = 1000000L
    val stageTimeoutMillis = 1000L
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      cache,
      textStore,
      vectorAdapter(model.version(settings), transport),
      ledger,
      () => fixedNow
    )
    val initial = manifest(
      Vector(document("doc-provider-timeout")),
      deadline = fixedNow + stageTimeoutMillis
    )
    withBoundedBlockedCallCleanup(blockRelease, blockFinished) {
      val started = System.nanoTime()
      val report = ingester.ingest(initial)
      assert((System.nanoTime() - started) < 3000000000L)
      assert(blockStarted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(blockInterrupted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(blockFinished.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assertEquals(provider.calls, 1)
      assertEquals(report.results.head.outcome, SemanticOutcome.OutcomeUncertain)
      assertEquals(report.results.head.failureCodes, Vector("ContractTimeout"))
      assertLedgerMatchesResults(report, ledger, Set("doc-provider-timeout"))
      assertEquals(ledger.records.head.outcome, SemanticOutcome.OutcomeUncertain)
      assertEquals(cachePutCalls.get(), 0)
      assertEquals(textStore.persistCalls, 0)
      assertEquals(transport.putCalls, 0)
    }
  }

  test("uncertain vector and corrupt exact-text outcomes remain unresolved and retain pointers") {
    val transport = new FakeVectors(uncertainOnce = true)
    val textStore = new FakeTexts
    val provider = new FixedProvider(model, settings)
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      new InMemoryEmbeddingCache,
      textStore,
      vectorAdapter(model.version(settings), transport),
      new CountingLedger
    )
    val uncertain = ingester.ingest(manifest(Vector(document("doc-uncertain"))))
    assertEquals(uncertain.unresolved, 1)
    assert(uncertain.results.head.text.nonEmpty)
    assertEquals(uncertain.results.head.attempts, 4)
    val resumed = ingester.ingest(manifest(Vector(document("doc-uncertain"))))
    assertEquals(resumed.completed, 1)
    assertEquals(provider.calls, 1)

    val badText = new FakeTexts(corruptReadback = true)
    val secondIngester = new BoundedSemanticManifestIngester(
      new FixedProvider(model, settings),
      new InMemoryEmbeddingCache,
      badText,
      vectorAdapter(model.version(settings), new FakeVectors),
      new CountingLedger
    )
    val bad = secondIngester.ingest(manifest(Vector(document("doc-corrupt"))))
    assertEquals(bad.unresolved, 1)
    assert(bad.results.head.text.nonEmpty)
  }

  test("invalid provider dimensions fail before text or vector effects") {
    val transport = new FakeVectors
    val textStore = new FakeTexts
    val provider = new FixedProvider(model, settings, wrongDimension = true)
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      new InMemoryEmbeddingCache,
      textStore,
      vectorAdapter(model.version(settings), transport),
      new CountingLedger
    )
    val report = ingester.ingest(manifest(Vector(document("doc-bad-dimension"))))
    assertEquals(report.rejected, 1)
    assertEquals(textStore.persistCalls, 0)
    assertEquals(transport.putCalls, 0)
  }

  test("vector metadata preflight is a permanent rejection before vector effects") {
    val transport = new FakeVectors
    val textStore = new FakeTexts
    val provider = new FixedProvider(model, settings)
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      new InMemoryEmbeddingCache,
      textStore,
      vectorAdapter(model.version(settings), transport, metadataByteLimit = 10),
      new CountingLedger
    )
    val report = ingester.ingest(manifest(Vector(document("doc-metadata-cap"))))
    assertEquals(report.rejected, 1)
    assertEquals(report.unresolved, 0)
    assertEquals(transport.putCalls, 0)
  }

  test("embedding failure in a mixed cached batch leaves cached document accounting independent") {
    val transport = new FakeVectors
    val textStore = new FakeTexts
    val docCached = document("doc-cached")
    val docMiss = document("doc-miss", bytes = "miss text".getBytes(StandardCharsets.UTF_8))
    val cache = new InMemoryEmbeddingCache
    cache.putIfAbsent(
      EmbeddingCacheKey(docCached.textHash, model, settings),
      Vector(0.1f, 0.2f, 0.3f)
    )
    val provider = new FixedProvider(model, settings, failOnce = true)
    val ingester = new BoundedSemanticManifestIngester(
      provider,
      cache,
      textStore,
      vectorAdapter(model.version(settings), transport),
      new CountingLedger
    )
    val initial = manifest(Vector(docCached, docMiss))
    val bounded = initial.copy(bounds = initial.bounds.copy(maxAttempts = 1))
    val report = ingester.ingest(bounded)
    assertEquals(report.completed, 1)
    assertEquals(report.unresolved, 1)
    val cachedResult = report.results.find(_.documentId == docCached.documentId).get
    val missResult = report.results.find(_.documentId == docMiss.documentId).get
    assertEquals(cachedResult.attempts, 3)
    assertEquals(cachedResult.retries, 0)
    assertEquals(cachedResult.failureCodes, Vector.empty)
    assertEquals(missResult.attempts, 1)
    assertEquals(missResult.failureCodes, Vector("Throttle"))
    assertEquals(transport.putCalls, 1)
  }

  test("corrupt durable cache entry is rejected without re-embedding or document effects") {
    val directory = Files.createTempDirectory("semantic-corrupt-cache")
    val doc = document("doc-corrupt-cache")
    val cache = new FileEmbeddingCache(directory, 4, 4096)
    val key = EmbeddingCacheKey(doc.textHash, model, settings)
    cache.putIfAbsent(key, Vector(0.1f, 0.2f, 0.3f))
    val entries = Files.newDirectoryStream(directory, "*.json")
    try Files.write(entries.iterator().next(), "{}".getBytes(StandardCharsets.UTF_8))
    finally entries.close()
    val provider = new FixedProvider(model, settings)
    val texts = new FakeTexts
    val vectors = new FakeVectors
    val ledger = new CountingLedger
    val report = new BoundedSemanticManifestIngester(
      provider,
      cache,
      texts,
      vectorAdapter(model.version(settings), vectors),
      ledger
    ).ingest(manifest(Vector(doc)))
    assertEquals(report.rejected, 1)
    assertEquals(report.results.head.attempts, 0)
    assertEquals(report.results.head.detail, Some("CorruptCacheEntry"))
    assertEquals(provider.calls, 0)
    assertEquals(texts.persistCalls, 0)
    assertEquals(vectors.putCalls, 0)
    assertEquals(ledger.records.map(_.outcome).toVector, Vector(SemanticOutcome.RejectedPermanent))
  }

  test("later cache failure preserves earlier batch completion and source/vector effects") {
    val first = document("a-first-batch")
    val second =
      document("b-second-batch", bytes = "different text".getBytes(StandardCharsets.UTF_8))
    val brokenHash = second.textHash
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] =
        if (key.textHash == brokenHash) throw new RuntimeException("private cache path") else None
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit = ()
    }
    val texts = new FakeTexts
    val vectors = new FakeVectors
    val ledger = new CountingLedger
    val initial = manifest(Vector(first, second))
    val bounded = initial.copy(bounds = initial.bounds.copy(maxBatchDocuments = 1))
    val report = new BoundedSemanticManifestIngester(
      new FixedProvider(model, settings),
      cache,
      texts,
      vectorAdapter(model.version(settings), vectors),
      ledger
    ).ingest(bounded)
    assertEquals(report.completed, 1)
    assertEquals(report.unresolved, 1)
    assertEquals(
      report.results.find(_.documentId == first.documentId).get.outcome,
      SemanticOutcome.Completed
    )
    assertEquals(
      report.results.find(_.documentId == second.documentId).get.detail,
      Some("CacheReadFailure")
    )
    assertEquals(report.results.find(_.documentId == second.documentId).get.attempts, 0)
    assertEquals(texts.persistCalls, 1)
    assertEquals(vectors.putCalls, 1)
    assertEquals(ledger.records.size, 2)
  }

  test("cache stage-deadline timeout stays read-only transient and records later documents") {
    val first = document("a-cache-timeout")
    val second =
      document("b-after-cache-timeout", bytes = "another text".getBytes(StandardCharsets.UTF_8))
    val cacheStarted = new java.util.concurrent.CountDownLatch(1)
    val cacheInterrupted = new java.util.concurrent.CountDownLatch(1)
    // Marks exit from the timed-out get body, not termination of the shared pool worker.
    val cacheFinished = new java.util.concurrent.CountDownLatch(1)
    val cacheRelease = new java.util.concurrent.CountDownLatch(1)
    val cachePutCalls = new java.util.concurrent.atomic.AtomicInteger(0)
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] = {
        cacheStarted.countDown()
        try {
          try {
            if (!cacheRelease.await(10, java.util.concurrent.TimeUnit.SECONDS))
              throw new AssertionError("cache fixture release was not signaled")
          } catch {
            case _: InterruptedException =>
              cacheInterrupted.countDown()
              Thread.currentThread().interrupt()
          }
          None
        } finally cacheFinished.countDown()
      }
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit =
        cachePutCalls.incrementAndGet()
    }
    val texts = new FakeTexts
    val vectors = new FakeVectors
    val ledger = new CountingLedger
    val fixedNow = 1000000L
    val stageTimeoutMillis = 1000L
    val initial = manifest(
      Vector(first, second),
      deadline = fixedNow + stageTimeoutMillis
    )
    val bounded = initial.copy(bounds = initial.bounds.copy(maxBatchDocuments = 1))
    withBoundedBlockedCallCleanup(cacheRelease, cacheFinished) {
      val started = System.nanoTime()
      val report = new BoundedSemanticManifestIngester(
        new FixedProvider(model, settings),
        cache,
        texts,
        vectorAdapter(model.version(settings), vectors),
        ledger,
        () => fixedNow
      ).ingest(bounded)
      assert((System.nanoTime() - started) < 3000000000L)
      assert(cacheStarted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(cacheInterrupted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(cacheFinished.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assertEquals(report.unresolved, 2)
      assert(report.results.forall(_.attempts == 0))
      assertEquals(report.results.map(_.outcome).toSet, Set(SemanticOutcome.FailedTransient))
      assertEquals(ledger.records.map(_.outcome).toSet, Set(SemanticOutcome.FailedTransient))
      assertEquals(cachePutCalls.get(), 0)
      assertEquals(texts.persistCalls, 0)
      assertEquals(vectors.putCalls, 0)
      assertEquals(ledger.records.size, 2)
      assertLedgerMatchesResults(report, ledger, Set(first.documentId, second.documentId))
    }
  }

  test("cache stage-deadline timeout aborts same-batch documents before downstream dispatch") {
    val cachedDoc = document("a-cached-before-timeout")
    val timedOutDoc = document(
      "b-cache-timeout",
      bytes = "unique cache timeout text".getBytes(StandardCharsets.UTF_8)
    )
    val cachedKey = EmbeddingCacheKey(cachedDoc.textHash, model, settings)
    val cacheStarted = new java.util.concurrent.CountDownLatch(1)
    val cacheInterrupted = new java.util.concurrent.CountDownLatch(1)
    // Marks exit from the timed-out get body, not termination of the shared pool worker.
    val cacheFinished = new java.util.concurrent.CountDownLatch(1)
    val cacheRelease = new java.util.concurrent.CountDownLatch(1)
    val cachePutCalls = new java.util.concurrent.atomic.AtomicInteger(0)
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] =
        if (key == cachedKey) Some(Vector(0.1f, 0.2f, 0.3f))
        else {
          cacheStarted.countDown()
          try {
            try {
              if (!cacheRelease.await(10, java.util.concurrent.TimeUnit.SECONDS))
                throw new AssertionError("cache fixture release was not signaled")
            } catch {
              case _: InterruptedException =>
                cacheInterrupted.countDown()
                Thread.currentThread().interrupt()
            }
            None
          } finally cacheFinished.countDown()
        }
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit =
        cachePutCalls.incrementAndGet()
    }
    val provider = new FixedProvider(model, settings)
    val texts = new FakeTexts
    val vectors = new FakeVectors
    val ledger = new CountingLedger
    val fixedNow = 1000000L
    val stageTimeoutMillis = 1000L
    val initial = manifest(
      Vector(cachedDoc, timedOutDoc),
      deadline = fixedNow + stageTimeoutMillis
    )
    withBoundedBlockedCallCleanup(cacheRelease, cacheFinished) {
      val started = System.nanoTime()
      val report = new BoundedSemanticManifestIngester(
        provider,
        cache,
        texts,
        vectorAdapter(model.version(settings), vectors),
        ledger,
        () => fixedNow
      ).ingest(initial)
      assert((System.nanoTime() - started) < 3000000000L)
      assert(cacheStarted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(cacheInterrupted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(cacheFinished.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assertEquals(report.unresolved, 2)
      assert(report.results.forall(_.outcome == SemanticOutcome.FailedTransient))
      assert(report.results.forall(_.attempts == 0))
      assertEquals(provider.calls, 0)
      assertEquals(cachePutCalls.get(), 0)
      assertEquals(texts.persistCalls, 0)
      assertEquals(vectors.putCalls, 0)
      assertEquals(ledger.records.size, 2)
      assertLedgerMatchesResults(
        report,
        ledger,
        Set(cachedDoc.documentId, timedOutDoc.documentId)
      )
    }
  }

  test("cache exception is sanitized and preserved when bounded ledger finalization also fails") {
    val doc = document("doc-dual-failure")
    val original = new RuntimeException("sensitive local path")
    val cacheThread = new java.util.concurrent.atomic.AtomicReference[Thread]()
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] = {
        cacheThread.set(Thread.currentThread())
        throw original
      }
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit = ()
    }
    val ledgerFailure = new RuntimeException("ledger unavailable")
    val ledger = new SemanticRunLedger {
      def record(
          manifest: SemanticManifest,
          document: PreparedSemanticDocument,
          result: SemanticDocumentResult
      ): Unit =
        throw ledgerFailure
    }
    val failure = intercept[RuntimeException] {
      new BoundedSemanticManifestIngester(
        new FixedProvider(model, settings),
        cache,
        new FakeTexts,
        vectorAdapter(model.version(settings), new FakeVectors),
        ledger
      ).ingest(manifest(Vector(doc)))
    }
    assert(failure eq original)
    assertEquals(failure.getSuppressed.toVector, Vector(ledgerFailure))
    cacheThread.get().join(1000L)
    assert(!cacheThread.get().isAlive)
  }

  test("permanent cache storage failure is rejected and does not reach downstream effects") {
    val doc = document("doc-permanent-cache-failure")
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] =
        throw StorageFailure("PrivateCacheBackendCode", "private backend detail", retryable = false)
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit = ()
    }
    val texts = new FakeTexts
    val vectors = new FakeVectors
    val ledger = new CountingLedger
    val report = new BoundedSemanticManifestIngester(
      new FixedProvider(model, settings),
      cache,
      texts,
      vectorAdapter(model.version(settings), vectors),
      ledger
    ).ingest(manifest(Vector(doc)))
    assertEquals(report.rejected, 1)
    assertEquals(report.results.head.detail, Some("CacheReadFailure"))
    assertEquals(report.results.head.attempts, 0)
    assertEquals(texts.persistCalls, 0)
    assertEquals(vectors.putCalls, 0)
    assertEquals(ledger.records.head.outcome, SemanticOutcome.RejectedPermanent)
  }

  test("cache stage-deadline timeout remains primary if ledger finalization also fails") {
    val doc = document("doc-timeout-dual-failure")
    val cacheThread = new java.util.concurrent.atomic.AtomicReference[Thread]()
    val cacheStarted = new java.util.concurrent.CountDownLatch(1)
    val cacheInterrupted = new java.util.concurrent.CountDownLatch(1)
    // Marks exit from the timed-out get body, not termination of the shared pool worker.
    val cacheFinished = new java.util.concurrent.CountDownLatch(1)
    val cacheRelease = new java.util.concurrent.CountDownLatch(1)
    val cachePutCalls = new java.util.concurrent.atomic.AtomicInteger(0)
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] = {
        cacheThread.set(Thread.currentThread())
        cacheStarted.countDown()
        try {
          try {
            if (!cacheRelease.await(10, java.util.concurrent.TimeUnit.SECONDS))
              throw new AssertionError("cache fixture release was not signaled")
          } catch {
            case _: InterruptedException =>
              cacheInterrupted.countDown()
              Thread.currentThread().interrupt()
          }
          None
        } finally cacheFinished.countDown()
      }
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit =
        cachePutCalls.incrementAndGet()
    }
    val ledgerFailure = new RuntimeException("ledger unavailable")
    val ledger = new SemanticRunLedger {
      def record(
          manifest: SemanticManifest,
          document: PreparedSemanticDocument,
          result: SemanticDocumentResult
      ): Unit =
        throw ledgerFailure
    }
    val fixedNow = 1000000L
    val stageTimeoutMillis = 1000L
    val initial = manifest(Vector(doc), deadline = fixedNow + stageTimeoutMillis)
    val texts = new FakeTexts
    val vectors = new FakeVectors
    withBoundedBlockedCallCleanup(cacheRelease, cacheFinished) {
      val started = System.nanoTime()
      val failure = intercept[StorageFailure] {
        new BoundedSemanticManifestIngester(
          new FixedProvider(model, settings),
          cache,
          texts,
          vectorAdapter(model.version(settings), vectors),
          ledger,
          () => fixedNow
        ).ingest(initial)
      }
      assert((System.nanoTime() - started) < 3000000000L)
      assert(cacheStarted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(cacheInterrupted.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assert(cacheFinished.await(1, java.util.concurrent.TimeUnit.SECONDS))
      assertEquals(failure.code, "ContractTimeout")
      assertEquals(failure.getSuppressed.toVector, Vector(ledgerFailure))
      assertEquals(cachePutCalls.get(), 0)
      assertEquals(texts.persistCalls, 0)
      assertEquals(vectors.putCalls, 0)
      val worker = cacheThread.get()
      assert(worker != null)
      worker.join(1000L)
      assert(!worker.isAlive)
    }
  }

  test("same throwable from cache and ledger preserves the primary without self-suppression") {
    val doc = document("doc-self-suppression")
    val sharedFailure = new RuntimeException("shared failure")
    val cache = new EmbeddingCache {
      def get(key: EmbeddingCacheKey): Option[Vector[Float]] = throw sharedFailure
      def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit = ()
    }
    val ledger = new SemanticRunLedger {
      def record(
          manifest: SemanticManifest,
          document: PreparedSemanticDocument,
          result: SemanticDocumentResult
      ): Unit = throw sharedFailure
    }
    val failure = intercept[RuntimeException] {
      new BoundedSemanticManifestIngester(
        new FixedProvider(model, settings),
        cache,
        new FakeTexts,
        vectorAdapter(model.version(settings), new FakeVectors),
        ledger
      ).ingest(manifest(Vector(doc)))
    }
    assert(failure eq sharedFailure)
    assertEquals(failure.getSuppressed.toVector, Vector.empty)
  }

  test("post-text fallback preserves exact dispatch attempts and reference on permanent failure") {
    val doc = document("doc-post-text-fallback")
    val initial = manifest(Vector(doc))
    val clock = new java.util.concurrent.atomic.AtomicLong(System.currentTimeMillis())
    val activated = new java.util.concurrent.atomic.AtomicBoolean(false)
    val failVectorPreflight = new java.util.concurrent.atomic.AtomicBoolean(true)
    val ingestThread = Thread.currentThread()
    val texts = new FakeTexts(afterRead = () => activated.set(true))
    val provider = new FixedProvider(model, settings)
    val vectors = new FakeVectors
    val ledger = new CountingLedger
    val now = () => {
      val inVectorBytePreflight = Thread
        .currentThread()
        .getStackTrace
        .exists(frame =>
          frame.getClassName.endsWith(".StorageCallGuard") && frame.getMethodName == "addBytes"
        )
      if (
        activated.get() &&
        (Thread.currentThread() eq ingestThread) &&
        inVectorBytePreflight &&
        failVectorPreflight.compareAndSet(true, false)
      ) throw StorageFailure("PrivateClockFailure", "private", retryable = false)
      clock.get()
    }
    val report = new BoundedSemanticManifestIngester(
      provider,
      new InMemoryEmbeddingCache,
      texts,
      vectorAdapter(model.version(settings), vectors),
      ledger,
      now
    ).ingest(initial)
    val result = report.results.head
    assertEquals(result.outcome, SemanticOutcome.RejectedPermanent)
    assertEquals(result.attempts, 3)
    assert(result.text.nonEmpty)
    assertEquals(provider.calls, 1)
    assertEquals(texts.persistCalls, 1)
    assertEquals(texts.readCalls, 1)
    assertEquals(vectors.putCalls, 0)
    assertEquals(ledger.records.head, result)
    assertEquals(result.detail, Some("BoundedOperationFailure"))
  }
}
