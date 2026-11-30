package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import munit.FunSuite
import ujson.*

final class SemanticManifestOperatorSuite extends FunSuite {
  private val sha = "a" * 64
  private val run = RunProvenance("run-10k-fixture", "snapshot", "policy", None, None, None, sha, sha, sha, sha, sha)
  private val model = EmbeddingModelIdentity("fixture", "fixture-model", "r1", sha, "fixture", 3)
  private val settings = EmbeddingSettingsIdentity("l2", "mean", 128, "chunk-v1", "phase8-template-v1", sha)
  private val index = VectorIndexConfig("paper-abstract-v1", 3, model.version(settings), "cosine")
  private val text = "exact rendered chunk".getBytes(StandardCharsets.UTF_8).toVector
  private val document = PreparedSemanticDocument(
    index.name,
    "doc-1",
    "work-1",
    text,
    "dblp",
    "paper-abstract",
    None,
    None,
    None,
    None,
    None,
    None,
    None,
    run,
    Vector.empty,
    settings.templateVersion,
    settings.chunkerVersion,
    0,
    Vector(InputFileDigest("source.jsonl", 12L, sha)),
    Vector("CC-BY-4.0")
  )
  private val bounds = SemanticIngestionBounds(
    maxDocuments = 1,
    maxTextBytes = 1024,
    maxBatchDocuments = 1,
    maxBatchBytes = 1024,
    maxAttempts = 1,
    deadlineEpochMillis = 60000L,
    maxStageCalls = 20,
    perCallTimeoutMillis = 1000L
  )
  private val manifest = SemanticManifest("manifest-1", run, Vector(document), model, settings, bounds)
  private val bytes = SemanticManifestCodec.encode(manifest)
  private val manifestHash = Hashing.sha256(bytes)
  private val vector = Vector(0.25f, -0.5f, 0.75f)
  private val sourceReference = SourceReference(
    "s3://fixture-bucket/semantic-context/paper-abstract/run-10k-fixture/doc-1.txt",
    "version-1",
    document.textHash,
    text.size.toLong
  )
  private val vectorKey = VectorRecord.stableKey(
    document.index,
    document.documentIdentity,
    "all",
    document.documentType,
    model.version(settings),
    document.textHash,
    document.run
  )

  private def metadata = VectorMetadata(
    document.researcherId,
    document.windowStartYear,
    document.windowEndYear,
    document.sourceDataset,
    document.topicId,
    document.institutionId,
    document.communityId,
    document.documentType,
    document.run.copy(windowLabel = document.windowLabel, windowStart = document.windowStartYear, windowEnd = document.windowEndYear),
    model.version(settings),
    sourceReference,
    document.templateVersion,
    document.chunkerVersion,
    document.chunkOrdinal,
    Some(document.entityId),
    Some(document.documentId)
  )
  private val expectedFingerprint = VectorRecord(index.name, vectorKey, vector, metadata).fingerprint

  private final class Cache(initial: Option[Vector[Float]]) extends EmbeddingCache {
    private var current = initial
    def get(key: EmbeddingCacheKey): Option[Vector[Float]] = current
    def putIfAbsent(key: EmbeddingCacheKey, value: Vector[Float]): Unit =
      if (current.isEmpty) current = Some(value)
  }

  private final class Transport(result: Option[String]) extends S3VectorsTransport {
    var reads = Vector.empty[(String, String, String)]
    def createVectorBucket(request: Value): Unit = fail("unexpected bucket creation")
    def createIndex(request: Value): Unit = fail("unexpected index creation")
    def getFingerprint(bucket: String, selectedIndex: String, key: String): Option[String] = {
      reads :+= ((bucket, selectedIndex, key))
      result
    }
    def putVectors(request: Value): Vector[VectorRejection] = fail("unexpected vector write")
    def queryVectors(request: Value): Vector[VectorHit] = fail("query is not exact-key readback")
  }

  private final class Ingester(cache: Cache, outcome: SemanticOutcome = SemanticOutcome.Completed, storeCache: Boolean = true)
      extends SemanticManifestIngester {
    var calls = 0
    def ingest(value: SemanticManifest): SemanticIngestionReport = {
      calls += 1
      if (storeCache) cache.putIfAbsent(EmbeddingCacheKey(document.textHash, model, settings), vector)
      val result = SemanticDocumentResult(
        document.documentId,
        outcome,
        1,
        Some(sourceReference),
        index.name,
        Some(vectorKey),
        None
      )
      SemanticIngestionReport(
        value.manifestId,
        1,
        if (outcome == SemanticOutcome.Completed) 1 else 0,
        if (outcome == SemanticOutcome.SkippedUnchanged) 1 else 0,
        if (outcome == SemanticOutcome.RejectedPermanent) 1 else 0,
        if (outcome == SemanticOutcome.FailedTransient || outcome == SemanticOutcome.OutcomeUncertain) 1 else 0,
        0,
        Vector(result)
      )
    }
  }

  private def binding(hash: String = manifestHash, maxTotalCalls: Int = 100) =
    SemanticManifestOperatorBinding(
      hash,
      run,
      model,
      settings,
      Map(index.name -> index),
      "fixture-vector-bucket",
      SemanticManifestOperatorLimits(
        maxManifestBytes = 1024 * 1024,
        maxDocuments = 1,
        maxTotalTextBytes = 1024,
        maxBatchDocuments = 1,
        maxBatchBytes = 1024,
        maxAttempts = 1,
        maxStageCalls = 20,
        maxTotalGuardedCalls = maxTotalCalls,
        maxReadbackCalls = 1,
        maxExpectedVectorBytes = 1024,
        maxDurationMillis = 120000L,
        maxPerCallTimeoutMillis = 1000L
      )
    )

  private def operator(ingester: SemanticManifestIngester, transport: Transport, cache: Cache) =
    new BoundedSemanticManifestOperator(ingester, transport, cache, () => 1000L)

  test("verifies expected vector fingerprint against the independent cache vector and manifest metadata") {
    val cache = new Cache(None)
    val ingester = new Ingester(cache)
    val transport = new Transport(Some(expectedFingerprint))
    val report = operator(ingester, transport, cache).execute(bytes, binding())

    assertEquals(ingester.calls, 1)
    assertEquals(transport.reads, Vector(("fixture-vector-bucket", index.name, vectorKey)))
    assertEquals(report.expectedKeySetSha256.length, 64)
    assertEquals(report.verifiedExpectedKeys, 1)
    assert(report.allExpectedKeysVerified)
    assertEquals(report.readbacks.head.expectedFingerprint, Some(expectedFingerprint))
    assertEquals(report.callBounds.maxExpectedVectorCacheReads, 1)
    assertEquals(report.callBounds.maxExactVectorReadbacks, 1)
  }

  test("a present key with a different expected-vector fingerprint is not verified") {
    val cache = new Cache(None)
    val report = operator(new Ingester(cache), new Transport(Some("f" * 64)), cache).execute(bytes, binding())
    assertEquals(report.readbacks.head.state, SemanticManifestReadbackState.FingerprintMismatch)
    assertEquals(report.verifiedExpectedKeys, 0)
    assert(!report.allExpectedKeysVerified)
  }

  test("evicted expected cache vector keeps a present vector unverifiable rather than passing") {
    val cache = new Cache(None)
    val ingester = new Ingester(cache, storeCache = false)
    val report = operator(ingester, new Transport(Some(expectedFingerprint)), cache).execute(bytes, binding())
    assertEquals(report.readbacks.head.state, SemanticManifestReadbackState.PresentUnverifiable)
    assertEquals(report.readbacks.head.failureCode, Some("expected_cache_vector_missing_or_evicted"))
  }

  test("a missing expected key is reported distinctly") {
    val cache = new Cache(None)
    val report = operator(new Ingester(cache), new Transport(None), cache).execute(bytes, binding())
    assertEquals(report.readbacks.head.state, SemanticManifestReadbackState.Missing)
    assertEquals(report.verifiedExpectedKeys, 0)
  }

  test("ingestion outcome remains distinct when an exact-key readback matches") {
    val cache = new Cache(None)
    val report = operator(
      new Ingester(cache, outcome = SemanticOutcome.OutcomeUncertain),
      new Transport(Some(expectedFingerprint)),
      cache
    ).execute(bytes, binding())
    assertEquals(report.readbacks.head.ingestionOutcome, Some(SemanticOutcome.OutcomeUncertain))
    assertEquals(report.readbacks.head.state, SemanticManifestReadbackState.Verified)
  }
  test("manifest digest mismatch refuses before invoking ingestion or readback") {
    val cache = new Cache(None)
    val ingester = new Ingester(cache)
    val transport = new Transport(Some(expectedFingerprint))
    intercept[IllegalArgumentException] {
      operator(ingester, transport, cache).execute(bytes, binding("0" * 64))
    }
    assertEquals(ingester.calls, 0)
    assertEquals(transport.reads, Vector.empty)
  }

  test("total guarded call bound reserves post-ingestion cache and exact-key calls") {
    val cache = new Cache(None)
    val ingester = new Ingester(cache)
    val transport = new Transport(Some(expectedFingerprint))
    intercept[IllegalArgumentException] {
      operator(ingester, transport, cache).execute(bytes, binding(maxTotalCalls = 21))
    }
    assertEquals(ingester.calls, 0)
    assertEquals(transport.reads, Vector.empty)
  }

  test("published storage composition exposes the bounded operator") {
    val cache = new Cache(None)
    val ingester = new Ingester(cache)
    val transport = new Transport(Some(expectedFingerprint))
    val nowMillis = () => 1000L
    val composed = PublishedProductionStorageFactory.composeSemanticManifestOperator(
      ingester,
      transport,
      cache,
      nowMillis
    )
    val config = ProductionStorageConfig(
      "us-east-2",
      Map(
        "RunLedger" -> "run-ledger-test",
        "EntityLinkCache" -> "entity-link-test",
        "QuerySession" -> "query-session-test",
        "EvidenceBundle" -> "evidence-bundle-test",
        "ArtifactRegistry" -> "artifact-registry-test"
      ),
      "fixture-bucket",
      "reports/test/",
      run,
      Map("m1" -> "i1", "m2" -> "i2", "m3" -> "i3", "m4" -> "i4", "m5" -> "i5"),
      "fixture-model",
      384
    )
    val transports = ProductionStorageTransports(
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      None,
      run,
      Some(ingester),
      Some(composed)
    )
    val storage = ProductionStorageFactory.create(config, transports)
    val report = storage.semanticManifestOperator.get.execute(bytes, binding())

    assert(storage.semanticManifestOperator.contains(composed))
    assert(storage.semanticIngester.contains(ingester))
    assertEquals(ingester.calls, 1)
    assertEquals(transport.reads, Vector(("fixture-vector-bucket", index.name, vectorKey)))
    assert(report.allExpectedKeysVerified)
  }

  test("existing production storage callers keep both manifest capabilities absent by default") {
    val transports = ProductionStorageTransports(
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      None,
      run
    )
    assertEquals(transports.semanticIngester, None)
    assertEquals(transports.semanticManifestOperator, None)
  }
}
