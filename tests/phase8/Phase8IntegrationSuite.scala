package edu.uic.scholarchain.rag

import edu.uic.scholarchain.storage.*
import munit.FunSuite
import ujson.*

import java.nio.file.{Files, Path}
import java.nio.file.StandardOpenOption
import scala.collection.mutable

/** Cross-module Phase 8 checks against the accepted normalized acquired Phase 6 fixture.
  * The source parquet proof is independently reconstructed from the archived inventories and
  * verified with LocalPath; the unit-test-only verifier is intentionally not used here.
  */
final class Phase8IntegrationSuite extends FunSuite {
  private final class LocalS3RestApi extends S3RestApi {
    private val objects = mutable.Map.empty[String, (String, Array[Byte], Map[String, String])]
    private var sequence = 0
    def objectCount: Int = objects.size
    def totalBytes: Long = objects.valuesIterator.map(_._2.length.toLong).sum
    def corruptBytes(key: String): Unit = {
      val (version, bytes, metadata) = objects(key)
      val altered = bytes.clone()
      if (altered.nonEmpty) altered(0) = (altered(0) ^ 1).toByte
      objects.update(key, (version, altered, metadata))
    }
    override def headObject(bucket: String, key: String): Option[Value] = objects.get(key).map { case (version, bytes, metadata) =>
      Obj("VersionId" -> version, "ContentLength" -> bytes.length,
        "Metadata" -> Obj.from(metadata.toSeq.map { case (k, v) => k -> Str(v) }))
    }
    override def putObject(bucket: String, key: String, headers: Map[String, String], metadata: Map[String, String], bytes: Array[Byte]): PutObjectResult = {
      require(headers.get("If-None-Match").contains("*"), "local S3 protocol requires conditional immutable writes")
      require(!objects.contains(key), "local S3 protocol received a duplicate write")
      sequence += 1
      val version = s"local-version-$sequence"
      objects.update(key, (version, bytes.clone(), metadata))
      PutObjectResult(version, Some(Hashing.sha256(bytes)))
    }
    override def getObject(bucket: String, key: String, versionId: String): Array[Byte] = {
      val (version, bytes, _) = objects(key)
      require(version == versionId, "local S3 protocol version mismatch")
      bytes.clone()
    }
  }

  private final class LocalVectorsRestApi extends S3VectorsRestApi {
    val vectors = mutable.Map.empty[(String, String), Value]
    var lastQuery: Option[Value] = None
    var lastPut: Option[Value] = None
    var failPuts = 0
    var acceptedRequestBytes = 0L
    var transmittedRequestBytes = 0L
    var transmittedRecordAttempts = 0
    var maxTransmittedMetadataBytes = 0
    def countByIndex: Map[String, Int] = vectors.keys.toVector.groupMapReduce(_._1)(_ => 1)(_ + _)
    override def createVectorBucket(request: Value): Unit = ()
    override def createIndex(request: Value): Unit = ()
    override def putVectors(request: Value): Unit = {
      lastPut = Some(ujson.read(request.render()))
      transmittedRequestBytes += CanonicalJson.render(request).getBytes("UTF-8").length
      val requestedVectors = request("vectors").arr
      transmittedRecordAttempts += requestedVectors.size
      requestedVectors.foreach { vector =>
        maxTransmittedMetadataBytes = math.max(maxTransmittedMetadataBytes,
          CanonicalJson.render(vector("metadata")).getBytes("UTF-8").length)
      }
      if (failPuts > 0) {
        failPuts -= 1
        throw S3VectorsHttpError("ServiceUnavailableException", "controlled local transient failure")
      }
      acceptedRequestBytes += CanonicalJson.render(request).getBytes("UTF-8").length
      val index = request("indexName").str
      request("vectors").arr.foreach(v => vectors.update(index -> v("key").str, ujson.read(v.render())))
    }
    override def getVectors(request: Value): Value = {
      val index = request("indexName").str
      val found = request("keys").arr.flatMap(k => vectors.get(index -> k.str))
      Obj("vectors" -> Arr.from(found))
    }
    override def queryVectors(request: Value): Value = {
      lastQuery = Some(ujson.read(request.render()))
      val index = request("indexName").str
      val query = request("queryVector")("float32").arr.map(_.num.toFloat).toVector
      val all = vectors.toVector.collect { case ((i, _), v) if i == index => v }
      val filtered = request.obj.get("filter") match {
        case Some(f) if f.obj.contains("$and") =>
          val terms = f("$and").arr.toVector
          all.filter(v => terms.forall { term =>
            val field = term.obj.keys.head
            v("metadata").obj.get(field).contains(term(field)("$eq"))
          })
        case _ => all
      }
      def cosineDistance(v: Value): Double = {
        val candidate = v("data")("float32").arr.map(_.num.toFloat).toVector
        val dot = candidate.zip(query).map { case (a, b) => a.toDouble * b.toDouble }.sum
        val denominator = math.sqrt(candidate.map(x => x.toDouble * x).sum) * math.sqrt(query.map(x => x.toDouble * x).sum)
        if (denominator == 0) 1.0 else 1.0 - dot / denominator
      }
      Obj("vectors" -> Arr.from(filtered.sortBy(cosineDistance).take(request("topK").num.toInt).map { v =>
        Obj("key" -> v("key"), "distance" -> cosineDistance(v), "metadata" -> v("metadata"))
      }))
    }
  }

  private final class CapturingDynamoTransport extends DynamoTransport {
    val writes = mutable.ArrayBuffer.empty[Value]
    override def putItem(request: Value): Unit = writes += ujson.read(request.render())
    override def getItem(request: Value): Option[Value] = None
  }

  private final class LocalVectorRegistry extends VectorIdentityRegistry {
    private val fingerprints = mutable.Map.empty[(String, String, String), String]
    var reservationCalls = 0
    override def reserve(bucket: String, record: VectorRecord): VectorReservation = {
      reservationCalls += 1
      val key = (bucket, record.index, record.key)
      fingerprints.get(key) match {
        case None => fingerprints.update(key, record.fingerprint); VectorReservation.Reserved
        case Some(existing) if existing == record.fingerprint => VectorReservation.SameFingerprint
        case Some(_) => VectorReservation.Conflict
      }
    }
  }

  private val fixturePath = Path.of("tests/phase7/fixtures/acquired-connected-phase6.json")
  private val fixtureSha256 = "878c7ec20524d0d2a3aa619bf904c1507a8f72151f7352da900fee6c5fa8cfa8"
  private val artifactInventorySha256 = "94f5a8121a71f0c1996b72d4e8ed08924f138da8418aa829f400ed1f9d07c4df"
  private val relationInventorySha256 = "8f7565043bd6209da0808de5ced4d5a3de957df3715962155485bd944589008a"
  private val storageAuditSha256 = "417639eb8ef7f9a341cd325909f5207ccc78f2617cc38631ac89bca278c6a0a0"
  private val artifactInventoryPath = Path.of("docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-artifact-hash-inventory.json")
  private val relationInventoryPath = Path.of("docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-relation-schema-inventory.json")
  private val auditPath = Path.of("docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-storage-contract-audit.json")
  private lazy val fixtureBytes = Files.readAllBytes(fixturePath)
  private lazy val artifactBytes = Files.readAllBytes(artifactInventoryPath)
  private lazy val relationBytes = Files.readAllBytes(relationInventoryPath)
  private lazy val auditBytes = Files.readAllBytes(auditPath)
  private lazy val artifacts = ujson.read(new String(artifactBytes, "UTF-8"))
  private lazy val relations = ujson.read(new String(relationBytes, "UTF-8"))
  private lazy val acceptedRun = artifacts("runs").arr.find(_("run").str == "acquired-connected").get
  private lazy val acceptedRelationRun = relations("runs").arr.find(_("run").str == "acquired-connected").get
  private lazy val outputRoot = sys.env.get("SCHOLARCHAIN_PHASE7_ACQUIRED_FIXTURE_ROOT")
    .map(value => Path.of(value)).getOrElse(Path.of(acceptedRelationRun("hostOutputRoot").str)).toAbsolutePath.normalize()
  private lazy val expectedProof = Phase6SourceProof(
    "acquired-connected", acceptedRun("runId").str, artifacts("bindingFileSha256").str,
    Hashing.sha256(relationBytes), Hashing.sha256(artifactBytes), Hashing.sha256(auditBytes),
    acceptedRun("files").arr.map(f => InputFileDigest(f("path").str, f("bytes").num.toLong, f("sha256").str)).toVector
  )
  private lazy val validated = Phase6FixtureDecoder.decodeAndValidate(
    fixtureBytes, fixtureSha256, expectedProof, new FixtureFileVerifier.LocalPath(outputRoot),
    maxInputBytes = 1024L * 1024L
  )

  private lazy val preparationPolicy = SemanticPreparationPolicy(
    "phase8-template-v1", "unicode-utf8-codepoint-v1", 4096, AcceptedPhase8LicensePolicy.evidence(false)
  )
  private lazy val sourceDatasetResolver = {
    val sourcesByDataset = validated.relation("works").rows.flatMap { row =>
      val source = row.obj.get("source_record_id").collect { case Str(v) => v }
      val native = row.obj.get("native_work_id").collect { case Str(v) => v }
      for {
        id <- source
        sourceType <- native
        dataset <- if (sourceType.startsWith("work:openalex:")) Some("openalex")
          else if (sourceType.startsWith("work:crossref:")) Some("crossref")
          else None
      } yield dataset -> id
    }.groupMap(_._1)(_._2).view.mapValues(_.toSet).toMap
    AcceptedPhase8LicensePolicy.exactSourceResolver(sourcesByDataset)
  }
  private lazy val prepared = SemanticPreparation.fromValidatedPhase6(
    validated, expectedProof, sourceDatasetResolver, preparationPolicy
  )

  test("accepted normalized fixture has independent pinned source proof and actual local files") {
    assertEquals(Hashing.sha256(fixtureBytes), fixtureSha256)
    assertEquals(Hashing.sha256(artifactBytes), artifactInventorySha256)
    assertEquals(Hashing.sha256(relationBytes), relationInventorySha256)
    assertEquals(Hashing.sha256(auditBytes), storageAuditSha256)
    assertEquals(expectedProof.files.size, 235)
    assertEquals(validated.relation("semantic-summaries").rows.size, 80)
    assertEquals(validated.relation("semantic-summaries").sourceArtifacts.size, 34)
  }

  test("preparation preserves actual eligibility and provenance without invented source publications") {
    val rows = validated.relation("semantic-summaries").rows
    val rawCounts = rows.groupMapReduce(_("summary_type").str)(_ => 1)(_ + _)
    assertEquals(rawCounts("researcher"), 28)
    assertEquals(rawCounts("paper"), 12)
    assertEquals(rawCounts("topic"), 11)
    assertEquals(rawCounts("community"), 23)
    assertEquals(rawCounts("path"), 6)
    assertEquals(validated.relation("institutions").rows.size, 5)
    assertEquals(prepared.skippedUnsupported, 0)
    assert(prepared.skippedUnlicensed > 0, "unproven dataset rows must stay excluded from text reuse")
    assert(prepared.skippedRows.exists(_.reason == "missing-or-insufficient-license-evidence"))
    assert(!prepared.documents.exists(_.sourceDataset == "unmapped-source"))
    assertEquals(prepared.documents.filter(_.documentType == "institution").map(_.entityId).distinct.size, 5)
    assert(prepared.documents.nonEmpty)
    assert(prepared.documents.forall(_.sources.isEmpty), "local preparation must not claim previously published S3 pointers")
    assert(prepared.documents.forall(_.sourceArtifacts.nonEmpty))
    assert(prepared.documents.forall(_.licenseEvidence.nonEmpty))
    assert(prepared.documents.forall(_.run.runId == validated.run.runId))
    assert(prepared.documents.forall(d => d.textHash == Hashing.sha256(d.textUtf8.toArray)))
    val researcherText = prepared.documents.find(_.documentType == "researcher").map(d => new String(d.textUtf8.toArray, "UTF-8")).get
    val communityText = prepared.documents.find(_.documentType == "community").map(d => new String(d.textUtf8.toArray, "UTF-8")).get
    val pathText = prepared.documents.find(_.documentType == "path").map(d => new String(d.textUtf8.toArray, "UTF-8")).get
    assert(researcherText.contains("not authoritative metrics"))
    assert(communityText.contains("not an exact graph result"))
    assert(pathText.contains("not a shortest-path guarantee"))
    assert(prepared.documents.filter(_.documentType == "path").forall(d =>
      new String(d.textUtf8.toArray, "UTF-8").toLowerCase.contains("producer state: found")))
    assert(!prepared.documents.exists(d => new String(d.textUtf8.toArray, "UTF-8").contains("abstract unavailable: Paper:")))
    val exported = SemanticPreparation.corpusExport(prepared)
    assert(exported.forall { case (doc, input) =>
      input.textUtf8 == doc.textUtf8 && input.textHash == doc.textHash
    })
    val queryWorkId = "work:scholarchain:phase6:b7e99bf03e4e3d51e5b0a260b0eef55b944c0e073ceef5288fec7cc300dfb7ea"
    val queryWork = validated.relation("works").rows.find(_("work_id").str == queryWorkId).get
    val authorIds = validated.relation("authorships").rows.filter(_("work_id").str == queryWorkId).map(_("researcher_id").str).distinct.sorted
    val queryTopicIds = queryWork("topic_ids").arr.map(_.str).toSet
    val fusionTopicIds = validated.relation("topics").rows.filter(row =>
      queryTopicIds(row("topic_id").str) && row.obj.get("label").exists(_.str.toLowerCase.contains("fusion")))
      .map(_("topic_id").str).distinct.sorted
    val expectedCommunityIds = validated.relation("communities").rows.filter(row =>
      authorIds.contains(row("researcher_id").str)).map(_("community_id").str).distinct.sorted
    val queryText = "magnetic confinement fusion plasma"
    val queryHash = Hashing.sha256(queryText.getBytes("UTF-8"))
    val queryFixtures = Vector(
      Obj("queryId" -> "fusion-topic-neighbors", "text" -> queryText, "textHash" -> queryHash,
        "index" -> "topic-institution-summary-v1", "filter" -> Obj("documentType" -> "topic"),
        "expectedNeighborIds" -> Arr.from(fusionTopicIds.map(Str(_)))),
      Obj("queryId" -> "fusion-researcher-neighbors", "text" -> queryText, "textHash" -> queryHash,
        "index" -> "researcher-profile-v1", "filter" -> Obj("documentType" -> "researcher"),
        "expectedNeighborIds" -> Arr.from(authorIds.map(Str(_)))),
      Obj("queryId" -> "fusion-community-neighbors", "text" -> queryText, "textHash" -> queryHash,
        "index" -> "collaboration-community-v1", "filter" -> Obj("documentType" -> "community"),
        "expectedNeighborIds" -> Arr.from(expectedCommunityIds.map(Str(_))))
    )
    assert(fusionTopicIds.nonEmpty && authorIds.nonEmpty && expectedCommunityIds.nonEmpty,
      "evaluation expectations must come from actual joined work/topic/authorship/community rows")
    assert(exported.size + queryFixtures.size <= 128, "bounded local model export must cap corpus plus query inputs at 128")
    val exportRoot = Path.of("target/phase8-local")
    Files.createDirectories(exportRoot)
    val body = Obj(
      "status" -> "CORPUS_EXPORT_ONLY_MODEL_NOT_RUN",
      "fixtureSha256" -> fixtureSha256,
      "runId" -> validated.run.runId,
      "rawProducerRows" -> rawCounts.values.sum,
      "rawProducerTypeCounts" -> Obj.from(rawCounts.toSeq.sortBy(_._1).map { case (k, v) => k -> Num(v) }),
      "institutionProducerRows" -> validated.relation("institutions").rows.size,
      "routeCounts" -> Obj.from(prepared.routeCounts.toSeq.sortBy(_._1).map { case (k, v) => k -> Num(v) }),
      "producedChunkCount" -> exported.size,
      "skippedEmpty" -> prepared.skippedEmpty,
      "skippedUnlicensed" -> prepared.skippedUnlicensed,
      "skippedUnsupported" -> prepared.skippedUnsupported,
      "identicalDuplicates" -> prepared.duplicateIdentical,
      "excludedDueToInputCap" -> 0,
      "skippedRows" -> Arr.from(prepared.skippedRows.map(row => Obj(
        "entityId" -> row.entityId.map(Str(_)).getOrElse(Null),
        "documentType" -> row.documentType,
        "sourceRecordId" -> row.sourceRecordId.map(Str(_)).getOrElse(Null),
        "state" -> row.state,
        "reason" -> row.reason
      ))),
      "documents" -> Arr.from(exported.map { case (doc, input) => Obj(
        "index" -> doc.index, "documentId" -> doc.documentId, "entityId" -> doc.entityId,
        "documentType" -> doc.documentType, "sourceDataset" -> doc.sourceDataset,
        "templateVersion" -> doc.templateVersion, "chunkerVersion" -> doc.chunkerVersion,
        "textUtf8" -> new String(input.textUtf8.toArray, "UTF-8"), "textHash" -> input.textHash,
        "sourceArtifacts" -> Arr.from(doc.sourceArtifacts.map(a => Obj(
          "path" -> a.path, "bytes" -> a.bytes, "sha256" -> a.sha256
        ))), "licenseEvidence" -> Arr.from(doc.licenseEvidence.map(Str(_))),
        "runId" -> doc.run.runId, "windowLabel" -> doc.windowLabel.map(Str(_)).getOrElse(Null),
        "topicId" -> doc.topicId.map(Str(_)).getOrElse(Null), "communityId" -> doc.communityId.map(Str(_)).getOrElse(Null)
      ) }),
      "queries" -> Arr.from(queryFixtures)
    )
    Files.writeString(exportRoot.resolve("corpus.json"), ujson.write(body, indent = 2) + "\n")
    Files.writeString(exportRoot.resolve("queries.json"), ujson.write(Arr.from(queryFixtures), indent = 2) + "\n")
    assert(Files.size(exportRoot.resolve("corpus.json")) > 0)
  }

  test("prepared accepted corpus traverses local S3, S3 Vectors REST and Dynamo transports with exact text pointers") {
    val routes = prepared.documents.groupBy(_.index).view.mapValues(_.head).toMap
    assertEquals(routes.keySet, RequiredVectorIndexes.names.toSet)
    val actualTopicDocument = prepared.documents.find(_.documentType == "topic").get
    val actualInstitutionDocument = prepared.documents.find(_.documentType == "institution").get
    val model = EmbeddingModelIdentity("synthetic-test-only", "deterministic-hash-v1", "local-test-revision",
      "a" * 64, "test-only", 4)
    val settings = EmbeddingSettingsIdentity("none", "mean", 256, "unicode-utf8-codepoint-v1", "phase8-template-v1", "b" * 64)
    var embeddingCalls = 0
    val provider = new EmbeddingProvider {
      override val model: EmbeddingModelIdentity = Phase8IntegrationSuite.this.modelForTest
      override val settings: EmbeddingSettingsIdentity = Phase8IntegrationSuite.this.settingsForTest
      override def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = inputs.map { in =>
        embeddingCalls += 1
        val hash = in.textHash
        val values = Vector.tabulate(4)(i => (Integer.parseInt(hash.substring(i * 2, i * 2 + 2), 16) + 1).toFloat)
        EmbeddedVector(hash, values)
      }
    }
    val versions = model.version(settings)
    val vectorApi = new LocalVectorsRestApi
    val configs = RequiredVectorIndexes.names.map(n => VectorIndexConfig(n, model.dimension, versions, "cosine"))
    val registry = new LocalVectorRegistry
    val vectors = new S3VectorsAdapter(new S3VectorsApiTransport(vectorApi), registry,
      "phase8-local-vectors", configs, NoopRetrySleeper, maxBatchVectors = 20,
      maxFilterableMetadataBytes = 2048)
    val s3Rest = new LocalS3RestApi
    val objectStore = new VersionedObjectStore(new S3ApiTransport(s3Rest, "phase8-local-text"), 1024 * 1024)
    val textStore = new VersionedAuthoritativeTextStore(objectStore, "phase8-local-text")
    val dynamo = new CapturingDynamoTransport
    val ledger = new DynamoSemanticRunLedger(new ConditionalDynamoStore(dynamo))
    val protocolCacheRoot = Path.of("target/phase8-local/protocol-embedding-cache")
    val embeddingCache = new FileEmbeddingCache(protocolCacheRoot, maxEntries = 256, maxBytes = 64L * 1024 * 1024)
    val ingester = new BoundedSemanticManifestIngester(provider, embeddingCache, textStore, vectors, ledger)
    val documents = (routes.values.toVector ++ Vector(actualTopicDocument, actualInstitutionDocument)).distinctBy(_.documentId)
    val manifestRoot = Path.of("target/phase8-local/manifests")
    Files.createDirectories(manifestRoot)
    var durableManifestBytes = 0L
    var durableManifestCount = 0
    def persistAndDecode(manifest: SemanticManifest): SemanticManifest = {
      val bytes = SemanticManifestCodec.encode(manifest)
      val digest = Hashing.sha256(bytes)
      val file = manifestRoot.resolve(s"${manifest.manifestId}-$digest.json")
      Files.write(file, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      durableManifestCount += 1
      durableManifestBytes += Files.size(file)
      val decoded = SemanticManifestCodec.decode(Files.readAllBytes(file))
      assertEquals(decoded, manifest, "ingestion input must come from the durable manifest roundtrip")
      decoded
    }
    var ingestionDurationNanos = 0L
    def measureIngestion[A](call: => A): A = {
      val started = System.nanoTime()
      try call finally ingestionDurationNanos += System.nanoTime() - started
    }
    val reports = documents.groupBy(_.run).toVector.map { case (run, runDocuments) =>
      val manifest = SemanticManifest(s"phase8-local-protocol-${run.windowLabel.getOrElse("all")}", run,
        runDocuments.sortBy(d => (d.index, d.documentId, d.chunkOrdinal)), model, settings,
        SemanticIngestionBounds(runDocuments.size, 1024 * 1024, 10, 128 * 1024, 3, System.currentTimeMillis() + 60_000))
      val decoded = persistAndDecode(manifest)
      measureIngestion(ingester.ingest(decoded))
    }
    assertEquals(reports.map(_.attempted).sum, documents.size)
    val terminalOutcomes = reports.flatMap(_.results).map(r =>
      s"${r.documentId}:${r.vectorIndex}:${r.outcome}:attempts=${r.attempts}:detail=${r.detail.getOrElse("")}"
    )
    val capCheckRecords = reports.flatMap(_.results).flatMap { result =>
      for {
        doc <- documents.find(_.documentId == result.documentId)
        reference <- result.text
        key <- result.vectorKey
      } yield {
        val metadata = VectorMetadata(doc.researcherId, doc.windowStartYear, doc.windowEndYear,
          doc.sourceDataset, doc.topicId, doc.institutionId, doc.communityId, doc.documentType,
          doc.run, model.version(settings), reference, doc.templateVersion, doc.chunkerVersion, doc.chunkOrdinal)
        val vector = provider.embed(Vector(EmbeddingInput(doc.textUtf8, doc.textHash))).head.values
        val record = VectorRecord(doc.index, key, vector, metadata)
        val wire = VectorsJson.putRequest(record.index, Vector(record), "phase8-local-vectors")("vectors")(0)("metadata")
        val bytes = CanonicalJson.render(wire).getBytes("UTF-8").length
        record -> bytes
      }
    }
    val metadataByteDiagnostics = capCheckRecords.map { case (record, bytes) => s"${record.key}:$bytes" }
    assertEquals(reports.map(_.completed).sum, documents.size,
      s"terminalOutcomes=${terminalOutcomes.mkString("; ")}; fullWireMetadataBytes=${metadataByteDiagnostics.mkString(",")}; phase8LocalAdapterCap=2048")
    assertEquals(reports.map(_.unresolved).sum, 0)
    assertEquals(reports.map(_.rejected).sum, 0)
    assertEquals(dynamo.writes.size, documents.size)
    assert(dynamo.writes.forall(_("TableName").str.nonEmpty))
    val wireMetadata = vectorApi.lastPut.get("vectors").arr.head("metadata")
    val transmittedMetadataBytes = vectorApi.vectors.values.toVector.map(v =>
      CanonicalJson.render(v("metadata")).getBytes("UTF-8").length)
    val maxTransmittedMetadataBytes = transmittedMetadataBytes.max
    require(vectorApi.maxTransmittedMetadataBytes == maxTransmittedMetadataBytes,
      "local REST fake must measure every transmitted vector, including retries")
    assert(maxTransmittedMetadataBytes <= 2048)
    assert(maxTransmittedMetadataBytes > 1500,
      s"bounded corpus should exercise the explicit Phase 8 local 2048-byte configuration; actual maximum=$maxTransmittedMetadataBytes")
    assert(wireMetadata.obj.contains("identityFingerprint"))
    assert(!wireMetadata.obj.contains("textUtf8") && !wireMetadata.obj.contains("summary_text"))
    val oldCapCandidate = capCheckRecords.maxBy(_._2)
    assert(oldCapCandidate._2 > 1500 && oldCapCandidate._2 <= 2048)
    val defaultCapApi = new LocalVectorsRestApi
    val defaultCapRegistry = new LocalVectorRegistry
    val defaultCapAdapter = new S3VectorsAdapter(new S3VectorsApiTransport(defaultCapApi), defaultCapRegistry,
      "phase8-default-cap-vectors", configs, NoopRetrySleeper, maxBatchVectors = 20,
      maxFilterableMetadataBytes = 1500)
    intercept[IllegalArgumentException](defaultCapAdapter.write(Vector(oldCapCandidate._1)))
    assertEquals(defaultCapRegistry.reservationCalls, 0, "the preserved default cap must reject before identity reservation")
    assertEquals(defaultCapApi.vectors.size, 0, "the preserved default cap must reject before vector PUT")
    val retriever = new S3VectorSemanticRetriever(vectors, textStore)
    documents.foreach { doc =>
      val queryEmbedding = provider.embed(Vector(EmbeddingInput(doc.textUtf8, doc.textHash))).head.values
      val filter = VectorFilter(documentType = Some(doc.documentType), source = Some(doc.sourceDataset))
      val hits = retriever.retrieve(SemanticQuery(doc.index, queryEmbedding, 5, filter, model, settings))
      assert(hits.nonEmpty)
      assert(vectorApi.lastQuery.exists(q => q.obj.contains("filter")))
      val hit = hits.find(_.metadata("textHash").str == doc.textHash).get
      assert(hit.sourceText.uri.startsWith("s3://phase8-local-text/semantic-context/"))
      assert(hit.sourceText.versionId.startsWith("local-version-"))
      assertEquals(retriever.readText(hit), doc.textUtf8)
      assertEquals(Hashing.sha256(retriever.readText(hit).toArray), hit.sourceText.sha256)
      assert(!hit.metadata.obj.contains("summary_text"))
    }
    val taggedQueryRows = Vector.newBuilder[Value]
    Vector(actualTopicDocument, actualInstitutionDocument).foreach { doc =>
      val (field, fullId) = if (doc.documentType == "topic") "topicId" -> doc.topicId.get
        else "institutionId" -> doc.institutionId.get
      val filter = if (field == "topicId") VectorFilter(topicId = Some(fullId))
        else VectorFilter(institutionId = Some(fullId))
      val queryVector = provider.embed(Vector(EmbeddingInput(doc.textUtf8, doc.textHash))).head.values
      val queryStarted = System.nanoTime()
      val hits = retriever.retrieve(SemanticQuery(doc.index, queryVector, 5, filter, model, settings))
      val returnedIds = hits.flatMap(_.metadata.obj.get(field).collect { case Str(v) => v }).distinct
      hits.foreach(retriever.readText)
      val queryMicros = (System.nanoTime() - queryStarted) / 1000
      assert(returnedIds.nonEmpty && returnedIds.forall(_ == fullId), s"$field filter must return only the exact full identifier")
      val wireFilter = vectorApi.lastQuery.get("filter")
      assert(wireFilter("$and").arr.exists(term => term.obj.get(field).exists(_("$eq").str == fullId)),
        s"wire query must preserve the full $field filter")
      taggedQueryRows += Obj("queryTextHash" -> doc.textHash, "index" -> doc.index, "filter" -> VectorsJson.filter(filter),
        "expectedIds" -> Arr(Str(fullId)), "actualIds" -> Arr.from(returnedIds.map(Str(_))), "latencyMicros" -> queryMicros)
    }
    val beforeDuplicateWriteCount = vectorApi.vectors.size
    val duplicateManifest = SemanticManifest("duplicate-key-rejected", documents.head.run,
      Vector(documents.head, documents.head), model, settings,
      SemanticIngestionBounds(2, 1024 * 1024, 2, 128 * 1024, 2, System.currentTimeMillis() + 60_000))
    val durableDuplicateManifest = persistAndDecode(duplicateManifest)
    intercept[IllegalArgumentException](ingester.ingest(durableDuplicateManifest))
    assertEquals(vectorApi.vectors.size, beforeDuplicateWriteCount, "duplicate inputs must fail before vector writes")

    val selectedPartialDocs = documents.groupBy(_.run).values.maxBy(_.size).take(2)
    assertEquals(selectedPartialDocs.size, 2)
    val partialRun = selectedPartialDocs.head.run.copy(runId = "phase8-local-partial-run")
    val partialDocs = selectedPartialDocs.map(_.copy(run = partialRun))
    val failingDocumentId = partialDocs.head.documentId
    val failingTextStore = new AuthoritativeTextStore {
      override def persist(document: PreparedSemanticDocument): SourceReference =
        if (document.documentId == failingDocumentId) throw StorageFailure("LocalPermanentFixtureFailure", "one controlled document rejected", false)
        else textStore.persist(document)
      override def readExact(reference: SourceReference): Vector[Byte] = textStore.readExact(reference)
    }
    val partialIngester = new BoundedSemanticManifestIngester(provider, embeddingCache, failingTextStore, vectors, ledger)
    val partialManifest = SemanticManifest("partial-document-failure", partialRun, partialDocs.sortBy(d => (d.index, d.documentId, d.chunkOrdinal)),
      model, settings, SemanticIngestionBounds(2, 1024 * 1024, 2, 128 * 1024, 2, System.currentTimeMillis() + 60_000))
    val durablePartialManifest = persistAndDecode(partialManifest)
    val partial = measureIngestion(partialIngester.ingest(durablePartialManifest))
    assertEquals(partial.attempted, 2)
    assertEquals(partial.completed, 1)
    assertEquals(partial.rejected, 1)
    assertEquals(partial.unresolved, 0)
    val reopenedCache = new FileEmbeddingCache(protocolCacheRoot, maxEntries = 256, maxBytes = 64L * 1024 * 1024)
    val restartedIngester = new BoundedSemanticManifestIngester(provider, reopenedCache, textStore, vectors, ledger)
    val partialResume = measureIngestion(restartedIngester.ingest(durablePartialManifest))
    assertEquals(partialResume.completed, 1)
    assertEquals(partialResume.skipped, 1)
    assertEquals(partialResume.rejected, 0)

    vectorApi.failPuts = 1
    val retryRun = documents.head.run.copy(runId = "phase8-local-retry-run")
    val retryDoc = documents.head.copy(run = retryRun)
    val retryManifest = SemanticManifest("retry-and-resume", retryRun, Vector(retryDoc), model, settings,
      SemanticIngestionBounds(1, 1024 * 1024, 1, 128 * 1024, 3, System.currentTimeMillis() + 60_000))
    val durableRetryManifest = persistAndDecode(retryManifest)
    val cacheBackedCallCount = embeddingCalls
    val retried = measureIngestion(ingester.ingest(durableRetryManifest))
    assertEquals(retried.completed, 1)
    assertEquals(retried.retries, 1)
    assertEquals(embeddingCalls, cacheBackedCallCount, "same content/model/settings must reuse the embedding cache across runs")
    val originalResult = reports.flatMap(_.results).find(_.documentId == retryDoc.documentId).get
    val retryResult = retried.results.head
    assert(retryResult.text.exists(_.uri.contains(retryRun.runId)))
    assert(!originalResult.text.exists(_.uri == retryResult.text.get.uri))
    assert(originalResult.vectorKey != retryResult.vectorKey,
      "new provenance run gets a new vector identity while reusing the content/model cache entry")
    val retryRestartedIngester = new BoundedSemanticManifestIngester(provider,
      new FileEmbeddingCache(protocolCacheRoot, maxEntries = 256, maxBytes = 64L * 1024 * 1024), textStore, vectors, ledger)
    val resumed = measureIngestion(retryRestartedIngester.ingest(durableRetryManifest))
    assertEquals(resumed.skipped, 1)
    assertEquals(resumed.completed, 0)

    var missingVersionRejectedAt = ""
    scala.util.Try(SourceReference("s3://phase8-local-text/missing.txt", "null", "c" * 64, 0)) match {
      case scala.util.Success(noVersion) =>
        intercept[StorageFailure](retriever.readText(SemanticHit("missing-version", 1.0, Obj(), noVersion)))
        missingVersionRejectedAt = "semantic-readback"
      case scala.util.Failure(_: IllegalArgumentException) => missingVersionRejectedAt = "source-reference-constructor"
      case scala.util.Failure(error) => fail(s"missing-version pointer failed at an unexpected boundary: $error")
    }
    val corruptedHit = retriever.retrieve(SemanticQuery(documents.head.index,
      provider.embed(Vector(EmbeddingInput(documents.head.textUtf8, documents.head.textHash))).head.values,
      1, VectorFilter(), model, settings)).head
    s3Rest.corruptBytes(corruptedHit.sourceText.uri.stripPrefix("s3://phase8-local-text/"))
    intercept[StorageFailure](retriever.readText(corruptedHit))
    val finalMaxTransmittedMetadataBytes = vectorApi.maxTransmittedMetadataBytes
    assert(finalMaxTransmittedMetadataBytes <= 2048)
    val combinedReports = reports ++ Vector(partial, partialResume, retried, resumed)
    val totalCompleted = combinedReports.map(_.completed).sum
    val localProtocolReport = Obj(
      "status" -> "LOCAL_PROTOCOL_ONLY",
      "durationMillis" -> ingestionDurationNanos / 1000000.0,
      "completedDocumentsPerSecond" -> (totalCompleted.toDouble * 1e9 / math.max(1L, ingestionDurationNanos)),
      "attempted" -> combinedReports.map(_.attempted).sum,
      "completed" -> totalCompleted,
      "skipped" -> combinedReports.map(_.skipped).sum,
      "rejected" -> (combinedReports.map(_.rejected).sum + 1),
      "rejectedFromTerminalDocumentOutcomes" -> combinedReports.map(_.rejected).sum,
      "unresolved" -> combinedReports.map(_.unresolved).sum,
      "retries" -> combinedReports.map(_.retries).sum,
      "missingVersionPointerRejectedAt" -> missingVersionRejectedAt,
      "duplicateProducerRowsCollapsed" -> prepared.duplicateIdentical,
      "duplicateInputManifestRejectedBeforeEffects" -> 1,
      "s3ObjectCount" -> s3Rest.objectCount,
      "s3ObjectBytes" -> s3Rest.totalBytes,
      "vectorsPerIndex" -> Obj.from(vectorApi.countByIndex.toSeq.sortBy(_._1).map { case (k, v) => k -> Num(v) }),
      "vectorCount" -> vectorApi.vectors.size,
      "vectorPutRecordAttempts" -> vectorApi.transmittedRecordAttempts,
      "transmittedVectorRequestBytes" -> vectorApi.transmittedRequestBytes,
      "maxTransmittedMetadataBytes" -> finalMaxTransmittedMetadataBytes,
      "configuredMetadataCapBytes" -> 2048,
      "maximumTransmittedMetadataBytes" -> finalMaxTransmittedMetadataBytes,
      "acceptedVectorRequestBytes" -> vectorApi.acceptedRequestBytes,
      "runLedgerEventCount" -> dynamo.writes.size,
      "topicAndInstitutionFilters" -> Arr.from(taggedQueryRows.result()),
      "cloudCost" -> "NOT_QUERIED; local injected transports only"
    )
    val reportRoot = Path.of("target/phase8-local")
    Files.createDirectories(reportRoot)
    localProtocolReport("manifestFileCount") = durableManifestCount
    localProtocolReport("manifestFileBytes") = durableManifestBytes
    Files.writeString(reportRoot.resolve("local-protocol.json"), ujson.write(localProtocolReport, indent = 2) + "\n")
    intercept[IllegalArgumentException] {
      val badModel = model.copy(dimension = 3)
      val badManifest = SemanticManifest("bad-dimension", documents.head.run, Vector(documents.head), badModel, settings,
        SemanticIngestionBounds(1, 100_000, 1, 100_000, 1, System.currentTimeMillis() + 60_000))
      ingester.ingest(badManifest)
    }
  }

  test("precomputed corpus vector parser preserves valid vectors and rejects malformed hashes") {
    val hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    val parsed = Phase8IntegrationSuite.parsePrecomputedCorpusVectors(
      Vector(Obj("textHash" -> hash, "values" -> Arr(0.25, -1.5))), 2)
    assertEquals(parsed, Map(hash -> Vector(0.25f, -1.5f)))
    intercept[IllegalArgumentException] {
      Phase8IntegrationSuite.parsePrecomputedCorpusVectors(
        Vector(Obj("textHash" -> "bad-hash", "values" -> Arr(0.25, -1.5))), 2)
    }
  }

  test("precomputed corpus vector parser rejects identical and conflicting duplicate hashes") {
    val hash = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
    val first = Obj("textHash" -> hash, "values" -> Arr(0.25, -1.5))
    val identical = Obj("textHash" -> hash, "values" -> Arr(0.25, -1.5))
    val conflicting = Obj("textHash" -> hash, "values" -> Arr(9.0, 8.0))
    intercept[IllegalArgumentException] {
      Phase8IntegrationSuite.parsePrecomputedCorpusVectors(Vector(first, identical), 2)
    }
    intercept[IllegalArgumentException] {
      Phase8IntegrationSuite.parsePrecomputedCorpusVectors(Vector(first, conflicting), 2)
    }
  }

  private lazy val modelForTest = EmbeddingModelIdentity("synthetic-test-only", "deterministic-hash-v1", "local-test-revision",
    "a" * 64, "test-only", 4)
  private lazy val settingsForTest = EmbeddingSettingsIdentity("none", "mean", 256, "unicode-utf8-codepoint-v1", "phase8-template-v1", "b" * 64)
}

object Phase8IntegrationSuite {
  private[rag] def parsePrecomputedCorpusVectors(rows: Vector[Value], dimension: Int): Map[String, Vector[Float]] =
    val parsed = rows.map { row =>
      val hash = row("textHash").str
      val values = row("values").arr.map(_.num.toFloat).toVector
      require(hash.matches("[0-9a-f]{64}") && values.size == dimension && values.forall(_.isFinite))
      hash -> values
    }
    require(parsed.map(_._1).distinct.size == parsed.size,
      "precomputed corpus vectors contain duplicate textHash rows")
    parsed.toMap

  /** Explicit local evaluation entry point. It never downloads weights or contacts a provider;
    * it consumes precomputed vectors emitted by a separately pinned free local model runtime.
    */
  def runPrecomputedModelSmoke(): Unit = {
    val suite = new Phase8IntegrationSuite
    val root = Path.of("target/phase8-local")
    val corpusPath = root.resolve("corpus.json")
    val embeddingPath = root.resolve("embeddings.json")
    require(Files.isRegularFile(corpusPath), "corpus export missing; run Phase8IntegrationSuite first")
    require(Files.isRegularFile(embeddingPath), "precomputed local model vectors missing: target/phase8-local/embeddings.json")
    val corpus = ujson.read(Files.readString(corpusPath))
    val embeddings = ujson.read(Files.readString(embeddingPath))
    require(corpus("status").str == "CORPUS_EXPORT_ONLY_MODEL_NOT_RUN")
    require(embeddings.obj.contains("runtime"),
      "embedding evaluator must report pinned artifact, download bytes, input count, wall time, peak memory, and truncation")
    require(corpus("documents").arr.size + corpus("queries").arr.size <= 128,
      "export exceeds its bounded corpus-plus-query input cap")
    val modelJson = embeddings("model")
    val selectedModel = EmbeddingModelIdentity(
      modelJson("provider").str, modelJson("modelId").str, modelJson("revision").str,
      modelJson("artifactSha256").str, modelJson("licenseId").str, modelJson("dimension").num.toInt
    )
    val settingsJson = embeddings("settings")
    val selectedSettings = EmbeddingSettingsIdentity(
      settingsJson("normalization").str, settingsJson("pooling").str,
      settingsJson("inputLimitTokens").num.toInt, settingsJson("chunkerVersion").str,
      settingsJson("templateVersion").str, settingsJson("settingsHash").str
    )
    val vectorRows = embeddings("vectors").arr.toVector
    val byHash = parsePrecomputedCorpusVectors(vectorRows, selectedModel.dimension)
    val provider = new EmbeddingProvider {
      override val model: EmbeddingModelIdentity = selectedModel
      override val settings: EmbeddingSettingsIdentity = selectedSettings
      override def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = inputs.map { input =>
        require(Hashing.sha256(input.textUtf8.toArray) == input.textHash, "embedding input hash mismatch")
        EmbeddedVector(input.textHash, byHash.getOrElse(input.textHash,
          throw new IllegalArgumentException(s"precomputed vector missing for ${input.textHash}")))
      }
    }
    val exportedById = corpus("documents").arr.map(row => row("documentId").str -> row).toMap
    val prepared = suite.prepared
    val actualExport = SemanticPreparation.corpusExport(prepared)
    require(exportedById.keySet == actualExport.map(_._1.documentId).toSet,
      "corpus export IDs differ from currently verified prepared documents")
    actualExport.foreach { case (document, input) =>
      val row = exportedById(document.documentId)
      require(row("index").str == document.index && row("textHash").str == input.textHash &&
        row("textUtf8").str.getBytes("UTF-8").toVector == input.textUtf8,
        s"corpus export bytes, hash, or route differ for ${document.documentId}")
      require(byHash.contains(input.textHash), s"precomputed vector missing for ${document.documentId}")
    }
    require(byHash.keySet == actualExport.map(_._2.textHash).toSet,
      "precomputed corpus vectors contain unknown or missing text hashes")
    val version = selectedModel.version(selectedSettings)
    val vectorApi = new suite.LocalVectorsRestApi
    val configs = RequiredVectorIndexes.names.map(n => VectorIndexConfig(n, selectedModel.dimension, version, "cosine"))
    val vectors = new S3VectorsAdapter(new S3VectorsApiTransport(vectorApi), new suite.LocalVectorRegistry,
      "phase8-local-vectors", configs, NoopRetrySleeper, maxBatchVectors = 20,
      maxFilterableMetadataBytes = 2048)
    val s3Rest = new suite.LocalS3RestApi
    val textStore = new VersionedAuthoritativeTextStore(
      new VersionedObjectStore(new S3ApiTransport(s3Rest, "phase8-local-text"), 1024 * 1024),
      "phase8-local-text"
    )
    val ddb = new suite.CapturingDynamoTransport
    val smokeCacheRoot = root.resolve("genuine-model-cache")
    val smokeManifestRoot = root.resolve("genuine-model-manifests")
    Files.createDirectories(smokeManifestRoot)
    var smokeManifestBytes = 0L
    val ingester = new BoundedSemanticManifestIngester(provider,
      new FileEmbeddingCache(smokeCacheRoot, maxEntries = 256, maxBytes = 64L * 1024 * 1024), textStore, vectors,
      new DynamoSemanticRunLedger(new ConditionalDynamoStore(ddb)))
    val docs = prepared.documents
    val ingestionStarted = System.nanoTime()
    val reports = docs.groupBy(_.run).toVector.map { case (run, runDocs) =>
      val manifest = SemanticManifest(s"phase8-local-model-${run.windowLabel.getOrElse("all")}", run,
        runDocs.sortBy(d => (d.index, d.documentId, d.chunkOrdinal)),
        selectedModel, selectedSettings, SemanticIngestionBounds(runDocs.size, 8 * 1024 * 1024, 20, 1024 * 1024, 3,
          System.currentTimeMillis() + 120_000))
      val encodedManifest = SemanticManifestCodec.encode(manifest)
      val manifestDigest = Hashing.sha256(encodedManifest)
      val manifestFile = smokeManifestRoot.resolve(s"${manifest.manifestId}-$manifestDigest.json")
      Files.write(manifestFile, encodedManifest, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      smokeManifestBytes += Files.size(manifestFile)
      val decoded = SemanticManifestCodec.decode(Files.readAllBytes(manifestFile))
      require(decoded == manifest, "genuine model ingest uses durable manifest roundtrip")
      ingester.ingest(decoded)
    }
    require(reports.map(_.completed).sum == docs.size && reports.map(_.rejected).sum == 0 &&
      reports.map(_.unresolved).sum == 0, "local model ingestion did not complete cleanly")
    val ingestionDurationNanos = System.nanoTime() - ingestionStarted
    val maxTransmittedMetadataBytes = vectorApi.maxTransmittedMetadataBytes
    require(maxTransmittedMetadataBytes <= 2048, "Phase 8 local adapter exceeded its explicit configured metadata cap")
    val retriever = new S3VectorSemanticRetriever(vectors, textStore)
    val queryRows = corpus("queries").arr.toVector
    val runtime = embeddings("runtime")
    require(runtime("artifactSha256").str == selectedModel.artifactSha256 &&
      runtime("artifactRevision").str == selectedModel.revision &&
      runtime("artifactLicenseId").str == selectedModel.licenseId,
      "external runtime provenance differs from embedding model identity")
    val expectedInputCount = (actualExport.map(_._2.textHash) ++ queryRows.map(_("textHash").str)).distinct.size
    require(runtime("inputCount").num.toInt == expectedInputCount,
      "external runtime input count differs from unique exported text/query hashes")
    require(runtime("downloadBytes").num >= 0 && runtime("wallMillis").num > 0 &&
      runtime("peakMemoryBytes").num > 0 && runtime("truncatedInputs").num >= 0,
      "external runtime bounds and truncation metrics must be explicit")
    val queryEmbeddingRows = embeddings("queries").arr.toVector
    require(queryEmbeddingRows.map(_("queryId").str).distinct.size == queryEmbeddingRows.size,
      "duplicate precomputed query IDs")
    val queryVectors = queryEmbeddingRows.map(row => row("queryId").str -> row).toMap
    require(queryVectors.keySet == queryRows.map(_("queryId").str).toSet,
      "precomputed query IDs differ from the pinned query export")
    val queryResults = queryRows.map { query =>
      val id = query("queryId").str
      val queryEmbedding = queryVectors.getOrElse(id, throw new IllegalArgumentException(s"query vector missing: $id"))
      require(queryEmbedding("textHash").str == query("textHash").str,
        s"precomputed query vector hash differs for $id")
      val queryVector = queryEmbedding("values").arr.map(_.num.toFloat).toVector
      require(queryVector.size == selectedModel.dimension && queryVector.forall(_.isFinite))
      val filterObj = query("filter").obj
      val filter = VectorFilter(documentType = filterObj.get("documentType").map(_.str))
      val start = System.nanoTime()
      val hits = retriever.retrieve(SemanticQuery(query("index").str, queryVector,
        5, filter, selectedModel, selectedSettings))
      val actual = hits.map { hit =>
        val attribute = query("index").str match {
          case "topic-institution-summary-v1" => "topicId"
          case "researcher-profile-v1" => "researcherId"
          case "collaboration-community-v1" => "communityId"
          case other => throw new IllegalArgumentException(s"unexpected evaluation route: $other")
        }
        val entity = hit.metadata.obj.get(attribute).collect { case Str(v) => v }
        val text = retriever.readText(hit)
        Obj("entityId" -> entity.map(Str(_)).getOrElse(Null), "distance" -> hit.distance,
          "textHash" -> hit.sourceText.sha256, "sourceUri" -> hit.sourceText.uri,
          "sourceVersion" -> hit.sourceText.versionId,
          "textReadbackSha256" -> Hashing.sha256(text.toArray))
      }
      val elapsedMicros = (System.nanoTime() - start) / 1000
      val expected = query("expectedNeighborIds").arr.map(_.str).toSet
      val found = actual.flatMap(_.obj.get("entityId").collect { case Str(v) => v }).toSet
      Obj("queryId" -> id, "index" -> query("index"), "expectedNeighborIds" -> Arr.from(expected.toVector.sorted.map(Str(_))),
        "filter" -> query("filter"),
        "actualTopK" -> Arr.from(actual), "expectedNeighborRetrieved" -> expected.intersect(found).nonEmpty,
        "latencyMicros" -> elapsedMicros)
    }
    val report = Obj(
      "status" -> (if (queryResults.forall(_("expectedNeighborRetrieved").bool) && runtime("truncatedInputs").num == 0)
        "LOCAL_MODEL_SMOKE_PASS" else "LOCAL_MODEL_SMOKE_INCOMPLETE_OR_NEIGHBOR_MISS"),
      "model" -> modelJson, "settings" -> settingsJson,
      "externalModelRuntime" -> runtime,
      "durationMillis" -> ingestionDurationNanos / 1000000.0,
      "completedDocumentsPerSecond" -> (reports.map(_.completed).sum.toDouble * 1e9 / math.max(1L, ingestionDurationNanos)),
      "attempted" -> reports.map(_.attempted).sum,
      "ingested" -> reports.map(_.completed).sum,
      "completed" -> reports.map(_.completed).sum,
      "skipped" -> reports.map(_.skipped).sum,
      "rejected" -> reports.map(_.rejected).sum,
      "unresolved" -> reports.map(_.unresolved).sum,
      "retries" -> reports.map(_.retries).sum,
      "duplicateProducerRowsCollapsed" -> prepared.duplicateIdentical,
      "duplicateInputManifestRejectedBeforeEffects" -> 0,
      "rawProducerTypeCounts" -> Obj.from(suite.validated.relation("semantic-summaries").rows
        .groupMapReduce(_("summary_type").str)(_ => 1)(_ + _).toSeq.sortBy(_._1).map { case (k, v) => k -> Num(v) }),
      "institutionProducerRows" -> suite.validated.relation("institutions").rows.size,
      "routeCounts" -> Obj.from(prepared.routeCounts.toSeq.sortBy(_._1).map { case (k, v) => k -> Num(v) }),
      "skippedEmpty" -> prepared.skippedEmpty,
      "skippedUnlicensed" -> prepared.skippedUnlicensed,
      "skippedUnsupported" -> prepared.skippedUnsupported,
      "s3ObjectCount" -> s3Rest.objectCount,
      "s3ObjectBytes" -> s3Rest.totalBytes,
      "vectorCount" -> vectorApi.vectors.size,
      "configuredMetadataCapBytes" -> 2048,
      "maximumTransmittedMetadataBytes" -> maxTransmittedMetadataBytes,
      "vectorsPerIndex" -> Obj.from(vectorApi.countByIndex.toSeq.sortBy(_._1).map { case (k, v) => k -> Num(v) }),
      "acceptedVectorRequestBytes" -> vectorApi.acceptedRequestBytes,
      "transmittedVectorRequestBytes" -> vectorApi.transmittedRequestBytes,
      "vectorPutRecordAttempts" -> vectorApi.transmittedRecordAttempts,
      "runLedgerEventCount" -> ddb.writes.size,
      "manifestFileCount" -> docs.groupBy(_.run).size,
      "manifestFileBytes" -> smokeManifestBytes,
      "modelRuntime" -> "NOT_MEASURED_BY_SCALA_RUNNER; use pinned external local-model evaluator report",
      "cloudCost" -> "NOT_QUERIED; local injected transports only",
      "queries" -> Arr.from(queryResults)
    )
    Files.writeString(root.resolve("semantic-smoke.json"), ujson.write(report, indent = 2) + "\n")
    require(queryResults.forall(_("expectedNeighborRetrieved").bool) && runtime("truncatedInputs").num == 0,
      "local model failed expected-neighbor smoke checks or truncated exported inputs")
  }

}

object Phase8SemanticSmoke {
  def main(args: Array[String]): Unit = {
    require(args.isEmpty, "Phase8SemanticSmoke uses the fixed, bounded target/phase8-local input paths")
    Phase8IntegrationSuite.runPrecomputedModelSmoke()
  }
}
