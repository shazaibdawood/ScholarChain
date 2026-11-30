package edu.uic.scholarchain.storage

import munit.FunSuite
import ujson.*

import java.nio.file.{Files, Path}

/** Loads the actual bounded acquired Phase 6 rows normalized from their hash-bound Parquet sources. */
class Phase7FixtureContractSuite extends FunSuite {
  private val fixturePath = Path.of("tests/phase7/fixtures/acquired-connected-phase6.json")
  private val fixtureSha256 = "878c7ec20524d0d2a3aa619bf904c1507a8f72151f7352da900fee6c5fa8cfa8"
  private lazy val fixtureBytes = Files.readAllBytes(fixturePath)
  private lazy val fixtureJson = ujson.read(new String(fixtureBytes, "UTF-8"))
  private lazy val artifactInventory = ujson.read(Files.readString(Path.of(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-artifact-hash-inventory.json")))
  private lazy val relationInventory = ujson.read(Files.readString(Path.of(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-relation-schema-inventory.json")))
  private lazy val acquiredRunInventory = relationInventory("runs").arr
    .find(_("run").str == "acquired-connected").get
  // Container runs map only the verified acquired Phase 6 output directory here; fixture-relative
  // provenance paths and their byte/hash receipts remain the producer's original values.
  private lazy val actualOutputRoot = sys.env.get("SCHOLARCHAIN_PHASE7_ACQUIRED_FIXTURE_ROOT")
    .map(value => Path.of(value))
    .getOrElse(Path.of(acquiredRunInventory("hostOutputRoot").str))
    .toAbsolutePath.normalize()
  private lazy val relationInventoryBytes = Files.readAllBytes(Path.of(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-relation-schema-inventory.json"))
  private lazy val artifactInventoryBytes = Files.readAllBytes(Path.of(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-artifact-hash-inventory.json"))
  private lazy val auditBytes = Files.readAllBytes(Path.of(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-storage-contract-audit.json"))
  private lazy val expectedSourceProof: Phase6SourceProof = {
    val run = artifactInventory("runs").arr.find(_("run").str == "acquired-connected").get
    Phase6SourceProof("acquired-connected", run("runId").str, artifactInventory("bindingFileSha256").str,
      Hashing.sha256(relationInventoryBytes), Hashing.sha256(artifactInventoryBytes), Hashing.sha256(auditBytes),
      run("files").arr.map { file =>
        InputFileDigest(file("path").str, file("bytes").num.toLong, file("sha256").str)
      }.toVector)
  }
  private lazy val sourceProof = fixtureJson("sourceProof")
  private lazy val fixture: Phase6Fixture = {
    val runJson = fixtureJson("run")
    val run = RunProvenance(
      runJson("runId").str, runJson("sourceSnapshot").str, runJson("policyVersion").str,
      runJson("windowLabel").strOpt,
      runJson("windowStart").numOpt.map(_.toInt), runJson("windowEnd").numOpt.map(_.toInt),
      runJson("sourceHash").str, runJson("identityResolutionHash").str, runJson("policyHash").str,
      runJson("codeHash").str, runJson("buildHash").str
    )
    val fileDigests = sourceProof("files").arr.map { file =>
      InputFileDigest(file("path").str, file("bytes").num.toLong, file("sha256").str)
    }.toVector
    val decodedProof = Phase6SourceProof(sourceProof("evidenceRun").str, sourceProof("runId").str,
      sourceProof("bindingFileSha256").str, sourceProof("relationInventorySha256").str,
      sourceProof("artifactInventorySha256").str, sourceProof("storageAuditSha256").str, fileDigests)
    val relations = fixtureJson("relations").arr.toVector.map { relation =>
      val artifacts = relation("sourceArtifacts").arr.map { file =>
        InputFileDigest(file("path").str, file("bytes").num.toLong, file("sha256").str)
      }.toVector
      RelationRows(relation("name").str, relation("fields").arr.map(_.str).toVector,
        relation("rows").arr.toVector, relation("schema"), relation("schemaSha256CanonicalJson").str, artifacts)
    }
    val mappings = fixtureJson("mappings").arr.toVector.map { mapping =>
      DestinationMapping(mapping("destination").str, mapping("relation").str,
        mapping("rowCount").num.toLong, mapping("source").str)
    }
    Phase6Fixture(run, relations, mappings, fixtureJson("maxFiles").num.toInt,
      fixtureJson("maxRows").num.toLong, Some(decodedProof), Some(fixtureSha256))
  }
  private lazy val plan: BoundedRunPlan = {
    val mappings = fixture.mappings.map(m => m.relation -> m.source).toMap
    val descriptors = fixture.relations.map { relation =>
      RelationDescriptor(relation.name, relation.rows.size.toLong, relation.fields,
        mappings.getOrElse(relation.name, s"/outputs/output/${relation.name}"))
    }
    BoundedRunPlan(fixture.run, fixture.maxFiles, fixture.maxRows, descriptors)
  }
  private lazy val validated: ValidatedPhase6Run = {
    val verified = scala.collection.mutable.Set.empty[String]
    val verifier = new FixtureFileVerifier {
      override def verify(file: InputFileDigest): Unit = {
        val pinned = expectedSourceProof.files.find(_.path == file.path).getOrElse(fail(s"unbound source path ${file.path}"))
        assertEquals(file, pinned)
        val sourcePath = actualOutputRoot.resolve(file.path).normalize()
        assert(sourcePath.startsWith(actualOutputRoot), s"source path escaped exact output root: ${file.path}")
        val actual = Files.readAllBytes(sourcePath)
        assertEquals(actual.length.toLong, file.bytes, file.path)
        assertEquals(Hashing.sha256(actual), file.sha256, file.path)
        verified += file.path
      }
    }
    val result = Phase6FixtureDecoder.decodeAndValidate(fixtureBytes, fixtureSha256, expectedSourceProof, verifier,
      maxInputBytes = 1024L * 1024L)
    assertEquals(verified.size, 235)
    result
  }

  private final class MemorySummaryS3 extends S3Transport {
    private val objects = scala.collection.mutable.Map.empty[String, (String, Array[Byte], Map[String, String])]
    override def head(key: String): Option[ExistingObject] = objects.get(key).map { case (version, bytes, metadata) =>
      ExistingObject(version, Hashing.sha256(bytes), metadata("contract-sha256"), bytes.length.toLong)
    }
    override def putIfAbsent(key: String, bytes: Array[Byte], metadata: Map[String, String]): PutObjectResult =
      objects.get(key) match {
        case Some(_) => PutObjectResult("ALREADY_PRESENT", None)
        case None =>
          objects.update(key, ("summary-v1", bytes.clone(), metadata))
          PutObjectResult("summary-v1", Some(Hashing.sha256(bytes)))
      }
    override def get(key: String, versionId: String): Array[Byte] = {
      val objectKey = if (key.startsWith("s3://")) key.substring(key.indexOf('/', 5) + 1) else key
      val (version, bytes, _) = objects(objectKey)
      require(version == versionId)
      bytes.clone()
    }
  }

  private final class FixturePrefixLister(
      var objectUris: Vector[String],
      var truncated: Boolean = false
  ) extends S3PrefixLister {
    var calls = 0
    var requestedMaxKeys = 0
    var requestedPrefix = ""
    override def listObjectUris(prefixUri: String, maxKeys: Int): S3PrefixListing = {
      calls += 1
      requestedPrefix = prefixUri
      requestedMaxKeys = maxKeys
      S3PrefixListing(objectUris, truncated)
    }
  }

  private final class CapturingNeptuneLoader extends NeptuneLoadTransport {
    val submitted = scala.collection.mutable.ArrayBuffer.empty[Value]
    val statusCalls = scala.collection.mutable.ArrayBuffer.empty[String]
    override def submitBulkLoad(manifest: Value): String = {
      submitted += manifest
      "fixture-load-task"
    }
    override def getLoadStatus(taskId: String): String = {
      statusCalls += taskId
      "LOAD_COMPLETED"
    }
  }

  private final class FixtureSealReader(
      var policy: Value,
      var rules: Vector[S3LifecycleRule],
      var retention: (String, String) => Option[S3ObjectRetention]
  ) extends S3LoadSealReader {
    val retentionRequests = scala.collection.mutable.ArrayBuffer.empty[(String, String, String)]
    override def bucketPolicy(bucketName: String): Value = policy
    override def lifecycleRules(bucketName: String): Vector[S3LifecycleRule] = rules
    override def objectRetention(bucketName: String, key: String, versionId: String): Option[S3ObjectRetention] = {
      retentionRequests += ((bucketName, key, versionId))
      retention(key, versionId)
    }
  }

  private def sealedPolicy(manifest: NeptuneBulkManifest, actions: Vector[String] = Vector(
      "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"
  ), principal: Value = Str("*"), resource: Option[String] = None): Value = {
    val prefixKey = manifest.sourcePrefix.stripPrefix(s"s3://${manifest.vertexManifest.uri.drop(5).takeWhile(_ != '/')}/")
    val expected = resource.getOrElse(s"arn:aws:s3:::${manifest.vertexManifest.uri.drop(5).takeWhile(_ != '/')}/$prefixKey*")
    Obj("Statement" -> Arr(Obj("Effect" -> "Deny", "Principal" -> principal,
      "Action" -> Arr.from(actions.map(Str(_))), "Resource" -> expected)))
  }

  private def sealedReader(
      manifest: NeptuneBulkManifest,
      retainUntil: Long,
      policy: Option[Value] = None,
      rules: Vector[S3LifecycleRule] = Vector.empty
  ): FixtureSealReader = {
    new FixtureSealReader(policy.getOrElse(sealedPolicy(manifest)), rules,
      (_, _) => Some(S3ObjectRetention("COMPLIANCE", retainUntil)))
  }

  test("normalized fixture source proof names 235 bound artifacts with hashes") {
    assertEquals(sourceProof("evidenceRun").str, "acquired-connected")
    assertEquals(sourceProof("runId").str, fixture.run.runId)
    assertEquals(sourceProof("files").arr.size, 235)
    assert(sourceProof("files").arr.forall { file =>
      file("bytes").num >= 0 && file("sha256").str.matches("[0-9a-f]{64}") && !file("path").str.startsWith("/")
    })
    val unique = sourceProof("files").arr.map(_("path").str).distinct
    assertEquals(unique.size, 235)
  }

  test("decoder rejects a modified normalized fixture digest or mismatched independent source receipt") {
    val verifier = FixtureFileVerifier.unverifiedForUnitTests
    intercept[IllegalArgumentException](Phase6FixtureDecoder.decodeAndValidate(fixtureBytes, "0" * 64,
      expectedSourceProof, verifier, maxInputBytes = 1024L * 1024L))
    intercept[IllegalArgumentException](Phase6FixtureDecoder.decodeAndValidate(fixtureBytes, fixtureSha256,
      expectedSourceProof.copy(runId = "tampered-run"), verifier, maxInputBytes = 1024L * 1024L))
  }

  test("loader accepts the exact 29 relations and 33 mapping rows from the bounded acquired run") {
    assertEquals(validated.relations.size, 29)
    assertEquals(validated.mappings.size, 33)
    assertEquals(validated.relation("nodes").rows.size, 49)
    assertEquals(validated.relation("edges").rows.size, 8)
    assertEquals(validated.relation("source-integrity-violations").rows.size, 0)
    assertEquals(validated.relation("work-year-conflicts").rows.size, 0)
    assert(validated.relation("resolution-decisions").rows.exists(_("status").str == "conflict"))
    assert(validated.relation("authorship-observations").rows.exists(_("status").str == "unlinked-fallback"))
  }

  test("loader rejects a duplicated destination relation even when per-destination counts are unchanged") {
    val sameDestination = fixture.mappings.indices.groupBy(i => fixture.mappings(i).destination)
      .values.find(_.size >= 2).get
    val indexes = sameDestination.take(2)
    val forgedMappings = fixture.mappings.updated(indexes(1), fixture.mappings(indexes(0)))
    val forged = fixture.copy(mappings = forgedMappings)
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, forged))
  }

  test("loader rejects relation artifact receipts whose bytes or digest differ from the independent proof") {
    val relation = fixture.relations.find(_.sourceArtifacts.nonEmpty).get
    val artifact = relation.sourceArtifacts.head
    val forged = artifact.copy(sha256 = "0" * 64)
    val changed = relation.copy(sourceArtifacts = relation.sourceArtifacts.updated(0, forged))
    val tampered = fixture.copy(relations = fixture.relations.map(r => if (r.name == relation.name) changed else r))
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, tampered))
  }

  test("consumer refuses loadable artifacts when the producer reports source integrity violations") {
    val violation = Obj("validation_type" -> "foreign-key", "entity_type" -> "work",
      "reference_id" -> "work:missing", "related_id" -> Null, "reason" -> "unresolved source reference",
      "source_record_id" -> "fixture-row-1", "source" -> "phase6-fixture", "run_id" -> validated.run.runId)
    val relation = validated.relation("source-integrity-violations")
    val invalid = validated.copy(relations = validated.relations.updated(relation.name,
      relation.copy(rows = Vector(violation))))
    intercept[IllegalArgumentException](Phase7ConsumerPlan.prepare(invalid))
  }

  test("synthetic accepted resolution retains endpoints and missing targets fail without mutating fixture rows") {
    val beforeDecisionRows = CanonicalJson.sha256(Arr.from(validated.relation("resolution-decisions").rows))
    val beforeFixtureBytes = Hashing.sha256(Files.readAllBytes(fixturePath))
    val syntheticRun = validated.run.copy(
      runId = "SYNTHETIC-accepted-resolution-test",
      sourceSnapshot = "SYNTHETIC-resolution-fixture-v1"
    )
    val researchers = validated.relation("nodes").rows
      .filter(_("node_type").str.equalsIgnoreCase("researcher"))
      .map(_("node_id").str).distinct
    assert(researchers.size >= 2)

    def deepSyntheticCopy(): ValidatedPhase6Run = {
      val copied = validated.relations.map { case (name, relation) =>
        val rows = relation.rows.map { row =>
          val clone = ujson.read(CanonicalJson.render(row))
          if (clone.obj.contains("run_id")) clone("run_id") = Str(syntheticRun.runId)
          if (clone.obj.contains("source_snapshot")) clone("source_snapshot") = Str(syntheticRun.sourceSnapshot)
          clone
        }
        name -> relation.copy(rows = rows)
      }
      validated.copy(run = syntheticRun, relations = copied)
    }
    def acceptedRow(sourceId: String, targetId: String): Value = {
      val clone = ujson.read(CanonicalJson.render(validated.relation("resolution-decisions").rows.head))
      clone("source_id") = Str(sourceId)
      clone("target_id") = Str(targetId)
      clone("decision") = Str("Accepted")
      clone("status") = Str("accepted")
      clone("decision_run_id") = Str(syntheticRun.runId)
      clone("provenance_ref") = Str("synthetic://phase7/accepted-resolution/evidence-1")
      clone
    }

    val positive = deepSyntheticCopy()
    val positiveRows = positive.relation("resolution-decisions").rows :+ acceptedRow(researchers.head, researchers(1))
    val positivePlan = Phase7ConsumerPlan.prepare(positive.copy(relations =
      positive.relations.updated("resolution-decisions", positive.relation("resolution-decisions").copy(rows = positiveRows))))
    val resolves = positivePlan.neptuneEdges.filter(edge => edge.relation == GraphRelation.ResolvesTo &&
      edge.from == researchers.head && edge.to == researchers(1))
    assertEquals(resolves.size, 1)
    assertEquals(resolves.head.provenance.map(_.runId), Some(syntheticRun.runId))
    assertEquals(resolves.head.provenance.map(_.sourceSnapshot), Some(syntheticRun.sourceSnapshot))

    val missing = deepSyntheticCopy()
    val missingRows = missing.relation("resolution-decisions").rows :+
      acceptedRow(researchers.head, "researcher:SYNTHETIC-missing-endpoint")
    val failure = intercept[StorageFailure](Phase7ConsumerPlan.prepare(missing.copy(relations =
      missing.relations.updated("resolution-decisions", missing.relation("resolution-decisions").copy(rows = missingRows)))))
    assertEquals(failure.code, "AcceptedResolutionMissingEndpoint")
    assertEquals(CanonicalJson.sha256(Arr.from(validated.relation("resolution-decisions").rows)), beforeDecisionRows)
    assertEquals(Hashing.sha256(Files.readAllBytes(fixturePath)), beforeFixtureBytes)
    assertEquals(beforeFixtureBytes, fixtureSha256)
  }

  test("empty producer outputs retain zero-row S3 artifacts and a synthetic exhausted path stays unresolved") {
    val prepared = Phase7ConsumerPlan.prepare(validated)
    val emptyArtifacts = prepared.s3.filter(candidate =>
      Set("source-integrity-violations", "work-year-conflicts")(candidate.relation))
    assertEquals(emptyArtifacts.map(_.relation).toSet, Set("source-integrity-violations", "work-year-conflicts"))
    assert(emptyArtifacts.forall(_.rowCount == 0L))
    assert(emptyArtifacts.forall(_.bytes.isEmpty))
    assert(emptyArtifacts.forall(candidate =>
      new String(candidate.bytes, "UTF-8").split("\\n").filter(_.nonEmpty).isEmpty))
    val emptyTransport = new MemorySummaryS3
    val emptyStore = new VersionedObjectStore(emptyTransport, 1024)
    emptyArtifacts.foreach { candidate =>
      val manifest = emptyStore.put(candidate.key, candidate.bytes, prepared.run, Vector.empty)
      assertEquals(manifest.bytes, 0L)
      assertEquals(manifest.sha256, Hashing.sha256(Array.emptyByteArray))
      assertEquals(emptyTransport.head(candidate.key.value).map(_.versionId), Some(manifest.versionId))
    }

    val pathRows = validated.relation("paths").rows
    val basePath = pathRows.head
    val window = basePath("window_label").str
    val existingPairs = pathRows.map(row => (row("source_id").str, row("target_id").str,
      row("window_label").str)).toSet
    val researchers = validated.relation("nodes").rows.filter(_("node_type").str.equalsIgnoreCase("researcher"))
      .map(_("node_id").str)
    val newPair = researchers.iterator.flatMap(source => researchers.iterator.filter(_ != source).map(target => source -> target))
      .find { case (source, target) => !existingPairs((source, target, window)) }.get
    val exhausted = Obj.from(basePath.obj.toSeq.map { case (key, value) =>
      key -> (key match {
        case "source_id" => Str(newPair._1)
        case "target_id" => Str(newPair._2)
        case "status" => Str("SearchLimitExhausted")
        case "hops" | "frontier_rows" => Num(0)
        case "path_researchers" | "path_work_ids" => Arr()
        case _ => value
      })
    })
    val synthetic = validated.copy(relations = validated.relations.updated("paths",
      validated.relation("paths").copy(rows = validated.relation("paths").rows :+ exhausted)))
    val syntheticPlan = Phase7ConsumerPlan.prepare(synthetic)
    val persisted = syntheticPlan.dynamoItems.find(item =>
      item.payload("recordType").str == "paths" &&
        item.payload("record")("producerRow")("status").str == "SearchLimitExhausted").get
    assertEquals(persisted.payload("record")("status").str, "SearchLimitExhausted")
    assertEquals(persisted.payload("record")("pathResearcherIds"), Arr())
    assertEquals(persisted.payload("record")("pathWorkIds"), Arr())
    assertEquals(persisted.payload("record")("producerRow")("path_researchers"), Arr())
    assertEquals(persisted.payload("record")("producerRow")("path_work_ids"), Arr())
    assert(!syntheticPlan.neptuneRelationRows.contains("paths"))
  }

  test("ordinary S3 run manifest is self-contained and round-trips an exact versioned source reference") {
    val prepared = Phase7ConsumerPlan.prepare(validated)
    val candidate = prepared.s3.find(candidate => candidate.relation == "nodes" &&
      validated.mappings.exists(mapping => mapping.destination == "s3" && mapping.relation == candidate.relation)).get
    val transport = new MemorySummaryS3
    val store = new VersionedObjectStore(transport, 1024 * 1024)
    val manifest = store.put(candidate.key, candidate.bytes, prepared.run, Vector.empty)
    val encoded = store.loadManifest("phase7-fixture-bucket", Vector(manifest))
    val decoded = ujson.read(new String(encoded, "UTF-8"))
    assertEquals(decoded("schemaVersion").str, "scholarchain.s3-run-manifest.v1")
    assertEquals(decoded("bucket").str, "phase7-fixture-bucket")
    val obj = decoded("objects")(0)
    assertEquals(obj("uri").str, s"s3://phase7-fixture-bucket/${manifest.key}")
    assertEquals(obj("key").str, manifest.key)
    assertEquals(obj("versionId").str, manifest.versionId)
    assertEquals(obj("sha256").str, manifest.sha256)
    assertEquals(obj("bytes").num.toLong, manifest.bytes)
    val source = SourceReference(obj("uri").str, obj("versionId").str,
      obj("sha256").str, obj("bytes").num.toLong)
    assertEquals(store.get(source).toVector, candidate.bytes.toVector)
  }

  test("Neptune loader verifies exact current CSV versions and a complete untruncated folder before submit") {
    val prepared = Phase7ConsumerPlan.prepare(validated)
    val bucket = "phase7-fixture-bucket"
    val role = "arn:aws:iam::123456789012:role/phase7-fixture-loader"
    val objectTransport = new MemorySummaryS3
    val store = new VersionedObjectStore(objectTransport, 32L * 1024L * 1024L)
    val manifest = NeptuneCsvLoadArtifacts.persist(store, bucket, prepared.run, "us-east-1", role, prepared)
    assert(manifest.sourcePrefix.startsWith(s"s3://$bucket/graph/neptune-load/run_id=${prepared.run.runId}/content="))
    assert(manifest.sourcePrefix.endsWith("/"))
    assert(manifest.vertexManifest.uri.endsWith("/vertices.csv"))
    assert(manifest.edgeManifest.uri.endsWith("/edges.csv"))
    assert(manifest.vertexManifest.versionId.nonEmpty && manifest.edgeManifest.versionId.nonEmpty)
    assertEquals(store.get(manifest.vertexManifest).toVector, prepared.neptuneVertexCsv.getBytes("UTF-8").toVector)
    assertEquals(store.get(manifest.edgeManifest).toVector, prepared.neptuneEdgeCsv.getBytes("UTF-8").toVector)

    val testNow = System.currentTimeMillis()
    val requiredUntil = testNow + 1_000_000L
    val appStore = new NeptuneBulkLoader(new CapturingNeptuneLoader,
      new S3NeptuneLoadSourceVerifier(objectTransport,
        new FixturePrefixLister(Vector(manifest.vertexManifest.uri, manifest.edgeManifest.uri)),
        sealedReader(manifest, requiredUntil), bucket,
        NeptuneCsvLoadArtifacts.maxTotalBytes, clock = () => testNow))
    val applicationManifest = appStore.persistApplicationManifest(store, bucket, manifest)
    assert(!applicationManifest.key.startsWith(manifest.sourcePrefix.stripPrefix(s"s3://$bucket/")))
    assertEquals(applicationManifest.sources.toSet, Set(manifest.vertexManifest, manifest.edgeManifest))
    val applicationRef = store.sourceReference(applicationManifest, bucket)
    val applicationJson = ujson.read(new String(store.get(applicationRef), "UTF-8"))
    assertEquals(applicationJson("bucket").str, bucket)
    assertEquals(applicationJson("sourcePrefix").str, manifest.sourcePrefix)
    assertEquals(applicationJson("vertexManifest")("versionId").str, manifest.vertexManifest.versionId)
    assertEquals(applicationJson("edgeManifest")("sha256").str, manifest.edgeManifest.sha256)
    assert(!applicationJson("applicationManifestKey").str.startsWith(
      manifest.sourcePrefix.stripPrefix(s"s3://$bucket/")))

    def makeVerifier(candidate: NeptuneBulkManifest, uris: Vector[String], truncated: Boolean,
        reader: Option[FixtureSealReader], now: Long): S3NeptuneLoadSourceVerifier = {
      val lister = new FixturePrefixLister(uris, truncated)
      new S3NeptuneLoadSourceVerifier(objectTransport, lister,
        reader.getOrElse(sealedReader(candidate, requiredUntil)), bucket,
        NeptuneCsvLoadArtifacts.maxTotalBytes, clock = () => now)
    }
    def rejectsBeforeSubmit(candidate: NeptuneBulkManifest, uris: Vector[String], truncated: Boolean): Unit = {
      val transport = new CapturingNeptuneLoader
      val verifier = makeVerifier(candidate, uris, truncated, reader = None, now = testNow)
      val loader = new NeptuneBulkLoader(transport, verifier, clock = () => testNow)
      intercept[RuntimeException] {
        val receipt = verifier.verify(candidate, requiredUntil)
        loader.load(receipt)
      }
      assertEquals(transport.submitted.size, 0)
    }
    val exactUris = Vector(manifest.vertexManifest.uri, manifest.edgeManifest.uri)
    rejectsBeforeSubmit(manifest.copy(vertexManifest = manifest.vertexManifest.copy(versionId = "stale-version")), exactUris, truncated = false)
    rejectsBeforeSubmit(manifest.copy(vertexManifest = manifest.vertexManifest.copy(sha256 = "f" * 64)), exactUris, truncated = false)
    rejectsBeforeSubmit(manifest.copy(vertexManifest = manifest.vertexManifest.copy(bytes = manifest.vertexManifest.bytes + 1)), exactUris, truncated = false)
    rejectsBeforeSubmit(manifest, Vector(manifest.vertexManifest.uri, manifest.edgeManifest.uri,
      s"${manifest.sourcePrefix}unexpected.json"), truncated = false)
    rejectsBeforeSubmit(manifest, exactUris, truncated = true)
    rejectsBeforeSubmit(manifest, Vector(manifest.vertexManifest.uri), truncated = false)

    val positiveUris = Vector(manifest.vertexManifest.uri, manifest.edgeManifest.uri)
    val positiveLister = new FixturePrefixLister(positiveUris)
    val positiveTransport = new CapturingNeptuneLoader
    val positiveReader = sealedReader(manifest, requiredUntil)
    val verifier = new S3NeptuneLoadSourceVerifier(objectTransport, positiveLister, positiveReader, bucket,
      NeptuneCsvLoadArtifacts.maxTotalBytes, clock = () => testNow)
    val loader = new NeptuneBulkLoader(positiveTransport, verifier, clock = () => testNow)
    val receipt = verifier.verify(manifest, requiredUntil)
    assertEquals(receipt.manifest, manifest)
    assertEquals(receipt.requiredRetainUntilEpochMillis, requiredUntil)
    assertEquals(positiveReader.retentionRequests.map(_._3).toVector,
      Vector(manifest.vertexManifest.versionId, manifest.edgeManifest.versionId))
    assertEquals(loader.load(receipt), "fixture-load-task")
    assertEquals(positiveTransport.submitted.size, 1)
    assertEquals(positiveTransport.submitted.head("source").str, manifest.sourcePrefix)
    assertEquals(positiveLister.requestedMaxKeys, NeptuneCsvLoadArtifacts.maxObjects + 1)

    val prefixKey = manifest.sourcePrefix.stripPrefix(s"s3://$bucket/")
    val wrongPrefix = sealedReader(manifest, requiredUntil,
      policy = Some(sealedPolicy(manifest, resource = Some(s"arn:aws:s3:::$bucket/other-prefix/*"))))
    val missingAction = sealedReader(manifest, requiredUntil,
      policy = Some(sealedPolicy(manifest, actions = Vector("s3:PutObject", "s3:DeleteObject"))))
    val conditional = sealedReader(manifest, requiredUntil,
      policy = Some(Obj("Statement" -> Arr(Obj("Effect" -> "Deny", "Principal" -> "*",
        "Action" -> Arr("s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"),
        "Resource" -> s"arn:aws:s3:::$bucket/$prefixKey*", "Condition" -> Obj("Bool" -> Obj("x" -> true)))))))
    val notAllPrincipals = sealedReader(manifest, requiredUntil,
      policy = Some(sealedPolicy(manifest, principal = Obj("AWS" -> "arn:aws:iam::123456789012:root"))))
    val badGovernance = sealedReader(manifest, requiredUntil)
    badGovernance.retention = (_, _) => Some(S3ObjectRetention("GOVERNANCE", requiredUntil))
    val shortRetention = sealedReader(manifest, requiredUntil)
    shortRetention.retention = (_, _) => Some(S3ObjectRetention("COMPLIANCE", requiredUntil - 1))
    val lifecycleExpiry = sealedReader(manifest, requiredUntil,
      rules = Vector(S3LifecycleRule(None, enabled = true, expiresObjects = true,
        expiresNoncurrentVersions = false, deletesExpiredMarkers = false)))
    val failedSeals = Vector(wrongPrefix, missingAction, conditional, notAllPrincipals,
      badGovernance, shortRetention, lifecycleExpiry)
    failedSeals.foreach { reader =>
      val transport = new CapturingNeptuneLoader
      val verifier = makeVerifier(manifest, positiveUris, truncated = false, reader = Some(reader), now = testNow)
      val loader = new NeptuneBulkLoader(transport, verifier, clock = () => testNow)
      intercept[RuntimeException] {
        val proof = verifier.verify(manifest, requiredUntil)
        loader.load(proof)
      }
      assertEquals(transport.submitted.size, 0)
    }

    val expiredTransport = new CapturingNeptuneLoader
    val expiringVerifier = new S3NeptuneLoadSourceVerifier(objectTransport,
      new FixturePrefixLister(positiveUris), sealedReader(manifest, requiredUntil), bucket,
      NeptuneCsvLoadArtifacts.maxTotalBytes, clock = () => testNow, receiptLifetimeMillis = 100L)
    val expiringReceipt = expiringVerifier.verify(manifest, requiredUntil)
    val expiredLoader = new NeptuneBulkLoader(expiredTransport, expiringVerifier, clock = () => testNow + 101L)
    intercept[IllegalArgumentException](expiredLoader.load(expiringReceipt))
    assertEquals(expiredTransport.submitted.size, 0)

    val changingReader = sealedReader(manifest, requiredUntil)
    val changingVerifier = new S3NeptuneLoadSourceVerifier(objectTransport,
      new FixturePrefixLister(positiveUris), changingReader, bucket,
      NeptuneCsvLoadArtifacts.maxTotalBytes, clock = () => testNow)
    val changingReceipt = changingVerifier.verify(manifest, requiredUntil)
    changingReader.retention = (_, _) => Some(S3ObjectRetention("COMPLIANCE", requiredUntil + 10_000L))
    val changedTransport = new CapturingNeptuneLoader
    intercept[RuntimeException](new NeptuneBulkLoader(changedTransport, changingVerifier,
      clock = () => testNow + 1L).load(changingReceipt))
    assertEquals(changedTransport.submitted.size, 0)
  }

  test("loader rejects a missing mapping, changed row fields, row count, and cross-run provenance") {
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, fixture.copy(mappings = fixture.mappings.dropRight(1))))
    val nodes = fixture.relations.find(_.name == "nodes").get
    val badFields = nodes.copy(rows = nodes.rows.updated(0, Obj.from(nodes.rows(0).obj.toSeq.dropRight(1))))
    val changedFields = fixture.copy(relations = fixture.relations.map(r => if (r.name == "nodes") badFields else r))
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, changedFields))
    val badSchema = nodes.copy(schemaSha256CanonicalJson = "0" * 64)
    val changedSchema = fixture.copy(relations = fixture.relations.map(r => if (r.name == "nodes") badSchema else r))
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, changedSchema))
    val changedCount = fixture.copy(relations = fixture.relations.map(r =>
      if (r.name == "nodes") r.copy(rows = r.rows.dropRight(1)) else r))
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, changedCount))
    val wrongRun = Obj.from(nodes.rows(0).obj.toSeq.map { case (key, value) =>
      key -> (if (key == "run_id") Str("other-run") else value)
    })
    val crossRun = fixture.copy(relations = fixture.relations.map(r => if (r.name == "nodes") r.copy(rows = r.rows.updated(0, wrongRun)) else r))
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, crossRun))
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, fixture.copy(maxFiles = fixture.maxFiles + 1)))
    intercept[IllegalArgumentException](Phase6FixtureLoader.validate(plan, fixture.copy(maxRows = fixture.maxRows + 1)))
  }

  test("actual normalized rows flow through the cross-store consumer plan") {
    val prepared = Phase7ConsumerPlan.prepare(validated)
    assertEquals(prepared.preservedMappings.size, 33)
    val mappedS3 = prepared.s3.filter(candidate =>
      validated.mappings.exists(mapping => mapping.destination == "s3" && mapping.relation == candidate.relation))
    assertEquals(mappedS3.size, 14)
    val neptuneSidecars = prepared.s3.filter(_.relation.startsWith("neptune-source-"))
    val neptuneMappingRelations = validated.mappings.filter(_.destination == "neptune").map(_.relation).toSet
    assertEquals(neptuneSidecars.map(_.relation.stripPrefix("neptune-source-")).toSet, neptuneMappingRelations)
    assertEquals(neptuneSidecars.size, 11)
    assertEquals(prepared.s3.count(_.relation == "semantic-summary-text"), prepared.vectorTexts.size)
    val expectedS3 = validated.mappings.filter(_.destination == "s3").map(m => m.relation -> m.rowCount).toMap
    assertEquals(mappedS3.map(candidate => candidate.relation -> candidate.rowCount).toMap, expectedS3)
    assert(prepared.s3.forall(_.key.runId == validated.run.runId))
    neptuneSidecars.foreach { sidecar =>
      val sourceRelation = sidecar.relation.stripPrefix("neptune-source-")
      val sourceRows = validated.relation(sourceRelation).rows.map(CanonicalJson.render).sorted
      val encodedRows = new String(sidecar.bytes, "UTF-8").split("\\n").filter(_.nonEmpty).toVector
        .map(line => ujson.read(line))
      assertEquals(encodedRows.size.toLong, sidecar.rowCount)
      assert(encodedRows.forall(row => row("storageProvenance") == ContractJson.provenance(validated.run)))
      assertEquals(encodedRows.map(row => CanonicalJson.render(row("producerRow"))).sorted, sourceRows)
    }
    val sourceSummaries = validated.relation("semantic-summaries").rows
      .flatMap(row => row.obj.get("summary_text").filter(_ != Null).map(_ => row))
      .filter(row => row("summary_text").str.trim.nonEmpty)
    assertEquals(prepared.vectorTexts.size, sourceSummaries.size)
    assert(prepared.vectorTexts.forall { candidate =>
      val matching = sourceSummaries.find(row => row("entity_id").str == candidate.entityId &&
        row("summary_type").str == candidate.documentType &&
        row.obj.get("window_label").filter(_ != Null).map(_.str) == candidate.windowLabel &&
        Hashing.sha256(row("summary_text").str.getBytes("UTF-8")) == candidate.textHash).get
      val bytes = matching("summary_text").str.getBytes("UTF-8")
      java.util.Arrays.equals(candidate.textBytes, bytes) &&
        candidate.textHash == Hashing.sha256(bytes) && candidate.textObjectKey.runId == validated.run.runId &&
        candidate.windowStart == matching.obj.get("window_start").filter(_ != Null).map(_.num.toInt) &&
        candidate.windowEnd == matching.obj.get("window_end").filter(_ != Null).map(_.num.toInt)
    })
    val textStore = new VersionedObjectStore(new MemorySummaryS3, 1024 * 1024)
    prepared.vectorTexts.foreach { candidate =>
      val manifest = candidate.persistText(textStore)
      assertEquals(manifest.sha256, candidate.textHash)
      assertEquals(manifest.bytes, candidate.textBytes.length.toLong)
      val reference = candidate.sourceReference(textStore, manifest, "phase7-fixture-bucket")
      assert(reference.uri.startsWith("s3://phase7-fixture-bucket/"))
      assertEquals(reference.versionId, manifest.versionId)
      assertEquals(reference.sha256, candidate.textHash)
      assert(java.util.Arrays.equals(textStore.get(reference), candidate.textBytes))
      val metadata = candidate.metadata(reference, "fixture-model-v1")
      assertEquals(metadata.text, reference)
      assertEquals(metadata.run.windowStart, candidate.windowStart)
      assertEquals(metadata.run.windowEnd, candidate.windowEnd)
      val wireMetadata = VectorsJson.metadata(metadata)
      assertEquals(wireMetadata("textHash").str, candidate.textHash)
      assertEquals(wireMetadata("textS3Uri").str, reference.uri)
      assert(!wireMetadata.obj.contains("summary_text"))
      assert(!wireMetadata.obj.contains("textBytesRaw"))
    }
    val producerNodeIds = validated.relation("nodes").rows.map(_("node_id").str).toSet
    val researcherIds = validated.relation("nodes").rows.filter(_("node_type").str.equalsIgnoreCase("researcher"))
      .map(_("node_id").str).toSet
    val graphResearchers = prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId).toSet
    assert(researcherIds.nonEmpty)
    assert(researcherIds.subsetOf(producerNodeIds))
    assertEquals(graphResearchers.intersect(producerNodeIds), researcherIds)
    val contextVertices = prepared.neptuneVertices.filter(v =>
      (v.label == "Community" && v.properties.contains("producerCommunityId")) ||
        (v.label == "Component" && v.properties.contains("producerComponentId")))
    assert(contextVertices.nonEmpty)
    assert(contextVertices.forall(v => !researcherIds(v.elementId)))
    val contextMemberships = prepared.neptuneEdges.filter(e => e.relation == GraphRelation.DerivedFrom &&
      Set("community-membership", "component-membership").contains(e.properties.get("derivationType").map(_.str).getOrElse("")))
    assert(contextMemberships.nonEmpty)
    assert(contextMemberships.forall(e => researcherIds(e.to)))
    val producerCommunityIds = validated.relation("communities").rows.map(_("community_id").str).toSet
    val producerComponentIds = validated.relation("components").rows.map(_("component_id").str).toSet
    assert(contextVertices.filter(_.properties.contains("producerCommunityId"))
      .forall(v => producerCommunityIds(v.properties("producerCommunityId").str)))
    assert(contextVertices.filter(_.properties.contains("producerComponentId"))
      .forall(v => producerComponentIds(v.properties("producerComponentId").str)))
    for (relationName <- Vector("communities", "components")) {
      val sourceRows = validated.relation(relationName).rows
      val idField = if (relationName == "communities") "community_id" else "component_id"
      val label = if (relationName == "communities") "Community" else "Component"
      sourceRows.groupBy(row => row(idField).str).values.filter(_.map(_("window_label").str).distinct.size > 1).foreach { rows =>
        val windows = rows.map(_("window_label").str).distinct
        val idsByWindow = windows.map { window =>
          prepared.neptuneVertices.filter(v => v.label == label &&
            v.properties.get(if (label == "Community") "producerCommunityId" else "producerComponentId")
              .contains(Str(rows.head(idField).str)) && v.properties("windowLabel").str == window).map(_.elementId).toSet
        }
        assert(idsByWindow.forall(_.nonEmpty))
        assertEquals(idsByWindow.flatten.size, idsByWindow.flatten.toSet.size)
      }
    }
    val authoredEdges = prepared.neptuneEdges.filter(_.relation == GraphRelation.Authored)
    assertEquals(authoredEdges.size, validated.relation("authorships").rows.size)
    val coauthor = prepared.neptuneEdges.filter(_.relation == GraphRelation.CoauthoredWith)
    assertEquals(coauthor.size, validated.relation("edges").rows.size)
    for (edge <- coauthor) {
      assertEquals(edge.provenance.map(_.runId), Some(validated.run.runId))
      assertEquals(edge.provenance.map(_.sourceHash), Some(validated.run.sourceHash))
      assert(edge.supportingWorkIds.nonEmpty)
      assertEquals(edge.properties("jointPublicationCount").num.toInt, edge.supportingWorkIds.distinct.size)
      val supportingEvidenceIds = ujson.read(edge.properties("supportingEvidenceIds").str).arr.map(_.str)
      assert(supportingEvidenceIds.nonEmpty)
      assert(supportingEvidenceIds.distinct.size == supportingEvidenceIds.size)
    }
    val workIds = validated.relation("nodes").rows.filter(_("node_type").str.equalsIgnoreCase("work"))
      .map(_("node_id").str).toSet
    val csv = NeptuneCsv.edges(prepared.neptuneEdges, prepared.neptuneVertices.map(_.elementId).toSet, workIds)
    assertEquals(prepared.neptuneEdgeCsv, csv)
    val vertexCsv = NeptuneCsv.vertices(prepared.neptuneVertices)
    assertEquals(prepared.neptuneVertexCsv, vertexCsv)
    researcherIds.foreach(id => assert(vertexCsv.contains(id)))
    val workRows = validated.relation("works").rows.map(row => row("work_id").str -> row).toMap
    val workVertices = prepared.neptuneVertices.filter(_.label == "Work")
    assertEquals(workVertices.size, workRows.size)
    assert(vertexCsv.contains("nativeWorkId:"))
    assert(vertexCsv.contains("title:"))
    assert(vertexCsv.contains("publicationYear:"))
    workVertices.foreach { vertex =>
      val source = workRows(vertex.elementId)
      assertEquals(vertex.properties("nativeWorkId"), source("native_work_id"))
      assertEquals(vertex.properties("title"), source("title"))
      assertEquals(vertex.properties("publicationYear"), source("year"))
      assert(vertexCsv.contains(source("native_work_id").str))
      if (source("title") != Null)
        assert(vertexCsv.contains(source("title").str.replace("\"", "\"\"")))
      if (source("year") != Null)
        assert(vertexCsv.contains(source("year").num.toLong.toString))
    }
    val sourceMetrics = validated.relation("metrics").rows
    val metricVertices = prepared.neptuneVertices.filter(_.label == "ResearcherMetric")
    assertEquals(metricVertices.size, sourceMetrics.size)
    val dimensions = Vector("P_r", "C_r", "T_r", "A_r", "M_r", "W_r")
    sourceMetrics.foreach { source =>
      val metric = metricVertices.find(v => v.properties("researcherId") == source("researcher_id") &&
        v.properties("windowLabel") == source("window_label")).get
      dimensions.foreach { dimension =>
        assertEquals(metric.properties(dimension), source(dimension))
        assert(vertexCsv.contains(s"$dimension:"))
      }
    }
    assert(csv.contains("supportingWorkIds"))
    assert(csv.contains(validated.run.runId))
    assert(csv.contains(validated.run.sourceHash))
    assert(csv.contains(validated.run.identityResolutionHash))
    assert(csv.contains(validated.run.policyHash))
    assert(csv.contains(validated.run.codeHash))
    assert(csv.contains(validated.run.buildHash))
    assert(csv.contains("inclusive1900-2000"))

    assertEquals(prepared.dynamoItems.size, 94)
    val ddbKeys = prepared.dynamoItems.map(i => (i.table.name, i.pk, i.sk))
    assertEquals(ddbKeys.distinct.size, ddbKeys.size)
    assert(prepared.dynamoItems.forall(item => item.contentHash == DdbItem.fingerprint(item.table, item.pk, item.sk, item.payload)))
    val dynamoRelations = validated.mappings.filter(_.destination == "dynamodb").map(_.relation).toSet
    prepared.dynamoItems.foreach { item =>
      val payload = item.payload
      assertEquals(payload.obj.keySet, Set("schemaVersion", "table", "recordType", "provenance", "sourceReferences", "record"))
      assertEquals(payload("table").str, item.table.name)
      assert(dynamoRelations(payload("recordType").str))
      assertEquals(payload("provenance"), ContractJson.provenance(prepared.run))
      assert(payload("sourceReferences").isInstanceOf[Arr])
      val record = payload("record")
      val sourceRow = record.obj.get("producerRow").orElse(record.obj.get("metrics")).get
      val sourceRelationRows = validated.relation(payload("recordType").str).rows
      assert(sourceRelationRows.exists(row => CanonicalJson.render(row) == CanonicalJson.render(sourceRow)),
        s"Dynamo ${payload("recordType").str} item did not retain an exact producer row")
    }
    assert(prepared.vectorTexts.nonEmpty)
    assert(prepared.vectorTexts.forall(candidate => new String(candidate.textBytes, "UTF-8").trim.nonEmpty && candidate.run.runId == validated.run.runId))
    assert(prepared.vectorTexts.exists(_.windowLabel.contains("inclusive1900-2000")))

    val withoutEvidence = validated.copy(relations = validated.relations.updated("edge-evidence",
      validated.relation("edge-evidence").copy(rows = validated.relation("edge-evidence").rows.drop(1))))
    intercept[IllegalArgumentException](Phase7ConsumerPlan.prepare(withoutEvidence))
  }
}
