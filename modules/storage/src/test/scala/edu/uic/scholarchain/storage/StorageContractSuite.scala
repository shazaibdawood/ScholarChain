package edu.uic.scholarchain.storage

import munit.FunSuite
import java.nio.charset.StandardCharsets
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import ujson.*

final class StorageContractSuite extends FunSuite {
  private val hash = "a" * 64
  private val run = RunProvenance(
    "run-001",
    "snapshot-1",
    "policy-v1",
    Some("2020-2024"),
    Some(2020),
    Some(2024),
    hash,
    hash,
    hash,
    hash,
    hash
  )

  test("canonical JSON and Dynamo wire payload bind the complete key and provenance content") {
    assertEquals(
      CanonicalJson.render(Obj("z" -> 1, "a" -> Obj("b" -> 2, "a" -> 1))),
      "{\"a\":{\"a\":1,\"b\":2},\"z\":1}"
    )
    val item = DdbItem.withTtl(
      DdbTable.QuerySession,
      "session-1",
      "event#1",
      DdbPayloadSchema.querySession(
        run,
        "session-1",
        "event",
        "1",
        "state-update",
        Obj("ok" -> true),
        1900000000L
      ),
      1900000000L
    )
    val wire = DdbWire.putItem(item)
    assertEquals(
      wire("ConditionExpression").str,
      "attribute_not_exists(#pk) AND attribute_not_exists(#sk)"
    )
    assertEquals(wire("Item")("expires_at")("N").str, "1900000000")
    val payload = wire("Item")("payload")("M")
    assertEquals(payload("schemaVersion")("S").str, DdbPayloadSchema.currentVersion)
    assertEquals(payload("table")("S").str, DdbTable.QuerySession.name)
    val record = payload("record")("M")
    assertEquals(record("eventType")("S").str, "state-update")
    assertEquals(record("state")("M")("ok")("BOOL").bool, true)
    assertEquals(
      BigDecimal(record("expiresAtEpochSeconds")("N").str).toLong,
      1900000000L
    )
    intercept[IllegalArgumentException] {
      DdbItem.withTtl(DdbTable.RunLedger, "r", "s", Obj("x" -> 1), 1900000000L)
    }
  }

  test("QuerySession expiry remains exact and rejects fractional or unsafe JSON numbers") {
    val maximum = JsonNumbers.maxExactInteger
    val payload = DdbPayloadSchema.querySession(
      run,
      "session:max",
      "event",
      "max",
      "state-update",
      Obj("ok" -> true),
      maximum
    )
    val valid = DdbItem.withTtl(DdbTable.QuerySession, "session:max", "event#max", payload, maximum)
    assertEquals(DdbWire.putItem(valid)("Item")("expires_at")("N").str, maximum.toString)
    intercept[IllegalArgumentException] {
      DdbPayloadSchema.querySession(
        run,
        "session:unsafe",
        "event",
        "unsafe",
        "state-update",
        Obj(),
        maximum + 1
      )
    }

    val fractionalPayload = ujson.read(payload.render())
    fractionalPayload("record")("expiresAtEpochSeconds") = Num(12.5)
    val fractional =
      DdbItem.withTtl(DdbTable.QuerySession, "session:max", "event#max", fractionalPayload, 13L)
    intercept[IllegalArgumentException] { DdbPayloadSchema.validate(fractional) }

    val unsafePayload = ujson.read(payload.render())
    unsafePayload("record")("expiresAtEpochSeconds") = Num(9007199254740992d)
    val unsafe =
      DdbItem.withTtl(DdbTable.QuerySession, "session:max", "event#max", unsafePayload, maximum + 1)
    intercept[IllegalArgumentException] { DdbPayloadSchema.validate(unsafe) }
  }

  test("five required Dynamo tables have explicit valid payload examples") {
    val examples = DdbPayloadExamples.validFive(run)
    assertEquals(
      examples.map(_.table).toSet,
      Set(
        DdbTable.RunLedger,
        DdbTable.EntityLinkCache,
        DdbTable.QuerySession,
        DdbTable.EvidenceBundle,
        DdbTable.ArtifactRegistry
      )
    )
    examples.foreach { item =>
      assertEquals(DdbPayloadSchema.validate(item), ())
      assert(DdbWire.putItem(item)("Item")("payload").obj.contains("M"))
    }
    val malformed = examples.find(_.table == DdbTable.ArtifactRegistry).get
    val changed = ujson.read(malformed.payload.render())
    changed("record")("fingerprint") = "not-a-sha"
    intercept[IllegalArgumentException] {
      DdbPayloadSchema.validate(DdbItem(malformed.table, malformed.pk, malformed.sk, changed))
    }
  }

  test("Dynamo references and provenance reject nested malformed values and unsafe integers") {
    val artifact = DdbPayloadExamples
      .validFive(run)
      .find(_.table == DdbTable.ArtifactRegistry)
      .get
    val validRef = NeptuneManifestJson.source(
      SourceReference("s3://source.example/artifact.json", "v1", hash, 1L)
    )
    def withReferences(ref: Value): DdbItem = {
      val payload = ujson.read(artifact.payload.render())
      payload("sourceReferences") = Arr(ref)
      payload("record")("sourceReferences") = Arr(ref)
      DdbItem(artifact.table, artifact.pk, artifact.sk, payload)
    }
    val nullVersion = ujson.read(validRef.render())
    nullVersion("versionId") = "null"
    intercept[IllegalArgumentException] { DdbWire.putItem(withReferences(nullVersion)) }
    val nestedNullVersion = ujson.read(artifact.payload.render())
    nestedNullVersion("sourceReferences") = Arr(validRef)
    nestedNullVersion("record")("sourceReferences") = Arr(nullVersion)
    intercept[IllegalArgumentException] {
      DdbWire.putItem(DdbItem(artifact.table, artifact.pk, artifact.sk, nestedNullVersion))
    }

    val fractionalBytes = ujson.read(validRef.render())
    fractionalBytes("bytes") = Num(1.5)
    intercept[IllegalArgumentException] { DdbWire.putItem(withReferences(fractionalBytes)) }

    val unsafeBytes = ujson.read(validRef.render())
    unsafeBytes("bytes") = Num(9007199254740992d)
    intercept[IllegalArgumentException] { DdbWire.putItem(withReferences(unsafeBytes)) }

    val mismatch = ujson.read(artifact.payload.render())
    mismatch("record")("sourceReferences") = Arr(validRef)
    intercept[IllegalArgumentException] {
      DdbWire.putItem(DdbItem(artifact.table, artifact.pk, artifact.sk, mismatch))
    }

    val blankRun = ujson.read(artifact.payload.render())
    blankRun("provenance")("runId") = ""
    intercept[IllegalArgumentException] {
      DdbWire.putItem(DdbItem(artifact.table, artifact.pk, artifact.sk, blankRun))
    }
    val fractionalWindow = ujson.read(artifact.payload.render())
    fractionalWindow("provenance")("windowStart") = Num(2020.5)
    intercept[IllegalArgumentException] {
      DdbWire.putItem(DdbItem(artifact.table, artifact.pk, artifact.sk, fractionalWindow))
    }
  }

  test("ArtifactRegistry vector identity binds its immutable text reference and identity keys") {
    val text = SourceReference("s3://source.example/profile.txt", "text-v1", hash, 25L)
    val textValue = NeptuneManifestJson.source(text)
    val record = Obj(
      "artifactType" -> "vector-identity",
      "fingerprint" -> hash,
      "sourceReferences" -> Arr(textValue),
      "producerRow" -> Obj(
        "vectorBucketName" -> "vector-bucket",
        "index" -> "researcher-profile-v1",
        "key" -> "profile-key",
        "modelVersion" -> "model-v1",
        "textHash" -> hash
      )
    )
    val pk = s"vector:${Hashing.sha256("vector-bucket|researcher-profile-v1|profile-key")}"
    val item = DdbItem(
      DdbTable.ArtifactRegistry,
      pk,
      "identity#vector",
      DdbPayloadSchema.payload(
        DdbTable.ArtifactRegistry,
        "vector-identity",
        run,
        record,
        Vector(text)
      )
    )
    DdbPayloadSchema.validate(item)

    val mismatch = ujson.read(item.payload.render())
    mismatch("record")("producerRow")("textHash") = "b" * 64
    intercept[IllegalArgumentException] {
      DdbPayloadSchema.validate(DdbItem(item.table, item.pk, item.sk, mismatch))
    }
    intercept[IllegalArgumentException] {
      DdbPayloadSchema.validate(DdbItem(item.table, item.pk, "identity#other-run", item.payload))
    }
  }

  test("S3 run manifest serializes maximum safe object lengths as exact numbers") {
    val length = JsonNumbers.maxExactInteger
    val manifest =
      S3ObjectManifest("curated/fixture/run.json", "v1", hash, length, run, Vector.empty)
    val unusedTransport = new S3Transport {
      def head(key: String): Option[ExistingObject] = None
      def putIfAbsent(
          key: String,
          bytes: Array[Byte],
          metadata: Map[String, String]
      ): PutObjectResult =
        throw new UnsupportedOperationException("not used by manifest serialization")
      def get(key: String, versionId: String): Array[Byte] =
        throw new UnsupportedOperationException("not used by manifest serialization")
    }
    val store = new VersionedObjectStore(unusedTransport, 1)
    val decoded = ujson.read(store.loadManifest("source.example", Vector(manifest)))
    assertEquals(decoded("objects")(0)("bytes").num, length.toDouble)
  }

  test("Neptune source lister serializes one bounded page and rejects larger scans") {
    var captured: Value = Null
    val api = new S3ListObjectsRestApi {
      def listObjectsV2(request: Value): Value = {
        captured = request
        Obj(
          "IsTruncated" -> false,
          "Contents" -> Arr(
            Obj("Key" -> s"graph/neptune-load/run_id=run-001/content=$hash/vertices.csv"),
            Obj("Key" -> s"graph/neptune-load/run_id=run-001/content=$hash/edges.csv")
          )
        )
      }
    }
    val lister = new S3PrefixListerApi(api, "source.example")
    val result = lister.listObjectUris(
      s"s3://source.example/graph/neptune-load/run_id=${run.runId}/content=$hash/",
      3
    )
    assertEquals(captured("MaxKeys").num, 3.0)
    assertEquals(result.objectUris.size, 2)
    assertEquals(result.truncated, false)
    intercept[IllegalArgumentException] {
      lister.listObjectUris("s3://source.example/graph/neptune-load/", 4)
    }
  }

  test(
    "accepted source resolution is represented with provenance or rejected for missing endpoints"
  ) {
    val accepted = Obj(
      "source_id" -> "researcher:source",
      "target_id" -> "researcher:target",
      "status" -> "accepted",
      "decision_run_id" -> "decision:1",
      "provenance_ref" -> "proof:1"
    )
    val rejected = Obj(
      "source_id" -> "researcher:missing",
      "target_id" -> "researcher:target",
      "status" -> "rejected",
      "decision_run_id" -> "decision:2",
      "provenance_ref" -> "proof:2"
    )
    val edges = Phase7ConsumerPlan.acceptedResolutionEdges(
      Vector(accepted, rejected),
      Set("researcher:source", "researcher:target"),
      run
    )
    assertEquals(edges.size, 1)
    assertEquals(edges.head.relation, GraphRelation.ResolvesTo)
    assertEquals(edges.head.provenance, Some(run))
    assertEquals(edges.head.properties("decisionRunId").str, "decision:1")
    val failure = intercept[StorageFailure](
      Phase7ConsumerPlan.acceptedResolutionEdges(Vector(accepted), Set("researcher:source"), run)
    )
    assertEquals(failure.code, "AcceptedResolutionMissingEndpoint")
  }

  test(
    "StorageCallGuard rejects request and byte quotas before effects and refuses expired deadlines"
  ) {
    val now = 1000L
    val effects = new AtomicInteger(0)
    val guard = new StorageCallGuard(1, 10, now + 10000, 1000, () => now)
    try {
      assertEquals(guard.request(_ => effects.incrementAndGet()), 1)
      intercept[IllegalArgumentException] { guard.request(_ => effects.incrementAndGet()) }
      assertEquals(effects.get(), 1)
      guard.addBytes(8)
      intercept[IllegalArgumentException] { guard.addBytes(3) }
      assertEquals(guard.byteCount, 8L)
    } finally guard.close()

    val expiredEffects = new AtomicInteger(0)
    val expired = new StorageCallGuard(1, 10, now - 1, 1000, () => now)
    try {
      intercept[IllegalArgumentException] { expired.request(_ => expiredEffects.incrementAndGet()) }
      assertEquals(expiredEffects.get(), 0)
    } finally expired.close()
  }

  test("StorageCallGuard cancels blocked calls and revokes late and subsequent effects") {
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val finished = new CountDownLatch(1)
    val effects = new AtomicInteger(0)
    val failure = new AtomicReference[Throwable](null)
    val guard = new StorageCallGuard(
      3,
      100,
      System.currentTimeMillis() + 10000,
      1000,
      () => System.currentTimeMillis()
    )
    try {
      val caller = new Thread(
        new Runnable {
          def run(): Unit = {
            try
              guard.request { permit =>
                started.countDown()
                try release.await()
                catch { case _: InterruptedException => () }
                try {
                  permit.checkActive()
                  effects.incrementAndGet()
                } finally finished.countDown()
              }
            catch { case error: Throwable => failure.set(error); () }
          }
        },
        "storage-call-guard-test-caller"
      )
      caller.setDaemon(true)
      caller.start()
      assert(started.await(1, TimeUnit.SECONDS))
      caller.join(2000L)
      assert(failure.get().isInstanceOf[StorageFailure])
      assertEquals(failure.get().asInstanceOf[StorageFailure].code, "ContractTimeout")
      release.countDown()
      assert(finished.await(1, TimeUnit.SECONDS))
      assertEquals(effects.get(), 0)
      intercept[IllegalArgumentException] { guard.request(_ => effects.incrementAndGet()) }
      assertEquals(effects.get(), 0)
    } finally {
      release.countDown()
      guard.close()
    }
  }

  test(
    "schema validation accepts lossless map objects and pair arrays, rejecting malformed pairs"
  ) {
    val mapSchema = Obj(
      "type" -> "map",
      "keyType" -> "string",
      "valueType" -> "double",
      "valueContainsNull" -> true
    )
    assert(Phase6FixtureLoader.valueMatches(Obj("a" -> 1.5, "b" -> Null), mapSchema))
    assert(Phase6FixtureLoader.valueMatches(Arr(Arr("a", 1.5), Arr("b", Null)), mapSchema))
    assert(!Phase6FixtureLoader.valueMatches(Arr(Arr("a", 1.5), Arr("a", 2.5)), mapSchema))
    assert(!Phase6FixtureLoader.valueMatches(Arr(Arr(Null, 1.5)), mapSchema))
    assert(!Phase6FixtureLoader.valueMatches(Arr(Arr("a")), mapSchema))
    assert(!Phase6FixtureLoader.valueMatches(Arr(Arr("a", "not-a-number")), mapSchema))
    val nonNullableMap = Obj.from(
      mapSchema.obj.toSeq.updated(3, "valueContainsNull" -> Bool(false))
    )
    assert(!Phase6FixtureLoader.valueMatches(Arr(Arr("a", Null)), nonNullableMap))
  }

  test("source proof binds relation artifacts plus the exact allowlisted global run manifest") {
    val relationA = InputFileDigest("relations/a.parquet", 11, "a" * 64)
    val relationB = InputFileDigest("relations/b.crc", 4, "b" * 64)
    val runManifestA = InputFileDigest("manifests/run.json", 10, "c" * 64)
    val runManifestB = InputFileDigest("manifests/run.json", 23, "d" * 64)
    val proofFilesA = Vector(relationA, relationB, runManifestA)
    val proofFilesB = Vector(relationA, relationB, runManifestB)
    def inventoryVerifier(manifest: InputFileDigest): FixtureFileVerifier =
      new FixtureFileVerifier {
        private val pinned = Set(relationA, relationB, manifest)
        override def verify(file: InputFileDigest): Unit =
          require(
            pinned.contains(file),
            s"source file differs from independent inventory: ${file.path}"
          )
      }
    val verifierA = inventoryVerifier(runManifestA)
    val verifierB = inventoryVerifier(runManifestB)
    Phase6FixtureLoader.validateSourceReceipts(
      Vector(relationA, relationB),
      proofFilesA,
      3,
      verifierA
    )
    Phase6FixtureLoader.validateSourceReceipts(
      Vector(relationA, relationB),
      proofFilesB,
      3,
      verifierB
    )
    intercept[IllegalArgumentException] {
      Phase6FixtureLoader.validateSourceReceipts(
        Vector(relationA, relationB),
        proofFilesA.dropRight(1),
        3,
        FixtureFileVerifier.unverifiedForUnitTests
      )
    }
    intercept[IllegalArgumentException] {
      Phase6FixtureLoader.validateSourceReceipts(
        Vector(relationA, relationB),
        proofFilesB,
        3,
        verifierA
      )
    }
    intercept[IllegalArgumentException] {
      Phase6FixtureLoader.validateSourceReceipts(Vector(relationA), proofFilesA, 3, verifierA)
    }
    intercept[IllegalArgumentException] {
      Phase6FixtureLoader.validateSourceReceipts(
        Vector(relationA, relationB, relationA),
        proofFilesA,
        3,
        verifierA
      )
    }
    intercept[IllegalArgumentException] {
      Phase6FixtureLoader.validateSourceReceipts(
        Vector(relationA, relationB),
        proofFilesA :+ InputFileDigest("unexpected/file", 1, "e" * 64),
        4,
        verifierA
      )
    }
  }

  test("consumer consolidates identical graph edges but rejects same-ID content conflicts") {
    val edge = GraphEdge(
      "affiliated:stable-id",
      "work:1",
      "institution:1",
      GraphRelation.AffiliatedWith,
      Map("scope" -> Str("work-source-context"), "sourceRecordId" -> Str("source:1")),
      provenance = Some(run)
    )
    assertEquals(Phase7ConsumerPlan.consolidateIdenticalEdges(Vector(edge, edge)), Vector(edge))
    val conflict = intercept[StorageFailure] {
      Phase7ConsumerPlan.consolidateIdenticalEdges(
        Vector(
          edge,
          edge.copy(properties = edge.properties.updated("sourceRecordId", Str("source:2")))
        )
      )
    }
    assertEquals(conflict.code, "GraphEdgeIdConflict")
  }

  test("all required Dynamo table payload schemas carry provenance and enforce table fields") {
    val runLedger = DdbItem(
      DdbTable.RunLedger,
      run.runId,
      "source-validation#count",
      DdbPayloadSchema.payload(
        DdbTable.RunLedger,
        "source-validation",
        run,
        Obj(
          "recordType" -> "source-validation",
          "recordId" -> "count",
          "producerRow" -> Obj("value" -> 1)
        )
      )
    )
    val link = DdbItem(
      DdbTable.EntityLinkCache,
      "source:1",
      "policy-v1#target:1",
      DdbPayloadSchema.entityLinkCache(
        run,
        "source:1",
        "target:1",
        "policy-v1",
        "accepted",
        run.runId,
        "source:decision-1",
        Obj("decision" -> "accepted")
      )
    )
    val session = DdbItem.withTtl(
      DdbTable.QuerySession,
      "session:1",
      "t1#event:1",
      DdbPayloadSchema.querySession(
        run,
        "session:1",
        "t1",
        "event:1",
        "query",
        Obj("state" -> "open"),
        2000000000L
      ),
      2000000000L
    )
    val evidence = DdbItem(
      DdbTable.EvidenceBundle,
      "bundle:1",
      "run-001#evidence:1",
      DdbPayloadSchema.payload(
        DdbTable.EvidenceBundle,
        "maximum-team-evidence",
        run,
        Obj(
          "bundleId" -> "bundle:1",
          "version" -> run.runId,
          "evidenceType" -> "maximum-team-evidence",
          "evidenceIds" -> Arr("evidence:1"),
          "supportingWorkIds" -> Arr("work:1"),
          "producerRow" -> Obj("x" -> 1)
        )
      )
    )
    val artifact = DdbItem(
      DdbTable.ArtifactRegistry,
      "artifact:1",
      "overlap#run-001",
      DdbPayloadSchema.payload(
        DdbTable.ArtifactRegistry,
        "overlap",
        run,
        Obj(
          "artifactType" -> "overlap",
          "fingerprint" -> ("a" * 64),
          "sourceReferences" -> Arr(),
          "producerRow" -> Obj("x" -> 1)
        )
      )
    )
    Vector(runLedger, link, session, evidence, artifact).foreach(item => DdbWire.putItem(item))

    val malformed = DdbItem(
      DdbTable.EntityLinkCache,
      "source:1",
      "policy-v1#target:1",
      DdbPayloadSchema.payload(
        DdbTable.EntityLinkCache,
        "entity-link-decision",
        run,
        Obj(
          "sourceId" -> "source:1",
          "policyVersion" -> "policy-v1",
          "decision" -> "accepted",
          "decisionRunId" -> run.runId,
          "provenanceRef" -> "source:decision-1",
          "producerRow" -> Obj()
        )
      )
    )
    intercept[IllegalArgumentException](DdbWire.putItem(malformed))
  }

  test("Neptune serializers preserve producer IDs and serialize explicit edge evidence") {
    val a =
      GraphVertex("researcher:producer:A", "Researcher", Map("name" -> Str("A, B")), Some(run))
    val b = GraphVertex("researcher:producer:B", "Researcher", Map.empty, Some(run))
    val work = "work:producer:1"
    val edge = GraphEdge(
      "coauthor:run1",
      a.elementId,
      b.elementId,
      GraphRelation.CoauthoredWith,
      Map(
        "jointPublicationCount" -> Num(1),
        "firstCollaborationYear" -> Num(2021),
        "lastCollaborationYear" -> Num(2021),
        "windowLabel" -> Str("2020-2024"),
        "supportingWorkPointer" -> Str("s3://source.example/evidence.jsonl"),
        "supportingEvidenceIds" -> Str("[\"evidence-1\"]")
      ),
      Vector(work),
      Some(run)
    )
    val vertexCsv = NeptuneCsv.vertices(Vector(a, b))
    val edgeCsv = NeptuneCsv.edges(Vector(edge), Set(a.elementId, b.elementId), Set(work))
    assert(vertexCsv.contains("researcher:producer:A"))
    assert(vertexCsv.contains("\"A, B\""))
    assert(edgeCsv.contains("s3://source.example/evidence.jsonl"))
    assert(edgeCsv.contains("evidence-1"))
    intercept[IllegalArgumentException](
      NeptuneCsv.edges(
        Vector(edge.copy(supportingWorkIds = Vector("missing"))),
        Set(a.elementId, b.elementId),
        Set(work)
      )
    )
  }

  test("S3 object creation is versioned, hash verified and idempotent under an explicit fake") {
    final class MemoryS3 extends S3Transport {
      private var objects = Map.empty[String, (ExistingObject, Array[Byte])]
      private def normalize(key: String): String = {
        val prefix = "s3://source.example/"
        if (key.startsWith(prefix)) key.substring(prefix.length) else key
      }
      def head(key: String): Option[ExistingObject] = objects.get(key).map(_._1)
      def putIfAbsent(
          key: String,
          bytes: Array[Byte],
          metadata: Map[String, String]
      ): PutObjectResult = {
        if (objects.contains(key)) throw StorageFailure("PreconditionFailed", "exists", false)
        val version = "v1"
        objects += key -> (
          ExistingObject(version, metadata("sha256"), metadata("contract-sha256"), bytes.length),
          bytes.clone()
        )
        PutObjectResult(version, Some(metadata("sha256")))
      }
      def get(key: String, versionId: String): Array[Byte] = {
        val (head, bytes) = objects(normalize(key))
        require(head.versionId == versionId)
        bytes.clone()
      }
    }
    val store = new VersionedObjectStore(new MemoryS3, 1024)
    val key = VersionedObjectKey(S3Prefix.SemanticContext, "summary", run.runId, "summary.txt")
    val bytes = "bounded text".getBytes("UTF-8")
    val first = store.put(key, bytes, run, Vector.empty)
    val second = store.put(key, bytes, run, Vector.empty)
    assertEquals(first.versionId, second.versionId)
    assertEquals(store.get(store.sourceReference(first, "source.example")).toVector, bytes.toVector)
    intercept[StorageFailure](store.put(key, "different".getBytes("UTF-8"), run, Vector.empty))
  }

  test("S3 suspended-bucket null versions cannot become immutable manifests or vector text refs") {
    val bytes = "text".getBytes("UTF-8")
    val key = VersionedObjectKey(S3Prefix.SemanticContext, "summary", run.runId, "null-version.txt")
    val newWrite = new S3Transport {
      def head(key: String): Option[ExistingObject] = None
      def putIfAbsent(
          key: String,
          bytes: Array[Byte],
          metadata: Map[String, String]
      ): PutObjectResult =
        PutObjectResult("null", Some(metadata("sha256")))
      def get(key: String, versionId: String): Array[Byte] = bytes
    }
    val newFailure = intercept[StorageFailure](
      new VersionedObjectStore(newWrite, 100).put(key, bytes, run, Vector.empty)
    )
    assertEquals(newFailure.code, "VersioningRequired")

    val existingNull = new S3Transport {
      def head(key: String): Option[ExistingObject] =
        Some(ExistingObject("null", Hashing.sha256(bytes), "a" * 64, bytes.length))
      def putIfAbsent(
          key: String,
          bytes: Array[Byte],
          metadata: Map[String, String]
      ): PutObjectResult =
        fail("existing object must not be overwritten")
      def get(key: String, versionId: String): Array[Byte] =
        fail("mutable null version must be rejected before reading")
    }
    val duplicateFailure = intercept[StorageFailure](
      new VersionedObjectStore(existingNull, 100).put(key, bytes, run, Vector.empty)
    )
    assertEquals(duplicateFailure.code, "VersioningRequired")

    val textRef =
      SourceReference("s3://source.example/text", "null", Hashing.sha256(bytes), bytes.length)
    intercept[IllegalArgumentException] {
      VectorMetadata(
        Some("researcher:1"),
        Some(2020),
        Some(2024),
        "phase6",
        None,
        None,
        None,
        "researcher",
        run,
        "model-v1",
        textRef
      )
    }
  }

  test("Neptune loader requires fresh verified seal, retention and lifecycle proof") {
    final class Fixture {
      val now = new java.util.concurrent.atomic.AtomicLong(1_000_000L)
      val requiredUntil = 2_000_000L
      val bucket = "source.example"
      val vertexBytes = "~id:String,~label:String\n\"researcher:1\",\"Researcher\"\n"
        .getBytes("UTF-8")
      val edgeBytes = "~id:String,~from:String,~to:String,~label:String\n".getBytes("UTF-8")
      val contentHash = Hashing.sha256(
        Hashing.sha256(vertexBytes) + ":" + Hashing.sha256(edgeBytes)
      )
      val prefix = s"s3://$bucket/graph/neptune-load/run_id=${run.runId}/content=$contentHash/"
      val vertex = SourceReference(
        prefix + "vertices.csv",
        "vertex-v1",
        Hashing.sha256(vertexBytes),
        vertexBytes.length
      )
      val edge = SourceReference(
        prefix + "edges.csv",
        "edge-v1",
        Hashing.sha256(edgeBytes),
        edgeBytes.length
      )
      val manifest = NeptuneBulkManifest(
        prefix,
        "us-east-1",
        "arn:aws:iam::123456789012:role/phase7test-loader",
        run,
        vertex,
        edge,
        Some(s"graph/neptune-load-manifests/run_id=${run.runId}/$contentHash.json")
      )
      val expectedSource = NeptuneCsvLoadArtifacts.ExpectedSource(
        prefix,
        vertex.uri.stripPrefix(s"s3://$bucket/"),
        edge.uri.stripPrefix(s"s3://$bucket/"),
        s"graph/neptune-load-manifests/run_id=${run.runId}/$contentHash.json",
        vertexBytes,
        edgeBytes
      )
      val applicationManifest = Obj(
        "schemaVersion" -> "scholarchain.neptune-application-load.v1",
        "bucket" -> bucket,
        "run" -> ContractJson.provenance(run),
        "vertexManifest" -> NeptuneManifestJson.source(vertex),
        "edgeManifest" -> NeptuneManifestJson.source(edge),
        "sourcePrefix" -> prefix,
        "applicationManifestKey" -> expectedSource.applicationManifestKey
      )
      val expectedPolicyResource =
        s"arn:aws:s3:::$bucket/graph/neptune-load/run_id=${run.runId}/content=$contentHash/*"
      val protectedPolicy: Value = Obj(
        "Version" -> "2012-10-17",
        "Statement" -> Arr(
          Obj(
            "Effect" -> "Deny",
            "Principal" -> "*",
            "Action" -> Arr("s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"),
            "Resource" -> expectedPolicyResource
          )
        )
      )
      val contents = scala.collection.mutable.Map(
        vertex.uri.stripPrefix(s"s3://$bucket/") -> (vertex, vertexBytes.clone()),
        edge.uri.stripPrefix(s"s3://$bucket/") -> (edge, edgeBytes.clone())
      )
      val events = scala.collection.mutable.ArrayBuffer.empty[String]
      val s3 = new S3Transport {
        def head(key: String): Option[ExistingObject] = {
          events += "head"
          contents.get(key).map { case (ref, bytes) =>
            ExistingObject(ref.versionId, ref.sha256, "c" * 64, bytes.length.toLong)
          }
        }
        def putIfAbsent(
            key: String,
            bytes: Array[Byte],
            metadata: Map[String, String]
        ): PutObjectResult = fail("sealed Neptune fixture is read-only")
        def get(key: String, versionId: String): Array[Byte] = {
          events += "get"
          val (ref, bytes) = contents(key)
          require(ref.versionId == versionId)
          bytes.clone()
        }
      }
      var listed = Vector(vertex.uri, edge.uri)
      var truncated = false
      val lister = new S3PrefixLister {
        def listObjectUris(prefixUri: String, maxKeys: Int): S3PrefixListing = {
          events += "list"
          require(prefixUri == prefix && maxKeys == 3)
          S3PrefixListing(listed, truncated)
        }
      }
      var policy: Value = protectedPolicy
      var rules = Vector.empty[S3LifecycleRule]
      val retentions = scala.collection.mutable.Map(
        (vertex.uri, vertex.versionId) -> S3ObjectRetention("COMPLIANCE", 3_000_000L),
        (edge.uri, edge.versionId) -> S3ObjectRetention("COMPLIANCE", 3_000_000L)
      )
      val seals = new S3LoadSealReader {
        def bucketPolicy(bucketName: String): Value = {
          events += "policy"
          require(bucketName == bucket); policy
        }
        def lifecycleRules(bucketName: String): Vector[S3LifecycleRule] = {
          events += "lifecycle"
          require(bucketName == bucket); rules
        }
        def objectRetention(
            bucketName: String,
            key: String,
            versionId: String
        ): Option[S3ObjectRetention] = {
          events += "retention"
          require(bucketName == bucket)
          val uri = s"s3://$bucket/$key"
          retentions.get(uri -> versionId)
        }
      }
      val verifier = new S3NeptuneLoadSourceVerifier(
        s3,
        lister,
        seals,
        bucket,
        NeptuneCsvLoadArtifacts.maxTotalBytes,
        () => now.get(),
        receiptLifetimeMillis = 1000L
      )
      val submitted = new AtomicInteger(0)
      val loaderTransport = new NeptuneLoadTransport {
        def submitBulkLoad(request: Value): String = {
          submitted.incrementAndGet()
          assertEquals(
            request.obj.keySet,
            Set(
              "source",
              "format",
              "region",
              "iamRoleArn",
              "mode",
              "failOnError",
              "parallelism",
              "queueRequest"
            )
          )
          "load-contract-1"
        }
        def getLoadStatus(taskId: String): String = "LOAD_COMPLETED"
      }
      val loader = new NeptuneBulkLoader(loaderTransport, verifier, () => now.get())
      def receipt: VerifiedNeptuneBulkSource = verifier.verify(manifest, requiredUntil)
    }

    def rejectedWith(f: Fixture, receipt: VerifiedNeptuneBulkSource): Unit = {
      intercept[Exception] { f.loader.load(receipt) }
      assertEquals(f.submitted.get(), 0)
    }
    def rejected(f: Fixture): Unit = {
      intercept[Exception] { f.loader.load(f.receipt) }
      assertEquals(f.submitted.get(), 0)
    }

    val positive = new Fixture
    val parsedManifest = NeptuneManifestJson.parsePrepublished(
      positive.applicationManifest,
      positive.expectedSource.applicationManifestKey,
      positive.bucket,
      run,
      "us-east-1",
      "arn:aws:iam::123456789012:role/phase7test-loader",
      positive.expectedSource
    )
    assertEquals(parsedManifest, positive.manifest)
    val tamperedManifest = ujson.read(positive.applicationManifest.render())
    tamperedManifest("vertexManifest")("sha256") = "0" * 64
    intercept[IllegalArgumentException] {
      NeptuneManifestJson.parsePrepublished(
        tamperedManifest,
        positive.expectedSource.applicationManifestKey,
        positive.bucket,
        run,
        "us-east-1",
        positive.manifest.loaderRoleArn,
        positive.expectedSource
      )
    }
    val initial = positive.receipt
    assertEquals(
      positive.events.take(4).toVector,
      Vector("policy", "lifecycle", "retention", "retention")
    )
    assertEquals(positive.events(4), "list")
    assertEquals(positive.loader.load(initial), "load-contract-1")
    assertEquals(positive.submitted.get(), 1)

    val disabledLifecycle = new Fixture
    disabledLifecycle.rules = Vector(S3LifecycleRule(Some("unrelated/"), false, true, true, true))
    assertEquals(
      disabledLifecycle.loader.load(disabledLifecycle.receipt),
      "load-contract-1"
    )
    assertEquals(disabledLifecycle.submitted.get(), 1)

    val missingPolicy = new Fixture
    missingPolicy.policy = Obj("Statement" -> Arr())
    rejected(missingPolicy)

    val conditionalPolicy = new Fixture
    val conditional = ujson.read(conditionalPolicy.protectedPolicy.render())
    conditional("Statement")(0)("Condition") = Obj()
    conditionalPolicy.policy = conditional
    rejected(conditionalPolicy)

    val wrongPrefixPolicy = new Fixture
    wrongPrefixPolicy.policy = Obj(
      "Statement" -> Arr(
        Obj(
          "Effect" -> "Deny",
          "Principal" -> "*",
          "Action" -> Arr("s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"),
          "Resource" -> s"arn:aws:s3:::${wrongPrefixPolicy.bucket}/unrelated/*"
        )
      )
    )
    rejected(wrongPrefixPolicy)

    val missingDeleteBlock = new Fixture
    missingDeleteBlock.policy("Statement")(0)("Action") = Arr("s3:PutObject", "s3:DeleteObject")
    rejected(missingDeleteBlock)

    val lifecycleEnabled = new Fixture
    lifecycleEnabled.rules = Vector(S3LifecycleRule(None, true, false, false, false))
    rejected(lifecycleEnabled)

    val governanceMode = new Fixture
    governanceMode.retentions((governanceMode.vertex.uri, governanceMode.vertex.versionId)) =
      S3ObjectRetention("GOVERNANCE", 3_000_000L)
    rejected(governanceMode)

    val tooShortRetention = new Fixture
    tooShortRetention.retentions((tooShortRetention.edge.uri, tooShortRetention.edge.versionId)) =
      S3ObjectRetention("COMPLIANCE", tooShortRetention.requiredUntil - 1)
    rejected(tooShortRetention)

    val missingRetention = new Fixture
    missingRetention.retentions.remove(
      (missingRetention.vertex.uri, missingRetention.vertex.versionId)
    )
    rejected(missingRetention)

    val changedCurrentVersion = new Fixture
    val original = changedCurrentVersion.contents(
      changedCurrentVersion.vertex.uri.stripPrefix(
        s"s3://${changedCurrentVersion.bucket}/"
      )
    )
    changedCurrentVersion.contents(
      changedCurrentVersion.vertex.uri.stripPrefix(
        s"s3://${changedCurrentVersion.bucket}/"
      )
    ) = (original._1.copy(versionId = "vertex-v2"), original._2)
    rejected(changedCurrentVersion)

    val extraObject = new Fixture
    extraObject.listed :+= extraObject.prefix + "unexpected.csv"
    rejected(extraObject)

    val truncatedListing = new Fixture
    truncatedListing.truncated = true
    rejected(truncatedListing)

    val changedBytes = new Fixture
    val edgeKey = changedBytes.edge.uri.stripPrefix(s"s3://${changedBytes.bucket}/")
    val oldEdge = changedBytes.contents(edgeKey)
    val modified = oldEdge._2.clone()
    modified(0) = (modified(0) ^ 1).toByte
    changedBytes.contents(edgeKey) = oldEdge._1 -> modified
    rejected(changedBytes)

    val expiredReceipt = new Fixture
    val expiring = expiredReceipt.receipt
    expiredReceipt.now.set(expiring.expiresAtEpochMillis)
    rejectedWith(expiredReceipt, expiring)

    val governanceDrift = new Fixture
    val beforeDrift = governanceDrift.receipt
    governanceDrift.retentions((governanceDrift.vertex.uri, governanceDrift.vertex.versionId)) =
      S3ObjectRetention("COMPLIANCE", 4_000_000L)
    rejectedWith(governanceDrift, beforeDrift)

    val mismatchedReceipt = new Fixture
    val originalReceipt = mismatchedReceipt.receipt
    val alteredManifest = originalReceipt.manifest.copy(
      loaderRoleArn = "arn:aws:iam::123456789012:role/other-loader"
    )
    val forgedStaleReceipt = new VerifiedNeptuneBulkSource(
      alteredManifest,
      originalReceipt.requiredRetainUntilEpochMillis,
      originalReceipt.verifiedAtEpochMillis,
      originalReceipt.expiresAtEpochMillis,
      originalReceipt.bindingHash,
      originalReceipt.sealFingerprint
    )
    rejectedWith(mismatchedReceipt, forgedStaleReceipt)
  }

  test(
    "vector request uses the explicit bucket, requested readback fields and bounded equality filter"
  ) {
    val text = SourceReference("s3://source.example/run/text.txt", "v2", hash, 10)
    val metadata = VectorMetadata(
      Some("researcher:1"),
      Some(2020),
      Some(2024),
      "phase6",
      None,
      None,
      None,
      "researcher",
      run,
      "model-v1",
      text
    )
    val record = VectorRecord("researcher-profile-v1", "key-1", Vector(0.1f, 0.2f), metadata)
    val request = VectorsJson.putRequest(record.index, Vector(record), "vector-bucket")
    assertEquals(request("vectorBucketName").str, "vector-bucket")
    assertEquals(request("vectors")(0)("metadata")("identityFingerprint").str, record.fingerprint)
    val filter = VectorsJson.filter(VectorFilter(researcherId = Some("researcher:1")))
    assertEquals(filter("$and")(0)("researcherId")("$eq").str, "researcher:1")
    assertEquals(AwsErrorMapping.vectors("TooManyRequestsException", "slow").retryable, true)
  }

  test("DynamoDB error body codes are bounded, namespace aware, and safe on malformed input") {
    def failure(body: String, headers: Map[String, String] = Map.empty): StorageFailure =
      intercept[StorageFailure] {
        AwsHttpEncoding.requireSuccess(
          StorageHttpResponse(400, headers, body.getBytes(StandardCharsets.UTF_8)),
          "dynamodb"
        )
      }
    val conditional =
      failure("{\"__type\":\"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException\"}")
    assertEquals(conditional.code, "ConditionalCheckFailedException")
    assertEquals(DdbFailureKind.classify(conditional.code), DdbFailureKind.ConditionalConflict)
    val throttled = failure("{\"__type\":\"com.amazonaws#ProvisionedThroughputExceededException\"}")
    assert(throttled.retryable)
    val malformed = failure("{\"__type\":\"attacker#ConditionalCheckFailedException#suffix\"}")
    assertEquals(malformed.code, "Http400")
    assert(!malformed.retryable)
    assert(!malformed.getMessage.contains("attacker"))
    val absent = failure("not-json")
    assertEquals(absent.code, "Http400")
    assert(!absent.retryable)
    assertEquals(failure("{}", Map("x-amzn-errortype" -> "UnknownSensitiveError")).code, "Http400")
  }

  test("vector metadata byte cap uses transmitted UTF-8 including fingerprint before reservation") {
    val sourceText = SourceReference("s3://source.example/profile.txt", "v-1", hash, 17L)
    val metadata = VectorMetadata(
      Some("researcher:é"),
      Some(2020),
      Some(2024),
      "phase7",
      None,
      None,
      None,
      "researcher",
      run,
      "model-v1",
      sourceText
    )
    val record = VectorRecord("researcher-profile-v1", "profile-key", Vector(0.5f), metadata)
    val transmitted = VectorsJson.putRequest(record.index, Vector(record), "vector-bucket")(
      "vectors"
    )(0)("metadata")
    val exactBytes = CanonicalJson.render(transmitted).getBytes(StandardCharsets.UTF_8).length
    val reservations = new AtomicInteger(0)
    val puts = new AtomicInteger(0)
    val registry = new VectorIdentityRegistry {
      def reserve(bucket: String, value: VectorRecord): VectorReservation = {
        assertEquals(bucket, "vector-bucket")
        reservations.incrementAndGet()
        VectorReservation.Reserved
      }
    }
    val transport = new S3VectorsTransport {
      def createVectorBucket(request: Value): Unit = ()
      def createIndex(request: Value): Unit = ()
      def getFingerprint(bucket: String, index: String, key: String): Option[String] = None
      def putVectors(request: Value): Vector[VectorRejection] = {
        puts.incrementAndGet(); Vector.empty
      }
      def queryVectors(request: Value): Vector[VectorHit] = Vector.empty
    }
    def adapter(cap: Int) = new S3VectorsAdapter(
      transport,
      registry,
      "vector-bucket",
      RequiredVectorIndexes.names.map(VectorIndexConfig(_, 1, "model-v1", "cosine")),
      NoopRetrySleeper,
      maxFilterableMetadataBytes = cap
    )
    assertEquals(adapter(exactBytes).write(Vector(record)).written, 1)
    assertEquals(reservations.get(), 1)
    assertEquals(puts.get(), 1)
    intercept[IllegalArgumentException] { adapter(exactBytes - 1).write(Vector(record)) }
    assertEquals(reservations.get(), 1)
    assertEquals(puts.get(), 1)
  }

  test("final HTTP dispatcher gates each request against fixed HTTPS authority and resource") {
    val now = System.currentTimeMillis()
    val endpoints = Map(
      "s3" -> java.net.URI.create("https://s3.us-east-1.amazonaws.com"),
      "dynamodb" -> java.net.URI.create("https://dynamodb.us-east-1.amazonaws.com"),
      "s3vectors" -> java.net.URI.create("https://s3vectors.us-east-1.amazonaws.com"),
      "neptune-db" -> java.net.URI.create("https://cluster.us-east-1.neptune.amazonaws.com:8182")
    )
    val effects = new AtomicInteger(0)
    val guard = new StorageCallGuard(1, 32, now + 5000, 1000, () => System.currentTimeMillis())
    val dispatcher = new BoundedHttpDispatcher(
      endpoints,
      Set("fixture-bucket"),
      Set("/fixture-bucket/"),
      16,
      1000,
      guard,
      new StorageHttpSigner { def sign(request: StorageHttpRequest): StorageHttpRequest = request },
      new StorageHttpExchange {
        def send(
            request: StorageHttpRequest,
            timeoutMillis: Long,
            maxResponseBodyBytes: Long
        ): StorageHttpResponse = {
          effects.incrementAndGet()
          StorageHttpResponse(200, Map.empty, Array[Byte](1))
        }
      }
    )
    val request = StorageHttpRequest(
      StorageHttpOperation.S3HeadObject,
      java.net.URI.create("https://s3.us-east-1.amazonaws.com/fixture-bucket/object"),
      "fixture-bucket",
      Map.empty,
      Array.emptyByteArray
    )
    try {
      assertEquals(dispatcher.dispatch(request).status, 200)
      intercept[IllegalArgumentException] { dispatcher.dispatch(request) }
      assertEquals(effects.get(), 1)
    } finally dispatcher.close()

    val badHostEffects = new AtomicInteger(0)
    val badHostGuard =
      new StorageCallGuard(2, 32, now + 5000, 1000, () => System.currentTimeMillis())
    val badHost = new BoundedHttpDispatcher(
      endpoints,
      Set("fixture-bucket"),
      Set("/fixture-bucket/"),
      16,
      1000,
      badHostGuard,
      new StorageHttpSigner { def sign(value: StorageHttpRequest): StorageHttpRequest = value },
      new StorageHttpExchange {
        def send(
            value: StorageHttpRequest,
            timeoutMillis: Long,
            maxResponseBodyBytes: Long
        ): StorageHttpResponse = {
          badHostEffects.incrementAndGet()
          StorageHttpResponse(200, Map.empty, Array.emptyByteArray)
        }
      }
    )
    try {
      intercept[IllegalArgumentException] {
        badHost.dispatch(
          request.copy(uri = java.net.URI.create("https://attacker.example/fixture-bucket/object"))
        )
      }
      assertEquals(badHostEffects.get(), 0)
      assertEquals(badHostGuard.requestCount, 0)
    } finally badHost.close()
  }

  test("dispatcher rejects every graph-prefix write before signing or HTTP dispatch") {
    val now = System.currentTimeMillis()
    val sends = new AtomicInteger(0)
    val endpoints = Map(
      "s3" -> java.net.URI.create("https://s3.us-east-1.amazonaws.com"),
      "dynamodb" -> java.net.URI.create("https://dynamodb.us-east-1.amazonaws.com"),
      "s3vectors" -> java.net.URI.create("https://s3vectors.us-east-1.api.aws"),
      "neptune-db" -> java.net.URI.create("https://cluster.us-east-1.neptune.amazonaws.com:8182")
    )
    val dispatcher = new BoundedHttpDispatcher(
      endpoints,
      Set("fixture-bucket"),
      Set("/fixture-bucket/"),
      128,
      1000,
      new StorageCallGuard(2, 128, now + 5000, 1000, () => System.currentTimeMillis()),
      new StorageHttpSigner {
        def sign(value: StorageHttpRequest): StorageHttpRequest =
          fail("sealed graph writes must be rejected before signing")
      },
      new StorageHttpExchange {
        def send(
            value: StorageHttpRequest,
            timeoutMillis: Long,
            maxResponseBodyBytes: Long
        ): StorageHttpResponse = {
          sends.incrementAndGet()
          StorageHttpResponse(200, Map.empty, Array.emptyByteArray)
        }
      },
      readOnlyS3KeyPrefixes = Set("/fixture-bucket/graph/")
    )
    val request = StorageHttpRequest(
      StorageHttpOperation.S3PutObject,
      java.net.URI.create(
        "https://s3.us-east-1.amazonaws.com/fixture-bucket/graph/neptune-load/run_id=run-1/vertices.csv"
      ),
      "fixture-bucket",
      Map("If-None-Match" -> "*"),
      "csv".getBytes("UTF-8")
    )
    try intercept[IllegalArgumentException] { dispatcher.dispatch(request) }
    finally dispatcher.close()
    assertEquals(sends.get(), 0)
  }

  test("final HTTP dispatcher rejects redirects and response overflows without following them") {
    val now = System.currentTimeMillis()
    val endpoints = Map(
      "s3" -> java.net.URI.create("https://s3.us-east-1.amazonaws.com"),
      "dynamodb" -> java.net.URI.create("https://dynamodb.us-east-1.amazonaws.com"),
      "s3vectors" -> java.net.URI.create("https://s3vectors.us-east-1.amazonaws.com"),
      "neptune-db" -> java.net.URI.create("https://cluster.us-east-1.neptune.amazonaws.com:8182")
    )
    val sent = new AtomicInteger(0)
    def dispatcher(response: StorageHttpResponse, responseCap: Long): BoundedHttpDispatcher = {
      val guard = new StorageCallGuard(1, 64, now + 5000, 1000, () => System.currentTimeMillis())
      new BoundedHttpDispatcher(
        endpoints,
        Set("fixture-bucket"),
        Set("/fixture-bucket/"),
        responseCap,
        1000,
        guard,
        new StorageHttpSigner { def sign(value: StorageHttpRequest): StorageHttpRequest = value },
        new StorageHttpExchange {
          def send(
              value: StorageHttpRequest,
              timeoutMillis: Long,
              maxResponseBodyBytes: Long
          ): StorageHttpResponse = {
            sent.incrementAndGet()
            response
          }
        }
      )
    }
    val request = StorageHttpRequest(
      StorageHttpOperation.S3HeadObject,
      java.net.URI.create("https://s3.us-east-1.amazonaws.com/fixture-bucket/object"),
      "fixture-bucket",
      Map.empty,
      Array.emptyByteArray
    )
    val redirect = dispatcher(
      StorageHttpResponse(307, Map("location" -> "https://elsewhere"), Array.emptyByteArray),
      16
    )
    try {
      val error = intercept[StorageFailure] { redirect.dispatch(request) }
      assertEquals(error.code, "RedirectRejected")
    } finally redirect.close()
    val oversized = dispatcher(StorageHttpResponse(200, Map.empty, Array.fill[Byte](8)(1)), 4)
    try intercept[IllegalArgumentException] { oversized.dispatch(request) }
    finally oversized.close()
    assertEquals(sent.get(), 2)
  }

  test("dispatcher timeout reports uncertain in-flight outcome and blocks later sends") {
    val now = System.currentTimeMillis()
    val endpoints = Map(
      "s3" -> java.net.URI.create("https://s3.us-east-1.amazonaws.com"),
      "dynamodb" -> java.net.URI.create("https://dynamodb.us-east-1.amazonaws.com"),
      "s3vectors" -> java.net.URI.create("https://s3vectors.us-east-1.api.aws"),
      "neptune-db" -> java.net.URI.create("https://cluster.us-east-1.neptune.amazonaws.com:8182")
    )
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val sends = new AtomicInteger(0)
    val guard = new StorageCallGuard(3, 64, now + 5000, 300, () => System.currentTimeMillis())
    val dispatcher = new BoundedHttpDispatcher(
      endpoints,
      Set("fixture-bucket"),
      Set("/fixture-bucket/"),
      16,
      300,
      guard,
      new StorageHttpSigner { def sign(value: StorageHttpRequest): StorageHttpRequest = value },
      new StorageHttpExchange {
        def send(
            value: StorageHttpRequest,
            timeoutMillis: Long,
            maxResponseBodyBytes: Long
        ): StorageHttpResponse = {
          sends.incrementAndGet()
          started.countDown()
          try release.await()
          catch { case _: InterruptedException => Thread.currentThread().interrupt() }
          throw StorageFailure("HttpOutcomeUncertain", "fake request was cancelled", true)
        }
      }
    )
    val request = StorageHttpRequest(
      StorageHttpOperation.S3HeadObject,
      java.net.URI.create("https://s3.us-east-1.amazonaws.com/fixture-bucket/object"),
      "fixture-bucket",
      Map.empty,
      Array.emptyByteArray
    )
    try {
      val failure = intercept[StorageFailure] { dispatcher.dispatch(request) }
      assert(started.await(1, TimeUnit.SECONDS))
      assertEquals(failure.code, "ContractTimeout")
      assert(failure.getMessage.contains("uncertain outcome"))
      intercept[IllegalArgumentException] { dispatcher.dispatch(request) }
      assertEquals(sends.get(), 1)
    } finally {
      release.countDown()
      dispatcher.close()
    }
  }

  test("bounded HTTP body collector cancels before copying an oversized chunk") {
    val cancelled = new AtomicInteger(0)
    val requested = new AtomicInteger(0)
    val subscriber = new LimitedHttpBodySubscriber(4)
    subscriber.onSubscribe(new java.util.concurrent.Flow.Subscription {
      def request(count: Long): Unit = requested.incrementAndGet()
      def cancel(): Unit = cancelled.incrementAndGet()
    })
    subscriber.onNext(java.util.List.of(java.nio.ByteBuffer.wrap(Array[Byte](1, 2, 3))))
    subscriber.onComplete()
    val valid = subscriber.getBody.get()
    assertEquals(valid.toVector, Vector[Byte](1, 2, 3))
    assertEquals(requested.get(), 2)

    val overflow = new LimitedHttpBodySubscriber(4)
    val overflowCancelled = new AtomicInteger(0)
    overflow.onSubscribe(new java.util.concurrent.Flow.Subscription {
      def request(count: Long): Unit = ()
      def cancel(): Unit = overflowCancelled.incrementAndGet()
    })
    overflow.onNext(java.util.List.of(java.nio.ByteBuffer.wrap(Array.fill[Byte](5)(1))))
    assert(overflow.getBody.isCompletedExceptionally)
    assertEquals(overflowCancelled.get(), 1)
  }

  test("HTTP request and response diagnostics redact signed headers, URIs and bodies") {
    val request = StorageHttpRequest(
      StorageHttpOperation.S3PutObject,
      java.net.URI.create("https://s3.example.invalid/object?signature=private"),
      "sensitive-resource",
      Map(
        "Authorization" -> "AWS4-HMAC-SHA256 Credential=private",
        "x-amz-security-token" -> "private-token"
      ),
      "private-body".getBytes("UTF-8")
    )
    val requestText = request.toString
    assert(!requestText.contains("private"))
    assert(!requestText.contains("example.invalid"))
    assert(requestText.contains("headers=<redacted>"))
    val responseText = StorageHttpResponse(
      200,
      Map("set-cookie" -> "private-cookie"),
      "private-response".getBytes("UTF-8")
    ).toString
    assert(!responseText.contains("private"))
    assert(responseText.contains("headers=<redacted>"))
  }

  test("fixed AWS protocol adapters serialize approved operations through the local fake gate") {
    val bucket = "phase7test-bucket"
    val vectorBucket = "phase7test-vectors"
    val role = "arn:aws:iam::123456789012:role/phase7test-loader"
    val neptune = java.net.URI.create("https://cluster.us-east-1.neptune.amazonaws.com:8182")
    val targets = AwsStorageTargets(
      bucket,
      vectorBucket,
      "us-east-1",
      role,
      neptune,
      RequiredVectorIndexes.names.map(name => VectorIndexConfig(name, 1, "synthetic-v1", "cosine"))
    )
    val tableNames = DdbTable.values.map(t => t.name -> s"phase7test-${t.name}").toMap
    val endpointByService = Map(
      "s3" -> java.net.URI.create("https://s3.us-east-1.amazonaws.com"),
      "dynamodb" -> java.net.URI.create("https://dynamodb.us-east-1.amazonaws.com"),
      "s3vectors" -> java.net.URI.create("https://s3vectors.us-east-1.api.aws"),
      "neptune-db" -> neptune
    )
    val permitted = tableNames.values.toSet ++ Set(bucket, vectorBucket, role, neptune.getAuthority)
    val calls = scala.collection.mutable.ArrayBuffer.empty[StorageHttpRequest]
    val now = System.currentTimeMillis()
    val guard =
      new StorageCallGuard(50, 1024 * 1024, now + 5000, 1000, () => System.currentTimeMillis())
    val dispatcher = new BoundedHttpDispatcher(
      endpointByService,
      permitted,
      Set(s"/$bucket/"),
      1024 * 1024,
      1000,
      guard,
      new StorageHttpSigner { def sign(value: StorageHttpRequest): StorageHttpRequest = value },
      new StorageHttpExchange {
        def send(
            request: StorageHttpRequest,
            timeoutMillis: Long,
            maxResponseBodyBytes: Long
        ): StorageHttpResponse = {
          calls += request.copy(body = request.body.clone())
          request.operation match {
            case StorageHttpOperation.BedrockInvokeModel =>
              throw StorageFailure(
                "UnsupportedOperation",
                "this storage contract fixture does not allow Bedrock invocation",
                false
              )
            case StorageHttpOperation.S3HeadObject | StorageHttpOperation.S3PutObject =>
              StorageHttpResponse(
                200,
                Map(
                  "x-amz-version-id" -> "v-local-1",
                  "content-length" -> "7",
                  "x-amz-meta-sha256" -> Hashing.sha256("payload"),
                  "x-amz-meta-contract-sha256" -> hash
                ),
                Array.emptyByteArray
              )
            case StorageHttpOperation.S3GetObject =>
              StorageHttpResponse(200, Map.empty, "payload".getBytes("UTF-8"))
            case StorageHttpOperation.S3ListObjectsV2 =>
              val xml =
                s"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>graph/neptune-load/run_id=run-001/content=${hash}/vertices.csv</Key></Contents></ListBucketResult>"
              StorageHttpResponse(200, Map.empty, xml.getBytes("UTF-8"))
            case StorageHttpOperation.S3GetBucketPolicy =>
              val policy = Obj(
                "Statement" -> Arr(
                  Obj(
                    "Effect" -> "Deny",
                    "Principal" -> "*",
                    "Action" -> Arr("s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"),
                    "Resource" ->
                      s"arn:aws:s3:::$bucket/graph/neptune-load/run_id=run-001/content=$hash/*"
                  )
                )
              )
              StorageHttpResponse(200, Map.empty, policy.render().getBytes("UTF-8"))
            case StorageHttpOperation.S3GetBucketLifecycle =>
              val xml = "<Error><Code>NoSuchLifecycleConfiguration</Code></Error>"
              StorageHttpResponse(404, Map.empty, xml.getBytes("UTF-8"))
            case StorageHttpOperation.S3GetObjectRetention =>
              val xml =
                "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>1970-01-01T00:50:00Z</RetainUntilDate></Retention>"
              StorageHttpResponse(200, Map.empty, xml.getBytes("UTF-8"))
            case StorageHttpOperation.DynamoPutItem =>
              StorageHttpResponse(200, Map.empty, "{}".getBytes("UTF-8"))
            case StorageHttpOperation.DynamoGetItem =>
              StorageHttpResponse(200, Map.empty, "{\"Item\":{}}".getBytes("UTF-8"))
            case StorageHttpOperation.VectorsQueryVectors |
                StorageHttpOperation.VectorsGetVectors =>
              StorageHttpResponse(200, Map.empty, "{\"vectors\":[]}".getBytes("UTF-8"))
            case StorageHttpOperation.VectorsCreateBucket |
                StorageHttpOperation.VectorsCreateIndex | StorageHttpOperation.VectorsPutVectors =>
              StorageHttpResponse(200, Map.empty, "{}".getBytes("UTF-8"))
            case StorageHttpOperation.NeptuneStartLoader =>
              StorageHttpResponse(
                200,
                Map.empty,
                "{\"payload\":{\"loadId\":\"load-1\"}}".getBytes("UTF-8")
              )
            case StorageHttpOperation.NeptuneLoaderStatus =>
              StorageHttpResponse(
                200,
                Map.empty,
                "{\"payload\":{\"overallStatus\":{\"status\":\"LOAD_COMPLETED\"}}}".getBytes(
                  "UTF-8"
                )
              )
            case StorageHttpOperation.NeptuneOpenCypherRead =>
              StorageHttpResponse(200, Map.empty, "{\"results\":[]}".getBytes("UTF-8"))
            case StorageHttpOperation.DynamoQuery | StorageHttpOperation.BedrockConverse |
                StorageHttpOperation.BedrockGetFoundationModelAvailability =>
              throw new AssertionError("unexpected operation in fixed AWS contract fixture")
            case StorageHttpOperation.SqsReceiveMessage |
                StorageHttpOperation.SqsChangeMessageVisibility |
                StorageHttpOperation.SqsDeleteMessage |
                StorageHttpOperation.SqsGetQueueAttributes =>
              throw new AssertionError("unexpected SQS operation in fixed AWS contract fixture")
            case StorageHttpOperation.StepFunctionsStartExecution |
                StorageHttpOperation.StepFunctionsDescribeExecution |
                StorageHttpOperation.StepFunctionsDescribeStateMachine =>
              throw new AssertionError(
                "unexpected Step Functions operation in fixed AWS contract fixture"
              )
          }
        }
      }
    )
    try {
      val transports = new AwsHttpClients(targets, tableNames, dispatcher).clients
      val objectBytes = "payload".getBytes("UTF-8")
      val put = transports.s3.putIfAbsent(
        "raw/synthetic-contract/run_id=run-001/fixture.json",
        objectBytes,
        Map("sha256" -> Hashing.sha256(objectBytes), "contract-sha256" -> hash)
      )
      assertEquals(put.versionId, "v-local-1")
      assertEquals(
        transports.s3.head("raw/synthetic-contract/run_id=run-001/fixture.json").map(_.versionId),
        Some("v-local-1")
      )
      assertEquals(
        transports.s3
          .get("raw/synthetic-contract/run_id=run-001/fixture.json", "v-local-1")
          .toVector,
        objectBytes.toVector
      )
      val listing = transports.prefixLister.listObjectUris(
        s"s3://$bucket/graph/neptune-load/run_id=run-001/content=$hash/",
        3
      )
      assertEquals(listing.objectUris.size, 1)
      assertEquals(
        transports.sourceSealReader.bucketPolicy(bucket)("Statement")(0)("Effect").str,
        "Deny"
      )
      assertEquals(transports.sourceSealReader.lifecycleRules(bucket), Vector.empty)
      assertEquals(
        transports.sourceSealReader
          .objectRetention(
            bucket,
            s"graph/neptune-load/run_id=run-001/content=$hash/vertices.csv",
            "v-local-1"
          )
          .map(_.mode),
        Some("COMPLIANCE")
      )

      val example = DdbPayloadExamples.validFive(run).head
      transports.dynamo.putItem(DdbWire.putItem(example))
      transports.dynamo.getItem(DdbWire.getItem(example.table, example.pk, example.sk))

      transports.vectors.createVectorBucket(Obj("vectorBucketName" -> vectorBucket))
      transports.vectors.createIndex(
        Obj(
          "vectorBucketName" -> vectorBucket,
          "indexName" -> RequiredVectorIndexes.names.head,
          "dataType" -> "float32",
          "dimension" -> 1,
          "distanceMetric" -> "cosine"
        )
      )
      val vectorBody = Obj(
        "vectorBucketName" -> vectorBucket,
        "indexName" -> RequiredVectorIndexes.names.head,
        "vectors" -> Arr(
          Obj(
            "key" -> "synthetic-key",
            "data" -> Obj("float32" -> Arr(Num(0.5))),
            "metadata" -> Obj("documentType" -> "synthetic")
          )
        )
      )
      transports.vectors.putVectors(vectorBody)
      assertEquals(
        transports.vectors
          .getFingerprint(vectorBucket, RequiredVectorIndexes.names.head, "synthetic-key"),
        None
      )
      transports.vectors.queryVectors(
        Obj(
          "vectorBucketName" -> vectorBucket,
          "indexName" -> RequiredVectorIndexes.names.head,
          "queryVector" -> Obj("float32" -> Arr(Num(0.5))),
          "topK" -> 1
        )
      )

      val loaderRequest = Obj(
        "source" -> s"s3://$bucket/graph/neptune-load/run_id=run-001/content=$hash/",
        "format" -> "csv",
        "region" -> "us-east-1",
        "iamRoleArn" -> role,
        "mode" -> "AUTO",
        "failOnError" -> true,
        "parallelism" -> "LOW",
        "queueRequest" -> true
      )
      assertEquals(transports.neptuneLoader.submitBulkLoad(loaderRequest), "load-1")
      assertEquals(transports.neptuneLoader.getLoadStatus("load-1"), "LOAD_COMPLETED")
      transports.neptuneQuery.executeReadOnlyOpenCypher(
        NeptuneQueries.collaborators,
        Obj(
          "researcherId" -> "researcher:synthetic:phase7:a",
          "windowLabel" -> "2020-2024",
          "runId" -> run.runId,
          "sourceHash" -> run.sourceHash
        )
      )
      assertEquals(calls.size, guard.requestCount)

      val ddbCall = calls.find(_.operation == StorageHttpOperation.DynamoPutItem).get
      val ddbBody = ujson.read(new String(ddbCall.body, java.nio.charset.StandardCharsets.UTF_8))
      assertEquals(ddbBody("TableName").str, tableNames(example.table.name))
      assertEquals(ddbCall.headers("X-Amz-Target"), "DynamoDB_20120810.PutItem")
      val vectorCall = calls.find(_.operation == StorageHttpOperation.VectorsPutVectors).get
      assertEquals(vectorCall.uri.getHost, s"s3vectors.us-east-1.api.aws")
      assertEquals(
        ujson
          .read(new String(vectorCall.body, java.nio.charset.StandardCharsets.UTF_8))(
            "vectorBucketName"
          )
          .str,
        vectorBucket
      )
      val queryCall = calls.find(_.operation == StorageHttpOperation.NeptuneOpenCypherRead).get
      assertEquals(queryCall.uri.getRawPath, "/opencypher")
      val queryBody =
        ujson.read(new String(queryCall.body, java.nio.charset.StandardCharsets.UTF_8))
      assertEquals(queryBody("query").str, NeptuneQueries.collaborators)
      assert(queryBody("parameters").str.contains(run.runId))
      assertEquals(
        calls.find(_.operation == StorageHttpOperation.S3GetBucketPolicy).get.uri.getRawQuery,
        "policy"
      )
      assertEquals(
        calls.find(_.operation == StorageHttpOperation.S3GetBucketLifecycle).get.uri.getRawQuery,
        "lifecycle"
      )
      assertEquals(
        calls.find(_.operation == StorageHttpOperation.S3GetObjectRetention).get.uri.getRawQuery,
        "retention&versionId=v-local-1"
      )
    } finally dispatcher.close()
  }
}
