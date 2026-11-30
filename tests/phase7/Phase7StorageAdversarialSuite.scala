package edu.uic.scholarchain.storage

import munit.FunSuite
import ujson.*

import scala.collection.mutable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** Cross-module adversarial tests for injected storage boundaries. No live service clients are used. */
class Phase7StorageAdversarialSuite extends FunSuite {
  private val digest = "a" * 64
  private val run = RunProvenance(
    "run-fixture-7", "synthetic-phase6-handcheck-v1", "phase6-fixture-v1",
    Some("inclusive2020-2023"), Some(2020), Some(2023), digest, "b" * 64, "c" * 64, "d" * 64, "e" * 64
  )
  private val workA = "work:scholarchain:phase6:" + "1" * 64
  private val workB = "work:scholarchain:phase6:" + "2" * 64
  private val researcherA = "researcher:scholarchain:phase6:" + "3" * 64
  private val researcherB = "researcher:scholarchain:phase6:" + "4" * 64

  private def validEvidenceItem(producerRow: Obj): DdbItem = {
    val payload = DdbPayloadSchema.payload(
      DdbTable.EvidenceBundle,
      "maximum-team-evidence",
      run,
      Obj(
        "bundleId" -> "bundle-1",
        "version" -> run.runId,
        "evidenceType" -> "maximum-team-evidence",
        "evidenceIds" -> Arr("evidence:1"),
        "supportingWorkIds" -> Arr(workA),
        "producerRow" -> producerRow
      )
    )
    DdbItem(DdbTable.EvidenceBundle, "bundle-1", s"${run.runId}#evidence:1", payload)
  }

  private def validLedgerItem(): DdbItem = {
    val payload = DdbPayloadSchema.payload(
      DdbTable.RunLedger,
      "source-validation",
      run,
      Obj(
        "recordType" -> "source-validation",
        "recordId" -> "fixture-count",
        "producerRow" -> Obj("metric" -> "fixture-count", "value" -> 3)
      )
    )
    DdbItem(DdbTable.RunLedger, run.runId, "source-validation#fixture-count", payload)
  }

  private final class MemoryS3 extends S3Transport {
    val values = mutable.Map.empty[(String, String), Array[Byte]]
    val metadata = mutable.Map.empty[String, Map[String, String]]
    var writes = 0
    var corruptedRead = false
    var emptyVersion = false
    var badReturnedHash = false
    private def objectKey(key: String): String =
      if (key.startsWith("s3://")) key.substring(key.indexOf('/', 5) + 1) else key
    override def head(key: String): Option[ExistingObject] =
      values.collectFirst { case ((`key`, version), bytes) =>
        ExistingObject(version, Hashing.sha256(bytes), metadata(key)("contract-sha256"), bytes.length.toLong)
      }
    override def putIfAbsent(key: String, bytes: Array[Byte], userMetadata: Map[String, String]): PutObjectResult = {
      if (head(key).nonEmpty) return PutObjectResult("ALREADY_PRESENT", None)
      writes += 1
      val version = s"v$writes"
      values.update((key, version), bytes.clone())
      metadata.update(key, userMetadata)
      PutObjectResult(if (emptyVersion) "" else version, Some(if (badReturnedHash) "f" * 64 else Hashing.sha256(bytes)))
    }
    override def get(key: String, versionId: String): Array[Byte] = {
      val value = values((objectKey(key), versionId)).clone()
      if (corruptedRead && value.nonEmpty) value(0) = (value(0) ^ 0xff).toByte
      value
    }
  }

  private final class RacingS3 extends S3Transport {
    private val initialHeads = new CountDownLatch(2)
    private var stored: Option[(String, Array[Byte], Map[String, String])] = None
    val writes = new AtomicInteger(0)
    override def head(key: String): Option[ExistingObject] = {
      initialHeads.countDown()
      initialHeads.await(5, TimeUnit.SECONDS)
      synchronized {
        stored.map { case (version, bytes, metadata) =>
          ExistingObject(version, Hashing.sha256(bytes), metadata("contract-sha256"), bytes.length.toLong)
        }
      }
    }
    override def putIfAbsent(key: String, bytes: Array[Byte], metadata: Map[String, String]): PutObjectResult = synchronized {
      stored match {
        case Some(_) => PutObjectResult("ALREADY_PRESENT", None)
        case None =>
          writes.incrementAndGet()
          stored = Some(("race-v1", bytes.clone(), metadata))
          PutObjectResult("race-v1", Some(Hashing.sha256(bytes)))
      }
    }
    override def get(key: String, versionId: String): Array[Byte] = synchronized {
      stored.filter(_._1 == versionId).get._2.clone()
    }
  }

  private final class MemoryDdb extends DynamoTransport {
    val stored = mutable.Map.empty[(String, String, String), Value]
    var writeFailure: Option[StorageFailure] = None
    var forcedRead: Option[Value] = None
    var lastPutRequest: Value = Null
    var lastGetRequest: Value = Null

    private def decodeAttribute(value: Value): Value = {
      val fields = value.obj
      fields.get("S").map(v => Str(v.str))
        .orElse(fields.get("N").map(v => Num(v.str.toDouble)))
        .orElse(fields.get("BOOL").map(v => Bool(v.bool)))
        .orElse(fields.get("NULL").map(_ => Null))
        .orElse(fields.get("L").map(v => Arr.from(v.arr.map(decodeAttribute))))
        .orElse(fields.get("M").map(v => Obj.from(v.obj.toVector.map { case (key, nested) => key -> decodeAttribute(nested) })))
        .getOrElse(throw new IllegalArgumentException("unknown DynamoDB attribute value"))
    }

    override def putItem(request: Value): Unit = {
      lastPutRequest = request
      writeFailure.foreach(error => throw error)
      val table = request("TableName").str
      val item = request("Item")
      val partition = request("ExpressionAttributeNames")("#pk").str
      val sort = request("ExpressionAttributeNames")("#sk").str
      val key = (table, item(partition)("S").str, item(sort)("S").str)
      if (stored.contains(key)) throw StorageFailure("ConditionalCheckFailedException", "exists", false)
      stored.update(key, Obj.from(item.obj.toVector.map { case (name, attribute) =>
        name -> decodeAttribute(attribute)
      }))
    }
    override def getItem(request: Value): Option[Value] = {
      lastGetRequest = request
      forcedRead.orElse {
        val table = request("TableName").str
        val key = request("Key")
        val partition = key.obj.head._1
        val sort = key.obj.last._1
        stored.get((table, key(partition)("S").str, key(sort)("S").str))
      }
    }
  }

  test("S3 keys reject traversal and absolute segments") {
    intercept[IllegalArgumentException](VersionedObjectKey(S3Prefix.Graph, "metrics", "run-1", "../escape"))
    intercept[IllegalArgumentException](VersionedObjectKey(S3Prefix.Graph, "metrics", "run-1", "/root"))
    assertEquals(VersionedObjectKey(S3Prefix.Graph, "metrics", "run-1", "window=2020/data.parquet").value,
      "graph/metrics/run_id=run-1/window=2020/data.parquet")
  }

  test("S3 persists content hash and run identity metadata, then verifies the pinned version") {
    val transport = new MemoryS3
    val store = new VersionedObjectStore(transport, maxObjectBytes = 1024)
    val bytes = "bounded graph payload".getBytes("UTF-8")
    val key = VersionedObjectKey(S3Prefix.Graph, "edges", run.runId, "part-000.parquet")
    val result = store.put(key, bytes, run, Vector.empty)
    assertEquals(result.sha256, Hashing.sha256(bytes))
    assertEquals(result.versionId, "v1")
    assertEquals(transport.metadata(key.value)("run-id"), run.runId)
    assertEquals(transport.metadata(key.value)("source-snapshot"), run.sourceSnapshot)
    assertEquals(transport.metadata(key.value)("policy-version"), run.policyVersion)
    assert(transport.metadata(key.value)("contract-sha256").matches("[0-9a-f]{64}"))
    val reference = store.sourceReference(result, "scholarchain-fixture-bucket")
    assert(reference.uri.startsWith("s3://scholarchain-fixture-bucket/"))
    assertEquals(store.get(reference).toVector, bytes.toVector)
    assertEquals(store.put(key, bytes, run, Vector.empty).versionId, result.versionId)
    assertEquals(transport.writes, 1)
    assertEquals(intercept[StorageFailure](store.put(key, "changed".getBytes("UTF-8"), run, Vector.empty)).code, "IdempotencyConflict")
  }

  test("S3 rejects provenance reuse, integrity mismatch, absent VersionId, bad transport digest, and oversized input") {
    val transport = new MemoryS3
    val store = new VersionedObjectStore(transport, maxObjectBytes = 1024)
    val key = VersionedObjectKey(S3Prefix.Graph, "nodes", run.runId, "nodes.json")
    val bytes = "node".getBytes("UTF-8")
    store.put(key, bytes, run, Vector.empty)
    assertEquals(intercept[StorageFailure](store.put(key, bytes, run.copy(sourceHash = "f" * 64), Vector.empty)).code, "IdempotencyConflict")
    transport.corruptedRead = true
    assertEquals(intercept[StorageFailure](store.put(key, bytes, run, Vector.empty)).code, "IntegrityMismatch")

    val missingVersionTransport = new MemoryS3
    missingVersionTransport.emptyVersion = true
    assertEquals(intercept[StorageFailure](new VersionedObjectStore(missingVersionTransport, 1024).put(key, bytes, run, Vector.empty)).code, "VersioningRequired")
    val badHashTransport = new MemoryS3
    badHashTransport.badReturnedHash = true
    assertEquals(intercept[StorageFailure](new VersionedObjectStore(badHashTransport, 1024).put(key, bytes, run, Vector.empty)).code, "IntegrityMismatch")
    assertEquals(intercept[StorageFailure](new VersionedObjectStore(transport, 2).put(key, bytes, run, Vector.empty)).code, "ObjectTooLarge")
  }

  test("S3 conditional creation resolves concurrent identical puts and rejects concurrent provenance reuse") {
    def race(transport: RacingS3, secondRun: RunProvenance): Vector[Either[Throwable, S3ObjectManifest]] = {
      val store = new VersionedObjectStore(transport, 1024)
      val key = VersionedObjectKey(S3Prefix.Graph, "nodes", run.runId, "race.json")
      val bytes = "same body".getBytes("UTF-8")
      val result = new Array[Either[Throwable, S3ObjectManifest]](2)
      val runs = Vector(run, secondRun)
      val threads = Vector.tabulate(2) { index =>
        new Thread(() => {
          try result(index) = Right(store.put(key, bytes, runs(index), Vector.empty))
          catch { case error: Throwable => result(index) = Left(error) }
        })
      }
      threads.foreach(_.start())
      threads.foreach(_.join(5000))
      assert(threads.forall(thread => !thread.isAlive), "concurrent S3 writes did not finish")
      result.toVector
    }

    val identicalTransport = new RacingS3
    val identical = race(identicalTransport, run)
    assertEquals(identicalTransport.writes.get(), 1)
    assert(identical.forall(_.isRight))
    assertEquals(identical.map(_.toOption.get.versionId).distinct, Vector("race-v1"))

    val conflictingTransport = new RacingS3
    val conflicting = race(conflictingTransport, run.copy(policyHash = "f" * 64))
    assertEquals(conflictingTransport.writes.get(), 1)
    assertEquals(conflicting.count(_.isRight), 1)
    assertEquals(conflicting.collect { case Left(error: StorageFailure) => error.code }, Vector("IdempotencyConflict"))
  }

  test("DynamoDB conditional retry distinguishes same bytes from a forged matching hash") {
    val transport = new MemoryDdb
    val store = new ConditionalDynamoStore(transport)
    val producerRow = Obj("claim" -> "supported", "count" -> 2, "active" -> true,
      "nested" -> Obj("ok" -> true), "tags" -> Arr("one", "two"))
    val item = validEvidenceItem(producerRow)
    assertEquals(store.put(item), ConditionalWriteResult.Inserted)
    val put = transport.lastPutRequest
    assertEquals(put("TableName").str, "EvidenceBundle")
    assertEquals(put("ConditionExpression").str, "attribute_not_exists(#pk) AND attribute_not_exists(#sk)")
    assertEquals(put("ReturnValues").str, "NONE")
    assertEquals(put("ExpressionAttributeNames")("#pk").str, "bundle_id")
    assertEquals(put("ExpressionAttributeNames")("#sk").str, "version#evidence_id")
    assertEquals(put("Item")("bundle_id")("S").str, "bundle-1")
    assertEquals(put("Item")("content_hash")("S").str, item.contentHash)
    assertEquals(put("Item")("payload")("M")("record")("M")("producerRow")("M")("claim")("S").str, "supported")
    assertEquals(put("Item")("payload")("M")("record")("M")("producerRow")("M")("count")("N").str, "2.0")
    assertEquals(put("Item")("payload")("M")("record")("M")("producerRow")("M")("active")("BOOL").bool, true)
    assertEquals(put("Item")("payload")("M")("record")("M")("producerRow")("M")("nested")("M")("ok")("BOOL").bool, true)
    assertEquals(put("Item")("payload")("M")("record")("M")("producerRow")("M")("tags")("L")(1)("S").str, "two")
    assertEquals(store.put(item), ConditionalWriteResult.AlreadyPresentSame)
    assertEquals(transport.lastGetRequest("ConsistentRead").bool, true)
    assertEquals(transport.lastGetRequest("Key")("bundle_id")("S").str, "bundle-1")

    transport.forcedRead = Some(Obj(
      "bundle_id" -> item.pk,
      "version#evidence_id" -> item.sk,
      "content_hash" -> item.contentHash,
      "payload" -> Obj("claim" -> "changed")
    ))
    assertEquals(store.put(item), ConditionalWriteResult.Conflict)
  }

  test("DynamoDB five-table examples preserve envelope, keys and disposable TTL semantics") {
    val items = DdbPayloadExamples.validFive(run)
    assertEquals(items.map(_.table).toSet, Set(
      DdbTable.RunLedger, DdbTable.EntityLinkCache, DdbTable.QuerySession,
      DdbTable.EvidenceBundle, DdbTable.ArtifactRegistry))
    items.foreach { item =>
      DdbPayloadSchema.validate(item)
      val request = DdbWire.putItem(item)
      assertEquals(request("TableName").str, item.table.name)
      assertEquals(request("Item")(item.table.partitionKey)("S").str, item.pk)
      assertEquals(request("Item")(item.table.sortKey)("S").str, item.sk)
      assertEquals(request("Item")("payload")("M")("schemaVersion")("S").str, DdbPayloadSchema.currentVersion)
      assertEquals(request("Item")("payload")("M")("table")("S").str, item.table.name)
      assertEquals(request("Item")("payload")("M")("provenance")("M")("runId")("S").str, run.runId)
      assertEquals(item.table == DdbTable.QuerySession, item.ttlExpiresAt.nonEmpty)
    }
    val session = items.find(_.table == DdbTable.QuerySession).get
    assertEquals(session.ttlExpiresAt, Some(2000000000L))
    assertEquals(DdbWire.putItem(session)("Item")("expires_at")("N").str, "2000000000")
  }

  test("DynamoDB table schemas reject wrong source references and wrong TTL ownership") {
    val artifact = DdbPayloadExamples.validFive(run).find(_.table == DdbTable.ArtifactRegistry).get
    val invalidReference = Obj(
      "uri" -> "s3://scholarchain-fixture/source.jsonl",
      "versionId" -> "null",
      "sha256" -> digest,
      "bytes" -> 1
    )
    val record = Obj.from(artifact.payload("record").obj.toSeq.map { case (key, value) =>
      key -> (if (key == "sourceReferences") Arr(invalidReference) else value)
    })
    val invalidPayload = Obj.from(artifact.payload.obj.toSeq.map { case (key, value) =>
      key -> (if (key == "record") record else value)
    })
    val invalidItem = DdbItem(artifact.table, artifact.pk, artifact.sk, invalidPayload)
    intercept[IllegalArgumentException](DdbWire.putItem(invalidItem))

    val ledger = DdbPayloadExamples.validFive(run).find(_.table == DdbTable.RunLedger).get
    intercept[IllegalArgumentException](DdbItem.withTtl(
      DdbTable.EntityLinkCache, "source", "policy#target", DdbPayloadExamples.validFive(run)
        .find(_.table == DdbTable.EntityLinkCache).get.payload, 2000000000L))
    assertEquals(ledger.ttlExpiresAt, None)
  }

  test("DynamoDB rejects missing schema fields, provenance, wrong table, version and invalid TTL") {
    val requiredFieldByTable = Map(
      DdbTable.RunLedger -> "producerRow",
      DdbTable.EntityLinkCache -> "decision",
      DdbTable.QuerySession -> "state",
      DdbTable.EvidenceBundle -> "evidenceIds",
      DdbTable.ArtifactRegistry -> "fingerprint"
    )
    def itemWithPayload(item: DdbItem, payload: Value): DdbItem =
      itemWithPayloadAndTtl(item, payload, item.ttlExpiresAt)
    def itemWithPayloadAndTtl(item: DdbItem, payload: Value, ttl: Option[Long]): DdbItem =
      DdbItem(item.table, item.pk, item.sk, payload,
        DdbItem.fingerprint(item.table, item.pk, item.sk, payload, ttl), ttl)
    val items = DdbPayloadExamples.validFive(run)
    items.foreach { item =>
      val field = requiredFieldByTable(item.table)
      val record = Obj.from(item.payload("record").obj.toSeq.filterNot(_._1 == field))
      val missingField = Obj.from(item.payload.obj.toSeq.map { case (key, value) =>
        key -> (if (key == "record") record else value)
      })
      intercept[IllegalArgumentException](DdbWire.putItem(itemWithPayload(item, missingField)))

      val missingProvenance = Obj.from(item.payload.obj.toSeq.filterNot(_._1 == "provenance"))
      intercept[IllegalArgumentException](DdbWire.putItem(itemWithPayload(item, missingProvenance)))

      val wrongTable = Obj.from(item.payload.obj.toSeq.map { case (key, value) =>
        key -> (if (key == "table") Str(DdbTable.values.find(_ != item.table).get.name) else value)
      })
      intercept[IllegalArgumentException](DdbWire.putItem(itemWithPayload(item, wrongTable)))

      val wrongVersion = Obj.from(item.payload.obj.toSeq.map { case (key, value) =>
        key -> (if (key == "schemaVersion") Str("scholarchain.ddb-payload.v0") else value)
      })
      intercept[IllegalArgumentException](DdbWire.putItem(itemWithPayload(item, wrongVersion)))
    }

    val session = items.find(_.table == DdbTable.QuerySession).get
    val missingTtl = itemWithPayloadAndTtl(session, session.payload, None)
    intercept[IllegalArgumentException](DdbWire.putItem(missingTtl))
    val ledger = items.find(_.table == DdbTable.RunLedger).get
    intercept[IllegalArgumentException](DdbItem.withTtl(
      ledger.table, ledger.pk, ledger.sk, ledger.payload, 2000000000L))
  }

  test("DynamoDB rejects mutable payload alias changes after the fingerprint is computed") {
    val transport = new MemoryDdb
    val store = new ConditionalDynamoStore(transport)
    val payload = validEvidenceItem(Obj("claim" -> "original")).payload
    val item = DdbItem(DdbTable.EvidenceBundle, "bundle-1", s"${run.runId}#evidence:1", payload)
    payload("record")("producerRow")("claim") = Str("mutated-after-fingerprint")
    intercept[IllegalArgumentException](store.put(item))
    assertEquals(transport.stored.size, 0)
  }

  test("DynamoDB preserves transient and permanent failures and marks a conditional read race retryable") {
    val transport = new MemoryDdb
    val store = new ConditionalDynamoStore(transport)
    val item = validLedgerItem()
    transport.writeFailure = Some(StorageFailure("ThrottlingException", "slow down", true))
    val transient = intercept[StorageFailure](store.put(item))
    assertEquals(transient.code, "ThrottlingException")
    assert(transient.retryable)
    transport.writeFailure = Some(StorageFailure("ValidationException", "invalid", false))
    val rejected = intercept[StorageFailure](store.put(item))
    assertEquals(rejected.code, "ValidationException")
    assert(!rejected.retryable)
    transport.writeFailure = Some(StorageFailure("ConditionalCheckFailedException", "raced", false))
    transport.forcedRead = None
    assertEquals(intercept[StorageFailure](store.put(item)).code, "ConditionReadRace")
    assertEquals(transport.lastGetRequest("ConsistentRead").bool, true)
  }

  test("Neptune CSV preserves producer IDs, escapes fields, includes edge evidence and full provenance") {
    val vertex = GraphVertex(researcherA, "Researcher", Map("label" -> Str("Lee, \"Kai\"\nLab")))
    val second = GraphVertex(researcherB, "Researcher", Map("label" -> Str("Second")))
    val work = GraphVertex(workA, "Work", Map("title" -> Str("A \"quoted\" paper")))
    val work2 = GraphVertex(workB, "Work", Map("title" -> Str("Second paper")))
    val vertices = Vector(vertex, second, work, work2)
    val vertexCsv = NeptuneCsv.vertices(vertices)
    assert(vertexCsv.contains("~id"))
    assert(vertexCsv.contains(researcherA))
    assert(vertexCsv.contains("Lee, \"\"Kai\""))
    val edge = GraphEdge(
      "edge-fixture-1", researcherA, researcherB, GraphRelation.CoauthoredWith,
      Map("jointPublicationCount" -> Num(2), "firstCollaborationYear" -> Num(2020),
        "lastCollaborationYear" -> Num(2021), "windowLabel" -> Str("inclusive2020-2023"),
        "supportingWorkPointer" -> Str("evidence:fixture")),
      Vector(workA, workB), Some(run)
    )
    val csv = NeptuneCsv.edges(Vector(edge), vertices.map(_.elementId).toSet, Set(workA, workB))
    for (value <- Vector(run.runId, run.sourceSnapshot, run.policyVersion, run.sourceHash,
      run.identityResolutionHash, run.policyHash, run.codeHash, run.buildHash, workA, workB)) assert(csv.contains(value))
    assert(csv.contains("supportingWorkIds"))
    assert(csv.contains("windowLabel"))
    intercept[IllegalArgumentException](NeptuneCsv.edges(Vector(edge.copy(id = "bad", supportingWorkIds = Vector("work:missing"))), vertices.map(_.elementId).toSet, Set(workA, workB)))
    intercept[IllegalArgumentException](NeptuneCsv.edges(Vector(edge, edge), vertices.map(_.elementId).toSet, Set(workA, workB)))
    intercept[IllegalArgumentException](NeptuneCsv.edges(Vector(edge.copy(properties = edge.properties.updated("jointPublicationCount", Num(3)))), vertices.map(_.elementId).toSet, Set(workA, workB)))
  }

  test("Neptune read surface accepts only typed parameters on exact read-only templates") {
    var calls = 0
    var calledTemplate = ""
    var calledParams: Value = Null
    val transport = new NeptuneQueryTransport {
      override def executeReadOnlyOpenCypher(template: String, parameters: Value): Value = {
        calls += 1; calledTemplate = template; calledParams = parameters; Obj("ok" -> true)
      }
    }
    val store = new NeptuneReadStore(transport, "runtime-reader")
    val params = Obj("researcherId" -> researcherA, "windowLabel" -> "inclusive2020-2023",
      "runId" -> run.runId, "sourceHash" -> run.sourceHash)
    assertEquals(store.query(NeptuneQueries.collaborators, params), Obj("ok" -> true))
    assertEquals(calls, 1)
    assertEquals(calledTemplate, NeptuneQueries.collaborators)
    assertEquals(calledParams, params)
    assert(NeptuneQueries.collaborators.contains("id(a) = $researcherId"))
    assert(NeptuneQueries.path.contains("id(a) = $sourceId"))
    assert(NeptuneQueries.path.contains("id(b) = $targetId"))
    assert(NeptuneQueries.path.contains("*1..4"))
    assert(NeptuneQueries.path.contains("all(r IN rs WHERE r.windowLabel = $windowLabel"))
    assert(NeptuneQueries.path.contains("r.runId = $runId AND r.sourceHash = $sourceHash"))
    assert(NeptuneQueries.collaborators.contains("r.runId = $runId AND r.sourceHash = $sourceHash"))
    val pathParams = Obj("sourceId" -> researcherA, "targetId" -> researcherB,
      "windowLabel" -> "inclusive2020-2023", "runId" -> run.runId, "sourceHash" -> run.sourceHash)
    store.query(NeptuneQueries.path, pathParams)
    assertEquals(calls, 2)
    assertEquals(calledParams, pathParams)
    intercept[IllegalArgumentException](store.query(NeptuneQueries.collaborators + "; MATCH (n) DETACH DELETE n", params))
    intercept[IllegalArgumentException](store.query(NeptuneQueries.path, Str("not-an-object")))
    intercept[IllegalArgumentException](store.query(NeptuneQueries.path, Obj("sourceId" -> researcherA, "targetId" -> researcherB)))
    assertEquals(calls, 2)
  }
}
