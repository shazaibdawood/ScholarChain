package edu.uic.scholarchain.storage

import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import munit.FunSuite
import ujson.*

/** Synthetic-only full composition proof. The committed Phase 6 normalized fixture is decoded with
  * an explicitly synthetic one-file proof receipt; every AWS boundary below is an in-memory fake.
  */
final class PublishedStorageLoaderPipelineSuite extends FunSuite {
  private val bucket = "phase13-proof-fixture"
  private val prefix = "published/run-7d0441a3/"
  private val manifestBytes = "synthetic source manifest receipt\n".getBytes(StandardCharsets.UTF_8)
  private val manifestRef = SourceReference(
    s"s3://$bucket/$prefix/manifests/run.json",
    "synthetic-source-version",
    Hashing.sha256(manifestBytes),
    manifestBytes.length.toLong
  )

  private final case class Source(
      fixtureBytes: Array[Byte],
      binding: PublishedPhase6RunBinding,
      run: RunProvenance
  )

  private def committedFixture(): Value = {
    var directory = Path.of(System.getProperty("user.dir")).toAbsolutePath.normalize()
    val relative = Path.of("tests", "phase7", "fixtures", "acquired-connected-phase6.json")
    var found: Option[Path] = None
    while (found.isEmpty && directory != null) {
      val candidate = directory.resolve(relative)
      if (Files.isRegularFile(candidate)) found = Some(candidate)
      else directory = directory.getParent
    }
    val path = found.getOrElse(throw new IllegalStateException("synthetic Phase 6 fixture missing"))
    ujson.read(Files.readString(path, StandardCharsets.UTF_8))
  }

  private def provenance(value: Value): RunProvenance = {
    val run = value("run")
    RunProvenance(
      run("runId").str,
      run("sourceSnapshot").str,
      run("policyVersion").str,
      run.obj.get("windowLabel").filter(_ != Null).map(_.str),
      run.obj.get("windowStart").filter(_ != Null).map(_.num.toInt),
      run.obj.get("windowEnd").filter(_ != Null).map(_.num.toInt),
      run("sourceHash").str,
      run("identityResolutionHash").str,
      run("policyHash").str,
      run("codeHash").str,
      run("buildHash").str
    )
  }

  private def source(extraResearchers: Int = 0): Source = {
    val root = committedFixture()
    root("relations").arr.foreach(relation => relation("sourceArtifacts") = Arr())
    if (extraResearchers > 0) {
      val nodeRelation = root("relations").arr.find(_("name").str == "nodes").get
      val researcherRelation = root("relations").arr.find(_("name").str == "researchers").get
      val nodeTemplate =
        nodeRelation("rows").arr.find(_("node_type").str.equalsIgnoreCase("researcher")).get
      val researcherTemplate = researcherRelation("rows").arr
        .find(
          _("researcher_id").str == nodeTemplate("node_id").str
        )
        .get
      (0 until extraResearchers).foreach { i =>
        val id = f"synthetic-validated-researcher-$i%05d"
        val node = ujson.read(nodeTemplate.render())
        node("node_id") = Str(id)
        node("source_record_id") = Str(s"synthetic-source-$i")
        nodeRelation("rows").arr += node
        val researcher = ujson.read(researcherTemplate.render())
        researcher("researcher_id") = Str(id)
        researcherRelation("rows").arr += researcher
      }
      val nodeCount = nodeRelation("rows").arr.size
      val researcherCount = researcherRelation("rows").arr.size
      root("mappings").arr
        .filter { mapping =>
          Set("nodes", "researchers")(mapping("relation").str)
        }
        .foreach { mapping =>
          val count = if (mapping("relation").str == "nodes") nodeCount else researcherCount
          mapping("rowCount") = Num(count)
        }
      root("maxRows") = Num(root("relations").arr.map(_("rows").arr.size).sum.toDouble + 1.0)
    }
    val original = root("sourceProof")
    val proofFile = Obj(
      "path" -> "manifests/run.json",
      "bytes" -> manifestBytes.length,
      "sha256" -> manifestRef.sha256
    )
    original("files") = Arr(proofFile)
    val proof = Phase6SourceProof(
      original("evidenceRun").str,
      original("runId").str,
      original("bindingFileSha256").str,
      original("relationInventorySha256").str,
      original("artifactInventorySha256").str,
      original("storageAuditSha256").str,
      Vector(InputFileDigest("manifests/run.json", manifestBytes.length.toLong, manifestRef.sha256))
    )
    val bytes = ujson.write(root).getBytes(StandardCharsets.UTF_8)
    val run = provenance(root)
    val digest = Hashing.sha256(bytes)
    val manifest = S3ObjectManifest(
      prefix + "normalized.json",
      "synthetic-fixture-version",
      digest,
      bytes.length.toLong,
      run,
      Vector(manifestRef)
    )
    val binding = PublishedPhase6RunBinding(
      bucket,
      prefix,
      manifest,
      digest,
      run,
      proof,
      Map("manifests/run.json" -> manifestRef),
      bytes.length.toLong + 1,
      manifestBytes.length.toLong + 1
    )
    Source(bytes, binding, run)
  }

  private final class MemoryS3(source: Source, corruptFixture: Boolean = false)
      extends StartupDeadlineS3Transport {
    private final case class Stored(
        version: String,
        digest: String,
        contract: String,
        bytes: Array[Byte]
    )
    private val records = scala.collection.mutable.Map.empty[String, Stored]
    private val history = scala.collection.mutable.Map.empty[(String, String), Array[Byte]]
    private var sequence = 0
    var putCalls = 0
    var getCalls = 0

    private val inputs = Map(
      (source.binding.fixture.key, source.binding.fixture.versionId) -> source.fixtureBytes,
      (
        manifestRef.uri.stripPrefix(s"s3://$bucket/"),
        manifestRef.versionId
      ) -> manifestBytes
    )

    def head(key: String): Option[ExistingObject] =
      records
        .get(key)
        .map(value =>
          ExistingObject(value.version, value.digest, value.contract, value.bytes.length.toLong)
        )

    def putIfAbsent(
        key: String,
        bytes: Array[Byte],
        metadata: Map[String, String]
    ): PutObjectResult = {
      putCalls += 1
      require(
        key.startsWith("graph/neptune-load/") || key.startsWith("graph/neptune-load-manifests/")
      )
      require(!records.contains(key), "fake conditional S3 PutObject collided")
      sequence += 1
      val version = s"synthetic-output-version-$sequence"
      val digest = Hashing.sha256(bytes)
      val contract = metadata("contract-sha256")
      require(metadata("sha256") == digest)
      records.update(key, Stored(version, digest, contract, bytes.clone()))
      history.update(key -> version, bytes.clone())
      PutObjectResult(version, Some(digest))
    }

    def get(key: String, versionId: String): Array[Byte] = {
      getCalls += 1
      history.get(key -> versionId).orElse(inputs.get(key -> versionId)) match {
        case Some(bytes) if corruptFixture && key == source.binding.fixture.key =>
          bytes ++ Array(0.toByte)
        case Some(bytes) => bytes.clone()
        case None        => throw new IllegalArgumentException("fake S3 exact version is absent")
      }
    }

    def getUntil(key: String, versionId: String, deadlineEpochMillis: Long): Array[Byte] = {
      require(deadlineEpochMillis > System.currentTimeMillis())
      get(key, versionId)
    }

    def keys: Vector[String] = records.keys.toVector
    def version(key: String): Option[String] = records.get(key).map(_.version)
  }

  private final class MemoryDynamo(
      uncertainFirstPut: Boolean = false,
      rejectReadback: Boolean = false,
      seed: Vector[DdbItem] = Vector.empty
  ) extends DynamoTransport {
    private val items = scala.collection.mutable.Map.empty[(String, String, String), Value]
    var putCalls = 0
    var getCalls = 0
    private var injectedUncertainty = false

    private def stored(item: DdbItem): Value = Obj(
      item.table.partitionKey -> Str(item.pk),
      item.table.sortKey -> Str(item.sk),
      "content_hash" -> Str(item.contentHash),
      "payload" -> item.payload,
      "expires_at" -> item.ttlExpiresAt.map(v => Num(v.toDouble)).getOrElse(Null)
    )
    seed.foreach(item => items.update((item.table.name, item.pk, item.sk), stored(item)))

    private def decode(value: Value): Value = {
      require(value.isInstanceOf[Obj] && value.obj.size == 1)
      value.obj.head match {
        case ("S", x: Str)        => x
        case ("N", x: Str)        => Num(BigDecimal(x.str).toDouble)
        case ("BOOL", x: Bool)    => x
        case ("NULL", Bool(true)) => Null
        case ("M", fields: Obj)   =>
          Obj.from(fields.obj.toVector.map { case (k, v) => k -> decode(v) })
        case ("L", values: Arr) => Arr.from(values.value.map(decode))
        case _ => throw new IllegalArgumentException("unsupported test Dynamo attribute")
      }
    }

    def putItem(request: Value): Unit = {
      putCalls += 1
      if (uncertainFirstPut && !injectedUncertainty) {
        injectedUncertainty = true
        throw StorageFailure(
          "HttpOutcomeUncertain",
          "synthetic uncertain write",
          true,
          outcomeUncertain = true
        )
      }
      val table = DdbTable.values.find(_.name == request("TableName").str).get
      val raw = request("Item")
      val pk = decode(raw(table.partitionKey)).str
      val sk = decode(raw(table.sortKey)).str
      val payload = decode(raw("payload"))
      val hash = decode(raw("content_hash")).str
      val ttl = table.ttl.flatMap(name => raw.obj.get(name).map(decode)).map(_.num.toLong)
      val item = DdbItem(table, pk, sk, payload, hash, ttl)
      DdbPayloadSchema.validate(item)
      val key = (table.name, pk, sk)
      if (items.contains(key))
        throw StorageFailure("ConditionalCheckFailedException", "synthetic duplicate", false)
      items.update(key, stored(item))
    }

    def getItem(request: Value): Option[Value] = {
      getCalls += 1
      val table = DdbTable.values.find(_.name == request("TableName").str).get
      val pk = decode(request("Key")(table.partitionKey)).str
      val sk = decode(request("Key")(table.sortKey)).str
      items.get((table.name, pk, sk)).map { value =>
        if (rejectReadback) Obj.from(value.obj.toVector.map {
          case ("content_hash", _) => "content_hash" -> Str("0" * 64)
          case (name, content)     => name -> content
        })
        else value
      }
    }
  }

  private final class MemorySeal(s3: MemoryS3, expiresAt: Long) extends S3LoadSealReader {
    def bucketPolicy(bucketName: String): Value = {
      val prefixes =
        s3.keys.filter(_.endsWith("/vertices.csv")).map(_.stripSuffix("vertices.csv")).distinct
      Obj(
        "Statement" -> Arr.from(prefixes.map { keyPrefix =>
          Obj(
            "Effect" -> "Deny",
            "Principal" -> "*",
            "Action" -> Arr("s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"),
            "Resource" -> s"arn:aws:s3:::$bucketName/${keyPrefix}*"
          )
        })
      )
    }
    def lifecycleRules(bucketName: String): Vector[S3LifecycleRule] = Vector.empty
    def objectRetention(
        bucketName: String,
        key: String,
        versionId: String
    ): Option[S3ObjectRetention] =
      s3.version(key).filter(_ == versionId).map(_ => S3ObjectRetention("COMPLIANCE", expiresAt))
  }

  private final class MemoryLister(s3: MemoryS3) extends S3PrefixLister {
    var calls = 0
    def listObjectUris(prefixUri: String, maxKeys: Int): S3PrefixListing = {
      calls += 1
      val bucketPrefix = s"s3://$bucket/"
      val keyPrefix = prefixUri.stripPrefix(bucketPrefix)
      val matching = s3.keys.filter(_.startsWith(keyPrefix)).map(key => bucketPrefix + key)
      S3PrefixListing(matching, truncated = false)
    }
  }

  private final class MemoryNeptune(
      statuses: Vector[String],
      uncertainSubmit: Boolean = false,
      uncertainSubmitNumber: Int = 1
  ) extends NeptuneLoadTransport {
    var submitCalls = 0
    var statusCalls = 0
    def submitBulkLoad(manifest: Value): String = {
      submitCalls += 1
      require(manifest("format") == Str("csv") && manifest("failOnError") == Bool(true))
      if (uncertainSubmit && submitCalls == uncertainSubmitNumber)
        throw StorageFailure(
          "HttpOutcomeUncertain",
          "synthetic Neptune submit outcome is uncertain",
          true,
          outcomeUncertain = true
        )
      "synthetic-load-id"
    }
    def getLoadStatus(taskId: String): String = {
      statusCalls += 1
      statuses.lift(statusCalls - 1).getOrElse(statuses.last)
    }
  }

  private final class MemoryGraphQuery(expectedRun: RunProvenance, ids: Vector[String])
      extends NeptuneQueryTransport {
    var calls = 0
    def executeReadOnlyOpenCypher(query: String, parameters: Value): Value = {
      calls += 1
      assertEquals(query, NeptuneQueries.researchers)
      assertEquals(parameters("runId"), Str(expectedRun.runId))
      assertEquals(parameters("sourceHash"), Str(expectedRun.sourceHash))
      Arr.from(ids.map(id => Obj("researcherId" -> Str(id))))
    }
  }

  private final case class Setup(
      source: Source,
      request: PublishedStorageLoaderRequest,
      validated: ValidatedPhase6Run,
      prepared: PreparedStorageLoad,
      guard: StorageCallGuard,
      now: () => Long
  )

  private def setup(extraResearchers: Int = 0): Setup = {
    val p = source(extraResearchers)
    val s3 = new MemoryS3(p)
    val validated = PublishedPhase6RunLoader.load(p.binding, s3)
    val prepared = Phase7ConsumerPlan.prepareUnrendered(validated)
    val now = () => System.currentTimeMillis()
    val deadline = now() + 60 * 60 * 1000L
    val itemCount = math.max(1, prepared.dynamoItems.size)
    val bounds = PublishedStorageLoaderBounds(
      256L * 1024 * 1024,
      4000,
      itemCount,
      math.min(NeptuneCsv.maxVertices, math.max(1, prepared.neptuneVertices.size)),
      math.min(NeptuneCsv.maxEdges, math.max(1, prepared.neptuneEdges.size)),
      10,
      100000,
      100000,
      5,
      101,
      deadline,
      5000,
      deadline + NeptuneCsvLoadArtifacts.retentionSafetyMarginMillis
    )
    val tables =
      prepared.dynamoItems.map(_.table.name).distinct.map(name => name -> s"synthetic-$name").toMap
    val request = PublishedStorageLoaderRequest(
      "publish",
      "123456789012",
      "arn:aws:iam::123456789012:role/synthetic-task-role",
      "us-east-2",
      bucket,
      p.binding,
      tables,
      tables.map { case (canonical, physical) =>
        canonical -> s"arn:aws:dynamodb:us-east-2:123456789012:table/$physical"
      },
      URI.create("https://synthetic.cluster-1.us-east-2.neptune.amazonaws.com:8182"),
      "arn:aws:iam::123456789012:role/synthetic-loader-role",
      bounds,
      None
    )
    val guard = new StorageCallGuard(
      bounds.maxRequests,
      bounds.maxTotalBytes,
      bounds.deadlineEpochMillis,
      bounds.timeoutMillis,
      now
    )
    Setup(p, request, validated, prepared, guard, now)
  }

  private def expandedGraph(s: Setup, extraCount: Int): PreparedStorageLoad = {
    val template = s.prepared.neptuneVertices.find(_.label == "Researcher").get
    val extras = Vector.tabulate(extraCount) { i =>
      template.copy(producerNodeId = f"synthetic-extra-researcher-$i%05d")
    }
    val extraEdges = extras
      .sliding(2)
      .zipWithIndex
      .collect {
        case (pair, index) if pair.size == 2 =>
          GraphEdge(
            s"synthetic-batch-edge-$index",
            pair.head.elementId,
            pair.last.elementId,
            GraphRelation.Authored
          )
      }
      .toVector
    val isolated = template.copy(producerNodeId = "synthetic-isolated-researcher")
    s.prepared.copy(
      neptuneVertices = s.prepared.neptuneVertices ++ extras :+ isolated,
      neptuneEdges = s.prepared.neptuneEdges ++ extraEdges,
      neptuneVertexCsv = "",
      neptuneEdgeCsv = ""
    )
  }

  private def expandedRequest(s: Setup): PublishedStorageLoaderRequest = {
    val bounds = s.request.bounds.copy(
      maxVertices = NeptuneCsv.maxVertices,
      maxEdges = NeptuneCsv.maxEdges,
      maxBatches = 32,
      maxTotalVertices = 20000,
      maxTotalEdges = 50000
    )
    s.request.copy(bounds = bounds)
  }

  private def invoke(
      s: Setup,
      sourceS3: MemoryS3,
      ddb: MemoryDynamo,
      lister: MemoryLister,
      seal: MemorySeal,
      neptune: MemoryNeptune,
      query: MemoryGraphQuery,
      request: PublishedStorageLoaderRequest = null,
      sleep: Long => Unit = _ => (),
      clockOverride: () => Long = null
  ): PublishedStorageLoaderReceipt = {
    val supplied = Option(request).getOrElse(s.request)
    val clock = Option(clockOverride).getOrElse(s.now)
    val publication = PublishedStorageLoader.runFromPublishedRequest(
      supplied.copy(mode = "publish", publishedArtifacts = None),
      sourceS3,
      ddb,
      lister,
      seal,
      neptune,
      query,
      s.guard,
      clock,
      sleep
    )
    PublishedStorageLoader.runFromPublishedRequest(
      supplied.copy(
        mode = "execute",
        publishedArtifacts = Some(publication.batchReceipts.map { batch =>
          PublishedStorageArtifactBinding(
            batch.vertexArtifact,
            batch.edgeArtifact,
            batch.applicationManifestArtifact
          )
        })
      ),
      sourceS3,
      ddb,
      lister,
      seal,
      neptune,
      query,
      s.guard,
      clock,
      sleep
    )
  }

  test("publishes canonical rows, hydrates DDB with readback, and bounds Neptune status/readback") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_QUEUED", "LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val researchers = s.prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val seal = new MemorySeal(s3, s.request.bounds.requiredRetainUntilEpochMillis)

    val receipt = invoke(s, s3, ddb, lister, seal, neptune, query)

    assertEquals(receipt.runId, s.source.run.runId)
    assertEquals(receipt.dynamoItems, s.prepared.dynamoItems.size)
    assertEquals(receipt.dynamoInserted, s.prepared.dynamoItems.size)
    assertEquals(receipt.dynamoAlreadyPresent, 0)
    assertEquals(receipt.vertices, s.prepared.neptuneVertices.size)
    assertEquals(receipt.edges, s.prepared.neptuneEdges.size)
    assertEquals(receipt.loadStatus, "LOAD_COMPLETED")
    assertEquals(receipt.graphReadbackResearchers, researchers.size)
    assertEquals(ddb.putCalls, s.prepared.dynamoItems.size)
    assertEquals(ddb.getCalls, s.prepared.dynamoItems.size)
    assertEquals(neptune.submitCalls, 1)
    assertEquals(neptune.statusCalls, 2)
    assertEquals(query.calls, 1)
    assert(lister.calls > 0)
    assert(receipt.batchReceipts.forall(_.vertexCsvSha256.matches("[0-9a-f]{64}")))
    assert(receipt.batchReceipts.forall(_.edgeCsvSha256.matches("[0-9a-f]{64}")))
  }

  test("separates unsealed publish from exact-version sealed loading") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val researchers = s.prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val publishReceipt = PublishedStorageLoader.runFromPublishedRequest(
      s.request,
      s3,
      ddb,
      lister,
      new MemorySeal(s3, 0L),
      neptune,
      query,
      s.guard,
      s.now
    )
    assertEquals(publishReceipt.loadStatus, "PUBLISHED_UNSEALED")
    assertEquals(ddb.putCalls, 0)
    assertEquals(neptune.submitCalls, 0)
    val writesAfterPublish = s3.putCalls
    assertEquals(writesAfterPublish, publishReceipt.batchReceipts.size * 3)

    val loadRequest = s.request.copy(
      mode = "execute",
      publishedArtifacts = Some(publishReceipt.batchReceipts.map { batch =>
        PublishedStorageArtifactBinding(
          batch.vertexArtifact,
          batch.edgeArtifact,
          batch.applicationManifestArtifact
        )
      })
    )
    val absentSeal = new MemorySeal(s3, s.request.bounds.deadlineEpochMillis - 1)
    intercept[StorageFailure](
      PublishedStorageLoader.runFromPublishedRequest(
        loadRequest,
        s3,
        ddb,
        lister,
        absentSeal,
        neptune,
        query,
        s.guard,
        s.now
      )
    )
    assertEquals(ddb.putCalls, 0)
    assertEquals(neptune.submitCalls, 0)
    assertEquals(s3.putCalls, writesAfterPublish)

    val loaded = PublishedStorageLoader.runFromPublishedRequest(
      loadRequest,
      s3,
      ddb,
      lister,
      new MemorySeal(s3, loadRequest.bounds.requiredRetainUntilEpochMillis),
      neptune,
      query,
      s.guard,
      s.now
    )
    assertEquals(loaded.loadStatus, "LOAD_COMPLETED")
    assertEquals(s3.putCalls, writesAfterPublish)
    assertEquals(ddb.putCalls, s.prepared.dynamoItems.size)
    assertEquals(neptune.submitCalls, 1)
  }

  test("rejects a load receipt with mismatched exact object version before hydration") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val query = new MemoryGraphQuery(s.source.run, Vector.empty)
    val publication = PublishedStorageLoader.runFromPublishedRequest(
      s.request,
      s3,
      ddb,
      lister,
      new MemorySeal(s3, 0L),
      neptune,
      query,
      s.guard,
      s.now
    )
    val first = publication.batchReceipts.head
    val wrong = first.vertexArtifact.copy(versionId = "different-version")
    val loadRequest = s.request.copy(
      mode = "execute",
      publishedArtifacts = Some(publication.batchReceipts.zipWithIndex.map { case (batch, index) =>
        if (index == 0)
          PublishedStorageArtifactBinding(
            wrong,
            batch.edgeArtifact,
            batch.applicationManifestArtifact
          )
        else
          PublishedStorageArtifactBinding(
            batch.vertexArtifact,
            batch.edgeArtifact,
            batch.applicationManifestArtifact
          )
      })
    )
    intercept[IllegalArgumentException](
      PublishedStorageLoader.runFromPublishedRequest(
        loadRequest,
        s3,
        ddb,
        lister,
        new MemorySeal(s3, loadRequest.bounds.requiredRetainUntilEpochMillis),
        neptune,
        query,
        s.guard,
        s.now
      )
    )
    assertEquals(s3.putCalls, publication.batchReceipts.size * 3)
    assertEquals(ddb.putCalls, 0)
    assertEquals(neptune.submitCalls, 0)
  }

  test("partitions a graph above ten thousand vertices with lossless edge closure and isolates") {
    val s = setup()
    val expanded = expandedGraph(s, 10005)
    val batches = NeptuneStorageBatchPlanner.partition(
      expanded,
      bucket,
      NeptuneStorageBatchPlanner.Limits(NeptuneCsv.maxVertices, NeptuneCsv.maxEdges, 32)
    )
    assert(batches.size > 1)
    assert(batches.forall(_.neptuneVertices.size <= NeptuneCsv.maxVertices))
    assert(batches.forall(_.neptuneEdges.size <= NeptuneCsv.maxEdges))
    assertEquals(batches.map(_.neptuneEdges.size).sum, expanded.neptuneEdges.size)
    assertEquals(
      batches.flatMap(_.neptuneEdges.map(_.id)).distinct.size,
      expanded.neptuneEdges.size
    )
    val allVertices = expanded.neptuneVertices.map(_.elementId).toSet
    assertEquals(batches.flatMap(_.neptuneVertices.map(_.elementId)).toSet, allVertices)
    assert(batches.exists(_.neptuneVertices.exists(_.elementId == "synthetic-isolated-researcher")))
    val repeated =
      batches.flatMap(_.neptuneVertices).groupBy(_.elementId).values.find(_.size > 1).get
    assert(repeated.distinct.size == 1)
    batches.foreach(batch => NeptuneCsvLoadArtifacts.renderExpected(batch, bucket))
  }

  test("splits isolated vertex-only batches under the canonical CSV byte ceiling") {
    val s = setup()
    val template = s.prepared.neptuneVertices.find(_.label == "Researcher").get
    val isolated = Vector.tabulate(9000) { i =>
      template.copy(
        producerNodeId = f"synthetic-large-isolate-$i%05d",
        properties = template.properties + ("batchPayload" -> Str("x" * 2000))
      )
    }
    val prepared = s.prepared.copy(
      neptuneVertices = isolated,
      neptuneEdges = Vector.empty,
      neptuneVertexCsv = "",
      neptuneEdgeCsv = ""
    )
    val batches = NeptuneStorageBatchPlanner.partition(
      prepared,
      bucket,
      NeptuneStorageBatchPlanner.Limits(NeptuneCsv.maxVertices, NeptuneCsv.maxEdges, 8)
    )
    assert(batches.size > 1)
    assertEquals(
      batches.flatMap(_.neptuneVertices.map(_.elementId)).toSet,
      isolated.map(_.elementId).toSet
    )
    batches.foreach { batch =>
      val expected = NeptuneCsvLoadArtifacts.renderExpected(batch, bucket)
      assert(expected.vertexBytes.length <= NeptuneCsv.maxCsvBytes)
      assert(expected.edgeBytes.length <= NeptuneCsv.maxCsvBytes)
    }
  }

  test("refuses an edge closure above the canonical vertex cap before publishing or hydration") {
    val s = setup()
    val template = s.prepared.neptuneVertices.find(_.label == "Researcher").get
    val supporting = Vector.tabulate(NeptuneCsv.maxVertices + 1)(i => s"closure-work-$i")
    val closureVertices = supporting.map(id => template.copy(producerNodeId = id))
    val edge = GraphEdge(
      "synthetic-unbatchable-edge",
      template.elementId,
      template.elementId,
      GraphRelation.Authored,
      supportingWorkIds = supporting
    )
    val oversized = s.prepared.copy(
      neptuneVertices = s.prepared.neptuneVertices ++ closureVertices,
      neptuneEdges = s.prepared.neptuneEdges :+ edge
    )
    val request = expandedRequest(s)
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val query = new MemoryGraphQuery(s.source.run, Vector.empty)
    intercept[IllegalArgumentException](
      PublishedStorageLoader.runValidated(
        request,
        s.validated,
        s3,
        ddb,
        lister,
        new MemorySeal(s3, request.bounds.requiredRetainUntilEpochMillis),
        neptune,
        query,
        s.guard,
        s.now,
        preparedOverride = Some(oversized)
      )
    )
    assertEquals(s3.putCalls, 0)
    assertEquals(ddb.putCalls, 0)
    assertEquals(neptune.submitCalls, 0)
  }

  test("publishes, seals, and loads every canonical graph batch exactly once") {
    val s = setup(extraResearchers = 10005)
    val prepared = s.prepared
    assert(prepared.neptuneVertices.size > NeptuneCsv.maxVertices)
    intercept[IllegalArgumentException](Phase7ConsumerPlan.prepare(s.validated))
    val request = expandedRequest(s)
    val expectedBatches = NeptuneStorageBatchPlanner.partition(
      prepared,
      bucket,
      NeptuneStorageBatchPlanner.Limits(
        request.bounds.maxVertices,
        request.bounds.maxEdges,
        request.bounds.maxBatches
      )
    )
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val researchers =
      prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId).take(50)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val unsealed = new MemorySeal(s3, 0L)
    val publication = PublishedStorageLoader.runFromPublishedRequest(
      request,
      s3,
      ddb,
      lister,
      unsealed,
      neptune,
      query,
      s.guard,
      s.now
    )
    assertEquals(publication.loadStatus, "PUBLISHED_UNSEALED")
    assert(publication.batchReceipts.size > 1)
    assertEquals(ddb.putCalls, 0)
    assertEquals(neptune.submitCalls, 0)
    val writes = s3.putCalls
    assertEquals(writes, publication.batchReceipts.size * 3)
    val loadRequest = request.copy(
      mode = "execute",
      publishedArtifacts = Some(
        publication.batchReceipts.map(b =>
          PublishedStorageArtifactBinding(
            b.vertexArtifact,
            b.edgeArtifact,
            b.applicationManifestArtifact
          )
        )
      )
    )
    val loaded = PublishedStorageLoader.runFromPublishedRequest(
      loadRequest,
      s3,
      ddb,
      lister,
      new MemorySeal(s3, request.bounds.requiredRetainUntilEpochMillis),
      neptune,
      query,
      s.guard,
      s.now
    )
    assertEquals(s3.putCalls, writes)
    assertEquals(loaded.batchReceipts.size, publication.batchReceipts.size)
    assertEquals(loaded.batchReceipts.size, expectedBatches.size)
    assert(loaded.batchReceipts.map(_.vertices).sum >= prepared.neptuneVertices.size)
    assertEquals(loaded.batchReceipts.map(_.edges).sum, prepared.neptuneEdges.size)
    assertEquals(neptune.submitCalls, publication.batchReceipts.size)
    assertEquals(neptune.statusCalls, publication.batchReceipts.size)
    assertEquals(loaded.batchReceipts.map(_.loadStatus).distinct, Vector("LOAD_COMPLETED"))
    assertEquals(query.calls, publication.batchReceipts.size)
  }

  test(
    "stops after an uncertain later batch submit without retrying or submitting the next batch"
  ) {
    val s = setup()
    val prepared = expandedGraph(s, 10005)
    val request = expandedRequest(s)
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val lister = new MemoryLister(s3)
    val query = new MemoryGraphQuery(s.source.run, Vector("synthetic-extra-researcher-00000"))
    val publication = PublishedStorageLoader.runValidated(
      request,
      s.validated,
      s3,
      ddb,
      lister,
      new MemorySeal(s3, 0L),
      new MemoryNeptune(Vector("LOAD_COMPLETED")),
      query,
      s.guard,
      s.now,
      preparedOverride = Some(prepared)
    )
    assert(publication.batchReceipts.size > 2)
    val writes = s3.putCalls
    val uncertain =
      new MemoryNeptune(Vector("LOAD_COMPLETED"), uncertainSubmit = true, uncertainSubmitNumber = 2)
    val loadRequest = request.copy(
      mode = "execute",
      publishedArtifacts = Some(
        publication.batchReceipts.map(b =>
          PublishedStorageArtifactBinding(
            b.vertexArtifact,
            b.edgeArtifact,
            b.applicationManifestArtifact
          )
        )
      )
    )
    val failure = intercept[StorageFailure](
      PublishedStorageLoader.runValidated(
        loadRequest,
        s.validated,
        s3,
        ddb,
        lister,
        new MemorySeal(s3, request.bounds.requiredRetainUntilEpochMillis),
        uncertain,
        query,
        s.guard,
        s.now,
        preparedOverride = Some(prepared)
      )
    )
    assert(failure.outcomeUncertain)
    assertEquals(uncertain.submitCalls, 2)
    assertEquals(uncertain.statusCalls, 1)
    assertEquals(query.calls, 1)
    assertEquals(s3.putCalls, writes)
    assertEquals(ddb.putCalls, s.prepared.dynamoItems.size)
  }

  test("rejects a bad published fixture proof before S3, DynamoDB, or Neptune writes") {
    val s = setup()
    val badS3 = new MemoryS3(s.source, corruptFixture = true)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(badS3)
    val query = new MemoryGraphQuery(s.source.run, Vector.empty)
    val seal = new MemorySeal(badS3, s.request.bounds.requiredRetainUntilEpochMillis)

    intercept[IllegalArgumentException](invoke(s, badS3, ddb, lister, seal, neptune, query))

    assertEquals(badS3.putCalls, 0)
    assertEquals(ddb.putCalls, 0)
    assertEquals(neptune.submitCalls, 0)
    assertEquals(query.calls, 0)
  }

  test("rejects an oversized canonical graph before publishing or hydrating") {
    val s = setup()
    val tooSmall = s.request.bounds.copy(maxTotalVertices = s.prepared.neptuneVertices.size - 1)
    val request = s.request.copy(bounds = tooSmall)
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val query = new MemoryGraphQuery(s.source.run, Vector.empty)
    val seal = new MemorySeal(s3, request.bounds.requiredRetainUntilEpochMillis)

    intercept[IllegalArgumentException](invoke(s, s3, ddb, lister, seal, neptune, query, request))

    assertEquals(s3.putCalls, 0)
    assertEquals(ddb.putCalls, 0)
    assertEquals(neptune.submitCalls, 0)
  }

  test("fails exact Dynamo readback before Neptune submission") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo(rejectReadback = true)
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val query = new MemoryGraphQuery(s.source.run, Vector.empty)
    val seal = new MemorySeal(s3, s.request.bounds.requiredRetainUntilEpochMillis)

    intercept[IllegalArgumentException](invoke(s, s3, ddb, lister, seal, neptune, query))

    assertEquals(ddb.putCalls, 1)
    assertEquals(ddb.getCalls, 1)
    assertEquals(neptune.submitCalls, 0)
  }

  test("classifies exact preexisting Dynamo rows as idempotently present") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo(seed = s.prepared.dynamoItems)
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val researchers = s.prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val seal = new MemorySeal(s3, s.request.bounds.requiredRetainUntilEpochMillis)

    val receipt = invoke(s, s3, ddb, lister, seal, neptune, query)

    assertEquals(receipt.dynamoInserted, 0)
    assertEquals(receipt.dynamoAlreadyPresent, s.prepared.dynamoItems.size)
    assertEquals(ddb.putCalls, s.prepared.dynamoItems.size)
    assertEquals(ddb.getCalls, s.prepared.dynamoItems.size * 2)
    assertEquals(neptune.submitCalls, 1)
  }

  test("does not retry or continue after an uncertain Dynamo mutation") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo(uncertainFirstPut = true)
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"))
    val lister = new MemoryLister(s3)
    val query = new MemoryGraphQuery(s.source.run, Vector.empty)
    val seal = new MemorySeal(s3, s.request.bounds.requiredRetainUntilEpochMillis)

    val failure = intercept[StorageFailure](invoke(s, s3, ddb, lister, seal, neptune, query))

    assert(failure.outcomeUncertain)
    assertEquals(ddb.putCalls, 1)
    assertEquals(neptune.submitCalls, 0)
    assertEquals(query.calls, 0)
  }

  test("does not resubmit a graph load when terminal loader status fails") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_FAILED"))
    val lister = new MemoryLister(s3)
    val researchers = s.prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val seal = new MemorySeal(s3, s.request.bounds.requiredRetainUntilEpochMillis)

    intercept[IllegalArgumentException](invoke(s, s3, ddb, lister, seal, neptune, query))

    assertEquals(neptune.submitCalls, 1)
    assertEquals(neptune.statusCalls, 1)
    assertEquals(query.calls, 0)
  }

  test("does not retry an uncertain Neptune loader submission") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_COMPLETED"), uncertainSubmit = true)
    val lister = new MemoryLister(s3)
    val researchers = s.prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val seal = new MemorySeal(s3, s.request.bounds.requiredRetainUntilEpochMillis)

    val failure = intercept[StorageFailure](invoke(s, s3, ddb, lister, seal, neptune, query))

    assert(failure.outcomeUncertain)
    assertEquals(neptune.submitCalls, 1)
    assertEquals(neptune.statusCalls, 0)
    assertEquals(query.calls, 0)
  }

  test("stops status reads at the configured bound and does not resubmit") {
    val s = setup()
    val bounded = s.request.bounds.copy(maxStatusReads = 2)
    val request = s.request.copy(bounds = bounded)
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_IN_PROGRESS"))
    val lister = new MemoryLister(s3)
    val researchers = s.prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val seal = new MemorySeal(s3, bounded.requiredRetainUntilEpochMillis)

    val failure =
      intercept[StorageFailure](invoke(s, s3, ddb, lister, seal, neptune, query, request))

    assertEquals(failure.code, "NeptuneStatusBoundExceeded")
    assertEquals(neptune.submitCalls, 1)
    assertEquals(neptune.statusCalls, bounded.maxStatusReads)
    assertEquals(query.calls, 0)
  }

  test("stops loader polling when the overall deadline elapses") {
    val s = setup()
    val s3 = new MemoryS3(s.source)
    val ddb = new MemoryDynamo()
    val neptune = new MemoryNeptune(Vector("LOAD_IN_PROGRESS"))
    val lister = new MemoryLister(s3)
    val researchers = s.prepared.neptuneVertices.filter(_.label == "Researcher").map(_.elementId)
    val query = new MemoryGraphQuery(s.source.run, researchers)
    val seal = new MemorySeal(s3, s.request.bounds.requiredRetainUntilEpochMillis)
    var simulatedNow = System.currentTimeMillis()
    val simulatedClock = () => simulatedNow
    val advanceToDeadline: Long => Unit = _ => simulatedNow = s.request.bounds.deadlineEpochMillis

    val failure = intercept[StorageFailure](
      invoke(
        s,
        s3,
        ddb,
        lister,
        seal,
        neptune,
        query,
        sleep = advanceToDeadline,
        clockOverride = simulatedClock
      )
    )

    assertEquals(failure.code, "NeptuneStatusBoundExceeded")
    assertEquals(neptune.submitCalls, 1)
    assertEquals(neptune.statusCalls, 1)
    assertEquals(query.calls, 0)
  }
}
