package edu.uic.scholarchain.storage

import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import ujson.*

/** Closed, explicitly supplied request for a future private task invocation. This request contains
  * no credentials. It binds a published Phase 6 fixture and every proof object to exact S3
  * versions, the caller role/account, target tables/cluster, and hard execution ceilings.
  */
final case class PublishedStorageLoaderBounds(
    maxTotalBytes: Long,
    maxRequests: Int,
    maxDdbItems: Int,
    maxVertices: Int,
    maxEdges: Int,
    maxBatches: Int,
    maxTotalVertices: Int,
    maxTotalEdges: Int,
    maxStatusReads: Int,
    maxGraphReadbackRows: Int,
    deadlineEpochMillis: Long,
    timeoutMillis: Long,
    requiredRetainUntilEpochMillis: Long
) {
  require(maxTotalBytes > 0 && maxTotalBytes <= 2L * 1024 * 1024 * 1024)
  require(maxRequests > 0 && maxRequests <= 1000000)
  require(maxDdbItems > 0)
  require(maxVertices > 0 && maxVertices <= NeptuneCsv.maxVertices)
  require(maxEdges > 0 && maxEdges <= NeptuneCsv.maxEdges)
  require(maxBatches > 0 && maxBatches <= 256)
  require(maxTotalVertices > 0 && maxTotalVertices <= 1000000)
  require(maxTotalEdges > 0 && maxTotalEdges <= 2000000)
  require(maxStatusReads > 0 && maxStatusReads <= 4096)
  require(maxGraphReadbackRows > 0 && maxGraphReadbackRows <= 101)
  require(
    maxRequests >= maxDdbItems * 3L + maxStatusReads + maxBatches * 12L + 540L,
    "request budget must cover conditional writes/readbacks, all batch seal checks, source proof, and loader statuses"
  )
  require(timeoutMillis > 0 && timeoutMillis <= 5 * 60 * 1000L)
  require(deadlineEpochMillis > 0 && requiredRetainUntilEpochMillis >= deadlineEpochMillis)
}

final case class PublishedStorageArtifactBinding(
    vertices: SourceReference,
    edges: SourceReference,
    applicationManifest: SourceReference
)

final case class PublishedStorageLoaderRequest(
    mode: String,
    accountId: String,
    callerRoleArn: String,
    region: String,
    bucketName: String,
    publishedRun: PublishedPhase6RunBinding,
    physicalTables: Map[String, String],
    physicalTableArns: Map[String, String],
    neptuneEndpoint: URI,
    loaderRoleArn: String,
    bounds: PublishedStorageLoaderBounds,
    publishedArtifacts: Option[Vector[PublishedStorageArtifactBinding]]
) {
  require(Set("publish", "execute")(mode), "request mode must be publish or execute")
  require(
    (mode == "execute") == publishedArtifacts.exists(_.nonEmpty),
    "execute mode requires the complete batch receipt from publish mode"
  )
  require(accountId.matches("[0-9]{12}"))
  require(callerRoleArn.matches(s"arn:aws:iam::$accountId:role/[A-Za-z0-9+=,.@_/-]{1,512}"))
  require(region == "us-east-2", "published storage loader is fixed to the Ohio region")
  require(bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
  require(publishedRun.bucket == bucketName)
  require(publishedRun.expectedRun.runId.matches("[A-Za-z0-9][A-Za-z0-9._-]{2,127}"))
  publishedArtifacts.foreach { artifactBatches =>
    require(
      artifactBatches.size <= bounds.maxBatches,
      "published receipt exceeds the batch count bound"
    )
    artifactBatches.foreach { artifacts =>
      val base =
        s"s3://$bucketName/graph/neptune-load/run_id=${publishedRun.expectedRun.runId}/content="
      val digest = "[0-9a-f]{64}"
      require(
        artifacts.vertices.uri
          .matches(java.util.regex.Pattern.quote(base) + digest + "/vertices\\.csv") &&
          artifacts.edges.uri == artifacts.vertices.uri.stripSuffix("vertices.csv") + "edges.csv" &&
          artifacts.vertices.versionId.nonEmpty && artifacts.edges.versionId.nonEmpty &&
          artifacts.vertices.sha256.matches(digest) && artifacts.edges.sha256.matches(digest) &&
          artifacts.vertices.bytes > 0 && artifacts.edges.bytes > 0,
        "published CSV bindings must identify exact immutable content-addressed versions"
      )
      val appKey =
        s"s3://$bucketName/graph/neptune-load-manifests/run_id=${publishedRun.expectedRun.runId}/"
      require(
        artifacts.applicationManifest.uri.startsWith(appKey) &&
          artifacts.applicationManifest.uri.drop(appKey.length).matches(digest + "\\.json") &&
          artifacts.applicationManifest.versionId.nonEmpty &&
          artifacts.applicationManifest.sha256
            .matches(digest) && artifacts.applicationManifest.bytes > 0,
        "published application manifest binding is malformed"
      )
    }
  }
  require(
    physicalTables.nonEmpty && physicalTables.keySet.subsetOf(DdbTable.values.map(_.name).toSet) &&
      physicalTables.values.forall(_.matches("[A-Za-z0-9_.-]{3,255}")) &&
      physicalTables.values.toSet.size == physicalTables.size,
    "approved DynamoDB table names must be a nonempty unique subset of the six canonical tables"
  )
  require(
    physicalTableArns.keySet == physicalTables.keySet && physicalTableArns.forall {
      case (canonical, arn) =>
        arn == s"arn:aws:dynamodb:$region:$accountId:table/${physicalTables(canonical)}"
    },
    "each approved canonical DynamoDB table must bind its exact regional physical table ARN"
  )
  require(loaderRoleArn.matches(s"arn:aws:iam::$accountId:role/[A-Za-z0-9+=,.@_/-]{1,512}"))
  require(
    neptuneEndpoint.isAbsolute && neptuneEndpoint.getScheme == "https" &&
      neptuneEndpoint.getUserInfo == null && neptuneEndpoint.getQuery == null &&
      neptuneEndpoint.getFragment == null && neptuneEndpoint.getPort == 8182 &&
      Option(neptuneEndpoint.getHost).exists(host =>
        host.endsWith(s".$region.neptune.amazonaws.com") && host.matches("[a-z0-9.-]+")
      ),
    "Neptune must be an HTTPS regional cluster endpoint on port 8182"
  )
  require(publishedRun.maxFixtureBytes <= bounds.maxTotalBytes)
  require(publishedRun.maxTotalReadBytes <= bounds.maxTotalBytes)
  require(bounds.deadlineEpochMillis > System.currentTimeMillis())
  require(bounds.timeoutMillis <= bounds.deadlineEpochMillis - System.currentTimeMillis())
  require(
    bounds.requiredRetainUntilEpochMillis >= bounds.deadlineEpochMillis + NeptuneCsvLoadArtifacts.retentionSafetyMarginMillis
  )
  def csvPrefix: String = s"graph/neptune-load/run_id=${publishedRun.expectedRun.runId}/"
  def applicationManifestPrefix: String =
    s"graph/neptune-load-manifests/run_id=${publishedRun.expectedRun.runId}/"
}

final case class PublishedStorageLoaderReceipt(
    mode: String,
    runId: String,
    preparedRows: Long,
    dynamoItems: Int,
    dynamoInserted: Int,
    dynamoAlreadyPresent: Int,
    vertices: Int,
    edges: Int,
    batchReceipts: Vector[PublishedStorageBatchReceipt],
    loadStatus: String,
    graphReadbackResearchers: Int,
    requests: Int,
    bytes: Long
)

final case class PublishedStorageBatchReceipt(
    batchIndex: Int,
    sourcePrefix: String,
    vertices: Int,
    edges: Int,
    vertexArtifact: SourceReference,
    edgeArtifact: SourceReference,
    applicationManifestArtifact: SourceReference,
    vertexCsvSha256: String,
    edgeCsvSha256: String,
    loadTaskId: String,
    loadStatus: String,
    graphReadbackResearchers: Int
)

/** Composition layer intentionally accepts injected transports so its orchestration has focused
  * offline tests. Live construction is restricted to `execute` below and ECS task role auth.
  */
object PublishedStorageLoader {
  private def verifyDynamoReadback(item: DdbItem, value: Option[Value]): Boolean = {
    value match {
      case Some(itemValue: Obj) =>
        val attributes = itemValue.obj
        val pk = attributes.get(item.table.partitionKey).contains(Str(item.pk))
        val sk = attributes.get(item.table.sortKey).contains(Str(item.sk))
        val hash = attributes.get("content_hash").contains(Str(item.contentHash))
        val payload = attributes.get("payload")
        val ttl = item.table.ttl.flatMap(name => attributes.get(name)).map(_.num.toLong)
        pk && sk && hash && payload.contains(item.payload) && ttl == item.ttlExpiresAt &&
        payload.exists(p =>
          DdbItem.fingerprint(item.table, item.pk, item.sk, p, ttl) == item.contentHash
        )
      case _ => false
    }
  }

  private def waitForLoad(
      transport: NeptuneLoadTransport,
      taskId: String,
      bounds: PublishedStorageLoaderBounds,
      clock: () => Long,
      sleep: Long => Unit,
      totalReads: Array[Int]
  ): String = {
    var status = ""
    val running = Set("LOAD_IN_PROGRESS", "LOAD_QUEUED", "LOAD_STREAMING")
    while (totalReads(0) < bounds.maxStatusReads && clock() < bounds.deadlineEpochMillis) {
      status = transport.getLoadStatus(taskId)
      totalReads(0) += 1
      if (!running(status)) {
        require(status == "LOAD_COMPLETED", s"Neptune loader reached terminal status $status")
        return status
      }
      val delay = math.min(1000L, bounds.deadlineEpochMillis - clock())
      if (delay > 0) sleep(delay)
    }
    throw StorageFailure(
      "NeptuneStatusBoundExceeded",
      "loader status did not complete within bounds",
      false,
      outcomeUncertain = true
    )
  }

  private[storage] def runFromPublishedRequest(
      request: PublishedStorageLoaderRequest,
      s3: StartupDeadlineS3Transport,
      dynamoTransport: DynamoTransport,
      lister: S3PrefixLister,
      sealReader: S3LoadSealReader,
      neptune: NeptuneLoadTransport,
      graphQuery: NeptuneQueryTransport,
      guard: StorageCallGuard,
      clock: () => Long = () => System.currentTimeMillis(),
      sleep: Long => Unit = millis => Thread.sleep(millis)
  ): PublishedStorageLoaderReceipt = {
    val validated = PublishedPhase6RunLoader.load(request.publishedRun, s3, clock)
    runValidated(
      request,
      validated,
      s3,
      dynamoTransport,
      lister,
      sealReader,
      neptune,
      graphQuery,
      guard,
      clock,
      sleep
    )
  }

  /** No automatic write retry occurs here. A thrown uncertain network result requires explicit
    * operator reconciliation before a later invocation.
    */
  private[storage] def runValidated(
      request: PublishedStorageLoaderRequest,
      validated: ValidatedPhase6Run,
      s3: S3Transport,
      dynamoTransport: DynamoTransport,
      lister: S3PrefixLister,
      sealReader: S3LoadSealReader,
      neptune: NeptuneLoadTransport,
      graphQuery: NeptuneQueryTransport,
      guard: StorageCallGuard,
      clock: () => Long = () => System.currentTimeMillis(),
      sleep: Long => Unit = millis => Thread.sleep(millis),
      preparedOverride: Option[PreparedStorageLoad] = None
  ): PublishedStorageLoaderReceipt = {
    require(
      validated.run == request.publishedRun.expectedRun,
      "validated Phase 6 run differs from request"
    )
    val prepared = preparedOverride.getOrElse(Phase7ConsumerPlan.prepareUnrendered(validated))
    val b = request.bounds
    require(
      prepared.dynamoItems.size <= b.maxDdbItems,
      "canonical DynamoDB plan exceeds request row limit"
    )
    require(
      prepared.neptuneVertices.size <= b.maxTotalVertices,
      "canonical graph exceeds total vertex limit"
    )
    require(
      prepared.neptuneEdges.size <= b.maxTotalEdges,
      "canonical graph exceeds total edge limit"
    )
    prepared.dynamoItems.foreach { item =>
      require(
        DdbWire.serializedItemBytes(item) <= 250 * 1024,
        "prepared DynamoDB item exceeds canonical item cap"
      )
    }
    val usedTables = prepared.dynamoItems.map(_.table.name).toSet
    require(
      usedTables == request.physicalTables.keySet,
      "approved DDB targets must exactly match tables used by canonical Phase 6 mapping"
    )
    val batches = NeptuneStorageBatchPlanner.partition(
      prepared,
      request.bucketName,
      NeptuneStorageBatchPlanner.Limits(b.maxVertices, b.maxEdges, b.maxBatches)
    )
    val expectedBatches = batches.map(NeptuneCsvLoadArtifacts.renderExpected(_, request.bucketName))
    val estimatedWriteAndReadBytes =
      prepared.dynamoItems.map(item => DdbWire.serializedItemBytes(item).toLong * 4L).sum +
        expectedBatches
          .map(e => e.vertexBytes.length.toLong + e.edgeBytes.length.toLong + 32768L)
          .sum * 4L
    require(
      Math.addExact(guard.byteCount, estimatedWriteAndReadBytes) <= request.bounds.maxTotalBytes,
      "prepared writes and exact readbacks exceed remaining byte budget"
    )

    val verifier = new S3NeptuneLoadSourceVerifier(
      s3,
      lister,
      sealReader,
      request.bucketName,
      NeptuneCsvLoadArtifacts.maxTotalBytes,
      clock
    )
    val loader = new NeptuneBulkLoader(neptune, verifier, clock)
    val objectStore = new VersionedObjectStore(s3, b.maxTotalBytes)
    val binding = request.publishedArtifacts
    if (request.mode == "execute") {
      val exactBatches = binding.get
      require(
        exactBatches.size == batches.size,
        "published batch receipt count differs from canonical plan"
      )
      def current(ref: SourceReference, key: String, bytes: Array[Byte]): Boolean =
        ref.uri == s"s3://${request.bucketName}/$key" &&
          ref.sha256 == Hashing.sha256(bytes) && ref.bytes == bytes.length.toLong &&
          s3.head(key)
            .exists(o =>
              o.versionId == ref.versionId && o.sha256 == ref.sha256 && o.bytes == ref.bytes
            )
      exactBatches.zip(expectedBatches).foreach { case (exact, expected) =>
        require(
          current(exact.vertices, expected.vertexKey, expected.vertexBytes),
          "sealed-load stage requires the exact existing vertex CSV version"
        )
        require(
          current(exact.edges, expected.edgeKey, expected.edgeBytes),
          "sealed-load stage requires the exact existing edge CSV version"
        )
        require(
          exact.applicationManifest.uri == s"s3://${request.bucketName}/${expected.applicationManifestKey}" &&
            exact.applicationManifest.versionId.nonEmpty &&
            s3.head(expected.applicationManifestKey)
              .exists(o =>
                o.versionId == exact.applicationManifest.versionId &&
                  o.sha256 == exact.applicationManifest.sha256 && o.bytes == exact.applicationManifest.bytes
              ),
          "sealed-load stage requires the exact existing application manifest version"
        )
      }
    }
    val persisted = batches.zip(expectedBatches).map { case (batch, expected) =>
      val graphManifest = NeptuneCsvLoadArtifacts.persist(
        objectStore,
        request.bucketName,
        prepared.run,
        request.region,
        request.loaderRoleArn,
        batch
      )
      val appManifest =
        loader.persistApplicationManifest(objectStore, request.bucketName, graphManifest)
      require(graphManifest.sourcePrefix == expected.sourcePrefix)
      val appRef = objectStore.sourceReference(appManifest, request.bucketName)
      (batch, expected, graphManifest, appRef)
    }
    val batchArtifacts = persisted.map { case (_, _, graph, app) =>
      PublishedStorageArtifactBinding(graph.vertexManifest, graph.edgeManifest, app)
    }
    if (request.mode == "publish")
      return PublishedStorageLoaderReceipt(
        request.mode,
        prepared.run.runId,
        validated.rowCount,
        prepared.dynamoItems.size,
        0,
        0,
        prepared.neptuneVertices.size,
        prepared.neptuneEdges.size,
        persisted.zipWithIndex.map { case ((batch, expected, graph, app), index) =>
          PublishedStorageBatchReceipt(
            index,
            graph.sourcePrefix,
            batch.neptuneVertices.size,
            batch.neptuneEdges.size,
            graph.vertexManifest,
            graph.edgeManifest,
            app,
            Hashing.sha256(expected.vertexBytes),
            Hashing.sha256(expected.edgeBytes),
            "",
            "PUBLISHED_UNSEALED",
            0
          )
        },
        "PUBLISHED_UNSEALED",
        0,
        guard.requestCount,
        guard.byteCount
      )
    require(
      binding.contains(batchArtifacts),
      "publish-stage batch receipt differs from exact S3 versions"
    )
    val verifiedBatches = persisted.map { case (_, _, graph, _) =>
      verifier.verify(graph, b.requiredRetainUntilEpochMillis)
    }

    // Publish and governance-verify the exact graph source before any DynamoDB mutation. All
    // relation mapping, count, byte, table, and serialized-item limits are checked above first.
    val conditional = new ConditionalDynamoStore(dynamoTransport)
    var inserted = 0
    var present = 0
    prepared.dynamoItems.foreach { item =>
      if (clock() >= b.deadlineEpochMillis)
        throw StorageFailure("DeadlineExceeded", "load deadline elapsed", false)
      conditional.put(item) match {
        case ConditionalWriteResult.Inserted           => inserted += 1
        case ConditionalWriteResult.AlreadyPresentSame => present += 1
        case ConditionalWriteResult.Conflict           =>
          throw StorageFailure("DynamoConflict", "same key has different canonical content", false)
      }
      val readback = dynamoTransport.getItem(DdbWire.getItem(item.table, item.pk, item.sk))
      require(verifyDynamoReadback(item, readback), "DynamoDB exact content readback failed")
    }

    val statusReads = Array(0)
    val jobReceipts =
      batches.zip(verifiedBatches).zipWithIndex.map { case ((batch, verified), index) =>
        val taskId = loader.load(verified)
        require(taskId.nonEmpty, "Neptune returned an empty load task identifier")
        val finalStatus = waitForLoad(neptune, taskId, b, clock, sleep, statusReads)
        val readbackResearchers =
          if (!batch.neptuneVertices.exists(_.label == "Researcher")) 0
          else {
            val response = graphQuery.executeReadOnlyOpenCypher(
              NeptuneQueries.researchers,
              Obj(
                "afterId" -> "",
                "runId" -> prepared.run.runId,
                "sourceHash" -> prepared.run.sourceHash
              )
            )
            val rows = response match {
              case values: Arr => values.value.toVector
              case _           =>
                throw StorageFailure(
                  "MalformedGraphReadback",
                  "researcher readback was not a bounded array",
                  false
                )
            }
            require(rows.size <= b.maxGraphReadbackRows, "graph readback exceeded row bound")
            val ids = rows.map { row =>
              require(
                row.isInstanceOf[Obj] && row.obj.get("researcherId").exists(_.isInstanceOf[Str]),
                "graph readback omitted researcherId"
              )
              row("researcherId").str
            }
            require(ids.nonEmpty, "Neptune bounded readback returned no exact-run researchers")
            ids.size
          }
        val (_, expected, graph, app) = persisted(index)
        PublishedStorageBatchReceipt(
          index,
          graph.sourcePrefix,
          batch.neptuneVertices.size,
          batch.neptuneEdges.size,
          graph.vertexManifest,
          graph.edgeManifest,
          app,
          Hashing.sha256(expected.vertexBytes),
          Hashing.sha256(expected.edgeBytes),
          taskId,
          finalStatus,
          readbackResearchers
        )
      }
    PublishedStorageLoaderReceipt(
      request.mode,
      prepared.run.runId,
      validated.rowCount,
      prepared.dynamoItems.size,
      inserted,
      present,
      prepared.neptuneVertices.size,
      prepared.neptuneEdges.size,
      jobReceipts,
      if (jobReceipts.forall(_.loadStatus == "LOAD_COMPLETED")) "LOAD_COMPLETED" else "FAILED",
      jobReceipts.map(_.graphReadbackResearchers).sum,
      guard.requestCount,
      guard.byteCount
    )
  }

  def execute(request: PublishedStorageLoaderRequest): PublishedStorageLoaderReceipt = {
    val credentialRef = Option(System.getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"))
      .filter(_.nonEmpty)
      .getOrElse(throw new IllegalArgumentException("ECS task credential reference is absent"))
    val taskCredentials = EcsTaskRoleCredentialProvider.fromExplicitRelativeUri(
      credentialRef,
      request.callerRoleArn,
      request.accountId
    )
    val b = request.bounds
    val guard = new StorageCallGuard(
      b.maxRequests,
      b.maxTotalBytes,
      b.deadlineEpochMillis,
      b.timeoutMillis,
      () => System.currentTimeMillis()
    )
    val endpoint = Map(
      "s3" -> URI.create(s"https://s3.${request.region}.amazonaws.com"),
      "dynamodb" -> URI.create(s"https://dynamodb.${request.region}.amazonaws.com"),
      "s3vectors" -> URI.create(s"https://s3vectors.${request.region}.api.aws"),
      "neptune-db" -> request.neptuneEndpoint
    )
    val csvPrefix = request.csvPrefix
    val appPrefix = request.applicationManifestPrefix
    val approvedPrefixes = Set(
      s"/${request.bucketName}/${request.publishedRun.prefix}",
      s"/${request.bucketName}/$csvPrefix",
      s"/${request.bucketName}/$appPrefix"
    )
    // The underlying AWS target record includes optional vector fields, but this operator never
    // constructs or calls the vector adapter. An empty index list prevents an invented vector target.
    val resources = AwsStorageTargets(
      request.bucketName,
      request.bucketName,
      request.region,
      request.loaderRoleArn,
      request.neptuneEndpoint,
      Vector.empty
    )
    val allowedResources =
      request.physicalTables.values.toSet ++ request.physicalTableArns.values.toSet ++ Set(
        request.bucketName,
        request.loaderRoleArn,
        request.neptuneEndpoint.getAuthority
      )
    val exchange = new JdkStorageHttpExchange(b.maxTotalBytes, b.timeoutMillis)
    val dispatcher = new BoundedHttpDispatcher(
      endpoint,
      allowedResources,
      approvedPrefixes,
      b.maxTotalBytes,
      b.timeoutMillis,
      guard,
      taskCredentials.signer(request.region),
      exchange,
      readOnlyS3KeyPrefixes = Set(s"/${request.bucketName}/${request.publishedRun.prefix}")
    )
    try {
      val s3Api = new AwsS3RestApi(dispatcher, resources)
      val s3 = new S3ApiTransport(s3Api, request.bucketName)
      val ddb = new AwsDynamoTransport(dispatcher, resources, request.physicalTables)
      val lister =
        new S3PrefixListerApi(new AwsS3ListApi(dispatcher, resources), request.bucketName)
      val seal = new AwsS3LoadSealReader(dispatcher, resources)
      val loader = new AwsNeptuneLoadTransport(dispatcher, resources)
      val query = new AwsNeptuneQueryTransport(dispatcher, resources)
      runFromPublishedRequest(request, s3, ddb, lister, seal, loader, query, guard)
    } finally {
      dispatcher.close()
      exchange.close()
    }
  }
}

/** Small file-based Fargate entry point. Request JSON is configuration and contains no credentials;
  * all fields are parsed and bounded before credential or HTTP clients are constructed.
  */
object PublishedStorageLoaderMain {
  private val maxRequestFileBytes = 1024L * 1024
  private def obj(value: Value, name: String): Obj = value match {
    case x: Obj => x
    case _      => throw new IllegalArgumentException(s"$name must be an object")
  }
  private def exactKeys(value: Value, expected: Set[String], name: String): Unit =
    require(obj(value, name).obj.keySet == expected, s"$name has an invalid closed schema")
  private def text(value: Value, name: String): String = value match {
    case Str(s) if s.nonEmpty && !s.exists(_.isControl) => s
    case _ => throw new IllegalArgumentException(s"$name must be a nonempty string")
  }
  private def long(value: Value, name: String): Long = value match {
    case Num(n) if n.isWhole && n >= 0 && n <= JsonNumbers.maxExactInteger => n.toLong
    case _ => throw new IllegalArgumentException(s"$name must be an exact nonnegative integer")
  }
  private def int(value: Value, name: String): Int = {
    val n = long(value, name); require(n <= Int.MaxValue); n.toInt
  }
  private def run(value: Value): RunProvenance = {
    val keys = Set(
      "runId",
      "sourceSnapshot",
      "policyVersion",
      "windowLabel",
      "windowStart",
      "windowEnd",
      "sourceHash",
      "identityResolutionHash",
      "policyHash",
      "codeHash",
      "buildHash"
    )
    exactKeys(value, keys, "run")
    def optText(name: String): Option[String] = value(name) match {
      case Null => None; case x => Some(text(x, name))
    }
    def optInt(name: String): Option[Int] = value(name) match {
      case Null => None; case x => Some(int(x, name))
    }
    RunProvenance(
      text(value("runId"), "runId"),
      text(value("sourceSnapshot"), "sourceSnapshot"),
      text(value("policyVersion"), "policyVersion"),
      optText("windowLabel"),
      optInt("windowStart"),
      optInt("windowEnd"),
      text(value("sourceHash"), "sourceHash"),
      text(value("identityResolutionHash"), "identityResolutionHash"),
      text(value("policyHash"), "policyHash"),
      text(value("codeHash"), "codeHash"),
      text(value("buildHash"), "buildHash")
    )
  }
  private def source(value: Value): SourceReference = {
    exactKeys(value, Set("uri", "versionId", "sha256", "bytes"), "source reference")
    SourceReference(
      text(value("uri"), "uri"),
      text(value("versionId"), "versionId"),
      text(value("sha256"), "sha256"),
      long(value("bytes"), "bytes")
    )
  }
  private def digest(value: Value): InputFileDigest = {
    exactKeys(value, Set("path", "bytes", "sha256"), "proof file")
    InputFileDigest(
      text(value("path"), "path"),
      long(value("bytes"), "bytes"),
      text(value("sha256"), "sha256")
    )
  }
  def parse(value: Value): PublishedStorageLoaderRequest = {
    val keys = Set(
      "schemaVersion",
      "mode",
      "accountId",
      "callerRoleArn",
      "region",
      "bucketName",
      "publishedRun",
      "physicalTables",
      "physicalTableArns",
      "neptuneEndpoint",
      "loaderRoleArn",
      "bounds",
      "publishedArtifacts"
    )
    exactKeys(value, keys, "request")
    require(value("schemaVersion") == Str("scholarchain.published-storage-loader.v1"))
    val p = value("publishedRun")
    exactKeys(
      p,
      Set(
        "prefix",
        "fixture",
        "fixtureSha256",
        "expectedRun",
        "expectedProof",
        "proofObjectsByPath",
        "maxFixtureBytes",
        "maxProofObjectBytes",
        "maxTotalReadBytes",
        "maxS3Reads",
        "startupDeadlineMillis"
      ),
      "publishedRun"
    )
    val f = p("fixture")
    exactKeys(f, Set("key", "versionId", "sha256", "bytes", "run", "sources"), "fixture")
    val fixtureRun = run(f("run"))
    val fixtureSources = f("sources") match {
      case a: Arr => a.value.toVector.map(source);
      case _      => throw new IllegalArgumentException("fixture sources must be an array")
    }
    val manifest = S3ObjectManifest(
      text(f("key"), "fixture key"),
      text(f("versionId"), "fixture version"),
      text(f("sha256"), "fixture sha256"),
      long(f("bytes"), "fixture bytes"),
      fixtureRun,
      fixtureSources
    )
    val proof = p("expectedProof")
    exactKeys(
      proof,
      Set(
        "evidenceRun",
        "runId",
        "bindingFileSha256",
        "relationInventorySha256",
        "artifactInventorySha256",
        "storageAuditSha256",
        "files"
      ),
      "expectedProof"
    )
    val proofFiles = proof("files") match {
      case a: Arr => a.value.toVector.map(digest);
      case _      => throw new IllegalArgumentException("proof files must be an array")
    }
    val parsedProof = Phase6SourceProof(
      text(proof("evidenceRun"), "evidenceRun"),
      text(proof("runId"), "proof runId"),
      text(proof("bindingFileSha256"), "binding hash"),
      text(proof("relationInventorySha256"), "relation inventory hash"),
      text(proof("artifactInventorySha256"), "artifact inventory hash"),
      text(proof("storageAuditSha256"), "storage audit hash"),
      proofFiles
    )
    val refs = obj(p("proofObjectsByPath"), "proofObjectsByPath").obj.toVector.map {
      case (path, ref) => path -> source(ref)
    }.toMap
    val expectedRun = run(p("expectedRun"))
    val binding = PublishedPhase6RunBinding(
      text(value("bucketName"), "bucketName"),
      text(p("prefix"), "prefix"),
      manifest,
      text(p("fixtureSha256"), "fixtureSha256"),
      expectedRun,
      parsedProof,
      refs,
      long(p("maxFixtureBytes"), "maxFixtureBytes"),
      long(p("maxProofObjectBytes"), "maxProofObjectBytes"),
      maxTotalReadBytes = long(p("maxTotalReadBytes"), "maxTotalReadBytes"),
      maxS3Reads = int(p("maxS3Reads"), "maxS3Reads"),
      startupDeadlineMillis = long(p("startupDeadlineMillis"), "startupDeadlineMillis")
    )
    val bounds = value("bounds")
    exactKeys(
      bounds,
      Set(
        "maxTotalBytes",
        "maxRequests",
        "maxDdbItems",
        "maxVertices",
        "maxEdges",
        "maxBatches",
        "maxTotalVertices",
        "maxTotalEdges",
        "maxStatusReads",
        "maxGraphReadbackRows",
        "deadlineEpochMillis",
        "timeoutMillis",
        "requiredRetainUntilEpochMillis"
      ),
      "bounds"
    )
    val limits = PublishedStorageLoaderBounds(
      long(bounds("maxTotalBytes"), "maxTotalBytes"),
      int(bounds("maxRequests"), "maxRequests"),
      int(bounds("maxDdbItems"), "maxDdbItems"),
      int(bounds("maxVertices"), "maxVertices"),
      int(bounds("maxEdges"), "maxEdges"),
      int(bounds("maxBatches"), "maxBatches"),
      int(bounds("maxTotalVertices"), "maxTotalVertices"),
      int(bounds("maxTotalEdges"), "maxTotalEdges"),
      int(bounds("maxStatusReads"), "maxStatusReads"),
      int(bounds("maxGraphReadbackRows"), "maxGraphReadbackRows"),
      long(bounds("deadlineEpochMillis"), "deadlineEpochMillis"),
      long(bounds("timeoutMillis"), "timeoutMillis"),
      long(bounds("requiredRetainUntilEpochMillis"), "requiredRetainUntilEpochMillis")
    )
    val tables = obj(value("physicalTables"), "physicalTables").obj.toMap.map { case (k, v) =>
      k -> text(v, s"physicalTables.$k")
    }
    val tableArns = obj(value("physicalTableArns"), "physicalTableArns").obj.toMap.map {
      case (k, v) => k -> text(v, s"physicalTableArns.$k")
    }
    val artifacts = value("publishedArtifacts") match {
      case Null             => None
      case batchValues: Arr =>
        Some(batchValues.value.toVector.map { artifactValue =>
          exactKeys(
            artifactValue,
            Set("vertices", "edges", "applicationManifest"),
            "batch artifact"
          )
          PublishedStorageArtifactBinding(
            source(artifactValue("vertices")),
            source(artifactValue("edges")),
            source(artifactValue("applicationManifest"))
          )
        })
      case _ => throw new IllegalArgumentException("publishedArtifacts must be an array or null")
    }
    PublishedStorageLoaderRequest(
      text(value("mode"), "mode"),
      text(value("accountId"), "accountId"),
      text(value("callerRoleArn"), "callerRoleArn"),
      text(value("region"), "region"),
      text(value("bucketName"), "bucketName"),
      binding,
      tables,
      tableArns,
      URI.create(text(value("neptuneEndpoint"), "neptuneEndpoint")),
      text(value("loaderRoleArn"), "loaderRoleArn"),
      limits,
      artifacts
    )
  }
  def main(args: Array[String]): Unit = {
    require(args.length == 1, "usage: PublishedStorageLoaderMain <bounded-request.json>")
    val path = Path.of(args(0)).toAbsolutePath.normalize()
    require(
      Files.isRegularFile(path) && !Files.isSymbolicLink(path),
      "request must be an explicit regular file"
    )
    val size = Files.size(path)
    require(size > 0 && size <= maxRequestFileBytes, "request file exceeds 1 MiB limit")
    val request = parse(ujson.read(new String(Files.readAllBytes(path), StandardCharsets.UTF_8)))
    val receipt = PublishedStorageLoader.execute(request)
    def sourceRef(ref: SourceReference): Obj = Obj(
      "uri" -> ref.uri,
      "versionId" -> ref.versionId,
      "sha256" -> ref.sha256,
      "bytes" -> JsonNumbers.exactLong(ref.bytes)
    )
    def artifactBinding(batch: PublishedStorageBatchReceipt): Obj = Obj(
      "vertices" -> sourceRef(batch.vertexArtifact),
      "edges" -> sourceRef(batch.edgeArtifact),
      "applicationManifest" -> sourceRef(batch.applicationManifestArtifact)
    )
    println(
      CanonicalJson.render(
        Obj(
          "runId" -> receipt.runId,
          "mode" -> receipt.mode,
          "preparedRows" -> JsonNumbers.exactLong(receipt.preparedRows),
          "dynamoItems" -> receipt.dynamoItems,
          "dynamoInserted" -> receipt.dynamoInserted,
          "dynamoAlreadyPresent" -> receipt.dynamoAlreadyPresent,
          "vertices" -> receipt.vertices,
          "edges" -> receipt.edges,
          "batchReceipts" -> Arr.from(receipt.batchReceipts.map { batch =>
            Obj(
              "batchIndex" -> batch.batchIndex,
              "sourcePrefix" -> batch.sourcePrefix,
              "vertices" -> batch.vertices,
              "edges" -> batch.edges,
              "vertexCsvSha256" -> batch.vertexCsvSha256,
              "edgeCsvSha256" -> batch.edgeCsvSha256,
              "loadTaskId" -> batch.loadTaskId,
              "loadStatus" -> batch.loadStatus,
              "graphReadbackResearchers" -> batch.graphReadbackResearchers,
              "publishedArtifacts" -> artifactBinding(batch)
            )
          }),
          "publishedArtifacts" -> Arr.from(receipt.batchReceipts.map(artifactBinding)),
          "loadStatus" -> receipt.loadStatus,
          "graphReadbackResearchers" -> receipt.graphReadbackResearchers,
          "requests" -> receipt.requests,
          "bytes" -> receipt.bytes
        )
      )
    )
  }
}
