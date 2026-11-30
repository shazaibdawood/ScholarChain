package edu.uic.scholarchain.storage

import ujson.*
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.regex.Pattern

/** Explicit bounds for the separately enabled integration contract. */
final case class AwsContractScope(
    runIdPrefix: String,
    maxObjects: Int,
    maxBytes: Long,
    maxRequests: Int,
    maxDdbItems: Int,
    maxVertices: Int,
    maxEdges: Int,
    maxVectors: Int,
    deadlineEpochMillis: Long,
    timeoutMillis: Long
) {
  import AwsContractScope.*
  require(runIdPrefix.matches("[A-Za-z0-9][A-Za-z0-9._-]{2,63}"))
  require(
    Vector(maxObjects, maxRequests, maxDdbItems, maxVertices, maxEdges, maxVectors).forall(_ > 0)
  )
  require(
    maxBytes > 0 && maxBytes <= maxBytesCeiling && deadlineEpochMillis > 0 &&
      timeoutMillis > 0 && timeoutMillis <= maxTimeoutMillis
  )
  def validate(now: Long): Unit = {
    val remaining = deadlineEpochMillis - now
    require(
      remaining > 0 && timeoutMillis <= remaining,
      "operation timeout must fit before overall deadline"
    )
    require(
      maxObjects <= maxObjectsCeiling && maxRequests <= maxRequestsCeiling &&
        maxDdbItems <= maxDdbItemsCeiling && maxVertices <= NeptuneCsv.maxVertices &&
        maxEdges <= NeptuneCsv.maxEdges && maxVectors <= maxVectorsCeiling,
      "AWS contract bounds exceed application safety ceilings"
    )
  }
}
object AwsContractScope {
  val propertyPrefix = "scholarchain.phase7.aws."
  val maxObjectsCeiling = 1000
  val maxRequestsCeiling = 10000
  val maxDdbItemsCeiling = 1000
  val maxVectorsCeiling = 5000
  val maxBytesCeiling: Long = 256L * 1024 * 1024
  val maxTimeoutMillis = 5L * 60 * 1000
  private val required = Vector(
    "enabled",
    "runIdPrefix",
    "maxObjects",
    "maxBytes",
    "maxRequests",
    "maxDdbItems",
    "maxVertices",
    "maxEdges",
    "maxVectors",
    "deadlineEpochMillis",
    "timeoutMillis"
  )
  def fromProperties(properties: Map[String, String]): AwsContractScope = {
    require(
      required.forall(k => properties.get(propertyPrefix + k).exists(_.nonEmpty)),
      "all AWS contract properties are mandatory"
    )
    require(
      properties(propertyPrefix + "enabled") == "true",
      "AWS contract profile must be explicitly enabled"
    )
    def long(name: String): Long = {
      val value = java.lang.Long.parseLong(properties(propertyPrefix + name))
      require(
        value > 0 && (name == "maxBytes" || value <= Int.MaxValue ||
          name == "deadlineEpochMillis" || name == "timeoutMillis"),
        s"invalid bound $name"
      )
      value
    }
    AwsContractScope(
      properties(propertyPrefix + "runIdPrefix"),
      long("maxObjects").toInt,
      long("maxBytes"),
      long("maxRequests").toInt,
      long("maxDdbItems").toInt,
      long("maxVertices").toInt,
      long("maxEdges").toInt,
      long("maxVectors").toInt,
      long("deadlineEpochMillis"),
      long("timeoutMillis")
    )
  }
}

final case class AwsContractRuntimeConfig(
    scope: AwsContractScope,
    resources: AwsStorageTargets,
    credentialsFile: Path,
    sealedNeptuneManifestKey: String
)
object AwsContractRuntimeConfig {
  private val resourceProperties = Vector(
    "region",
    "bucketName",
    "vectorBucketName",
    "loaderRoleArn",
    "neptuneEndpoint",
    "credentialsFile",
    "sealedNeptuneManifestKey"
  )
  def fromProperties(properties: Map[String, String]): AwsContractRuntimeConfig = {
    val prefix = AwsContractScope.propertyPrefix
    require(
      resourceProperties.forall(name => properties.get(prefix + name).exists(_.nonEmpty)),
      "AWS contract requires explicit resource names, sealed Neptune manifest key, and credential file path"
    )
    val scope = AwsContractScope.fromProperties(properties)
    val supplied = properties.keysIterator
      .filter(_.startsWith(prefix))
      .map(_.stripPrefix(prefix))
      .toSet
    require(
      supplied == (resourceProperties.toSet ++ Set(
        "enabled",
        "runIdPrefix",
        "maxObjects",
        "maxBytes",
        "maxRequests",
        "maxDdbItems",
        "maxVertices",
        "maxEdges",
        "maxVectors",
        "deadlineEpochMillis",
        "timeoutMillis"
      )),
      "AWS contract properties must match the closed repository profile schema"
    )
    val region = properties(prefix + "region")
    require(region.matches("[a-z]{2}(-[a-z]+)+-[0-9]+"), "AWS region is invalid")
    require(
      scope.runIdPrefix == scope.runIdPrefix.toLowerCase &&
        scope.runIdPrefix.length <= 55 && !scope.runIdPrefix.endsWith(".") &&
        !scope.runIdPrefix.endsWith("-"),
      "runIdPrefix must be lowercase and leave room for disposable resource suffixes"
    )
    val bucket = properties(prefix + "bucketName")
    val vectorBucket = properties(prefix + "vectorBucketName")
    def validBucket(value: String): Boolean =
      value.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]") &&
        !value.contains("..") && value.startsWith(scope.runIdPrefix)
    require(
      validBucket(bucket) && validBucket(vectorBucket),
      "buckets must be dedicated run namespace targets"
    )
    val roleArn = properties(prefix + "loaderRoleArn")
    require(
      roleArn.matches(
        "arn:aws[a-z-]*:iam::[0-9]{12}:role/" + Pattern.quote(scope.runIdPrefix) +
          "[A-Za-z0-9+=,.@_-]*"
      ),
      "loader role must be an explicitly namespaced IAM role ARN"
    )
    val neptune = URI.create(properties(prefix + "neptuneEndpoint"))
    require(
      neptune.isAbsolute && neptune.getScheme == "https" && neptune.getUserInfo == null &&
        (neptune.getPath == null || neptune.getPath.isEmpty || neptune.getPath == "/") &&
        neptune.getQuery == null && neptune.getFragment == null &&
        neptune.getPort == 8182 && Option(neptune.getHost).exists(host =>
          host.matches("[a-z0-9.-]+\\.neptune\\.amazonaws\\.com") &&
            host.endsWith(s".$region.neptune.amazonaws.com")
        ),
      "Neptune endpoint must be the configured region's HTTPS cluster endpoint on port 8182"
    )
    val indexes = RequiredVectorIndexes.names.map(name =>
      VectorIndexConfig(name, 8, "phase7-synthetic-v1", "cosine")
    )
    val credentialsFile = Path.of(properties(prefix + "credentialsFile"))
    require(credentialsFile.isAbsolute, "credentialsFile must be an explicit absolute path")
    val sealedNeptuneManifestKey = properties(prefix + "sealedNeptuneManifestKey")
    require(
      sealedNeptuneManifestKey.startsWith(
        s"graph/neptune-load-manifests/run_id=${scope.runIdPrefix}/"
      ) && sealedNeptuneManifestKey.endsWith(".json") &&
        !sealedNeptuneManifestKey.contains("..") && !sealedNeptuneManifestKey.contains("\\") &&
        !sealedNeptuneManifestKey.exists(_.isControl),
      "sealedNeptuneManifestKey must be a safe run-scoped application manifest key"
    )
    AwsContractRuntimeConfig(
      scope,
      AwsStorageTargets(bucket, vectorBucket, region, roleArn, neptune, indexes),
      credentialsFile,
      sealedNeptuneManifestKey
    )
  }
  def physicalDynamoTables(scope: AwsContractScope): Map[String, String] = {
    val requiredTables = DdbTable.values.filterNot(_ == DdbTable.ResearcherMetricCache)
    val values =
      requiredTables.map(table => table.name -> s"${scope.runIdPrefix}-${table.name}").toMap
    require(values.size == 5, "AWS contract must bind exactly the five required DynamoDB tables")
    require(values.values.forall(_.length <= 255))
    values
  }
}

final case class AwsContractVerification(
    s3Readback: Boolean,
    s3Duplicate: Boolean,
    dynamoDuplicate: Boolean,
    graphSourceVerified: Boolean,
    graphLoadSubmitted: Boolean,
    graphReadback: Boolean,
    vectorWriteReadback: Boolean,
    provenanceComplete: Boolean
) {
  def complete: Boolean = s3Readback && s3Duplicate && dynamoDuplicate &&
    graphSourceVerified && graphLoadSubmitted && graphReadback && vectorWriteReadback && provenanceComplete
}
final case class AwsContractReceipt(
    objects: Int,
    dynamoItems: Int,
    vertices: Int,
    edges: Int,
    vectors: Int,
    requests: Int,
    verification: AwsContractVerification
)

object AwsContractEntrypoint {
  def run(
      properties: Map[String, String],
      now: Long,
      clock: () => Long
  ): AwsContractReceipt = {
    val config = AwsContractRuntimeConfig.fromProperties(properties)
    val scope = config.scope
    scope.validate(now)
    val guard = new StorageCallGuard(
      scope.maxRequests,
      scope.maxBytes,
      scope.deadlineEpochMillis,
      scope.timeoutMillis,
      clock
    )
    val endpoints = Map(
      "s3" -> URI.create(s"https://s3.${config.resources.region}.amazonaws.com"),
      "dynamodb" -> URI.create(s"https://dynamodb.${config.resources.region}.amazonaws.com"),
      "s3vectors" -> URI.create(s"https://s3vectors.${config.resources.region}.api.aws"),
      "neptune-db" -> config.resources.neptuneEndpoint
    )
    val tableNames = AwsContractRuntimeConfig.physicalDynamoTables(scope)
    val allowedResources = tableNames.values.toSet ++ Set(
      config.resources.bucketName,
      config.resources.vectorBucketName,
      config.resources.loaderRoleArn,
      config.resources.neptuneEndpoint.getAuthority
    )
    val approvedS3Prefixes = Set(
      s"/${config.resources.bucketName}/raw/synthetic-contract/run_id=${scope.runIdPrefix}/",
      s"/${config.resources.bucketName}/semantic-context/synthetic-summary/run_id=${scope.runIdPrefix}/",
      s"/${config.resources.bucketName}/graph/neptune-load/run_id=${scope.runIdPrefix}/",
      s"/${config.resources.bucketName}/graph/neptune-load-manifests/run_id=${scope.runIdPrefix}/",
      s"/${config.resources.bucketName}/logs/phase7-run-manifest/run_id=${scope.runIdPrefix}/"
    )
    val credentials = AwsStaticSessionCredentials.readExplicitFile(config.credentialsFile)
    val signer = new AwsV4StorageRequestSigner(credentials, config.resources.region)
    val exchange = new JdkStorageHttpExchange(scope.maxBytes, scope.timeoutMillis)
    val dispatcher = new BoundedHttpDispatcher(
      endpoints,
      allowedResources,
      approvedS3Prefixes,
      scope.maxBytes,
      scope.timeoutMillis,
      guard,
      signer,
      exchange,
      readOnlyS3KeyPrefixes = approvedS3Prefixes.filter(_.contains("/graph/"))
    )
    try {
      val clients = new AwsHttpClients(config.resources, tableNames, dispatcher).clients
      val plan = SyntheticStoragePlan.build(scope)
      runBounded(
        scope,
        plan,
        config.resources,
        config.sealedNeptuneManifestKey,
        clients,
        guard,
        clock
      )
    } finally {
      dispatcher.close()
      exchange.close()
    }
  }

  private def runBounded(
      scope: AwsContractScope,
      plan: PreparedStorageLoad,
      resources: AwsStorageTargets,
      sealedNeptuneManifestKey: String,
      raw: AwsStorageTransports,
      guard: StorageCallGuard,
      clock: () => Long
  ): AwsContractReceipt = {
    require(
      plan.run.runId.startsWith(scope.runIdPrefix),
      "synthetic run is outside disposable namespace"
    )
    require(
      plan.s3.size <= scope.maxObjects && plan.neptuneVertices.size <= scope.maxVertices &&
        plan.neptuneEdges.size <= scope.maxEdges && plan.dynamoItems.size <= scope.maxDdbItems &&
        plan.vectorTexts.size <= scope.maxVectors,
      "synthetic plan exceeds explicit object/row bounds"
    )
    RequiredVectorIndexes.requireComplete(resources.indexes)
    val s3Transport = raw.s3
    val ddbTransport = raw.dynamo
    val vectorTransport = raw.vectors
    val loaderTransport = raw.neptuneLoader
    val queryTransport = raw.neptuneQuery
    val lister = raw.prefixLister
    val store = new VersionedObjectStore(s3Transport, scope.maxBytes)
    var objects = Vector.empty[S3ObjectManifest]
    val textCandidates = plan.vectorTexts.map(text =>
      S3ArtifactCandidate(text.textObjectKey, text.textBytes, "semantic-summary-text", 1L)
    )
    val allCandidates = plan.s3 ++ textCandidates
    allCandidates.groupBy(_.key.value).foreach { case (key, sameKey) =>
      require(
        sameKey.map(c => Hashing.sha256(c.bytes)).distinct.size == 1,
        s"synthetic plan maps conflicting bytes to S3 key $key"
      )
    }
    val candidates = allCandidates.distinctBy(_.key.value)
    require(
      candidates.size + 4 <= scope.maxObjects,
      "source objects, Neptune CSVs, application manifest and run manifest exceed object budget"
    )
    candidates.foreach { candidate =>
      objects :+= store.put(candidate.key, candidate.bytes, plan.run, Vector.empty)
    }
    require(objects.nonEmpty, "synthetic plan must exercise versioned S3")
    val sample = objects.head
    val sampleRef = store.sourceReference(sample, resources.bucketName)
    val s3Bytes = store.get(sampleRef)
    val duplicateAgain =
      store.put(candidates.head.key, candidates.head.bytes, plan.run, Vector.empty)
    val s3Duplicate = duplicateAgain.versionId == objects
      .find(_.key == candidates.head.key.value)
      .map(_.versionId)
      .getOrElse("")
    val dynamo = new ConditionalDynamoStore(ddbTransport)
    var ddbCount = 0
    val ddbExamples = DdbPayloadExamples.validFive(plan.run)
    val ddbItems =
      (plan.dynamoItems ++ ddbExamples).distinctBy(item => (item.table, item.pk, item.sk))
    require(
      ddbItems.size + plan.vectorTexts.size <= scope.maxDdbItems,
      "planned and vector registry items exceed DynamoDB item budget"
    )
    ddbItems.foreach { item =>
      val first = dynamo.put(item); require(first != ConditionalWriteResult.Conflict)
      val second = dynamo.put(item); require(second == ConditionalWriteResult.AlreadyPresentSame)
      ddbCount += 1
    }
    val conflictBase = ddbExamples.head
    val conflictPayload = ujson.read(conflictBase.payload.render())
    conflictPayload("record")("producerRow")("value") = 2
    val conflicting =
      DdbItem(conflictBase.table, conflictBase.pk, conflictBase.sk, conflictPayload)
    require(
      dynamo.put(conflicting) == ConditionalWriteResult.Conflict,
      "DynamoDB contract did not detect a same-key changed payload"
    )

    val expectedGraphSource = NeptuneCsvLoadArtifacts.renderExpected(plan, resources.bucketName)
    require(
      sealedNeptuneManifestKey == expectedGraphSource.applicationManifestKey,
      "sealed Neptune manifest key differs from the deterministic synthetic CSV manifest"
    )
    val existingManifest = s3Transport
      .head(sealedNeptuneManifestKey)
      .getOrElse(
        throw StorageFailure("NeptuneManifestMissing", sealedNeptuneManifestKey, false)
      )
    require(
      existingManifest.versionId.nonEmpty && existingManifest.versionId != "null",
      "prepublished Neptune application manifest is not versioned"
    )
    val prepublishedManifestBytes =
      s3Transport.get(sealedNeptuneManifestKey, existingManifest.versionId)
    require(
      prepublishedManifestBytes.length.toLong == existingManifest.bytes &&
        Hashing.sha256(prepublishedManifestBytes) == existingManifest.sha256,
      "prepublished Neptune application manifest failed exact-version verification"
    )
    val graphManifest = NeptuneManifestJson.parsePrepublished(
      ujson.read(new String(prepublishedManifestBytes, StandardCharsets.UTF_8)),
      sealedNeptuneManifestKey,
      resources.bucketName,
      plan.run,
      resources.region,
      resources.loaderRoleArn,
      expectedGraphSource
    )
    val existingAppManifest = S3ObjectManifest(
      sealedNeptuneManifestKey,
      existingManifest.versionId,
      existingManifest.sha256,
      existingManifest.bytes,
      plan.run,
      Vector(graphManifest.vertexManifest, graphManifest.edgeManifest)
    )
    val exactSourceVerifier = new S3NeptuneLoadSourceVerifier(
      s3Transport,
      lister,
      raw.sourceSealReader,
      resources.bucketName,
      NeptuneCsvLoadArtifacts.maxTotalBytes,
      clock
    )
    val requiredRetentionUntil = Math.addExact(
      scope.deadlineEpochMillis,
      NeptuneCsvLoadArtifacts.retentionSafetyMarginMillis
    )
    val verifiedGraphSource = exactSourceVerifier.verify(graphManifest, requiredRetentionUntil)
    val graphLoader = new NeptuneBulkLoader(loaderTransport, exactSourceVerifier, clock)
    val taskId = graphLoader.load(verifiedGraphSource)
    val sourceVerified = true
    require(taskId.nonEmpty, "Neptune loader returned an empty task identifier")
    var loadStatus = loaderTransport.getLoadStatus(taskId)
    while (
      Set("LOAD_IN_PROGRESS", "LOAD_QUEUED", "LOAD_STREAMING").contains(loadStatus) &&
      clock() < scope.deadlineEpochMillis
    ) {
      Thread.sleep(math.min(1000L, math.max(1L, scope.deadlineEpochMillis - clock())))
      loadStatus = loaderTransport.getLoadStatus(taskId)
    }
    require(loadStatus == "LOAD_COMPLETED", s"Neptune bulk load did not complete: $loadStatus")
    def objectManifest(ref: SourceReference): S3ObjectManifest = {
      val objectKey = ref.uri.stripPrefix(s"s3://${resources.bucketName}/")
      require(objectKey != ref.uri, "manifest reference belongs to another bucket")
      S3ObjectManifest(objectKey, ref.versionId, ref.sha256, ref.bytes, plan.run, Vector.empty)
    }
    objects ++= Vector(
      objectManifest(graphManifest.vertexManifest),
      objectManifest(graphManifest.edgeManifest),
      existingAppManifest
    )
    val reader = new NeptuneReadStore(queryTransport, "phase7-contract-read")
    val probeEdge = plan.neptuneEdges.find(_.relation == GraphRelation.CoauthoredWith)
    val queryResult = probeEdge
      .map { edge =>
        val result = reader.query(
          NeptuneQueries.edgeEvidence,
          Obj(
            "sourceId" -> edge.from,
            "targetId" -> edge.to,
            "windowLabel" -> edge.properties("windowLabel"),
            "runId" -> plan.run.runId,
            "sourceHash" -> plan.run.sourceHash
          )
        )
        val serialized = result.render()
        require(
          serialized.contains(edge.properties("supportingWorkPointer").str) &&
            serialized.contains("supportingWorkIds"),
          "Neptune readback omitted evidence or supported works"
        )
        result
      }
      .getOrElse(
        throw StorageFailure(
          "MissingGraphProbe",
          "synthetic plan needs a coauthor evidence edge",
          false
        )
      )

    val vectors = new S3VectorsAdapter(
      vectorTransport,
      new DynamoVectorIdentityRegistry(dynamo),
      resources.vectorBucketName,
      resources.indexes,
      new RetrySleeper { def sleepMillis(millis: Long): Unit = Thread.sleep(millis) },
      maxRecordsPerCall = scope.maxVectors
    )
    val vectorRecords = plan.vectorTexts.take(scope.maxVectors).map { candidate =>
      val manifest = objects
        .find(_.key == candidate.textObjectKey.value)
        .getOrElse(
          throw StorageFailure("MissingTextObject", candidate.textObjectKey.value, false)
        )
      val metadata = candidate.metadata(
        store.sourceReference(manifest, resources.bucketName),
        resources.indexes.find(_.name == candidate.index).get.modelVersion
      )
      val dim = resources.indexes.find(_.name == candidate.index).get.dimension
      val deterministic = Hashing.sha256(candidate.textHash + candidate.entityId)
      val values = Vector
        .tabulate(dim)(i => ((deterministic.charAt(i % deterministic.length).toInt % 101) / 101.0f))
      VectorRecord(candidate.index, candidate.vectorKey(metadata.modelVersion), values, metadata)
    }
    val vectorReport = vectors.write(vectorRecords)
    require(
      vectorReport.rejected.isEmpty && vectorReport.written + vectorReport.alreadyPresent == vectorRecords.size,
      "synthetic vector write had rejections"
    )
    val vectorRead = vectorRecords.headOption
      .map { record =>
        val hits = vectors.query(
          VectorQuery(
            record.index,
            record.vector,
            100,
            VectorFilter(documentType = Some(record.metadata.documentType))
          )
        )
        hits.exists(_.key == record.key)
      }
      .getOrElse(false)
    require(vectorRead, "S3 Vectors query did not return the synthetic record")
    require(objects.size + 1 <= scope.maxObjects, "AWS contract object budget exceeded")
    val csvAndAppRefs = Vector(
      graphManifest.vertexManifest,
      graphManifest.edgeManifest,
      SourceReference(
        s"s3://${resources.bucketName}/${existingAppManifest.key}",
        existingAppManifest.versionId,
        existingAppManifest.sha256,
        existingAppManifest.bytes
      )
    )
    val runManifestBytes = store.loadManifest(resources.bucketName, objects)
    val runManifest = store.put(
      VersionedObjectKey(S3Prefix.Logs, "phase7-run-manifest", plan.run.runId, "manifest.json"),
      runManifestBytes,
      plan.run,
      csvAndAppRefs
    )
    val manifestReadback = store.get(store.sourceReference(runManifest, resources.bucketName))
    require(
      manifestReadback.length.toLong == runManifest.bytes &&
        Hashing.sha256(manifestReadback) == runManifest.sha256,
      "run manifest readback failed"
    )
    objects :+= runManifest
    require(objects.size <= scope.maxObjects, "AWS contract object budget exceeded")
    AwsContractReceipt(
      objects.size,
      ddbCount,
      plan.neptuneVertices.size,
      plan.neptuneEdges.size,
      vectorRecords.size,
      guard.requestCount,
      AwsContractVerification(
        s3Readback =
          s3Bytes.length.toLong == sample.bytes && Hashing.sha256(s3Bytes) == sample.sha256,
        s3Duplicate = s3Duplicate,
        dynamoDuplicate = ddbCount == ddbItems.size,
        graphSourceVerified = sourceVerified,
        graphLoadSubmitted = taskId.nonEmpty,
        graphReadback =
          loadStatus == "LOAD_COMPLETED" && queryResult.render().contains("supportingWorkIds") &&
            queryResult.render().contains("supportingEvidenceIds"),
        vectorWriteReadback = vectorRead,
        provenanceComplete =
          plan.run.runId.nonEmpty && plan.run.sourceHash.matches("[0-9a-f]{64}") &&
            objects.forall(_.run == plan.run) && ddbItems.forall(item =>
              item.payload("provenance") == ContractJson.provenance(plan.run)
            ) &&
            vectorRecords.forall(_.metadata.run == plan.run)
      )
    )
  }
}
