package edu.uic.scholarchain.storage

import ujson.*

/** The Spark producer's canonical node_id is retained byte-for-byte as Neptune ~id. */
final case class GraphVertex(
    producerNodeId: String,
    label: String,
    properties: Map[String, Value],
    provenance: Option[RunProvenance] = None
) {
  require(producerNodeId.nonEmpty && label.nonEmpty)
  def elementId: String = producerNodeId
}
enum GraphRelation(val label: String) {
  case Authored extends GraphRelation("AUTHORED")
  case CoauthoredWith extends GraphRelation("COAUTHORED_WITH")
  case PublishedIn extends GraphRelation("PUBLISHED_IN")
  case AffiliatedWith extends GraphRelation("AFFILIATED_WITH")
  case HasTopic extends GraphRelation("HAS_TOPIC")
  case ResolvesTo extends GraphRelation("RESOLVES_TO")
  case DerivedFrom extends GraphRelation("DERIVED_FROM")
  case SupportedBy extends GraphRelation("SUPPORTED_BY")
}
final case class GraphEdge(
    id: String,
    from: String,
    to: String,
    relation: GraphRelation,
    properties: Map[String, Value] = Map.empty,
    supportingWorkIds: Vector[String] = Vector.empty,
    provenance: Option[RunProvenance] = None
) {
  require(id.nonEmpty && from.nonEmpty && to.nonEmpty)
  if (relation == GraphRelation.CoauthoredWith) {
    require(properties.contains("jointPublicationCount"))
    require(properties.contains("firstCollaborationYear"))
    require(properties.contains("lastCollaborationYear"))
    require(properties.contains("windowLabel"))
    require(properties.contains("supportingWorkPointer"))
    require(supportingWorkIds.nonEmpty)
    require(provenance.nonEmpty, "coauthor edge requires run/source/policy provenance")
  }
}

final case class NeptuneBulkManifest(
    sourcePrefix: String,
    region: String,
    loaderRoleArn: String,
    run: RunProvenance,
    vertexManifest: SourceReference,
    edgeManifest: SourceReference,
    applicationManifestKey: Option[String] = None
) {
  require(
    sourcePrefix.startsWith("s3://") && sourcePrefix.endsWith("/") &&
      region.nonEmpty && loaderRoleArn.startsWith("arn:")
  )
  require(
    sourcePrefix.matches(
      s"s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/graph/neptune-load/run_id=${run.runId}/content=[0-9a-f]{64}/"
    ),
    "Neptune load folder must be isolated by run and CSV content hash"
  )
  require(
    vertexManifest.uri.startsWith(sourcePrefix) && edgeManifest.uri.startsWith(sourcePrefix) &&
      vertexManifest.uri != edgeManifest.uri &&
      vertexManifest.versionId.nonEmpty && vertexManifest.versionId != "null" &&
      edgeManifest.versionId.nonEmpty && edgeManifest.versionId != "null" &&
      vertexManifest.uri.stripPrefix(sourcePrefix) == "vertices.csv" &&
      edgeManifest.uri.stripPrefix(sourcePrefix) == "edges.csv",
    "Neptune load folder must contain exactly the expected vertex and edge CSV references"
  )
  require(
    applicationManifestKey.forall(
      _.startsWith(
        s"graph/neptune-load-manifests/run_id=${run.runId}/"
      )
    ),
    "application manifest must use the separate run-scoped manifest prefix"
  )
}

final case class S3PrefixListing(objectUris: Vector[String], truncated: Boolean)

final case class S3ObjectRetention(mode: String, retainUntilEpochMillis: Long) {
  require(mode.nonEmpty && retainUntilEpochMillis > 0)
}

final case class S3LifecycleRule(
    prefix: Option[String],
    enabled: Boolean,
    expiresObjects: Boolean,
    expiresNoncurrentVersions: Boolean,
    deletesExpiredMarkers: Boolean
)

/** Read-only S3 governance observations used to seal Neptune's prefix-based loader input. */
trait S3LoadSealReader {
  def bucketPolicy(bucketName: String): Value
  def lifecycleRules(bucketName: String): Vector[S3LifecycleRule]
  def objectRetention(bucketName: String, key: String, versionId: String): Option[S3ObjectRetention]
}

/** Implementations issue exactly one ListObjectsV2 page (MaxKeys <= 3) and expose IsTruncated. They
  * must not follow continuation tokens; the verifier rejects a truncated page.
  */
trait S3PrefixLister { def listObjectUris(prefixUri: String, maxKeys: Int): S3PrefixListing }
trait S3ListObjectsRestApi { def listObjectsV2(request: Value): Value }

/** One-page ListObjectsV2 request adapter. It never follows a continuation token. */
final class S3PrefixListerApi(api: S3ListObjectsRestApi, bucketName: String)
    extends S3PrefixLister {
  require(bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
  def listObjectUris(prefixUri: String, maxKeys: Int): S3PrefixListing = {
    require(
      maxKeys >= 1 && maxKeys <= NeptuneCsvLoadArtifacts.maxObjects + 1,
      "S3 loader-prefix list is limited to three objects"
    )
    val bucketPrefix = s"s3://$bucketName/"
    require(
      prefixUri.startsWith(bucketPrefix) && prefixUri.endsWith("/"),
      "loader prefix must be an S3 folder URI in the configured bucket"
    )
    val response = api.listObjectsV2(
      Obj(
        "Bucket" -> bucketName,
        "Prefix" -> prefixUri.stripPrefix(bucketPrefix),
        "MaxKeys" -> maxKeys
      )
    )
    require(response.isInstanceOf[Obj], "S3 ListObjectsV2 response must be an object")
    require(
      response.obj.get("IsTruncated").exists(_.isInstanceOf[Bool]),
      "S3 ListObjectsV2 response must include IsTruncated"
    )
    val contents = response.obj
      .get("Contents")
      .collect { case values: Arr => values.value }
      .getOrElse(throw new IllegalArgumentException("S3 ListObjectsV2 Contents must be an array"))
    val keys = contents.map { item =>
      require(
        item.isInstanceOf[Obj] && item.obj.get("Key").exists(_.isInstanceOf[Str]),
        "S3 ListObjectsV2 object entry must contain a string Key"
      )
      item("Key").str
    }.toVector
    require(keys.size <= maxKeys, "S3 ListObjectsV2 returned more objects than requested")
    require(
      keys.distinct.size == keys.size && keys.forall(
        _.startsWith(prefixUri.stripPrefix(bucketPrefix))
      ),
      "S3 ListObjectsV2 response contains duplicate or out-of-prefix keys"
    )
    val next = response.obj.get("NextContinuationToken")
    require(
      next.isEmpty || response.obj.get("IsTruncated").contains(Bool(true)),
      "S3 listing returned a continuation token without truncation"
    )
    S3PrefixListing(
      keys.map(key => s"$bucketPrefix$key"),
      response.obj.get("IsTruncated").contains(Bool(true))
    )
  }
}
final class VerifiedNeptuneBulkSource private[storage] (
    val manifest: NeptuneBulkManifest,
    val requiredRetainUntilEpochMillis: Long,
    val verifiedAtEpochMillis: Long,
    val expiresAtEpochMillis: Long,
    private[storage] val bindingHash: String,
    private[storage] val sealFingerprint: String
) {
  private[storage] def requireFresh(now: Long): Unit = {
    require(
      verifiedAtEpochMillis > 0 && expiresAtEpochMillis > now &&
        requiredRetainUntilEpochMillis >= expiresAtEpochMillis &&
        bindingHash == NeptuneManifestJson.bindingHash(manifest, requiredRetainUntilEpochMillis) &&
        sealFingerprint.matches("[0-9a-f]{64}"),
      "Neptune source verification receipt is stale or malformed"
    )
  }
}

trait NeptuneLoadSourceVerifier {
  def verify(
      manifest: NeptuneBulkManifest,
      requiredRetainUntilEpochMillis: Long
  ): VerifiedNeptuneBulkSource

  def revalidate(source: VerifiedNeptuneBulkSource): VerifiedNeptuneBulkSource = {
    val current = verify(source.manifest, source.requiredRetainUntilEpochMillis)
    require(
      current.bindingHash == source.bindingHash &&
        current.sealFingerprint == source.sealFingerprint,
      "Neptune source verification no longer matches its receipt"
    )
    current
  }
}

/** Read-only verifier for Neptune's folder-based loader API. It checks exact current versions, full
  * content digests and the complete folder listing before submitting the folder to Neptune.
  */
final class S3NeptuneLoadSourceVerifier(
    objects: S3Transport,
    lister: S3PrefixLister,
    sealReader: S3LoadSealReader,
    bucketName: String,
    maxCsvBytes: Long,
    clock: () => Long = () => System.currentTimeMillis(),
    receiptLifetimeMillis: Long = 10000L
) extends NeptuneLoadSourceVerifier {
  require(
    bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]") && maxCsvBytes > 0 &&
      receiptLifetimeMillis > 0
  )
  require(maxCsvBytes <= NeptuneCsvLoadArtifacts.maxTotalBytes)
  override def revalidate(source: VerifiedNeptuneBulkSource): VerifiedNeptuneBulkSource = {
    source.requireFresh(clock())
    val current = verify(source.manifest, source.requiredRetainUntilEpochMillis)
    require(
      current.bindingHash == source.bindingHash &&
        current.sealFingerprint == source.sealFingerprint,
      "Neptune source verification no longer matches its receipt"
    )
    current
  }
  private def fail(message: String): Nothing =
    throw StorageFailure("NeptuneSourceUnsealed", message, false)

  private def key(uri: String): String = {
    val prefix = s"s3://$bucketName/"
    require(uri.startsWith(prefix), "Neptune CSV URI is outside the explicit source bucket")
    uri.substring(prefix.length)
  }
  private def sealPrefix(manifest: NeptuneBulkManifest, requiredUntil: Long, now: Long): String = {
    val prefixKey = manifest.sourcePrefix.stripPrefix(s"s3://$bucketName/")
    val expectedResource = s"arn:aws:s3:::$bucketName/$prefixKey*"
    val policy = sealReader.bucketPolicy(bucketName)
    val statements = policy match {
      case obj: Obj =>
        obj.obj.get("Statement") match {
          case Some(value: Arr) => value.value.toVector
          case Some(value: Obj) => Vector(value)
          case _                => fail("bucket policy has no valid Statement")
        }
      case _ => fail("bucket policy is not a JSON object")
    }
    def strings(value: Value): Set[String] = value match {
      case Str(value)                                              => Set(value)
      case values: Arr if values.value.forall(_.isInstanceOf[Str]) =>
        values.value.map(_.str).toSet
      case _ => Set.empty
    }
    val protectedActions = Set("s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion")
    val policySealsPrefix = statements.exists {
      case statement: Obj =>
        val actions = statement.obj.get("Action").map(strings).getOrElse(Set.empty)
        val resources = statement.obj.get("Resource").map(strings).getOrElse(Set.empty)
        val principal = statement.obj.get("Principal").exists {
          case Str("*")       => true
          case principal: Obj =>
            principal.obj.keySet == Set("AWS") && principal.obj.get("AWS").contains(Str("*"))
          case _ => false
        }
        statement.obj.get("Effect").contains(Str("Deny")) && principal &&
        !statement.obj.contains("Condition") && !statement.obj.contains("NotPrincipal") &&
        (actions.contains("s3:*") || protectedActions.subsetOf(actions)) &&
        resources.contains(expectedResource)
      case _ => false
    }
    if (!policySealsPrefix)
      fail("bucket policy lacks unconditional mutation denial for loader prefix")

    val lifecycleRules = sealReader.lifecycleRules(bucketName)
    if (lifecycleRules.exists(_.enabled))
      fail("dedicated sealed-source bucket must have no enabled lifecycle rules")

    val refs = Vector(manifest.vertexManifest, manifest.edgeManifest)
    val retentions = refs.map { ref =>
      val retention = sealReader
        .objectRetention(bucketName, key(ref.uri), ref.versionId)
        .getOrElse(fail(s"Object Lock retention is missing for ${ref.uri}"))
      if (
        retention.mode != "COMPLIANCE" || retention.retainUntilEpochMillis < requiredUntil ||
        retention.retainUntilEpochMillis <= now
      ) fail(s"Object Lock retention does not cover the Neptune load deadline for ${ref.uri}")
      Obj(
        "versionId" -> ref.versionId,
        "mode" -> retention.mode,
        "retainUntilEpochMillis" -> JsonNumbers.exactLong(retention.retainUntilEpochMillis)
      )
    }
    val lifecycleJson = Arr.from(
      lifecycleRules.map(rule =>
        Obj(
          "prefix" -> rule.prefix.map(Str(_)).getOrElse(Null),
          "enabled" -> Bool(rule.enabled),
          "expiresObjects" -> Bool(rule.expiresObjects),
          "expiresNoncurrentVersions" -> Bool(rule.expiresNoncurrentVersions),
          "deletesExpiredMarkers" -> Bool(rule.deletesExpiredMarkers)
        )
      )
    )
    CanonicalJson.sha256(
      Obj(
        "policy" -> policy,
        "lifecycleRules" -> lifecycleJson,
        "retentions" -> Arr.from(retentions)
      )
    )
  }

  def verify(
      manifest: NeptuneBulkManifest,
      requiredRetainUntilEpochMillis: Long
  ): VerifiedNeptuneBulkSource = {
    val now = clock()
    if (requiredRetainUntilEpochMillis <= now || requiredRetainUntilEpochMillis <= 0)
      fail("required Neptune source retention deadline is not in the future")
    val refs = Vector(manifest.vertexManifest, manifest.edgeManifest)
    require(
      refs.forall(_.uri.startsWith(manifest.sourcePrefix)),
      "Neptune CSV is outside the loader folder"
    )
    require(
      refs.map(_.uri).distinct.size == 2,
      "Neptune loader requires exactly two distinct CSV objects"
    )
    require(refs.map(_.bytes).sum <= maxCsvBytes, "Neptune CSV bytes exceed bounded loader limit")
    val sealFingerprint = sealPrefix(manifest, requiredRetainUntilEpochMillis, now)
    val listing =
      lister.listObjectUris(manifest.sourcePrefix, maxKeys = NeptuneCsvLoadArtifacts.maxObjects + 1)
    require(
      listing.objectUris.distinct.size == listing.objectUris.size,
      "Neptune loader listing contains duplicate object URIs"
    )
    require(
      !listing.truncated && listing.objectUris.size <= NeptuneCsvLoadArtifacts.maxObjects + 1,
      "Neptune loader source listing is truncated or exceeds the bounded probe"
    )
    require(
      listing.objectUris.sorted == refs.map(_.uri).sorted,
      "Neptune loader folder has missing or unexpected objects"
    )
    refs.foreach { ref =>
      val objectKey = key(ref.uri)
      val current = objects
        .head(objectKey)
        .getOrElse(
          throw StorageFailure("NeptuneSourceMissing", ref.uri, false)
        )
      require(
        current.versionId.nonEmpty && current.versionId != "null" &&
          current.versionId == ref.versionId && current.sha256 == ref.sha256 && current.bytes == ref.bytes,
        s"Neptune source reference is not the current immutable version: ${ref.uri}"
      )
      val bytes = objects.get(objectKey, ref.versionId)
      require(
        bytes.length.toLong == ref.bytes && Hashing.sha256(bytes) == ref.sha256,
        s"Neptune CSV failed exact-version SHA-256 verification: ${ref.uri}"
      )
    }
    val expiresAt = math.min(requiredRetainUntilEpochMillis, now + receiptLifetimeMillis)
    new VerifiedNeptuneBulkSource(
      manifest,
      requiredRetainUntilEpochMillis,
      now,
      expiresAt,
      NeptuneManifestJson.bindingHash(manifest, requiredRetainUntilEpochMillis),
      sealFingerprint
    )
  }
}

object NeptuneCsvLoadArtifacts {
  val maxObjects = 2
  val maxTotalBytes: Long = 32L * 1024 * 1024
  val retentionSafetyMarginMillis: Long = 5L * 60 * 1000

  final case class ExpectedSource(
      sourcePrefix: String,
      vertexKey: String,
      edgeKey: String,
      applicationManifestKey: String,
      vertexBytes: Array[Byte],
      edgeBytes: Array[Byte]
  )

  def renderExpected(prepared: PreparedStorageLoad, bucketName: String): ExpectedSource = {
    require(bucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
    val vertexCsv = NeptuneCsv.vertices(prepared.neptuneVertices)
    val graphNodeIds = prepared.neptuneVertices.map(_.elementId).toSet
    val workIds = prepared.neptuneVertices.filter(_.label == "Work").map(_.elementId).toSet
    val edgeCsv = NeptuneCsv.edges(prepared.neptuneEdges, graphNodeIds, workIds)
    val vertexBytes = vertexCsv.getBytes("UTF-8")
    val edgeBytes = edgeCsv.getBytes("UTF-8")
    require(
      vertexBytes.length.toLong + edgeBytes.length.toLong <= maxTotalBytes,
      "Neptune CSV artifacts exceed app total byte limit"
    )
    val contentHash = Hashing.sha256(Hashing.sha256(vertexBytes) + ":" + Hashing.sha256(edgeBytes))
    val prefix =
      s"s3://$bucketName/graph/neptune-load/run_id=${prepared.run.runId}/content=$contentHash/"
    ExpectedSource(
      prefix,
      s"graph/neptune-load/run_id=${prepared.run.runId}/content=$contentHash/vertices.csv",
      s"graph/neptune-load/run_id=${prepared.run.runId}/content=$contentHash/edges.csv",
      s"graph/neptune-load-manifests/run_id=${prepared.run.runId}/$contentHash.json",
      vertexBytes,
      edgeBytes
    )
  }

  def persist(
      store: VersionedObjectStore,
      bucketName: String,
      run: RunProvenance,
      region: String,
      loaderRoleArn: String,
      prepared: PreparedStorageLoad
  ): NeptuneBulkManifest = {
    require(prepared.run == run, "prepared graph and Neptune load run provenance differ")
    val expected = renderExpected(prepared, bucketName)
    val keyPrefix = s"graph/neptune-load/run_id=${run.runId}/"
    val vertex = store.put(
      VersionedObjectKey(
        S3Prefix.Graph,
        "neptune-load",
        run.runId,
        expected.vertexKey.stripPrefix(keyPrefix)
      ),
      expected.vertexBytes,
      run,
      Vector.empty
    )
    val edge = store.put(
      VersionedObjectKey(
        S3Prefix.Graph,
        "neptune-load",
        run.runId,
        expected.edgeKey.stripPrefix(keyPrefix)
      ),
      expected.edgeBytes,
      run,
      Vector.empty
    )
    val vertexRef = store.sourceReference(vertex, bucketName)
    val edgeRef = store.sourceReference(edge, bucketName)
    require(vertexRef.uri == expected.sourcePrefix + "vertices.csv")
    require(edgeRef.uri == expected.sourcePrefix + "edges.csv")
    val applicationKey = expected.applicationManifestKey
    NeptuneBulkManifest(
      expected.sourcePrefix,
      region,
      loaderRoleArn,
      run,
      vertexRef,
      edgeRef,
      Some(applicationKey)
    )
  }
}

object NeptuneCsv {
  val maxVertices: Int = 10000
  val maxEdges: Int = 20000
  val maxCsvBytes: Int = 16 * 1024 * 1024
  private val fixedNodeClasses = Set(
    "Researcher",
    "Work",
    "Venue",
    "Institution",
    "Topic",
    "Community",
    "Component",
    "ResearcherMetric",
    "IngestionRun"
  )
  private def csv(v: String): String = "\"" + v.replace("\"", "\"\"") + "\""
  private def scalar(v: Value): String = v match {
    case Str(s)              => csv(s)
    case Num(n) if n.isWhole => n.toLong.toString
    case Num(n)              => n.toString
    case Bool(b)             => b.toString
    case Null                => ""
    case _                   => csv(v.render())
  }
  private def cell(value: Option[Value]): String = value.map(scalar).getOrElse("")
  private def valueKind(value: Value): String = value match {
    case Str(_)              => "String"
    case Num(n) if n.isWhole => "Long"
    case _: Num              => "Double"
    case _: Bool             => "Boolean"
    case _                   => "String"
  }
  private def headerProperty(key: String, kind: String): String = {
    require(
      !key.contains(":") && key.matches("[A-Za-z][A-Za-z0-9_]*"),
      s"invalid graph property name: $key"
    )
    s"$key:$kind"
  }
  private def typedHeaders(
      keys: Vector[String],
      values: Vector[Map[String, Value]]
  ): Vector[String] =
    keys.map { key =>
      val types = values.flatMap(_.get(key)).filter(_ != Null).map(valueKind).distinct
      require(types.size <= 1, s"mixed graph property type for $key: ${types.mkString(",")}")
      headerProperty(key, types.headOption.getOrElse("String"))
    }

  def vertices(
      rows: Vector[GraphVertex],
      rowCap: Int = maxVertices,
      byteCap: Int = maxCsvBytes
  ): String = {
    require(rowCap > 0 && rowCap <= maxVertices && byteCap > 0 && byteCap <= maxCsvBytes)
    require(rows.size <= rowCap, s"vertex rows exceed local cap $rowCap")
    duplicateIds(rows.map(_.elementId), "vertex")
    rows.foreach(v =>
      require(fixedNodeClasses.contains(v.label), s"unsupported node class ${v.label}")
    )
    val properties = (rows.flatMap(_.properties.keys) ++
      (if (rows.exists(_.provenance.nonEmpty))
         Vector(
           "runId",
           "sourceSnapshot",
           "policyVersion",
           "sourceHash",
           "identityResolutionHash",
           "policyHash",
           "codeHash",
           "buildHash"
         )
       else Vector.empty)).distinct.sorted
    val propertyMaps = rows.map { v =>
      val runProps = v.provenance.toVector
        .flatMap(p =>
          Vector(
            "runId" -> Str(p.runId),
            "sourceSnapshot" -> Str(p.sourceSnapshot),
            "policyVersion" -> Str(p.policyVersion),
            "sourceHash" -> Str(p.sourceHash),
            "identityResolutionHash" -> Str(p.identityResolutionHash),
            "policyHash" -> Str(p.policyHash),
            "codeHash" -> Str(p.codeHash),
            "buildHash" -> Str(p.buildHash)
          )
        )
        .toMap
      v.properties ++ runProps
    }
    val kinds = typedHeaders(properties, propertyMaps)
    val header = (Vector("~id") ++ kinds ++ Vector("~label")).mkString(",")
    val out =
      (Vector(header) ++ rows.zip(propertyMaps).sortBy(_._1.elementId).map { case (v, props) =>
        (Vector(csv(v.elementId)) ++ properties
          .map(p => cell(props.get(p))) ++ Vector(csv(v.label))).mkString(",")
      }).mkString("\n") + "\n"
    require(out.getBytes("UTF-8").length <= byteCap, s"vertex CSV exceeds local byte cap $byteCap")
    out
  }

  def edges(
      rows: Vector[GraphEdge],
      vertices: Set[String],
      supportedWorks: Set[String],
      rowCap: Int = maxEdges,
      byteCap: Int = maxCsvBytes
  ): String = {
    require(rowCap > 0 && rowCap <= maxEdges && byteCap > 0 && byteCap <= maxCsvBytes)
    require(rows.size <= rowCap, s"edge rows exceed local cap $rowCap")
    duplicateIds(rows.map(_.id), "edge")
    rows.foreach { e =>
      require(
        vertices.contains(e.from) && vertices.contains(e.to),
        s"edge ${e.id} has missing endpoint"
      )
      e.supportingWorkIds.foreach(id =>
        require(supportedWorks.contains(id), s"edge ${e.id} has unsupported work $id")
      )
      if (e.relation == GraphRelation.CoauthoredWith) {
        val first = e.properties("firstCollaborationYear").num.toInt
        val last = e.properties("lastCollaborationYear").num.toInt
        require(first <= last, s"edge ${e.id} has inverted collaboration years")
        val count = e.properties("jointPublicationCount").num.toLong
        require(count == e.supportingWorkIds.distinct.size, s"edge ${e.id} support count mismatch")
      }
    }
    val allProperties = (rows.flatMap(_.properties.keys) ++
      (if (rows.exists(_.provenance.nonEmpty))
         Vector(
           "runId",
           "sourceSnapshot",
           "policyVersion",
           "sourceHash",
           "identityResolutionHash",
           "policyHash",
           "codeHash",
           "buildHash",
           "windowStart",
           "windowEnd"
         )
       else Vector.empty) ++
      (if (rows.exists(_.relation == GraphRelation.CoauthoredWith)) Vector("supportingWorkIds")
       else Vector.empty)).distinct.sorted
    val propertyMaps = rows.map { e =>
      val provenanceProps = e.provenance.toVector.flatMap { p =>
        Vector(
          "runId" -> Str(p.runId),
          "sourceSnapshot" -> Str(p.sourceSnapshot),
          "policyVersion" -> Str(p.policyVersion),
          "sourceHash" -> Str(p.sourceHash),
          "identityResolutionHash" -> Str(p.identityResolutionHash),
          "policyHash" -> Str(p.policyHash),
          "codeHash" -> Str(p.codeHash),
          "buildHash" -> Str(p.buildHash)
        ) ++
          p.windowStart.map(v => "windowStart" -> Num(v)).toVector ++
          p.windowEnd.map(v => "windowEnd" -> Num(v)).toVector
      }.toMap
      e.properties ++ provenanceProps ++ (if (e.relation == GraphRelation.CoauthoredWith)
                                            Map(
                                              "supportingWorkIds" -> Str(
                                                Arr
                                                  .from(
                                                    e.supportingWorkIds.distinct.sorted.map(Str(_))
                                                  )
                                                  .render()
                                              )
                                            )
                                          else Map.empty)
    }
    val headers = typedHeaders(allProperties, propertyMaps)
    val header = (Vector("~id", "~from", "~to") ++ headers ++ Vector("~label")).mkString(",")
    val out = (Vector(header) ++ rows.zip(propertyMaps).sortBy(_._1.id).map { case (e, props) =>
      (Vector(csv(e.id), csv(e.from), csv(e.to)) ++ allProperties.map(p => cell(props.get(p))) ++
        Vector(csv(e.relation.label))).mkString(",")
    }).mkString("\n") + "\n"
    require(out.getBytes("UTF-8").length <= byteCap, s"edge CSV exceeds local byte cap $byteCap")
    out
  }

  private def duplicateIds(ids: Vector[String], kind: String): Unit =
    require(ids.distinct.size == ids.size, s"duplicate $kind ID")
}

object NeptuneQueries {
  val collaborators =
    "MATCH (a:Researcher)-[r:COAUTHORED_WITH]-(b:Researcher) WHERE id(a) = $researcherId AND r.windowLabel = $windowLabel AND r.runId = $runId AND r.sourceHash = $sourceHash RETURN id(b) AS researcherId ORDER BY researcherId LIMIT 100"
  val path =
    "MATCH p=(a:Researcher)-[rs:COAUTHORED_WITH*1..4]-(b:Researcher) WHERE id(a) = $sourceId AND id(b) = $targetId AND all(r IN rs WHERE r.windowLabel = $windowLabel AND r.runId = $runId AND r.sourceHash = $sourceHash) RETURN [n IN nodes(p) | id(n)] AS researcherIds ORDER BY length(p) LIMIT 100"
  val edgeEvidence =
    "MATCH (a:Researcher)-[r:COAUTHORED_WITH]-(b:Researcher) WHERE id(a) = $sourceId AND id(b) = $targetId AND r.windowLabel = $windowLabel AND r.runId = $runId AND r.sourceHash = $sourceHash RETURN id(b) AS researcherId, r.jointPublicationCount AS jointPublicationCount, r.supportingEvidenceIds AS supportingEvidenceIds, r.supportingWorkIds AS supportingWorkIds, r.supportingWorkPointer AS supportingWorkPointer, r.identityResolutionHash AS identityResolutionHash, r.policyHash AS policyHash, r.codeHash AS codeHash, r.buildHash AS buildHash LIMIT 1"

  /** Keyset paging uses static LIMIT because Neptune openCypher does not support non-static
    * LIMIT/SKIP.
    */
  val adjacency =
    "MATCH (a:Researcher)-[r:COAUTHORED_WITH]-(b:Researcher) WHERE id(a) = $researcherId AND id(b) > $afterId AND r.windowLabel = $windowLabel AND r.runId = $runId AND r.sourceHash = $sourceHash OPTIONAL MATCH (a)-[aa:AUTHORED]->(w:Work)<-[ab:AUTHORED]-(b) WHERE aa.runId = $runId AND ab.runId = $runId AND w.publicationYear >= $windowStart AND w.publicationYear <= $windowEnd RETURN id(b) AS researcherId, r.jointPublicationCount AS jointPublicationCount, r.firstCollaborationYear AS firstYear, r.lastCollaborationYear AS lastYear, collect(CASE WHEN w IS NULL THEN null ELSE {workId: id(w), year: w.publicationYear} END) AS publications ORDER BY researcherId LIMIT 101"
  val researchers =
    "MATCH (n:Researcher) WHERE id(n) > $afterId AND n.runId = $runId AND n.sourceHash = $sourceHash RETURN id(n) AS researcherId ORDER BY researcherId LIMIT 101"
  val allowlist = Set(collaborators, path, edgeEvidence, adjacency, researchers)
  def parameterNames(query: String): Set[String] = query match {
    case q if q == collaborators => Set("researcherId", "windowLabel", "runId", "sourceHash")
    case q if q == path         => Set("sourceId", "targetId", "windowLabel", "runId", "sourceHash")
    case q if q == edgeEvidence => Set("sourceId", "targetId", "windowLabel", "runId", "sourceHash")
    case q if q == adjacency    =>
      Set(
        "researcherId",
        "afterId",
        "windowLabel",
        "runId",
        "sourceHash",
        "windowStart",
        "windowEnd"
      )
    case q if q == researchers => Set("afterId", "runId", "sourceHash")
    case _                     => Set.empty
  }
}

trait NeptuneLoadTransport {
  def submitBulkLoad(manifest: Value): String

  /** Performs one loader status request; callers own bounded polling and timeout policy. */
  def getLoadStatus(taskId: String): String
}
trait NeptuneQueryTransport {
  def executeReadOnlyOpenCypher(query: String, parameters: Value): Value
}

object NeptuneManifestJson {
  def source(ref: SourceReference): Value = {
    require(SourceReference.validS3Uri(ref.uri), "Neptune source references must point to S3")
    Obj(
      "uri" -> ref.uri,
      "versionId" -> ref.versionId,
      "sha256" -> ref.sha256,
      "bytes" -> JsonNumbers.exactLong(ref.bytes)
    )
  }

  private[storage] def bindingHash(
      manifest: NeptuneBulkManifest,
      requiredRetainUntilEpochMillis: Long
  ): String =
    CanonicalJson.sha256(
      Obj(
        "sourcePrefix" -> manifest.sourcePrefix,
        "region" -> manifest.region,
        "loaderRoleArn" -> manifest.loaderRoleArn,
        "run" -> ContractJson.provenance(manifest.run),
        "vertexManifest" -> source(manifest.vertexManifest),
        "edgeManifest" -> source(manifest.edgeManifest),
        "applicationManifestKey" -> manifest.applicationManifestKey.map(Str(_)).getOrElse(Null),
        "requiredRetainUntilEpochMillis" -> JsonNumbers.exactLong(requiredRetainUntilEpochMillis)
      )
    )

  def parsePrepublished(
      value: Value,
      manifestKey: String,
      bucketName: String,
      expectedRun: RunProvenance,
      region: String,
      loaderRoleArn: String,
      expectedSource: NeptuneCsvLoadArtifacts.ExpectedSource
  ): NeptuneBulkManifest = {
    require(value.isInstanceOf[Obj], "prepublished Neptune manifest must be an object")
    val obj = value.obj
    val required = Set(
      "schemaVersion",
      "bucket",
      "run",
      "vertexManifest",
      "edgeManifest",
      "sourcePrefix",
      "applicationManifestKey"
    )
    require(obj.keySet == required, "prepublished Neptune manifest has an invalid schema")
    require(
      obj("schemaVersion") == Str("scholarchain.neptune-application-load.v1") &&
        obj("bucket") == Str(bucketName) && obj("run") == ContractJson.provenance(expectedRun) &&
        obj("sourcePrefix") == Str(expectedSource.sourcePrefix) &&
        manifestKey == expectedSource.applicationManifestKey &&
        obj("applicationManifestKey") == Str(manifestKey),
      "prepublished Neptune manifest has different bucket, run, prefix, or key"
    )
    def parseSource(sourceValue: Value): SourceReference = {
      require(sourceValue.isInstanceOf[Obj], "Neptune source reference must be an object")
      val sourceObj = sourceValue.obj
      require(
        sourceObj.keySet == Set("uri", "versionId", "sha256", "bytes") &&
          sourceObj("uri").isInstanceOf[Str] && sourceObj("versionId").isInstanceOf[Str] &&
          sourceObj("sha256").isInstanceOf[Str] && sourceObj("bytes").isInstanceOf[Num],
        "Neptune source reference fields are malformed"
      )
      val number = sourceObj("bytes").num
      require(
        number.isWhole && number >= 0 && number <= JsonNumbers.maxExactInteger.toDouble,
        "Neptune source byte length is not an exact nonnegative integer"
      )
      SourceReference(
        sourceObj("uri").str,
        sourceObj("versionId").str,
        sourceObj("sha256").str,
        number.toLong
      )
    }
    val vertex = parseSource(obj("vertexManifest"))
    val edge = parseSource(obj("edgeManifest"))
    require(
      vertex.uri == expectedSource.sourcePrefix + "vertices.csv" &&
        vertex.sha256 == Hashing.sha256(expectedSource.vertexBytes) &&
        vertex.bytes == expectedSource.vertexBytes.length.toLong &&
        edge.uri == expectedSource.sourcePrefix + "edges.csv" &&
        edge.sha256 == Hashing.sha256(expectedSource.edgeBytes) &&
        edge.bytes == expectedSource.edgeBytes.length.toLong,
      "prepublished Neptune CSV references do not match the local synthetic plan"
    )
    NeptuneBulkManifest(
      expectedSource.sourcePrefix,
      region,
      loaderRoleArn,
      expectedRun,
      vertex,
      edge,
      Some(manifestKey)
    )
  }
}

final class NeptuneBulkLoader(
    transport: NeptuneLoadTransport,
    verifier: NeptuneLoadSourceVerifier,
    clock: () => Long = () => System.currentTimeMillis()
) {
  def bulkManifest(m: NeptuneBulkManifest): Value = Obj(
    "source" -> m.sourcePrefix,
    "format" -> "csv",
    "region" -> m.region,
    "iamRoleArn" -> m.loaderRoleArn,
    "mode" -> "AUTO",
    "failOnError" -> true,
    "parallelism" -> "LOW",
    "queueRequest" -> true
  )
  def load(source: VerifiedNeptuneBulkSource): String = {
    source.requireFresh(clock())
    val verified = verifier.revalidate(source)
    verified.requireFresh(clock())
    require(
      verified.manifest == source.manifest &&
        verified.requiredRetainUntilEpochMillis == source.requiredRetainUntilEpochMillis &&
        verified.bindingHash == source.bindingHash &&
        verified.sealFingerprint == source.sealFingerprint,
      "Neptune source proof does not bind the requested manifest"
    )
    transport.submitBulkLoad(bulkManifest(verified.manifest))
  }
  def applicationManifest(m: NeptuneBulkManifest): Value = Obj(
    "schemaVersion" -> "scholarchain.neptune-application-load.v1",
    "bucket" -> m.vertexManifest.uri.drop(5).takeWhile(_ != '/'),
    "run" -> ContractJson.provenance(m.run),
    "vertexManifest" -> NeptuneManifestJson.source(m.vertexManifest),
    "edgeManifest" -> NeptuneManifestJson.source(m.edgeManifest),
    "sourcePrefix" -> m.sourcePrefix,
    "applicationManifestKey" -> m.applicationManifestKey.map(Str(_)).getOrElse(Null)
  )
  def persistApplicationManifest(
      store: VersionedObjectStore,
      bucketName: String,
      manifest: NeptuneBulkManifest
  ): S3ObjectManifest = {
    val keyPrefix = s"graph/neptune-load-manifests/run_id=${manifest.run.runId}/"
    val key = manifest.applicationManifestKey.getOrElse(
      throw StorageFailure("MissingApplicationManifestKey", manifest.sourcePrefix, false)
    )
    require(
      key.startsWith(keyPrefix),
      "Neptune application manifest must be outside the CSV load folder"
    )
    val objectKey = VersionedObjectKey(
      S3Prefix.Graph,
      "neptune-load-manifests",
      manifest.run.runId,
      key.stripPrefix(keyPrefix)
    )
    store.put(
      objectKey,
      applicationManifest(manifest).render().getBytes("UTF-8"),
      manifest.run,
      Vector(manifest.vertexManifest, manifest.edgeManifest)
    )
  }
}

final class NeptuneReadStore(transport: NeptuneQueryTransport, runtimeRoleName: String) {
  require(runtimeRoleName.nonEmpty)
  def query(template: String, params: Value): Value = {
    require(NeptuneQueries.allowlist.contains(template), "query template is not allowlisted")
    require(params.isInstanceOf[Obj], "openCypher parameters must be an object")
    val expected =
      if (template == NeptuneQueries.collaborators)
        Set("researcherId", "windowLabel", "runId", "sourceHash")
      else if (template == NeptuneQueries.adjacency)
        NeptuneQueries.parameterNames(template)
      else if (template == NeptuneQueries.researchers)
        NeptuneQueries.parameterNames(template)
      else if (template == NeptuneQueries.path || template == NeptuneQueries.edgeEvidence)
        Set("sourceId", "targetId", "windowLabel", "runId", "sourceHash")
      else throw new IllegalArgumentException("query template is not allowlisted")
    require(params.obj.keySet == expected, "openCypher parameter names do not match template")
    expected.foreach { key =>
      if key == "windowStart" || key == "windowEnd" then
        require(
          params(key).isInstanceOf[Num] && params(key).num.isWhole && params(key).num >= 0,
          s"openCypher parameter $key must be a nonnegative integer"
        )
      else if key == "afterId" then
        require(params(key).isInstanceOf[Str], "openCypher afterId must be a string")
      else
        require(
          params(key).isInstanceOf[Str] && params(key).str.nonEmpty,
          s"openCypher parameter $key must be a nonempty string"
        )
    }
    transport.executeReadOnlyOpenCypher(template, params)
  }
  def runtimeAccessPolicy: String =
    s"Role=$runtimeRoleName; allow read-only query API; deny update, delete, loader, and IAM mutation APIs"
}
