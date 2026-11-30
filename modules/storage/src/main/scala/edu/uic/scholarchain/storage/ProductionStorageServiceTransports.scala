package edu.uic.scholarchain.storage

import java.net.URI
import java.nio.charset.StandardCharsets
import java.time.Duration
import scala.util.control.NonFatal
import ujson.*

final case class ProductionStorageHttpScopeLimits(
    maxRequestBytes: Int,
    maxResponseBytes: Int,
    maxRequests: Int,
    maxBytes: Long,
    scopeTimeoutMillis: Long,
    perRequestTimeoutMillis: Long
) {
  require(maxRequestBytes > 0 && maxResponseBytes > 0 && maxRequests > 0 && maxBytes > 0)
  require(
    scopeTimeoutMillis > 0 && perRequestTimeoutMillis > 0 && perRequestTimeoutMillis <= scopeTimeoutMillis
  )
}

final class ProductionStorageServiceEndpoints private[storage] (
    val region: String,
    val s3: URI,
    val dynamo: URI,
    val vectors: URI,
    val neptune: URI,
    val bedrock: URI,
    private[storage] val loopbackTestMode: Boolean,
    val bedrockControlPlane: URI
) {
  require(region.matches("[a-z]{2}(-[a-z]+)+-[0-9]+"))
  private def clean(uri: URI): Boolean =
    uri.isAbsolute && uri.getUserInfo == null && uri.getQuery == null && uri.getFragment == null && Option(
      uri.getRawPath
    ).forall(_.isEmpty)
  private def loopback(uri: URI): Boolean = Set("127.0.0.1", "::1").contains(
    Option(uri.getHost).getOrElse("").toLowerCase(java.util.Locale.ROOT)
  )
  if (loopbackTestMode) {
    val all = Vector(s3, dynamo, vectors, neptune, bedrock, bedrockControlPlane)
    require(
      all.forall(uri => clean(uri) && uri.getScheme == "http" && uri.getPort > 0 && loopback(uri))
    )
  } else {
    require(
      Vector(s3, dynamo, vectors, neptune, bedrock, bedrockControlPlane).forall(uri =>
        clean(uri) && uri.getScheme == "https"
      )
    )
    require(
      s3.getHost == s"s3.$region.amazonaws.com" && dynamo.getHost == s"dynamodb.$region.amazonaws.com"
    )
    require(
      vectors.getHost == s"s3vectors.$region.api.aws" && bedrock.getHost == s"bedrock-runtime.$region.amazonaws.com" &&
        bedrockControlPlane.getHost == s"bedrock.$region.amazonaws.com"
    )
    require(
      Vector(s3, dynamo, vectors, bedrock, bedrockControlPlane).forall(uri =>
        uri.getPort == -1 || uri.getPort == 443
      )
    )
    val neptuneHost = Option(neptune.getHost).getOrElse("").toLowerCase(java.util.Locale.ROOT)
    require(neptuneHost.endsWith(s".$region.neptune.amazonaws.com") && neptune.getPort == 8182)
  }
}
object ProductionStorageServiceEndpoints {
  def aws(region: String, neptuneEndpoint: URI): ProductionStorageServiceEndpoints =
    new ProductionStorageServiceEndpoints(
      region,
      URI.create(s"https://s3.$region.amazonaws.com"),
      URI.create(s"https://dynamodb.$region.amazonaws.com"),
      URI.create(s"https://s3vectors.$region.api.aws"),
      neptuneEndpoint,
      URI.create(s"https://bedrock-runtime.$region.amazonaws.com"),
      loopbackTestMode = false,
      bedrockControlPlane = URI.create(s"https://bedrock.$region.amazonaws.com")
    )
  private[storage] def loopbackForTests(
      region: String,
      endpoint: URI
  ): ProductionStorageServiceEndpoints =
    new ProductionStorageServiceEndpoints(
      region,
      endpoint,
      endpoint,
      endpoint,
      endpoint,
      endpoint,
      loopbackTestMode = true,
      bedrockControlPlane = endpoint
    )
}

final case class ProductionStorageScopePolicy(
    physicalTables: Set[String],
    s3BucketPrefixes: Set[String],
    vectorBucketName: String,
    allowedVectorIndexes: Set[String],
    allowedModelIds: Set[String]
) {
  require(physicalTables.nonEmpty && physicalTables.forall(_.matches("[A-Za-z0-9_.-]{3,255}")))
  require(
    s3BucketPrefixes.nonEmpty && s3BucketPrefixes.forall(p => p.startsWith("/") && p.endsWith("/"))
  )
  require(vectorBucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
  require(allowedVectorIndexes == RequiredVectorIndexes.names.toSet)
  require(
    allowedModelIds.forall(id =>
      id != null && id.length <= 256 && id.matches("[A-Za-z0-9][A-Za-z0-9._:/-]*")
    )
  )
}

/** Produces fresh counters/deadlines for each bounded storage operation. Production needs an
  * explicit AWS signer and exchange factory; only the private test endpoint constructor permits
  * unsigned loopback protocol fixtures.
  */
final class ProductionStorageOperationScopeFactory private[storage] (
    private val endpoints: ProductionStorageServiceEndpoints,
    signer: Option[StorageHttpSigner],
    exchangeFactory: () => StorageHttpExchange,
    policy: ProductionStorageScopePolicy,
    limits: ProductionStorageHttpScopeLimits,
    clockMillis: () => Long
) {
  val region: String = endpoints.region
  val neptuneEndpoint: URI = endpoints.neptune
  val s3Endpoint: URI = endpoints.s3
  val vectorsEndpoint: URI = endpoints.vectors
  val bedrockEndpoint: URI = endpoints.bedrock
  val bedrockControlPlaneEndpoint: URI = endpoints.bedrockControlPlane
  val allowedModelIds: Set[String] = policy.allowedModelIds
  private[storage] val loopbackTestMode: Boolean = endpoints.loopbackTestMode
  require(endpoints.loopbackTestMode || signer.nonEmpty)
  require(exchangeFactory != null && policy != null)
  def open(): ProductionStorageOperationScope = {
    val deadline = Math.addExact(clockMillis(), limits.scopeTimeoutMillis)
    new ProductionStorageOperationScope(
      endpoints,
      signer,
      exchangeFactory(),
      policy,
      limits,
      deadline,
      clockMillis
    )
  }
  private[storage] def openUntil(deadlineEpochMillis: Long): ProductionStorageOperationScope = {
    val deadline =
      math.min(Math.addExact(clockMillis(), limits.scopeTimeoutMillis), deadlineEpochMillis)
    if (deadline <= clockMillis())
      throw StorageFailure("ContractDeadlineExceeded", "storage operation deadline elapsed", false)
    new ProductionStorageOperationScope(
      endpoints,
      signer,
      exchangeFactory(),
      policy,
      limits,
      deadline,
      clockMillis
    )
  }
}
object ProductionStorageOperationScopeFactory {
  def aws(
      region: String,
      neptuneEndpoint: URI,
      signer: StorageHttpSigner,
      exchangeFactory: () => StorageHttpExchange,
      policy: ProductionStorageScopePolicy,
      limits: ProductionStorageHttpScopeLimits,
      clockMillis: () => Long = () => System.currentTimeMillis()
  ): ProductionStorageOperationScopeFactory = {
    require(signer != null && exchangeFactory != null)
    new ProductionStorageOperationScopeFactory(
      ProductionStorageServiceEndpoints.aws(region, neptuneEndpoint),
      Some(signer),
      exchangeFactory,
      policy,
      limits,
      clockMillis
    )
  }
  private[storage] def loopbackForTests(
      region: String,
      endpoint: URI,
      exchangeFactory: () => StorageHttpExchange,
      policy: ProductionStorageScopePolicy,
      limits: ProductionStorageHttpScopeLimits,
      clockMillis: () => Long = () => System.currentTimeMillis()
  ): ProductionStorageOperationScopeFactory =
    new ProductionStorageOperationScopeFactory(
      ProductionStorageServiceEndpoints.loopbackForTests(region, endpoint),
      None,
      exchangeFactory,
      policy,
      limits,
      clockMillis
    )
}

final class ProductionStorageOperationScope private[storage] (
    endpoints: ProductionStorageServiceEndpoints,
    signer: Option[StorageHttpSigner],
    exchange: StorageHttpExchange,
    policy: ProductionStorageScopePolicy,
    limits: ProductionStorageHttpScopeLimits,
    deadlineEpochMillis: Long,
    clockMillis: () => Long
) extends AutoCloseable {
  private val guard = new StorageCallGuard(
    limits.maxRequests,
    limits.maxBytes,
    deadlineEpochMillis,
    limits.perRequestTimeoutMillis,
    clockMillis
  )
  private def expected(service: String): URI = service match {
    case "s3"              => endpoints.s3
    case "dynamodb"        => endpoints.dynamo
    case "s3vectors"       => endpoints.vectors
    case "neptune-db"      => endpoints.neptune
    case "bedrock-runtime" => endpoints.bedrock
    case "bedrock"         => endpoints.bedrockControlPlane
    case _ => throw StorageFailure("UnsupportedService", "storage service is not configured", false)
  }
  private def readOnly(operation: StorageHttpOperation): Boolean = Set(
    StorageHttpOperation.S3HeadObject,
    StorageHttpOperation.S3GetObject,
    StorageHttpOperation.S3ListObjectsV2,
    StorageHttpOperation.S3GetBucketPolicy,
    StorageHttpOperation.S3GetBucketLifecycle,
    StorageHttpOperation.S3GetObjectRetention,
    StorageHttpOperation.DynamoGetItem,
    StorageHttpOperation.DynamoQuery,
    StorageHttpOperation.VectorsGetVectors,
    StorageHttpOperation.VectorsQueryVectors,
    StorageHttpOperation.NeptuneOpenCypherRead,
    StorageHttpOperation.BedrockGetFoundationModelAvailability
  ).contains(operation)
  private def checkPathAndResource(r: StorageHttpRequest): Unit = {
    val path = Option(r.uri.getRawPath).getOrElse("")
    r.operation match {
      case StorageHttpOperation.S3HeadObject | StorageHttpOperation.S3PutObject |
          StorageHttpOperation.S3GetObject =>
        require(
          policy.s3BucketPrefixes.exists(path.startsWith),
          "S3 path is outside configured bucket/prefix scope"
        )
        val expectedMethod =
          if (r.operation == StorageHttpOperation.S3HeadObject) "HEAD"
          else if (r.operation == StorageHttpOperation.S3GetObject) "GET"
          else "PUT"
        require(r.method == expectedMethod)
        if (r.operation == StorageHttpOperation.S3GetObject)
          require(
            Option(r.uri.getRawQuery).exists(_.startsWith("versionId=")) && !r.uri.getRawQuery
              .contains('&')
          )
        else require(r.uri.getRawQuery == null)
        require(r.resource.nonEmpty)
      case StorageHttpOperation.S3ListObjectsV2 =>
        require(path.endsWith("/") || path.count(_ == '/') == 1)
        val query = Option(r.uri.getRawQuery).getOrElse("")
        require(
          query.contains("list-type=2") && query.contains("max-keys=3") && policy.s3BucketPrefixes
            .exists(p =>
              query.contains("prefix=" + AwsHttpEncoding.encode(p.drop(p.indexOf('/', 1) + 1)))
            )
        )
      case StorageHttpOperation.S3GetBucketPolicy | StorageHttpOperation.S3GetBucketLifecycle =>
        require(
          r.uri.getRawQuery == (if (r.operation == StorageHttpOperation.S3GetBucketPolicy) "policy"
                                else "lifecycle")
        )
      case StorageHttpOperation.S3GetObjectRetention =>
        require(policy.s3BucketPrefixes.exists(path.startsWith))
      case StorageHttpOperation.DynamoPutItem | StorageHttpOperation.DynamoGetItem |
          StorageHttpOperation.DynamoQuery =>
        require(path == "/" && policy.physicalTables.contains(r.resource) && r.method == "POST")
        val body = ujson.read(new String(r.body, StandardCharsets.UTF_8))
        require(body.obj.get("TableName").contains(Str(r.resource)))
        val expectedTarget = r.operation match {
          case StorageHttpOperation.DynamoPutItem => "DynamoDB_20120810.PutItem"
          case StorageHttpOperation.DynamoGetItem => "DynamoDB_20120810.GetItem"
          case _                                  => "DynamoDB_20120810.Query"
        }
        require(
          r.headers.get("X-Amz-Target").contains(expectedTarget) && r.headers
            .get("Content-Type")
            .contains("application/x-amz-json-1.0")
        )
        if (
          r.operation == StorageHttpOperation.DynamoGetItem || r.operation == StorageHttpOperation.DynamoQuery
        )
          require(body.obj.get("ConsistentRead").contains(Bool(true)))
        if (r.operation == StorageHttpOperation.DynamoQuery)
          require(body.obj.get("Limit").exists {
            case Num(n) => n.isWhole && n >= 1 && n <= 100; case _ => false
          })
      case StorageHttpOperation.VectorsCreateBucket | StorageHttpOperation.VectorsCreateIndex =>
        throw StorageFailure(
          "ProvisioningDisabled",
          "runtime cannot create vector buckets or indexes",
          false
        )
      case StorageHttpOperation.VectorsPutVectors | StorageHttpOperation.VectorsGetVectors |
          StorageHttpOperation.VectorsQueryVectors =>
        require(path == (r.operation match {
          case StorageHttpOperation.VectorsPutVectors => "/PutVectors"
          case StorageHttpOperation.VectorsGetVectors => "/GetVectors"
          case _                                      => "/QueryVectors"
        }) && r.resource == policy.vectorBucketName)
        val body = ujson.read(new String(r.body, StandardCharsets.UTF_8))
        require(body.obj.get("vectorBucketName").contains(Str(policy.vectorBucketName)))
        require(
          body.obj
            .get("indexName")
            .exists(v => v.isInstanceOf[Str] && policy.allowedVectorIndexes.contains(v.str))
        )
      case StorageHttpOperation.NeptuneOpenCypherRead =>
        require(
          path == "/opencypher" && r.method == "POST" && r.resource == endpoints.neptune.getAuthority
        )
        val body = ujson.read(new String(r.body, StandardCharsets.UTF_8))
        require(
          body.obj
            .get("query")
            .exists(v => v.isInstanceOf[Str] && NeptuneQueries.allowlist.contains(v.str))
        )
        require(body.obj.get("parameters").exists(_.isInstanceOf[Str]))
      case StorageHttpOperation.BedrockInvokeModel =>
        require(
          r.resource == ProductionBedrockTitanV2EmbeddingProvider.modelId &&
            path == s"/model/${AwsHttpEncoding.encode(r.resource)}/invoke"
        )
        val body = ujson.read(new String(r.body, StandardCharsets.UTF_8))
        require(
          body
            .isInstanceOf[Obj] && body.obj.keySet == Set("inputText", "dimensions", "normalize") &&
            body("dimensions") == Num(512) && body("normalize") == Bool(true) && body("inputText")
              .isInstanceOf[Str]
        )
      case StorageHttpOperation.BedrockConverse =>
        require(
          policy.allowedModelIds.contains(
            r.resource
          ) && path == s"/model/${AwsHttpEncoding.encode(r.resource)}/converse"
        )
      case StorageHttpOperation.BedrockGetFoundationModelAvailability =>
        require(
          policy.allowedModelIds.contains(r.resource) &&
            FoundationModelAvailabilityRequest.supportedModelId(r.resource) &&
            path == s"/foundation-model-availability/${AwsHttpEncoding.encode(r.resource)}" &&
            r.method == "GET" && r.body.isEmpty &&
            r.headers.get("Accept").contains("application/json")
        )
      case _ =>
        throw StorageFailure("UnsupportedOperation", "storage operation is not configured", false)
    }
  }
  def send(request: StorageHttpRequest): StorageHttpResponse = {
    val uri = request.uri
    val endpoint = expected(request.operation.service)
    require(
      uri.isAbsolute && uri.getScheme == endpoint.getScheme && uri.getHost == endpoint.getHost && uri.getPort == endpoint.getPort
    )
    require(
      uri.getUserInfo == null && uri.getFragment == null &&
        (uri.getRawQuery == null || Set(
          StorageHttpOperation.S3GetObject,
          StorageHttpOperation.S3ListObjectsV2,
          StorageHttpOperation.S3GetBucketPolicy,
          StorageHttpOperation.S3GetBucketLifecycle,
          StorageHttpOperation.S3GetObjectRetention
        ).contains(request.operation))
    )
    require(
      uri.normalize().getRawPath == uri.getRawPath && !Option(uri.getRawPath)
        .getOrElse("")
        .contains("\\")
    )
    require(request.body.length <= limits.maxRequestBytes)
    require(
      request.headers.keys.forall(k =>
        !Set(
          "authorization",
          "host",
          "content-length",
          "cookie",
          "cookie2",
          "proxy-authorization",
          "x-amz-date",
          "x-amz-security-token",
          "x-amz-content-sha256"
        ).contains(k.toLowerCase(java.util.Locale.ROOT))
      )
    )
    checkPathAndResource(request)
    guard.addBytes(request.body.length.toLong)
    guard.request { permit =>
      permit.checkActive()
      val signed = signer match {
        case Some(value) => value.sign(request); case None if endpoints.loopbackTestMode => request;
        case _           => throw StorageFailure("SignerRequired", "AWS signing is required", false)
      }
      require(
        signed.operation == request.operation && signed.uri == request.uri && signed.resource == request.resource && signed.method == request.method && java.util.Arrays
          .equals(signed.body, request.body)
      )
      require(
        signed.headers.keys.forall(k =>
          !Set("cookie", "cookie2", "proxy-authorization", "proxy-authenticate", "proxy-connection")
            .contains(k.toLowerCase(java.util.Locale.ROOT))
        )
      )
      if (!endpoints.loopbackTestMode)
        require(
          signed.headers.keys.exists(_.equalsIgnoreCase("authorization")) && signed.headers.keys
            .exists(_.equalsIgnoreCase("x-amz-date"))
        )
      val responseLimit = math.min(limits.maxResponseBytes.toLong, guard.remainingBytes)
      val response = try exchange.send(signed, limits.perRequestTimeoutMillis, responseLimit)
      catch {
        case failure: StorageFailure =>
          throw StorageFailure(
            if (readOnly(request.operation)) failure.code else "HttpOutcomeUncertain",
            "storage request failed after dispatch",
            readOnly(request.operation),
            outcomeUncertain = !readOnly(request.operation)
          )
        case NonFatal(_) =>
          throw StorageFailure(
            if (readOnly(request.operation)) "HttpReadFailed" else "HttpOutcomeUncertain",
            "storage request failed after dispatch",
            readOnly(request.operation),
            outcomeUncertain = !readOnly(request.operation)
          )
      }
      require(response.body.length.toLong <= responseLimit)
      guard.addBytes(response.body.length.toLong)
      if (response.status >= 300 && response.status < 400)
        throw StorageFailure(
          "RedirectRejected",
          "storage redirects are disabled",
          false,
          outcomeUncertain = !readOnly(request.operation)
        )
      response
    }
  }
  def close(): Unit = {
    guard.close();
    exchange match { case closeable: AutoCloseable => closeable.close(); case _ => () }
  }
}

/** Thread-scoped Dynamo transport. Each Get/Put/Query receives a fresh request/byte/deadline guard
  * so a long-lived service does not exhaust a process-global request budget.
  */
final class ScopedProductionDynamoTransport(
    region: String,
    physicalTables: Map[String, String],
    signer: StorageHttpSigner,
    exchangeFactory: () => StorageHttpExchange,
    maxRequestBytes: Int = 1024 * 1024,
    maxResponseBytes: Int = 1024 * 1024,
    perRequestTimeoutMillis: Long = 5000L,
    scopeTimeoutMillis: Long = 10000L,
    clockMillis: () => Long = () => System.currentTimeMillis()
) extends DynamoTransport {
  require(
    signer != null && exchangeFactory != null && physicalTables.keySet == Set(
      "RunLedger",
      "EntityLinkCache",
      "QuerySession",
      "EvidenceBundle",
      "ArtifactRegistry"
    )
  )
  private def use[A](f: DynamoTransport => A): A = {
    val endpoints = ProductionStorageHttpEndpoints.aws(region)
    val exchange = exchangeFactory()
    val http = new ProductionBoundedStorageHttpClient(
      endpoints,
      Some(signer),
      exchange,
      maxRequestBytes,
      maxResponseBytes,
      1,
      Math.addExact(clockMillis(), scopeTimeoutMillis),
      perRequestTimeoutMillis,
      clockMillis
    )
    try f(new ProductionDynamoHttpTransport(http, endpoints, physicalTables))
    finally {
      http.close();
      exchange match { case closeable: AutoCloseable => closeable.close(); case _ => () }
    }
  }
  def putItem(request: Value): Unit = use(_.putItem(request))
  def getItem(request: Value): Option[Value] = use(_.getItem(request))
  override def queryItems(request: Value): Value = use(_.queryItems(request))
}

/** S3 REST mapping used by VersionedObjectStore. Bucket/prefix access is explicit, writes remain
  * If-None-Match conditional, and successful versions require returned immutable VersionId.
  */
trait StartupDeadlineS3RestApi extends S3RestApi {
  def getObjectUntil(
      bucket: String,
      key: String,
      versionId: String,
      deadlineEpochMillis: Long
  ): Array[Byte]
}

final class ProductionS3RestApi(
    scopes: ProductionStorageOperationScopeFactory,
    bucketName: String,
    allowedPrefixes: Set[String]
) extends StartupDeadlineS3RestApi {
  require(
    bucketName.matches(
      "[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"
    ) && allowedPrefixes.nonEmpty && allowedPrefixes.forall(p =>
      p.nonEmpty && !p.startsWith("/") && p.endsWith("/")
    )
  )
  private def uri(key: String): URI = {
    require(
      key.nonEmpty && !key.startsWith("/") && !key.contains("..") && !key.contains("\\") && !key
        .exists(_.isControl)
    )
    require(allowedPrefixes.exists(key.startsWith), "S3 key is outside configured prefix")
    scopes.s3Endpoint.resolve(s"/$bucketName/${AwsHttpEncoding.encode(key, preserveSlash = true)}")
  }
  private def scopesRegion: String = scopes.region
  private def use[A](f: ProductionStorageOperationScope => A): A = {
    val scope = scopes.open();
    try f(scope)
    finally scope.close()
  }
  def headObject(bucket: String, key: String): Option[Value] = {
    require(bucket == bucketName)
    use { scope =>
      val response = scope.send(
        StorageHttpRequest(
          StorageHttpOperation.S3HeadObject,
          uri(key),
          bucketName,
          Map.empty,
          Array.emptyByteArray
        )
      )
      if (response.status == 404) None
      else {
        AwsHttpEncoding.requireSuccess(response, "s3")
        Some(
          Obj(
            "VersionId" -> response.headers.getOrElse(
              "x-amz-version-id",
              throw StorageFailure("VersioningRequired", "S3 HEAD omitted version", false)
            ),
            "ContentLength" -> response.headers.getOrElse("content-length", "0").toDouble,
            "Metadata" -> Obj(
              "sha256" -> response.headers.getOrElse("x-amz-meta-sha256", ""),
              "contract-sha256" -> response.headers.getOrElse("x-amz-meta-contract-sha256", "")
            )
          )
        )
      }
    }
  }
  def putObject(
      bucket: String,
      key: String,
      headers: Map[String, String],
      metadata: Map[String, String],
      bytes: Array[Byte]
  ): PutObjectResult = {
    require(
      bucket == bucketName && headers
        .get("If-None-Match")
        .contains("*") && bytes.length <= 64 * 1024 * 1024
    )
    val allowedMetadata =
      Set("sha256", "contract-sha256", "run-id", "source-snapshot", "policy-version")
    require(
      metadata.keySet.subsetOf(allowedMetadata) && metadata
        .get("sha256")
        .exists(_.matches("[0-9a-f]{64}")) && metadata
        .get("contract-sha256")
        .exists(_.matches("[0-9a-f]{64}"))
    )
    use { scope =>
      val wireHeaders = Map("If-None-Match" -> "*") ++ metadata.map { case (k, v) =>
        s"x-amz-meta-$k" -> v
      }
      val response = scope.send(
        StorageHttpRequest(
          StorageHttpOperation.S3PutObject,
          uri(key),
          bucketName,
          wireHeaders,
          bytes
        )
      )
      AwsHttpEncoding.requireSuccess(response, "s3")
      PutObjectResult(
        response.headers.getOrElse("x-amz-version-id", ""),
        response.headers.get("x-amz-meta-sha256")
      )
    }
  }
  def getObject(bucket: String, key: String, versionId: String): Array[Byte] = {
    require(bucket == bucketName && versionId.nonEmpty && versionId != "null")
    use { scope =>
      val objectUri =
        URI.create(uri(key).toString + s"?versionId=${AwsHttpEncoding.encode(versionId)}")
      AwsHttpEncoding
        .requireSuccess(
          scope.send(
            StorageHttpRequest(
              StorageHttpOperation.S3GetObject,
              objectUri,
              bucketName,
              Map.empty,
              Array.emptyByteArray
            )
          ),
          "s3"
        )
        .body
    }
  }
  def getObjectUntil(
      bucket: String,
      key: String,
      versionId: String,
      deadlineEpochMillis: Long
  ): Array[Byte] = {
    require(bucket == bucketName && versionId.nonEmpty && versionId != "null")
    val objectUri =
      URI.create(uri(key).toString + s"?versionId=${AwsHttpEncoding.encode(versionId)}")
    val scope = scopes.openUntil(deadlineEpochMillis)
    try
      AwsHttpEncoding
        .requireSuccess(
          scope.send(
            StorageHttpRequest(
              StorageHttpOperation.S3GetObject,
              objectUri,
              bucketName,
              Map.empty,
              Array.emptyByteArray
            )
          ),
          "s3"
        )
        .body
    finally scope.close()
  }
}

final class ProductionNeptuneQueryTransport(
    scopes: ProductionStorageOperationScopeFactory,
    endpoint: URI
) extends NeptuneQueryTransport {
  private val permittedScheme = if (scopes.loopbackTestMode) "http" else "https"
  require(
    endpoint == scopes.neptuneEndpoint && endpoint.isAbsolute && endpoint.getScheme == permittedScheme &&
      (if (scopes.loopbackTestMode)
         Set("127.0.0.1", "::1").contains(endpoint.getHost) && endpoint.getPort > 0
       else endpoint.getPort == 8182) && endpoint.getUserInfo == null && Option(endpoint.getRawPath)
        .forall(_.isEmpty) &&
      endpoint.getRawQuery == null && endpoint.getFragment == null
  )
  def executeReadOnlyOpenCypher(query: String, parameters: Value): Value = {
    require(
      NeptuneQueries.allowlist.contains(query) && parameters.isInstanceOf[Obj] &&
        parameters.obj.keySet.toSet == NeptuneQueries.parameterNames(query)
    )
    val body = Obj("query" -> query, "parameters" -> CanonicalJson.render(parameters))
    val scope = scopes.open()
    try {
      val request = StorageHttpRequest(
        StorageHttpOperation.NeptuneOpenCypherRead,
        endpoint.resolve("/opencypher"),
        endpoint.getAuthority,
        Map("Content-Type" -> "application/json"),
        AwsHttpEncoding.jsonBody(body)
      )
      val response = AwsHttpEncoding.json(scope.send(request), "neptune-db")
      require(
        response.obj.get("results").exists(_.isInstanceOf[Arr]),
        "Neptune response lacks results"
      )
      response("results")
    } finally scope.close()
  }
}

final class ProductionS3VectorsRestApi(
    scopes: ProductionStorageOperationScopeFactory,
    vectorBucketName: String,
    allowedIndexes: Set[String]
) extends S3VectorsRestApi {
  require(
    vectorBucketName.matches(
      "[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"
    ) && allowedIndexes.nonEmpty && allowedIndexes.subsetOf(RequiredVectorIndexes.names.toSet)
  )
  private def send(operation: StorageHttpOperation, path: String, request: Value): Value = {
    require(request.obj.get("vectorBucketName").contains(Str(vectorBucketName)))
    request.obj
      .get("indexName")
      .foreach(v => require(v.isInstanceOf[Str] && allowedIndexes.contains(v.str)))
    val endpoint = scopes.vectorsEndpoint
    val scope = scopes.open()
    try {
      val response = scope.send(
        StorageHttpRequest(
          operation,
          endpoint.resolve(s"/$path"),
          vectorBucketName,
          Map("Content-Type" -> "application/json"),
          AwsHttpEncoding.jsonBody(request)
        )
      )
      if (operation == StorageHttpOperation.VectorsPutVectors) {
        AwsHttpEncoding.requireSuccess(response, "s3vectors"); Obj()
      } else AwsHttpEncoding.json(response, "s3vectors")
    } finally scope.close()
  }
  private def scopesRegion: String = scopes.region
  def createVectorBucket(request: Value): Unit =
    throw StorageFailure("ProvisioningDisabled", "runtime cannot create vector buckets", false)
  def createIndex(request: Value): Unit =
    throw StorageFailure("ProvisioningDisabled", "runtime cannot create vector indexes", false)
  def putVectors(request: Value): Unit = {
    send(StorageHttpOperation.VectorsPutVectors, "PutVectors", request); ()
  }
  def getVectors(request: Value): Value =
    send(StorageHttpOperation.VectorsGetVectors, "GetVectors", request)
  def queryVectors(request: Value): Value =
    send(StorageHttpOperation.VectorsQueryVectors, "QueryVectors", request)
}
