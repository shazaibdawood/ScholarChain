package edu.uic.scholarchain.storage

import java.net.{CookieHandler, Proxy, ProxySelector, SocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant}
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*
import ujson.*

/** Explicit endpoint selection. The HTTP-only factory is package-private and is reserved for
  * storage feature tests using a literal loopback address; production always requires AWS HTTPS.
  */
final class ProductionStorageHttpEndpoints private[storage] (
    val region: String,
    val dynamo: URI,
    val bedrock: URI,
    private[storage] val loopbackTestMode: Boolean,
    val bedrockControlPlane: URI
) {
  require(region.matches("[a-z]{2}(-[a-z]+)+-[0-9]+"))
  private def clean(uri: URI): Boolean =
    uri.isAbsolute && uri.getUserInfo == null && uri.getQuery == null && uri.getFragment == null && Set(
      null,
      ""
    ).contains(uri.getRawPath)
  if (loopbackTestMode) {
    require(clean(dynamo) && clean(bedrock) && clean(bedrockControlPlane))
    require(dynamo.getScheme == "http" && bedrock.getScheme == "http")
    require(bedrockControlPlane.getScheme == "http")
    require(loopback(dynamo.getHost) && loopback(bedrock.getHost))
    require(loopback(bedrockControlPlane.getHost))
    require(dynamo.getPort > 0 && bedrock.getPort > 0)
    require(bedrockControlPlane.getPort > 0)
  } else {
    require(clean(dynamo) && clean(bedrock) && clean(bedrockControlPlane))
    require(
      dynamo.getScheme == "https" && bedrock.getScheme == "https" && bedrockControlPlane.getScheme == "https"
    )
    require(
      dynamo.getHost == s"dynamodb.$region.amazonaws.com" && (dynamo.getPort == -1 || dynamo.getPort == 443)
    )
    require(
      bedrock.getHost == s"bedrock-runtime.$region.amazonaws.com" && (bedrock.getPort == -1 || bedrock.getPort == 443)
    )
    require(
      bedrockControlPlane.getHost == s"bedrock.$region.amazonaws.com" &&
        (bedrockControlPlane.getPort == -1 || bedrockControlPlane.getPort == 443)
    )
  }
  private def loopback(host: String): Boolean = Set("127.0.0.1", "::1", "localhost").contains(
    Option(host).getOrElse("").toLowerCase(java.util.Locale.ROOT)
  )
}
object ProductionStorageHttpEndpoints {
  def aws(region: String): ProductionStorageHttpEndpoints =
    new ProductionStorageHttpEndpoints(
      region,
      URI.create(s"https://dynamodb.$region.amazonaws.com"),
      URI.create(s"https://bedrock-runtime.$region.amazonaws.com"),
      loopbackTestMode = false,
      bedrockControlPlane = URI.create(s"https://bedrock.$region.amazonaws.com")
    )
  private[storage] def loopbackForTests(
      region: String,
      endpoint: URI
  ): ProductionStorageHttpEndpoints =
    new ProductionStorageHttpEndpoints(
      region,
      endpoint,
      endpoint,
      loopbackTestMode = true,
      bedrockControlPlane = endpoint
    )
}

/** Shared explicit bounded HTTP boundary for production DynamoDB and Bedrock Converse protocols.
  * There are deliberately zero automatic retries: even safe read retries remain an explicit
  * higher-level policy decision, while mutations and model invocations are never repeated here. Its
  * request/byte budget and deadline belong to one bounded service operation; create and close one
  * protocol bundle per operation instead of holding this budget across a server lifetime.
  */
final class ProductionBoundedStorageHttpClient(
    endpoints: ProductionStorageHttpEndpoints,
    signer: Option[StorageHttpSigner],
    exchange: StorageHttpExchange,
    maxRequestBytes: Int,
    maxResponseBytes: Int,
    maxRequests: Int,
    overallDeadlineEpochMillis: Long,
    perRequestTimeoutMillis: Long,
    clockMillis: () => Long = () => System.currentTimeMillis()
) extends AutoCloseable {
  require(maxRequestBytes > 0 && maxResponseBytes > 0 && maxRequests > 0)
  require(overallDeadlineEpochMillis > 0 && perRequestTimeoutMillis > 0)
  require(if (endpoints.loopbackTestMode) signer.forall(_ != null) else signer.nonEmpty)
  private val guard = new StorageCallGuard(
    maxRequests,
    maxRequestBytes.toLong + maxResponseBytes.toLong * maxRequests,
    overallDeadlineEpochMillis,
    perRequestTimeoutMillis,
    clockMillis
  )

  private def endpoint(service: String): URI = service match {
    case "dynamodb"        => endpoints.dynamo
    case "bedrock-runtime" => endpoints.bedrock
    case "bedrock"         => endpoints.bedrockControlPlane
    case _ => throw StorageFailure("UnsupportedService", "unsupported storage service", false)
  }
  private def safeRead(operation: StorageHttpOperation): Boolean =
    operation == StorageHttpOperation.DynamoGetItem || operation == StorageHttpOperation.DynamoQuery ||
      operation == StorageHttpOperation.BedrockGetFoundationModelAvailability
  private def sensitiveHeader(name: String): Boolean = Set(
    "authorization",
    "host",
    "content-length",
    "proxy-authorization",
    "proxy-authenticate",
    "proxy-connection",
    "cookie",
    "cookie2",
    "x-amz-date",
    "x-amz-security-token",
    "x-amz-content-sha256"
  ).contains(name.toLowerCase(java.util.Locale.ROOT))
  private def validateRequest(request: StorageHttpRequest): Unit = {
    val expected = endpoint(request.operation.service)
    require(request.method == request.operation.method, "HTTP method differs from fixed operation")
    require(request.uri.isAbsolute && request.uri.getScheme == expected.getScheme)
    require(request.uri.getHost == expected.getHost && request.uri.getPort == expected.getPort)
    require(request.uri.getUserInfo == null && request.uri.getFragment == null)
    require(
      request.uri.normalize().getRawPath == request.uri.getRawPath && !request.uri.getRawPath
        .contains("\\")
    )
    require(
      request.headers.keys.forall(k => !sensitiveHeader(k)),
      "caller cannot set signed or ambient headers"
    )
    require(request.body.length <= maxRequestBytes, "storage request exceeds byte bound")
    request.operation match {
      case StorageHttpOperation.DynamoPutItem | StorageHttpOperation.DynamoGetItem |
          StorageHttpOperation.DynamoQuery =>
        require(request.uri.getRawPath == "/" && request.resource.nonEmpty)
        require(request.headers.get("Content-Type").contains("application/x-amz-json-1.0"))
        val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
        require(body.obj.get("TableName").contains(Str(request.resource)))
        val target = request.operation match {
          case StorageHttpOperation.DynamoPutItem => "DynamoDB_20120810.PutItem"
          case StorageHttpOperation.DynamoGetItem => "DynamoDB_20120810.GetItem"
          case _                                  => "DynamoDB_20120810.Query"
        }
        require(request.headers.get("X-Amz-Target").contains(target))
      case StorageHttpOperation.BedrockInvokeModel =>
        require(request.resource == ProductionBedrockTitanV2EmbeddingProvider.modelId)
        require(
          request.uri.getRawPath == s"/model/${AwsHttpEncoding.encode(request.resource)}/invoke" && request.uri.getRawQuery == null
        )
        require(request.headers.get("Content-Type").contains("application/json"))
        val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
        require(
          body.isInstanceOf[Obj] && body.obj.keySet == Set("inputText", "dimensions", "normalize")
        )
        require(body("dimensions") == Num(512) && body("normalize") == Bool(true))
        require(body("inputText").isInstanceOf[Str] && body("inputText").str.nonEmpty)
      case StorageHttpOperation.BedrockConverse =>
        require(request.resource.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}"))
        val expectedPath = s"/model/${AwsHttpEncoding.encode(request.resource)}/converse"
        require(request.uri.getRawPath == expectedPath && request.uri.getRawQuery == null)
        require(request.headers.get("Content-Type").contains("application/json"))
        require(ujson.read(new String(request.body, StandardCharsets.UTF_8)).isInstanceOf[Obj])
      case StorageHttpOperation.BedrockGetFoundationModelAvailability =>
        require(FoundationModelAvailabilityRequest.supportedModelId(request.resource))
        val expectedPath =
          s"/foundation-model-availability/${AwsHttpEncoding.encode(request.resource)}"
        require(request.uri.getRawPath == expectedPath && request.uri.getRawQuery == null)
        require(request.body.isEmpty && request.headers.get("Accept").contains("application/json"))
      case _ =>
        throw StorageFailure(
          "UnsupportedOperation",
          "operation is outside production transport",
          false
        )
    }
  }

  def send(
      request: StorageHttpRequest,
      operationDeadlineEpochMillis: Long = Long.MaxValue
  ): StorageHttpResponse = {
    validateRequest(request)
    val deadline = math.min(overallDeadlineEpochMillis, operationDeadlineEpochMillis)
    val remaining = deadline - clockMillis()
    if (remaining <= 0)
      throw StorageFailure("ContractDeadlineExceeded", "storage request deadline elapsed", false)
    val timeout = math.min(perRequestTimeoutMillis, remaining)
    guard.addBytes(request.body.length.toLong)
    try
      guard.request { permit =>
        permit.checkActive()
        val signed = signer match {
          case Some(value)                        => value.sign(request)
          case None if endpoints.loopbackTestMode => request
          case None                               =>
            throw StorageFailure("SignerRequired", "production signing is required", false)
        }
        require(
          signed.operation == request.operation && signed.uri == request.uri && signed.method == request.method && signed.resource == request.resource && java.util.Arrays
            .equals(signed.body, request.body),
          "signer changed request semantics"
        )
        require(
          signed.headers.keys.forall(k =>
            !Set(
              "cookie",
              "cookie2",
              "proxy-authorization",
              "proxy-authenticate",
              "proxy-connection"
            ).contains(k.toLowerCase(java.util.Locale.ROOT))
          )
        )
        if (!endpoints.loopbackTestMode)
          require(
            signed.headers.keys.exists(_.equalsIgnoreCase("authorization")) && signed.headers.keys
              .exists(_.equalsIgnoreCase("x-amz-date")),
            "signed AWS headers are required"
          )
        permit.checkActive()
        val responseLimit = math.min(maxResponseBytes.toLong, guard.remainingBytes)
        require(responseLimit > 0, "storage response byte budget exhausted")
        val response = try exchange.send(signed, timeout, responseLimit)
        catch {
          case failure: StorageFailure =>
            throw StorageFailure(
              if (safeRead(request.operation)) failure.code else "HttpOutcomeUncertain",
              "bounded storage exchange failed after dispatch",
              safeRead(request.operation),
              outcomeUncertain = !safeRead(request.operation)
            )
          case scala.util.control.NonFatal(_) =>
            throw StorageFailure(
              if (safeRead(request.operation)) "HttpReadFailed" else "HttpOutcomeUncertain",
              "bounded storage exchange failed after dispatch",
              safeRead(request.operation),
              outcomeUncertain = !safeRead(request.operation)
            )
        }
        require(response.body.length.toLong <= responseLimit, "storage response exceeds byte bound")
        guard.addBytes(response.body.length.toLong)
        if (response.status >= 300 && response.status < 400)
          throw StorageFailure(
            "RedirectRejected",
            "storage redirects are disabled",
            false,
            outcomeUncertain = !safeRead(request.operation)
          )
        response
      }
    catch {
      case failure: StorageFailure        => throw failure
      case scala.util.control.NonFatal(_) =>
        throw StorageFailure(
          "StorageTransportFailed",
          "bounded storage request failed",
          safeRead(request.operation),
          outcomeUncertain = !safeRead(request.operation)
        )
    }
  }
  def close(): Unit = guard.close()
}

/** JDK exchange with explicit no-proxy/no-cookie/no-redirect behavior, no retry loop, a hard
  * request timeout, and a streaming response byte ceiling.
  */
final class ProductionJdkStorageHttpExchange(
    maxBodyBytes: Long,
    connectTimeoutMillis: Long
) extends StorageHttpExchange
    with AutoCloseable {
  require(maxBodyBytes > 0 && maxBodyBytes <= Int.MaxValue && connectTimeoutMillis > 0)
  require(
    System.getProperty("jdk.httpclient.disableRetryConnect") == "true" &&
      System.getProperty("jdk.httpclient.enableAllMethodRetry") == "false" &&
      System.getProperty("jdk.httpclient.redirects.retrylimit") == "1",
    "JDK retry-disable properties must be set before client construction"
  )
  private val noProxy = new ProxySelector {
    override def select(uri: URI): java.util.List[Proxy] = java.util.List.of(Proxy.NO_PROXY)
    override def connectFailed(uri: URI, address: SocketAddress, error: java.io.IOException): Unit =
      ()
  }
  private val noCookies = new CookieHandler {
    override def get(
        uri: URI,
        headers: java.util.Map[String, java.util.List[String]]
    ): java.util.Map[String, java.util.List[String]] = java.util.Map.of()
    override def put(uri: URI, headers: java.util.Map[String, java.util.List[String]]): Unit = ()
  }
  private val client = HttpClient
    .newBuilder()
    .connectTimeout(Duration.ofMillis(connectTimeoutMillis))
    .followRedirects(HttpClient.Redirect.NEVER)
    .proxy(noProxy)
    .cookieHandler(noCookies)
    .version(HttpClient.Version.HTTP_1_1)
    .build()
  def send(
      request: StorageHttpRequest,
      timeoutMillis: Long,
      maxResponseBodyBytes: Long
  ): StorageHttpResponse = {
    require(
      timeoutMillis > 0 && timeoutMillis <= connectTimeoutMillis && maxResponseBodyBytes > 0 && maxResponseBodyBytes <= maxBodyBytes
    )
    require(request.body.length.toLong <= maxBodyBytes)
    val builder = HttpRequest.newBuilder(request.uri).timeout(Duration.ofMillis(timeoutMillis))
    request.headers.foreach { case (name, value) =>
      val lower = name.toLowerCase(java.util.Locale.ROOT)
      require(
        !Set("connection", "expect", "upgrade", "proxy-authorization", "cookie", "cookie2")
          .contains(lower)
      )
      if (lower == "host")
        require(value.equalsIgnoreCase(request.uri.getAuthority), "signed Host differs from URI")
      else if (lower != "content-length") builder.header(name, value)
    }
    val publisher =
      if (request.body.isEmpty) HttpRequest.BodyPublishers.noBody()
      else HttpRequest.BodyPublishers.ofByteArray(request.body)
    val httpRequest = builder.method(request.method, publisher).build()
    val bodySubscriber = new AtomicReference[LimitedHttpBodySubscriber]()
    val future = client.sendAsync(
      httpRequest,
      (info: HttpResponse.ResponseInfo) => {
        val subscriber = new LimitedHttpBodySubscriber(maxResponseBodyBytes)
        bodySubscriber.set(subscriber)
        subscriber
      }
    )
    val response = try future.get(timeoutMillis, TimeUnit.MILLISECONDS)
    catch {
      case _: TimeoutException =>
        Option(bodySubscriber.get()).foreach(_.cancel()); future.cancel(true)
        throw StorageFailure(
          "HttpOutcomeUncertain",
          "HTTP request exceeded its deadline",
          true,
          outcomeUncertain = true
        )
      case _: InterruptedException =>
        Option(bodySubscriber.get()).foreach(_.cancel()); future.cancel(true);
        Thread.currentThread().interrupt()
        throw StorageFailure(
          "HttpOutcomeUncertain",
          "HTTP request was interrupted",
          true,
          outcomeUncertain = true
        )
      case e: ExecutionException =>
        Option(bodySubscriber.get()).foreach(_.cancel())
        e.getCause match {
          case failure: StorageFailure => throw failure
          case _                       =>
            throw StorageFailure(
              "HttpOutcomeUncertain",
              "HTTP exchange failed after dispatch",
              true,
              outcomeUncertain = true
            )
        }
    }
    StorageHttpResponse(
      response.statusCode(),
      response
        .headers()
        .map()
        .asScala
        .iterator
        .map { case (k, v) => k.toLowerCase(java.util.Locale.ROOT) -> v.asScala.mkString(",") }
        .toMap,
      response.body()
    )
  }
  def close(): Unit = ()
}

/** DynamoDB JSON protocol transport. Logical table names remain in source requests and are mapped
  * to exactly five explicitly supplied physical names at this boundary.
  */
final class ProductionDynamoHttpTransport(
    http: ProductionBoundedStorageHttpClient,
    endpoints: ProductionStorageHttpEndpoints,
    physicalTables: Map[String, String]
) extends DynamoTransport {
  private val logicalTables =
    Set("RunLedger", "EntityLinkCache", "QuerySession", "EvidenceBundle", "ArtifactRegistry")
  require(
    physicalTables.keySet == logicalTables && physicalTables.values.toSet.size == logicalTables.size
  )
  require(physicalTables.values.forall(_.matches("[A-Za-z0-9_.-]{3,255}")))
  private def physical(request: Value): (String, Value) = {
    require(request.obj.get("TableName").exists(_.isInstanceOf[Str]))
    val logical = request("TableName").str
    val table = physicalTables.getOrElse(
      logical,
      throw StorageFailure("UnknownDynamoTable", "logical table is not configured", false)
    )
    val wire = ujson.read(request.render())
    wire("TableName") = Str(table)
    table -> wire
  }
  private def target(operation: StorageHttpOperation): String = operation match {
    case StorageHttpOperation.DynamoPutItem => "DynamoDB_20120810.PutItem"
    case StorageHttpOperation.DynamoGetItem => "DynamoDB_20120810.GetItem"
    case StorageHttpOperation.DynamoQuery   => "DynamoDB_20120810.Query"
    case _ => throw StorageFailure("UnsupportedOperation", "not a DynamoDB operation", false)
  }
  private def send(operation: StorageHttpOperation, request: Value): Value = {
    val (table, wire) = physical(request)
    if (operation == StorageHttpOperation.DynamoGetItem)
      require(
        wire.obj.get("ConsistentRead").contains(Bool(true)),
        "Dynamo reads must be consistent"
      )
    if (operation == StorageHttpOperation.DynamoQuery) {
      val limit = wire.obj
        .get("Limit")
        .collect { case Num(n) if n.isWhole && n > 0 && n <= 100 => n.toInt }
        .getOrElse(0)
      require(limit > 0 && limit <= 100, "Dynamo query page must be bounded")
      require(
        wire.obj.get("ConsistentRead").contains(Bool(true)),
        "Dynamo queries must be consistent"
      )
    }
    val body = AwsHttpEncoding.jsonBody(wire)
    val response = http.send(
      StorageHttpRequest(
        operation,
        endpoints.dynamo.resolve("/"),
        table,
        Map("Content-Type" -> "application/x-amz-json-1.0", "X-Amz-Target" -> target(operation)),
        body
      )
    )
    if (operation == StorageHttpOperation.DynamoPutItem && response.status >= 500)
      throw StorageFailure(
        "DynamoOutcomeUncertain",
        "DynamoDB mutation returned a server error",
        true,
        outcomeUncertain = true
      )
    AwsHttpEncoding.json(response, "dynamodb")
  }
  def putItem(request: Value): Unit = { send(StorageHttpOperation.DynamoPutItem, request); () }
  def getItem(request: Value): Option[Value] = send(StorageHttpOperation.DynamoGetItem, request).obj
    .get("Item")
    .filter(_ != Null)
    .map(decodeItem)
  override def queryItems(request: Value): Value = {
    val response = send(StorageHttpOperation.DynamoQuery, request)
    val items = response.obj
      .get("Items")
      .collect { case arr: Arr => Arr.from(arr.arr.map(decodeItem)) }
      .getOrElse(Arr())
    val cursor =
      response.obj.getOrElse("LastEvaluatedKey", Null) // keep AV wire form for ExclusiveStartKey
    Obj("Items" -> items, "LastEvaluatedKey" -> cursor)
  }
  private def decodeItem(value: Value): Value = {
    require(value.isInstanceOf[Obj])
    Obj.from(value.obj.toVector.map { case (key, attribute) => key -> decodeAttribute(attribute) })
  }
  private def decodeAttribute(attribute: Value): Value = {
    require(
      attribute.isInstanceOf[Obj] && attribute.obj.size == 1,
      "malformed DynamoDB AttributeValue"
    )
    attribute.obj.head match {
      case ("S", Str(value)) => Str(value)
      case ("N", Str(value)) =>
        val n = BigDecimal(value)
        if (n.isWhole) {
          require(
            n.abs <= BigDecimal(JsonNumbers.maxExactInteger),
            "integer exceeds exact JSON range"
          )
          Num(n.toDouble)
        } else Num(n.toDouble)
      case ("BOOL", Bool(value)) => Bool(value)
      case ("NULL", Bool(true))  => Null
      case ("M", obj: Obj)       =>
        Obj.from(obj.obj.toVector.map { case (key, value) => key -> decodeAttribute(value) })
      case ("L", arr: Arr) => Arr.from(arr.arr.map(decodeAttribute))
      case other           =>
        throw StorageFailure(
          "MalformedDynamoAttribute",
          s"unsupported attribute type ${other._1}",
          false
        )
    }
  }
}

/** Explicit allowlisted Bedrock Converse transport. Provider request/reply JSON stays inside the
  * bounded HTTP boundary; any timeout or 5xx is surfaced as uncertain and never retried.
  */
final class ProductionBedrockConverseTransport(
    http: ProductionBoundedStorageHttpClient,
    endpoints: ProductionStorageHttpEndpoints,
    allowedModelIds: Set[String]
) extends ProductionGenerationTransport {
  require(
    allowedModelIds.nonEmpty && allowedModelIds.forall(id =>
      id != null && id.length <= 256 && id.matches("[A-Za-z0-9][A-Za-z0-9._:/-]*")
    )
  )
  def converse(modelId: String, payload: Value, deadline: Instant): Value = {
    require(allowedModelIds.contains(modelId), "model ID is not configured")
    require(payload.isInstanceOf[Obj] && deadline != null)
    val uri = endpoints.bedrock.resolve(s"/model/${AwsHttpEncoding.encode(modelId)}/converse")
    val request = StorageHttpRequest(
      StorageHttpOperation.BedrockConverse,
      uri,
      modelId,
      Map("Content-Type" -> "application/json"),
      AwsHttpEncoding.jsonBody(payload)
    )
    val response = http.send(request, deadline.toEpochMilli)
    if (response.status < 200 || response.status >= 300) {
      val definiteClientRejection = response.status >= 400 && response.status < 500
      throw StorageFailure(
        if (definiteClientRejection) s"BedrockHttp${response.status}"
        else "BedrockOutcomeUncertain",
        "Converse request did not complete successfully",
        retryable = false,
        outcomeUncertain = !definiteClientRejection
      )
    }
    try ujson.read(new String(response.body, StandardCharsets.UTF_8))
    catch {
      case _: Exception =>
        throw StorageFailure(
          "MalformedConverseResponse",
          "Converse returned invalid JSON",
          false,
          outcomeUncertain = true
        )
    }
  }
}

final case class ProductionStorageHttpLimits(
    maxRequestBytes: Int,
    maxResponseBytes: Int,
    maxRequests: Int,
    overallDeadlineEpochMillis: Long,
    perRequestTimeoutMillis: Long
) {
  require(maxRequestBytes > 0 && maxResponseBytes > 0 && maxRequests > 0)
  require(overallDeadlineEpochMillis > 0 && perRequestTimeoutMillis > 0)
}

final case class ProductionStorageProtocolTransports(
    http: ProductionBoundedStorageHttpClient,
    dynamo: ProductionDynamoHttpTransport,
    generation: ProductionBedrockConverseTransport
) extends AutoCloseable {
  def close(): Unit = http.close()
}

object ProductionStorageProtocolTransports {

  /** Public production factory: explicit region, physical table bindings, allowlisted models,
    * signer and JDK exchange are all supplied by the trusted service composition. No credential
    * provider, profile or endpoint discovery occurs here.
    */
  def create(
      region: String,
      physicalTables: Map[String, String],
      allowedModelIds: Set[String],
      signer: StorageHttpSigner,
      exchange: StorageHttpExchange,
      limits: ProductionStorageHttpLimits,
      clockMillis: () => Long = () => System.currentTimeMillis()
  ): ProductionStorageProtocolTransports = {
    require(signer != null && exchange != null)
    val endpoints = ProductionStorageHttpEndpoints.aws(region)
    val http = new ProductionBoundedStorageHttpClient(
      endpoints,
      Some(signer),
      exchange,
      limits.maxRequestBytes,
      limits.maxResponseBytes,
      limits.maxRequests,
      limits.overallDeadlineEpochMillis,
      limits.perRequestTimeoutMillis,
      clockMillis
    )
    ProductionStorageProtocolTransports(
      http,
      new ProductionDynamoHttpTransport(http, endpoints, physicalTables),
      new ProductionBedrockConverseTransport(http, endpoints, allowedModelIds)
    )
  }
}
