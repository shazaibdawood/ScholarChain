package edu.uic.scholarchain.storage

import java.io.ByteArrayInputStream
import java.net.URI
import java.nio.charset.StandardCharsets
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.Element
import ujson.*

/** Protocol adapters for the optional profile. Every request ends at BoundedHttpDispatcher. */
private[storage] final class AwsHttpClients(
    resources: AwsStorageTargets,
    tableNames: Map[String, String],
    dispatcher: BoundedHttpDispatcher
) {
  val clients: AwsStorageTransports = AwsStorageTransports(
    new S3ApiTransport(new AwsS3RestApi(dispatcher, resources), resources.bucketName),
    new AwsDynamoTransport(dispatcher, resources, tableNames),
    new S3VectorsApiTransport(new AwsVectorsRestApi(dispatcher, resources)),
    new AwsNeptuneLoadTransport(dispatcher, resources),
    new AwsNeptuneQueryTransport(dispatcher, resources),
    new S3PrefixListerApi(new AwsS3ListApi(dispatcher, resources), resources.bucketName),
    new AwsS3LoadSealReader(dispatcher, resources)
  )
}

private[storage] object AwsHttpEncoding {
  def utf8(value: String): Array[Byte] = value.getBytes(StandardCharsets.UTF_8)
  def encode(value: String, preserveSlash: Boolean = false): String =
    value
      .getBytes(StandardCharsets.UTF_8)
      .iterator
      .map { byte =>
        val n = byte & 0xff
        val c = n.toChar
        if (c.isLetterOrDigit && n < 128 || "-_.~".contains(c) || (preserveSlash && c == '/'))
          c.toString
        else f"%%$n%02X"
      }
      .mkString
  def request(
      operation: StorageHttpOperation,
      endpoint: URI,
      pathAndQuery: String,
      resource: String,
      body: Array[Byte],
      headers: Map[String, String] = Map.empty
  ): StorageHttpRequest =
    StorageHttpRequest(
      operation,
      URI.create(endpoint.toString.stripSuffix("/") + pathAndQuery),
      resource,
      headers,
      body
    )
  def jsonBody(value: Value): Array[Byte] = utf8(CanonicalJson.render(value))
  private val maxErrorBodyBytes = 16 * 1024
  private val knownDynamoErrors = Set(
    "ConditionalCheckFailedException",
    "ProvisionedThroughputExceededException",
    "ThrottlingException",
    "RequestLimitExceeded",
    "InternalServerError",
    "ServiceUnavailable"
  )
  private def parseDynamoType(raw: String): Option[String] = {
    val typeName = raw.takeWhile(_ != ':')
    val parts = typeName.split("#", -1)
    val validName = parts.lastOption.exists(knownDynamoErrors)
    val validPrefix = parts.length == 1 ||
      (parts.length == 2 && parts.head.matches("[A-Za-z0-9_.-]{1,200}"))
    Option.when(validName && validPrefix)(parts.last)
  }
  private def dynamoBodyCode(body: Array[Byte]): Option[String] =
    if (body.isEmpty || body.length > maxErrorBodyBytes) None
    else
      scala.util
        .Try(ujson.read(new String(body, StandardCharsets.UTF_8)))
        .toOption
        .filter(_.isInstanceOf[Obj])
        .flatMap(_.obj.get("__type"))
        .collect { case Str(raw) if raw.length <= 256 => raw }
        .flatMap(parseDynamoType)
  def requireSuccess(response: StorageHttpResponse, service: String): StorageHttpResponse = {
    if (response.status < 200 || response.status >= 300) {
      val headerCode = response.headers
        .get("x-amzn-errortype")
        .orElse(response.headers.get("x-amz-error-code"))
      val bodyCode = if (service == "s3" && response.body.nonEmpty) {
        TryXml.code(response.body)
      } else None
      val statusCode = response.status match {
        case 409 if service == "s3" => "ConditionalRequestConflict"
        case 412 if service == "s3" => "PreconditionFailed"
        case _                      => s"Http${response.status}"
      }
      val code = if (service == "dynamodb") {
        val fromHeader = headerCode.flatMap { raw =>
          parseDynamoType(raw.take(256))
        }
        fromHeader.orElse(dynamoBodyCode(response.body)).getOrElse {
          statusCode
        }
      } else headerCode.orElse(bodyCode).getOrElse(statusCode).takeWhile(_ != ':').split("#").last
      val failure = service match {
        case "s3" => AwsErrorMapping.s3(code, s"$service request returned HTTP ${response.status}")
        case "dynamodb" =>
          AwsErrorMapping.dynamo(code, s"$service request returned HTTP ${response.status}")
        case "s3vectors" =>
          AwsErrorMapping.vectors(code, s"$service request returned HTTP ${response.status}")
        case _ =>
          AwsErrorMapping.neptune(code, s"$service request returned HTTP ${response.status}")
      }
      throw failure
    }
    response
  }
  def json(response: StorageHttpResponse, service: String): Value =
    ujson.read(new String(requireSuccess(response, service).body, StandardCharsets.UTF_8))
  def xml(response: StorageHttpResponse, service: String): Element = {
    requireSuccess(response, service)
    TryXml.root(response.body)
  }
  def text(parent: Element, name: String): Option[String] = {
    val nodes = parent.getElementsByTagName(name)
    if (nodes.getLength == 0) None else Some(nodes.item(0).getTextContent)
  }
}
private[storage] object TryXml {
  def root(bytes: Array[Byte]): Element = {
    val factory = DocumentBuilderFactory.newInstance()
    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
    factory.setFeature("http://xml.org/sax/features/external-general-entities", false)
    factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false)
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "")
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "")
    factory.newDocumentBuilder().parse(new ByteArrayInputStream(bytes)).getDocumentElement
  }
  def code(bytes: Array[Byte]): Option[String] =
    try AwsHttpEncoding.text(root(bytes), "Code")
    catch { case _: Exception => None }
}
private[storage] final class AwsS3RestApi(
    dispatcher: BoundedHttpDispatcher,
    resources: AwsStorageTargets
) extends S3RestApi {
  private val endpoint = URI.create(s"https://s3.${resources.region}.amazonaws.com")
  private def path(bucket: String, key: String): String = {
    require(bucket == resources.bucketName)
    s"/$bucket/${AwsHttpEncoding.encode(key, preserveSlash = true)}"
  }
  def headObject(bucket: String, key: String): Option[Value] = {
    val request = AwsHttpEncoding.request(
      StorageHttpOperation.S3HeadObject,
      endpoint,
      path(bucket, key),
      bucket,
      Array.emptyByteArray
    )
    val response = dispatcher.dispatch(request)
    if (response.status == 404) None
    else {
      AwsHttpEncoding.requireSuccess(response, "s3")
      val headers = response.headers
      Some(
        Obj(
          "VersionId" -> headers.getOrElse(
            "x-amz-version-id",
            throw StorageFailure("VersioningRequired", "S3 HEAD omitted VersionId", false)
          ),
          "ContentLength" -> headers.getOrElse("content-length", "0").toDouble,
          "Metadata" -> Obj(
            "sha256" -> headers.getOrElse("x-amz-meta-sha256", ""),
            "contract-sha256" -> headers.getOrElse("x-amz-meta-contract-sha256", "")
          )
        )
      )
    }
  }
  def putObject(
      bucket: String,
      key: String,
      headers: Map[String, String],
      metadata: Map[String, String],
      bytes: Array[Byte]
  ): PutObjectResult = {
    require(headers.get("If-None-Match").contains("*"), "conditional S3 write is required")
    val signedHeaders = headers ++ metadata.map { case (name, value) =>
      s"x-amz-meta-$name" -> value
    }
    val response = dispatcher.dispatch(
      AwsHttpEncoding.request(
        StorageHttpOperation.S3PutObject,
        endpoint,
        path(bucket, key),
        bucket,
        bytes,
        signedHeaders
      )
    )
    AwsHttpEncoding.requireSuccess(response, "s3")
    PutObjectResult(
      response.headers.getOrElse("x-amz-version-id", ""),
      response.headers.get("x-amz-meta-sha256")
    )
  }
  def getObject(bucket: String, key: String, versionId: String): Array[Byte] = {
    require(versionId.nonEmpty && versionId != "null")
    val uri = path(bucket, key) + s"?versionId=${AwsHttpEncoding.encode(versionId)}"
    dispatcher.dispatch(
      AwsHttpEncoding.request(
        StorageHttpOperation.S3GetObject,
        endpoint,
        uri,
        bucket,
        Array.emptyByteArray
      )
    ) match {
      case response => AwsHttpEncoding.requireSuccess(response, "s3").body
    }
  }
}

private[storage] final class AwsS3ListApi(
    dispatcher: BoundedHttpDispatcher,
    resources: AwsStorageTargets
) extends S3ListObjectsRestApi {
  private val endpoint = URI.create(s"https://s3.${resources.region}.amazonaws.com")
  def listObjectsV2(request: Value): Value = {
    val bucket = request("Bucket").str
    val prefix = request("Prefix").str
    val maxKeys = request("MaxKeys").num.toInt
    require(bucket == resources.bucketName && maxKeys == 3)
    val query = s"list-type=2&max-keys=$maxKeys&prefix=${AwsHttpEncoding.encode(prefix)}"
    val response = dispatcher.dispatch(
      AwsHttpEncoding.request(
        StorageHttpOperation.S3ListObjectsV2,
        endpoint,
        s"/$bucket?$query",
        bucket,
        Array.emptyByteArray
      )
    )
    val root = AwsHttpEncoding.xml(response, "s3")
    val isTruncated = AwsHttpEncoding
      .text(root, "IsTruncated")
      .getOrElse(throw StorageFailure("MalformedS3List", "S3 listing omitted IsTruncated", false))
    val contents = root.getElementsByTagName("Contents")
    val keys = (0 until contents.getLength).map { index =>
      val item = contents.item(index).asInstanceOf[Element]
      Obj(
        "Key" -> AwsHttpEncoding
          .text(item, "Key")
          .getOrElse(throw StorageFailure("MalformedS3List", "listed object omitted key", false))
      )
    }
    Obj(
      "IsTruncated" -> isTruncated.equalsIgnoreCase("true"),
      "Contents" -> Arr.from(keys)
    )
  }
}

private[storage] final class AwsS3LoadSealReader(
    dispatcher: BoundedHttpDispatcher,
    resources: AwsStorageTargets
) extends S3LoadSealReader {
  private val endpoint = URI.create(s"https://s3.${resources.region}.amazonaws.com")
  private def dispatch(
      operation: StorageHttpOperation,
      pathAndQuery: String
  ): StorageHttpResponse = {
    dispatcher.dispatch(
      AwsHttpEncoding.request(
        operation,
        endpoint,
        pathAndQuery,
        resources.bucketName,
        Array.emptyByteArray
      )
    )
  }

  def bucketPolicy(bucketName: String): Value = {
    require(bucketName == resources.bucketName)
    AwsHttpEncoding.json(
      dispatch(StorageHttpOperation.S3GetBucketPolicy, s"/$bucketName?policy"),
      "s3"
    )
  }

  def lifecycleRules(bucketName: String): Vector[S3LifecycleRule] = {
    require(bucketName == resources.bucketName)
    val response = dispatch(StorageHttpOperation.S3GetBucketLifecycle, s"/$bucketName?lifecycle")
    if (
      response.status == 404 &&
      (response.headers.get("x-amz-error-code").contains("NoSuchLifecycleConfiguration") ||
        TryXml.code(response.body).contains("NoSuchLifecycleConfiguration"))
    ) Vector.empty
    else {
      val root = AwsHttpEncoding.xml(response, "s3")
      val nodes = root.getElementsByTagName("Rule")
      (0 until nodes.getLength).map { index =>
        val rule = nodes.item(index).asInstanceOf[Element]
        val status = AwsHttpEncoding
          .text(rule, "Status")
          .getOrElse(
            throw StorageFailure("MalformedLifecycle", "lifecycle rule omitted Status", false)
          )
        require(
          status == "Enabled" || status == "Disabled",
          "lifecycle rule has an unknown Status"
        )
        val prefix = Option(rule.getElementsByTagName("Filter").item(0))
          .flatMap(filter => AwsHttpEncoding.text(filter.asInstanceOf[Element], "Prefix"))
          .orElse(AwsHttpEncoding.text(rule, "Prefix"))
        val expirationNodes = rule.getElementsByTagName("Expiration")
        val noncurrentNodes = rule.getElementsByTagName("NoncurrentVersionExpiration")
        val expiredMarker = (0 until expirationNodes.getLength).exists { expirationIndex =>
          val expiration = expirationNodes.item(expirationIndex).asInstanceOf[Element]
          AwsHttpEncoding.text(expiration, "ExpiredObjectDeleteMarker").contains("true")
        }
        S3LifecycleRule(
          prefix,
          status == "Enabled",
          expirationNodes.getLength > 0,
          noncurrentNodes.getLength > 0,
          expiredMarker
        )
      }.toVector
    }
  }

  def objectRetention(
      bucketName: String,
      key: String,
      versionId: String
  ): Option[S3ObjectRetention] = {
    require(bucketName == resources.bucketName && versionId.nonEmpty && versionId != "null")
    require(key.nonEmpty && !key.startsWith("/") && !key.contains("..") && !key.contains("\\"))
    val uri = s"/${bucketName}/${AwsHttpEncoding.encode(key, preserveSlash = true)}" +
      s"?retention&versionId=${AwsHttpEncoding.encode(versionId)}"
    val response = dispatch(StorageHttpOperation.S3GetObjectRetention, uri)
    if (response.status == 404) None
    else {
      val root = AwsHttpEncoding.xml(response, "s3")
      val mode = AwsHttpEncoding
        .text(root, "Mode")
        .getOrElse(throw StorageFailure("MalformedRetention", "retention mode is missing", false))
      val date = AwsHttpEncoding
        .text(root, "RetainUntilDate")
        .getOrElse(throw StorageFailure("MalformedRetention", "retention date is missing", false))
      val retainedUntil = try java.time.Instant.parse(date).toEpochMilli
      catch {
        case _: Exception =>
          throw StorageFailure("MalformedRetention", "retention date is invalid", false)
      }
      Some(S3ObjectRetention(mode, retainedUntil))
    }
  }
}

private[storage] final class AwsDynamoTransport(
    dispatcher: BoundedHttpDispatcher,
    resources: AwsStorageTargets,
    tableNames: Map[String, String]
) extends DynamoTransport {
  private val endpoint = URI.create(s"https://dynamodb.${resources.region}.amazonaws.com")
  private def physical(request: Value): (String, Array[Byte]) = {
    val logical = request("TableName").str
    val table =
      tableNames.getOrElse(logical, throw StorageFailure("UnknownDynamoTable", logical, false))
    val wire = ujson.read(request.render())
    wire("TableName") = Str(table)
    table -> AwsHttpEncoding.jsonBody(wire)
  }
  private def send(operation: StorageHttpOperation, name: String, body: Array[Byte]): Value = {
    val target = operation match {
      case StorageHttpOperation.DynamoPutItem => "DynamoDB_20120810.PutItem"
      case _                                  => "DynamoDB_20120810.GetItem"
    }
    AwsHttpEncoding.json(
      dispatcher.dispatch(
        AwsHttpEncoding.request(
          operation,
          endpoint,
          "/",
          name,
          body,
          Map("Content-Type" -> "application/x-amz-json-1.0", "X-Amz-Target" -> target)
        )
      ),
      "dynamodb"
    )
  }
  def putItem(request: Value): Unit = {
    val (name, body) = physical(request)
    send(StorageHttpOperation.DynamoPutItem, name, body)
    ()
  }
  def getItem(request: Value): Option[Value] = {
    val (name, body) = physical(request)
    val response = send(StorageHttpOperation.DynamoGetItem, name, body)
    response.obj.get("Item").filter(_ != Null).map(decodeItem)
  }
  private def decodeItem(value: Value): Value =
    Obj.from(value.obj.toVector.map { case (name, attr) =>
      name -> decodeAttribute(attr)
    })
  private def decodeAttribute(value: Value): Value = {
    require(value.isInstanceOf[Obj] && value.obj.size == 1, "DynamoDB AttributeValue is malformed")
    value.obj.head match {
      case ("S", Str(s)) => Str(s)
      case ("N", Str(s)) =>
        val n = BigDecimal(s)
        if (n.isWhole) {
          require(
            n.abs <= BigDecimal(JsonNumbers.maxExactInteger),
            "DynamoDB integer exceeds exact JSON range"
          )
          Num(n.toDouble)
        } else Num(n.toDouble)
      case ("BOOL", Bool(b))       => Bool(b)
      case ("NULL", Bool(true))    => Null
      case ("M", objectValue: Obj) =>
        Obj.from(objectValue.obj.toVector.map { case (k, v) => k -> decodeAttribute(v) })
      case ("L", arrayValue: Arr) => Arr.from(arrayValue.arr.map(decodeAttribute))
      case other                  =>
        throw StorageFailure(
          "MalformedDynamoAttribute",
          s"unsupported value tag ${other._1}",
          false
        )
    }
  }
}

private[storage] final class AwsVectorsRestApi(
    dispatcher: BoundedHttpDispatcher,
    resources: AwsStorageTargets
) extends S3VectorsRestApi {
  private val endpoint = URI.create(s"https://s3vectors.${resources.region}.api.aws")
  private def send(operation: StorageHttpOperation, path: String, request: Value): Value = {
    require(request("vectorBucketName").str == resources.vectorBucketName)
    val response = dispatcher.dispatch(
      AwsHttpEncoding.request(
        operation,
        endpoint,
        s"/$path",
        resources.vectorBucketName,
        AwsHttpEncoding.jsonBody(request),
        Map("Content-Type" -> "application/json")
      )
    )
    AwsHttpEncoding.json(response, "s3vectors")
  }
  def createVectorBucket(request: Value): Unit = {
    send(StorageHttpOperation.VectorsCreateBucket, "CreateVectorBucket", request); ()
  }
  def createIndex(request: Value): Unit = {
    send(StorageHttpOperation.VectorsCreateIndex, "CreateIndex", request); ()
  }
  def putVectors(request: Value): Unit = {
    send(StorageHttpOperation.VectorsPutVectors, "PutVectors", request); ()
  }
  def getVectors(request: Value): Value =
    send(StorageHttpOperation.VectorsGetVectors, "GetVectors", request)
  def queryVectors(request: Value): Value =
    send(StorageHttpOperation.VectorsQueryVectors, "QueryVectors", request)
}

private[storage] final class AwsNeptuneLoadTransport(
    dispatcher: BoundedHttpDispatcher,
    resources: AwsStorageTargets
) extends NeptuneLoadTransport {
  private val endpoint = resources.neptuneEndpoint
  private def send(request: StorageHttpRequest): Value =
    AwsHttpEncoding.json(dispatcher.dispatch(request), "neptune-db")
  def submitBulkLoad(manifest: Value): String = {
    val response = send(
      AwsHttpEncoding.request(
        StorageHttpOperation.NeptuneStartLoader,
        endpoint,
        "/loader",
        resources.loaderRoleArn,
        AwsHttpEncoding.jsonBody(manifest),
        Map("Content-Type" -> "application/json")
      )
    )
    response("payload")("loadId").str
  }
  def getLoadStatus(taskId: String): String = {
    require(taskId.matches("[A-Za-z0-9-]{1,128}"))
    val response = send(
      AwsHttpEncoding.request(
        StorageHttpOperation.NeptuneLoaderStatus,
        endpoint,
        s"/loader/${AwsHttpEncoding.encode(taskId)}?details=false",
        endpoint.getAuthority,
        Array.emptyByteArray
      )
    )
    response("payload")("overallStatus")("status").str
  }
}

private[storage] final class AwsNeptuneQueryTransport(
    dispatcher: BoundedHttpDispatcher,
    resources: AwsStorageTargets
) extends NeptuneQueryTransport {
  private val endpoint = resources.neptuneEndpoint
  def executeReadOnlyOpenCypher(query: String, parameters: Value): Value = {
    require(
      NeptuneQueries.allowlist.contains(query),
      "Neptune query is not in the read-only allowlist"
    )
    require(parameters.isInstanceOf[Obj], "Neptune query parameters must be an object")
    val body = Obj("query" -> query, "parameters" -> CanonicalJson.render(parameters))
    val response = AwsHttpEncoding.json(
      dispatcher.dispatch(
        AwsHttpEncoding.request(
          StorageHttpOperation.NeptuneOpenCypherRead,
          endpoint,
          "/opencypher",
          endpoint.getAuthority,
          AwsHttpEncoding.jsonBody(body),
          Map("Content-Type" -> "application/json")
        )
      ),
      "neptune-db"
    )
    response("results")
  }
}
