package edu.uic.scholarchain.storage

import java.net.URI
import java.nio.charset.StandardCharsets
import ujson.{Bool, Obj, Str}

/** Closed set of wire operations permitted by the optional Phase 7 AWS contract profile. */
enum StorageHttpOperation(val service: String, val method: String) {
  case S3HeadObject extends StorageHttpOperation("s3", "HEAD")
  case S3PutObject extends StorageHttpOperation("s3", "PUT")
  case S3GetObject extends StorageHttpOperation("s3", "GET")
  case S3ListObjectsV2 extends StorageHttpOperation("s3", "GET")
  case S3GetBucketPolicy extends StorageHttpOperation("s3", "GET")
  case S3GetBucketLifecycle extends StorageHttpOperation("s3", "GET")
  case S3GetObjectRetention extends StorageHttpOperation("s3", "GET")
  case DynamoPutItem extends StorageHttpOperation("dynamodb", "POST")
  case DynamoGetItem extends StorageHttpOperation("dynamodb", "POST")
  case DynamoQuery extends StorageHttpOperation("dynamodb", "POST")
  case BedrockConverse extends StorageHttpOperation("bedrock-runtime", "POST")
  case BedrockInvokeModel extends StorageHttpOperation("bedrock-runtime", "POST")
  case BedrockGetFoundationModelAvailability extends StorageHttpOperation("bedrock", "GET")
  case SqsReceiveMessage extends StorageHttpOperation("sqs", "POST")
  case SqsChangeMessageVisibility extends StorageHttpOperation("sqs", "POST")
  case SqsDeleteMessage extends StorageHttpOperation("sqs", "POST")
  case SqsGetQueueAttributes extends StorageHttpOperation("sqs", "POST")
  case StepFunctionsStartExecution extends StorageHttpOperation("states", "POST")
  case StepFunctionsDescribeExecution extends StorageHttpOperation("states", "POST")
  case StepFunctionsDescribeStateMachine extends StorageHttpOperation("states", "POST")
  case VectorsCreateBucket extends StorageHttpOperation("s3vectors", "POST")
  case VectorsCreateIndex extends StorageHttpOperation("s3vectors", "POST")
  case VectorsPutVectors extends StorageHttpOperation("s3vectors", "POST")
  case VectorsGetVectors extends StorageHttpOperation("s3vectors", "POST")
  case VectorsQueryVectors extends StorageHttpOperation("s3vectors", "POST")
  case NeptuneStartLoader extends StorageHttpOperation("neptune-db", "POST")
  case NeptuneLoaderStatus extends StorageHttpOperation("neptune-db", "GET")
  case NeptuneOpenCypherRead extends StorageHttpOperation("neptune-db", "POST")
}

final case class StorageHttpRequest(
    operation: StorageHttpOperation,
    uri: URI,
    resource: String,
    headers: Map[String, String],
    body: Array[Byte]
) {
  def method: String = operation.method
  override def toString: String =
    s"StorageHttpRequest(operation=${operation.toString},resource=<redacted>,headers=<redacted>,bodyBytes=${body.length})"
}

final case class StorageHttpResponse(status: Int, headers: Map[String, String], body: Array[Byte]) {
  override def toString: String =
    s"StorageHttpResponse(status=$status,headers=<redacted>,bodyBytes=${body.length})"
}

final case class AwsStorageTargets(
    bucketName: String,
    vectorBucketName: String,
    region: String,
    loaderRoleArn: String,
    neptuneEndpoint: URI,
    indexes: Vector[VectorIndexConfig]
)

final case class AwsStorageTransports(
    s3: S3Transport,
    dynamo: DynamoTransport,
    vectors: S3VectorsTransport,
    neptuneLoader: NeptuneLoadTransport,
    neptuneQuery: NeptuneQueryTransport,
    prefixLister: S3PrefixLister,
    sourceSealReader: S3LoadSealReader
)

/** Signing and exchange are ports so default tests can use local fakes. The live optional profile
  * constructs its signer and exchange internally; it exposes no runtime provider/plugin hook.
  */
trait StorageHttpSigner {
  def sign(request: StorageHttpRequest): StorageHttpRequest
}
trait StorageHttpExchange {

  /** The implementation must enforce `timeoutMillis` and must not follow redirects or retry. */
  def send(
      request: StorageHttpRequest,
      timeoutMillis: Long,
      maxResponseBodyBytes: Long
  ): StorageHttpResponse
}

/** Final repository-owned pre-dispatch gate shared by every fixed AWS protocol adapter. */
final class BoundedHttpDispatcher(
    endpointByService: Map[String, URI],
    allowedResources: Set[String],
    approvedS3KeyPrefixes: Set[String],
    maxResponseBytes: Long,
    timeoutMillis: Long,
    guard: StorageCallGuard,
    signer: StorageHttpSigner,
    exchange: StorageHttpExchange,
    readOnlyS3KeyPrefixes: Set[String] = Set.empty
) extends AutoCloseable {
  require(endpointByService.keySet == Set("s3", "dynamodb", "s3vectors", "neptune-db"))
  require(allowedResources.nonEmpty && allowedResources.forall(_.nonEmpty))
  require(
    approvedS3KeyPrefixes.nonEmpty && approvedS3KeyPrefixes.forall(p =>
      p.startsWith("/") && p.endsWith("/")
    )
  )
  require(maxResponseBytes > 0 && timeoutMillis > 0)
  require(readOnlyS3KeyPrefixes.forall(prefix => approvedS3KeyPrefixes.exists(prefix.startsWith)))
  endpointByService.foreach { case (service, endpoint) =>
    require(service.nonEmpty && endpoint.isAbsolute && endpoint.getScheme == "https")
    require(
      endpoint.getUserInfo == null && endpoint.getQuery == null && endpoint.getFragment == null
    )
  }

  def dispatch(request: StorageHttpRequest): StorageHttpResponse = {
    val expected = endpointByService.getOrElse(
      request.operation.service,
      throw StorageFailure("UnsupportedService", request.operation.service, false)
    )
    require(
      allowedResources.contains(request.resource),
      "request resource is outside explicit profile"
    )
    require(request.uri.isAbsolute && request.uri.getScheme == "https", "HTTPS is required")
    require(request.uri.getUserInfo == null && request.uri.getFragment == null)
    require(
      request.uri.normalize().getRawPath == request.uri.getRawPath &&
        !Option(request.uri.getRawPath).getOrElse("").contains('\\'),
      "normalized URI paths are required"
    )
    require(
      Option(request.uri.getHost).exists(_.equalsIgnoreCase(expected.getHost)) &&
        request.uri.getPort == expected.getPort,
      "request authority is outside the configured AWS endpoint allowlist"
    )
    require(
      request.method == request.operation.method,
      "HTTP method does not match the fixed service operation"
    )
    require(
      operationPathAllowed(request),
      "request path does not match the fixed service operation"
    )
    require(
      request.uri.getRawQuery == null ||
        request.operation == StorageHttpOperation.S3ListObjectsV2 ||
        request.operation == StorageHttpOperation.S3GetObject ||
        request.operation == StorageHttpOperation.S3GetBucketPolicy ||
        request.operation == StorageHttpOperation.S3GetBucketLifecycle ||
        request.operation == StorageHttpOperation.S3GetObjectRetention ||
        request.operation == StorageHttpOperation.NeptuneLoaderStatus
    )
    require(
      request.headers.keys.forall(k =>
        !Set(
          "authorization",
          "host",
          "proxy-authorization",
          "proxy-authenticate",
          "proxy-connection",
          "cookie",
          "cookie2",
          "x-amz-date",
          "x-amz-security-token",
          "x-amz-content-sha256"
        ).contains(k.toLowerCase)
      ),
      "caller cannot provide signing, proxy, or cookie headers"
    )
    require(request.body.length.toLong <= maxResponseBytes, "request body exceeds byte bound")
    require(bodyNamesResource(request), "request body resource differs from the approved target")
    if (request.operation == StorageHttpOperation.S3PutObject)
      require(
        !readOnlyS3KeyPrefixes.exists(prefix => request.uri.getRawPath.startsWith(prefix)),
        "S3 writes are disabled for the sealed Neptune graph namespace"
      )
    guard.addBytes(request.body.length.toLong)
    val response = guard.request { permit =>
      permit.checkActive()
      val signed = signer.sign(request)
      require(signed.operation == request.operation && signed.uri == request.uri)
      require(signed.method == request.method && signed.resource == request.resource)
      require(java.util.Arrays.equals(signed.body, request.body))
      require(
        signed.headers.keys.forall(k =>
          !Set("cookie", "cookie2", "proxy-authorization", "proxy-authenticate", "proxy-connection")
            .contains(k.toLowerCase)
        ),
        "signed request cannot contain proxy or cookie headers"
      )
      permit.checkActive()
      val bodyLimit = math.min(maxResponseBytes, guard.remainingBytes)
      require(bodyLimit > 0, "storage contract byte budget exhausted before response")
      val result = exchange.send(signed, timeoutMillis, bodyLimit)
      require(result.body.length.toLong <= bodyLimit, "response body exceeds remaining byte budget")
      guard.addBytes(result.body.length.toLong)
      result
    }
    if (response.status >= 300 && response.status < 400)
      throw StorageFailure("RedirectRejected", "AWS redirects are disabled", false)
    response
  }

  def close(): Unit = guard.close()

  private def operationPathAllowed(request: StorageHttpRequest): Boolean = {
    val path = Option(request.uri.getRawPath).getOrElse("")
    val bucketPrefix = s"/${request.resource}/"
    request.operation match {
      case StorageHttpOperation.S3HeadObject | StorageHttpOperation.S3PutObject =>
        path.startsWith(bucketPrefix) && path.length > bucketPrefix.length
      case StorageHttpOperation.S3ListObjectsV2 =>
        path == s"/${request.resource}" && Option(request.uri.getRawQuery).exists(q =>
          val pairs = q.split('&').flatMap { part =>
            val pair = part.split("=", 2)
            if (pair.length == 2) Some(pair(0) -> pair(1)) else None
          }
          val fields = pairs.toMap
          pairs.length == 3 && fields.size == 3 && fields.keySet == Set(
            "list-type",
            "max-keys",
            "prefix"
          ) &&
          fields.get("list-type").contains("2") && fields.get("max-keys").contains("3") &&
          queryPrefixAllowed(q, request.resource)
        )
      case StorageHttpOperation.S3GetObject =>
        path.startsWith(bucketPrefix) && Option(request.uri.getRawQuery).exists(q =>
          q.startsWith("versionId=") && !q.contains('&')
        )
      case StorageHttpOperation.S3GetBucketPolicy =>
        path == s"/${request.resource}" && request.uri.getRawQuery == "policy"
      case StorageHttpOperation.S3GetBucketLifecycle =>
        path == s"/${request.resource}" && request.uri.getRawQuery == "lifecycle"
      case StorageHttpOperation.S3GetObjectRetention =>
        path.startsWith(bucketPrefix) && path.length > bucketPrefix.length &&
        Option(request.uri.getRawQuery).exists { query =>
          val parts = query.split('&').toVector
          parts.length == 2 && parts.head == "retention" &&
          parts(1).startsWith("versionId=") && parts(1).drop("versionId=".length).nonEmpty &&
          !parts(1).drop("versionId=".length).contains("=")
        }
      case StorageHttpOperation.DynamoPutItem | StorageHttpOperation.DynamoGetItem |
          StorageHttpOperation.DynamoQuery =>
        path == "/" && request.headers.get("X-Amz-Target").exists { target =>
          if (request.operation == StorageHttpOperation.DynamoQuery) false
          else {
            val operation = request.operation match {
              case StorageHttpOperation.DynamoPutItem => "DynamoDB_20120810.PutItem"
              case StorageHttpOperation.DynamoGetItem => "DynamoDB_20120810.GetItem"
              case _                                  => ""
            }
            target == operation && request.headers
              .get("Content-Type")
              .contains("application/x-amz-json-1.0")
          }
        }
      case StorageHttpOperation.VectorsCreateBucket => path == "/CreateVectorBucket"
      case StorageHttpOperation.VectorsCreateIndex  => path == "/CreateIndex"
      case StorageHttpOperation.VectorsPutVectors   => path == "/PutVectors"
      case StorageHttpOperation.VectorsGetVectors   => path == "/GetVectors"
      case StorageHttpOperation.VectorsQueryVectors => path == "/QueryVectors"
      case StorageHttpOperation.NeptuneStartLoader  => path == "/loader"
      case StorageHttpOperation.NeptuneLoaderStatus =>
        path.matches("/loader/[A-Za-z0-9-]{1,128}") && request.uri.getRawQuery == "details=false"
      case StorageHttpOperation.NeptuneOpenCypherRead => path == "/opencypher"
      case StorageHttpOperation.BedrockConverse | StorageHttpOperation.BedrockInvokeModel |
          StorageHttpOperation.BedrockGetFoundationModelAvailability =>
        false
      case StorageHttpOperation.SqsReceiveMessage |
          StorageHttpOperation.SqsChangeMessageVisibility | StorageHttpOperation.SqsDeleteMessage |
          StorageHttpOperation.SqsGetQueueAttributes =>
        false
      case StorageHttpOperation.StepFunctionsStartExecution |
          StorageHttpOperation.StepFunctionsDescribeExecution |
          StorageHttpOperation.StepFunctionsDescribeStateMachine =>
        false
    }
  }

  private def bodyNamesResource(request: StorageHttpRequest): Boolean =
    request.operation match {
      case StorageHttpOperation.S3HeadObject | StorageHttpOperation.S3PutObject |
          StorageHttpOperation.S3GetObject | StorageHttpOperation.S3ListObjectsV2 |
          StorageHttpOperation.S3GetObjectRetention =>
        val path = Option(request.uri.getRawPath).getOrElse("")
        if (request.operation == StorageHttpOperation.S3ListObjectsV2)
          path == s"/${request.resource}" && Option(request.uri.getRawQuery)
            .exists(queryPrefixAllowed(_, request.resource))
        else s3KeyAllowed(path, request.resource)
      case StorageHttpOperation.S3GetBucketPolicy | StorageHttpOperation.S3GetBucketLifecycle =>
        request.uri.getRawPath == s"/${request.resource}"
      case StorageHttpOperation.DynamoPutItem | StorageHttpOperation.DynamoGetItem |
          StorageHttpOperation.DynamoQuery =>
        val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
        body.obj.get("TableName").contains(Str(request.resource))
      case StorageHttpOperation.BedrockConverse | StorageHttpOperation.BedrockInvokeModel |
          StorageHttpOperation.BedrockGetFoundationModelAvailability =>
        false
      case StorageHttpOperation.VectorsCreateBucket | StorageHttpOperation.VectorsCreateIndex |
          StorageHttpOperation.VectorsPutVectors | StorageHttpOperation.VectorsGetVectors |
          StorageHttpOperation.VectorsQueryVectors =>
        val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
        val needsIndex = request.operation != StorageHttpOperation.VectorsCreateBucket
        body.obj.get("vectorBucketName").contains(Str(request.resource)) &&
        request.headers.get("Content-Type").contains("application/json") &&
        (!needsIndex || body.obj
          .get("indexName")
          .exists(value => RequiredVectorIndexes.names.contains(value.str))) && body.obj
          .get("indexArn")
          .forall(value =>
            value.str.split("/index/").lastOption.exists(RequiredVectorIndexes.names.contains)
          )
      case StorageHttpOperation.NeptuneStartLoader =>
        val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
        val source = body.obj.get("source").collect { case Str(value) => value }
        val allowedSource = source.exists(value =>
          value.startsWith("s3://") && approvedS3KeyPrefixes.exists { prefix =>
            val bucket = prefix.drop(1).takeWhile(_ != '/')
            val keyPrefix = prefix.drop(bucket.length + 2)
            value.startsWith(s"s3://$bucket/$keyPrefix")
          }
        )
        body.obj.keySet == Set(
          "source",
          "format",
          "region",
          "iamRoleArn",
          "mode",
          "failOnError",
          "parallelism",
          "queueRequest"
        ) && request.headers.get("Content-Type").contains("application/json") &&
        body.obj.get("iamRoleArn").contains(Str(request.resource)) && allowedSource &&
        body.obj.get("format").contains(Str("csv")) &&
        body.obj.get("region").contains(Str(regionFromS3Endpoint)) &&
        body.obj.get("mode").contains(Str("AUTO")) &&
        body.obj.get("failOnError").contains(Bool(true)) &&
        body.obj.get("queueRequest").contains(Bool(true)) &&
        body.obj.get("parallelism").contains(Str("LOW"))
      case StorageHttpOperation.NeptuneLoaderStatus | StorageHttpOperation.NeptuneOpenCypherRead =>
        request.resource == request.uri.getAuthority &&
        (request.operation != StorageHttpOperation.NeptuneOpenCypherRead || {
          val body = ujson.read(new String(request.body, StandardCharsets.UTF_8))
          request.headers.get("Content-Type").contains("application/json") &&
          body.obj
            .get("query")
            .exists(value =>
              value.isInstanceOf[Str] && NeptuneQueries.allowlist.contains(value.str)
            ) && body.obj.get("parameters").exists { value =>
            if (!value.isInstanceOf[Str]) false
            else {
              val parameters = ujson.read(value.str)
              val expectedKeys = NeptuneQueries.parameterNames(body("query").str)
              parameters.isInstanceOf[Obj] && parameters.obj.keySet == expectedKeys &&
              parameters.obj.values.forall(v => v.isInstanceOf[Str] && v.str.nonEmpty)
            }
          }
        })
      case StorageHttpOperation.SqsReceiveMessage |
          StorageHttpOperation.SqsChangeMessageVisibility | StorageHttpOperation.SqsDeleteMessage |
          StorageHttpOperation.SqsGetQueueAttributes =>
        false
      case StorageHttpOperation.StepFunctionsStartExecution |
          StorageHttpOperation.StepFunctionsDescribeExecution |
          StorageHttpOperation.StepFunctionsDescribeStateMachine =>
        false
    }

  private def queryPrefixAllowed(query: String, bucket: String): Boolean = {
    val prefixValue = query.split('&').find(_.startsWith("prefix=")).map(_.drop("prefix=".length))
    prefixValue.exists { encoded =>
      val decoded = java.net.URLDecoder.decode(encoded, StandardCharsets.UTF_8)
      val path = s"/$bucket/$decoded"
      approvedS3KeyPrefixes.exists(path.startsWith)
    }
  }

  private def s3KeyAllowed(path: String, bucket: String): Boolean =
    path.startsWith(s"/$bucket/") && approvedS3KeyPrefixes.exists(path.startsWith)

  private def regionFromS3Endpoint: String =
    endpointByService("s3").getHost.stripPrefix("s3.").stripSuffix(".amazonaws.com")
}
