package edu.uic.scholarchain.storage

import java.nio.file.{Files, LinkOption, Path, StandardOpenOption}
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import scala.jdk.CollectionConverters.*
import software.amazon.awssdk.http.{ContentStreamProvider, SdkHttpMethod, SdkHttpRequest}
import software.amazon.awssdk.http.auth.aws.signer.{AwsV4FamilyHttpSigner, AwsV4HttpSigner}
import software.amazon.awssdk.identity.spi.AwsSessionCredentialsIdentity
import ujson.*

/** Explicit temporary credentials. Values are never rendered or logged. This value object has no
  * ambient provider and creates no files; production composition injects the three values.
  */
final class AwsStaticSessionCredentials private (
    private val accessKeyId: String,
    private val secretAccessKey: String,
    private val sessionToken: String
) {
  private[storage] def identity: AwsSessionCredentialsIdentity = AwsSessionCredentialsIdentity
    .builder()
    .accessKeyId(accessKeyId)
    .secretAccessKey(secretAccessKey)
    .sessionToken(sessionToken)
    .build()
  override def toString: String = "AwsStaticSessionCredentials(<redacted>)"
}
object AwsStaticSessionCredentials {
  private val required = Set("accessKeyId", "secretAccessKey", "sessionToken")
  private def valid(value: String, max: Int): Boolean =
    value != null && value.nonEmpty && value.length <= max && !value.exists(_.isControl)

  /** Construct from the explicit injection point supplied by the hosting runtime. */
  def fromExplicitValues(
      accessKeyId: String,
      secretAccessKey: String,
      sessionToken: String
  ): AwsStaticSessionCredentials = {
    require(
      valid(accessKeyId, 256) && valid(secretAccessKey, 2048) && valid(sessionToken, 8192),
      "explicit session credentials are invalid"
    )
    new AwsStaticSessionCredentials(accessKeyId, secretAccessKey, sessionToken)
  }

  /** Compatibility loader for the separately enabled AWS contract profile. Main runtime composition
    * should use `fromExplicitValues`; this method does not discover a default file.
    */
  def readExplicitFile(path: Path, maxBytes: Int = 8192): AwsStaticSessionCredentials = {
    require(maxBytes > 0 && maxBytes <= 8192)
    require(
      Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS),
      "credential input must be a regular file"
    )
    val bytes = try {
      val channel = Files.newByteChannel(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)
      val input = java.nio.channels.Channels.newInputStream(channel)
      try input.readNBytes(maxBytes + 1)
      finally input.close()
    } catch {
      case _: Exception => throw new IllegalArgumentException("credential input could not be read")
    }
    val parsed = try {
      require(bytes.nonEmpty && bytes.length <= maxBytes)
      val text = StandardCharsets.UTF_8
        .newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(java.nio.ByteBuffer.wrap(bytes))
        .toString
      ujson.read(text)
    } catch {
      case _: Exception => throw new IllegalArgumentException("credential input is invalid")
    } finally java.util.Arrays.fill(bytes, 0.toByte)
    require(
      parsed.isInstanceOf[Obj] && parsed.obj.keySet == required,
      "credential JSON schema is invalid"
    )
    def value(name: String, maximum: Int): String = parsed(name) match {
      case Str(v) if valid(v, maximum) => v
      case _ => throw new IllegalArgumentException("credential JSON schema is invalid")
    }
    fromExplicitValues(
      value("accessKeyId", 256),
      value("secretAccessKey", 2048),
      value("sessionToken", 8192)
    )
  }
}

/** Bedrock runtime uses the `bedrock` SigV4 service name while its HTTP endpoint remains
  * `bedrock-runtime`. Keep this mapping exact and operation-scoped; endpoint routing continues to
  * use `StorageHttpOperation.service`.
  */
private[storage] object AwsV4StorageRequestSigner {
  def signingService(operation: StorageHttpOperation): String = operation match {
    case StorageHttpOperation.BedrockConverse | StorageHttpOperation.BedrockInvokeModel =>
      "bedrock"
    case _ => operation.service
  }
}

/** AWS SDK signing-only adapter. It receives one explicit temporary session identity, has no
  * service client or credentials provider, and redacts credential values from all rendering.
  */
final class AwsV4StorageRequestSigner(credentials: AwsStaticSessionCredentials, region: String)
    extends StorageHttpSigner {
  require(credentials != null && region.matches("[a-z]{2}(-[a-z]+)+-[0-9]+"))
  private val signer = AwsV4HttpSigner.create()
  def sign(request: StorageHttpRequest): StorageHttpRequest = {
    val sdkRequest =
      SdkHttpRequest.builder().uri(request.uri).method(SdkHttpMethod.valueOf(request.method))
    request.headers.foreach { case (name, value) => sdkRequest.putHeader(name, value) }
    val base = sdkRequest.build()
    val payload = ContentStreamProvider.fromByteArray(request.body)
    val signed = signer.sign(r => {
      val common = r
        .identity(credentials.identity)
        .request(base)
        .payload(payload)
        .putProperty(
          AwsV4FamilyHttpSigner.SERVICE_SIGNING_NAME,
          AwsV4StorageRequestSigner.signingService(request.operation)
        )
        .putProperty(AwsV4HttpSigner.REGION_NAME, region)
      if (request.operation.service == "s3") {
        common
          .putProperty(AwsV4FamilyHttpSigner.DOUBLE_URL_ENCODE, false)
          .putProperty(AwsV4FamilyHttpSigner.NORMALIZE_PATH, false)
        ()
      }
    })
    val signedRequest = signed.request()
    val headers = signedRequest
      .headers()
      .asScala
      .map { case (key, values) => key -> values.asScala.mkString(",") }
      .toMap
    request.copy(uri = signedRequest.getUri, headers = headers)
  }
}
