package edu.uic.scholarchain.storage

import java.net.{Proxy, ProxySelector, SocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.nio.charset.StandardCharsets
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import ujson.*

trait EcsCredentialDocumentTransport {
  def fetch(relativeUri: String, deadlineEpochMillis: Long, maxBytes: Int): Array[Byte]
}

/** HTTP access is hard-bound to the ECS link-local credential host. The test constructor accepts
  * literal loopback only; there is no URL, proxy, environment, profile, file, or metadata
  * discovery.
  */
final class BoundedEcsCredentialDocumentHttpTransport private (
    baseEndpoint: URI,
    allowLoopback: Boolean,
    timeoutMillis: Long = 2000L
) extends EcsCredentialDocumentTransport {
  require(
    baseEndpoint.isAbsolute && baseEndpoint.getScheme == "http" && baseEndpoint.getRawPath.isEmpty &&
      baseEndpoint.getRawQuery == null && baseEndpoint.getFragment == null && baseEndpoint.getUserInfo == null
  )
  require(
    if (allowLoopback)
      Set("127.0.0.1", "::1").contains(baseEndpoint.getHost) && baseEndpoint.getPort > 0
    else baseEndpoint.getHost == "169.254.170.2" && baseEndpoint.getPort == -1
  )
  require(timeoutMillis > 0 && timeoutMillis <= 5000L)
  require(
    System.getProperty("jdk.httpclient.disableRetryConnect") == "true" &&
      System.getProperty("jdk.httpclient.enableAllMethodRetry") == "false" &&
      System.getProperty("jdk.httpclient.redirects.retrylimit") == "1",
    "JDK retry-disable properties must be set before credential client construction"
  )
  private val noProxy = new ProxySelector {
    override def select(uri: URI): java.util.List[Proxy] = java.util.List.of(Proxy.NO_PROXY)
    override def connectFailed(uri: URI, address: SocketAddress, error: java.io.IOException): Unit =
      ()
  }
  private val client = HttpClient
    .newBuilder()
    .connectTimeout(Duration.ofMillis(timeoutMillis))
    .followRedirects(HttpClient.Redirect.NEVER)
    .proxy(noProxy)
    .version(HttpClient.Version.HTTP_1_1)
    .build()
  def fetch(relativeUri: String, deadlineEpochMillis: Long, maxBytes: Int): Array[Byte] = {
    val path = EcsTaskRoleCredentialReference.validate(relativeUri)
    require(
      maxBytes > 0 && maxBytes <= 16 * 1024 && deadlineEpochMillis > System.currentTimeMillis()
    )
    val target = baseEndpoint.resolve(path)
    val remaining = deadlineEpochMillis - System.currentTimeMillis()
    require(remaining > 0, "ECS credential request deadline elapsed")
    val request = HttpRequest
      .newBuilder(target)
      .timeout(Duration.ofMillis(math.min(timeoutMillis, remaining)))
      .header("Accept", "application/json")
      .GET()
      .build()
    val subscriber = new AtomicReference[LimitedHttpBodySubscriber]()
    val future = client.sendAsync(
      request,
      (info: HttpResponse.ResponseInfo) => {
        val bounded = new LimitedHttpBodySubscriber(maxBytes.toLong)
        subscriber.set(bounded)
        bounded
      }
    )
    val response = try future.get(math.min(timeoutMillis, remaining), TimeUnit.MILLISECONDS)
    catch {
      case _: TimeoutException =>
        Option(subscriber.get()).foreach(_.cancel()); future.cancel(true)
        throw IllegalArgumentException("ECS credential request exceeded its deadline")
      case _: InterruptedException =>
        Option(subscriber.get()).foreach(_.cancel()); future.cancel(true);
        Thread.currentThread().interrupt()
        throw IllegalArgumentException("ECS credential request was interrupted")
      case _: ExecutionException =>
        Option(subscriber.get()).foreach(_.cancel())
        throw IllegalArgumentException("ECS credential request failed")
    }
    require(
      response.statusCode() == 200,
      "ECS credential endpoint rejected the configured reference"
    )
    response.body()
  }
}
object BoundedEcsCredentialDocumentHttpTransport {
  def production(): BoundedEcsCredentialDocumentHttpTransport =
    new BoundedEcsCredentialDocumentHttpTransport(
      URI.create("http://169.254.170.2"),
      allowLoopback = false
    )
  private[storage] def loopbackForTests(endpoint: URI): BoundedEcsCredentialDocumentHttpTransport =
    new BoundedEcsCredentialDocumentHttpTransport(endpoint, allowLoopback = true)
}

object EcsTaskRoleCredentialReference {
  private val pattern = "/v2/credentials/[A-Za-z0-9-]{16,256}".r
  def validate(relativeUri: String): String = relativeUri match {
    case pattern() => relativeUri
    case _ => throw new IllegalArgumentException("explicit ECS credential reference is invalid")
  }
}

/** Refreshes only the exact explicitly supplied ECS relative URI. The named runtime configuration
  * must pass AWS_CONTAINER_CREDENTIALS_RELATIVE_URI itself; this class never reads that variable.
  */
final class EcsTaskRoleCredentialProvider private (
    relativeUri: String,
    expectedRoleArn: String,
    expectedAccountId: String,
    transport: EcsCredentialDocumentTransport,
    clockMillis: () => Long,
    refreshSkewMillis: Long
) {
  EcsTaskRoleCredentialReference.validate(relativeUri)
  require(
    expectedAccountId.matches("[0-9]{12}") && expectedRoleArn.matches(
      s"arn:aws:iam::$expectedAccountId:role/[A-Za-z0-9+=,.@_/-]{1,512}"
    )
  )
  require(
    transport != null && clockMillis != null && refreshSkewMillis >= 0 && refreshSkewMillis <= 5 * 60 * 1000L
  )
  private var cached: Option[(AwsStaticSessionCredentials, java.time.Instant)] = None
  private val allowedFields = Set(
    "RoleArn",
    "AccessKeyId",
    "SecretAccessKey",
    "Token",
    "Expiration",
    "LastUpdated",
    "Type",
    "Code"
  )
  private val requiredFields =
    Set("RoleArn", "AccessKeyId", "SecretAccessKey", "Token", "Expiration")
  private def refresh(): (AwsStaticSessionCredentials, java.time.Instant) = {
    val bytes = try transport.fetch(relativeUri, Math.addExact(clockMillis(), 3000L), 16 * 1024)
    catch {
      case NonFatal(_) =>
        throw new IllegalArgumentException("ECS task role credential refresh failed")
    }
    try {
      require(
        bytes != null && bytes.nonEmpty && bytes.length <= 16 * 1024,
        "ECS credential document exceeds bound"
      )
      val document = ujson.read(new String(bytes, StandardCharsets.UTF_8))
      require(
        document.isInstanceOf[Obj] && requiredFields.subsetOf(
          document.obj.keySet
        ) && document.obj.keySet.subsetOf(allowedFields),
        "ECS credential document schema is invalid"
      )
      val roleArn = document("RoleArn") match {
        case Str(value) => value;
        case _ => throw new IllegalArgumentException("ECS credential role binding is invalid")
      }
      require(
        roleArn == expectedRoleArn && roleArn.split(":")(4) == expectedAccountId,
        "ECS credential role differs from configured task role"
      )
      def text(name: String, max: Int): String = document(name) match {
        case Str(value) if value.nonEmpty && value.length <= max && !value.exists(_.isControl) =>
          value
        case _ => throw new IllegalArgumentException("ECS credential document schema is invalid")
      }
      val credentials = AwsStaticSessionCredentials.fromExplicitValues(
        text("AccessKeyId", 256),
        text("SecretAccessKey", 2048),
        text("Token", 8192)
      )
      val expiration = java.time.Instant.parse(text("Expiration", 64))
      val now = java.time.Instant.ofEpochMilli(clockMillis())
      require(
        expiration.isAfter(now.plusMillis(refreshSkewMillis)) && !expiration.isAfter(
          now.plusSeconds(12 * 60 * 60)
        ),
        "ECS credentials are expired or exceed the accepted lifetime"
      )
      credentials -> expiration
    } catch {
      case NonFatal(_) =>
        throw new IllegalArgumentException("ECS task role credentials could not be validated")
    } finally if (bytes != null) java.util.Arrays.fill(bytes, 0.toByte)
  }
  def credentials(): AwsStaticSessionCredentials = synchronized {
    val now = java.time.Instant.ofEpochMilli(clockMillis())
    cached match {
      case Some((credentials, expiration))
          if expiration.isAfter(now.plusMillis(refreshSkewMillis)) =>
        credentials
      case _ =>
        val next = refresh()
        cached = Some(next)
        next._1
    }
  }
  def signer(region: String): StorageHttpSigner =
    new StorageHttpSigner {
      def sign(request: StorageHttpRequest): StorageHttpRequest =
        new AwsV4StorageRequestSigner(credentials(), region).sign(request)
      override def toString: String = "RefreshingEcsTaskRoleSigner(<redacted>)"
    }
  override def toString: String =
    "EcsTaskRoleCredentialProvider(reference=<redacted>,role=<configured>)"
}
object EcsTaskRoleCredentialProvider {

  /** Production factory: caller must explicitly inject the named ECS relative-URI value. */
  def fromExplicitRelativeUri(
      relativeUri: String,
      expectedRoleArn: String,
      expectedAccountId: String,
      clockMillis: () => Long = () => System.currentTimeMillis(),
      refreshSkewMillis: Long = 60000L
  ): EcsTaskRoleCredentialProvider =
    new EcsTaskRoleCredentialProvider(
      relativeUri,
      expectedRoleArn,
      expectedAccountId,
      BoundedEcsCredentialDocumentHttpTransport.production(),
      clockMillis,
      refreshSkewMillis
    )
  private[storage] def forTests(
      relativeUri: String,
      expectedRoleArn: String,
      expectedAccountId: String,
      transport: EcsCredentialDocumentTransport,
      clockMillis: () => Long,
      refreshSkewMillis: Long = 60000L
  ): EcsTaskRoleCredentialProvider =
    new EcsTaskRoleCredentialProvider(
      relativeUri,
      expectedRoleArn,
      expectedAccountId,
      transport,
      clockMillis,
      refreshSkewMillis
    )
}
