package edu.uic.scholarchain.storage

import java.net.{CookieHandler, Proxy, ProxySelector, SocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*
import ujson.*

/** JDK HTTP exchange configured without proxy discovery, authentication callbacks, redirect
  * following, cookies, or application retries. Responses are read with an explicit byte ceiling.
  */
final class JdkStorageHttpExchange(maxBodyBytes: Long, connectTimeoutMillis: Long)
    extends StorageHttpExchange
    with AutoCloseable {
  require(maxBodyBytes > 0 && maxBodyBytes <= Int.MaxValue && connectTimeoutMillis > 0)
  private val noProxy = new ProxySelector {
    def select(uri: URI): java.util.List[Proxy] = java.util.List.of(Proxy.NO_PROXY)
    def connectFailed(uri: URI, address: SocketAddress, error: java.io.IOException): Unit = ()
  }
  private val noCookies = new CookieHandler {
    def get(
        uri: URI,
        headers: java.util.Map[String, java.util.List[String]]
    ): java.util.Map[String, java.util.List[String]] =
      java.util.Map.of()
    def put(uri: URI, headers: java.util.Map[String, java.util.List[String]]): Unit = ()
  }
  require(
    System.getProperty("jdk.httpclient.disableRetryConnect") == "true" &&
      System.getProperty("jdk.httpclient.enableAllMethodRetry") == "false" &&
      System.getProperty("jdk.httpclient.redirects.retrylimit") == "1",
    "JDK HTTP retry-disable properties must be set before client construction"
  )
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
    require(timeoutMillis > 0 && timeoutMillis <= connectTimeoutMillis)
    require(maxResponseBodyBytes > 0 && maxResponseBodyBytes <= maxBodyBytes)
    val builder = HttpRequest
      .newBuilder(request.uri)
      .timeout(Duration.ofMillis(timeoutMillis))
    request.headers.foreach { case (name, value) =>
      val lower = name.toLowerCase
      if (lower == "host") {
        require(
          value.equalsIgnoreCase(request.uri.getAuthority),
          "signed Host differs from request URI"
        )
      } else if (lower != "content-length") {
        require(!Set("connection", "expect", "upgrade", "proxy-authorization").contains(lower))
        builder.header(name, value)
      }
    }
    val publisher = if (request.method == "GET" || request.method == "HEAD") {
      require(request.body.isEmpty, "GET and HEAD requests must have empty bodies")
      HttpRequest.BodyPublishers.noBody()
    } else HttpRequest.BodyPublishers.ofByteArray(request.body)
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
        Option(bodySubscriber.get()).foreach(_.cancel())
        future.cancel(true)
        throw StorageFailure(
          "HttpOutcomeUncertain",
          "request timed out after dispatch; remote effect may have occurred",
          true
        )
      case _: InterruptedException =>
        Option(bodySubscriber.get()).foreach(_.cancel())
        future.cancel(true)
        Thread.currentThread().interrupt()
        throw StorageFailure(
          "HttpOutcomeUncertain",
          "request was interrupted after dispatch; remote effect may have occurred",
          true
        )
      case e: ExecutionException =>
        Option(bodySubscriber.get()).foreach(_.cancel())
        val cause = Option(e.getCause).getOrElse(e)
        if (cause.isInstanceOf[StorageFailure]) throw cause.asInstanceOf[StorageFailure]
        throw StorageFailure(
          "HttpOutcomeUncertain",
          "request failed after dispatch began; remote effect may have occurred",
          true
        )
    }
    StorageHttpResponse(
      response.statusCode(),
      response
        .headers()
        .map()
        .asScala
        .iterator
        .map { case (name, values) =>
          name.toLowerCase -> values.asScala.mkString(",")
        }
        .toMap,
      response.body()
    )
  }
  def close(): Unit = ()
}
