package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.{InetSocketAddress, Proxy, ProxySelector, ServerSocket, URI}
import java.util.concurrent.atomic.AtomicInteger
import munit.FunSuite

/** Exercises the production JDK exchange against literal-loopback HTTP fixtures only. */
final class ProductionJdkStorageHttpExchangeSuite extends FunSuite {
  private val retrySettings = Map(
    "jdk.httpclient.disableRetryConnect" -> "true",
    "jdk.httpclient.enableAllMethodRetry" -> "false",
    "jdk.httpclient.redirects.retrylimit" -> "1"
  )

  private def withClientProperties[A](
      extra: Map[String, String] = Map.empty,
      clear: Set[String] = Set.empty
  )(body: => A): A = {
    val properties = retrySettings ++ extra
    val keys = properties.keySet ++ clear
    val previous = keys.map(key => key -> Option(System.getProperty(key))).toMap
    properties.foreach { case (key, value) => System.setProperty(key, value) }
    clear.foreach(System.clearProperty)
    try body
    finally
      previous.foreach { case (key, value) =>
        value match {
          case Some(prior) => System.setProperty(key, prior)
          case None        => System.clearProperty(key)
        }
      }
  }

  private def withServer(handler: HttpExchange => Unit)(body: (HttpServer, URI) => Unit): Unit = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", (exchange: HttpExchange) => handler(exchange))
    server.start()
    val endpoint = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")
    try body(server, endpoint)
    finally server.stop(0)
  }

  private def request(uri: URI): StorageHttpRequest =
    StorageHttpRequest(
      StorageHttpOperation.DynamoGetItem,
      uri,
      "loopback-fixture",
      Map.empty,
      Array.emptyByteArray
    )

  private def respond(
      exchange: HttpExchange,
      status: Int,
      body: Array[Byte] = Array.emptyByteArray,
      headers: Map[String, String] = Map.empty
  ): Unit = {
    headers.foreach { case (name, value) => exchange.getResponseHeaders.add(name, value) }
    exchange.sendResponseHeaders(status, if (body.isEmpty) -1L else body.length.toLong)
    if (body.nonEmpty) exchange.getResponseBody.write(body)
    exchange.close()
  }

  test("production exchange avoids proxies and cookies, does not follow redirects or retry") {
    val redirectTargetCalls = new AtomicInteger(0)
    val serverErrorCalls = new AtomicInteger(0)
    val secondRequestCookie = new java.util.concurrent.atomic.AtomicReference[String]()
    withServer(exchange =>
      exchange.getRequestURI.getRawPath match {
        case "/redirect" =>
          respond(exchange, 302, headers = Map("Location" -> "/redirect-target"))
        case "/redirect-target" =>
          redirectTargetCalls.incrementAndGet()
          respond(exchange, 200)
        case "/cookie-first" =>
          respond(exchange, 200, headers = Map("Set-Cookie" -> "session=synthetic"))
        case "/cookie-second" =>
          secondRequestCookie.set(exchange.getRequestHeaders.getFirst("Cookie"))
          respond(exchange, 200)
        case "/server-error" =>
          serverErrorCalls.incrementAndGet()
          respond(exchange, 503)
        case _ => respond(exchange, 404)
      }
    ) { (_, endpoint) =>
      val closedProxy = new ServerSocket()
      closedProxy.bind(new InetSocketAddress("127.0.0.1", 0))
      val proxyPort = closedProxy.getLocalPort
      closedProxy.close()
      withClientProperties(
        Map("http.proxyHost" -> "127.0.0.1", "http.proxyPort" -> proxyPort.toString),
        Set("http.nonProxyHosts")
      ) {
        val proxyAddress = new InetSocketAddress("127.0.0.1", proxyPort)
        val proxy = new Proxy(Proxy.Type.HTTP, proxyAddress)
        val priorSelector = ProxySelector.getDefault
        ProxySelector.setDefault(ProxySelector.of(proxyAddress))
        try {
          assert(ProxySelector.getDefault.select(endpoint.resolve("/redirect")).contains(proxy))
          val exchange = new ProductionJdkStorageHttpExchange(1024, 2000)
          try {
            assertEquals(
              exchange.send(request(endpoint.resolve("/redirect")), 1500, 1024).status,
              302
            )
            assertEquals(
              exchange.send(request(endpoint.resolve("/cookie-first")), 1500, 1024).status,
              200
            )
            exchange.send(
              request(endpoint.resolve("/cookie-second")),
              1500,
              1024
            )
            assertEquals(secondRequestCookie.get(), null)
            assertEquals(
              exchange.send(request(endpoint.resolve("/server-error")), 1500, 1024).status,
              503
            )
            assertEquals(redirectTargetCalls.get(), 0)
            assertEquals(serverErrorCalls.get(), 1)
          } finally exchange.close()
        } finally ProxySelector.setDefault(priorSelector)
      }
    }
  }

  test("production exchange enforces its streaming response byte ceiling") {
    withClientProperties() {
      val calls = new AtomicInteger(0)
      withServer(exchange => {
        calls.incrementAndGet()
        respond(exchange, 200, Array.fill[Byte](2048)('x'.toByte))
      }) { (_, endpoint) =>
        val exchange = new ProductionJdkStorageHttpExchange(2048, 2000)
        try {
          val failure = intercept[StorageFailure] {
            exchange.send(request(endpoint.resolve("/large")), 1500, 64)
          }
          assertEquals(failure.code, "ResponseTooLarge")
          assertEquals(calls.get(), 1)
        } finally exchange.close()
      }
    }
  }
}
