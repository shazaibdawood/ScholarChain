package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.{InetSocketAddress, URI}
import java.nio.charset.StandardCharsets
import java.time.Instant
import munit.FunSuite
import ujson.*

/** Synthetic task-role credentials are served only from a literal loopback fixture. */
final class EcsTaskRoleCredentialsSuite extends FunSuite {
  private val role = "arn:aws:iam::123456789012:role/phase13-runtime-worker"
  private val relative = "/v2/credentials/0123456789abcdef0123456789abcdef"
  private val retrySettings = Map(
    "jdk.httpclient.disableRetryConnect" -> "true",
    "jdk.httpclient.enableAllMethodRetry" -> "false",
    "jdk.httpclient.redirects.retrylimit" -> "1"
  )
  private def withRetryDisabled[A](body: => A): A = {
    val prior = retrySettings.keys.map(key => key -> Option(System.getProperty(key))).toMap
    retrySettings.foreach { case (key, value) => System.setProperty(key, value) }
    try body
    finally
      prior.foreach { case (key, value) =>
        value match {
          case Some(previous) => System.setProperty(key, previous)
          case None           => System.clearProperty(key)
        }
      }
  }

  test("explicit ECS credential reference refreshes once, caches, then refreshes near expiry") {
    withRetryDisabled {
      val now = new java.util.concurrent.atomic.AtomicLong(System.currentTimeMillis())
      val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val calls = new java.util.concurrent.atomic.AtomicInteger()
      server.createContext(
        "/",
        (exchange: HttpExchange) => {
          assertEquals(exchange.getRequestURI.getRawPath, relative)
          assertEquals(exchange.getRequestMethod, "GET")
          calls.incrementAndGet()
          val body = Obj(
            "RoleArn" -> role,
            "AccessKeyId" -> "ASIAEXPLICITTESTKEY",
            "SecretAccessKey" -> "synthetic-secret-value",
            "Token" -> "synthetic-session-token",
            "Expiration" -> Instant.ofEpochMilli(now.get() + 3600000L).toString,
            "Type" -> "AWS-HMAC"
          )
            .render()
            .getBytes(StandardCharsets.UTF_8)
          exchange.sendResponseHeaders(200, body.length.toLong)
          exchange.getResponseBody.write(body)
          exchange.close()
        }
      )
      server.start()
      val endpoint = URI.create("http://127.0.0.1:" + server.getAddress.getPort)
      try {
        val transport = BoundedEcsCredentialDocumentHttpTransport.loopbackForTests(endpoint)
        val provider = EcsTaskRoleCredentialProvider.forTests(
          relative,
          role,
          "123456789012",
          transport,
          () => now.get(),
          60000L
        )
        val first = provider.credentials()
        assertEquals(first.toString, "AwsStaticSessionCredentials(<redacted>)")
        assert(first.identity != null)
        assertEquals(provider.credentials().toString, first.toString)
        assertEquals(calls.get(), 1)
        now.addAndGet(3541000L)
        provider.credentials()
        assertEquals(calls.get(), 2)
        val output = provider.toString + provider.signer("us-east-2").toString
        assert(!output.contains("synthetic-secret-value"))
        assert(!output.contains("synthetic-session-token"))
      } finally server.stop(0)
    }
  }

  test(
    "bad reference, wrong role/account, expired credentials and failed refresh stop without retries"
  ) {
    intercept[IllegalArgumentException](
      EcsTaskRoleCredentialReference.validate("http://169.254.170.2/v2/credentials/anything")
    )
    intercept[IllegalArgumentException](
      EcsTaskRoleCredentialReference.validate("/v2/credentials/../other")
    )
    val calls = new java.util.concurrent.atomic.AtomicInteger()
    val wrongRole = new EcsCredentialDocumentTransport {
      def fetch(uri: String, deadline: Long, cap: Int): Array[Byte] = {
        calls.incrementAndGet()
        Obj(
          "RoleArn" -> (role + "-other"),
          "AccessKeyId" -> "ASIAEXPLICITTESTKEY",
          "SecretAccessKey" -> "synthetic-secret-value",
          "Token" -> "synthetic-session-token",
          "Expiration" -> Instant.now().plusSeconds(3600).toString
        ).render().getBytes(StandardCharsets.UTF_8)
      }
    }
    val provider = EcsTaskRoleCredentialProvider.forTests(
      relative,
      role,
      "123456789012",
      wrongRole,
      () => System.currentTimeMillis()
    )
    intercept[IllegalArgumentException](provider.credentials())
    assertEquals(calls.get(), 1)

    val expired = new EcsCredentialDocumentTransport {
      def fetch(uri: String, deadline: Long, cap: Int): Array[Byte] = {
        calls.incrementAndGet()
        Obj(
          "RoleArn" -> role,
          "AccessKeyId" -> "ASIAEXPLICITTESTKEY",
          "SecretAccessKey" -> "synthetic-secret-value",
          "Token" -> "synthetic-session-token",
          "Expiration" -> Instant.EPOCH.toString
        ).render().getBytes(StandardCharsets.UTF_8)
      }
    }
    intercept[IllegalArgumentException] {
      EcsTaskRoleCredentialProvider
        .forTests(relative, role, "123456789012", expired, () => System.currentTimeMillis())
        .credentials()
    }
    assertEquals(calls.get(), 2)
  }

  test("production reference is explicit only and HTTP redirect/endpoint are pinned") {
    withRetryDisabled {
      val provider =
        EcsTaskRoleCredentialProvider.fromExplicitRelativeUri(relative, role, "123456789012")
      assert(provider.toString.contains("reference=<redacted>"))
      intercept[IllegalArgumentException] {
        BoundedEcsCredentialDocumentHttpTransport.loopbackForTests(
          URI.create("http://localhost:8123")
        )
      }
    }
  }

  test("production credential transport rejects a loopback redirect without following it") {
    withRetryDisabled {
      val redirectCalls = new java.util.concurrent.atomic.AtomicInteger()
      val targetCalls = new java.util.concurrent.atomic.AtomicInteger()
      val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      server.createContext(
        "/",
        (exchange: HttpExchange) => {
          if (exchange.getRequestURI.getRawPath == relative) {
            redirectCalls.incrementAndGet()
            exchange.getResponseHeaders.add("Location", "/target")
            exchange.sendResponseHeaders(302, -1L)
          } else {
            targetCalls.incrementAndGet()
            exchange.sendResponseHeaders(200, -1L)
          }
          exchange.close()
        }
      )
      server.start()
      try {
        val transport = BoundedEcsCredentialDocumentHttpTransport.loopbackForTests(
          URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")
        )
        intercept[IllegalArgumentException] {
          transport.fetch(relative, System.currentTimeMillis() + 3000L, 1024)
        }
        assertEquals(redirectCalls.get(), 1)
        assertEquals(targetCalls.get(), 0)
      } finally server.stop(0)
    }
  }
}
