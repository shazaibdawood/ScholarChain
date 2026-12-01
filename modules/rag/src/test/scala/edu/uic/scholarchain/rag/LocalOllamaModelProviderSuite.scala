package edu.uic.scholarchain.rag

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import edu.uic.scholarchain.core.RuntimeTokenUsage
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import munit.FunSuite
import ujson.*

final class LocalOllamaModelProviderSuite extends FunSuite {
  private val request = RuntimeModelRequest(
    RuntimeContractVersion("query-planner", "v2", "query-plan-json", "v1"),
    "llama3.1:8b",
    "Return contract JSON only.",
    "rank researchers by publications",
    384
  )

  private def withServer(
      reply: Value = Obj(
        "model" -> "llama3.1:8b",
        "created_at" -> "2026-11-30T22:30:00Z",
        "response" -> "{}",
        "done" -> true,
        "prompt_eval_count" -> 73,
        "eval_count" -> 4
      ),
      status: Int = 200
  )(body: (HttpServer, AtomicReference[Value]) => Unit): Unit = {
    val captured = new AtomicReference[Value]()
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/api/generate", (exchange: HttpExchange) => {
      val bytes = exchange.getRequestBody.readAllBytes()
      captured.set(ujson.read(new String(bytes, StandardCharsets.UTF_8)))
      val response = reply.render().getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.add("Content-Type", "application/json")
      exchange.sendResponseHeaders(status, response.length)
      exchange.getResponseBody.write(response)
      exchange.close()
    })
    server.start()
    try body(server, captured)
    finally server.stop(0)
  }

  test("uses only loopback Ollama JSON generation and preserves its served model and usage") {
    withServer() { (server, captured) =>
      val endpoint = java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")
      val provider = new LocalOllamaModelProvider(endpoint, "llama3.1:8b")
      val result = provider.complete(request, Instant.now().plusSeconds(10))
      assertEquals(result.content, "{}")
      assertEquals(result.exposedModelId, Some("llama3.1:8b"))
      assertEquals(result.usage, Some(RuntimeTokenUsage(Some(73), Some(4))))
      val sent = captured.get()
      assertEquals(sent("model").str, request.modelId)
      assertEquals(sent("system").str, request.systemPrompt)
      assertEquals(sent("prompt").str, request.untrustedUserText)
      val schema = sent("format")
      assertEquals(schema("type").str, "object")
      assertEquals(schema("additionalProperties").bool, false)
      assert(schema("properties")("operations")("items")("enum").arr.exists(_.str == "RankResearchers"))
      assertEquals(schema("properties")("maxPathDepth")("maximum").num, 5.0)
      assertEquals(sent("stream").bool, false)
      assertEquals(sent("options")("temperature").num, 0.0)
      assertEquals(sent("options")("num_ctx").num, 4096.0)
      assertEquals(sent("options")("num_predict").num, 384.0)
    }
  }

  test("synthesis schema enumerates only evidence IDs supplied in the bounded facts input") {
    val evidenceId = "evidence:" + ("a" * 64)
    val synthesisRequest = request.copy(
      contract = RuntimeContractVersion("answer-synthesis", "v1", "answer-fact-selection", "v1"),
      untrustedUserText = Obj(
        "question" -> "Who collaborated?",
        "facts" -> Arr(Obj("evidenceId" -> evidenceId, "text" -> "Two coauthors"))
      ).render()
    )
    val selectedAlias = Obj(
      "model" -> "llama3.1:8b",
      "response" -> Obj("selectedEvidenceIds" -> Arr("e0"), "style" -> "concise").render(),
      "done" -> true
    )
    withServer(selectedAlias) { (server, captured) =>
      val provider = new LocalOllamaModelProvider(
        java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}"),
        request.modelId
      )
      val result = provider.complete(synthesisRequest, Instant.now().plusSeconds(10))
      val schema = captured.get()("format")
      assertEquals(schema("additionalProperties").bool, false)
      assertEquals(
        schema("properties")("selectedEvidenceIds")("items")("enum")(0).str,
        evidenceId
      )
      assertEquals(schema("properties")("style")("enum")(0).str, "concise")
      assertEquals(captured.get()("prompt")("facts")(0)("evidenceId").str, "e0")
      assertEquals(ujson.read(result.content)("selectedEvidenceIds")(0).str, evidenceId)
    }
  }

  test("optional local trace is create-only and binds the exact request and response bytes") {
    val directory = java.nio.file.Files.createTempDirectory("ollama-local-trace-")
    withServer() { (server, _) =>
      val provider = new LocalOllamaModelProvider(
        java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}"),
        request.modelId,
        traceDirectory = Some(directory)
      )
      provider.complete(request, Instant.now().plusSeconds(10))
      provider.complete(request, Instant.now().plusSeconds(10))
      val callDirectories = {
        val stream = java.nio.file.Files.list(directory)
        try stream.toArray.map(_.asInstanceOf[java.nio.file.Path]).toVector
        finally stream.close()
      }
      assertEquals(callDirectories.size, 2)
      val tracePath = callDirectories.head.resolve("trace.json")
      val trace = ujson.read(java.nio.file.Files.readString(tracePath))
      assertEquals(trace("provider").str, "ollama-local")
      assertEquals(trace("request")("prompt").str, request.untrustedUserText)
      assertEquals(trace("httpStatus").num, 200.0)
      assert(trace("elapsedMillis").num >= 0)
      assertEquals(trace("servedModelId").str, "llama3.1:8b")
      assertEquals(trace("tokenUsage")("inputTokens").num, 73.0)
      assertEquals(
        trace("responseSha256").str,
        java.security.MessageDigest
          .getInstance("SHA-256")
          .digest(java.util.Base64.getDecoder.decode(trace("responseBodyBase64").str))
          .map(value => f"${value & 0xff}%02x")
          .mkString
      )
    }
  }

  test("allows only loopback or the fixed Docker host bridge and Ollama port") {
    assert(
      LocalOllamaModelProvider.isApprovedLocalEndpoint(
        java.net.URI.create("http://host.docker.internal:11434")
      )
    )
    Vector(
      "https://example.invalid",
      "http://user@127.0.0.1:11434",
      "http://127.0.0.1:11434/other",
      "http://host.docker.internal:11435"
    ).foreach { value =>
      intercept[IllegalArgumentException] {
        new LocalOllamaModelProvider(java.net.URI.create(value), request.modelId)
      }
    }
  }

  test("rejects incomplete, malformed, and unknown-field replies") {
    val incomplete = Obj("model" -> "llama3.1:8b", "response" -> "{}", "done" -> false)
    withServer(incomplete) { (server, _) =>
      val provider = new LocalOllamaModelProvider(
        java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}"),
        request.modelId
      )
      intercept[IllegalArgumentException](provider.complete(request, Instant.now().plusSeconds(10)))
    }
    val unknown = Obj(
      "model" -> "llama3.1:8b",
      "response" -> "{}",
      "done" -> true,
      "secret" -> "must not be accepted"
    )
    withServer(unknown) { (server, _) =>
      val provider = new LocalOllamaModelProvider(
        java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}"),
        request.modelId
      )
      intercept[IllegalArgumentException](provider.complete(request, Instant.now().plusSeconds(10)))
    }
    withServer(status = 503) { (server, _) =>
      val provider = new LocalOllamaModelProvider(
        java.net.URI.create(s"http://127.0.0.1:${server.getAddress.getPort}"),
        request.modelId
      )
      intercept[BoundedProviderCallFailure](provider.complete(request, Instant.now().plusSeconds(10)))
    }
    assert(
      !LocalOllamaModelProvider.isApprovedLocalEndpoint(java.net.URI.create("http://example.com"))
    )
  }
}
