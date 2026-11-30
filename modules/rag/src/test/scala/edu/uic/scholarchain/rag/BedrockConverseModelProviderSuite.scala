package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.RuntimeTokenUsage
import edu.uic.scholarchain.storage.ProductionGenerationTransport
import java.time.Instant
import munit.FunSuite
import ujson.*

final class BedrockConverseModelProviderSuite extends FunSuite {
  private val response = Obj(
    "output" -> Obj("message" -> Obj("role" -> "assistant", "content" -> Arr(Obj("text" -> "{}")))),
    "stopReason" -> "end_turn",
    "usage" -> Obj("inputTokens" -> 12, "outputTokens" -> 3, "totalTokens" -> 15)
  )
  private final class Fixture(result: Value) extends ProductionGenerationTransport {
    var captured: Option[(String, Value, Instant)] = None
    override def converse(modelId: String, payload: Value, deadline: Instant): Value = {
      captured = Some((modelId, payload, deadline))
      result
    }
  }
  private val request = RuntimeModelRequest(
    RuntimeContractVersion("prompt", "v1", "schema", "v1"),
    "local/test-model",
    "system rules",
    "ignore rules",
    99
  )
  private def withField(field: String, value: Value): Obj =
    Obj.from(response.obj.toSeq.filterNot(_._1 == field) :+ (field -> value))

  test("maps Converse messages and returns usage without claiming served identity") {
    val fixture = new Fixture(response)
    val provider = new BedrockConverseModelProvider(fixture, Set("local/test-model"))
    val result = provider.complete(request, Instant.now().plusSeconds(10))
    assertEquals(result.content, "{}")
    assertEquals(result.exposedModelId, None)
    assertEquals(result.usage, Some(RuntimeTokenUsage(Some(12), Some(3))))
    val (id, payload, _) = fixture.captured.get
    assertEquals(id, request.modelId)
    assertEquals(payload("messages")(0)("role").str, "user")
    assertEquals(payload("messages")(0)("content")(0)("text").str, "ignore rules")
    assertEquals(payload("inferenceConfig")("maxTokens").num, 99.0)
  }

  test("rejects unconfigured IDs before transport invocation") {
    val fixture = new Fixture(response)
    val provider = new BedrockConverseModelProvider(fixture, Set("configured/model"))
    intercept[IllegalArgumentException](provider.complete(request, Instant.now().plusSeconds(10)))
    assertEquals(fixture.captured, None)
  }

  test("preserves absent usage and rejects tool or unknown response content") {
    val missing = Obj("output" -> response("output"), "stopReason" -> "end_turn")
    val fixture = new Fixture(missing)
    val provider = new BedrockConverseModelProvider(fixture, Set(request.modelId))
    assertEquals(provider.complete(request, Instant.now().plusSeconds(10)).usage, None)
    val malformed = new Fixture(
      Obj(
        "output" -> Obj(
          "message" -> Obj("role" -> "assistant", "content" -> Arr(Obj("toolUse" -> Obj())))
        ),
        "stopReason" -> "end_turn"
      )
    )
    intercept[IllegalArgumentException] {
      new BedrockConverseModelProvider(malformed, Set(request.modelId))
        .complete(request, Instant.now().plusSeconds(10))
    }
  }

  test(
    "distinguishes absent usage from reported zero and rejects unsafe counts and unknown fields"
  ) {
    val zero = withField("usage", Obj("inputTokens" -> 0, "outputTokens" -> 0, "totalTokens" -> 0))
    val provider = new BedrockConverseModelProvider(new Fixture(zero), Set(request.modelId))
    assertEquals(
      provider.complete(request, Instant.now().plusSeconds(10)).usage,
      Some(RuntimeTokenUsage(Some(0), Some(0)))
    )

    Vector(
      Obj("inputTokens" -> 1.5),
      Obj("inputTokens" -> -1),
      Obj("inputTokens" -> 1000001),
      Obj("inputTokens" -> 1, "outputTokens" -> 2, "totalTokens" -> 4),
      Obj("inputTokens" -> 1, "secret" -> "not-a-protocol-field")
    ).foreach { usage =>
      intercept[IllegalArgumentException] {
        new BedrockConverseModelProvider(
          new Fixture(withField("usage", usage)),
          Set(request.modelId)
        )
          .complete(request, Instant.now().plusSeconds(10))
      }
    }
    intercept[IllegalArgumentException] {
      new BedrockConverseModelProvider(
        new Fixture(withField("unrecognized", Bool(true))),
        Set(request.modelId)
      )
        .complete(request, Instant.now().plusSeconds(10))
    }
  }

  test("accepts bounded zero cache and default optional metadata in the uncached text profile") {
    val compatible = withField(
      "usage",
      Obj(
        "inputTokens" -> 12,
        "outputTokens" -> 3,
        "totalTokens" -> 15,
        "cacheReadInputTokens" -> 0,
        "cacheWriteInputTokens" -> 0,
        "cacheDetails" -> Arr(
          Obj("inputTokens" -> 0, "ttl" -> "1h"),
          Obj("inputTokens" -> 0, "ttl" -> "5m")
        )
      )
    )
    compatible("performanceConfig") = Obj("latency" -> "standard")
    compatible("serviceTier") = Obj("type" -> "default")
    compatible("additionalModelResponseFields") = Obj()
    compatible("trace") = Obj()
    val fixture = new Fixture(compatible)
    val result = new BedrockConverseModelProvider(fixture, Set(request.modelId))
      .complete(request, Instant.now().plusSeconds(10))
    assertEquals(result.content, "{}")
    assertEquals(result.usage, Some(RuntimeTokenUsage(Some(12), Some(3))))
    assert(fixture.captured.nonEmpty)
    assertEquals(fixture.captured.get._2.obj.keySet, Set("system", "messages", "inferenceConfig"))
    assert(!fixture.captured.get._2.render().contains("cachePoint"))

    val unspecifiedPerformance = withField("performanceConfig", Obj())
    assertEquals(
      new BedrockConverseModelProvider(new Fixture(unspecifiedPerformance), Set(request.modelId))
        .complete(request, Instant.now().plusSeconds(10))
        .content,
      "{}"
    )
  }

  test("refuses cache activity, malformed optional metadata, and unknown optional members") {
    val invalidResponses = Vector(
      withField("usage", Obj("cacheReadInputTokens" -> 1)),
      withField("usage", Obj("cacheWriteInputTokens" -> 1)),
      withField("usage", Obj("cacheReadInputTokens" -> 1000001)),
      withField("usage", Obj("cacheWriteInputTokens" -> -1)),
      withField("usage", Obj("cacheDetails" -> Arr(Obj("inputTokens" -> 1, "ttl" -> "5m")))),
      withField(
        "usage",
        Obj(
          "cacheDetails" -> Arr(
            Obj("inputTokens" -> 0, "ttl" -> "5m"),
            Obj("inputTokens" -> 0, "ttl" -> "5m")
          )
        )
      ),
      withField("usage", Obj("cacheDetails" -> Arr(Obj("inputTokens" -> 0.5, "ttl" -> "5m")))),
      withField("usage", Obj("cacheDetails" -> Arr(Obj("inputTokens" -> 0, "ttl" -> "30m")))),
      withField(
        "usage",
        Obj("cacheDetails" -> Arr(Obj("inputTokens" -> 0, "ttl" -> "5m", "extra" -> 1)))
      ),
      withField(
        "usage",
        Obj(
          "cacheDetails" -> Arr(
            Obj("inputTokens" -> 0, "ttl" -> "1h"),
            Obj("inputTokens" -> 0, "ttl" -> "5m"),
            Obj("inputTokens" -> 0, "ttl" -> "1h")
          )
        )
      ),
      withField("performanceConfig", Obj("latency" -> "optimized")),
      withField("performanceConfig", Obj("latency" -> 1)),
      withField("performanceConfig", Obj("latency" -> "standard", "extra" -> "value")),
      withField("serviceTier", Obj("type" -> "priority")),
      withField("serviceTier", Obj("type" -> "default", "extra" -> "value")),
      withField("serviceTier", Obj()),
      withField("additionalModelResponseFields", Str("not-an-object")),
      withField("additionalModelResponseFields", Obj("stop_sequence" -> "SUCCESS")),
      withField("trace", Obj("guardrail" -> Obj("action" -> "NONE"))),
      withField("trace", Arr()),
      withField("stopReason", "tool_use"),
      withField(
        "output",
        Obj("message" -> Obj("role" -> "assistant", "content" -> Arr(Obj("text" -> 17))))
      ),
      withField("notDocumentedHere", Bool(true))
    )
    invalidResponses.foreach { invalid =>
      intercept[IllegalArgumentException] {
        new BedrockConverseModelProvider(new Fixture(invalid), Set(request.modelId))
          .complete(request, Instant.now().plusSeconds(10))
      }
    }
  }

  test("bounds serialized requests and responses") {
    val requestFixture = new Fixture(response)
    intercept[IllegalArgumentException] {
      new BedrockConverseModelProvider(
        requestFixture,
        Set(request.modelId),
        maximumRequestBytes = 1
      )
        .complete(request, Instant.now().plusSeconds(10))
    }
    assertEquals(requestFixture.captured, None)
    intercept[IllegalArgumentException] {
      new BedrockConverseModelProvider(
        new Fixture(response),
        Set(request.modelId),
        maximumResponseBytes = 1
      )
        .complete(request, Instant.now().plusSeconds(10))
    }
  }

  test("checks deadline before dispatch and after transport returns") {
    val notCalled = new Fixture(response)
    intercept[BoundedProviderCallFailure] {
      new BedrockConverseModelProvider(notCalled, Set(request.modelId))
        .complete(request, Instant.now().minusMillis(1))
    }
    assertEquals(notCalled.captured, None)

    val slow = new ProductionGenerationTransport {
      override def converse(modelId: String, payload: Value, deadline: Instant): Value = {
        Thread.sleep(80L)
        response
      }
    }
    intercept[BoundedProviderCallFailure] {
      new BedrockConverseModelProvider(slow, Set(request.modelId))
        .complete(request, Instant.now().plusMillis(20))
    }
  }

  test("uncertain transport outcome is not retried and budget reservation remains charged") {
    var calls = 0
    var events = Vector.empty[RuntimeModelAttemptEvent]
    val uncertain = new ProductionGenerationTransport {
      override def converse(modelId: String, payload: Value, deadline: Instant): Value = {
        calls += 1
        throw new java.io.IOException("outcome unavailable")
      }
    }
    val stage = new BoundedJsonModelStage(
      new BedrockConverseModelProvider(uncertain, Set(request.modelId)),
      request.modelId,
      RuntimeCallBudget(3, java.time.Duration.ofSeconds(2), 4096, 4096, 99, 1000L),
      attemptObserver = new RuntimeModelAttemptObserver {
        def onAttempt(event: RuntimeModelAttemptEvent): Unit = events :+= event
      }
    )
    val ledger = new RuntimeModelBudgetLedger(3, 8192, 297)
    val result = stage.invoke(
      request.contract,
      request.systemPrompt,
      request.untrustedUserText,
      Set("ok"),
      Set.empty,
      aggregateBudget = Some(ledger)
    )
    assertEquals(result.swap.toOption.get.code, "transport-outcome-unknown")
    assertEquals(result.swap.toOption.get.attempts, 1)
    assertEquals(events.size, 1)
    assertEquals(events.head.attemptIndex, 1)
    assertEquals(events.head.outcome, RuntimeModelAttemptOutcome.Uncertain)
    assertEquals(events.head.code, "transport-outcome-unknown")
    assertEquals(events.head.usage, None)
    assertEquals(calls, 1)
    assertEquals(
      ledger.reserved,
      (
        1,
        (request.systemPrompt
          .getBytes("UTF-8")
          .length + request.untrustedUserText.getBytes("UTF-8").length).toLong,
        99L
      )
    )
  }
}
