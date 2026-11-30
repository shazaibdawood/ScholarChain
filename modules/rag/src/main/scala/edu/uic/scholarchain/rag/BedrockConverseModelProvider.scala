package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.RuntimeTokenUsage
import edu.uic.scholarchain.storage.ProductionGenerationTransport
import java.nio.charset.StandardCharsets
import java.time.Instant
import ujson.*

/** Strict Converse protocol mapping over an injected transport; no AWS client or credentials. */
final class BedrockConverseModelProvider(
    transport: ProductionGenerationTransport,
    allowedModelIds: Set[String],
    maximumRequestBytes: Int = 512 * 1024,
    maximumResponseBytes: Int = 256 * 1024,
    maximumContentBlocks: Int = 16,
    maximumReportedTokens: Long = 1_000_000L
) extends RuntimeModelProvider {
  require(
    allowedModelIds.nonEmpty && allowedModelIds.forall(BedrockConverseModelProvider.validModelId)
  )
  require(
    maximumRequestBytes > 0 && maximumResponseBytes > 0 && maximumContentBlocks > 0 && maximumContentBlocks <= 64
  )
  require(maximumReportedTokens > 0 && maximumReportedTokens <= (1L << 53))

  override def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse = {
    if (!allowedModelIds.contains(request.modelId))
      throw new IllegalArgumentException("model-id-not-allowed")
    if (
      request.systemPrompt == null || request.untrustedUserText == null || request.systemPrompt.isEmpty || request.maxOutputTokens <= 0 || request.maxOutputTokens > 65536
    )
      throw new IllegalArgumentException("invalid-provider-request")
    if (!deadline.isAfter(Instant.now())) throw BoundedProviderCallFailure("deadline-exhausted")
    val payload = Obj(
      "system" -> Arr(Obj("text" -> Str(request.systemPrompt))),
      "messages" -> Arr(
        Obj("role" -> Str("user"), "content" -> Arr(Obj("text" -> Str(request.untrustedUserText))))
      ),
      "inferenceConfig" -> Obj("maxTokens" -> Num(request.maxOutputTokens))
    )
    if (payload.render().getBytes(StandardCharsets.UTF_8).length > maximumRequestBytes)
      throw new IllegalArgumentException("provider-request-too-large")
    val response = try transport.converse(request.modelId, payload, deadline)
    catch {
      case failure: BoundedProviderCallFailure => throw failure
      // A transport exception can occur after the remote service accepted the request. Mark it
      // uncertain so BoundedJsonModelStage will not transparently repeat a potentially costly call.
      case scala.util.control.NonFatal(_) =>
        throw BoundedProviderCallFailure("transport-outcome-unknown")
    }
    if (!deadline.isAfter(Instant.now())) throw BoundedProviderCallFailure("deadline-exhausted")
    if (response == null) throw new IllegalArgumentException("invalid-provider-response")
    if (response.render().getBytes(StandardCharsets.UTF_8).length > maximumResponseBytes)
      throw new IllegalArgumentException("provider-response-too-large")
    decode(response)
  }

  private def decode(value: Value): RuntimeModelResponse = {
    val root =
      value.objOpt.getOrElse(throw new IllegalArgumentException("invalid-provider-response"))
    val optionalProfileFields = Set(
      "additionalModelResponseFields",
      "performanceConfig",
      "serviceTier",
      "trace"
    )
    val allowed =
      Set("output", "stopReason", "usage", "metrics", "ResponseMetadata") ++ optionalProfileFields
    if (!root.keySet.subsetOf(allowed))
      throw new IllegalArgumentException("unknown-provider-response-field")
    root
      .get("additionalModelResponseFields")
      .foreach(requireEmptyObject(_, "unsupported-model-response-fields"))
    root.get("trace").foreach(requireEmptyObject(_, "unsupported-guardrail-trace"))
    root.get("performanceConfig").foreach(validatePerformanceConfig)
    root.get("serviceTier").foreach(validateServiceTier)
    root
      .get("metrics")
      .foreach(v =>
        if (!v.objOpt.exists(_.keySet.subsetOf(Set("latencyMs"))))
          throw new IllegalArgumentException("invalid-provider-metrics")
      )
    root
      .get("ResponseMetadata")
      .foreach(v =>
        if (
          !v.objOpt.exists(
            _.keySet.subsetOf(Set("RequestId", "HTTPStatusCode", "HTTPHeaders", "RetryAttempts"))
          )
        ) throw new IllegalArgumentException("invalid-response-metadata")
      )
    val stop = root
      .get("stopReason")
      .collect { case Str(s) => s }
      .getOrElse(throw new IllegalArgumentException("missing-stop-reason"))
    if (!Set("end_turn", "stop_sequence", "max_tokens").contains(stop))
      throw new IllegalArgumentException("unsupported-stop-reason")
    val output = root
      .get("output")
      .flatMap(_.objOpt)
      .getOrElse(throw new IllegalArgumentException("missing-output"))
    if (!output.keySet.subsetOf(Set("message")))
      throw new IllegalArgumentException("invalid-output")
    val message = output
      .get("message")
      .flatMap(_.objOpt)
      .getOrElse(throw new IllegalArgumentException("missing-output-message"))
    if (message.keySet != Set("role", "content") || message.get("role") != Some(Str("assistant")))
      throw new IllegalArgumentException("invalid-output-message")
    val blocks = message
      .get("content")
      .flatMap(_.arrOpt)
      .getOrElse(throw new IllegalArgumentException("invalid-content"))
    if (
      blocks.isEmpty || blocks.size > maximumContentBlocks || blocks.exists(b =>
        b.objOpt.forall(o => o.keySet != Set("text") || !o.get("text").exists(_.isInstanceOf[Str]))
      )
    ) throw new IllegalArgumentException("unsupported-content-block")
    val content = blocks.map(_("text").str).mkString
    if (content.getBytes(StandardCharsets.UTF_8).length > maximumResponseBytes)
      throw new IllegalArgumentException("provider-output-too-large")
    val usage = root.get("usage").map { u =>
      val fields = u.objOpt.getOrElse(throw new IllegalArgumentException("invalid-usage"))
      val usageFields = Set(
        "inputTokens",
        "outputTokens",
        "totalTokens",
        "cacheReadInputTokens",
        "cacheWriteInputTokens",
        "cacheDetails"
      )
      if (!fields.keySet.subsetOf(usageFields))
        throw new IllegalArgumentException("unknown-usage-field")
      def count(name: String): Option[Long] = fields.get(name).map {
        case Num(n)
            if n >= 0 && n.isFinite && n == math.floor(n) && n <= maximumReportedTokens.toDouble =>
          n.toLong
        case _ => throw new IllegalArgumentException("invalid-usage-count")
      }
      val in = count("inputTokens"); val out = count("outputTokens");
      val total = count("totalTokens")
      val cacheRead = count("cacheReadInputTokens")
      val cacheWrite = count("cacheWriteInputTokens")
      if (cacheRead.exists(_ != 0L))
        throw new IllegalArgumentException("unsupported-cache-read-usage")
      if (cacheWrite.exists(_ != 0L))
        throw new IllegalArgumentException("unsupported-cache-write-usage")
      fields.get("cacheDetails").foreach(validateCacheDetails)
      if (in.zip(out).exists { case (a, b) => a > maximumReportedTokens - b })
        throw new IllegalArgumentException("invalid-usage-total")
      if (total.exists(t => in.zip(out).exists { case (a, b) => t != a + b }))
        throw new IllegalArgumentException("inconsistent-usage-total")
      RuntimeTokenUsage(in, out)
    }
    RuntimeModelResponse(content, None, usage)
  }

  private def requireEmptyObject(value: Value, failureCode: String): Unit =
    if (!value.objOpt.exists(_.isEmpty)) throw new IllegalArgumentException(failureCode)

  private def validatePerformanceConfig(value: Value): Unit = {
    val fields = value.objOpt.getOrElse(
      throw new IllegalArgumentException("invalid-performance-config")
    )
    if (
      !fields.keySet.subsetOf(Set("latency")) ||
      fields.get("latency").exists(_ != Str("standard"))
    )
      throw new IllegalArgumentException("unsupported-performance-config")
  }

  private def validateServiceTier(value: Value): Unit = {
    val fields = value.objOpt.getOrElse(throw new IllegalArgumentException("invalid-service-tier"))
    if (fields.keySet != Set("type") || fields.get("type") != Some(Str("default")))
      throw new IllegalArgumentException("unsupported-service-tier")
  }

  private def validateCacheDetails(value: Value): Unit = {
    val rows = value.arrOpt.getOrElse(throw new IllegalArgumentException("invalid-cache-details"))
    if (rows.size > 2) throw new IllegalArgumentException("invalid-cache-details")
    val seen = scala.collection.mutable.Set.empty[String]
    rows.foreach { row =>
      val fields = row.objOpt.getOrElse(throw new IllegalArgumentException("invalid-cache-detail"))
      if (fields.keySet != Set("inputTokens", "ttl"))
        throw new IllegalArgumentException("invalid-cache-detail")
      val ttl = fields.get("ttl") match {
        case Some(Str("5m")) => "5m"
        case Some(Str("1h")) => "1h"
        case _               => throw new IllegalArgumentException("invalid-cache-detail-ttl")
      }
      if (!seen.add(ttl)) throw new IllegalArgumentException("duplicate-cache-detail-ttl")
      val inputTokens = fields.get("inputTokens") match {
        case Some(Num(n))
            if n >= 0 && n.isFinite && n == math.floor(n) && n <= maximumReportedTokens.toDouble =>
          n.toLong
        case _ => throw new IllegalArgumentException("invalid-cache-detail-count")
      }
      if (inputTokens != 0L)
        throw new IllegalArgumentException("unsupported-cache-write-details")
    }
  }
}

object BedrockConverseModelProvider {
  private[rag] def validModelId(value: String): Boolean =
    value != null && value.length <= 256 && value.matches("[A-Za-z0-9][A-Za-z0-9._:/-]*")
}
