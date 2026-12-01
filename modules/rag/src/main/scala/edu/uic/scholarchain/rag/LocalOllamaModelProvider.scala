package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.{Identifiers, QueryOperation, CollaborationMetric, RuntimeTokenUsage}
import java.io.InputStream
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, LinkOption, Path, StandardOpenOption}
import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant}
import ujson.*

/** Bounded JSON generation through an explicitly local Ollama `/api/generate` endpoint.
  *
  * This provider has no credential, AWS, or arbitrary remote-host support. It accepts loopback or
  * the fixed Docker-to-host bridge name used to reach a host-local model from the application
  * container, and keeps the model's output as contract JSON for agent-side validation.
  */
final class LocalOllamaModelProvider(
    endpoint: URI,
    configuredModelId: String,
    maxResponseBytes: Int = 256 * 1024,
    connectTimeout: Duration = Duration.ofSeconds(3),
    maxPathDepthLimit: Int = 5,
    traceDirectory: Option[Path] = None
) extends RuntimeModelProvider {
  require(LocalOllamaModelProvider.isApprovedLocalEndpoint(endpoint), "ollama endpoint must be local")
  require(configuredModelId != null && configuredModelId.matches("[A-Za-z0-9._:-]{1,128}"))
  require(maxResponseBytes > 0 && maxResponseBytes <= 1024 * 1024)
  require(maxPathDepthLimit > 0 && maxPathDepthLimit <= 32)
  require(
    !connectTimeout.isNegative && !connectTimeout.isZero &&
      connectTimeout.compareTo(Duration.ofSeconds(10)) <= 0
  )

  private val requestUri = URI.create(endpoint.toString.stripSuffix("/") + "/api/generate")
  private val client = HttpClient
    .newBuilder()
    .connectTimeout(connectTimeout)
    .followRedirects(HttpClient.Redirect.NEVER)
    .build()

  override def complete(request: RuntimeModelRequest, deadline: Instant): RuntimeModelResponse = {
    require(request.modelId == configuredModelId, "local-model-id-mismatch")
    require(request.systemPrompt != null && request.systemPrompt.nonEmpty, "empty-system-prompt")
    require(request.untrustedUserText != null, "empty-model-input")
    val remaining = Duration.between(Instant.now(), deadline)
    if (remaining.isZero || remaining.isNegative)
      throw BoundedProviderCallFailure("deadline-exhausted")

    val (wireInput, evidenceAliases) =
      if (request.contract.promptId == "answer-synthesis")
        aliasSynthesisEvidence(request.untrustedUserText)
      else (request.untrustedUserText, Vector.empty[(String, String)])
    val payload = Obj(
      "model" -> Str(configuredModelId),
      "system" -> Str(request.systemPrompt),
      "prompt" -> Str(wireInput),
      "format" -> outputSchema(request, evidenceAliases.map(_._1)),
      "stream" -> Bool(false),
      "options" -> Obj(
        "temperature" -> Num(0),
        "num_ctx" -> Num(2048),
        "num_predict" -> Num(math.min(request.maxOutputTokens, 256))
      )
    ).render()
    val payloadBytes = payload.getBytes(StandardCharsets.UTF_8)
    require(payloadBytes.length <= 512 * 1024, "local-model-request-too-large")
    val tracePath = createTraceSlot(request)
    val startedNanos = System.nanoTime()
    val timeout = if (remaining.compareTo(Duration.ofMinutes(2)) > 0) Duration.ofMinutes(2) else remaining
    val httpRequest = HttpRequest
      .newBuilder(requestUri)
      .timeout(timeout)
      .header("Content-Type", "application/json")
      .header("Accept", "application/json")
      .POST(HttpRequest.BodyPublishers.ofByteArray(payloadBytes))
      .build()
    val response = try client.send(httpRequest, HttpResponse.BodyHandlers.ofInputStream())
    catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        writeTrace(tracePath, request, payload, None, Array.emptyByteArray, Some("provider-interrupted"), startedNanos, aliases = evidenceAliases)
        throw BoundedProviderCallFailure("provider-interrupted")
      case _: java.net.http.HttpTimeoutException =>
        writeTrace(tracePath, request, payload, None, Array.emptyByteArray, Some("deadline-exhausted"), startedNanos, aliases = evidenceAliases)
        throw BoundedProviderCallFailure("deadline-exhausted")
      case scala.util.control.NonFatal(_) =>
        writeTrace(tracePath, request, payload, None, Array.emptyByteArray, Some("transport-outcome-unknown"), startedNanos, aliases = evidenceAliases)
        throw BoundedProviderCallFailure("transport-outcome-unknown")
    }
    val bytes = try readBounded(response.body(), maxResponseBytes)
    catch {
      case scala.util.control.NonFatal(_) =>
        writeTrace(tracePath, request, payload, Some(response.statusCode()), Array.emptyByteArray, Some("response-read-failed"), startedNanos, aliases = evidenceAliases)
        throw BoundedProviderCallFailure("response-read-failed")
    }
    finally response.body().close()
    if (response.statusCode() < 200 || response.statusCode() >= 300) {
      writeTrace(tracePath, request, payload, Some(response.statusCode()), bytes, Some("local-model-http-status"), startedNanos, aliases = evidenceAliases)
      throw BoundedProviderCallFailure("local-model-http-status")
    }
    if (!deadline.isAfter(Instant.now())) throw BoundedProviderCallFailure("deadline-exhausted")
    try {
      val result = restoreSynthesisAliases(decode(bytes), evidenceAliases)
      writeTrace(tracePath, request, payload, Some(response.statusCode()), bytes, None, startedNanos, Some(result), evidenceAliases)
      result
    } catch {
      case scala.util.control.NonFatal(_) =>
        writeTrace(tracePath, request, payload, Some(response.statusCode()), bytes, Some("local-model-response-invalid"), startedNanos, aliases = evidenceAliases)
        throw BoundedProviderCallFailure("local-model-response-invalid")
    }
  }

  private def outputSchema(request: RuntimeModelRequest, synthesisIds: Vector[String]): Obj = request.contract.promptId match {
    case "query-planner" if request.contract.promptVersion == "v2" =>
      val queryOperations = QueryOperation.values.toVector.map(_.toString)
      val metrics = CollaborationMetric.values.toVector.map(_.toString)
      val period = Obj(
        "type" -> "object",
        "properties" -> Obj("start" -> Obj("type" -> "integer"), "end" -> Obj("type" -> "integer")),
        "required" -> Arr("start", "end"),
        "additionalProperties" -> false
      )
      val nullablePeriod = Obj("anyOf" -> Arr(period, Obj("type" -> "null")))
      val stringList = (maximum: Int) =>
        Obj(
          "type" -> "array",
          "items" -> Obj("type" -> "string", "minLength" -> 1, "maxLength" -> 256),
          "maxItems" -> maximum,
          "uniqueItems" -> true
        )
      Obj(
        "type" -> "object",
        "properties" -> Obj(
          "operations" -> Obj(
            "type" -> "array",
            "items" -> Obj("type" -> "string", "enum" -> Arr.from(queryOperations)),
            "minItems" -> 1,
            "maxItems" -> queryOperations.size
          ),
          "researcherNames" -> stringList(20),
          "window" -> nullablePeriod,
          "comparisonWindow" -> nullablePeriod,
          "topics" -> stringList(20),
          "institutions" -> stringList(20),
          "requestedMetric" -> Obj(
            "anyOf" -> Arr(
              Obj("type" -> "string", "enum" -> Arr.from(metrics)),
              Obj("type" -> "null")
            )
          ),
          "venues" -> stringList(20),
          "maxPathDepth" -> Obj(
            "type" -> "integer",
            "minimum" -> 1,
            "maximum" -> maxPathDepthLimit
          )
        ),
        "required" -> Arr(
          "operations", "researcherNames", "window", "comparisonWindow", "topics",
          "institutions", "requestedMetric", "venues", "maxPathDepth"
        ),
        "additionalProperties" -> false
      )
    case "answer-synthesis" =>
      val ids = synthesisIds
      val itemSchema = if (ids.isEmpty) Obj("type" -> "string")
      else Obj("type" -> "string", "enum" -> Arr.from(ids))
      Obj(
        "type" -> "object",
        "properties" -> Obj(
          "selectedEvidenceIds" -> Obj(
            "type" -> "array",
            "items" -> itemSchema,
            "uniqueItems" -> true,
            "maxItems" -> math.min(20, ids.size)
          ),
          "style" -> Obj("type" -> "string", "enum" -> Arr("concise"))
        ),
        "required" -> Arr("selectedEvidenceIds", "style"),
        "additionalProperties" -> false
      )
    case other => throw new IllegalArgumentException(s"unsupported-local-model-contract:$other")
  }

  private def aliasSynthesisEvidence(input: String): (String, Vector[(String, String)]) = {
    val root = ujson.read(input).obj
    require(root.keySet == Set("question", "facts"), "invalid-synthesis-input")
    require(root.get("question").exists(_.isInstanceOf[Str]), "invalid-synthesis-question")
    val facts = root.get("facts").flatMap(_.arrOpt).getOrElse(
      throw new IllegalArgumentException("invalid-synthesis-facts")
    )
    val ids = facts.map { fact =>
      val fields = fact.obj
      require(fields.keySet == Set("evidenceId", "text"), "invalid-synthesis-fact")
      val id = fields("evidenceId").str
      require(Identifiers.validEvidenceId(id), "invalid-synthesis-evidence-id")
      require(fields("text").isInstanceOf[Str], "invalid-synthesis-fact-text")
      id
    }.toVector
    require(ids.distinct.size == ids.size, "duplicate-synthesis-evidence-id")
    val aliases = ids.indices.map(index => s"e$index" -> ids(index)).toVector
    val aliasById = aliases.map { case (alias, id) => id -> alias }.toMap
    val translated = Obj(
      "question" -> root("question"),
      "facts" -> Arr.from(facts.zip(ids).map { case (fact, id) =>
        Obj("evidenceId" -> aliasById(id), "text" -> fact("text"))
      })
    )
    translated.render() -> aliases
  }

  private def restoreSynthesisAliases(
      response: RuntimeModelResponse,
      aliases: Vector[(String, String)]
  ): RuntimeModelResponse = if (aliases.isEmpty) response else {
    val root = ujson.read(response.content).obj
    require(root.keySet == Set("selectedEvidenceIds", "style"), "invalid-synthesis-output")
    require(root("style") == Str("concise"), "invalid-synthesis-style")
    val ids = root("selectedEvidenceIds").arr.toVector.map(_.str)
    require(
      ids.distinct.size == ids.size && ids.forall(alias => aliases.exists(_._1 == alias)),
      "invalid-synthesis-alias"
    )
    val fullIds = ids.map(alias => aliases.find(_._1 == alias).get._2)
    response.copy(
      content = Obj("selectedEvidenceIds" -> Arr.from(fullIds), "style" -> Str("concise")).render()
    )
  }

  private def writeTrace(
      tracePath: Option[Path],
      request: RuntimeModelRequest,
      payload: String,
      status: Option[Int],
      responseBytes: Array[Byte],
      failure: Option[String],
      startedNanos: Long,
      result: Option[RuntimeModelResponse] = None,
      aliases: Vector[(String, String)] = Vector.empty
  ): Unit = tracePath.foreach { trace =>
    val body = Obj(
      "formatVersion" -> 1,
      "provider" -> "ollama-local",
      "contract" -> Obj(
        "promptId" -> request.contract.promptId,
        "promptVersion" -> request.contract.promptVersion,
        "schemaId" -> request.contract.schemaId,
        "schemaVersion" -> request.contract.schemaVersion
      ),
      "requestedModelId" -> request.modelId,
      "originalUserInput" -> request.untrustedUserText,
      "wireAliasMap" -> Arr.from(aliases.map { case (wire, canonical) =>
        Obj("wireEvidenceId" -> wire, "canonicalEvidenceId" -> canonical)
      }),
      "canonicalDecodedOutput" -> result.map(value => Str(value.content)).getOrElse(Null),
      "servedModelId" -> result.flatMap(_.exposedModelId).map(Str(_)).getOrElse(Null),
      "elapsedMillis" -> math.max(0L, (System.nanoTime() - startedNanos) / 1000000L),
      "tokenUsage" -> result.flatMap(_.usage).map(value => Obj(
        "inputTokens" -> value.inputTokens.map(count => Num(count.toDouble)).getOrElse(Null),
        "outputTokens" -> value.outputTokens.map(count => Num(count.toDouble)).getOrElse(Null)
      )).getOrElse(Null),
      "request" -> ujson.read(payload),
      "httpStatus" -> status.map(Num(_)).getOrElse(Null),
      "responseBytes" -> responseBytes.length,
      "responseSha256" -> sha256(responseBytes),
      "responseBodyBase64" -> java.util.Base64.getEncoder.encodeToString(responseBytes),
      "failureCode" -> failure.map(Str(_)).getOrElse(Null)
    )
    Files.write(
      trace,
      body.render().getBytes(StandardCharsets.UTF_8),
      StandardOpenOption.CREATE_NEW,
      StandardOpenOption.WRITE
    )
  }

  private def createTraceSlot(request: RuntimeModelRequest): Option[Path] =
    traceDirectory.map { directory =>
      require(
        directory.isAbsolute && Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS),
        "local model trace directory must be an existing absolute directory"
      )
      val safeName = request.contract.promptId.replaceAll("[^A-Za-z0-9._-]", "_")
      val callDirectory = directory.resolve(java.util.UUID.randomUUID().toString + "-" + safeName)
      Files.createDirectory(callDirectory)
      callDirectory.resolve("trace.json")
    }

  private def sha256(bytes: Array[Byte]): String =
    java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(bytes)
      .map(value => f"${value & 0xff}%02x")
      .mkString

  private def readBounded(input: InputStream, maximum: Int): Array[Byte] = {
    val output = new java.io.ByteArrayOutputStream(math.min(maximum, 8192))
    val buffer = new Array[Byte](8192)
    var total = 0
    var count = input.read(buffer)
    while (count >= 0) {
      if (count > maximum - total)
        throw new IllegalArgumentException("local-model-response-too-large")
      output.write(buffer, 0, count)
      total += count
      count = input.read(buffer)
    }
    output.toByteArray
  }

  private def decode(bytes: Array[Byte]): RuntimeModelResponse = {
    val decoded = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
      .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
      .decode(java.nio.ByteBuffer.wrap(bytes))
      .toString
    val root = ujson.read(decoded).obj
    val allowed = Set(
      "model", "created_at", "response", "done", "done_reason", "total_duration",
      "load_duration", "prompt_eval_count", "prompt_eval_duration", "eval_count", "eval_duration",
      "context"
    )
    require(root.keySet.subsetOf(allowed), "unknown-local-model-response-field")
    root.get("context").foreach { value =>
      val tokens = value.arrOpt.getOrElse(
        throw new IllegalArgumentException("invalid-local-model-context")
      )
      require(tokens.size <= 8192 && tokens.forall {
        case Num(token) => token.isWhole && token >= 0 && token <= Int.MaxValue
        case _          => false
      }, "invalid-local-model-context")
    }
    val model = root.get("model").collect { case Str(value) if value.nonEmpty && value.length <= 256 => value }
      .getOrElse(throw new IllegalArgumentException("missing-local-model-identity"))
    val text = root.get("response").collect { case Str(value) => value }
      .getOrElse(throw new IllegalArgumentException("missing-local-model-output"))
    require(root.get("done").contains(Bool(true)), "local-model-response-incomplete")
    val input = tokenCount(root, "prompt_eval_count")
    val output = tokenCount(root, "eval_count")
    RuntimeModelResponse(text, Some(model), if (input.nonEmpty || output.nonEmpty) Some(RuntimeTokenUsage(input, output)) else None)
  }

  private def tokenCount(root: collection.Map[String, Value], field: String): Option[Long] =
    root.get(field).map {
      case Num(value) if value.isWhole && value >= 0 && value <= 1000000 => value.toLong
      case _ => throw new IllegalArgumentException("invalid-local-model-token-count")
    }
}

object LocalOllamaModelProvider {
  private[rag] def isApprovedLocalEndpoint(value: URI): Boolean =
    if (value == null || value.getScheme != "http" || value.getRawUserInfo != null ||
        value.getRawQuery != null || value.getRawFragment != null || value.getPort < -1 ||
        value.getPort > 65535 || (value.getRawPath != null && value.getRawPath.nonEmpty && value.getRawPath != "/")) false
    else {
      val host = Option(value.getHost).getOrElse("").toLowerCase(java.util.Locale.ROOT)
      Set("localhost", "127.0.0.1", "::1").contains(host) ||
      (host == "host.docker.internal" && value.getPort == 11434)
    }
}
