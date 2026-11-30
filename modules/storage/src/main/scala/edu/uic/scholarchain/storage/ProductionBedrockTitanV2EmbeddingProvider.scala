package edu.uic.scholarchain.storage

import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.time.Instant
import scala.util.control.NonFatal
import ujson.*

/** Amazon-managed Titan Text Embeddings V2 identity. descriptorSha256 fingerprints this local
  * profile descriptor; it is explicitly not a checkpoint or model-weights digest.
  */
object ProductionBedrockTitanV2EmbeddingProvider {
  val modelId = "amazon.titan-embed-text-v2:0"
  val dimension = 512
  val descriptorBytes: Array[Byte] = CanonicalJson
    .render(
      Obj(
        "schema" -> "scholarchain.embedding-provider-descriptor.v1",
        "provider" -> "amazon-bedrock",
        "modelId" -> modelId,
        "profile" -> "direct-us-east-2-titan-v2-float-l2-512",
        "request" -> Obj(
          "dimensions" -> dimension,
          "normalize" -> true,
          "implicitEmbeddingType" -> "float"
        ),
        "response" -> "embedding-float-array",
        "transport" -> "bedrock-runtime-InvokeModel"
      )
    )
    .getBytes(StandardCharsets.UTF_8)
  val descriptorSha256: String = Hashing.sha256(descriptorBytes)
  val modelIdentity = EmbeddingModelIdentity(
    provider = "amazon-bedrock",
    modelId = modelId,
    revision = "provider-managed",
    artifactSha256 = descriptorSha256,
    licenseId = "aws-bedrock-provider-managed",
    dimension = dimension,
    artifactKind = "descriptor"
  )
  val settingsIdentity: EmbeddingSettingsIdentity = EmbeddingSettingsIdentity(
    normalization = "l2",
    pooling = "provider-titan-v2",
    inputLimitTokens = 8192,
    chunkerVersion = "unicode-utf8-codepoint-v1",
    templateVersion = "phase8-template-v1",
    settingsHash = Hashing.sha256(descriptorBytes)
  )

  def create(
      http: ProductionBoundedStorageHttpClient,
      region: String
  ): ProductionBedrockTitanV2EmbeddingProvider = {
    require(region == "us-east-2", "Titan profile is approved only for direct us-east-2")
    new ProductionBedrockTitanV2EmbeddingProvider(
      http,
      ProductionStorageHttpEndpoints.aws(region).bedrock
    )
  }
}

final class ProductionBedrockTitanV2EmbeddingProvider private[storage] (
    http: ProductionBoundedStorageHttpClient,
    endpoint: java.net.URI
) extends EmbeddingProvider {
  import ProductionBedrockTitanV2EmbeddingProvider.*
  require(http != null)
  val model: EmbeddingModelIdentity = modelIdentity
  val settings: EmbeddingSettingsIdentity = settingsIdentity
  private val maxTextBytes = 16 * 1024

  private def decodeUtf8(bytes: Vector[Byte]): String =
    StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
      .decode(ByteBuffer.wrap(bytes.toArray))
      .toString

  def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = {
    require(inputs.nonEmpty && inputs.size <= 50, "Titan embedding batch is outside the bound")
    inputs.map { input =>
      require(
        input.textUtf8.nonEmpty && input.textUtf8.size <= maxTextBytes,
        "Titan embedding input is empty or exceeds the UTF-8 byte bound"
      )
      val expectedHash = Hashing.sha256(input.textUtf8.toArray)
      require(input.textHash == expectedHash, "embedding input hash differs from exact UTF-8 bytes")
      val text = decodeUtf8(input.textUtf8)
      val payload = Obj("inputText" -> text, "dimensions" -> dimension, "normalize" -> true)
      val uri = endpoint.resolve(s"/model/${AwsHttpEncoding.encode(modelId)}/invoke")
      val request = StorageHttpRequest(
        StorageHttpOperation.BedrockInvokeModel,
        uri,
        modelId,
        Map("Content-Type" -> "application/json"),
        AwsHttpEncoding.jsonBody(payload)
      )
      val response = http.send(request)
      if (response.status < 200 || response.status >= 300) {
        val clientRejection = response.status >= 400 && response.status < 500
        throw StorageFailure(
          if (clientRejection) s"BedrockHttp${response.status}" else "BedrockOutcomeUncertain",
          "Titan embedding request did not complete successfully",
          retryable = false,
          outcomeUncertain = !clientRejection
        )
      }
      val parsed = try ujson.read(new String(response.body, StandardCharsets.UTF_8))
      catch {
        case NonFatal(_) =>
          throw StorageFailure(
            "MalformedEmbeddingResponse",
            "Titan returned invalid JSON",
            false,
            outcomeUncertain = true
          )
      }
      val values = try {
        require(
          parsed.isInstanceOf[Obj] && parsed.obj.keySet == Set(
            "embedding",
            "embeddingsByType",
            "inputTextTokenCount"
          )
        )
        val tokenCount = parsed("inputTextTokenCount").num
        require(tokenCount.isWhole && tokenCount >= 1 && tokenCount <= settings.inputLimitTokens)
        val byType = parsed("embeddingsByType").obj
        require(
          byType.keySet == Set("float"),
          "Titan float-only request must return only float embeddings"
        )
        def decodeArray(value: Value): Vector[Float] = value.arr.map { item =>
          val number = item.num
          require(number.isFinite && number >= -1.0001 && number <= 1.0001)
          number.toFloat
        }.toVector
        val topLevel = decodeArray(parsed("embedding"))
        val typed = decodeArray(byType("float"))
        require(topLevel == typed, "Titan embedding fields disagree")
        topLevel
      } catch {
        case NonFatal(_) =>
          throw StorageFailure(
            "InvalidEmbeddingResponse",
            "Titan embedding response failed schema or finite-value checks",
            false,
            outcomeUncertain = true
          )
      }
      if (values.size != dimension)
        throw StorageFailure(
          "InvalidEmbeddingDimension",
          "Titan embedding response has the wrong dimension",
          false,
          outcomeUncertain = true
        )
      val norm = math.sqrt(values.iterator.map(v => v.toDouble * v.toDouble).sum)
      if (!norm.isFinite || math.abs(norm - 1.0) > 1e-3)
        throw StorageFailure(
          "InvalidEmbeddingNorm",
          "Titan normalized embedding is not unit length",
          false,
          outcomeUncertain = true
        )
      EmbeddedVector(expectedHash, values)
    }
  }
}
