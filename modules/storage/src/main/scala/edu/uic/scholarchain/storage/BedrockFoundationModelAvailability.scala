package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.time.Instant
import scala.util.control.NonFatal
import ujson.*

/** Read-only result for configured foundation-model metadata. Availability is not a generation or
  * invoke permission check; only the exact AWS availability fields can produce Available.
  */
enum FoundationModelAvailability {
  case Available(modelId: String)
  case NotReady(modelId: String, reason: String)
  case Unknown(modelId: String)
  case Unavailable(modelId: String)
}

trait FoundationModelAvailabilityPort {
  def probe(modelId: String, deadlineEpochMillis: Long): FoundationModelAvailability
}

private[storage] object FoundationModelAvailabilityRequest {
  private val modelIdPattern =
    "[a-z0-9-]{1,63}\\.[a-z0-9-]{1,63}([a-z0-9-]{1,63}\\.){0,2}[a-z0-9-]{1,63}(:[a-z0-9-]{1,63}){0,2}(/[a-z0-9]{12})?"
  def supportedModelId(id: String): Boolean =
    id != null && id.length <= 140 && id.matches(modelIdPattern)
}

/** Explicit exception for the single frozen AWS metadata observation. Bedrock's recorded
  * GetFoundationModelAvailability response omits `:0` for this request only. This is not a general
  * version normalization rule, and callers must opt in by supplying this exact binding.
  */
final case class FoundationModelAvailabilityResponseBindings(bindings: Map[String, String]) {
  private val observedBindings = Map(
    "amazon.nova-micro-v1:0" -> "amazon.nova-micro-v1",
    "amazon.nova-lite-v1:0" -> "amazon.nova-lite-v1"
  )
  require(
    bindings.nonEmpty && bindings.forall { case (requestId, responseId) =>
      observedBindings.get(requestId).contains(responseId)
    },
    "availability response binding is not an explicitly observed exact pair"
  )
  def expectedResponseId(requestId: String): String = bindings.getOrElse(requestId, requestId)
}

/** Bedrock control-plane GetFoundationModelAvailability over the shared bounded signed HTTP client.
  * The caller supplies only required configured IDs (planner and synthesis); the adapter never
  * substitutes aliases, follows profiles/ARNs, invokes a model, or retries.
  */
final class ProductionBedrockFoundationModelAvailabilityPort(
    http: ProductionBoundedStorageHttpClient,
    endpoints: ProductionStorageHttpEndpoints,
    requiredModelIds: Set[String],
    responseBindings: Option[FoundationModelAvailabilityResponseBindings] = None
) extends FoundationModelAvailabilityPort {
  require(http != null && endpoints != null)
  require(requiredModelIds.nonEmpty && requiredModelIds.size <= 2)
  require(requiredModelIds.forall(id => id != null && id.nonEmpty && id.length <= 256))

  def probe(modelId: String, deadlineEpochMillis: Long): FoundationModelAvailability = {
    if (
      modelId == null || !requiredModelIds.contains(modelId) ||
      !FoundationModelAvailabilityRequest.supportedModelId(modelId)
    )
      return FoundationModelAvailability.Unknown(Option(modelId).getOrElse(""))
    if (deadlineEpochMillis <= 0L) return FoundationModelAvailability.Unavailable(modelId)
    val uri = endpoints.bedrockControlPlane.resolve(
      s"/foundation-model-availability/${AwsHttpEncoding.encode(modelId)}"
    )
    val request = StorageHttpRequest(
      StorageHttpOperation.BedrockGetFoundationModelAvailability,
      uri,
      modelId,
      Map("Accept" -> "application/json"),
      Array.emptyByteArray
    )
    try
      FoundationModelAvailabilityDecoder.decode(
        modelId,
        http.send(request, deadlineEpochMillis),
        responseBindings.fold(modelId)(_.expectedResponseId(modelId))
      )
    catch {
      case interrupted: InterruptedException =>
        Thread.currentThread().interrupt()
        throw interrupted
      case NonFatal(_) => FoundationModelAvailability.Unavailable(modelId)
    }
  }
}

private[storage] object FoundationModelAvailabilityDecoder {
  private def nonReady(id: String, reason: String): FoundationModelAvailability =
    FoundationModelAvailability.NotReady(id, reason)

  def decode(id: String, response: StorageHttpResponse): FoundationModelAvailability =
    decode(id, response, id)

  def decode(
      id: String,
      response: StorageHttpResponse,
      expectedResponseId: String
  ): FoundationModelAvailability = {
    if (response.status == 404) return FoundationModelAvailability.Unknown(id)
    if (response.status == 403) return nonReady(id, "AuthorizationUnavailable")
    if (response.status < 200 || response.status >= 300)
      return if (response.status >= 500) FoundationModelAvailability.Unavailable(id)
      else nonReady(id, "AvailabilityRequestRejected")
    try {
      val value = ujson.read(new String(response.body, StandardCharsets.UTF_8))
      if (!value.isInstanceOf[Obj] || !value.obj.get("modelId").contains(Str(expectedResponseId)))
        return nonReady(id, "ResponseBindingMismatch")
      val authorization = value.obj.get("authorizationStatus").collect { case Str(s) => s }
      val entitlement = value.obj.get("entitlementAvailability").collect { case Str(s) => s }
      val region = value.obj.get("regionAvailability").collect { case Str(s) => s }
      val agreement = value.obj.get("agreementAvailability") match {
        case Some(obj: Obj) => obj.obj.get("status").collect { case Str(s) => s }
        case _              => None
      }
      if (authorization.isEmpty || entitlement.isEmpty || region.isEmpty || agreement.isEmpty)
        nonReady(id, "MalformedAvailability")
      else if (authorization.get != "AUTHORIZED") nonReady(id, "AuthorizationUnavailable")
      else if (entitlement.get != "AVAILABLE") nonReady(id, "EntitlementUnavailable")
      else if (region.get != "AVAILABLE") nonReady(id, "RegionUnavailable")
      else if (agreement.get != "AVAILABLE") nonReady(id, "AgreementUnavailable")
      else FoundationModelAvailability.Available(id)
    } catch {
      case NonFatal(_) => nonReady(id, "MalformedAvailability")
    }
  }
}

/** Fresh bounded transports for production service composition. Every converse call and every
  * metadata probe opens and closes one existing storage operation scope; counters and deadlines
  * therefore never age with the HTTP server lifetime.
  */
final case class ProductionScopedBedrockModelTransports(
    generation: ProductionGenerationTransport,
    availability: FoundationModelAvailabilityPort
)

object ProductionScopedBedrockModelTransports {
  def create(
      scopes: ProductionStorageOperationScopeFactory,
      requiredModelIds: Set[String],
      responseBindings: Option[FoundationModelAvailabilityResponseBindings] = None
  ): ProductionScopedBedrockModelTransports = {
    require(scopes != null && requiredModelIds.nonEmpty && requiredModelIds.size <= 2)
    require(
      requiredModelIds.forall(scopes.allowedModelIds.contains),
      "required model is not configured"
    )
    ProductionScopedBedrockModelTransports(
      new ScopedGeneration(scopes, requiredModelIds),
      new ScopedAvailability(scopes, requiredModelIds, responseBindings)
    )
  }

  private final class ScopedGeneration(
      scopes: ProductionStorageOperationScopeFactory,
      requiredModelIds: Set[String]
  ) extends ProductionGenerationTransport {
    def converse(modelId: String, payload: Value, deadline: Instant): Value = {
      require(requiredModelIds.contains(modelId), "model ID is not a required configured model")
      require(payload.isInstanceOf[Obj] && deadline != null)
      val scope = scopes.openUntil(deadline.toEpochMilli)
      try {
        val uri = scopes.bedrockEndpoint.resolve(
          s"/model/${AwsHttpEncoding.encode(modelId)}/converse"
        )
        val response = scope.send(
          StorageHttpRequest(
            StorageHttpOperation.BedrockConverse,
            uri,
            modelId,
            Map("Content-Type" -> "application/json"),
            AwsHttpEncoding.jsonBody(payload)
          )
        )
        if (response.status < 200 || response.status >= 300) {
          val definiteClientRejection = response.status >= 400 && response.status < 500
          throw StorageFailure(
            if (definiteClientRejection) s"BedrockHttp${response.status}"
            else "BedrockOutcomeUncertain",
            "Converse request did not complete successfully",
            retryable = false,
            outcomeUncertain = !definiteClientRejection
          )
        }
        try ujson.read(new String(response.body, StandardCharsets.UTF_8))
        catch {
          case NonFatal(_) =>
            throw StorageFailure(
              "MalformedConverseResponse",
              "Converse returned invalid JSON",
              false,
              outcomeUncertain = true
            )
        }
      } finally scope.close()
    }
  }

  private final class ScopedAvailability(
      scopes: ProductionStorageOperationScopeFactory,
      requiredModelIds: Set[String],
      responseBindings: Option[FoundationModelAvailabilityResponseBindings]
  ) extends FoundationModelAvailabilityPort {
    def probe(modelId: String, deadlineEpochMillis: Long): FoundationModelAvailability = {
      if (
        modelId == null || !requiredModelIds.contains(modelId) ||
        !FoundationModelAvailabilityRequest.supportedModelId(modelId)
      )
        return FoundationModelAvailability.Unknown(Option(modelId).getOrElse(""))
      var scope: ProductionStorageOperationScope = null
      try {
        scope = scopes.openUntil(deadlineEpochMillis)
        val uri = scopes.bedrockControlPlaneEndpoint.resolve(
          s"/foundation-model-availability/${AwsHttpEncoding.encode(modelId)}"
        )
        val response = scope.send(
          StorageHttpRequest(
            StorageHttpOperation.BedrockGetFoundationModelAvailability,
            uri,
            modelId,
            Map("Accept" -> "application/json"),
            Array.emptyByteArray
          )
        )
        FoundationModelAvailabilityDecoder.decode(
          modelId,
          response,
          responseBindings.fold(modelId)(_.expectedResponseId(modelId))
        )
      } catch {
        case interrupted: InterruptedException =>
          Thread.currentThread().interrupt()
          throw interrupted
        case NonFatal(_) => FoundationModelAvailability.Unavailable(modelId)
      } finally {
        if (scope != null) scope.close()
      }
    }
  }
}
