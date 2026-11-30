package edu.uic.scholarchain.storage

import java.net.URI
import java.time.Instant
import ujson.Value

/** Pure JSON boundary for a deployment configured model provider. */
trait ProductionGenerationTransport {
  def converse(modelId: String, payload: Value, deadline: Instant): Value
}

/** Explicit, validated bindings. Values are supplied by the service composition; this type performs
  * no environment, profile, credential, or host fixture discovery.
  */
final case class ProductionStorageConfig(
    region: String,
    physicalTables: Map[String, String],
    evidenceBucket: String,
    evidencePrefix: String,
    run: RunProvenance,
    metricIndexBindings: Map[String, String],
    semanticModelId: String,
    semanticDimension: Int,
    maximumRequestBytes: Int = 1024 * 1024,
    maximumResponseBytes: Int = 1024 * 1024,
    maximumRequests: Int = 8
) {
  require(region == "us-east-2", "production storage region must match Phase 12")
  require(
    physicalTables.keySet == Set(
      "RunLedger",
      "EntityLinkCache",
      "QuerySession",
      "EvidenceBundle",
      "ArtifactRegistry"
    )
  )
  require(
    physicalTables.values.forall(
      _.matches("[A-Za-z0-9_.-]{3,255}")
    ) && physicalTables.values.toSet.size == physicalTables.size
  )
  require(evidenceBucket.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
  require(
    evidencePrefix.startsWith("reports/") && evidencePrefix.endsWith("/") && !evidencePrefix
      .contains("..")
  )
  require(metricIndexBindings.size == 5 && metricIndexBindings.values.forall(_.nonEmpty))
  require(
    semanticModelId.nonEmpty && (
      semanticDimension == 384 ||
        (semanticDimension == ProductionBedrockTitanV2EmbeddingProvider.dimension &&
          Set(
            ProductionBedrockTitanV2EmbeddingProvider.modelId,
            ProductionBedrockTitanV2EmbeddingProvider.modelIdentity.version(
              ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
            )
          ).contains(semanticModelId))
    )
  )
  require(maximumRequestBytes > 0 && maximumResponseBytes > 0 && maximumRequests > 0)
}

/** Transport dependencies are explicitly injected by the owning runtime. */
final case class ProductionStorageTransports(
    dynamo: DynamoTransport,
    evidence: VersionedObjectStore,
    serviceState: FencedServiceStatePort,
    audit: RuntimeAuditPort,
    metrics: MetricReadPort,
    researchers: ResearcherResolutionReadPort,
    communities: CommunityReadPort,
    graph: ResearchGraphReadPort,
    semantic: Option[SemanticRetriever],
    auditRun: RunProvenance,
    semanticIngester: Option[SemanticManifestIngester] = None,
    semanticManifestOperator: Option[BoundedSemanticManifestOperator] = None
)

final case class ProductionStorage(
    serviceState: FencedServiceStatePort,
    audit: RuntimeAuditPort,
    evidence: VersionedObjectStore,
    metrics: MetricReadPort,
    researchers: ResearcherResolutionReadPort,
    communities: CommunityReadPort,
    graph: ResearchGraphReadPort,
    semantic: Option[SemanticRetriever],
    semanticIngester: Option[SemanticManifestIngester] = None,
    semanticManifestOperator: Option[BoundedSemanticManifestOperator] = None
)

object ProductionStorageFactory {

  /** Bind adapters without creating cloud clients or selecting a credential mechanism. */
  def create(
      config: ProductionStorageConfig,
      transports: ProductionStorageTransports
  ): ProductionStorage = {
    require(transports.auditRun == config.run, "audit provenance must match deployment run")
    ProductionStorage(
      transports.serviceState,
      transports.audit,
      transports.evidence,
      transports.metrics,
      transports.researchers,
      transports.communities,
      transports.graph,
      transports.semantic,
      transports.semanticIngester,
      transports.semanticManifestOperator
    )
  }
}
