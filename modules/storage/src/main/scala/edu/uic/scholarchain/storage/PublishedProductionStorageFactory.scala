package edu.uic.scholarchain.storage

import java.net.URI

/** Optional, explicitly supplied production embedding dependencies. No provider is selected or
  * constructed by storage; manifests still have to match this provider's pinned identity.
  */
final case class ProductionSemanticIngestionBindings(
    provider: EmbeddingProvider,
    cache: EmbeddingCache
) {
  require(provider != null && cache != null)
}

/** Runtime composition backed by exact versioned S3 provenance plus explicit regional AWS
  * transports. The Phase6 fixture is loaded and verified inside the factory; callers cannot inject
  * an unverified local fixture as the production read source.
  */
object PublishedProductionStorageFactory {
  private[storage] def composeSemanticManifestOperator(
      ingester: SemanticManifestIngester,
      vectors: S3VectorsTransport,
      cache: EmbeddingCache,
      clockMillis: () => Long
  ): BoundedSemanticManifestOperator =
    new BoundedSemanticManifestOperator(ingester, vectors, cache, clockMillis)

  def create(
      config: ProductionStorageConfig,
      publishedRun: PublishedPhase6RunBinding,
      neptuneEndpoint: URI,
      signer: StorageHttpSigner,
      exchangeFactory: () => StorageHttpExchange,
      vectorIndexes: Vector[VectorIndexConfig],
      vectorBucketName: String,
      limits: ProductionStorageHttpScopeLimits,
      clockMillis: () => Long = () => System.currentTimeMillis(),
      expectedRuntimeBindingSha256: Option[String] = None,
      semanticIngestion: Option[ProductionSemanticIngestionBindings] = None
  ): ProductionStorage = {
    require(config.run == publishedRun.expectedRun && config.evidenceBucket == publishedRun.bucket)
    require(signer != null && exchangeFactory != null)
    require(vectorBucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
    RequiredVectorIndexes.requireComplete(vectorIndexes)
    require(vectorIndexes.forall(_.dimension == config.semanticDimension))

    val dynamo = new ScopedProductionDynamoTransport(
      config.region,
      config.physicalTables,
      signer,
      exchangeFactory,
      config.maximumRequestBytes,
      config.maximumResponseBytes,
      limits.perRequestTimeoutMillis,
      limits.scopeTimeoutMillis,
      clockMillis
    )
    val prefixes = Set(config.evidencePrefix, publishedRun.prefix, "semantic-context/").map(p =>
      s"/${config.evidenceBucket}/$p"
    )
    val semanticProviderModelIds = semanticIngestion.map(_.provider.model.modelId).toSet
    val policy = ProductionStorageScopePolicy(
      config.physicalTables.values.toSet,
      prefixes,
      vectorBucketName,
      RequiredVectorIndexes.names.toSet,
      Set(config.semanticModelId) ++ semanticProviderModelIds
    )
    val scopes = ProductionStorageOperationScopeFactory.aws(
      config.region,
      neptuneEndpoint,
      signer,
      exchangeFactory,
      policy,
      limits,
      clockMillis
    )
    val s3Api = new ProductionS3RestApi(
      scopes,
      config.evidenceBucket,
      prefixes.map(_.stripPrefix(s"/${config.evidenceBucket}/"))
    )
    val s3 = new S3ApiTransport(s3Api, config.evidenceBucket)
    val objects =
      new VersionedObjectStore(s3, math.min(limits.maxRequestBytes.toLong, 64L * 1024 * 1024))
    val validated = PublishedPhase6RunLoader.load(publishedRun, s3)

    val state = new DynamoFencedServiceStateStore(
      dynamo,
      config.run,
      expectedRuntimeBindingSha256 = expectedRuntimeBindingSha256
    )
    val audit = new DynamoRuntimeAuditPort(dynamo, config.run)
    val accepted = new AcceptedPhase6ReadAdapter(validated)
    val graph = new NeptuneBoundedGraphReader(
      new NeptuneReadStore(
        new ProductionNeptuneQueryTransport(scopes, neptuneEndpoint),
        "production-runtime"
      ),
      config.run,
      sourceComplete = false
    )
    val vectorApi =
      new ProductionS3VectorsRestApi(scopes, vectorBucketName, RequiredVectorIndexes.names.toSet)
    val vectorTransport = new S3VectorsApiTransport(vectorApi)
    val vectorAdapter = new S3VectorsAdapter(
      vectorTransport,
      new DynamoVectorIdentityRegistry(new ConditionalDynamoStore(dynamo)),
      vectorBucketName,
      vectorIndexes,
      new RetrySleeper { def sleepMillis(millis: Long): Unit = Thread.sleep(millis) }
    )
    val textStore = new VersionedAuthoritativeTextStore(objects, config.evidenceBucket)
    val semantic = new S3VectorSemanticRetriever(vectorAdapter, textStore)
    val semanticIngester = semanticIngestion.map { bindings =>
      require(
        bindings.provider.model.modelId == config.semanticModelId ||
          bindings.provider.model.version(bindings.provider.settings) == config.semanticModelId,
        "semantic provider model/version differs from the reviewed runtime binding"
      )
      require(bindings.provider.model.dimension == config.semanticDimension)
      if (bindings.provider.model.artifactKind == "descriptor")
        require(
          bindings.provider.model == ProductionBedrockTitanV2EmbeddingProvider.modelIdentity &&
            bindings.provider.settings == ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity,
          "provider-managed descriptor does not match the fixed Titan V2 profile"
        )
      new BoundedSemanticManifestIngester(
        bindings.provider,
        bindings.cache,
        textStore,
        vectorAdapter,
        new DynamoSemanticRunLedger(new ConditionalDynamoStore(dynamo)),
        clockMillis
      )
    }
    val semanticManifestOperator = for {
      bindings <- semanticIngestion
      ingester <- semanticIngester
    } yield composeSemanticManifestOperator(ingester, vectorTransport, bindings.cache, clockMillis)

    ProductionStorageFactory.create(
      config,
      ProductionStorageTransports(
        dynamo,
        objects,
        state,
        audit,
        accepted,
        accepted,
        accepted,
        graph,
        Some(semantic),
        config.run,
        semanticIngester,
        semanticManifestOperator
      )
    )
  }
}
