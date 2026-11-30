package edu.uic.scholarchain.services

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.rag.*
import edu.uic.scholarchain.storage.*
import java.nio.file.Paths
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{Clock, Duration, Instant}
import javax.net.ssl.SSLContext
import scala.util.control.NonFatal
import java.util.concurrent.{Callable, Executors, TimeUnit}

/** Explicit production dependencies produced by the nested runtime-config binder. */
final case class ProductionServiceRuntimeBindings(
    storage: Option[ProductionStorage],
    workflowConfig: Option[RuntimeWorkflowConfig],
    plannerModelId: Option[String],
    synthesisModelId: Option[String],
    allowedModelIds: Set[String],
    modelProvider: Option[RuntimeModelProvider],
    embeddingProvider: Option[EmbeddingProvider],
    dispatch: Option[edu.uic.scholarchain.services.ProductionWorkflowDispatchPort],
    queue: Option[DurableJobDeliveryPort],
    queryOperations: Option[ProductionQueryOperations],
    queryCoordinator: Option[ProductionDurableQueryCoordinator],
    workflowDispatchReady: Boolean,
    workerBusinessId: String,
    sourceId: String,
    runId: String,
    queueVisibilitySeconds: Int = 180,
    workerLease: Duration = Duration.ofSeconds(60),
    readinessChecks: Vector[() => Boolean],
    closeResources: Vector[AutoCloseable] = Vector.empty,
    tlsContext: Option[SSLContext] = None,
    peerTrustContext: Option[SSLContext] = None,
    clock: Clock = Clock.systemUTC(),
    publicGraphReads: Option[GraphReadService] = None,
    telemetry: Option[BoundedProductionTelemetry] = None,
    semanticIngester: Option[SemanticManifestIngester] = None,
    acceptSemanticChunks: Boolean = false
) {
  require(storage != null)
  require(workerBusinessId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,255}"))
  require(
    sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}") && runId.matches(
      "[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
    )
  )
  require(
    queueVisibilitySeconds >= 1 && queueVisibilitySeconds <= 180 && readinessChecks != null && readinessChecks.nonEmpty
  )
  require(closeResources.forall(_ != null))
  require(!acceptSemanticChunks || semanticIngester.nonEmpty)
}

private final class BoundedProductionReadiness(
    checks: Vector[() => Boolean],
    clock: Clock,
    refreshMillis: Long = 5000L
) extends ProductionDependencyReadiness {
  require(checks.nonEmpty && clock != null && refreshMillis >= 250L && refreshMillis <= 30000L)
  private var nextCheckAt = Long.MinValue
  private var cached = false
  override def isReady(): Boolean = synchronized {
    val now = clock.millis()
    if (now < nextCheckAt) cached
    else {
      cached = try checks.forall(_())
      catch { case NonFatal(_) => false }
      nextCheckAt = now + refreshMillis
      cached
    }
  }
}

/** Constructs handlers for exactly one selected role from already validated, owner-built ports.
  * Missing query dispatch or worker queue remains not-ready; it never selects local fixture state.
  */
object ProductionServiceRuntimeFactory {

  /** Keep each internal RPC below the role HTTP request deadline while honoring shorter caller
    * limits.
    */
  private[services] val InternalRagRpcMaxCallDuration: Duration = Duration.ofSeconds(10)

  private[services] def internalRagRpcBounds(clock: Clock): ProductionRagRpcBounds =
    ProductionRagRpcBounds(
      maxDeadline = InternalRagRpcMaxCallDuration,
      clock = clock
    )

  private[services] def foundationModelsAvailable(
      availability: FoundationModelAvailabilityPort,
      requiredModelIds: Set[String],
      deadlineEpochMillis: Long
  ): Boolean = {
    if (
      availability == null || requiredModelIds.isEmpty || requiredModelIds.size > 2 || deadlineEpochMillis <= 0L
    )
      return false
    requiredModelIds.forall { modelId =>
      try
        availability.probe(modelId, deadlineEpochMillis) == FoundationModelAvailability.Available(
          modelId
        )
      catch { case NonFatal(_) => false }
    }
  }

  /** Hash the complete non-secret declared runtime binding. Credential values are injected
    * separately and never enter the fingerprint.
    */
  private def runtimeBindingSha256(runtime: ProductionServiceRuntimeConfig): String = {
    val bytes = runtime.canonicalBindingJson.getBytes(StandardCharsets.UTF_8)
    MessageDigest
      .getInstance("SHA-256")
      .digest(bytes)
      .iterator
      .map(b => f"${b & 0xff}%02x")
      .mkString
  }
  private def workerPeersReady(
      rpc: ProductionHttpRagRpc,
      credentials: OpaqueBearerCredentials
  ): Boolean = {
    val roles = Vector("graph", "vector", "ranking", "synthesis", "verification")
    val executor = Executors.newFixedThreadPool(roles.size)
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4L)
    val tasks = roles.map(role =>
      executor.submit(new Callable[Boolean] {
        override def call(): Boolean = ProductionServiceRole.parse(role).toOption.exists { target =>
          credentials.serviceTokenFor(ProductionServiceRole.Worker, target).nonEmpty && rpc
            .peerReady(role)
        }
      })
    )
    try
      tasks.forall { task =>
        val remaining = deadline - System.nanoTime()
        remaining > 0L && task.get(remaining, TimeUnit.NANOSECONDS)
      }
    catch { case NonFatal(_) => false }
    finally {
      tasks.foreach(_.cancel(true))
      executor.shutdownNow()
    }
  }

  /** Closed-schema Main binder. The parsed service contract does not embed runtime dependencies;
    * until the nested runtime block is present this deliberately refuses to start the process.
    */
  def bind(
      config: ProductionServiceConfig,
      credentials: OpaqueBearerCredentials
  ): Either[String, ProductionRuntimeComponents] =
    bind(config, credentials, name => sys.env.get(name))

  /** Runtime values are read only from names in the strict non-secret JSON block. */
  def bind(
      config: ProductionServiceConfig,
      credentials: OpaqueBearerCredentials,
      injectedEnvironment: String => Option[String]
  ): Either[String, ProductionRuntimeComponents] = {
    val acquired = scala.collection.mutable.ArrayBuffer.empty[AutoCloseable]
    try {
      val runtime = config.runtime match {
        case Some(value) => value
        case None        => return Left("production runtime configuration is incomplete")
      }
      val injectedSecrets = scala.collection.mutable.ArrayBuffer.empty[String]
      val requiredJvm = Map(
        "jdk.httpclient.disableRetryConnect" -> "true",
        "jdk.httpclient.enableAllMethodRetry" -> "false",
        "jdk.httpclient.redirects.retrylimit" -> "1"
      )
      if (!requiredJvm.forall { case (name, value) => System.getProperty(name) == value })
        return Left("required bounded HTTP client JVM flags are missing")
      def secret(name: String): String = {
        val value = injectedEnvironment(name)
          .filter(_.nonEmpty)
          .getOrElse(throw IllegalStateException("runtime injection missing"))
        injectedSecrets += value
        value
      }
      def loadTlsFromInjected(
          name: String,
          passwordName: String,
          trustOnly: Boolean
      ): SSLContext = {
        val encoded = injectedEnvironment(name)
          .filter(_.nonEmpty)
          .filter(_.length <= 64 * 1024)
          .getOrElse(throw IllegalStateException("runtime TLS injection is unavailable"))
        val decoded = ProductionTlsContext
          .decodeInjectedPkcs12(encoded)
          .fold(error => throw IllegalStateException(error), identity)
        try {
          val password = secret(passwordName).toCharArray
          val loaded =
            if (trustOnly) ProductionTlsContext.loadTrustPkcs12(decoded, password)
            else ProductionTlsContext.loadPkcs12(decoded, password)
          loaded.fold(error => throw IllegalStateException(error), identity)
        } finally java.util.Arrays.fill(decoded, 0.toByte)
      }
      val tlsContext = runtime.tlsServerKeyStore
        .map { path =>
          ProductionTlsContext
            .loadPkcs12(
              Paths.get(path),
              secret(runtime.tlsServerPasswordEnvironmentName.get).toCharArray
            )
            .fold(error => throw IllegalStateException(error), identity)
        }
        .orElse(
          runtime.tlsServerKeyStoreBase64EnvironmentName.map(name =>
            loadTlsFromInjected(
              name,
              runtime.tlsServerPasswordEnvironmentName.get,
              trustOnly = false
            )
          )
        )
      val peerTrust = runtime.tlsPeerTrustStore
        .map { path =>
          ProductionTlsContext
            .loadTrustPkcs12(
              Paths.get(path),
              secret(runtime.tlsPeerTrustPasswordEnvironmentName.get).toCharArray
            )
            .fold(error => throw IllegalStateException(error), identity)
        }
        .orElse(
          runtime.tlsPeerTrustStoreBase64EnvironmentName.map(name =>
            loadTlsFromInjected(
              name,
              runtime.tlsPeerTrustPasswordEnvironmentName.get,
              trustOnly = true
            )
          )
        )
      val telemetry = new BoundedProductionTelemetry(
        Set(runtime.plannerModelId, runtime.synthesisModelId),
        runtime.enableSemanticChunkIngestion
      )
      if (config.role == ProductionServiceRole.Query) {
        val rpc = new ProductionHttpRagRpc(
          config,
          credentials,
          Caller("service:query", Set("rpc:delegate:query")),
          () => ProductionDelegationContext.current.getOrElse(""),
          clock = Clock.systemUTC(),
          tlsTrustContext = peerTrust
        )
        val query = new ProductionRemoteQueryOperations(rpc)
        val readiness =
          new BoundedProductionReadiness(Vector(() => rpc.peerReady("worker")), Clock.systemUTC())
        return Right(
          ProductionRuntimeComponents(
            config.role,
            credentials,
            new ProductionRoleApplication(config.role, None, Some(query), None),
            readiness,
            telemetry,
            () => (),
            tlsContext
          )
        )
      }
      if (config.role == ProductionServiceRole.Verification) {
        val verificationBindings = ProductionServiceRuntimeBindings(
          storage = None,
          workflowConfig = None,
          plannerModelId = None,
          synthesisModelId = None,
          allowedModelIds = runtime.allowedModelIds,
          modelProvider = None,
          embeddingProvider = None,
          dispatch = None,
          queue = None,
          queryOperations = None,
          queryCoordinator = None,
          workflowDispatchReady = false,
          workerBusinessId = runtime.workerBusinessId,
          sourceId = runtime.sourceId,
          runId = runtime.runId,
          readinessChecks = Vector(() => true),
          tlsContext = tlsContext,
          peerTrustContext = peerTrust,
          telemetry = Some(telemetry)
        )
        return build(config, credentials, verificationBindings).map(components =>
          components.copy(runtimeSecretGuard =
            RuntimeSecretReflectionGuard.fromInjected(injectedSecrets.toVector)
          )
        )
      }
      val signer: StorageHttpSigner = runtime.credentialMode match {
        case "explicit-session" =>
          val aws = AwsStaticSessionCredentials.fromExplicitValues(
            secret(runtime.awsCredentialEnvironmentNames("accessKeyId")),
            secret(runtime.awsCredentialEnvironmentNames("secretAccessKey")),
            secret(runtime.awsCredentialEnvironmentNames("sessionToken"))
          )
          new AwsV4StorageRequestSigner(aws, runtime.storage.region)
        case "ecs-task-role" =>
          EcsTaskRoleCredentialProvider
            .fromExplicitRelativeUri(
              secret(runtime.ecsCredentialsRelativeUriEnvironmentName.get),
              runtime.taskRoleArn,
              runtime.accountId
            )
            .signer(runtime.storage.region)
        case _ => return Left("unsupported explicit AWS credential mode")
      }
      // The JDK HttpClient is immutable and safe to share across the role's scoped operations.
      // Storage scopes still create fresh per-operation guards; Java 17 HttpClient has no close
      // method, so the exchange's close hook is intentionally a no-op and its lifetime is bounded
      // by the role runtime references.
      val roleHttpExchange = new InstrumentedStorageHttpExchange(
        new ProductionJdkStorageHttpExchange(
          math
            .max(runtime.storage.maximumRequestBytes, runtime.storage.maximumResponseBytes)
            .toLong,
          runtime.storageScopeLimits.perRequestTimeoutMillis
        ),
        telemetry
      )
      acquired += roleHttpExchange
      val exchangeFactory = () => roleHttpExchange
      val modelIdentity = config.embeddingModelIdentity
      val embeddingSettings = config.embeddingSettingsIdentity
      val expectedSemanticModel = modelIdentity.version(embeddingSettings)
      val indexProfileMatches = runtime.storage.semanticDimension == modelIdentity.dimension &&
        runtime.vectorIndexes.forall(index =>
          index.dimension == modelIdentity.dimension && index.modelVersion == expectedSemanticModel
        )
      if (runtime.storage.semanticModelId != expectedSemanticModel || !indexProfileMatches)
        return Left("runtime vector indexes differ from the configured embedding profile")
      val embedding =
        if (config.role == ProductionServiceRole.Vector || runtime.enableSemanticChunkIngestion) {
          config.embeddingProfile match {
            case ProductionServiceConfig.legacyEmbeddingProfile =>
              val workerBinding = runtime.miniLm match {
                case Some(value) => value
                case None        => return Left("local MiniLM embedding runtime is missing")
              }
              Some(ProductionMiniLmProcessEmbeddingProvider.create(workerBinding))
            case ProductionServiceConfig.bedrockTitanV2Profile =>
              Some(new EmbeddingProvider {
                override val model: EmbeddingModelIdentity =
                  ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
                override val settings: EmbeddingSettingsIdentity =
                  ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
                override def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = {
                  require(
                    inputs.nonEmpty && inputs.size <= runtime.storage.maximumRequests,
                    "embedding batch exceeds configured request bound"
                  )
                  val delegate = new ProductionJdkStorageHttpExchange(
                    math
                      .max(
                        runtime.storage.maximumRequestBytes,
                        runtime.storage.maximumResponseBytes
                      )
                      .toLong,
                    runtime.storageScopeLimits.perRequestTimeoutMillis
                  )
                  val exchange = new InstrumentedStorageHttpExchange(delegate, telemetry)
                  val http = new ProductionBoundedStorageHttpClient(
                    ProductionStorageHttpEndpoints.aws(runtime.storage.region),
                    Some(signer),
                    exchange,
                    runtime.storage.maximumRequestBytes,
                    runtime.storage.maximumResponseBytes,
                    inputs.size,
                    Math.addExact(
                      System.currentTimeMillis(),
                      runtime.storageScopeLimits.scopeTimeoutMillis
                    ),
                    runtime.storageScopeLimits.perRequestTimeoutMillis
                  )
                  try
                    ProductionBedrockTitanV2EmbeddingProvider
                      .create(http, runtime.storage.region)
                      .embed(inputs)
                  finally { http.close(); exchange.close() }
                }
              })
            case _ => return Left("unsupported embedding profile")
          }
        } else None
      val semanticIngestion = if (runtime.enableSemanticChunkIngestion) {
        val provider = embedding match {
          case Some(value) => value
          case None        => return Left("semantic CPU embedding provider is missing")
        }
        Some(ProductionSemanticIngestionBindings(provider, new BoundedInMemoryEmbeddingCache(128)))
      } else None
      val storage =
        if (
          Set(
            ProductionServiceRole.Graph,
            ProductionServiceRole.Vector,
            ProductionServiceRole.Ranking,
            ProductionServiceRole.Worker
          ).contains(config.role)
        )
          Some(
            PublishedProductionStorageFactory.create(
              runtime.storage,
              runtime.publishedRun,
              runtime.neptuneEndpoint,
              signer,
              exchangeFactory,
              runtime.vectorIndexes,
              runtime.vectorBucketName,
              runtime.storageScopeLimits,
              expectedRuntimeBindingSha256 = Some(runtimeBindingSha256(runtime)),
              semanticIngestion = semanticIngestion
            )
          )
        else None
      val stepFunctions = if (config.role == ProductionServiceRole.Worker) {
        val arn = runtime.stateMachineArn match {
          case Some(value) => value
          case None        => return Left("worker state machine is missing")
        }
        val definitionHash = runtime.stateMachineDefinitionSha256 match {
          case Some(value) => value
          case None        => return Left("worker state machine definition binding is missing")
        }
        Some(
          ProductionStepFunctionsDispatchTransport.create(
            StepFunctionsExecutionBinding(
              runtime.storage.region,
              runtime.accountId,
              arn,
              definitionHash,
              runtime.sourceId,
              runtime.runId
            ),
            signer,
            exchangeFactory
          )
        )
      } else None
      val workflowDispatch: Option[edu.uic.scholarchain.services.ProductionWorkflowDispatchPort] =
        stepFunctions.map { transport =>
          new edu.uic.scholarchain.services.ProductionWorkflowDispatchPort {
            override def ensureDispatched(
                callerId: String,
                jobId: String,
                queryId: String,
                requestDigest: String,
                reservationCreatedAt: Instant,
                deadline: Instant
            ): Either[String, Unit] = {
              val businessId = ProductionWorkflowBusinessId.forReservation(
                runtime.workerBusinessId,
                callerId,
                jobId,
                requestDigest,
                runtime.sourceId,
                runtime.runId
              )
              transport.dispatch(
                WorkflowDispatchRequest(
                  businessId,
                  jobId,
                  callerId,
                  requestDigest,
                  runtime.sourceId,
                  runtime.runId,
                  reservationCreatedAt.toEpochMilli
                )
              ) match {
                case WorkflowDispatchResult.Accepted(_, _) |
                    WorkflowDispatchResult.AlreadyDispatched(_, _, _) =>
                  Right(())
                case WorkflowDispatchResult.Uncertain(_) =>
                  Left("workflow-dispatch-outcome-uncertain")
                case WorkflowDispatchResult.Rejected(code) =>
                  Left(
                    if (code.matches("[A-Za-z0-9_-]{1,64}")) code else "workflow-dispatch-rejected"
                  )
              }
            }
          }
        }
      val requiredSynthesisModels = Set(runtime.plannerModelId, runtime.synthesisModelId)
      val synthesisModelTransports = if (config.role == ProductionServiceRole.Synthesis) {
        val prefixes =
          Set(runtime.storage.evidencePrefix, runtime.publishedRun.prefix, "semantic-context/")
            .map(prefix => s"/${runtime.storage.evidenceBucket}/$prefix")
        val policy = ProductionStorageScopePolicy(
          runtime.storage.physicalTables.values.toSet,
          prefixes,
          runtime.vectorBucketName,
          RequiredVectorIndexes.names.toSet,
          runtime.allowedModelIds
        )
        val scopes = ProductionStorageOperationScopeFactory.aws(
          runtime.storage.region,
          runtime.neptuneEndpoint,
          signer,
          exchangeFactory,
          policy,
          runtime.storageScopeLimits
        )
        Some(
          ProductionScopedBedrockModelTransports.create(
            scopes,
            requiredSynthesisModels,
            runtime.availabilityResponseBindings
          )
        )
      } else None
      val workerGateVerified = stepFunctions
        .collect { case probe: ProductionWorkerGateProbe =>
          probe.probeProductionWorkerGate().productionReady
        }
        .getOrElse(false)
      val modelProvider = synthesisModelTransports.map(t =>
        new BedrockConverseModelProvider(t.generation, runtime.allowedModelIds)
      )
      val queue =
        if (config.role == ProductionServiceRole.Worker)
          runtime.queue
            .map(q => new ProductionSqsJobDeliveryTransport(q, Some(signer), exchangeFactory))
        else None
      queue.foreach(acquired += _)
      val storageProbe = () =>
        storage.forall(
          _.serviceState
            .getQuery("scholarchain-readiness-probe", "query:production:" + ("0" * 64))
            .isRight
        )
      val graphWindow = runtime.workflow.defaultWindow.orElse(
        runtime.publishedRun.expectedRun.windowStart
          .zip(runtime.publishedRun.expectedRun.windowEnd)
          .headOption
          .map { case (start, end) => YearWindow(start, end) }
      )
      val graphProbe =
        if (config.role == ProductionServiceRole.Graph)
          Vector(() =>
            graphWindow.exists { window =>
              storage.exists { configured =>
                configured.graph.researcherIds(
                  window,
                  runtime.workflow.graphRunId,
                  1,
                  Instant.now().plusMillis(runtime.storageScopeLimits.perRequestTimeoutMillis)
                ) match {
                  case BoundedRead.Found(_, provenance, true) =>
                    provenance.runId == runtime.workflow.graphRunId
                  case _ => false
                }
              }
            }
          )
        else Vector.empty
      val publicGraphGuard = if (config.role == ProductionServiceRole.Graph) {
        val serviceConfig = ServiceConfig
          .load(com.typesafe.config.ConfigFactory.empty())
          .fold(error => throw IllegalStateException(error), identity)
        val dependencyGuard = new ServiceDependencyGuard(
          failureThreshold = serviceConfig.breakerFailureThreshold,
          openForMillis = serviceConfig.breakerOpenMillis.toLong
        )
        acquired += dependencyGuard
        Some(dependencyGuard)
      } else None
      val publicGraphReads = publicGraphGuard.map { dependencyGuard =>
        val serviceConfig = ServiceConfig
          .load(com.typesafe.config.ConfigFactory.empty())
          .fold(error => throw IllegalStateException(error), identity)
        new GraphReadService(
          serviceConfig,
          storage.map(_.graph),
          runtime.workflow.graphRunId,
          runtime.workflow.defaultWindow,
          dependencyGuard
        )
      }
      val queueProbe =
        if (config.role == ProductionServiceRole.Worker)
          queue.toVector.map(q =>
            () =>
              q.queueAttributes() match {
                case Right(attributes) =>
                  telemetry.recordQueueAttributes(attributes)
                  attributes.fifo &&
                  attributes.visibilityTimeoutSeconds == runtime.queue.get.visibilityTimeoutSeconds
                case Left(_) => false
              }
          ) ++
            stepFunctions.toVector.collect { case probe: ProductionWorkerGateProbe =>
              () => probe.probeProductionWorkerGate().productionReady
            }
        else Vector.empty
      val resources = queue.toVector ++ publicGraphGuard.toVector ++ Vector(roleHttpExchange)
      val workerRpc =
        if (config.role == ProductionServiceRole.Worker)
          Some(
            new ProductionHttpRagRpc(
              config,
              credentials,
              Caller("service:worker", Set("rpc:delegate:worker")),
              () => "",
              clock = Clock.systemUTC(),
              tlsTrustContext = peerTrust
            )
          )
        else None
      val queryCoordinator = if (config.role == ProductionServiceRole.Worker) {
        val workerStorage = storage match {
          case Some(value) => value
          case None        => return Left("worker storage is missing")
        }
        val dispatcher = workflowDispatch match {
          case Some(value) => value
          case None        => return Left("worker workflow dispatcher is missing")
        }
        Some(
          new ProductionDurableQueryCoordinator(
            workerStorage.serviceState,
            dispatcher,
            Duration.ofDays(4),
            Duration.ofMinutes(2)
          )
        )
      } else None
      val synthesisModelProbe = synthesisModelTransports.toVector.map { transports => () =>
        {
          val timeoutMillis = math.min(4000L, runtime.storageScopeLimits.scopeTimeoutMillis)
          val deadline = Math.addExact(System.currentTimeMillis(), timeoutMillis)
          foundationModelsAvailable(transports.availability, requiredSynthesisModels, deadline)
        }
      }
      val bindings = ProductionServiceRuntimeBindings(
        storage = storage,
        workflowConfig = Some(runtime.workflow),
        plannerModelId = Some(runtime.plannerModelId),
        synthesisModelId = Some(runtime.synthesisModelId),
        allowedModelIds = runtime.allowedModelIds,
        modelProvider = modelProvider,
        embeddingProvider = embedding,
        dispatch = workflowDispatch,
        queue = queue,
        queryOperations = None,
        queryCoordinator = queryCoordinator,
        workflowDispatchReady = workflowDispatch.nonEmpty,
        workerBusinessId = runtime.workerBusinessId,
        sourceId = runtime.sourceId,
        runId = runtime.runId,
        queueVisibilitySeconds = runtime.queue.map(_.visibilityTimeoutSeconds).getOrElse(180),
        closeResources = resources,
        tlsContext = tlsContext,
        peerTrustContext = peerTrust,
        publicGraphReads = publicGraphReads,
        telemetry = Some(telemetry),
        semanticIngester =
          if (runtime.enableSemanticChunkIngestion)
            storage.flatMap(_.semanticIngester)
          else None,
        acceptSemanticChunks = runtime.enableSemanticChunkIngestion,
        readinessChecks =
          (Vector(storageProbe) ++ graphProbe ++ queueProbe ++ synthesisModelProbe ++
            (if (config.role == ProductionServiceRole.Worker)
               Vector(
                 () => workerRpc.exists(rpc => workerPeersReady(rpc, credentials)),
                 () => workerGateVerified
               )
             else Vector.empty))
      )
      val result = ProductionServiceRuntimeFactory.build(config, credentials, bindings)
      if (result.isLeft)
        acquired.reverseIterator.foreach(r =>
          try r.close()
          catch { case NonFatal(_) => () }
        )
      result.map(components =>
        components.copy(
          runtimeSecretGuard = RuntimeSecretReflectionGuard.fromInjected(injectedSecrets.toVector)
        )
      )
    } catch {
      case NonFatal(_) =>
        acquired.reverseIterator.foreach(r =>
          try r.close()
          catch { case NonFatal(_) => () }
        )
        Left("production runtime dependencies could not be initialized")
    }
  }

  def build(
      config: ProductionServiceConfig,
      credentials: OpaqueBearerCredentials,
      bindings: ProductionServiceRuntimeBindings
  ): Either[String, ProductionRuntimeComponents] = {
    if (config == null || credentials == null || bindings == null)
      return Left("production runtime bindings are unavailable")
    var worker: ProductionDurableWorkerCoordinator = null
    var consumer: ProductionDurableWorkerConsumer = null
    val telemetry = bindings.telemetry.getOrElse(
      new BoundedProductionTelemetry(
        bindings.plannerModelId.toSet ++ bindings.synthesisModelId.toSet,
        bindings.acceptSemanticChunks
      )
    )
    try {
      val role = config.role
      val ragPorts = role match {
        case ProductionServiceRole.Graph =>
          val storage = bindings.storage match {
            case Some(value) => value; case None => return Left("graph storage is missing")
          }
          Some(ProductionRagLocalPorts(graph = Some(storage.graph)))
        case ProductionServiceRole.Ranking =>
          val storage = bindings.storage match {
            case Some(value) => value; case None => return Left("ranking storage is missing")
          }
          Some(
            ProductionRagLocalPorts(
              researchers = Some(storage.researchers),
              metrics = Some(storage.metrics),
              communities = Some(storage.communities)
            )
          )
        case ProductionServiceRole.Vector =>
          val storage = bindings.storage match {
            case Some(value) => value;
            case None        => return Left("configured vector role has no storage")
          }
          val semanticStore = storage.semantic match {
            case Some(value) => value;
            case None        => return Left("configured vector role has no semantic retriever")
          }
          val embeddingRuntime = bindings.embeddingProvider match {
            case Some(value) => value;
            case None        => return Left("configured vector role has no embedding provider")
          }
          val embeddingModel = config.embeddingModelIdentity
          val embeddingSettings = config.embeddingSettingsIdentity
          val queryEmbedding =
            new StorageQueryEmbeddingProvider(embeddingRuntime, embeddingModel, embeddingSettings)
          val semantic = new SemanticContextAgent(
            queryEmbedding,
            semanticStore,
            embeddingModel,
            embeddingSettings,
            10,
            256 * 1024
          )
          Some(ProductionRagLocalPorts(semantic = Some(semantic)))
        case ProductionServiceRole.Synthesis =>
          val provider = bindings.modelProvider match {
            case Some(value) => value;
            case None        => return Left("configured synthesis role has no generation provider")
          }
          Some(
            ProductionRagLocalPorts(
              models = bindings.allowedModelIds.map(_ -> provider).toMap,
              allowedModelIds = bindings.allowedModelIds
            )
          )
        case ProductionServiceRole.Verification =>
          Some(ProductionRagLocalPorts(verification = Some(ClaimVerificationAgent.verify)))
        case ProductionServiceRole.Query | ProductionServiceRole.Worker => None
      }

      val queryOperations =
        if (role == ProductionServiceRole.Query) bindings.queryOperations else None

      if (role == ProductionServiceRole.Worker) {
        if (bindings.queue.nonEmpty) {
          val workflowConfig = bindings.workflowConfig match {
            case Some(value) => value;
            case None        => return Left("configured worker role has no workflow bounds")
          }
          val plannerModelId = bindings.plannerModelId match {
            case Some(value) => value;
            case None        => return Left("configured worker role has no planner model id")
          }
          val synthesisModelId = bindings.synthesisModelId match {
            case Some(value) => value;
            case None        => return Left("configured worker role has no synthesis model id")
          }
          val storage = bindings.storage match {
            case Some(value) => value; case None => return Left("worker storage is missing")
          }
          val stageBounds = internalRagRpcBounds(bindings.clock)
          val modelAttemptObserver = new RuntimeModelAttemptObserver {
            override def onAttempt(event: RuntimeModelAttemptEvent): Unit = {
              val operation = event.stage match {
                case RuntimeModelStageKind.Planner   => ProductionOperation.PlannerModel
                case RuntimeModelStageKind.Synthesis => ProductionOperation.SynthesisModel
                case RuntimeModelStageKind.Other     => ProductionOperation.OtherModel
              }
              val statusClass = event.outcome match {
                case RuntimeModelAttemptOutcome.ResponseReceived => "2xx"
                case RuntimeModelAttemptOutcome.Failed           => "5xx"
                case RuntimeModelAttemptOutcome.Uncertain        => "timeout"
              }
              try
                telemetry.recordModelAttempt(
                  operation,
                  event.modelId,
                  statusClass,
                  event.latencyMillis,
                  if (event.attemptIndex > 1) 1 else 0,
                  event.usage
                )
              catch { case NonFatal(_) => () }
            }
          }
          val rpc = new ProductionHttpRagRpc(
            config,
            credentials,
            Caller(
              "service:worker",
              Set(
                "internal:graph",
                "internal:vector",
                "internal:ranking",
                "internal:synthesis",
                "internal:verification",
                "rpc:delegate:worker"
              )
            ),
            () => ProductionDelegationContext.current.getOrElse(""),
            clock = bindings.clock,
            tlsTrustContext = bindings.peerTrustContext
          )
          val workflowForJob = (_: String, deadline: Instant) => {
            val scopedRpc = ProductionDelegatedRagRpc.captureCurrent(rpc)
            val remote = ProductionRagRoleAdapters.remote(
              scopedRpc,
              plannerModelId,
              synthesisModelId,
              deadline,
              stageBounds,
              modelAttemptObserver
            )
            ProductionRagFactory.create(
              ProductionRagDependencies(
                workflowConfig.auditProvenance,
                remote.planner,
                remote.synthesis,
                plannerModelId,
                synthesisModelId,
                remote.allowedModelIds,
                remote.researchers,
                remote.metrics,
                remote.graph,
                remote.communities,
                Some(remote.semantic),
                storage.audit,
                workflowConfig,
                remote.verificationFunction(deadline),
                bindings.clock,
                remote.attemptObserver
              )
            )
          }
          worker = new ProductionDurableWorkerCoordinator(
            storage.serviceState,
            workflowForJob,
            storage.audit,
            "worker-" + java.util.UUID.randomUUID().toString.take(16),
            bindings.workerLease,
            bindings.clock,
            telemetry
          )
          consumer = new ProductionDurableWorkerConsumer(
            bindings.queue.get,
            worker,
            bindings.workerBusinessId,
            bindings.sourceId,
            bindings.runId,
            bindings.queueVisibilitySeconds,
            bindings.semanticIngester,
            bindings.acceptSemanticChunks,
            Some(telemetry)
          )
          if (
            bindings.readinessChecks.forall(check =>
              try check()
              catch { case NonFatal(_) => false }
            )
          ) consumer.start()
        }
      }

      val workerOperations =
        Option(worker).map(w => new ProductionWorkerRpcOperations(w, bindings.queryCoordinator))
      val handler = new ProductionRoleApplication(
        role,
        ragPorts,
        queryOperations,
        workerOperations,
        clock = bindings.clock,
        graphReadService = bindings.publicGraphReads,
        telemetry = telemetry
      )
      val ready = new BoundedProductionReadiness(
        Vector(() =>
          try {
            val roleDependenciesPresent = role match {
              case ProductionServiceRole.Query =>
                bindings.queryOperations.nonEmpty && bindings.workflowDispatchReady
              case ProductionServiceRole.Worker =>
                bindings.queue.nonEmpty && consumer != null && consumer.isRunning
              case _ => ragPorts.nonEmpty
            }
            roleDependenciesPresent && bindings.readinessChecks.forall(_())
          } catch { case NonFatal(_) => false }
        ),
        bindings.clock
      )
      val closing = () => {
        if (consumer != null) try consumer.close()
        catch { case NonFatal(_) => () }
        if (worker != null) try worker.close()
        catch { case NonFatal(_) => () }
        bindings.closeResources.reverse.foreach(r =>
          try r.close()
          catch { case NonFatal(_) => () }
        )
      }
      Right(
        ProductionRuntimeComponents(
          role,
          credentials,
          handler,
          ready,
          telemetry,
          closing,
          bindings.tlsContext,
          beginDrain = () => if (consumer != null) consumer.stopAdmission(),
          awaitExternalDrain =
            deadlineNanos => if (consumer == null) 0 else consumer.awaitDrain(deadlineNanos)
        )
      )
    } catch {
      case NonFatal(_) =>
        if (consumer != null) try consumer.close()
        catch { case NonFatal(_) => () }
        if (worker != null) try worker.close()
        catch { case NonFatal(_) => () }
        Left("production role dependencies could not be composed")
    }
  }
}
