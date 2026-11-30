package edu.uic.scholarchain.services

import com.typesafe.config.{Config, ConfigFactory, ConfigRenderOptions, ConfigValueType}
import edu.uic.scholarchain.core.{Provenance, YearWindow}
import edu.uic.scholarchain.rag.RuntimeWorkflowConfig
import edu.uic.scholarchain.storage.*
import java.net.URI
import java.nio.file.Paths
import java.time.Duration
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import upickle.default.read

/** One strict nested runtime block. It contains resource identities and injection *names* only. */
final case class ProductionServiceRuntimeConfig(
    awsCredentialEnvironmentNames: Map[String, String],
    storage: ProductionStorageConfig,
    storageScopeLimits: ProductionStorageHttpScopeLimits,
    publishedRun: PublishedPhase6RunBinding,
    neptuneEndpoint: URI,
    vectorBucketName: String,
    vectorIndexes: Vector[VectorIndexConfig],
    plannerModelId: String,
    synthesisModelId: String,
    allowedModelIds: Set[String],
    availabilityResponseBindings: Option[FoundationModelAvailabilityResponseBindings],
    workflow: RuntimeWorkflowConfig,
    stateMachineArn: Option[String],
    workerBusinessId: String,
    sourceId: String,
    runId: String,
    queue: Option[DurableSqsQueueBinding],
    miniLm: Option[MiniLmWorkerBinding],
    tlsServerKeyStore: Option[String],
    tlsServerPasswordEnvironmentName: Option[String],
    tlsPeerTrustStore: Option[String],
    tlsPeerTrustPasswordEnvironmentName: Option[String],
    tlsServerKeyStoreBase64EnvironmentName: Option[String],
    tlsPeerTrustStoreBase64EnvironmentName: Option[String],
    credentialMode: String,
    ecsCredentialsRelativeUriEnvironmentName: Option[String],
    accountId: String,
    taskRoleArn: String,
    stateMachineDefinitionSha256: Option[String],
    applicationSourceRevision: String,
    applicationSourceKind: String,
    applicationCandidateContentSha256: String,
    applicationArtifactSha256: String,
    private[services] val canonicalBindingJson: String,
    enableSemanticChunkIngestion: Boolean = false,
    embeddingProfile: String,
    serviceRole: ProductionServiceRole
) {
  require(serviceRole != null)
  require(
    ProductionServiceConfig.runtimeEmbeddingProfileIsValid(
      serviceRole,
      enableSemanticChunkIngestion,
      embeddingProfile,
      miniLm.nonEmpty
    ),
    "runtime role, embedding profile, and MiniLM binding are incompatible"
  )
  require(!enableSemanticChunkIngestion || queue.nonEmpty)
  require(Set("explicit-session", "ecs-task-role").contains(credentialMode))
  require(
    (credentialMode == "explicit-session" && awsCredentialEnvironmentNames.keySet == Set(
      "accessKeyId",
      "secretAccessKey",
      "sessionToken"
    ) && ecsCredentialsRelativeUriEnvironmentName.isEmpty) ||
      (credentialMode == "ecs-task-role" && awsCredentialEnvironmentNames.isEmpty && ecsCredentialsRelativeUriEnvironmentName.nonEmpty)
  )
  require(
    awsCredentialEnvironmentNames.values.forall(_.matches("SCHOLARCHAIN_[A-Z0-9_]{1,64}")) &&
      awsCredentialEnvironmentNames.values.toSet.size == awsCredentialEnvironmentNames.size
  )
  require(
    accountId.matches("[0-9]{12}") && taskRoleArn.matches(
      s"arn:aws:iam::$accountId:role/[A-Za-z0-9+=,.@_/-]{1,512}"
    )
  )
  require(
    ecsCredentialsRelativeUriEnvironmentName.forall(name =>
      name.matches(
        "SCHOLARCHAIN_[A-Z0-9_]{1,64}"
      ) || name == "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"
    )
  )
  require(storage.run == publishedRun.expectedRun && storage.evidenceBucket == publishedRun.bucket)
  require(
    vectorIndexes
      .map(_.name)
      .toSet == RequiredVectorIndexes.names.toSet && vectorIndexes.size == RequiredVectorIndexes.names.size
  )
  require(allowedModelIds.contains(plannerModelId) && allowedModelIds.contains(synthesisModelId))
  require(
    availabilityResponseBindings.forall(binding =>
      binding.bindings.nonEmpty && binding.bindings.forall { case (requestId, responseId) =>
        ProductionServiceRuntimeConfig.availabilityResponseIdBindings
          .get(requestId)
          .contains(
            responseId
          ) && Set(plannerModelId, synthesisModelId).contains(requestId) &&
        allowedModelIds.contains(requestId)
      }
    )
  )
  require(
    stateMachineArn.forall(
      _.matches(s"arn:aws:states:${storage.region}:$accountId:stateMachine:[A-Za-z0-9_-]{1,80}")
    )
  )
  require(
    stateMachineDefinitionSha256.forall(
      _.matches("[0-9a-f]{64}")
    ) && stateMachineArn.isDefined == stateMachineDefinitionSha256.isDefined
  )
  require(applicationSourceRevision.matches("[0-9a-f]{40}"))
  require(Set("COMMITTED", "UNCOMMITTED_CANDIDATE").contains(applicationSourceKind))
  require(applicationCandidateContentSha256.matches("[0-9a-f]{64}"))
  require(applicationArtifactSha256.matches("[0-9a-f]{64}"))
  require(workerBusinessId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,255}"))
  require(sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}") && runId == storage.run.runId)
  require(queue.forall(q => q.runId == runId && q.sourceId == sourceId))
  require(
    (tlsServerKeyStore.isDefined ^ tlsServerKeyStoreBase64EnvironmentName.isDefined) == tlsServerPasswordEnvironmentName.isDefined
  )
  require(
    (tlsPeerTrustStore.isDefined ^ tlsPeerTrustStoreBase64EnvironmentName.isDefined) == tlsPeerTrustPasswordEnvironmentName.isDefined
  )
  require(tlsServerKeyStore.isEmpty || tlsServerKeyStoreBase64EnvironmentName.isEmpty)
  require(tlsPeerTrustStore.isEmpty || tlsPeerTrustStoreBase64EnvironmentName.isEmpty)
  require(tlsServerPasswordEnvironmentName.forall(_.matches("SCHOLARCHAIN_[A-Z0-9_]{1,64}")))
  require(tlsPeerTrustPasswordEnvironmentName.forall(_.matches("SCHOLARCHAIN_[A-Z0-9_]{1,64}")))
  require(tlsServerKeyStoreBase64EnvironmentName.forall(_.matches("SCHOLARCHAIN_[A-Z0-9_]{1,64}")))
  require(tlsPeerTrustStoreBase64EnvironmentName.forall(_.matches("SCHOLARCHAIN_[A-Z0-9_]{1,64}")))
  require(
    tlsServerKeyStore.forall(p => Paths.get(p).isAbsolute) && tlsPeerTrustStore.forall(p =>
      Paths.get(p).isAbsolute
    )
  )
}

object ProductionServiceRuntimeConfig {
  private val availabilityResponseIdBindings = Map(
    "amazon.nova-micro-v1:0" -> "amazon.nova-micro-v1",
    "amazon.nova-lite-v1:0" -> "amazon.nova-lite-v1"
  )
  private val RuntimeKeys = Set(
    "credentialMode",
    "awsCredentialEnvironmentNames",
    "ecsCredentialsRelativeUriEnvironmentName",
    "accountId",
    "taskRoleArn",
    "storage",
    "publishedRun",
    "neptuneEndpoint",
    "vectorBucketName",
    "vectorIndexes",
    "models",
    "workflow",
    "stateMachineArn",
    "stateMachineDefinitionSha256",
    "applicationSourceRevision",
    "applicationSourceKind",
    "applicationCandidateContentSha256",
    "applicationArtifactSha256",
    "workerBusinessId",
    "sourceId",
    "runId",
    "queue",
    "miniLm",
    "tls"
  )
  private val SemanticRuntimeKey = "enableSemanticChunkIngestion"

  def load(
      config: Config,
      serviceRole: ProductionServiceRole,
      embeddingProfile: String = "local-minilm-v1"
  ): Either[String, ProductionServiceRuntimeConfig] = try {
    val root = config.getConfig("runtime")
    val runtimeKeys = root.root().keySet().asScala.toSet
    if (runtimeKeys != RuntimeKeys && runtimeKeys != RuntimeKeys + SemanticRuntimeKey)
      return Left("invalid production runtime configuration")
    val enableSemanticChunkIngestion = if (root.hasPath(SemanticRuntimeKey)) {
      if (root.getValue(SemanticRuntimeKey).valueType() != ConfigValueType.BOOLEAN)
        return Left("invalid production runtime configuration")
      root.getBoolean(SemanticRuntimeKey)
    } else false
    val credentialEnv = stringMap(root, "awsCredentialEnvironmentNames")
    val credentialMode = root.getString("credentialMode")
    val accountId = root.getString("accountId")
    val taskRoleArn = root.getString("taskRoleArn")
    val storageRoot = root.getConfig("storage")
    exactKeys(
      storageRoot,
      Set(
        "evidenceBucket",
        "evidencePrefix",
        "metricIndexBindings",
        "semanticModelId",
        "semanticDimension",
        "maximumRequestBytes",
        "maximumResponseBytes",
        "maximumRequests",
        "maxScopeBytes",
        "scopeTimeoutMillis",
        "perRequestTimeoutMillis"
      )
    )
    val run = readRun(root.getConfig("publishedRun").getConfig("expectedRun"))
    val storage = ProductionStorageConfig(
      config.getString("region"),
      stringMap(config, "physicalTables"),
      storageRoot.getString("evidenceBucket"),
      storageRoot.getString("evidencePrefix"),
      run,
      stringMap(storageRoot, "metricIndexBindings"),
      storageRoot.getString("semanticModelId"),
      storageRoot.getInt("semanticDimension"),
      storageRoot.getInt("maximumRequestBytes"),
      storageRoot.getInt("maximumResponseBytes"),
      storageRoot.getInt("maximumRequests")
    )
    val storageScopeLimits = ProductionStorageHttpScopeLimits(
      storageRoot.getInt("maximumRequestBytes"),
      storageRoot.getInt("maximumResponseBytes"),
      storageRoot.getInt("maximumRequests"),
      storageRoot.getLong("maxScopeBytes"),
      storageRoot.getLong("scopeTimeoutMillis"),
      storageRoot.getLong("perRequestTimeoutMillis")
    )
    val published = readPublished(root.getConfig("publishedRun"), run)
    val endpoint = URI.create(root.getString("neptuneEndpoint"))
    val vectorBucket = root.getString("vectorBucketName")
    val indexes = root.getConfigList("vectorIndexes").asScala.toVector.map { c =>
      exactKeys(c, Set("name", "dimension", "modelVersion", "distanceMetric"))
      VectorIndexConfig(
        c.getString("name"),
        c.getInt("dimension"),
        c.getString("modelVersion"),
        c.getString("distanceMetric")
      )
    }
    RequiredVectorIndexes.requireComplete(indexes)
    val models = root.getConfig("models")
    val modelKeys = models.root().keySet().asScala.toSet
    if (
      !Set(
        Set("plannerModelId", "synthesisModelId", "allowedModelIds"),
        Set("plannerModelId", "synthesisModelId", "allowedModelIds", "availabilityResponseBinding")
      ).contains(modelKeys)
    ) throw IllegalArgumentException("model configuration keys differ")
    val allowedModels = models.getStringList("allowedModelIds").asScala.toSet
    val planner = models.getString("plannerModelId")
    val synthesis = models.getString("synthesisModelId")
    val availabilityResponseBindings = if (modelKeys.contains("availabilityResponseBinding")) {
      if (models.getIsNull("availabilityResponseBinding"))
        throw IllegalArgumentException("availability response binding cannot be null")
      val binding = models.getConfig("availabilityResponseBinding")
      exactKeys(binding, Set("requestModelId", "responseModelId"))
      val requestId = binding.getString("requestModelId")
      val responseId = binding.getString("responseModelId")
      if (
        !availabilityResponseIdBindings.get(requestId).contains(responseId) ||
        !Set(planner, synthesis).contains(requestId) || !allowedModels.contains(requestId)
      )
        throw IllegalArgumentException("unsupported availability response binding")
      Some(FoundationModelAvailabilityResponseBindings(Map(requestId -> responseId)))
    } else None
    val workflow = readWorkflow(root.getConfig("workflow"))
    val tls = root.getConfig("tls")
    val fileTlsKeys = Set(
      "serverKeyStore",
      "serverPasswordEnvironmentName",
      "peerTrustStore",
      "peerTrustPasswordEnvironmentName"
    )
    val environmentTlsKeys = fileTlsKeys ++ Set(
      "serverKeyStoreBase64EnvironmentName",
      "peerTrustStoreBase64EnvironmentName"
    )
    if (!Set(fileTlsKeys, environmentTlsKeys).contains(tls.root().keySet().asScala.toSet))
      throw IllegalArgumentException("TLS configuration keys differ")
    val queue = if (root.hasPath("queue") && !root.getIsNull("queue")) {
      val q = root.getConfig("queue")
      exactKeys(
        q,
        Set(
          "accountId",
          "queueName",
          "queueUrl",
          "maxBatchSize",
          "waitTimeSeconds",
          "visibilityTimeoutSeconds",
          "maxRequestBytes",
          "maxResponseBytes",
          "requestTimeoutMillis",
          "operationTimeoutMillis"
        )
      )
      Some(
        DurableSqsQueueBinding(
          storage.region,
          q.getString("accountId"),
          q.getString("queueName"),
          URI.create(q.getString("queueUrl")),
          root.getString("sourceId"),
          root.getString("runId"),
          false,
          q.getInt("maxBatchSize"),
          q.getInt("waitTimeSeconds"),
          q.getInt("visibilityTimeoutSeconds"),
          q.getInt("maxRequestBytes"),
          q.getInt("maxResponseBytes"),
          q.getLong("requestTimeoutMillis"),
          q.getLong("operationTimeoutMillis"),
          acceptSemanticChunks = enableSemanticChunkIngestion
        )
      )
    } else None
    val miniLm = if (root.hasPath("miniLm") && !root.getIsNull("miniLm")) {
      val m = root.getConfig("miniLm")
      exactKeys(
        m,
        Set(
          "prlimitExecutable",
          "prlimitSha256",
          "pythonExecutable",
          "workerScript",
          "assetRoot",
          "workingDirectory",
          "workerScriptSha256",
          "processTimeoutMillis",
          "maxRequestBytes",
          "maxResponseBytes",
          "maxStderrBytes",
          "maximumMemoryBytes",
          "maximumWorkerCpuSeconds",
          "maximumWorkerProcesses"
        )
      )
      Some(
        MiniLmWorkerBinding(
          Paths.get(m.getString("prlimitExecutable")),
          m.getString("prlimitSha256"),
          Paths.get(m.getString("pythonExecutable")),
          Paths.get(m.getString("workerScript")),
          Paths.get(m.getString("assetRoot")),
          Paths.get(m.getString("workingDirectory")),
          m.getString("workerScriptSha256"),
          m.getLong("processTimeoutMillis"),
          m.getInt("maxRequestBytes"),
          m.getInt("maxResponseBytes"),
          m.getInt("maxStderrBytes"),
          m.getLong("maximumMemoryBytes"),
          m.getInt("maximumWorkerCpuSeconds"),
          m.getInt("maximumWorkerProcesses")
        )
      )
    } else None
    val stateMachineArn = optionalString(root, "stateMachineArn")
    val stateMachineHash = optionalString(root, "stateMachineDefinitionSha256")
    val sourceRevision = root.getString("applicationSourceRevision")
    val sourceKind = root.getString("applicationSourceKind")
    val candidateContentSha256 = root.getString("applicationCandidateContentSha256")
    val artifactSha256 = root.getString("applicationArtifactSha256")
    val bindingJson = canonicalNonSecretBindingJson(root)
    val result = ProductionServiceRuntimeConfig(
      credentialEnv,
      storage,
      storageScopeLimits,
      published,
      endpoint,
      vectorBucket,
      indexes,
      planner,
      synthesis,
      allowedModels,
      availabilityResponseBindings,
      workflow,
      stateMachineArn,
      root.getString("workerBusinessId"),
      root.getString("sourceId"),
      root.getString("runId"),
      queue,
      miniLm,
      optionalString(tls, "serverKeyStore"),
      optionalString(tls, "serverPasswordEnvironmentName"),
      optionalString(tls, "peerTrustStore"),
      optionalString(tls, "peerTrustPasswordEnvironmentName"),
      optionalString(tls, "serverKeyStoreBase64EnvironmentName"),
      optionalString(tls, "peerTrustStoreBase64EnvironmentName"),
      credentialMode,
      optionalString(root, "ecsCredentialsRelativeUriEnvironmentName"),
      accountId,
      taskRoleArn,
      stateMachineHash,
      sourceRevision,
      sourceKind,
      candidateContentSha256,
      artifactSha256,
      bindingJson,
      enableSemanticChunkIngestion,
      embeddingProfile,
      serviceRole
    )
    if (enableSemanticChunkIngestion && serviceRole != ProductionServiceRole.Worker)
      Left("semantic chunk ingestion is available only to the worker role")
    else if (enableSemanticChunkIngestion && queue.isEmpty)
      Left("semantic chunk ingestion requires a worker queue")
    else if (
      !ProductionServiceConfig.runtimeEmbeddingProfileIsValid(
        serviceRole,
        enableSemanticChunkIngestion,
        embeddingProfile,
        miniLm.nonEmpty
      )
    ) Left("runtime role, embedding profile, and MiniLM binding are incompatible")
    else if (
      serviceRole == ProductionServiceRole.Worker && (queue.isEmpty || stateMachineArn.isEmpty || stateMachineHash.isEmpty)
    ) Left("worker queue or dispatch binding is missing")
    else if (
      !ServiceConfig.isLoopback(config.getString("bindHost")) &&
      ((result.tlsServerKeyStore.isEmpty && result.tlsServerKeyStoreBase64EnvironmentName.isEmpty) ||
        (result.tlsPeerTrustStore.isEmpty && result.tlsPeerTrustStoreBase64EnvironmentName.isEmpty))
    ) Left("non-loopback TLS key or peer trust configuration is missing")
    else if (
      stringMap(config, "rpcTargets").values.exists(_.startsWith("https://")) &&
      result.tlsPeerTrustStore.isEmpty && result.tlsPeerTrustStoreBase64EnvironmentName.isEmpty
    ) Left("HTTPS peer trust configuration is missing")
    else Right(result)
  } catch { case NonFatal(_) => Left("invalid production runtime configuration") }

  private def exactKeys(config: Config, keys: Set[String]): Unit =
    if (config.root().keySet().asScala.toSet != keys)
      throw IllegalArgumentException("configuration keys differ")

  /** Canonical, sorted JSON of validated non-secret runtime bindings. Environment variable names
    * that carry rotating credentials are excluded; referenced resources and immutable artifacts
    * remain.
    */
  private[services] def canonicalNonSecretBindingJson(config: Config): String = {
    val root = config
      .root()
      .unwrapped()
      .asInstanceOf[java.util.Map[String, Object]]
      .asScala
      .toMap
      .filterNot { case (key, _) =>
        Set("awsCredentialEnvironmentNames", "ecsCredentialsRelativeUriEnvironmentName").contains(
          key
        )
      }
    val tls = root.get("tls").collect { case value: java.util.Map[?, ?] =>
      value.asScala.toMap.filterNot { case (key, _) =>
        Set(
          "serverPasswordEnvironmentName",
          "peerTrustPasswordEnvironmentName",
          "serverKeyStoreBase64EnvironmentName",
          "peerTrustStoreBase64EnvironmentName"
        ).contains(key.toString)
      }
    }
    val normalized = root.updated("tls", tls.getOrElse(Map.empty))
    def json(value: Any): ujson.Value = value match {
      case null                       => ujson.Null
      case value: java.lang.Boolean   => ujson.Bool(value.booleanValue())
      case value: java.lang.Number    => ujson.Num(value.doubleValue())
      case value: String              => ujson.Str(value)
      case value: java.util.Map[?, ?] =>
        ujson.Obj.from(
          value.asScala.toVector.map { case (k, v) => k.toString -> json(v) }.sortBy(_._1)
        )
      case value: scala.collection.Map[?, ?] =>
        ujson.Obj.from(value.toVector.map { case (k, v) => k.toString -> json(v) }.sortBy(_._1))
      case value: java.util.List[?] => ujson.Arr.from(value.asScala.iterator.map(json))
      case value: Iterable[?]       => ujson.Arr.from(value.iterator.map(json))
      case other                    => ujson.Str(other.toString)
    }
    json(normalized).render()
  }

  private[services] def bindingSha256(config: Config): String = {
    val digest = java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(
        canonicalNonSecretBindingJson(config).getBytes(java.nio.charset.StandardCharsets.UTF_8)
      )
    digest.iterator.map(b => f"${b & 0xff}%02x").mkString
  }

  private def optionalString(config: Config, key: String): Option[String] =
    if (!config.hasPath(key) || config.getIsNull(key)) None else Some(config.getString(key))

  private def stringMap(config: Config, key: String): Map[String, String] =
    config
      .getConfig(key)
      .root()
      .asScala
      .iterator
      .map { case (k, value) =>
        if (value.valueType() != ConfigValueType.STRING)
          throw IllegalArgumentException("string value required")
        k -> value.unwrapped().asInstanceOf[String]
      }
      .toMap

  private def readRun(c: Config): RunProvenance = {
    exactKeys(
      c,
      Set(
        "runId",
        "sourceSnapshot",
        "policyVersion",
        "windowLabel",
        "windowStart",
        "windowEnd",
        "sourceHash",
        "identityResolutionHash",
        "policyHash",
        "codeHash",
        "buildHash"
      )
    )
    RunProvenance(
      c.getString("runId"),
      c.getString("sourceSnapshot"),
      c.getString("policyVersion"),
      optionalString(c, "windowLabel"),
      optionalInt(c, "windowStart"),
      optionalInt(c, "windowEnd"),
      c.getString("sourceHash"),
      c.getString("identityResolutionHash"),
      c.getString("policyHash"),
      c.getString("codeHash"),
      c.getString("buildHash")
    )
  }

  private def optionalInt(c: Config, key: String): Option[Int] =
    if (!c.hasPath(key) || c.getIsNull(key)) None else Some(c.getInt(key))

  private def readSource(c: Config): SourceReference = {
    exactKeys(c, Set("uri", "versionId", "sha256", "bytes"))
    SourceReference(
      c.getString("uri"),
      c.getString("versionId"),
      c.getString("sha256"),
      c.getLong("bytes")
    )
  }

  private def readPublished(c: Config, run: RunProvenance): PublishedPhase6RunBinding = {
    exactKeys(
      c,
      Set(
        "bucket",
        "prefix",
        "fixture",
        "fixtureSha256",
        "expectedRun",
        "expectedProof",
        "proofObjectsByPath",
        "maxFixtureBytes",
        "maxProofObjectBytes"
      )
    )
    val fixtureConfig = c.getConfig("fixture")
    exactKeys(fixtureConfig, Set("key", "versionId", "sha256", "bytes", "sources"))
    val sources = fixtureConfig.getConfigList("sources").asScala.toVector.map(readSource)
    val fixture = S3ObjectManifest(
      fixtureConfig.getString("key"),
      fixtureConfig.getString("versionId"),
      fixtureConfig.getString("sha256"),
      fixtureConfig.getLong("bytes"),
      run,
      sources
    )
    val proofConfig = c.getConfig("expectedProof")
    exactKeys(
      proofConfig,
      Set(
        "evidenceRun",
        "runId",
        "bindingFileSha256",
        "relationInventorySha256",
        "artifactInventorySha256",
        "storageAuditSha256",
        "files"
      )
    )
    val files = proofConfig.getConfigList("files").asScala.toVector.map { f =>
      exactKeys(f, Set("path", "bytes", "sha256"))
      InputFileDigest(f.getString("path"), f.getLong("bytes"), f.getString("sha256"))
    }
    val proof = Phase6SourceProof(
      proofConfig.getString("evidenceRun"),
      proofConfig.getString("runId"),
      proofConfig.getString("bindingFileSha256"),
      proofConfig.getString("relationInventorySha256"),
      proofConfig.getString("artifactInventorySha256"),
      proofConfig.getString("storageAuditSha256"),
      files
    )
    val proofObjects = stringConfigMap(c.getConfig("proofObjectsByPath"), readSource)
    PublishedPhase6RunBinding(
      c.getString("bucket"),
      c.getString("prefix"),
      fixture,
      c.getString("fixtureSha256"),
      run,
      proof,
      proofObjects,
      c.getLong("maxFixtureBytes"),
      c.getLong("maxProofObjectBytes")
    )
  }

  private def stringConfigMap[A](c: Config, parse: Config => A): Map[String, A] =
    c.root()
      .asScala
      .iterator
      .map { case (k, v) =>
        if (v.valueType() != ConfigValueType.OBJECT)
          throw IllegalArgumentException("object value required")
        k -> parse(ConfigFactory.empty().withValue("value", v).getConfig("value"))
      }
      .toMap

  private def readWorkflow(c: Config): RuntimeWorkflowConfig = {
    exactKeys(
      c,
      Set(
        "graphRunId",
        "identityRunId",
        "maxResults",
        "maxExpandedNodes",
        "maxPathDepth",
        "stageDeadlineMillis",
        "defaultWindow",
        "auditProvenance",
        "maxEvidenceItems",
        "maxEvidenceBytes",
        "maxModelCalls",
        "maxModelInputUtf8Bytes",
        "maxModelOutputTokens"
      )
    )
    val window =
      if (c.getIsNull("defaultWindow")) None
      else {
        val w = c.getConfig("defaultWindow"); exactKeys(w, Set("start", "end"));
        Some(YearWindow(w.getInt("start"), w.getInt("end")))
      }
    val jsonOptions = ConfigRenderOptions.concise().setJson(true)
    val provenance = read[Provenance](ujson.read(c.getValue("auditProvenance").render(jsonOptions)))
    RuntimeWorkflowConfig(
      c.getString("graphRunId"),
      c.getString("identityRunId"),
      c.getInt("maxResults"),
      c.getInt("maxExpandedNodes"),
      c.getInt("maxPathDepth"),
      Duration.ofMillis(c.getLong("stageDeadlineMillis")),
      window,
      provenance,
      c.getInt("maxEvidenceItems"),
      c.getLong("maxEvidenceBytes"),
      c.getInt("maxModelCalls"),
      c.getLong("maxModelInputUtf8Bytes"),
      c.getLong("maxModelOutputTokens")
    )
  }
}
