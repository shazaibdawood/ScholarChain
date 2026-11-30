package edu.uic.scholarchain.services

import edu.uic.scholarchain.storage.*
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.nio.file.{Files, LinkOption, Path, Paths, StandardOpenOption}
import java.security.MessageDigest
import java.time.Instant
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import ujson.*

/** Bounded one-shot entry for an externally approved, version-bound semantic manifest.
  * It consumes rendered manifest input; it does not render documents, choose a model, discover
  * credentials, or create an approval. The 100-document Phase C recipe is separate and unchanged.
  * The final CLI arguments are populated only by the governed deployment/operator launch. The
  * trusted-launch digest is not authority merely because an arbitrary caller supplies argv.
  */
object SemanticManifestExecutionMain {
  private val RequestSchema = "scholarchain.semantic-manifest-execution-request.v1"
  private val BindingSchema = "scholarchain.semantic-manifest-execution-binding.v1"
  private val MaxRequestBytes = 256 * 1024
  private val MaxManifestBytes = 128 * 1024 * 1024
  private val MaxOutputBytes = 32 * 1024 * 1024
  private val MaxApprovalBytes = 64 * 1024
  private val MaxLaunchBytes = 16 * 1024
  private val ApprovalSchema = "scholarchain.semantic-manifest-inference-approval.v1"
  private val LaunchSchema = "scholarchain.semantic-manifest-inference-launch.v1"
  private val PackageRoot = Paths.get("/opt/scholarchain/production")
  private val ApplicationBinding = PackageRoot.resolve("application-binding.json")
  private val RequiredHttpProperties = Map(
    "jdk.httpclient.disableRetryConnect" -> "true",
    "jdk.httpclient.enableAllMethodRetry" -> "false",
    "jdk.httpclient.redirects.retrylimit" -> "1"
  )

  private[services] final case class Request(
      configPath: Path,
      configSha256: String,
      manifestPath: Path,
      manifestSha256: String,
      bindingPath: Path,
      bindingSha256: String,
      outputPath: Path
  )

  private[services] final case class TrustedLaunchBinding(
      launchId: String,
      approvalRecordSha256: String,
      requestSha256: String,
      applicationArtifactSha256: String,
      issuedAtUtc: Instant,
      expiresAtUtc: Instant
  )

  private[services] final case class ApprovedBinding(
      runtimeConfigSha256: String,
      publishedRunBindingSha256: String,
      manifestSha256: String,
      decision: String,
      humanInferenceApprovalSha256: String,
      experimentManifestSha256: String,
      sourceSealSha256: String,
      applicationArtifactSha256: String,
      runId: String,
      modelVersion: String,
      settingsSha256: String,
      dimension: Int,
      deadlineEpochMillis: Long,
      vectorBucketName: String,
      indexNames: Set[String],
      limits: SemanticManifestOperatorLimits
  )

  private def sha256(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).iterator.map(b => f"${b & 0xff}%02x").mkString

  private def readBounded(path: Path, maxBytes: Long, label: String): Array[Byte] = {
    require(path != null && path.isAbsolute && path.normalize() == path)
    var component = path.getRoot
    path.iterator().asScala.foreach { part =>
      component = component.resolve(part)
      require(!Files.isSymbolicLink(component), s"$label path contains a symbolic link")
    }
    require(Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS), s"$label file is unavailable")
    val before = Files.size(path)
    require(before > 0L && before <= maxBytes, s"$label file exceeds its byte bound")
    val bytes = Files.readAllBytes(path)
    require(bytes.length.toLong == before && bytes.length.toLong <= maxBytes, s"$label changed during read")
    bytes
  }

  private def utf8(bytes: Array[Byte], label: String): String =
    StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT).decode(java.nio.ByteBuffer.wrap(bytes)).toString

  private def exact(value: Value, keys: Set[String], label: String): Obj = value match {
    case obj: Obj if obj.obj.keySet == keys => obj
    case _ => throw new IllegalArgumentException(s"$label has unknown or missing fields")
  }

  private def text(obj: Obj, key: String): String = obj(key) match {
    case Str(value) if value.nonEmpty => value
    case _ => throw new IllegalArgumentException(s"$key is invalid")
  }

  private def digest(obj: Obj, key: String): String = {
    val value = text(obj, key)
    require(value.matches("[0-9a-f]{64}"), s"$key is invalid")
    value
  }

  private def positiveInt(obj: Obj, key: String, max: Int): Int = obj(key) match {
    case Num(n) if n.isWhole && n >= 1 && n <= max && n.toInt.toDouble == n => n.toInt
    case _ => throw new IllegalArgumentException(s"$key is outside its bound")
  }

  private def positiveLong(obj: Obj, key: String, max: Long): Long = obj(key) match {
    case Num(n) if n.isWhole && n >= 1 && n <= max && n.toLong.toDouble == n => n.toLong
    case _ => throw new IllegalArgumentException(s"$key is outside its bound")
  }

  private def absolute(obj: Obj, key: String): Path = {
    val path = Paths.get(text(obj, key))
    require(path.isAbsolute, s"$key must be absolute")
    path.normalize()
  }

  private def readRequest(bytes: Array[Byte]): Request = {
    val obj = exact(ujson.read(utf8(bytes, "request")),
      Set("schema", "configPath", "configSha256", "manifestPath", "manifestSha256", "bindingPath", "bindingSha256", "outputPath"), "request")
    require(obj("schema") == Str(RequestSchema), "unsupported request schema")
    Request(absolute(obj, "configPath"), digest(obj, "configSha256"), absolute(obj, "manifestPath"),
      digest(obj, "manifestSha256"), absolute(obj, "bindingPath"), digest(obj, "bindingSha256"), absolute(obj, "outputPath"))
  }

  private[services] def parseLimits(value: Value): SemanticManifestOperatorLimits = {
    val obj = exact(value, Set("maxManifestBytes", "maxDocuments", "maxTotalTextBytes", "maxBatchDocuments",
      "maxBatchBytes", "maxAttempts", "maxStageCalls", "maxTotalGuardedCalls", "maxReadbackCalls",
      "maxExpectedVectorBytes", "maxDurationMillis", "maxPerCallTimeoutMillis"), "operator limits")
    SemanticManifestOperatorLimits(
      maxManifestBytes = positiveInt(obj, "maxManifestBytes", MaxManifestBytes),
      maxDocuments = positiveInt(obj, "maxDocuments", 10000),
      maxTotalTextBytes = positiveLong(obj, "maxTotalTextBytes", 64L * 1024 * 1024),
      maxBatchDocuments = positiveInt(obj, "maxBatchDocuments", 50),
      maxBatchBytes = positiveLong(obj, "maxBatchBytes", 64L * 1024 * 1024),
      maxAttempts = positiveInt(obj, "maxAttempts", 5),
      maxStageCalls = positiveInt(obj, "maxStageCalls", 80000),
      maxTotalGuardedCalls = positiveInt(obj, "maxTotalGuardedCalls", 100000),
      maxReadbackCalls = positiveInt(obj, "maxReadbackCalls", 10000),
      maxExpectedVectorBytes = positiveLong(obj, "maxExpectedVectorBytes", 64L * 1024 * 1024),
      maxDurationMillis = positiveLong(obj, "maxDurationMillis", 7200000L),
      maxPerCallTimeoutMillis = positiveLong(obj, "maxPerCallTimeoutMillis", 30000L)
    )
  }

  private def readBinding(bytes: Array[Byte]): ApprovedBinding = {
    val obj = exact(ujson.read(utf8(bytes, "execution binding")), Set("schema", "decision", "runtimeConfigSha256",
      "publishedRunBindingSha256", "manifestSha256", "humanInferenceApprovalSha256", "experimentManifestSha256",
      "sourceSealSha256", "applicationArtifactSha256", "runId", "modelVersion", "settingsSha256", "dimension",
      "deadlineEpochMillis", "vectorBucketName",
      "indexNames", "limits"), "execution binding")
    require(obj("schema") == Str(BindingSchema), "unsupported execution binding schema")
    val indexNames = obj("indexNames") match {
      case a: Arr => a.value.map { case Str(name) if name.nonEmpty => name; case _ => throw new IllegalArgumentException("index name is invalid") }.toSet
      case _ => throw new IllegalArgumentException("index names are invalid")
    }
    require(indexNames.size == RequiredVectorIndexes.names.size, "index binding is incomplete")
    val binding = ApprovedBinding(text(obj, "runtimeConfigSha256"), digest(obj, "publishedRunBindingSha256"),
      digest(obj, "manifestSha256"), text(obj, "decision"), digest(obj, "humanInferenceApprovalSha256"),
      digest(obj, "experimentManifestSha256"), digest(obj, "sourceSealSha256"),
      digest(obj, "applicationArtifactSha256"), text(obj, "runId"), text(obj, "modelVersion"),
      digest(obj, "settingsSha256"), positiveInt(obj, "dimension", 512),
      positiveLong(obj, "deadlineEpochMillis", 4102444800000L),
      text(obj, "vectorBucketName"), indexNames, parseLimits(obj("limits")))
    validateApproval(binding)
    binding
  }

  private def instant(obj: Obj, key: String): Instant = {
    val raw = text(obj, key)
    val value = try Instant.parse(raw) catch {
      case NonFatal(_) => throw new IllegalArgumentException(s"$key must be an absolute UTC instant")
    }
    require(raw.endsWith("Z"), s"$key must use UTC Z notation")
    value
  }

  private def readTrustedLaunch(bytes: Array[Byte], expectedSha256: String, nowMillis: Long): TrustedLaunchBinding = {
    require(expectedSha256.matches("[0-9a-f]{64}") && sha256(bytes) == expectedSha256,
      "trusted launch bytes do not match the independently pinned launch digest")
    val obj = exact(ujson.read(utf8(bytes, "trusted launch binding")),
      Set("schema", "launchId", "approvalRecordSha256", "requestSha256", "applicationArtifactSha256", "issuedAtUtc", "expiresAtUtc"),
      "trusted launch binding")
    require(obj("schema") == Str(LaunchSchema), "unsupported trusted launch schema")
    val launch = TrustedLaunchBinding(text(obj, "launchId"), digest(obj, "approvalRecordSha256"),
      digest(obj, "requestSha256"), digest(obj, "applicationArtifactSha256"), instant(obj, "issuedAtUtc"), instant(obj, "expiresAtUtc"))
    require(launch.issuedAtUtc.isBefore(launch.expiresAtUtc), "trusted launch validity interval is empty")
    require(!Instant.ofEpochMilli(nowMillis).isBefore(launch.issuedAtUtc) &&
      Instant.ofEpochMilli(nowMillis).isBefore(launch.expiresAtUtc), "trusted launch is not currently valid")
    launch
  }

  /** Bind the independently pinned launch, exact request bytes, approval bytes, and existing
    * execution binding. Caller-supplied request/binding digests are consistency checks only.
    */
  private[services] def validateTrustedApproval(
      requestBytes: Array[Byte],
      request: Request,
      approvalBytes: Array[Byte],
      launchBytes: Array[Byte],
      trustedLaunchSha256: String,
      binding: ApprovedBinding,
      nowMillis: Long
  ): Unit = {
    val launch = readTrustedLaunch(launchBytes, trustedLaunchSha256, nowMillis)
    require(sha256(requestBytes) == launch.requestSha256, "request bytes do not match the authorized launch")
    require(launch.applicationArtifactSha256 == binding.applicationArtifactSha256,
      "application artifact differs from trusted launch")
    require(approvalBytes != null && approvalBytes.nonEmpty && approvalBytes.length <= MaxApprovalBytes,
      "approval record exceeds its byte bound")
    val approvalSha = sha256(approvalBytes)
    require(approvalSha == launch.approvalRecordSha256 && approvalSha == binding.humanInferenceApprovalSha256,
      "approval record bytes do not match the trusted launch and execution binding")
    require(request != null && request.configPath.isAbsolute && readRequest(requestBytes) == request && binding.decision == "APPROVED")

    val obj = exact(ujson.read(utf8(approvalBytes, "approval record")), Set(
      "schema", "decision", "approvalId", "approverId", "approvedAtUtc", "expiresAtUtc",
      "experimentManifestSha256", "sourceSealSha256", "runtimeConfigSha256", "publishedRunBindingSha256",
      "publishedRunId", "semanticManifestSha256", "vectorBucketName", "indexNames", "model",
      "applicationArtifactSha256", "limits", "deadlineUtc"), "approval record")
    require(obj("schema") == Str(ApprovalSchema) && obj("decision") == Str("APPROVED"),
      "approval record is not explicitly approved")
    text(obj, "approvalId")
    text(obj, "approverId")
    val approvedAt = instant(obj, "approvedAtUtc")
    val expiresAt = instant(obj, "expiresAtUtc")
    val deadline = instant(obj, "deadlineUtc")
    val now = Instant.ofEpochMilli(nowMillis)
    require(!approvedAt.isAfter(now) && now.isBefore(expiresAt), "approval record is not currently valid")
    require(!approvedAt.isAfter(launch.issuedAtUtc), "trusted launch predates the approval record")
    require(!deadline.isAfter(expiresAt) && !deadline.isAfter(launch.expiresAtUtc),
      "approval deadline exceeds its trusted validity window")
    require(instantFromMillis(binding.deadlineEpochMillis) == deadline, "approval deadline differs from the request binding")

    def matchesBinding(key: String, expected: String): Unit =
      require(digest(obj, key) == expected, s"approval $key differs from the execution binding")
    matchesBinding("experimentManifestSha256", binding.experimentManifestSha256)
    matchesBinding("sourceSealSha256", binding.sourceSealSha256)
    matchesBinding("runtimeConfigSha256", binding.runtimeConfigSha256)
    matchesBinding("publishedRunBindingSha256", binding.publishedRunBindingSha256)
    require(text(obj, "publishedRunId") == binding.runId, "approval run ID differs from the execution binding")
    matchesBinding("semanticManifestSha256", binding.manifestSha256)
    require(text(obj, "vectorBucketName") == binding.vectorBucketName, "approval vector bucket differs from the execution binding")
    val indexes = obj("indexNames") match {
      case values: Arr => values.value.map { case Str(name) if name.nonEmpty => name; case _ => throw new IllegalArgumentException("approval index name is invalid") }.toSet
      case _ => throw new IllegalArgumentException("approval index names are invalid")
    }
    require(indexes.size == obj("indexNames").arr.size && indexes == binding.indexNames,
      "approval index set differs from the execution binding")
    val model = exact(obj("model"), Set("provider", "modelId", "version", "artifactSha256", "settingsSha256", "dimension"), "approval model")
    val identity = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
    val settings = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
    require(text(model, "provider") == identity.provider && text(model, "modelId") == identity.modelId &&
      text(model, "version") == identity.revision && binding.modelVersion == identity.version(settings),
      "approval model identity differs from the reviewed provider")
    require(digest(model, "artifactSha256") == identity.artifactSha256 &&
      digest(model, "settingsSha256") == binding.settingsSha256 && binding.settingsSha256 == settings.settingsHash &&
      positiveInt(model, "dimension", 512) == identity.dimension && binding.dimension == identity.dimension,
      "approval model descriptor/settings/dimension differs from the reviewed provider")
    matchesBinding("applicationArtifactSha256", binding.applicationArtifactSha256)
    require(parseLimits(obj("limits")) == binding.limits, "approval limits differ from the execution binding")
  }

  private[services] def authorizeBeforeComposition[A](
      requestBytes: Array[Byte],
      request: Request,
      approvalBytes: Array[Byte],
      launchBytes: Array[Byte],
      trustedLaunchSha256: String,
      binding: ApprovedBinding,
      nowMillis: Long
  )(compose: => A): A = {
    validateTrustedApproval(requestBytes, request, approvalBytes, launchBytes, trustedLaunchSha256, binding, nowMillis)
    compose
  }

  private def instantFromMillis(value: Long): Instant = Instant.ofEpochMilli(value)

  private[services] def validateApproval(binding: ApprovedBinding): Unit = {
    require(binding != null && binding.decision == "APPROVED", "explicit inference approval is required")
    Vector(binding.runtimeConfigSha256, binding.publishedRunBindingSha256, binding.manifestSha256,
      binding.humanInferenceApprovalSha256, binding.experimentManifestSha256, binding.sourceSealSha256,
      binding.applicationArtifactSha256, binding.settingsSha256).foreach(value => require(value != null && value.matches("[0-9a-f]{64}")))
    require(binding.indexNames == RequiredVectorIndexes.names.toSet)
  }

  /** Digest the exact published Phase 6 JSON subtree from the same strict JSON config bytes. */
  private def publishedRunBindingSha256(configBytes: Array[Byte]): String = {
    val root = ujson.read(utf8(configBytes, "production configuration"))
    val phase6 = root("scholarchain")("production")("runtime")("publishedRun")
    sha256(CanonicalJson.render(phase6).getBytes(StandardCharsets.UTF_8))
  }

  private def validateBindings(
      config: ProductionServiceConfig,
      rawConfig: Array[Byte],
      manifestBytes: Array[Byte],
      binding: ApprovedBinding,
      request: Request,
      nowMillis: Long
  ): SemanticManifestOperatorBinding = {
    val runtime = config.runtime.getOrElse(throw new IllegalArgumentException("runtime binding is missing"))
    val titanModel = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
    val titanSettings = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
    require(config.role == ProductionServiceRole.Vector, "vector service role is required")
    require(config.embeddingProfile == ProductionServiceConfig.bedrockTitanV2Profile, "selected embedding profile is not Titan V2")
    require(runtime.storage.region == "us-east-2" && runtime.storage.semanticDimension == 512)
    require(config.embeddingModelIdentity == titanModel && config.embeddingSettingsIdentity == titanSettings)
    require(runtime.storage.semanticModelId == titanModel.version(titanSettings))
    require(runtime.vectorIndexes.map(_.name).toSet == RequiredVectorIndexes.names.toSet)
    require(runtime.vectorIndexes.forall(i => i.dimension == 512 && i.modelVersion == titanModel.version(titanSettings)))
    require(runtime.vectorBucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
    require(sha256(rawConfig) == request.configSha256 && binding.runtimeConfigSha256 == request.configSha256)
    require(binding.publishedRunBindingSha256 == publishedRunBindingSha256(rawConfig))
    require(binding.manifestSha256 == request.manifestSha256 && sha256(manifestBytes) == request.manifestSha256)
    require(binding.decision == "APPROVED", "explicit inference approval is required")
    require(binding.runId == runtime.storage.run.runId)
    require(binding.modelVersion == titanModel.version(titanSettings) && binding.settingsSha256 == titanSettings.settingsHash)
    require(binding.dimension == titanModel.dimension && binding.vectorBucketName == runtime.vectorBucketName)
    require(binding.indexNames == runtime.vectorIndexes.map(_.name).toSet)
    require(binding.experimentManifestSha256.matches("[0-9a-f]{64}") && binding.sourceSealSha256.matches("[0-9a-f]{64}"))
    require(binding.humanInferenceApprovalSha256.matches("[0-9a-f]{64}"))
    require(binding.applicationArtifactSha256 == runtime.applicationArtifactSha256)
    require(runtime.enableSemanticChunkIngestion, "semantic ingestion is not enabled in the reviewed runtime")
    val manifest = SemanticManifestCodec.decode(manifestBytes, binding.limits.maxManifestBytes)
    require(manifest.documents.nonEmpty && manifest.documents.size <= binding.limits.maxDocuments)
    require(manifest.run == runtime.storage.run && manifest.run.runId == binding.runId)
    require(manifest.model == titanModel && manifest.settings == titanSettings)
    require(binding.deadlineEpochMillis == manifest.bounds.deadlineEpochMillis)
    require(manifest.documents.forall(d => binding.indexNames(d.index)))
    require(manifest.bounds.maxDocuments <= binding.limits.maxDocuments)
    require(manifest.bounds.maxBatchDocuments <= binding.limits.maxBatchDocuments)
    require(runtime.storage.maximumRequests >= manifest.bounds.maxBatchDocuments,
      "runtime request bound is below the manifest batch size")
    require(manifest.bounds.maxBatchBytes <= binding.limits.maxBatchBytes)
    require(manifest.bounds.maxAttempts <= binding.limits.maxAttempts)
    require(manifest.bounds.maxStageCalls <= binding.limits.maxStageCalls)
    require(manifest.bounds.perCallTimeoutMillis <= binding.limits.maxPerCallTimeoutMillis)
    require(manifest.documents.size <= binding.limits.maxReadbackCalls)
    val textBytes = manifest.documents.foldLeft(0L)((n, d) => Math.addExact(n, d.textUtf8.size.toLong))
    require(textBytes <= binding.limits.maxTotalTextBytes && manifest.bounds.maxTextBytes <= binding.limits.maxTotalTextBytes)
    require(manifest.bounds.maxStageCalls.toLong + 2L * manifest.documents.size <= binding.limits.maxTotalGuardedCalls)
    val remaining = manifest.bounds.deadlineEpochMillis - nowMillis
    require(remaining > 0L && remaining <= binding.limits.maxDurationMillis, "manifest deadline is expired or exceeds the selected duration")
    require(binding.limits.maxExpectedVectorBytes >= manifest.documents.size.toLong * 512L * 4L)
    SemanticManifestOperatorBinding(request.manifestSha256, manifest.run, titanModel, titanSettings,
      runtime.vectorIndexes.map(i => i.name -> i).toMap, runtime.vectorBucketName, binding.limits)
  }

  private def signer(runtime: ProductionServiceRuntimeConfig, env: String => Option[String]): StorageHttpSigner = {
    def injected(name: String): String = env(name).filter(_.nonEmpty).getOrElse(throw new IllegalArgumentException("configured AWS credential injection is unavailable"))
    runtime.credentialMode match {
      case "explicit-session" =>
        new AwsV4StorageRequestSigner(AwsStaticSessionCredentials.fromExplicitValues(
          injected(runtime.awsCredentialEnvironmentNames("accessKeyId")),
          injected(runtime.awsCredentialEnvironmentNames("secretAccessKey")),
          injected(runtime.awsCredentialEnvironmentNames("sessionToken"))), runtime.storage.region)
      case "ecs-task-role" => EcsTaskRoleCredentialProvider.fromExplicitRelativeUri(
        injected(runtime.ecsCredentialsRelativeUriEnvironmentName.get), runtime.taskRoleArn, runtime.accountId).signer(runtime.storage.region)
      case _ => throw new IllegalArgumentException("unsupported configured AWS credential mode")
    }
  }

  private def reportJson(report: SemanticManifestOperatorReport, binding: ApprovedBinding): Array[Byte] = {
    val readbacks = Arr.from(report.readbacks.map(r => Obj(
      "documentId" -> r.documentId, "index" -> r.index, "expectedKey" -> r.expectedKey,
      "expectedDimension" -> r.expectedDimension, "expectedTextHash" -> r.expectedTextHash,
      "ingestionOutcome" -> r.ingestionOutcome.map(_.toString).fold[Value](Null)(Str.apply),
      "state" -> r.state.toString, "expectedFingerprint" -> r.expectedFingerprint.fold[Value](Null)(Str.apply),
      "observedFingerprint" -> r.observedFingerprint.fold[Value](Null)(Str.apply),
      "failureCode" -> r.failureCode.fold[Value](Null)(Str.apply)
    )))
    val ingestion = report.ingestion.map(i => Obj("manifestId" -> i.manifestId, "attempted" -> i.attempted,
      "completed" -> i.completed, "skipped" -> i.skipped, "rejected" -> i.rejected,
      "unresolved" -> i.unresolved, "retries" -> i.retries,
      "results" -> Arr.from(i.results.map(r => Obj("documentId" -> r.documentId, "outcome" -> r.outcome.toString,
        "attempts" -> r.attempts, "vectorIndex" -> r.vectorIndex, "vectorKey" -> r.vectorKey.fold[Value](Null)(Str.apply),
        "text" -> r.text.map(ref => Obj("uri" -> ref.uri, "versionId" -> ref.versionId,
          "sha256" -> ref.sha256, "bytes" -> ref.bytes)).fold[Value](Null)(identity),
        "failureCodes" -> Arr.from(r.failureCodes)))))).fold[Value](Null)(identity)
    ujson.write(Obj("schema" -> "scholarchain.semantic-manifest-execution-report.v1",
      "decisionBinding" -> Obj("humanInferenceApprovalSha256" -> binding.humanInferenceApprovalSha256,
        "experimentManifestSha256" -> binding.experimentManifestSha256, "sourceSealSha256" -> binding.sourceSealSha256,
        "applicationArtifactSha256" -> binding.applicationArtifactSha256,
        "runtimeConfigSha256" -> binding.runtimeConfigSha256,
        "publishedRunBindingSha256" -> binding.publishedRunBindingSha256),
      "manifestId" -> report.manifestId, "manifestSha256" -> report.manifestSha256, "runId" -> report.runId,
      "modelVersion" -> report.modelVersion, "dimension" -> report.dimension,
      "expectedKeySetSha256" -> report.expectedKeySetSha256, "ingestion" -> ingestion,
      "ingestionFailureCode" -> report.ingestionFailureCode.fold[Value](Null)(Str.apply),
      "readbacks" -> readbacks, "verifiedExpectedKeys" -> report.verifiedExpectedKeys,
      "allExpectedKeysVerified" -> report.allExpectedKeysVerified,
      "callBounds" -> ujson.Obj.from(Seq(
        "maxGuardedIngestionCalls" -> report.callBounds.maxGuardedIngestionCalls,
        "maxExpectedVectorCacheReads" -> report.callBounds.maxExpectedVectorCacheReads,
        "maxExactVectorReadbacks" -> report.callBounds.maxExactVectorReadbacks,
        "maxGuardedCallsTotal" -> report.callBounds.maxGuardedCallsTotal,
        "maxTitanInvokeModelAttempts" -> report.callBounds.maxTitanInvokeModelAttempts,
        "maxTextObjectWrites" -> report.callBounds.maxTextObjectWrites,
        "maxExactTextReads" -> report.callBounds.maxExactTextReads,
        "maxVectorIdentityReservations" -> report.callBounds.maxVectorIdentityReservations,
        "maxVectorIdentityPreflights" -> report.callBounds.maxVectorIdentityPreflights,
        "maxPutVectorsAttempts" -> report.callBounds.maxPutVectorsAttempts,
        "maxLedgerOutcomes" -> report.callBounds.maxLedgerOutcomes
      )))).getBytes(StandardCharsets.UTF_8)
  }

  /** Reject an unusable or colliding report target before any provider or storage composition. */
  private def validateOutputTarget(request: Request): Unit = {
    require(request.outputPath.isAbsolute && request.outputPath.normalize() == request.outputPath,
      "output path must be normalized and absolute")
    require(request.outputPath != request.configPath && request.outputPath != request.manifestPath &&
      request.outputPath != request.bindingPath, "output path collides with an input")
    require(!Files.exists(request.outputPath, LinkOption.NOFOLLOW_LINKS) &&
      !Files.isSymbolicLink(request.outputPath), "output already exists")
    require(request.outputPath.getParent != null &&
      Files.isDirectory(request.outputPath.getParent, LinkOption.NOFOLLOW_LINKS) &&
      !Files.isSymbolicLink(request.outputPath.getParent), "output parent is unavailable")
  }

  /** Test seam: all content and authority checks finish before constructing signer/factory inputs. */
  private[services] def preflight(
      config: ProductionServiceConfig,
      rawConfig: Array[Byte],
      manifestBytes: Array[Byte],
      binding: ApprovedBinding,
      request: Request,
      nowMillis: Long
  ): SemanticManifestOperatorBinding = validateBindings(config, rawConfig, manifestBytes, binding, request, nowMillis)

  def run(args: Array[String], environment: String => Option[String]): Either[String, Unit] = try {
    require(args != null && args.length == 11 && args(0) == "run" && args(1) == "--request" &&
      args(3) == "--request-sha256" && args(5) == "--approval-record" &&
      args(7) == "--trusted-launch" && args(9) == "--trusted-launch-sha256",
      "authorized launch arguments are incomplete")
    val requestPath = Paths.get(args(2))
    require(requestPath.isAbsolute && requestPath.normalize() == requestPath, "request path must be normalized and absolute")
    val requestBytes = readBounded(requestPath, MaxRequestBytes, "request")
    require(sha256(requestBytes) == args(4) && args(4).matches("[0-9a-f]{64}"), "request digest mismatch")
    val approvalPath = Paths.get(args(6))
    require(approvalPath.isAbsolute && approvalPath.normalize() == approvalPath, "approval record path must be normalized and absolute")
    val approvalBytes = readBounded(approvalPath, MaxApprovalBytes, "approval record")
    val launchPath = Paths.get(args(8))
    require(launchPath.isAbsolute && launchPath.normalize() == launchPath, "trusted launch path must be normalized and absolute")
    val launchBytes = readBounded(launchPath, MaxLaunchBytes, "trusted launch binding")
    val launchSha256 = args(10)
    val nowMillis = System.currentTimeMillis()
    val launch = readTrustedLaunch(launchBytes, launchSha256, nowMillis)
    require(launch.requestSha256 == sha256(requestBytes), "request digest differs from trusted launch")
    val request = readRequest(requestBytes)
    val rawConfig = readBounded(request.configPath, 1024 * 1024, "production configuration")
    require(sha256(rawConfig) == request.configSha256, "production configuration digest mismatch")
    val config = ProductionServiceMain.loadConfig(request.configPath, ProductionServiceRole.Vector).fold(
      error => throw new IllegalArgumentException(error), identity)
    val runtime = config.runtime.getOrElse(throw new IllegalArgumentException("production runtime binding is missing"))
    ProductionServiceMain.verifyApplicationBinding(runtime, ApplicationBinding, PackageRoot).fold(
      error => throw new IllegalArgumentException(error), identity)
    val manifestBytes = readBounded(request.manifestPath, MaxManifestBytes, "semantic manifest")
    val bindingBytes = readBounded(request.bindingPath, MaxRequestBytes, "execution binding")
    require(sha256(bindingBytes) == request.bindingSha256, "execution binding digest mismatch")
    val binding = readBinding(bindingBytes)
    val operatorBinding = authorizeBeforeComposition(requestBytes, request, approvalBytes, launchBytes,
      launchSha256, binding, nowMillis) {
      preflight(config, rawConfig, manifestBytes, binding, request, nowMillis)
    }
    validateOutputTarget(request)
    require(RequiredHttpProperties.forall { case (key, value) => System.getProperty(key) == value }, "bounded HTTP client JVM flags are missing")

    val selectedSigner = signer(runtime, environment)
    val maxBodyBytes = math.max(runtime.storage.maximumRequestBytes, runtime.storage.maximumResponseBytes).toLong
    val baseExchange = new ProductionJdkStorageHttpExchange(maxBodyBytes, runtime.storageScopeLimits.perRequestTimeoutMillis)
    val roleExchange = new InstrumentedStorageHttpExchange(baseExchange, new BoundedProductionTelemetry(Set.empty, semanticChunkMetricsEnabled = true))
    val titanProvider = new EmbeddingProvider {
      override val model: EmbeddingModelIdentity = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
      override val settings: EmbeddingSettingsIdentity = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
      override def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = {
        require(inputs.nonEmpty && inputs.size <= 50 && inputs.size <= runtime.storage.maximumRequests)
        val exchange = new ProductionJdkStorageHttpExchange(maxBodyBytes, runtime.storageScopeLimits.perRequestTimeoutMillis)
        val http = new ProductionBoundedStorageHttpClient(ProductionStorageHttpEndpoints.aws(runtime.storage.region), Some(selectedSigner),
          exchange, runtime.storage.maximumRequestBytes, runtime.storage.maximumResponseBytes, inputs.size,
          Math.addExact(System.currentTimeMillis(), runtime.storageScopeLimits.scopeTimeoutMillis),
          runtime.storageScopeLimits.perRequestTimeoutMillis)
        try ProductionBedrockTitanV2EmbeddingProvider.create(http, runtime.storage.region).embed(inputs)
        finally { http.close(); exchange.close() }
      }
    }
    val operator = try {
      val storage = PublishedProductionStorageFactory.create(runtime.storage, runtime.publishedRun, runtime.neptuneEndpoint,
        selectedSigner, () => roleExchange, runtime.vectorIndexes, runtime.vectorBucketName, runtime.storageScopeLimits,
        expectedRuntimeBindingSha256 = Some(sha256(runtime.canonicalBindingJson.getBytes(StandardCharsets.UTF_8))),
        semanticIngestion = Some(ProductionSemanticIngestionBindings(titanProvider,
          new BoundedInMemoryEmbeddingCache(SemanticManifestCodec.decode(manifestBytes, binding.limits.maxManifestBytes).documents.size))))
      storage.semanticManifestOperator.getOrElse(throw new IllegalArgumentException("published semantic operator is unavailable"))
    } catch { case NonFatal(error) => roleExchange.close(); throw error }
    try {
      val report = operator.execute(manifestBytes, operatorBinding)
      val bytes = reportJson(report, binding)
      require(bytes.length <= MaxOutputBytes, "manifest execution report exceeds output limit")
      Files.write(request.outputPath, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      Right(())
    } finally roleExchange.close()
  } catch { case NonFatal(_) => Left("semantic manifest execution refused or failed; inspect bounded local evidence") }

  def main(args: Array[String]): Unit = run(args, name => sys.env.get(name)) match {
    case Left(error) => System.err.println(error); System.exit(1)
    case Right(_) => println("semantic manifest execution completed")
  }
}
