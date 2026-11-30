package edu.uic.scholarchain.services

import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.nio.file.Paths
import java.time.Instant
import munit.FunSuite
import ujson.*

/** Pure request-boundary tests only. No factory, provider, credential, filesystem, or transport is built. */
final class SemanticManifestExecutionMainSuite extends FunSuite {
  private val hash = "a" * 64
  private val names = RequiredVectorIndexes.names.toSet
  private val binding = SemanticManifestExecutionMain.ApprovedBinding(
    runtimeConfigSha256 = hash,
    publishedRunBindingSha256 = hash,
    manifestSha256 = hash,
    decision = "APPROVED",
    humanInferenceApprovalSha256 = hash,
    experimentManifestSha256 = hash,
    sourceSealSha256 = hash,
    applicationArtifactSha256 = hash,
    runId = "phase8-approved-run",
    modelVersion = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity.version(
      ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
    ),
    settingsSha256 = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity.settingsHash,
    dimension = 512,
    deadlineEpochMillis = 1795900000000L,
    vectorBucketName = "scholarchain-vectors-us-east-2",
    indexNames = names,
    limits = SemanticManifestOperatorLimits()
  )

  test("accepts only explicit approved hash-bound Titan profile bindings") {
    SemanticManifestExecutionMain.validateApproval(binding)
  }

  test("rejects denied, missing, or incomplete approval bindings before composition") {
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.validateApproval(binding.copy(decision = "PENDING"))
    }
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.validateApproval(binding.copy(humanInferenceApprovalSha256 = ""))
    }
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.validateApproval(binding.copy(indexNames = names - names.head))
    }
  }

  test("rejects caller limits above operator ceilings") {
    val limits = Obj(
      "maxManifestBytes" -> 128 * 1024 * 1024,
      "maxDocuments" -> 10001,
      "maxTotalTextBytes" -> 64L * 1024 * 1024,
      "maxBatchDocuments" -> 50,
      "maxBatchBytes" -> 64L * 1024 * 1024,
      "maxAttempts" -> 5,
      "maxStageCalls" -> 80000,
      "maxTotalGuardedCalls" -> 100000,
      "maxReadbackCalls" -> 10000,
      "maxExpectedVectorBytes" -> 64L * 1024 * 1024,
      "maxDurationMillis" -> 7200000L,
      "maxPerCallTimeoutMillis" -> 30000L
    )
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.parseLimits(limits)
    }
  }

  private val nowMillis = 1790000000000L
  private val request = SemanticManifestExecutionMain.Request(
    configPath = Paths.get("/synthetic/config.json"), configSha256 = hash,
    manifestPath = Paths.get("/synthetic/manifest.json"), manifestSha256 = binding.manifestSha256,
    bindingPath = Paths.get("/synthetic/binding.json"), bindingSha256 = hash,
    outputPath = Paths.get("/synthetic/output.json")
  )
  private val requestBytes = ujson.write(Obj(
    "schema" -> "scholarchain.semantic-manifest-execution-request.v1",
    "configPath" -> request.configPath.toString, "configSha256" -> request.configSha256,
    "manifestPath" -> request.manifestPath.toString, "manifestSha256" -> request.manifestSha256,
    "bindingPath" -> request.bindingPath.toString, "bindingSha256" -> request.bindingSha256,
    "outputPath" -> request.outputPath.toString
  )).getBytes(StandardCharsets.UTF_8)

  private def limitsValue(limits: SemanticManifestOperatorLimits): Obj = Obj(
    "maxManifestBytes" -> limits.maxManifestBytes, "maxDocuments" -> limits.maxDocuments,
    "maxTotalTextBytes" -> Num(limits.maxTotalTextBytes.toDouble), "maxBatchDocuments" -> limits.maxBatchDocuments,
    "maxBatchBytes" -> Num(limits.maxBatchBytes.toDouble), "maxAttempts" -> limits.maxAttempts,
    "maxStageCalls" -> limits.maxStageCalls, "maxTotalGuardedCalls" -> limits.maxTotalGuardedCalls,
    "maxReadbackCalls" -> limits.maxReadbackCalls, "maxExpectedVectorBytes" -> Num(limits.maxExpectedVectorBytes.toDouble),
    "maxDurationMillis" -> Num(limits.maxDurationMillis.toDouble), "maxPerCallTimeoutMillis" -> Num(limits.maxPerCallTimeoutMillis.toDouble)
  )

  private def approvalValue(
      b: SemanticManifestExecutionMain.ApprovedBinding,
      approvedAt: String = "2026-01-01T00:00:00Z",
      expiresAt: String = "2027-01-01T00:00:00Z"
  ): Obj = {
    val identity = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
    val settings = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
    Obj(
      "schema" -> "scholarchain.semantic-manifest-inference-approval.v1", "decision" -> "APPROVED",
      "approvalId" -> "synthetic-approval", "approverId" -> "synthetic-operator",
      "approvedAtUtc" -> approvedAt, "expiresAtUtc" -> expiresAt,
      "experimentManifestSha256" -> b.experimentManifestSha256, "sourceSealSha256" -> b.sourceSealSha256,
      "runtimeConfigSha256" -> b.runtimeConfigSha256, "publishedRunBindingSha256" -> b.publishedRunBindingSha256,
      "publishedRunId" -> b.runId, "semanticManifestSha256" -> b.manifestSha256,
      "vectorBucketName" -> b.vectorBucketName, "indexNames" -> Arr.from(b.indexNames.toSeq.sorted),
      "model" -> Obj("provider" -> identity.provider, "modelId" -> identity.modelId,
        "version" -> identity.revision, "artifactSha256" -> identity.artifactSha256,
        "settingsSha256" -> settings.settingsHash, "dimension" -> identity.dimension),
      "applicationArtifactSha256" -> b.applicationArtifactSha256,
      "limits" -> limitsValue(b.limits), "deadlineUtc" -> Instant.ofEpochMilli(b.deadlineEpochMillis).toString
    )
  }

  private def launchValue(recordBytes: Array[Byte], requestRaw: Array[Byte],
      expiresAt: String = "2027-02-01T00:00:00Z"): Array[Byte] = ujson.write(Obj(
    "schema" -> "scholarchain.semantic-manifest-inference-launch.v1", "launchId" -> "synthetic-launch",
    "approvalRecordSha256" -> sha(recordBytes), "requestSha256" -> sha(requestRaw),
    "applicationArtifactSha256" -> binding.applicationArtifactSha256,
    "issuedAtUtc" -> "2026-01-01T00:00:00Z", "expiresAtUtc" -> expiresAt
  )).getBytes(StandardCharsets.UTF_8)

  private def sha(bytes: Array[Byte]): String =
    java.security.MessageDigest.getInstance("SHA-256").digest(bytes).iterator.map(b => f"${b & 0xff}%02x").mkString

  private def bindingFor(record: Array[Byte], base: SemanticManifestExecutionMain.ApprovedBinding = binding) =
    base.copy(humanInferenceApprovalSha256 = sha(record))

  test("accepts a matching independently pinned launch, approval, request, and tuple") {
    val record = ujson.write(approvalValue(binding)).getBytes(StandardCharsets.UTF_8)
    val launch = launchValue(record, requestBytes)
    SemanticManifestExecutionMain.validateTrustedApproval(requestBytes, request, record, launch, sha(launch), bindingFor(record), nowMillis)
  }

  test("caller-created matching request and approval still fail against a different trusted launch pin before composition") {
    val record = ujson.write(approvalValue(binding)).getBytes(StandardCharsets.UTF_8)
    val launchForDifferentRequest = launchValue(record, "trusted request".getBytes(StandardCharsets.UTF_8))
    val expectedBinding = bindingFor(record)
    var composed = false
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.authorizeBeforeComposition(
        requestBytes, request, record, launchForDifferentRequest, sha(launchForDifferentRequest), expectedBinding, nowMillis
      ) { composed = true }
    }
    assert(!composed)
  }

  test("caller-chosen launch digest cannot substitute for the independently supplied launch pin") {
    val record = ujson.write(approvalValue(binding)).getBytes(StandardCharsets.UTF_8)
    val callerLaunch = launchValue(record, requestBytes)
    val independentlyPinnedLaunch = launchValue(record, "other request".getBytes(StandardCharsets.UTF_8))
    val expectedBinding = bindingFor(record)
    var composed = false
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.authorizeBeforeComposition(
        requestBytes, request, record, callerLaunch, sha(independentlyPinnedLaunch), expectedBinding, nowMillis
      ) { composed = true }
    }
    assert(!composed)
  }

  test("rejects mutated approval or request bytes against the independently pinned launch") {
    val record = ujson.write(approvalValue(binding)).getBytes(StandardCharsets.UTF_8)
    val launch = launchValue(record, requestBytes)
    val expectedBinding = bindingFor(record)
    val changedRecord = record.clone()
    changedRecord(changedRecord.length - 2) = (changedRecord(changedRecord.length - 2) ^ 1).toByte
    val changedRequest = requestBytes ++ Array[Byte](' '.toByte)
    Seq((changedRequest, record), (requestBytes, changedRecord)).foreach { case (requestRaw, approvalRaw) =>
      var composed = false
      intercept[IllegalArgumentException] {
        SemanticManifestExecutionMain.authorizeBeforeComposition(
          requestRaw, request, approvalRaw, launch, sha(launch), expectedBinding, nowMillis
        ) { composed = true }
      }
      assert(!composed)
    }
  }

  test("refuses a missing trusted-launch pin before composition or file work") {
    val result = SemanticManifestExecutionMain.run(
      Array("run", "--request", "/synthetic/request.json", "--request-sha256", hash), _ => None
    )
    assert(result.isLeft)
  }

  test("rejects approval decision, tuple, expiry, and missing-field mutations before composition") {
    val mutations: Seq[Obj => Unit] = Seq(
      _.update("decision", Str("PENDING")),
      _.update("experimentManifestSha256", Str("d" * 64)),
      _.update("sourceSealSha256", Str("b" * 64)),
      _.update("runtimeConfigSha256", Str("e" * 64)),
      _.update("publishedRunBindingSha256", Str("f" * 64)),
      _.update("publishedRunId", Str("other-run")),
      _.update("semanticManifestSha256", Str("d" * 64)),
      _.update("applicationArtifactSha256", Str("c" * 64)),
      _.update("vectorBucketName", Str("wrong-bucket")),
      _.update("indexNames", Arr.from(names.toSeq.sorted.drop(1))),
      _.obj("model").obj.update("version", Str("other-provider-version")),
      _.obj("model").obj.update("artifactSha256", Str("e" * 64)),
      _.obj("model").obj.update("settingsSha256", Str("f" * 64)),
      _.obj("model").obj.update("dimension", Num(256)),
      _.obj("limits").obj.update("maxDocuments", Num(9999)),
      _.update("deadlineUtc", Str("2027-01-02T00:00:00Z")),
      _.obj.remove("approvalId")
    )
    mutations.foreach { mutate =>
      val value = approvalValue(binding)
      mutate(value)
      val record = ujson.write(value).getBytes(StandardCharsets.UTF_8)
      val launch = launchValue(record, requestBytes)
      val expectedBinding = bindingFor(record)
      var composed = false
      intercept[IllegalArgumentException] {
        SemanticManifestExecutionMain.authorizeBeforeComposition(
          requestBytes, request, record, launch, sha(launch), expectedBinding, nowMillis
        ) { composed = true }
      }
      assert(!composed)
    }
  }

  test("rejects expired approval or trusted launch before composition") {
    val expiredRecord = ujson.write(approvalValue(binding, expiresAt = "2026-02-01T00:00:00Z"))
      .getBytes(StandardCharsets.UTF_8)
    val launch = launchValue(expiredRecord, requestBytes)
    val expiredBinding = bindingFor(expiredRecord)
    var composed = false
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.authorizeBeforeComposition(
        requestBytes, request, expiredRecord, launch, sha(launch), expiredBinding, nowMillis
      ) { composed = true }
    }
    assert(!composed)

    val record = ujson.write(approvalValue(binding)).getBytes(StandardCharsets.UTF_8)
    val expiredLaunch = launchValue(record, requestBytes, expiresAt = "2026-02-01T00:00:00Z")
    val expectedBinding = bindingFor(record)
    intercept[IllegalArgumentException] {
      SemanticManifestExecutionMain.authorizeBeforeComposition(
        requestBytes, request, record, expiredLaunch, sha(expiredLaunch), expectedBinding, nowMillis
      ) { composed = true }
    }
    assert(!composed)
  }
}
