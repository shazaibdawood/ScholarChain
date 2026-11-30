package edu.uic.scholarchain.services

import edu.uic.scholarchain.storage.{MiniLmWorkerBinding, RequiredVectorIndexes}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

class ProductionServiceMainSuite extends munit.FunSuite {
  private def startupConfig(port: Int): ProductionServiceConfig =
    ProductionServiceConfig(
      ProductionServiceRole.Graph,
      "127.0.0.1",
      port,
      false,
      Map.empty,
      Set.empty,
      Vector(
        ProductionCredentialBinding(
          "SCHOLARCHAIN_GRAPH_TOKEN",
          "graph-user",
          Set("internal:graph")
        )
      ),
      "us-east-2",
      Map(
        "RunLedger" -> "run-ledger",
        "EntityLinkCache" -> "entity-link-cache",
        "QuerySession" -> "query-session",
        "EvidenceBundle" -> "evidence-bundle",
        "ArtifactRegistry" -> "artifact-registry"
      ),
      RequiredVectorIndexes.names.map(name => name -> name).toMap,
      "sentence-transformers/all-MiniLM-L6-v2",
      "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "Apache-2.0",
      384,
      ProductionServiceConfig.acceptedEmbeddingSettings
    )

  private def startupCredentials: OpaqueBearerCredentials =
    OpaqueBearerCredentials
      .fromInjected(
        Vector(
          ("synthetic-token-for-startup-diagnostic-123456789", "graph-user", Set("internal:graph"))
        )
      )
      .fold(error => fail(error), identity)

  private def sha256(bytes: Array[Byte]): String = java.security.MessageDigest
    .getInstance("SHA-256")
    .digest(bytes)
    .iterator
    .map(b => f"${b & 0xff}%02x")
    .mkString

  private def fullRuntimeConfig(): ujson.Obj = {
    val h = "a" * 64
    // Runtime provenance uses the same UUIDv4 run identity contract as the core domain.
    val syntheticRunId = "run-550e8400-e29b-41d4-a716-446655440000"
    val run = ujson.Obj(
      "runId" -> syntheticRunId,
      "sourceSnapshot" -> "synthetic-test-source",
      "policyVersion" -> "synthetic-policy-v1",
      "windowLabel" -> ujson.Null,
      "windowStart" -> ujson.Null,
      "windowEnd" -> ujson.Null,
      "sourceHash" -> h,
      "identityResolutionHash" -> h,
      "policyHash" -> h,
      "codeHash" -> h,
      "buildHash" -> h
    )
    val source = ujson.Obj(
      "uri" -> "s3://phase13-test-bucket/reports/phase6/synthetic-proof.json",
      "versionId" -> "synthetic-version-1",
      "sha256" -> h,
      "bytes" -> 1
    )
    val proofFile = ujson.Obj("path" -> "synthetic-proof.json", "bytes" -> 1, "sha256" -> h)
    val proof = ujson.Obj(
      "evidenceRun" -> "synthetic-phase6-test",
      "runId" -> syntheticRunId,
      "bindingFileSha256" -> h,
      "relationInventorySha256" -> h,
      "artifactInventorySha256" -> h,
      "storageAuditSha256" -> h,
      "files" -> ujson.Arr(proofFile)
    )
    val published = ujson.Obj(
      "bucket" -> "phase13-test-bucket",
      "prefix" -> "reports/phase6/",
      "fixture" -> ujson.Obj(
        "key" -> "reports/phase6/synthetic-fixture.json",
        "versionId" -> "synthetic-fixture-version",
        "sha256" -> h,
        "bytes" -> 1,
        "sources" -> ujson.Arr(source)
      ),
      "fixtureSha256" -> h,
      "expectedRun" -> ujson.read(run.render()),
      "expectedProof" -> proof,
      "proofObjectsByPath" -> ujson.Obj("synthetic-proof.json" -> ujson.read(source.render())),
      "maxFixtureBytes" -> 1024,
      "maxProofObjectBytes" -> 1024
    )
    val vectorIndexes = RequiredVectorIndexes.names.map(name =>
      ujson.Obj(
        "name" -> name,
        "dimension" -> 384,
        "modelVersion" -> "synthetic-model-v1",
        "distanceMetric" -> "cosine"
      )
    )
    val provenance = ujson.Obj(
      "sourceType" -> "ScholarChain",
      "sourceName" -> "synthetic-test-source",
      "sourceRecordId" -> "synthetic-record-1",
      "snapshotVersion" -> "synthetic-snapshot-v1",
      "sourceUri" -> ujson.Null,
      "schemaVersion" -> 1,
      "runId" -> syntheticRunId,
      "derivation" -> "synthetic-validation-only",
      "policyVersion" -> "synthetic-policy-v1",
      "parentIds" -> ujson.Arr(),
      "observedAt" -> "2026-11-20T00:00:00Z"
    )
    val runtime = ujson.Obj(
      "credentialMode" -> "explicit-session",
      "awsCredentialEnvironmentNames" -> ujson.Obj(
        "accessKeyId" -> "SCHOLARCHAIN_TEST_ACCESS",
        "secretAccessKey" -> "SCHOLARCHAIN_TEST_SECRET",
        "sessionToken" -> "SCHOLARCHAIN_TEST_SESSION"
      ),
      "ecsCredentialsRelativeUriEnvironmentName" -> ujson.Null,
      "accountId" -> "123456789012",
      "taskRoleArn" -> "arn:aws:iam::123456789012:role/synthetic-test-role",
      "storage" -> ujson.Obj(
        "evidenceBucket" -> "phase13-test-bucket",
        "evidencePrefix" -> "reports/",
        "metricIndexBindings" -> ujson.Obj.from(
          RequiredVectorIndexes.names.map(name => name -> ujson.Str(name))
        ),
        "semanticModelId" -> "synthetic-semantic-model-v1",
        "semanticDimension" -> 384,
        "maximumRequestBytes" -> 65536,
        "maximumResponseBytes" -> 65536,
        "maximumRequests" -> 4,
        "maxScopeBytes" -> 1048576,
        "scopeTimeoutMillis" -> 10000,
        "perRequestTimeoutMillis" -> 3000
      ),
      "publishedRun" -> published,
      "neptuneEndpoint" -> "https://synthetic.invalid:8182",
      "vectorBucketName" -> "phase13-test-vectors",
      "vectorIndexes" -> ujson.Arr.from(vectorIndexes),
      "models" -> ujson.Obj(
        "plannerModelId" -> "synthetic-planner-v1",
        "synthesisModelId" -> "synthetic-synthesis-v1",
        "allowedModelIds" -> ujson.Arr("synthetic-planner-v1", "synthetic-synthesis-v1")
      ),
      "workflow" -> ujson.Obj(
        "graphRunId" -> syntheticRunId,
        "identityRunId" -> syntheticRunId,
        "maxResults" -> 10,
        "maxExpandedNodes" -> 20,
        "maxPathDepth" -> 2,
        "stageDeadlineMillis" -> 10000,
        "defaultWindow" -> ujson.Null,
        "auditProvenance" -> provenance,
        "maxEvidenceItems" -> 10,
        "maxEvidenceBytes" -> 65536,
        "maxModelCalls" -> 2,
        "maxModelInputUtf8Bytes" -> 65536,
        "maxModelOutputTokens" -> 1024
      ),
      "stateMachineArn" -> ujson.Null,
      "stateMachineDefinitionSha256" -> ujson.Null,
      "applicationSourceRevision" -> ("b" * 40),
      "applicationSourceKind" -> "UNCOMMITTED_CANDIDATE",
      "applicationCandidateContentSha256" -> ("c" * 64),
      "applicationArtifactSha256" -> ("d" * 64),
      "workerBusinessId" -> "synthetic-test-business",
      "sourceId" -> "synthetic-test-source",
      "runId" -> syntheticRunId,
      "queue" -> ujson.Null,
      "miniLm" -> ujson.Null,
      "tls" -> ujson.Obj(
        "serverKeyStore" -> ujson.Null,
        "serverPasswordEnvironmentName" -> ujson.Null,
        "peerTrustStore" -> ujson.Null,
        "peerTrustPasswordEnvironmentName" -> ujson.Null
      )
    )
    val top = ujson.Obj(
      "role" -> "query",
      "bindHost" -> "127.0.0.1",
      "port" -> 8080,
      "allowNonLoopback" -> false,
      "rpcTargets" -> ujson.Obj(),
      "rpcTargetHosts" -> ujson.Arr(),
      "credentialBindings" -> ujson.Arr(
        ujson.Obj(
          "envName" -> "SCHOLARCHAIN_QUERY_TOKEN",
          "principalId" -> "synthetic-query",
          "scopes" -> ujson.Arr("query:write", "query:read")
        )
      ),
      "region" -> "us-east-2",
      "physicalTables" -> ujson.Obj(
        "RunLedger" -> "synthetic-run-ledger",
        "EntityLinkCache" -> "synthetic-entity-link",
        "QuerySession" -> "synthetic-query-session",
        "EvidenceBundle" -> "synthetic-evidence-bundle",
        "ArtifactRegistry" -> "synthetic-artifact-registry"
      ),
      "indexes" -> ujson.Obj.from(RequiredVectorIndexes.names.map(name => name -> ujson.Str(name))),
      "embeddingModelId" -> "sentence-transformers/all-MiniLM-L6-v2",
      "embeddingModelRevision" -> "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "embeddingArtifactSha256" -> "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "embeddingLicenseId" -> "Apache-2.0",
      "embeddingDimension" -> 384,
      "embeddingSettings" -> ujson.Obj.from(ProductionServiceConfig.acceptedEmbeddingSettings.map {
        case (k, v) => k -> ujson.Str(v)
      }),
      "runtime" -> runtime
    )
    ujson.Obj("scholarchain" -> ujson.Obj("production" -> top))
  }

  private def nativeVectorRuntimeConfig(): ujson.Obj = {
    val config = fullRuntimeConfig()
    val production = config("scholarchain")("production")
    production("role") = "vector"
    production("embeddingProfile") = ProductionServiceConfig.bedrockTitanV2Profile
    production("embeddingArtifactKind") = "descriptor"
    production("embeddingModelId") = "amazon.titan-embed-text-v2:0"
    production("embeddingModelRevision") = "provider-managed"
    production("embeddingArtifactSha256") = ProductionServiceConfig.bedrockDescriptorSha256
    production("embeddingLicenseId") = "aws-bedrock-provider-managed"
    production("embeddingDimension") = 512
    production("embeddingSettings") = ujson.Obj.from(
      ProductionServiceConfig.bedrockEmbeddingSettings.map { case (key, value) =>
        key -> ujson.Str(value)
      }
    )
    val runtime = production("runtime")
    runtime("storage")("semanticModelId") =
      "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6"
    runtime("storage")("semanticDimension") = 512
    runtime("vectorIndexes").arr.foreach { index =>
      index("dimension") = 512
      index("modelVersion") = "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6"
    }
    runtime("miniLm") = ujson.Null
    config
  }

  test("package inventory permits the accepted large ONNX artifact within a finite size cap") {
    assert(ProductionServiceMain.packageArtifactSizeAllowed(90_405_214L))
    assert(
      ProductionServiceMain.packageArtifactSizeAllowed(
        ProductionServiceMain.MaxPackageArtifactBytes
      )
    )
    assert(
      !ProductionServiceMain.packageArtifactSizeAllowed(
        ProductionServiceMain.MaxPackageArtifactBytes + 1L
      )
    )
  }
  private val configText = ujson.write(
    ujson.Obj(
      "scholarchain" -> ujson.Obj(
        "production" -> ujson.Obj(
          "role" -> "query",
          "bindHost" -> "127.0.0.1",
          "port" -> 8080,
          "allowNonLoopback" -> false,
          "rpcTargets" -> ujson.Obj(),
          "rpcTargetHosts" -> ujson.Arr(),
          "credentialBindings" -> ujson.Arr(
            ujson.Obj(
              "envName" -> "SCHOLARCHAIN_QUERY_TOKEN",
              "principalId" -> "query-user",
              "scopes" -> ujson.Arr("query:submit")
            )
          ),
          "region" -> "us-east-2",
          "physicalTables" -> ujson.Obj(
            "RunLedger" -> "run-ledger",
            "EntityLinkCache" -> "entity-link-cache",
            "QuerySession" -> "query-session",
            "EvidenceBundle" -> "evidence-bundle",
            "ArtifactRegistry" -> "artifact-registry"
          ),
          "indexes" -> ujson.Obj.from(
            RequiredVectorIndexes.names.map(name => name -> ujson.Str(name))
          ),
          "embeddingModelId" -> "sentence-transformers/all-MiniLM-L6-v2",
          "embeddingModelRevision" -> "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
          "embeddingArtifactSha256" -> "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
          "embeddingLicenseId" -> "Apache-2.0",
          "embeddingDimension" -> 384,
          "embeddingSettings" -> ujson.Obj.from(
            ProductionServiceConfig.acceptedEmbeddingSettings.map { case (k, v) =>
              k -> ujson.Str(v)
            }
          )
        )
      )
    )
  )

  test("production main reads bounded non-secret config without environment substitution") {
    val path = Files.createTempFile("scholarchain-production-config-", ".conf")
    try {
      Files.write(path, configText.getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isRight)
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Graph).isLeft)
      val unresolved = "$" + "{UNRESOLVED_SECRET_REFERENCE}"
      Files.write(
        path,
        configText.replace("SCHOLARCHAIN_QUERY_TOKEN", unresolved).getBytes(StandardCharsets.UTF_8)
      )
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
    } finally Files.deleteIfExists(path)
  }

  test(
    "full synthetic runtime configuration passes strict parsing and rejects mismatched bindings"
  ) {
    val path = Files.createTempFile("scholarchain-full-runtime-config-", ".json")
    var credentialLookups = 0
    try {
      val valid = fullRuntimeConfig()
      Files.write(path, ujson.write(valid).getBytes(StandardCharsets.UTF_8))
      val parsed = ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query)
      assert(parsed.isRight, parsed.left.toOption.getOrElse(""))
      assert(parsed.toOption.get.runtime.nonEmpty)
      assertEquals(parsed.toOption.get.runtime.get.availabilityResponseBindings, None)
      assertEquals(parsed.toOption.get.runtime.get.enableSemanticChunkIngestion, false)

      val enabled = fullRuntimeConfig()
      enabled("scholarchain")("production")("runtime")("enableSemanticChunkIngestion") = true
      Files.write(path, ujson.write(enabled).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      val wrongFlagType = fullRuntimeConfig()
      wrongFlagType("scholarchain")("production")("runtime")("enableSemanticChunkIngestion") =
        "true"
      Files.write(path, ujson.write(wrongFlagType).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)

      val bound = fullRuntimeConfig()
      val models = bound("scholarchain")("production")("runtime")("models")
      models("synthesisModelId") = "amazon.nova-micro-v1:0"
      models("allowedModelIds") = ujson.Arr("synthetic-planner-v1", "amazon.nova-micro-v1:0")
      models("availabilityResponseBinding") = ujson.Obj(
        "requestModelId" -> "amazon.nova-micro-v1:0",
        "responseModelId" -> "amazon.nova-micro-v1"
      )
      Files.write(path, ujson.write(bound).getBytes(StandardCharsets.UTF_8))
      val boundParsed = ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query)
      assert(boundParsed.isRight, boundParsed.left.toOption.getOrElse(""))
      assertEquals(
        boundParsed.toOption.get.runtime.get.availabilityResponseBindings.map(
          _.expectedResponseId("amazon.nova-micro-v1:0")
        ),
        Some("amazon.nova-micro-v1")
      )
      val novaLite = fullRuntimeConfig()
      val novaLiteModels = novaLite("scholarchain")("production")("runtime")("models")
      novaLiteModels("synthesisModelId") = "amazon.nova-lite-v1:0"
      novaLiteModels("allowedModelIds") = ujson.Arr("synthetic-planner-v1", "amazon.nova-lite-v1:0")
      novaLiteModels("availabilityResponseBinding") = ujson.Obj(
        "requestModelId" -> "amazon.nova-lite-v1:0",
        "responseModelId" -> "amazon.nova-lite-v1"
      )
      Files.write(path, ujson.write(novaLite).getBytes(StandardCharsets.UTF_8))
      val novaLiteParsed = ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query)
      assert(novaLiteParsed.isRight, novaLiteParsed.left.toOption.getOrElse(""))
      assertEquals(
        novaLiteParsed.toOption.get.runtime.get.availabilityResponseBindings.map(
          _.expectedResponseId("amazon.nova-lite-v1:0")
        ),
        Some("amazon.nova-lite-v1")
      )
      // Invocation identity remains the versioned request ID; only the availability response is bound.
      assertEquals(
        novaLiteParsed.toOption.get.runtime.get.synthesisModelId,
        "amazon.nova-lite-v1:0"
      )
      val wrongPair = ujson.read(ujson.write(bound)).obj
      wrongPair("scholarchain")("production")("runtime")("models")("availabilityResponseBinding")(
        "responseModelId"
      ) = "amazon.nova-micro-v2"
      Files.write(path, ujson.write(wrongPair).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      val unsupportedVersion = ujson.read(ujson.write(novaLite)).obj
      unsupportedVersion("scholarchain")("production")("runtime")("models")(
        "synthesisModelId"
      ) = "amazon.nova-lite-v1:1"
      unsupportedVersion("scholarchain")("production")("runtime")("models")(
        "availabilityResponseBinding"
      )("requestModelId") = "amazon.nova-lite-v1:1"
      unsupportedVersion("scholarchain")("production")("runtime")("models")(
        "allowedModelIds"
      ) = ujson.Arr("synthetic-planner-v1", "amazon.nova-lite-v1:1")
      Files.write(path, ujson.write(unsupportedVersion).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      val arbitraryResponse = ujson.read(ujson.write(novaLite)).obj
      arbitraryResponse("scholarchain")("production")("runtime")("models")(
        "availabilityResponseBinding"
      )("responseModelId") = "amazon.nova-lite-v2"
      Files.write(path, ujson.write(arbitraryResponse).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      val unknownRequest = ujson.read(ujson.write(novaLite)).obj
      unknownRequest("scholarchain")("production")("runtime")("models")(
        "synthesisModelId"
      ) = "amazon.nova-pro-v1:0"
      unknownRequest("scholarchain")("production")("runtime")("models")(
        "allowedModelIds"
      ) = ujson.Arr("synthetic-planner-v1", "amazon.nova-pro-v1:0")
      unknownRequest("scholarchain")("production")("runtime")("models")(
        "availabilityResponseBinding"
      )("requestModelId") = "amazon.nova-pro-v1:0"
      unknownRequest("scholarchain")("production")("runtime")("models")(
        "availabilityResponseBinding"
      )("responseModelId") = "amazon.nova-pro-v1"
      Files.write(path, ujson.write(unknownRequest).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      val unusedRequest = ujson.read(ujson.write(bound)).obj
      unusedRequest("scholarchain")("production")("runtime")("models")("synthesisModelId") =
        "synthetic-synthesis-v1"
      unusedRequest("scholarchain")("production")("runtime")("models")("allowedModelIds") =
        ujson.Arr("synthetic-planner-v1", "synthetic-synthesis-v1", "amazon.nova-micro-v1:0")
      Files.write(path, ujson.write(unusedRequest).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)

      val invalid = Vector[(String, ujson.Obj => Unit)](
        "missing runtime key" -> (root =>
          root("scholarchain")("production")("runtime").obj
            .remove("applicationCandidateContentSha256")
        ),
        "wrong region" -> (root => root("scholarchain")("production")("region") = "us-west-2"),
        "mismatched published resource" -> (root =>
          root("scholarchain")("production")("runtime")("storage")("evidenceBucket") =
            "other-test-bucket"
        ),
        "unbound model" -> (root =>
          root("scholarchain")("production")("runtime")("models")("allowedModelIds") =
            ujson.Arr("synthetic-synthesis-v1")
        ),
        "invalid source revision" -> (root =>
          root("scholarchain")("production")("runtime")("applicationSourceRevision") =
            "not-a-commit"
        ),
        "invalid application binding digest" -> (root =>
          root("scholarchain")("production")("runtime")("applicationArtifactSha256") =
            "not-a-digest"
        )
      )
      invalid.foreach { case (_, mutate) =>
        val candidate = fullRuntimeConfig()
        mutate(candidate)
        Files.write(path, ujson.write(candidate).getBytes(StandardCharsets.UTF_8))
        assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      }
      val badRuntime = fullRuntimeConfig()
      invalid.find(_._1 == "wrong region").foreach(_._2(badRuntime))
      Files.write(path, ujson.write(badRuntime).getBytes(StandardCharsets.UTF_8))
      val outcome = ProductionServiceMain.run(
        Array("--role", "query", "--config", path.toString),
        _ => { credentialLookups += 1; Some("synthetic-test-credential-not-used") },
        (_, _) => Left("synthetic binder must not run")
      )
      assert(outcome.isLeft)
      assertEquals(credentialLookups, 0)
    } finally Files.deleteIfExists(path)
  }

  test("direct runtime construction enforces role, profile, and MiniLM invariants") {
    val path = Files.createTempFile("scholarchain-native-runtime-config-", ".json")
    try {
      val native = nativeVectorRuntimeConfig()
      Files.write(path, ujson.write(native).getBytes(StandardCharsets.UTF_8))
      val decoded = ProductionServiceMain.loadConfig(path, ProductionServiceRole.Vector)
      assert(decoded.isRight, decoded.left.toOption.getOrElse(""))
      val nativeConfig = decoded.toOption.get
      val nativeRuntime = nativeConfig.runtime.get
      assertEquals(nativeRuntime.embeddingProfile, ProductionServiceConfig.bedrockTitanV2Profile)
      assertEquals(nativeRuntime.serviceRole, ProductionServiceRole.Vector)
      assertEquals(nativeRuntime.storage.semanticDimension, 512)
      assert(nativeRuntime.vectorIndexes.forall(_.dimension == 512))

      val directNativeRuntime = nativeRuntime.copy(serviceRole = ProductionServiceRole.Vector)
      val directNativeConfig = nativeConfig.copy(runtime = Some(directNativeRuntime))
      assertEquals(directNativeConfig.embeddingDimension, 512)
      assertEquals(
        directNativeConfig.embeddingModelIdentity.modelId,
        "amazon.titan-embed-text-v2:0"
      )
      intercept[IllegalArgumentException] {
        nativeRuntime.copy(
          serviceRole = ProductionServiceRole.Vector,
          embeddingProfile = ProductionServiceConfig.legacyEmbeddingProfile
        )
      }
      intercept[IllegalArgumentException] {
        nativeRuntime.copy(
          serviceRole = ProductionServiceRole.Vector,
          miniLm = Some(
            MiniLmWorkerBinding(
              Paths.get("/tmp/prlimit"),
              "a" * 64,
              Paths.get("/tmp/python"),
              Paths.get("/tmp/worker.py"),
              Paths.get("/tmp/assets"),
              Paths.get("/tmp/work"),
              "b" * 64
            )
          )
        )
      }
      intercept[IllegalArgumentException] {
        nativeConfig.copy(role = ProductionServiceRole.Query)
      }

      val legacy = fullRuntimeConfig()
      Files.write(path, ujson.write(legacy).getBytes(StandardCharsets.UTF_8))
      val legacyDecoded = ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query)
      assert(legacyDecoded.isRight, legacyDecoded.left.toOption.getOrElse(""))
      val legacyRuntime = legacyDecoded.toOption.get.runtime.get
      intercept[IllegalArgumentException] {
        legacyRuntime.copy(serviceRole = ProductionServiceRole.Vector)
      }
      intercept[IllegalArgumentException] {
        legacyRuntime.copy(
          serviceRole = ProductionServiceRole.Worker,
          enableSemanticChunkIngestion = true
        )
      }

      val cloudLegacy = fullRuntimeConfig()
      cloudLegacy("scholarchain")("production")("role") = "vector"
      Files.write(path, ujson.write(cloudLegacy).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Vector).isLeft)
    } finally Files.deleteIfExists(path)
  }

  test(
    "availability response compatibility changes immutable fingerprint, not credential references"
  ) {
    val config = fullRuntimeConfig()
    val base = ProductionServiceRuntimeConfig.bindingSha256(
      com.typesafe.config.ConfigFactory.parseString(
        ujson.write(config("scholarchain")("production")("runtime"))
      )
    )
    val runtime = config("scholarchain")("production")("runtime")
    val models = runtime("models")
    models("synthesisModelId") = "amazon.nova-micro-v1:0"
    models("allowedModelIds") = ujson.Arr("synthetic-planner-v1", "amazon.nova-micro-v1:0")
    models("availabilityResponseBinding") = ujson.Obj(
      "requestModelId" -> "amazon.nova-micro-v1:0",
      "responseModelId" -> "amazon.nova-micro-v1"
    )
    val bound = ProductionServiceRuntimeConfig.bindingSha256(
      com.typesafe.config.ConfigFactory.parseString(
        ujson.write(config("scholarchain")("production")("runtime"))
      )
    )
    assertNotEquals(base, bound)
    runtime("awsCredentialEnvironmentNames")("accessKeyId") = "SCHOLARCHAIN_OTHER_ACCESS"
    val rotated = ProductionServiceRuntimeConfig.bindingSha256(
      com.typesafe.config.ConfigFactory.parseString(
        ujson.write(config("scholarchain")("production")("runtime"))
      )
    )
    assertEquals(rotated, bound)
    assert(
      !ProductionServiceRuntimeConfig
        .canonicalNonSecretBindingJson(
          com.typesafe.config.ConfigFactory.parseString(
            ujson.write(config("scholarchain")("production")("runtime"))
          )
        )
        .contains("SCHOLARCHAIN_OTHER_ACCESS")
    )
  }

  test("ECS task role uses only the documented credential URI environment name") {
    val path = Files.createTempFile("scholarchain-ecs-runtime-config-", ".json")
    try {
      val config = fullRuntimeConfig()
      val runtime = config("scholarchain")("production")("runtime")
      runtime("credentialMode") = "ecs-task-role"
      runtime("awsCredentialEnvironmentNames") = ujson.Obj()
      runtime("ecsCredentialsRelativeUriEnvironmentName") = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"
      Files.write(path, ujson.write(config).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isRight)

      runtime("ecsCredentialsRelativeUriEnvironmentName") = "AWS_PROFILE"
      Files.write(path, ujson.write(config).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
    } finally Files.deleteIfExists(path)
  }

  test("TLS runtime accepts named in-memory PKCS12 material or legacy file paths, never both") {
    val path = Files.createTempFile("scholarchain-tls-runtime-config-", ".json")
    try {
      val config = fullRuntimeConfig()
      val tls = config("scholarchain")("production")("runtime")("tls")
      tls("serverPasswordEnvironmentName") = "SCHOLARCHAIN_TLS_SERVER_PASSWORD"
      tls("peerTrustPasswordEnvironmentName") = "SCHOLARCHAIN_TLS_TRUST_PASSWORD"
      tls("serverKeyStoreBase64EnvironmentName") = "SCHOLARCHAIN_TLS_SERVER_PKCS12_B64"
      tls("peerTrustStoreBase64EnvironmentName") = "SCHOLARCHAIN_TLS_TRUST_PKCS12_B64"
      Files.write(path, ujson.write(config).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isRight)

      tls("serverKeyStore") = "/tmp/server.p12"
      Files.write(path, ujson.write(config).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
    } finally Files.deleteIfExists(path)
  }

  test("explicit bounded environment config shares strict parsing and precedes credential lookup") {
    val json = ujson.write(fullRuntimeConfig())
    val names = scala.collection.mutable.ArrayBuffer.empty[String]
    val parsed = ProductionServiceMain.loadConfigEnvironment(
      "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON",
      ProductionServiceRole.Query,
      name => { names += name; Some(json) }
    )
    assert(parsed.isRight)
    assertEquals(names.toVector, Vector("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"))
    assert(
      ProductionServiceMain
        .loadConfigEnvironment(
          "AWS_PROFILE",
          ProductionServiceRole.Query,
          _ => fail("unpermitted environment name was looked up")
        )
        .isLeft
    )
    assert(
      ProductionServiceMain
        .loadConfigEnvironment(
          "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON",
          ProductionServiceRole.Query,
          _ => None
        )
        .isLeft
    )
    assert(
      ProductionServiceMain
        .loadConfigEnvironment(
          "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON",
          ProductionServiceRole.Query,
          _ => Some("{ malformed")
        )
        .isLeft
    )
    assert(
      ProductionServiceMain
        .loadConfigEnvironment(
          "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON",
          ProductionServiceRole.Query,
          _ => Some(" ".padTo(64 * 1024 + 1, 'x'))
        )
        .isLeft
    )
    assert(
      ProductionServiceMain
        .loadConfigEnvironment(
          "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON",
          ProductionServiceRole.Graph,
          _ => Some(json)
        )
        .isLeft
    )

    val credentialNames = scala.collection.mutable.ArrayBuffer.empty[String]
    val configWithUnknown = fullRuntimeConfig()
    configWithUnknown("scholarchain")("production")("unexpected") = true
    val invalidRun = ProductionServiceMain.run(
      Array("--role", "query", "--config-env", "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"),
      name => {
        credentialNames += name;
        if (name == "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON") Some(ujson.write(configWithUnknown))
        else Some("synthetic")
      },
      (_, _) => fail("invalid config reached the runtime binder")
    )
    assert(invalidRun.isLeft)
    assertEquals(credentialNames.toVector, Vector("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"))

    credentialNames.clear()
    val packageMismatch = ProductionServiceMain.run(
      Array("--role", "query", "--config-env", "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"),
      name => { credentialNames += name; Some(json) },
      (_, _) => fail("package mismatch reached the runtime binder")
    )
    assert(packageMismatch.isLeft)
    assertEquals(credentialNames.toVector, Vector("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"))

    credentialNames.clear()
    val sourceMismatch = fullRuntimeConfig()
    sourceMismatch("scholarchain")("production")("runtime")("applicationSourceRevision") = "f" * 40
    val mismatchedRun = ProductionServiceMain.run(
      Array("--role", "query", "--config-env", "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"),
      name => { credentialNames += name; Some(ujson.write(sourceMismatch)) },
      (_, _) => fail("application identity mismatch reached the runtime binder")
    )
    assert(mismatchedRun.isLeft)
    assertEquals(credentialNames.toVector, Vector("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"))
  }

  test("production config parser rejects includes and duplicate properties") {
    val path = Files.createTempFile("scholarchain-production-config-", ".json")
    try {
      Files.write(path, "{\"include\":\"file(/tmp/canary)\"}".getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      Files.write(
        path,
        "{\"scholarchain\":{},\"scholarchain\":{}}".getBytes(StandardCharsets.UTF_8)
      )
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
    } finally Files.deleteIfExists(path)
  }

  test("package binding checks source, candidate, and the actual runtime manifest inventory") {
    val root = Files.createTempDirectory("scholarchain-package-binding-")
    val bindingPath = root.resolve("application-binding.json")
    val relative = "classes/ApiContract$.class"
    val artifact = root.resolve(relative)
    Files.createDirectories(artifact.getParent)
    val artifactBytes = "synthetic packaged artifact".getBytes(StandardCharsets.UTF_8)
    Files.write(artifact, artifactBytes)
    val inventoryLine = s"$relative ${sha256(artifactBytes)}"
    val inventoryHash = sha256(inventoryLine.getBytes(StandardCharsets.UTF_8))
    val manifest =
      s"kind=production-service-runtime\nmain=edu.uic.scholarchain.services.ProductionServiceMain\nroles=query,graph,vector,ranking,synthesis,verification,worker\nidentity-sha256=$inventoryHash\n$inventoryLine\n"
    val manifestBytes = manifest.getBytes(StandardCharsets.UTF_8)
    Files.write(root.resolve("production-manifest.txt"), manifestBytes)
    val source = "a" * 40
    val candidate = "b" * 64
    val binding = ujson.Obj(
      "schema" -> "scholarchain.phase13.application-binding.v1",
      "sourceCommit" -> source,
      "candidateContentSha256" -> candidate,
      "sourceKind" -> "UNCOMMITTED_CANDIDATE",
      "productionRuntimeManifestSha256" -> sha256(manifestBytes)
    )
    Files.write(bindingPath, ujson.write(binding).getBytes(StandardCharsets.UTF_8))
    try {
      assertEquals(
        ProductionServiceMain.verifyApplicationBinding(
          source,
          "UNCOMMITTED_CANDIDATE",
          candidate,
          sha256(manifestBytes),
          bindingPath,
          root
        ),
        Right(())
      )
      assert(
        ProductionServiceMain
          .verifyApplicationBinding(
            source,
            "UNCOMMITTED_CANDIDATE",
            "c" * 64,
            sha256(manifestBytes),
            bindingPath,
            root
          )
          .isLeft
      )
      val unsafeRelative = "classes/../outside.class"
      val unsafeLine = s"$unsafeRelative ${sha256(artifactBytes)}"
      val unsafeInventoryHash = sha256(unsafeLine.getBytes(StandardCharsets.UTF_8))
      val unsafeManifest =
        s"kind=production-service-runtime\nmain=edu.uic.scholarchain.services.ProductionServiceMain\nroles=query,graph,vector,ranking,synthesis,verification,worker\nidentity-sha256=$unsafeInventoryHash\n$unsafeLine\n"
      val unsafeManifestBytes = unsafeManifest.getBytes(StandardCharsets.UTF_8)
      Files.write(root.resolve("production-manifest.txt"), unsafeManifestBytes)
      val unsafeBinding = ujson.read(ujson.write(binding)).obj
      unsafeBinding("productionRuntimeManifestSha256") = sha256(unsafeManifestBytes)
      Files.write(
        bindingPath,
        ujson.write(ujson.Obj.from(unsafeBinding)).getBytes(StandardCharsets.UTF_8)
      )
      assert(
        ProductionServiceMain
          .verifyApplicationBinding(
            source,
            "UNCOMMITTED_CANDIDATE",
            candidate,
            sha256(unsafeManifestBytes),
            bindingPath,
            root
          )
          .isLeft
      )
      Files.write(root.resolve("production-manifest.txt"), manifestBytes)
      Files.write(bindingPath, ujson.write(binding).getBytes(StandardCharsets.UTF_8))
      Files.write(artifact, "changed packaged artifact".getBytes(StandardCharsets.UTF_8))
      assert(
        ProductionServiceMain
          .verifyApplicationBinding(
            source,
            "UNCOMMITTED_CANDIDATE",
            candidate,
            sha256(manifestBytes),
            bindingPath,
            root
          )
          .isLeft
      )
    } finally {
      Files.deleteIfExists(artifact)
      Files.deleteIfExists(artifact.getParent)
      Files.deleteIfExists(root.resolve("production-manifest.txt"))
      Files.deleteIfExists(bindingPath)
      Files.deleteIfExists(root)
    }
  }

  test("runtime schema is validated before any named bearer credential lookup") {
    val path = Files.createTempFile("scholarchain-production-config-", ".json")
    var lookups = 0
    try {
      val root = ujson.read(configText)
      root("scholarchain")("production")("runtime") = ujson.Obj()
      Files.write(path, ujson.write(root).getBytes(StandardCharsets.UTF_8))
      assert(ProductionServiceMain.loadConfig(path, ProductionServiceRole.Query).isLeft)
      val outcome = ProductionServiceMain.run(
        Array("--role", "query", "--config", path.toString),
        _ => { lookups += 1; Some("synthetic-never-used-token-123456789") },
        (_, _) => Left("synthetic binder must not run")
      )
      assert(outcome.isLeft)
      assertEquals(lookups, 0)
    } finally Files.deleteIfExists(path)
  }

  test("runtime startup refuses mismatched role components before binding") {
    val config = ProductionServiceConfig(
      ProductionServiceRole.Query,
      "127.0.0.1",
      8080,
      false,
      Map.empty,
      Set.empty,
      Vector(
        ProductionCredentialBinding(
          "SCHOLARCHAIN_QUERY_TOKEN",
          "query-user",
          Set("query:submit")
        )
      ),
      "us-east-2",
      Map(
        "RunLedger" -> "run-ledger",
        "EntityLinkCache" -> "entity-link-cache",
        "QuerySession" -> "query-session",
        "EvidenceBundle" -> "evidence-bundle",
        "ArtifactRegistry" -> "artifact-registry"
      ),
      RequiredVectorIndexes.names.map(name => name -> name).toMap,
      "sentence-transformers/all-MiniLM-L6-v2",
      "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "Apache-2.0",
      384,
      ProductionServiceConfig.acceptedEmbeddingSettings
    )
    val credentials = OpaqueBearerCredentials
      .fromInjected(
        Vector(
          ("synthetic-token-for-main-test-123456789", "runtime", Set("internal:graph"))
        )
      )
      .fold(error => fail(error), identity)
    val components = ProductionRuntimeComponents(
      ProductionServiceRole.Graph,
      credentials,
      new ProductionRoleApplicationHandler {
        def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
          Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
      },
      new ProductionDependencyReadiness { def isReady(): Boolean = true },
      new BoundedProductionTelemetry(),
      () => ()
    )
    assert(ProductionServiceMain.start(config, components).isLeft)
  }

  test("observed startup failure exposes bounded phase and exception classes only") {
    val occupied = new java.net.ServerSocket(
      0,
      1,
      java.net.InetAddress.getByName("127.0.0.1")
    )
    val closeCalls = new java.util.concurrent.atomic.AtomicInteger(0)
    val diagnostic = new java.util.concurrent.atomic.AtomicReference[
      ProductionServiceStartupFailureDiagnostic
    ]()
    try {
      val components = ProductionRuntimeComponents(
        ProductionServiceRole.Graph,
        startupCredentials,
        new ProductionRoleApplicationHandler {
          override def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
            Right(ProductionHttpResponse(200, "{}".getBytes(StandardCharsets.UTF_8)))
        },
        new ProductionDependencyReadiness { override def isReady(): Boolean = true },
        new BoundedProductionTelemetry(),
        () => {
          closeCalls.incrementAndGet()
          throw new IllegalStateException("cleanup-secret-must-not-appear")
        }
      )
      val outcome = ProductionServiceMain.startObserved(
        startupConfig(occupied.getLocalPort),
        components,
        ProductionHttpLimits(),
        observed => {
          diagnostic.set(observed)
          throw new IllegalArgumentException("observer-secret-must-not-appear")
        }
      )

      assertEquals(outcome, Left("production role service failed to start"))
      assertEquals(closeCalls.get(), 1)
      val observed = Option(diagnostic.get()).getOrElse(fail("startup diagnostic was not observed"))
      assertEquals(observed.role, ProductionServiceRole.Graph)
      assertEquals(observed.phase, ProductionServiceStartupPhase.ServerConstruction)
      assertEquals(observed.exceptionClass, "java.net.BindException")
      assertEquals(observed.cleanupExceptionClasses, Vector("java.lang.IllegalStateException"))
      assert(!observed.toString.contains("cleanup-secret-must-not-appear"))
      assert(!observed.toString.contains("observer-secret-must-not-appear"))
      assert(!observed.toString.contains("synthetic-token-for-startup-diagnostic"))
    } finally occupied.close()
  }
}
