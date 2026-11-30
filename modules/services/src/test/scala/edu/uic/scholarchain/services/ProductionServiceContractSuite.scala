package edu.uic.scholarchain.services

import com.typesafe.config.ConfigFactory
import edu.uic.scholarchain.storage.{FoundationModelAvailability, FoundationModelAvailabilityPort}

class ProductionServiceContractSuite extends munit.FunSuite {
  private def bindingConfig(
      source: String = "a" * 40,
      model: String = "model-a",
      resource: String = "bucket-a",
      workflow: String = "workflow-a",
      artifact: String = "c" * 64,
      accessEnv: String = "TOKEN_A",
      candidate: String = "e" * 64,
      tlsEnv: String = "TLS_A",
      reversed: Boolean = false
  ): com.typesafe.config.Config = {
    val tables = if (reversed) "{ b=table-b, a=table-a }" else "{ a=table-a, b=table-b }"
    val indexes = if (reversed) "{ z=index-z, y=index-y }" else "{ y=index-y, z=index-z }"
    ConfigFactory.parseString(s"""{
      applicationSourceRevision="$source"
      applicationSourceKind="COMMITTED"
      applicationCandidateContentSha256="$candidate"
      applicationArtifactSha256="$artifact"
      awsCredentialEnvironmentNames={accessKeyId="$accessEnv"}
      ecsCredentialsRelativeUriEnvironmentName="$accessEnv"
      tls={serverPasswordEnvironmentName="$tlsEnv",serverKeyStore="/tmp/key.p12"}
      storage={physicalTables=$tables,evidenceBucket="$resource"}
      vectorIndexes=$indexes
      models={modelId="$model"}
      workflow={identity="$workflow"}
    }""")
  }

  test("runtime binding fingerprint is canonical and excludes rotating credential references") {
    val baseline = ProductionServiceRuntimeConfig.bindingSha256(bindingConfig())
    assertEquals(
      ProductionServiceRuntimeConfig.bindingSha256(bindingConfig(reversed = true)),
      baseline
    )
    assertEquals(
      ProductionServiceRuntimeConfig.bindingSha256(
        bindingConfig(accessEnv = "TOKEN_B", tlsEnv = "TLS_B")
      ),
      baseline
    )
    assertNotEquals(
      ProductionServiceRuntimeConfig.bindingSha256(bindingConfig(source = "b" * 40)),
      baseline
    )
    assertNotEquals(
      ProductionServiceRuntimeConfig.bindingSha256(bindingConfig(artifact = "d" * 64)),
      baseline
    )
    assertNotEquals(
      ProductionServiceRuntimeConfig.bindingSha256(bindingConfig(candidate = "f" * 64)),
      baseline
    )
    assertNotEquals(
      ProductionServiceRuntimeConfig.bindingSha256(bindingConfig(model = "model-b")),
      baseline
    )
    assertNotEquals(
      ProductionServiceRuntimeConfig.bindingSha256(bindingConfig(resource = "bucket-b")),
      baseline
    )
    assertNotEquals(
      ProductionServiceRuntimeConfig.bindingSha256(bindingConfig(workflow = "workflow-b")),
      baseline
    )
  }

  test("production role vocabulary is the seven accepted independently scalable roles") {
    assertEquals(
      ProductionServiceRole.all.map(_.wireName),
      Set("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
    )
    assert(ProductionServiceRole.parse("jobs").isLeft)
    assert(ProductionServiceRole.parse("query").contains(ProductionServiceRole.Query))
  }

  test("injected credentials authenticate by principal and redact their values") {
    val secret = "synthetic-injected-token-value-123456789"
    val auth = OpaqueBearerCredentials
      .fromInjected(Vector((secret, "alice", Set("query:read"))))
      .fold(error => fail(error), identity)
    assertEquals(auth.authenticate(Some(s"Bearer $secret")).map(_.principalId), Right("alice"))
    assertEquals(
      auth
        .authenticate(Some("Bearer another-token-value-that-is-long-enough"))
        .left
        .toOption
        .map(_.status),
      Some(401)
    )
    assert(!auth.toString.contains(secret))
    assert(!auth.authenticate(Some(s"Bearer $secret")).toString.contains(secret))
  }

  test("production configuration rejects unknown keys and non-loopback binding without opt-in") {
    val base = """scholarchain.production {
      role=query
      bindHost=0.0.0.0
      port=8080
      allowNonLoopback=false
      rpcTargets={ graph="https://graph.example:443" }
      rpcTargetHosts=["graph.example"]
      credentialBindings=[{ envName="SCHOLARCHAIN_QUERY_TOKEN", principalId="query-user", scopes=["query:write", "query:read"] }]
      region=us-east-2
      physicalTables={ RunLedger=run-ledger, EntityLinkCache=entity-link-cache, QuerySession=query-session, EvidenceBundle=evidence-bundle, ArtifactRegistry=artifact-registry }
      indexes={
        researcher-profile-v1=researcher-profile-v1
        collaboration-community-v1=collaboration-community-v1
        paper-abstract-v1=paper-abstract-v1
        collaboration-path-v1=collaboration-path-v1
        topic-institution-summary-v1=topic-institution-summary-v1
      }
      embeddingModelId="sentence-transformers/all-MiniLM-L6-v2"
      embeddingModelRevision="1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
      embeddingArtifactSha256="6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
      embeddingLicenseId="Apache-2.0"
      embeddingDimension=384
      embeddingSettings={
        normalization=l2
        pooling=attention-mask-mean
        inputLimitTokens="256"
        chunkerVersion=unicode-utf8-codepoint-v1
        templateVersion=phase8-template-v1
        settingsHash=1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e
      }
    }"""
    assert(ProductionServiceConfig.load(ConfigFactory.parseString(base)).isLeft)
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(base.replace("allowNonLoopback=false", "allowNonLoopback=true"))
        )
        .isRight
    )
    val native = base
      .replace("allowNonLoopback=false", "allowNonLoopback=true")
      .replace(
        "embeddingModelId=\"sentence-transformers/all-MiniLM-L6-v2\"",
        "embeddingProfile=\"bedrock-titan-v2-512\"\n      embeddingArtifactKind=\"descriptor\"\n      embeddingModelId=\"amazon.titan-embed-text-v2:0\""
      )
      .replace(
        "embeddingModelRevision=\"1110a243fdf4706b3f48f1d95db1a4f5529b4d41\"",
        "embeddingModelRevision=\"provider-managed\""
      )
      .replace(
        "embeddingArtifactSha256=\"6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452\"",
        "embeddingArtifactSha256=\"32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f\""
      )
      .replace(
        "embeddingLicenseId=\"Apache-2.0\"",
        "embeddingLicenseId=\"aws-bedrock-provider-managed\""
      )
      .replace("embeddingDimension=384", "embeddingDimension=512")
      .replace("pooling=attention-mask-mean", "pooling=provider-titan-v2")
      .replace("inputLimitTokens=\"256\"", "inputLimitTokens=\"8192\"")
      .replace(
        "settingsHash=1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e",
        "settingsHash=32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
      )
    val nativeConfig =
      ProductionServiceConfig.load(ConfigFactory.parseString(native)).fold(fail(_), identity)
    assertEquals(nativeConfig.embeddingProfile, "bedrock-titan-v2-512")
    assertEquals(nativeConfig.embeddingArtifactKind, "descriptor")
    assertEquals(nativeConfig.embeddingModelIdentity.provider, "amazon-bedrock")
    assertEquals(nativeConfig.embeddingModelIdentity.modelId, "amazon.titan-embed-text-v2:0")
    assertEquals(nativeConfig.embeddingModelIdentity.revision, "provider-managed")
    assertEquals(
      nativeConfig.embeddingModelIdentity.artifactSha256,
      "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
    )
    assertEquals(nativeConfig.embeddingModelIdentity.licenseId, "aws-bedrock-provider-managed")
    assertEquals(nativeConfig.embeddingModelIdentity.dimension, 512)
    assertEquals(nativeConfig.embeddingModelIdentity.artifactKind, "descriptor")
    assertEquals(nativeConfig.embeddingSettingsIdentity.normalization, "l2")
    assertEquals(nativeConfig.embeddingSettingsIdentity.pooling, "provider-titan-v2")
    assertEquals(nativeConfig.embeddingSettingsIdentity.inputLimitTokens, 8192)
    assertEquals(
      nativeConfig.embeddingSettingsIdentity.settingsHash,
      "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
    )
    val legacyConfig = ProductionServiceConfig
      .load(
        ConfigFactory.parseString(base.replace("allowNonLoopback=false", "allowNonLoopback=true"))
      )
      .fold(fail(_), identity)
    assertEquals(legacyConfig.embeddingProfile, "local-minilm-v1")
    assertEquals(legacyConfig.embeddingArtifactKind, "weights")
    assertEquals(legacyConfig.embeddingModelIdentity.provider, "onnxruntime-cpu")
    assertEquals(legacyConfig.embeddingModelIdentity.dimension, 384)
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            native.replace("embeddingDimension=512", "embeddingDimension=384")
          )
        )
        .isLeft
    )
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            native
              .replace("embeddingArtifactKind=\"descriptor\"", "embeddingArtifactKind=\"weights\"")
          )
        )
        .isLeft
    )
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            native.replace("amazon.titan-embed-text-v2:0", "amazon.titan-embed-text-v1:0")
          )
        )
        .isLeft
    )
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            base
              .replace("role=query", "role=query\n      mystery=1")
              .replace("allowNonLoopback=false", "allowNonLoopback=true")
          )
        )
        .isLeft
    )
  }

  test(
    "peer target hosts are explicitly allowlisted, production peers require HTTPS, local fixtures use loopback"
  ) {
    val base = """scholarchain.production {
      role=query
      bindHost=127.0.0.1
      port=8080
      allowNonLoopback=false
      rpcTargets={ graph="https://graph.example:443" }
      rpcTargetHosts=["graph.example"]
      credentialBindings=[{ envName="SCHOLARCHAIN_QUERY_TOKEN", principalId="query-user", scopes=["query:write", "query:read"] }]
      region=us-east-2
      physicalTables={ RunLedger=run-ledger, EntityLinkCache=entity-link-cache, QuerySession=query-session, EvidenceBundle=evidence-bundle, ArtifactRegistry=artifact-registry }
      indexes={
        researcher-profile-v1=researcher-profile-v1
        collaboration-community-v1=collaboration-community-v1
        paper-abstract-v1=paper-abstract-v1
        collaboration-path-v1=collaboration-path-v1
        topic-institution-summary-v1=topic-institution-summary-v1
      }
      embeddingModelId="sentence-transformers/all-MiniLM-L6-v2"
      embeddingModelRevision="1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
      embeddingArtifactSha256="6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
      embeddingLicenseId="Apache-2.0"
      embeddingDimension=384
      embeddingSettings={ normalization=l2, pooling=attention-mask-mean, inputLimitTokens="256", chunkerVersion=unicode-utf8-codepoint-v1, templateVersion=phase8-template-v1, settingsHash=1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e }
    }"""
    assert(ProductionServiceConfig.load(ConfigFactory.parseString(base)).isRight)
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            base.replace("https://graph.example:443", "https://unlisted.example:443")
          )
        )
        .isLeft
    )
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            base.replace("https://graph.example:443", "http://graph.example:8080")
          )
        )
        .isLeft
    )
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            base
              .replace("https://graph.example:443", "http://127.0.0.1:9911")
              .replace("rpcTargetHosts=[\"graph.example\"]", "rpcTargetHosts=[\"127.0.0.1\"]")
          )
        )
        .isRight
    )
    assert(
      ProductionServiceConfig
        .load(ConfigFactory.parseString(base.replace("run-ledger", "true")))
        .isLeft
    )
    assert(
      ProductionServiceConfig
        .load(
          ConfigFactory.parseString(
            base.replace("inputLimitTokens=\"256\"", "inputLimitTokens=256")
          )
        )
        .isLeft
    )
  }

  test(
    "synthesis readiness requires exact availability for every configured model under one deadline"
  ) {
    val required = Set("planner-v1", "synthesis-v1")
    val deadline = 1_900_000_000_000L
    def readiness(
        results: Map[String, FoundationModelAvailability]
    ): (Boolean, Vector[(String, Long)]) = {
      val observed = scala.collection.mutable.ArrayBuffer.empty[(String, Long)]
      val port = new FoundationModelAvailabilityPort {
        override def probe(
            modelId: String,
            deadlineEpochMillis: Long
        ): FoundationModelAvailability = {
          observed += modelId -> deadlineEpochMillis
          results.getOrElse(modelId, FoundationModelAvailability.Unknown(modelId))
        }
      }
      ProductionServiceRuntimeFactory.foundationModelsAvailable(
        port,
        required,
        deadline
      ) -> observed.toVector
    }
    val (available, calls) =
      readiness(required.map(id => id -> FoundationModelAvailability.Available(id)).toMap)
    assert(available)
    assertEquals(calls.map(_._2).distinct, Vector(deadline))
    assert(
      !readiness(
        Map(
          "planner-v1" -> FoundationModelAvailability.Available("planner-v1"),
          "synthesis-v1" -> FoundationModelAvailability.Unknown("synthesis-v1")
        )
      )._1
    )
    assert(
      !readiness(
        Map(
          "planner-v1" -> FoundationModelAvailability.Available("planner-v1"),
          "synthesis-v1" -> FoundationModelAvailability.NotReady(
            "synthesis-v1",
            "AuthorizationUnavailable"
          )
        )
      )._1
    )
    assert(
      !readiness(
        Map(
          "planner-v1" -> FoundationModelAvailability.Available("planner-v1"),
          "synthesis-v1" -> FoundationModelAvailability.Available("other-model")
        )
      )._1
    )
    assert(
      !ProductionServiceRuntimeFactory.foundationModelsAvailable(
        new FoundationModelAvailabilityPort {
          override def probe(
              modelId: String,
              deadlineEpochMillis: Long
          ): FoundationModelAvailability =
            fail("invalid required set reached the availability port")
        },
        required + "extra-model",
        deadline
      )
    )
  }
}
