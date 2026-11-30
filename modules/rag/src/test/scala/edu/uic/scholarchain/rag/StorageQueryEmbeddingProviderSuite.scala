package edu.uic.scholarchain.rag

import edu.uic.scholarchain.storage.*
import java.nio.charset.StandardCharsets
import java.time.Instant
import munit.FunSuite

final class StorageQueryEmbeddingProviderSuite extends FunSuite {
  private val digest = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
  private val model = EmbeddingModelIdentity(
    "onnxruntime-cpu",
    "sentence-transformers/all-MiniLM-L6-v2",
    "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    digest,
    "Apache-2.0",
    384
  )
  private val settings = EmbeddingSettingsIdentity(
    "l2",
    "attention-mask-mean",
    256,
    "unicode-utf8-codepoint-v1",
    "phase8-template-v1",
    "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
  )

  private final class Fixture(
      result: Vector[EmbeddedVector] => Vector[EmbeddedVector] = identity,
      blockMillis: Long = 0L,
      providerModel: EmbeddingModelIdentity = model,
      providerSettings: EmbeddingSettingsIdentity = settings
  ) extends EmbeddingProvider {
    override val model = providerModel
    override val settings = providerSettings
    var received = Vector.empty[EmbeddingInput]
    override def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = {
      received = inputs
      if (blockMillis > 0) Thread.sleep(blockMillis)
      result(
        inputs.map(input =>
          EmbeddedVector(
            input.textHash,
            Vector(1.0f) ++ Vector.fill(providerModel.dimension - 1)(0.0f)
          )
        )
      )
    }
  }

  test("binds exact UTF-8 query hash and invokes storage provider with batch size one") {
    val fixture = new Fixture()
    val adapter = new StorageQueryEmbeddingProvider(fixture, model, settings)
    val query = "résumé graph"
    val output = adapter.embed(query, model, settings, Instant.now().plusSeconds(2))
    val bytes = query.getBytes(StandardCharsets.UTF_8)
    assertEquals(fixture.received.size, 1)
    assertEquals(fixture.received.head.textUtf8.toArray.toVector, bytes.toVector)
    assertEquals(fixture.received.head.textHash, Hashing.sha256(bytes))
    assertEquals(output.vector.size, 384)
    assertEquals(output.vector.head, 1.0f)
    assertEquals(output.model, model)
    assertEquals(output.settings, settings)
    assertEquals(output.usage, None)
  }

  test("rejects model and settings mismatch before invoking provider") {
    val fixture = new Fixture()
    val adapter = new StorageQueryEmbeddingProvider(fixture, model, settings)
    intercept[IllegalArgumentException] {
      adapter.embed("query", model.copy(modelId = "other"), settings, Instant.now().plusSeconds(2))
    }
    intercept[IllegalArgumentException] {
      adapter.embed(
        "query",
        model,
        settings.copy(templateVersion = "other"),
        Instant.now().plusSeconds(2)
      )
    }
    assertEquals(fixture.received, Vector.empty)

    val wrongProviderModel = new Fixture(providerModel = model.copy(revision = "other"))
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(wrongProviderModel, model, settings)
        .embed("query", model, settings, Instant.now().plusSeconds(2))
    }
    val wrongProviderSettings =
      new Fixture(providerSettings = settings.copy(settingsHash = "c" * 64))
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(wrongProviderSettings, model, settings)
        .embed("query", model, settings, Instant.now().plusSeconds(2))
    }
    assertEquals(wrongProviderModel.received, Vector.empty)
    assertEquals(wrongProviderSettings.received, Vector.empty)
    val wrongExpectedSettings = new StorageQueryEmbeddingProvider(
      fixture,
      model,
      settings.copy(settingsHash = "c" * 64)
    )
    intercept[IllegalArgumentException] {
      wrongExpectedSettings.embed(
        "query",
        model,
        settings.copy(settingsHash = "c" * 64),
        Instant.now().plusSeconds(2)
      )
    }
  }

  test("rejects mismatched hash, dimension, non-finite, and non-normalized output") {
    val wrongHash = new Fixture(_.map(_.copy(textHash = "0" * 64)))
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(wrongHash, model, settings)
        .embed("query", model, settings, Instant.now().plusSeconds(2))
    }
    val wrongDimension = new Fixture(_.map(_.copy(values = Vector(1.0f))))
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(wrongDimension, model, settings)
        .embed("query", model, settings, Instant.now().plusSeconds(2))
    }
    val nonFinite = new Fixture(_.map(_.copy(values = Vector(Float.NaN) ++ Vector.fill(383)(0.0f))))
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(nonFinite, model, settings)
        .embed("query", model, settings, Instant.now().plusSeconds(2))
    }
    val unnormalized = new Fixture(_.map(_.copy(values = Vector(2.0f) ++ Vector.fill(383)(0.0f))))
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(unnormalized, model, settings)
        .embed("query", model, settings, Instant.now().plusSeconds(2))
    }
  }

  test("bounds exact UTF-8 bytes and rejects expired or overrun deadlines") {
    val fixture = new Fixture(blockMillis = 250L)
    val adapter = new StorageQueryEmbeddingProvider(fixture, model, settings, maxInputBytes = 8)
    intercept[IllegalArgumentException] {
      adapter.embed("é" * 5, model, settings, Instant.now().plusSeconds(2))
    }
    assertEquals(fixture.received, Vector.empty)
    intercept[BoundedProviderCallFailure] {
      adapter.embed("query", model, settings, Instant.now().minusMillis(1))
    }
    intercept[BoundedProviderCallFailure] {
      adapter.embed("query", model, settings, Instant.now().plusMillis(30))
    }
  }

  test("never accepts synthetic multirow fallback for one query") {
    val fixture = new Fixture(rows => rows ++ rows)
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(fixture, model, settings)
        .embed("query", model, settings, Instant.now().plusSeconds(2))
    }
  }

  test("adapts the storage-owned Titan descriptor profile without weakening exact checks") {
    val titan = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity
    val titanSettings = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity
    val fixture = new Fixture(providerModel = titan, providerSettings = titanSettings)
    val adapter = new StorageQueryEmbeddingProvider(fixture, titan, titanSettings)
    val query = "Titan query profile"
    val bytes = query.getBytes(StandardCharsets.UTF_8)
    val output = adapter.embed(query, titan, titanSettings, Instant.now().plusSeconds(2))

    assertEquals(titan.provider, "amazon-bedrock")
    assertEquals(titan.modelId, "amazon.titan-embed-text-v2:0")
    assertEquals(titan.artifactKind, "descriptor")
    assertEquals(
      titan.artifactSha256,
      "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
    )
    assertEquals(titan.dimension, 512)
    assertEquals(
      titan.version(titanSettings),
      "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6"
    )
    assertEquals(fixture.received.map(_.textHash), Vector(Hashing.sha256(bytes)))
    assertEquals(fixture.received.head.textUtf8.toArray.toVector, bytes.toVector)
    assertEquals(output.model, titan)
    assertEquals(output.settings, titanSettings)
    assertEquals(output.vector.size, 512)
    assertEquals(output.vector.head, 1.0f)
    assertEquals(output.usage, None)

    val wrongModel = new StorageQueryEmbeddingProvider(fixture, titan, titanSettings)
    intercept[IllegalArgumentException] {
      wrongModel.embed(
        "query",
        titan.copy(dimension = 384),
        titanSettings,
        Instant.now().plusSeconds(2)
      )
    }
    val wrongSettings = new StorageQueryEmbeddingProvider(fixture, titan, titanSettings)
    intercept[IllegalArgumentException] {
      wrongSettings.embed(
        "query",
        titan,
        titanSettings.copy(settingsHash = "c" * 64),
        Instant.now().plusSeconds(2)
      )
    }
    val wrongProviderSettings =
      new Fixture(providerModel = titan, providerSettings = titanSettings.copy(pooling = "other"))
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(wrongProviderSettings, titan, titanSettings)
        .embed("query", titan, titanSettings, Instant.now().plusSeconds(2))
    }
    val badHash = new Fixture(
      _.map(_.copy(textHash = "0" * 64)),
      providerModel = titan,
      providerSettings = titanSettings
    )
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(badHash, titan, titanSettings)
        .embed("query", titan, titanSettings, Instant.now().plusSeconds(2))
    }
    val badDimension = new Fixture(
      _.map(_.copy(values = Vector(1.0f) ++ Vector.fill(510)(0.0f))),
      providerModel = titan,
      providerSettings = titanSettings
    )
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(badDimension, titan, titanSettings)
        .embed("query", titan, titanSettings, Instant.now().plusSeconds(2))
    }
    val badFinite = new Fixture(
      _.map(_.copy(values = Vector(Float.NaN) ++ Vector.fill(511)(0.0f))),
      providerModel = titan,
      providerSettings = titanSettings
    )
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(badFinite, titan, titanSettings)
        .embed("query", titan, titanSettings, Instant.now().plusSeconds(2))
    }
    val badNorm = new Fixture(
      _.map(_.copy(values = Vector(2.0f) ++ Vector.fill(511)(0.0f))),
      providerModel = titan,
      providerSettings = titanSettings
    )
    intercept[IllegalArgumentException] {
      new StorageQueryEmbeddingProvider(badNorm, titan, titanSettings)
        .embed("query", titan, titanSettings, Instant.now().plusSeconds(2))
    }
  }
}
