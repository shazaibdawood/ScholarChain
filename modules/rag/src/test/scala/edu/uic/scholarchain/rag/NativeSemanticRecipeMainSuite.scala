package edu.uic.scholarchain.rag

import edu.uic.scholarchain.storage.*
import munit.FunSuite
import ujson.*

import java.nio.file.{Files, Path}
import java.nio.charset.StandardCharsets

/** Local-only checks for the native Phase 6 -> semantic recipe bridge. */
final class NativeSemanticRecipeMainSuite extends FunSuite {
  private lazy val repoRoot = {
    val start = Path.of("").toAbsolutePath.normalize()
    Iterator
      .iterate(start)(_.getParent)
      .takeWhile(_ != null)
      .find(path => Files.isRegularFile(path.resolve("build.sbt")))
      .getOrElse(
        throw new IllegalStateException(
          "could not find repository root from test working directory"
        )
      )
  }
  private def repoPath(relative: String): Path = repoRoot.resolve(relative)

  private lazy val fixturePath = repoPath("tests/phase7/fixtures/acquired-connected-phase6.json")
  private val fixtureSha256 = "878c7ec20524d0d2a3aa619bf904c1507a8f72151f7352da900fee6c5fa8cfa8"
  private lazy val artifactInventoryPath = repoPath(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-artifact-hash-inventory.json"
  )
  private lazy val relationInventoryPath = repoPath(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-relation-schema-inventory.json"
  )
  private lazy val storageAuditPath = repoPath(
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-storage-contract-audit.json"
  )

  private lazy val fixtureBytes = Files.readAllBytes(fixturePath)
  private lazy val artifactBytes = Files.readAllBytes(artifactInventoryPath)
  private lazy val relationBytes = Files.readAllBytes(relationInventoryPath)
  private lazy val auditBytes = Files.readAllBytes(storageAuditPath)
  private lazy val artifactInventory = ujson.read(new String(artifactBytes, StandardCharsets.UTF_8))
  private lazy val relationInventory = ujson.read(new String(relationBytes, StandardCharsets.UTF_8))
  private lazy val artifactRun =
    artifactInventory("runs").arr.find(_("run").str == "acquired-connected").get
  private lazy val relationRun =
    relationInventory("runs").arr.find(_("run").str == "acquired-connected").get
  private lazy val sourceRoot = sys.env
    .get("SCHOLARCHAIN_PHASE7_ACQUIRED_FIXTURE_ROOT")
    .map(value => Path.of(value))
    .getOrElse(Path.of(relationRun("hostOutputRoot").str))
    .toAbsolutePath
    .normalize()
  private lazy val proof = Phase6SourceProof(
    "acquired-connected",
    artifactRun("runId").str,
    artifactInventory("bindingFileSha256").str,
    Hashing.sha256(relationBytes),
    Hashing.sha256(artifactBytes),
    Hashing.sha256(auditBytes),
    artifactRun("files").arr.map { row =>
      InputFileDigest(row("path").str, row("bytes").num.toLong, row("sha256").str)
    }.toVector
  )
  private lazy val proofJson = Obj(
    "evidenceRun" -> proof.evidenceRun,
    "runId" -> proof.runId,
    "bindingFileSha256" -> proof.bindingFileSha256,
    "relationInventorySha256" -> proof.relationInventorySha256,
    "artifactInventorySha256" -> proof.artifactInventorySha256,
    "storageAuditSha256" -> proof.storageAuditSha256,
    "files" -> Arr.from(proof.files.map { file =>
      Obj("path" -> file.path, "bytes" -> Num(file.bytes.toDouble), "sha256" -> file.sha256)
    })
  )
  private lazy val validated = Phase6FixtureDecoder.decodeAndValidate(
    fixtureBytes,
    fixtureSha256,
    proof,
    new FixtureFileVerifier.LocalPath(sourceRoot),
    maxInputBytes = NativeSemanticRecipeMain.maxFixtureBytes
  )
  private lazy val prepared = SemanticPreparation.fromValidatedPhase6(
    validated,
    proof,
    NativeSemanticRecipeMain.sourceDatasetResolver(validated),
    NativeSemanticRecipeMain.preparationPolicy
  )

  private val testRunId = "run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c"
  private val testSourceFile =
    InputFileDigest("semantic-summaries/part-00000.parquet", 64, "a" * 64)
  private val testSourceRef = SourceReference(
    "s3://phase15-test-bucket/semantic-summaries/part-00000.parquet",
    "synthetic-test-version-1",
    testSourceFile.sha256,
    testSourceFile.bytes
  )

  private def syntheticDocuments(count: Int): Vector[PreparedSemanticDocument] = {
    val run = RunProvenance(
      testRunId,
      "test-snapshot",
      "test-policy-v1",
      None,
      None,
      None,
      "b" * 64,
      "c" * 64,
      "d" * 64,
      "e" * 64,
      "f" * 64
    )
    val rows = (1 to count).map { index =>
      val id = f"researcher-$index%05d"
      SemanticProducerArtifact(
        SemanticProducerRow(
          entityId = Some(id),
          summaryType = "researcher",
          summaryText =
            Some(s"Evidence-backed researcher summary $index from accepted Phase 6 metrics."),
          evidenceRelation = "semantic-summaries",
          evidenceKey = Some(id),
          sourceRecordId = Some(id),
          summaryScope = "test-window",
          windowLabel = None,
          windowStartYear = None,
          windowEndYear = None,
          researcherId = Some(id),
          sourceDataset = "openalex"
        ),
        run,
        Vector.empty,
        Vector(testSourceFile)
      )
    }.toVector
    SemanticPreparation.prepareArtifacts(rows, NativeSemanticRecipeMain.preparationPolicy).documents
  }

  private def sourceRefs(files: Vector[InputFileDigest]): Map[String, SourceReference] =
    files.zipWithIndex.map { case (file, index) =>
      file.path -> SourceReference(
        s"s3://phase15-test-bucket/source/${index + 1}",
        s"synthetic-test-version-${index + 1}",
        file.sha256,
        file.bytes
      )
    }.toMap

  private val queue = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-test.fifo"
  private val workerPolicy = "9" * 64
  private val now = 1795651200000L
  private val deadline = now + 10L * 60L * 1000L

  test(
    "accepted local Phase 6 fixture renders meaningful text into a version-bound native envelope"
  ) {
    assertEquals(Hashing.sha256(fixtureBytes), fixtureSha256)
    assert(prepared.documents.nonEmpty)
    assert(prepared.documents.exists(_.documentType == "researcher"))
    val temporary = Files.createTempDirectory("native-semantic-preparation-test-")
    val proofPath = temporary.resolve("source-proof.json")
    val inventoryPath = temporary.resolve("preparation-inventory.json")
    Files.writeString(proofPath, CanonicalJson.render(proofJson), StandardCharsets.UTF_8)
    val inventory = try {
      NativeSemanticRecipeMain.prepare(
        NativeSemanticRecipeMain.PreparationRequest(
          fixturePath,
          fixtureSha256,
          proofPath,
          sourceRoot,
          inventoryPath
        )
      )
    } finally {
      Files.deleteIfExists(inventoryPath)
      Files.deleteIfExists(proofPath)
      Files.deleteIfExists(temporary)
    }
    assertEquals(inventory("status").str, "LOCAL_CANONICAL_PREPARATION_ONLY_NO_EMBED_NO_SEND")
    assertEquals(inventory("renderedChunkCount").num.toInt, prepared.documents.size)
    assertEquals(inventory("preparedSemanticDocumentCount").num.toInt, prepared.documents.size)
    assert(inventory("totalRenderedTextUtf8Bytes").isInstanceOf[Num])
    assertEquals(inventory("documentIds").arr.size, prepared.documents.size)
    assertEquals(
      inventory("renderedChunkCount").num.toInt - inventory("acceptedSourceRowCount").num.toInt,
      inventory("additionalChunksFromFanout").num.toInt
    )
    val document = prepared.documents.find(_.documentType == "researcher").get
    val output = NativeSemanticRecipeMain.renderRecipePackage(
      Vector(document),
      Vector(document.documentId),
      sourceRefs(proof.files),
      "application-source",
      document.run.runId,
      queue,
      deadline,
      0,
      workerPolicy,
      now
    )
    assertEquals(output("status").str, "LOCAL_RECIPES_PREPARED_NO_SEND")
    assertEquals(output("recipes").arr.size, 1)
    assertEquals(output("selectedChunkCount").num.toInt, 1)
    assertEquals(output("maxOutstandingMessages").num.toInt, 1)
    assertEquals(output("waveDeadlineEpochMillis").num.toLong, deadline)
    assert(output("totalEnvelopeBytes").isInstanceOf[Num])
    val params = output("recipes")(0)("parameters")
    assertEquals(params("messageGroupId").str, document.run.runId)
    val envelope = ujson.read(params("messageBody").str)
    assertEquals(envelope("schema").str, SemanticChunkEnvelopeCodec.schema)
    assertEquals(envelope("sourceId").str, "application-source")
    val manifest = ujson.read(envelope("manifest").str)
    assertEquals(manifest("documents").arr.size, 1)
    assertEquals(manifest("documents")(0)("sources").arr.size, document.sourceArtifacts.size)
    assertEquals(manifest("model")("artifactKind").str, "descriptor")
    assertEquals(manifest("model")("artifactSha256").str, NativeSemanticRecipeMain.titanModelSha256)
    assertEquals(
      manifest("settings")("settingsHash").str,
      NativeSemanticRecipeMain.titanSettingsSha256
    )
    assertEquals(manifest("bounds")("maxAttempts").num.toInt, 1)
    assertEquals(manifest("bounds")("deadlineEpochMillis").num.toLong, deadline)
    assert(new String(document.textUtf8.toArray, StandardCharsets.UTF_8).trim.nonEmpty)
  }

  test("public request parser sends one-item and partial waves through generate") {
    assert(prepared.documents.size >= 2)
    val temporary = Files.createTempDirectory("native-semantic-public-generate-")
    val proofPath = temporary.resolve("source-proof.json")
    val inventoryPath = temporary.resolve("preparation-inventory.json")
    val referencesPath = temporary.resolve("source-references.json")
    Files.writeString(proofPath, CanonicalJson.render(proofJson), StandardCharsets.UTF_8)
    try {
      NativeSemanticRecipeMain.prepare(
        NativeSemanticRecipeMain.PreparationRequest(
          fixturePath,
          fixtureSha256,
          proofPath,
          sourceRoot,
          inventoryPath
        )
      )
      val references = Obj(
        "files" -> Arr.from(proof.files.zipWithIndex.map { case (file, index) =>
          Obj(
            "path" -> file.path,
            "uri" -> s"s3://phase15-test-bucket/source/${index + 1}",
            "versionId" -> s"synthetic-test-version-${index + 1}",
            "sha256" -> file.sha256,
            "bytes" -> Num(file.bytes.toDouble)
          )
        })
      )
      Files.writeString(referencesPath, CanonicalJson.render(references), StandardCharsets.UTF_8)
      val inventorySha256 = Hashing.sha256(Files.readAllBytes(inventoryPath))
      Vector(1, 2).foreach { waveSize =>
        val selectedPath = temporary.resolve(s"selected-$waveSize.json")
        val requestPath = temporary.resolve(s"request-$waveSize.json")
        val outputPath = temporary.resolve(s"output-$waveSize.json")
        val selected = prepared.documents.take(waveSize).map(_.documentId)
        Files.writeString(
          selectedPath,
          CanonicalJson.render(Obj("documentIds" -> Arr.from(selected.map(Str(_))))),
          StandardCharsets.UTF_8
        )
        val deadlineMillis = System.currentTimeMillis() + 10L * 60L * 1000L
        val request = Obj(
          "schema" -> NativeSemanticRecipeMain.requestSchema,
          "fixturePath" -> fixturePath.toString,
          "fixtureSha256" -> fixtureSha256,
          "sourceProofPath" -> proofPath.toString,
          "sourceArtifactRoot" -> sourceRoot.toString,
          "sourceReferencesPath" -> referencesPath.toString,
          "selectedDocumentIdsPath" -> selectedPath.toString,
          "preparationInventoryPath" -> inventoryPath.toString,
          "preparationInventorySha256" -> inventorySha256,
          "sourceId" -> "application-source",
          "applicationRunId" -> proof.runId,
          "embeddingProfile" -> "bedrock-titan-v2-512",
          "modelSha256" -> NativeSemanticRecipeMain.titanModelSha256,
          "embeddingSettingsSha256" -> NativeSemanticRecipeMain.titanSettingsSha256,
          "workerPolicySha256" -> workerPolicy,
          "queueUrl" -> queue,
          "deadlineEpochMillis" -> Num(deadlineMillis.toDouble),
          "recipeIndexStart" -> 0,
          "maxRuntimeSeconds" -> 1800,
          "outputPath" -> outputPath.toString
        )
        Files.writeString(requestPath, CanonicalJson.render(request), StandardCharsets.UTF_8)
        val parsedRequest = NativeSemanticRecipeMain.readRequest(requestPath)
        val output = NativeSemanticRecipeMain.generate(parsedRequest)
        assertEquals(output("recipes").arr.size, waveSize)
        assertEquals(output("selectedChunkCount").num.toInt, waveSize)
        assertEquals(output("maxOutstandingMessages").num.toInt, waveSize)
        assertEquals(output("preparedCorpusChunkCount").num.toInt, prepared.documents.size)
        assert(Files.isRegularFile(outputPath))
      }
    } finally {
      val children = Files.list(temporary)
      try children.forEach(path => Files.deleteIfExists(path))
      finally children.close()
      Files.deleteIfExists(temporary)
    }
  }

  test("one hundred canonical-renderer documents produce distinct bounded FIFO recipes") {
    val docs = syntheticDocuments(100)
    assertEquals(docs.size, 100)
    val ids = docs.map(_.documentId)
    val selectedPath = Files.createTempFile("native-semantic-100-ids-", ".json")
    try {
      Files.writeString(
        selectedPath,
        CanonicalJson.render(Obj("documentIds" -> Arr.from(ids.map(Str(_))))),
        StandardCharsets.UTF_8
      )
      val parsedIds = NativeSemanticRecipeMain.readSelectedIds(selectedPath)
      assertEquals(parsedIds, ids)
      assertEquals(parsedIds.size, 100)
      val output = NativeSemanticRecipeMain.renderRecipePackage(
        docs,
        parsedIds,
        Map(testSourceFile.path -> testSourceRef),
        "application-source",
        testRunId,
        queue,
        deadline,
        200,
        workerPolicy,
        now
      )
      assertEquals(output("recipes").arr.size, 100)
    } finally Files.deleteIfExists(selectedPath)
    val output = NativeSemanticRecipeMain.renderRecipePackage(
      docs,
      ids,
      Map(testSourceFile.path -> testSourceRef),
      "application-source",
      testRunId,
      queue,
      deadline,
      200,
      workerPolicy,
      now
    )
    assertEquals(output("planChunkFields")("chunkCount").num.toInt, 100)
    assertEquals(output("selectedChunkCount").num.toInt, 100)
    assertEquals(output("maxOutstandingMessages").num.toInt, 100)
    assertEquals(output("recipes").arr.size, 100)
    assertEquals(output("actions").obj.size, 100)
    assertEquals(
      output("planChunkFields")("chunkRecipeIndices").arr.map(_.num.toInt).toVector,
      (200 until 300).toVector
    )
    val envelopes =
      output("recipes").arr.map(recipe => ujson.read(recipe("parameters")("messageBody").str))
    assertEquals(envelopes.map(_("chunkId").str).distinct.size, 100)
    assert(envelopes.forall(_("runId").str == testRunId))
    assert(
      output("recipes").arr.forall(recipe =>
        recipe("operation").str == "SendMessage" && recipe("maxCalls").num == 1 &&
          recipe("parameters")("messageGroupId").str == testRunId
      )
    )
  }

  test("public selected-ID parser rejects empty, oversized, and duplicate waves") {
    val selectedPath = Files.createTempFile("native-semantic-invalid-selection-", ".json")
    try {
      def checkRejected(ids: Vector[String]): Unit = {
        Files.writeString(
          selectedPath,
          CanonicalJson.render(Obj("documentIds" -> Arr.from(ids.map(Str(_))))),
          StandardCharsets.UTF_8
        )
        intercept[IllegalArgumentException] {
          NativeSemanticRecipeMain.readSelectedIds(selectedPath)
        }
      }
      checkRejected(Vector.empty)
      checkRejected((1 to 101).map(index => s"doc-$index").toVector)
      checkRejected(Vector("same", "same"))
    } finally Files.deleteIfExists(selectedPath)
  }

  test("rejects missing source VersionId and run-identity mismatches") {
    val doc = syntheticDocuments(1).head
    intercept[IllegalArgumentException] {
      NativeSemanticRecipeMain.renderRecipePackage(
        Vector(doc),
        Vector(doc.documentId),
        Map.empty,
        "application-source",
        testRunId,
        queue,
        deadline,
        0,
        workerPolicy,
        now
      )
    }
    intercept[IllegalArgumentException] {
      NativeSemanticRecipeMain.renderRecipePackage(
        Vector(doc),
        Vector(doc.documentId),
        Map(testSourceFile.path -> testSourceRef),
        "application-source",
        "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f",
        queue,
        deadline,
        0,
        workerPolicy,
        now
      )
    }
    intercept[IllegalArgumentException] {
      NativeSemanticRecipeMain.renderRecipePackage(
        Vector(doc),
        Vector(doc.documentId, doc.documentId),
        Map(testSourceFile.path -> testSourceRef),
        "application-source",
        testRunId,
        queue,
        deadline,
        0,
        workerPolicy,
        now
      )
    }
  }

  test("rejects nonnative model bindings and expired or overlong wave deadlines") {
    val doc = syntheticDocuments(1).head
    val unusedOutput =
      Path.of(System.getProperty("java.io.tmpdir")).resolve("native-semantic-recipe-unused.json")
    val invalidModelRequest = NativeSemanticRecipeMain.RecipeRequest(
      fixturePath,
      fixtureSha256,
      artifactInventoryPath,
      sourceRoot,
      relationInventoryPath,
      artifactInventoryPath,
      artifactInventoryPath,
      "7" * 64,
      "application-source",
      testRunId,
      "bedrock-titan-v2-512",
      "8" * 64,
      NativeSemanticRecipeMain.titanSettingsSha256,
      workerPolicy,
      queue,
      deadline,
      0,
      1800,
      unusedOutput
    )
    intercept[IllegalArgumentException] {
      NativeSemanticRecipeMain.generate(invalidModelRequest, now)
    }
    intercept[IllegalArgumentException] {
      NativeSemanticRecipeMain.renderRecipePackage(
        Vector(doc),
        Vector(doc.documentId),
        Map(testSourceFile.path -> testSourceRef),
        "application-source",
        testRunId,
        queue,
        now - 1,
        0,
        workerPolicy,
        now
      )
    }
    intercept[IllegalArgumentException] {
      NativeSemanticRecipeMain.renderRecipePackage(
        Vector(doc),
        Vector(doc.documentId),
        Map(testSourceFile.path -> testSourceRef),
        "application-source",
        testRunId,
        queue,
        now + 16L * 60L * 1000L,
        0,
        workerPolicy,
        now
      )
    }
    assertEquals(
      ProductionBedrockTitanV2EmbeddingProvider.modelIdentity.artifactSha256,
      NativeSemanticRecipeMain.titanModelSha256
    )
    assertEquals(
      ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity.settingsHash,
      NativeSemanticRecipeMain.titanSettingsSha256
    )
  }
}
