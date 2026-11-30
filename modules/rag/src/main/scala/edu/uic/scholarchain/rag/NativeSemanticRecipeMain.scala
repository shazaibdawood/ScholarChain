package edu.uic.scholarchain.rag

import edu.uic.scholarchain.storage.*
import ujson.*

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path, StandardOpenOption}
import scala.util.control.NonFatal

/** Offline producer for the Phase 15 C semantic-chunk SendMessage recipe fragment.
  *
  * This entrypoint only validates local inputs and writes recipe JSON. It never opens an AWS
  * client, embeds text, publishes objects, or sends queue messages.
  */
object NativeSemanticRecipeMain {
  val preparationRequestSchema = "scholarchain.phase15.native-semantic-preparation-request.v1"
  val preparationInventorySchema = "scholarchain.phase15.native-semantic-preparation-inventory.v1"
  val requestSchema = "scholarchain.phase15.native-semantic-recipe-request.v1"
  val outputSchema = "scholarchain.phase15.native-semantic-recipe-package.v1"
  val titanModelSha256 =
    "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
  val titanSettingsSha256 = titanModelSha256
  val titanVersionSha256 =
    "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6"

  val maxRequestBytes = 1024 * 1024
  val maxFixtureBytes = 64L * 1024 * 1024
  val maxControlBytes = 2 * 1024 * 1024
  val maxProofFiles = 512
  val maxSourceProofBytes = 64L * 1024 * 1024
  val maxPreparedChunks = 100000
  val maxPreparedTextBytes = 64L * 1024 * 1024
  val maxPreparationInventoryBytes = 8 * 1024 * 1024
  val maxSelectedDocuments = 100
  val maxOutputBytes = 8 * 1024 * 1024
  val maxRuntimeSeconds = 1800

  final case class PreparationRequest(
      fixturePath: Path,
      fixtureSha256: String,
      sourceProofPath: Path,
      sourceArtifactRoot: Path,
      outputPath: Path
  )

  final case class RecipeRequest(
      fixturePath: Path,
      fixtureSha256: String,
      sourceProofPath: Path,
      sourceArtifactRoot: Path,
      sourceReferencesPath: Path,
      selectedDocumentIdsPath: Path,
      preparationInventoryPath: Path,
      preparationInventorySha256: String,
      sourceId: String,
      applicationRunId: String,
      embeddingProfile: String,
      modelSha256: String,
      embeddingSettingsSha256: String,
      workerPolicySha256: String,
      queueUrl: String,
      deadlineEpochMillis: Long,
      recipeIndexStart: Int,
      maxRuntimeSeconds: Int,
      outputPath: Path
  )

  private final case class CanonicalPreparation(
      proof: Phase6SourceProof,
      validated: ValidatedPhase6Run,
      result: SemanticPreparationResult
  )

  private def exactKeys(value: Value, expected: Set[String], label: String): Obj = {
    require(
      value.isInstanceOf[Obj] && value.obj.keySet == expected,
      s"$label has unknown or missing fields"
    )
    value.asInstanceOf[Obj]
  }

  private def string(value: Value, label: String): String = value match {
    case Str(text) if text.nonEmpty => text
    case _ => throw new IllegalArgumentException(s"$label must be a nonempty string")
  }

  private def digest(value: Value, label: String): String = {
    val text = string(value, label)
    require(text.matches("[0-9a-f]{64}"), s"$label must be lowercase SHA-256")
    text
  }

  private def exactLong(value: Value, label: String, min: Long, max: Long): Long = value match {
    case Num(number)
        if number.isFinite && number.isWhole && number >= min && number <= max && number.toLong.toDouble == number =>
      number.toLong
    case _ => throw new IllegalArgumentException(s"$label is outside its integer bound: $value")
  }

  private def absolutePath(value: Value, label: String): Path = {
    val path = Path.of(string(value, label))
    require(path.isAbsolute, s"$label must be an absolute path")
    path.normalize()
  }

  private def readBounded(path: Path, maxBytes: Long, label: String): Array[Byte] = {
    require(Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS), s"$label is not a regular file")
    val before = Files.size(path)
    require(before <= maxBytes, s"$label exceeds its byte bound")
    val bytes = Files.readAllBytes(path)
    require(
      bytes.length.toLong == before && bytes.length.toLong <= maxBytes,
      s"$label changed during read"
    )
    bytes
  }

  private def readJson(path: Path, maxBytes: Long, label: String): Value = {
    val bytes = readBounded(path, maxBytes, label)
    try ujson.read(new String(bytes, StandardCharsets.UTF_8))
    catch {
      case NonFatal(_) => throw new IllegalArgumentException(s"$label is not valid UTF-8 JSON")
    }
  }

  def readPreparationRequest(path: Path): PreparationRequest = {
    val root = exactKeys(
      readJson(path, maxRequestBytes, "preparation request"),
      Set(
        "schema",
        "fixturePath",
        "fixtureSha256",
        "sourceProofPath",
        "sourceArtifactRoot",
        "outputPath"
      ),
      "preparation request"
    )
    require(
      root("schema") == Str(preparationRequestSchema),
      "unsupported preparation request schema"
    )
    PreparationRequest(
      absolutePath(root("fixturePath"), "fixturePath"),
      digest(root("fixtureSha256"), "fixtureSha256"),
      absolutePath(root("sourceProofPath"), "sourceProofPath"),
      absolutePath(root("sourceArtifactRoot"), "sourceArtifactRoot"),
      absolutePath(root("outputPath"), "outputPath")
    )
  }

  private def validatePhase6RunId(runId: String): Unit =
    require(
      runId.matches("run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"),
      "Phase 6 run ID must be UUIDv4"
    )

  private def prepareCanonicalPhase6(
      fixturePath: Path,
      fixtureSha256: String,
      proof: Phase6SourceProof,
      sourceArtifactRoot: Path
  ): CanonicalPreparation = {
    val fixtureBytes = readBounded(fixturePath, maxFixtureBytes, "normalized fixture")
    val validated = Phase6FixtureDecoder.decodeAndValidate(
      fixtureBytes,
      fixtureSha256,
      proof,
      new FixtureFileVerifier.LocalPath(sourceArtifactRoot),
      maxFixtureBytes
    )
    require(validated.run.runId == proof.runId, "validated Phase 6 run differs from source proof")
    validatePhase6RunId(validated.run.runId)
    val result = SemanticPreparation.fromValidatedPhase6(
      validated,
      proof,
      sourceDatasetResolver(validated),
      preparationPolicy
    )
    require(result.documents.nonEmpty, "canonical preparation produced no eligible semantic chunks")
    require(result.documents.size <= maxPreparedChunks, "prepared chunk count exceeds finite bound")
    val totalTextBytes = result.documents.foldLeft(0L) { (total, document) =>
      Math.addExact(total, document.textUtf8.size.toLong)
    }
    require(totalTextBytes <= maxPreparedTextBytes, "prepared text bytes exceed finite bound")
    require(
      result.documents.forall(d =>
        new String(d.textUtf8.toArray, StandardCharsets.UTF_8).trim.nonEmpty
      ),
      "canonical preparation contains an empty or non-meaningful text chunk"
    )
    CanonicalPreparation(proof, validated, result)
  }

  private def renderPreparationInventory(
      preparation: CanonicalPreparation,
      fixtureSha256: String,
      sourceProofSha256: String
  ): Obj = {
    val summaryRows = preparation.validated.relation("semantic-summaries").rows.size
    val institutionRows = preparation.validated.relation("institutions").rows.size
    val sourceRows = summaryRows + institutionRows
    require(
      preparation.result.skippedRows.size <= sourceRows,
      "canonical preparation disposition count exceeds input source rows"
    )
    val acceptedSourceRows = sourceRows - preparation.result.skippedRows.size
    val chunkCount = preparation.result.documents.size
    require(
      chunkCount >= acceptedSourceRows,
      "canonical renderer emitted fewer chunks than accepted source rows"
    )
    val chunksByType = preparation.result.documents.groupMapReduce(_.documentType)(_ => 1)(_ + _)
    val documents = preparation.result.documents.map { document =>
      Obj(
        "documentId" -> document.documentId,
        "entityId" -> document.entityId,
        "documentType" -> document.documentType,
        "sourceDataset" -> document.sourceDataset,
        "textUtf8Bytes" -> document.textUtf8.size,
        "textSha256" -> document.textHash,
        "chunkOrdinal" -> document.chunkOrdinal,
        "sourceArtifactPaths" -> Arr.from(document.sourceArtifacts.map(a => Str(a.path))),
        "licenseEvidence" -> Arr.from(document.licenseEvidence.map(Str(_)))
      )
    }
    val output = Obj(
      "schema" -> preparationInventorySchema,
      "status" -> "LOCAL_CANONICAL_PREPARATION_ONLY_NO_EMBED_NO_SEND",
      "sourceRunId" -> preparation.validated.run.runId,
      "fixtureSha256" -> fixtureSha256,
      "sourceProofSha256" -> sourceProofSha256,
      "sourceProofRunId" -> preparation.proof.runId,
      "bindingFileSha256" -> preparation.proof.bindingFileSha256,
      "relationInventorySha256" -> preparation.proof.relationInventorySha256,
      "artifactInventorySha256" -> preparation.proof.artifactInventorySha256,
      "storageAuditSha256" -> preparation.proof.storageAuditSha256,
      "sourceProofFileCount" -> preparation.proof.files.size,
      "semanticSummarySourceRowCount" -> summaryRows,
      "institutionSourceRowCount" -> institutionRows,
      "candidateSourceRowCount" -> sourceRows,
      "acceptedSourceRowCount" -> acceptedSourceRows,
      "skippedSourceRowCount" -> preparation.result.skippedRows.size,
      "preparedSemanticDocumentCount" -> chunkCount,
      "renderedChunkCount" -> chunkCount,
      "preparedDocumentGranularity" -> "one prepared semantic document per rendered chunk",
      "additionalChunksFromFanout" -> (chunkCount - acceptedSourceRows),
      "renderedChunkCountByType" -> Obj.from(chunksByType.toVector.sortBy(_._1).map {
        case (kind, count) =>
          kind -> Num(count)
      }),
      "totalRenderedTextUtf8Bytes" -> Num(
        preparation.result.documents.map(_.textUtf8.size.toLong).sum.toDouble
      ),
      "documentIds" -> Arr.from(preparation.result.documents.map(d => Str(d.documentId))),
      "documents" -> Arr.from(documents)
    )
    val encoded = CanonicalJson.render(output).getBytes(StandardCharsets.UTF_8)
    require(
      encoded.length <= maxPreparationInventoryBytes,
      "preparation inventory exceeds output byte bound"
    )
    output
  }

  def prepare(request: PreparationRequest): Obj = {
    val started = System.nanoTime()
    val proof = readSourceProof(request.sourceProofPath)
    require(
      proof.runId.matches(
        "run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
      ),
      "source proof run ID must be UUIDv4"
    )
    val preparation = prepareCanonicalPhase6(
      request.fixturePath,
      request.fixtureSha256,
      proof,
      request.sourceArtifactRoot
    )
    val sourceProofSha =
      Hashing.sha256(readBounded(request.sourceProofPath, maxControlBytes, "source proof"))
    val result = renderPreparationInventory(preparation, request.fixtureSha256, sourceProofSha)
    val bytes = CanonicalJson.render(result).getBytes(StandardCharsets.UTF_8)
    require(
      (System.nanoTime() - started) / 1000000000L <= maxRuntimeSeconds,
      "canonical preparation exceeded runtime bound"
    )
    Files.write(request.outputPath, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
    result
  }

  private def validatePreparationInventory(
      inventoryPath: Path,
      expectedSha256: String,
      preparation: CanonicalPreparation,
      fixtureSha256: String,
      sourceProofPath: Path
  ): Unit = {
    val bytes =
      readBounded(inventoryPath, maxPreparationInventoryBytes, "canonical preparation inventory")
    require(
      Hashing.sha256(bytes) == expectedSha256,
      "canonical preparation inventory hash mismatch"
    )
    val parsed = try ujson.read(new String(bytes, StandardCharsets.UTF_8))
    catch {
      case NonFatal(_) =>
        throw new IllegalArgumentException("canonical preparation inventory is invalid JSON")
    }
    val sourceProofSha =
      Hashing.sha256(readBounded(sourceProofPath, maxControlBytes, "source proof"))
    val expected = renderPreparationInventory(preparation, fixtureSha256, sourceProofSha)
    require(
      CanonicalJson.sha256(parsed) == CanonicalJson.sha256(expected),
      "canonical preparation inventory does not match the current validated renderer output"
    )
  }

  def readRequest(path: Path): RecipeRequest = {
    val root = exactKeys(
      readJson(path, maxRequestBytes, "request"),
      Set(
        "schema",
        "fixturePath",
        "fixtureSha256",
        "sourceProofPath",
        "sourceArtifactRoot",
        "sourceReferencesPath",
        "selectedDocumentIdsPath",
        "preparationInventoryPath",
        "preparationInventorySha256",
        "sourceId",
        "applicationRunId",
        "embeddingProfile",
        "modelSha256",
        "embeddingSettingsSha256",
        "workerPolicySha256",
        "queueUrl",
        "deadlineEpochMillis",
        "recipeIndexStart",
        "maxRuntimeSeconds",
        "outputPath"
      ),
      "request"
    )
    require(root("schema") == Str(requestSchema), "unsupported request schema")
    val request = RecipeRequest(
      absolutePath(root("fixturePath"), "fixturePath"),
      digest(root("fixtureSha256"), "fixtureSha256"),
      absolutePath(root("sourceProofPath"), "sourceProofPath"),
      absolutePath(root("sourceArtifactRoot"), "sourceArtifactRoot"),
      absolutePath(root("sourceReferencesPath"), "sourceReferencesPath"),
      absolutePath(root("selectedDocumentIdsPath"), "selectedDocumentIdsPath"),
      absolutePath(root("preparationInventoryPath"), "preparationInventoryPath"),
      digest(root("preparationInventorySha256"), "preparationInventorySha256"),
      string(root("sourceId"), "sourceId"),
      string(root("applicationRunId"), "applicationRunId"),
      string(root("embeddingProfile"), "embeddingProfile"),
      digest(root("modelSha256"), "modelSha256"),
      digest(root("embeddingSettingsSha256"), "embeddingSettingsSha256"),
      digest(root("workerPolicySha256"), "workerPolicySha256"),
      string(root("queueUrl"), "queueUrl"),
      exactLong(
        root("deadlineEpochMillis"),
        "deadlineEpochMillis",
        1L,
        JsonNumbers.maxExactInteger
      ),
      exactLong(root("recipeIndexStart"), "recipeIndexStart", 0L, 100000L).toInt,
      exactLong(root("maxRuntimeSeconds"), "maxRuntimeSeconds", 1L, maxRuntimeSeconds.toLong).toInt,
      absolutePath(root("outputPath"), "outputPath")
    )
    validateRequest(request, System.currentTimeMillis())
    request
  }

  private def validateRequest(request: RecipeRequest, nowMillis: Long): Unit = {
    require(
      request.sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}"),
      "sourceId shape is invalid"
    )
    require(
      request.applicationRunId.matches(
        "run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
      ),
      "applicationRunId must be the actual Phase6 UUIDv4 run ID"
    )
    require(
      request.embeddingProfile == "bedrock-titan-v2-512",
      "only the accepted native Titan profile is supported"
    )
    require(request.modelSha256 == titanModelSha256, "native Titan descriptor hash mismatch")
    require(
      request.embeddingSettingsSha256 == titanSettingsSha256,
      "native Titan settings hash mismatch"
    )
    require(request.workerPolicySha256.matches("[0-9a-f]{64}"), "workerPolicySha256 is invalid")
    require(
      request.queueUrl.matches(
        "https://sqs\\.us-east-2\\.amazonaws\\.com/001531385091/[A-Za-z0-9_-]{1,75}\\.fifo"
      ),
      "queueUrl must target the approved Ohio account FIFO queue"
    )
    require(
      request.recipeIndexStart <= 100000 - maxSelectedDocuments,
      "recipe index range exceeds bound"
    )
    require(
      request.deadlineEpochMillis > nowMillis &&
        request.deadlineEpochMillis - nowMillis <= 15L * 60L * 1000L,
      "deadline must be a future absolute wave deadline within fifteen minutes"
    )
    require(request.maxRuntimeSeconds <= maxRuntimeSeconds, "runtime exceeds hard bound")
  }

  def readSourceProof(path: Path): Phase6SourceProof = {
    val root = exactKeys(
      readJson(path, maxControlBytes, "source proof"),
      Set(
        "evidenceRun",
        "runId",
        "bindingFileSha256",
        "relationInventorySha256",
        "artifactInventorySha256",
        "storageAuditSha256",
        "files"
      ),
      "source proof"
    )
    val filesValue = root("files") match {
      case Arr(values) => values.toVector
      case _           => throw new IllegalArgumentException("source proof files must be an array")
    }
    require(
      filesValue.nonEmpty && filesValue.size <= maxProofFiles,
      "source proof file count is outside bound"
    )
    val files = filesValue.map { value =>
      val row = exactKeys(value, Set("path", "bytes", "sha256"), "source proof file")
      InputFileDigest(
        string(row("path"), "source proof path"),
        exactLong(row("bytes"), "source proof bytes", 0L, JsonNumbers.maxExactInteger),
        digest(row("sha256"), "source proof file hash")
      )
    }
    require(files.map(_.path).distinct.size == files.size, "source proof has duplicate paths")
    require(
      files.foldLeft(0L)((sum, file) => Math.addExact(sum, file.bytes)) <= maxSourceProofBytes,
      "source proof aggregate bytes exceed bound"
    )
    Phase6SourceProof(
      string(root("evidenceRun"), "evidenceRun"),
      string(root("runId"), "source proof runId"),
      digest(root("bindingFileSha256"), "bindingFileSha256"),
      digest(root("relationInventorySha256"), "relationInventorySha256"),
      digest(root("artifactInventorySha256"), "artifactInventorySha256"),
      digest(root("storageAuditSha256"), "storageAuditSha256"),
      files
    )
  }

  def readSourceReferences(path: Path, proof: Phase6SourceProof): Map[String, SourceReference] = {
    val root = exactKeys(
      readJson(path, maxControlBytes, "source references"),
      Set("files"),
      "source references"
    )
    val rows = root("files") match {
      case Arr(values) => values.toVector
      case _ => throw new IllegalArgumentException("source references files must be an array")
    }
    require(
      rows.size == proof.files.size && rows.size <= maxProofFiles,
      "source references must bind every proof file exactly once"
    )
    val references = rows.map { value =>
      val row =
        exactKeys(value, Set("path", "uri", "versionId", "sha256", "bytes"), "source reference")
      val pathValue = string(row("path"), "source reference path")
      val reference = SourceReference(
        string(row("uri"), "source reference uri"),
        string(row("versionId"), "source reference VersionId"),
        digest(row("sha256"), "source reference hash"),
        exactLong(row("bytes"), "source reference bytes", 0L, JsonNumbers.maxExactInteger)
      )
      pathValue -> reference
    }
    require(
      references.map(_._1).distinct.size == references.size,
      "source references have duplicate paths"
    )
    val byPath = references.toMap
    require(
      byPath.keySet == proof.files.map(_.path).toSet,
      "source references do not exactly cover proof paths"
    )
    proof.files.foreach { file =>
      val ref = byPath(file.path)
      require(
        ref.sha256 == file.sha256 && ref.bytes == file.bytes,
        s"source reference differs from proof for ${file.path}"
      )
      require(ref.versionId != "null", "source reference requires a non-null VersionId")
    }
    byPath
  }

  def readSelectedIds(path: Path): Vector[String] = {
    val root = exactKeys(
      readJson(path, maxControlBytes, "selected document IDs"),
      Set("documentIds"),
      "selected document IDs"
    )
    val ids = root("documentIds") match {
      case Arr(values) => values.toVector.map(string(_, "documentId"))
      case _           => throw new IllegalArgumentException("documentIds must be an array")
    }
    require(
      ids.nonEmpty && ids.size <= maxSelectedDocuments && ids.distinct.size == ids.size,
      "selection must contain one to one hundred distinct document IDs"
    )
    ids
  }

  def sourceDatasetResolver(validated: ValidatedPhase6Run): Option[String] => Option[String] = {
    val byDataset = validated
      .relation("works")
      .rows
      .flatMap { row =>
        val sourceId = row.obj.get("source_record_id").collect { case Str(value) => value }
        val nativeId = row.obj.get("native_work_id").collect { case Str(value) => value }
        for {
          id <- sourceId
          native <- nativeId
          dataset <-
            if (native.startsWith("work:openalex:")) Some("openalex")
            else if (native.startsWith("work:crossref:")) Some("crossref")
            else None
        } yield dataset -> id
      }
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.toSet)
      .toMap
    AcceptedPhase8LicensePolicy.exactSourceResolver(byDataset)
  }

  val preparationPolicy = SemanticPreparationPolicy(
    "phase8-template-v1",
    "unicode-utf8-codepoint-v1",
    4096,
    AcceptedPhase8LicensePolicy.evidence(dblpSnapshotTermsVerified = false)
  )

  def renderRecipePackage(
      documents: Vector[PreparedSemanticDocument],
      selectedDocumentIds: Vector[String],
      sourceReferences: Map[String, SourceReference],
      sourceId: String,
      applicationRunId: String,
      queueUrl: String,
      deadlineEpochMillis: Long,
      recipeIndexStart: Int,
      workerPolicySha256: String,
      nowMillis: Long
  ): Obj = {
    require(
      selectedDocumentIds.nonEmpty && selectedDocumentIds.size <= maxSelectedDocuments &&
        selectedDocumentIds.distinct.size == selectedDocumentIds.size,
      "selected IDs must be unique and bounded"
    )
    require(
      applicationRunId.matches(
        "run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
      ),
      "applicationRunId must be a UUIDv4 Phase6 run ID"
    )
    require(
      queueUrl.matches(
        "https://sqs\\.us-east-2\\.amazonaws\\.com/001531385091/[A-Za-z0-9_-]{1,75}\\.fifo"
      ),
      "queueUrl must target the approved Ohio account FIFO queue"
    )
    require(
      applicationRunId == documents.headOption.map(_.run.runId).getOrElse(""),
      "application run ID differs from selected Phase6 source run"
    )
    require(documents.forall(_.run.runId == applicationRunId), "selected documents mix source runs")
    require(workerPolicySha256.matches("[0-9a-f]{64}"), "worker policy hash is invalid")
    require(
      recipeIndexStart >= 0 && recipeIndexStart <= 100000 - selectedDocumentIds.size,
      "recipe index range exceeds bound"
    )
    require(
      deadlineEpochMillis > nowMillis && deadlineEpochMillis - nowMillis <= 15L * 60L * 1000L,
      "deadline must be within the next fifteen minutes"
    )

    val byId = documents.map(document => document.documentId -> document).toMap
    require(byId.size == documents.size, "prepared documents have duplicate document IDs")
    val selected = selectedDocumentIds.map(id =>
      byId.getOrElse(
        id,
        throw new IllegalArgumentException(s"selected document is not eligible: $id")
      )
    )
    require(
      selected.forall(document =>
        document.textUtf8.nonEmpty &&
          new String(document.textUtf8.toArray, StandardCharsets.UTF_8).trim.nonEmpty
      ),
      "selected semantic document has no meaningful text"
    )

    val recipes = selected.zipWithIndex.map { case (document, offset) =>
      require(
        document.sourceArtifacts.nonEmpty,
        "selected document lacks source artifact provenance"
      )
      val references = document.sourceArtifacts
        .map { artifact =>
          val ref = sourceReferences.getOrElse(
            artifact.path,
            throw new IllegalArgumentException(
              s"missing exact source VersionId for ${artifact.path}"
            )
          )
          require(
            ref.sha256 == artifact.sha256 && ref.bytes == artifact.bytes,
            s"source VersionId binding differs for ${artifact.path}"
          )
          ref
        }
        .distinct
        .sortBy(_.uri)
      require(references.nonEmpty, "selected document has no version-bound source references")
      val boundDocument = document.copy(sources = references)
      val bounds = SemanticIngestionBounds(
        maxDocuments = 1,
        maxTextBytes = boundDocument.textUtf8.size.toLong,
        maxBatchDocuments = 1,
        maxBatchBytes = boundDocument.textUtf8.size.toLong,
        maxAttempts = 1,
        deadlineEpochMillis = deadlineEpochMillis,
        maxStageCalls = 1,
        perCallTimeoutMillis = 30000L
      )
      val manifest = SemanticManifest(
        manifestId = s"phase15-c-${applicationRunId}-${boundDocument.documentIdentity.take(16)}",
        run = boundDocument.run,
        documents = Vector(boundDocument),
        model = ProductionBedrockTitanV2EmbeddingProvider.modelIdentity,
        settings = ProductionBedrockTitanV2EmbeddingProvider.settingsIdentity,
        bounds = bounds
      )
      val body = SemanticChunkEnvelopeCodec.encode(sourceId, manifest, nowMillis)
      val chunkId = s"chunk:${boundDocument.documentIdentity}"
      val action = f"chunk_${offset + 1}%03d"
      val recipeIndex = recipeIndexStart + offset
      val parameters = Obj(
        "queueUrl" -> queueUrl,
        "messageBody" -> body,
        "messageGroupId" -> applicationRunId,
        "messageDeduplicationId" -> s"$applicationRunId:$chunkId"
      )
      Obj(
        "action" -> "enqueue_fifo",
        "service" -> "sqs",
        "operation" -> "SendMessage",
        "parameters" -> parameters,
        "maxCalls" -> 1,
        "maxPages" -> 1,
        "allowPageToken" -> false
      )
    }
    val chunkActions = selected.indices.map(i => Str(f"chunk_${i + 1}%03d"))
    val recipeIndices = selected.indices.map(i => Num(recipeIndexStart + i))
    val chunkSet = recipes.zipWithIndex.map { case (recipe, offset) =>
      val params = recipe("parameters")
      val envelope = ujson.read(params("messageBody").str)
      Obj(
        "chunkId" -> envelope("chunkId"),
        "body" -> params("messageBody"),
        "recipeIndex" -> (recipeIndexStart + offset),
        "parameters" -> params
      )
    }
    val chunkSetSha256 = CanonicalJson.sha256(Arr.from(chunkSet))
    val actions = Obj.from(chunkActions.map(action => action.str -> Str("enqueue_fifo")))
    val bindings = Obj(
      "embeddingProfile" -> "bedrock-titan-v2-512",
      "modelArtifactKind" -> "descriptor",
      "modelSha256" -> titanModelSha256,
      "embeddingSettingsSha256" -> titanSettingsSha256,
      "chunkSetSha256" -> chunkSetSha256,
      "workerPolicySha256" -> workerPolicySha256
    )
    val plan = Obj(
      "chunkCount" -> selected.size,
      "chunkSetSha256" -> chunkSetSha256,
      "workerPolicySha256" -> workerPolicySha256,
      "chunkActions" -> Arr.from(chunkActions),
      "chunkRecipeIndices" -> Arr.from(recipeIndices)
    )
    val totalEnvelopeBytes = recipes
      .map(recipe =>
        recipe("parameters")("messageBody").str.getBytes(StandardCharsets.UTF_8).length.toLong
      )
      .sum
    val result = Obj(
      "schema" -> outputSchema,
      "status" -> "LOCAL_RECIPES_PREPARED_NO_SEND",
      "sourceRunId" -> applicationRunId,
      "sourceId" -> sourceId,
      "embeddingModelSha256" -> titanModelSha256,
      "embeddingSettingsSha256" -> titanSettingsSha256,
      "embeddingVersionSha256" -> titanVersionSha256,
      "selectedChunkCount" -> selected.size,
      "maxOutstandingMessages" -> selected.size,
      "waveDeadlineEpochMillis" -> Num(deadlineEpochMillis.toDouble),
      "sourceReferenceCount" -> selected.flatMap(_.sourceArtifacts).distinct.size,
      "totalEnvelopeBytes" -> Num(totalEnvelopeBytes.toDouble),
      "chunkSetSha256" -> chunkSetSha256,
      "actions" -> actions,
      "bindings" -> bindings,
      "planChunkFields" -> plan,
      "recipes" -> Arr.from(recipes)
    )
    val encoded = CanonicalJson.render(result).getBytes(StandardCharsets.UTF_8)
    require(encoded.length <= maxOutputBytes, "recipe package exceeds output byte bound")
    result
  }

  def generate(request: RecipeRequest, nowMillis: Long = System.currentTimeMillis()): Obj = {
    validateRequest(request, nowMillis)
    val started = System.nanoTime()
    val proof = readSourceProof(request.sourceProofPath)
    require(
      proof.runId == request.applicationRunId,
      "source proof run differs from application run"
    )
    val preparation = prepareCanonicalPhase6(
      request.fixturePath,
      request.fixtureSha256,
      proof,
      request.sourceArtifactRoot
    )
    val validated = preparation.validated
    require(
      validated.run.runId == request.applicationRunId,
      "validated Phase6 run differs from application run"
    )
    validatePreparationInventory(
      request.preparationInventoryPath,
      request.preparationInventorySha256,
      preparation,
      request.fixtureSha256,
      request.sourceProofPath
    )
    val sourceReferences = readSourceReferences(request.sourceReferencesPath, proof)
    val selectedIds = readSelectedIds(request.selectedDocumentIdsPath)
    val eligibleIds = preparation.result.documents.map(_.documentId).toSet
    require(
      selectedIds.forall(eligibleIds),
      "selected wave includes a document absent from the canonical preparation inventory"
    )
    val output = renderRecipePackage(
      preparation.result.documents,
      selectedIds,
      sourceReferences,
      request.sourceId,
      request.applicationRunId,
      request.queueUrl,
      request.deadlineEpochMillis,
      request.recipeIndexStart,
      request.workerPolicySha256,
      nowMillis
    )
    output("preparedCorpusChunkCount") = Num(preparation.result.documents.size)
    output("preparationInventorySha256") = Str(request.preparationInventorySha256)
    require(
      (System.nanoTime() - started) / 1000000000L <= request.maxRuntimeSeconds,
      "recipe generation exceeded runtime bound"
    )
    val bytes = CanonicalJson.render(output).getBytes(StandardCharsets.UTF_8)
    require(bytes.length <= maxOutputBytes, "recipe package exceeds output byte bound")
    Files.write(
      request.outputPath,
      bytes,
      StandardOpenOption.CREATE_NEW,
      StandardOpenOption.WRITE
    )
    output
  }

  private def usage: String =
    "Usage: NativeSemanticRecipeMain prepare --request <absolute-path> | generate --request <absolute-path> | --help"

  def main(args: Array[String]): Unit = {
    try {
      if (args.toVector == Vector("--help")) {
        println(usage)
      } else if (args.length == 3 && args(0) == "prepare" && args(1) == "--request") {
        val path = Path.of(args(2))
        require(path.isAbsolute, "request path must be absolute")
        val output = prepare(readPreparationRequest(path))
        println(
          ujson.write(
            Obj(
              "status" -> output("status"),
              "sourceRunId" -> output("sourceRunId"),
              "acceptedSourceRowCount" -> output("acceptedSourceRowCount"),
              "renderedChunkCount" -> output("renderedChunkCount"),
              "additionalChunksFromFanout" -> output("additionalChunksFromFanout")
            )
          )
        )
      } else if (args.length == 3 && args(0) == "generate" && args(1) == "--request") {
        val path = Path.of(args(2))
        require(path.isAbsolute, "request path must be absolute")
        val output = generate(readRequest(path))
        println(
          ujson.write(
            Obj(
              "status" -> output("status"),
              "sourceRunId" -> output("sourceRunId"),
              "chunkCount" -> output("planChunkFields")("chunkCount"),
              "chunkSetSha256" -> output("chunkSetSha256"),
              "totalEnvelopeBytes" -> output("totalEnvelopeBytes")
            )
          )
        )
      } else {
        System.err.println(usage)
        sys.exit(2)
      }
    } catch {
      case NonFatal(error) =>
        System.err.println(
          "ERROR: " + Option(error.getMessage).getOrElse("recipe_generation_failed")
        )
        sys.exit(2)
    }
  }
}
