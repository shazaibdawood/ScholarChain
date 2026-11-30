package edu.uic.scholarchain.storage

import ujson.*
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/** Cross-module Phase 8 contracts. RAG prepares licensed, provenance-bearing text; storage owns
  * embedding/cache, immutable text persistence, vector writes and retrieval readback.
  */
final case class EmbeddingModelIdentity(
    provider: String,
    modelId: String,
    revision: String,
    artifactSha256: String,
    licenseId: String,
    dimension: Int,
    artifactKind: String = "weights"
) {
  require(provider.nonEmpty && modelId.nonEmpty && revision.nonEmpty && licenseId.nonEmpty)
  require(artifactSha256.matches("[0-9a-f]{64}") && dimension > 0 && dimension <= 4096)
  require(Set("weights", "descriptor").contains(artifactKind))
  def version(settings: EmbeddingSettingsIdentity): String = {
    val identity = ujson.Obj(
      "provider" -> provider,
      "modelId" -> modelId,
      "revision" -> revision,
      "artifactSha256" -> artifactSha256,
      "licenseId" -> licenseId,
      "dimension" -> dimension,
      "normalization" -> settings.normalization,
      "pooling" -> settings.pooling,
      "inputLimitTokens" -> settings.inputLimitTokens,
      "chunkerVersion" -> settings.chunkerVersion,
      "templateVersion" -> settings.templateVersion,
      "settingsHash" -> settings.settingsHash
    )
    if (artifactKind != "weights") identity("artifactKind") = artifactKind
    Hashing.sha256(CanonicalJson.render(identity))
  }
}

/** Every setting that can change output is explicit and participates in cache identity. */
final case class EmbeddingSettingsIdentity(
    normalization: String,
    pooling: String,
    inputLimitTokens: Int,
    chunkerVersion: String,
    templateVersion: String,
    settingsHash: String
) {
  require(normalization.nonEmpty && pooling.nonEmpty && inputLimitTokens > 0)
  require(chunkerVersion.nonEmpty && templateVersion.nonEmpty)
  require(settingsHash.matches("[0-9a-f]{64}"))
}

/** Exact, UTF-8 source text and semantic identity supplied by the RAG document renderer. */
final case class PreparedSemanticDocument(
    index: String,
    documentId: String,
    entityId: String,
    textUtf8: Vector[Byte],
    sourceDataset: String,
    documentType: String,
    windowLabel: Option[String],
    windowStartYear: Option[Int],
    windowEndYear: Option[Int],
    topicId: Option[String],
    institutionId: Option[String],
    researcherId: Option[String],
    communityId: Option[String],
    run: RunProvenance,
    sources: Vector[SourceReference],
    templateVersion: String = "unspecified",
    chunkerVersion: String = "unspecified",
    chunkOrdinal: Int = 0,
    sourceArtifacts: Vector[InputFileDigest] = Vector.empty,
    licenseEvidence: Vector[String] = Vector.empty
) {
  require(index.nonEmpty && documentId.nonEmpty && entityId.nonEmpty)
  require(sourceDataset.nonEmpty && documentType.nonEmpty && textUtf8.nonEmpty)
  require(
    try { StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(textUtf8.toArray)); true }
    catch { case _: java.nio.charset.CharacterCodingException => false },
    "semantic document text must be valid UTF-8"
  )
  require(templateVersion.nonEmpty && chunkerVersion.nonEmpty && chunkOrdinal >= 0)
  require(sourceArtifacts.distinct == sourceArtifacts && licenseEvidence.forall(_.nonEmpty))
  require(windowStartYear.isEmpty == windowEndYear.isEmpty)
  require(windowStartYear.zip(windowEndYear).forall { case (a, b) => a <= b })
  require(run.windowStart == windowStartYear && run.windowEnd == windowEndYear)
  def textHash: String = Hashing.sha256(textUtf8.toArray)

  /** Stable per-document identity keeps repeated equal-text chunks at separate positions distinct.
    */
  def documentIdentity: String = Hashing.sha256(
    CanonicalJson.render(
      ujson.Obj(
        "documentId" -> documentId,
        "index" -> index,
        "entityId" -> entityId,
        "sourceDataset" -> sourceDataset,
        "documentType" -> documentType,
        "windowLabel" -> windowLabel.map(ujson.Str(_)).getOrElse(ujson.Null),
        "windowStartYear" -> windowStartYear.map(ujson.Num(_)).getOrElse(ujson.Null),
        "windowEndYear" -> windowEndYear.map(ujson.Num(_)).getOrElse(ujson.Null),
        "topicId" -> topicId.map(ujson.Str(_)).getOrElse(ujson.Null),
        "institutionId" -> institutionId.map(ujson.Str(_)).getOrElse(ujson.Null),
        "researcherId" -> researcherId.map(ujson.Str(_)).getOrElse(ujson.Null),
        "communityId" -> communityId.map(ujson.Str(_)).getOrElse(ujson.Null),
        "run" -> Obj(
          "runId" -> run.runId,
          "sourceSnapshot" -> run.sourceSnapshot,
          "policyVersion" -> run.policyVersion,
          "windowLabel" -> run.windowLabel.map(ujson.Str(_)).getOrElse(ujson.Null),
          "windowStart" -> run.windowStart.map(ujson.Num(_)).getOrElse(ujson.Null),
          "windowEnd" -> run.windowEnd.map(ujson.Num(_)).getOrElse(ujson.Null),
          "sourceHash" -> run.sourceHash,
          "identityResolutionHash" -> run.identityResolutionHash,
          "policyHash" -> run.policyHash,
          "codeHash" -> run.codeHash,
          "buildHash" -> run.buildHash
        ),
        "sources" -> ujson.Arr.from(sources.map(NeptuneManifestJson.source)),
        "templateVersion" -> templateVersion,
        "chunkerVersion" -> chunkerVersion,
        "chunkOrdinal" -> chunkOrdinal,
        "sourceArtifacts" -> ujson.Arr.from(
          sourceArtifacts.map(a =>
            ujson.Obj(
              "path" -> a.path,
              "bytes" -> JsonNumbers.exactLong(a.bytes),
              "sha256" -> a.sha256
            )
          )
        ),
        "licenseEvidence" -> ujson.Arr.from(licenseEvidence.sorted)
      )
    )
  )
}

final case class EmbeddingInput(textUtf8: Vector[Byte], textHash: String)
final case class EmbeddedVector(textHash: String, values: Vector[Float])

trait EmbeddingProvider {
  def model: EmbeddingModelIdentity
  def settings: EmbeddingSettingsIdentity
  def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector]
}

final case class EmbeddingCacheKey(
    textHash: String,
    model: EmbeddingModelIdentity,
    settings: EmbeddingSettingsIdentity
)
trait EmbeddingCache {
  def get(key: EmbeddingCacheKey): Option[Vector[Float]]
  def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit
}

trait AuthoritativeTextStore {
  def persist(document: PreparedSemanticDocument): SourceReference
  def readExact(reference: SourceReference): Vector[Byte]
}

/** Bounds apply before dispatch; retries and deadlines are per manifest execution. */
final case class SemanticIngestionBounds(
    maxDocuments: Int,
    maxTextBytes: Long,
    maxBatchDocuments: Int,
    maxBatchBytes: Long,
    maxAttempts: Int,
    deadlineEpochMillis: Long,
    maxStageCalls: Int = 50000,
    perCallTimeoutMillis: Long = 30000
) {
  require(maxDocuments > 0 && maxTextBytes > 0 && maxBatchDocuments > 0 && maxBatchBytes > 0)
  require(maxAttempts > 0 && maxAttempts <= 5 && deadlineEpochMillis > 0)
  require(maxStageCalls > 0 && perCallTimeoutMillis > 0)
}

final case class SemanticManifest(
    manifestId: String,
    run: RunProvenance,
    documents: Vector[PreparedSemanticDocument],
    model: EmbeddingModelIdentity,
    settings: EmbeddingSettingsIdentity,
    bounds: SemanticIngestionBounds
) {
  require(manifestId.nonEmpty && documents.forall(_.run == run))
  require(
    documents.forall(d =>
      d.templateVersion == settings.templateVersion && d.chunkerVersion == settings.chunkerVersion
    ),
    "document template/chunker versions differ from embedding settings identity"
  )
}

enum SemanticOutcome {
  case Completed, SkippedUnchanged, RejectedPermanent, FailedTransient, OutcomeUncertain
}
final case class SemanticDocumentResult(
    documentId: String,
    outcome: SemanticOutcome,
    attempts: Int,
    text: Option[SourceReference],
    vectorIndex: String,
    vectorKey: Option[String],
    detail: Option[String],
    retries: Int = 0,
    failureCodes: Vector[String] = Vector.empty
)
final case class SemanticIngestionReport(
    manifestId: String,
    attempted: Int,
    completed: Int,
    skipped: Int,
    rejected: Int,
    unresolved: Int,
    retries: Int,
    results: Vector[SemanticDocumentResult]
)

trait SemanticManifestIngester {
  def ingest(manifest: SemanticManifest): SemanticIngestionReport
}

/** Query vectors use the configured index/model identity and return the exact S3 source pointer. */
final case class SemanticQuery(
    index: String,
    vector: Vector[Float],
    k: Int,
    filter: VectorFilter,
    expectedModel: EmbeddingModelIdentity,
    expectedSettings: EmbeddingSettingsIdentity
)
final case class SemanticHit(
    key: String,
    distance: Double,
    metadata: Value,
    sourceText: SourceReference
)
trait SemanticRetriever {
  def retrieve(query: SemanticQuery): Vector[SemanticHit]
  def readText(hit: SemanticHit): Vector[Byte]
}
