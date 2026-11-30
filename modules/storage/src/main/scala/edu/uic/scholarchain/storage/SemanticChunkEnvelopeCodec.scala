package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import ujson.*

/** Producer-side encoding for the strict SQS semantic-chunk envelope. It carries a complete
  * prepared manifest; callers supply provenance and text, while storage derives only stable IDs and
  * integrity bindings.
  */
object SemanticChunkEnvelopeCodec {
  val schema = "scholarchain.semantic-chunk.v1"
  val maxEnvelopeBytes = 64 * 1024
  val maxManifestBytes = 48 * 1024

  def encode(
      sourceId: String,
      manifest: SemanticManifest,
      nowMillis: Long = System.currentTimeMillis()
  ): String = {
    require(sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}"))
    require(manifest.documents.size == 1, "semantic chunk envelope requires exactly one document")
    require(manifest.run.runId.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"))
    val bounds = manifest.bounds
    require(bounds.maxDocuments == 1 && bounds.maxBatchDocuments == 1)
    require(bounds.maxTextBytes <= maxManifestBytes && bounds.maxBatchBytes <= maxManifestBytes)
    require(bounds.maxAttempts <= 5 && bounds.maxStageCalls <= 256)
    require(bounds.perCallTimeoutMillis <= 30000L)
    require(
      bounds.deadlineEpochMillis > nowMillis && bounds.deadlineEpochMillis - nowMillis <= 15L * 60L * 1000L
    )
    val manifestBytes = SemanticManifestCodec.encode(manifest, maxManifestBytes)
    val manifestText = StandardCharsets.UTF_8
      .newDecoder()
      .decode(java.nio.ByteBuffer.wrap(manifestBytes))
      .toString
    val document = manifest.documents.head
    val envelope = Obj(
      "schema" -> schema,
      "sourceId" -> sourceId,
      "runId" -> manifest.run.runId,
      "chunkId" -> s"chunk:${document.documentIdentity}",
      "manifestSha256" -> Hashing.sha256(manifestBytes),
      "manifest" -> manifestText,
      "infraGate" -> Obj("productionReady" -> true)
    )
    val encoded = ujson.write(envelope)
    require(encoded.getBytes(StandardCharsets.UTF_8).length <= maxEnvelopeBytes)
    encoded
  }
}
