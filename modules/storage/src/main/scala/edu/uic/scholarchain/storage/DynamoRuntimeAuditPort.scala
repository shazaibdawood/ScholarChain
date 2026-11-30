package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.RuntimeAuditRecord
import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal
import upickle.default.{read => decode, write}
import ujson.*

/** Durable audit records in the permanent ArtifactRegistry head. A successful append includes an
  * exact strongly-consistent readback, including resolution of a timed-out conditional write.
  */
final class DynamoRuntimeAuditPort(
    transport: DynamoTransport,
    provenance: RunProvenance,
    maxSerializedItemBytes: Int = 240 * 1024
) extends RuntimeAuditPort {
  require(transport != null && maxSerializedItemBytes > 0 && maxSerializedItemBytes < 250 * 1024)
  private val table = DdbTable.ArtifactRegistry
  private val recordType = "runtime-audit"

  private def item(id: String, digest: String, bytes: Array[Byte]): DdbItem = {
    val raw = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    val record = Obj(
      "artifactType" -> recordType,
      "fingerprint" -> digest,
      "sourceReferences" -> Arr(),
      "producerRow" -> Obj("recordId" -> id, "recordJson" -> raw)
    )
    val payload = DdbPayloadSchema.payload(table, recordType, provenance, record)
    val sk = s"runtime-audit#$id"
    DdbItem(
      table,
      provenance.runId,
      sk,
      payload,
      DdbItem.fingerprint(table, provenance.runId, sk, payload, None)
    )
  }

  private def readItem(id: String): Option[DdbItem] =
    transport.getItem(DdbWire.getItem(table, provenance.runId, s"runtime-audit#$id")).map { raw =>
      require(raw.isInstanceOf[Obj], "invalid Dynamo audit readback")
      val payload = raw("payload")
      val hash = raw("content_hash").str
      val key = raw(table.sortKey).str
      val pk = raw(table.partitionKey).str
      require(pk == provenance.runId && key == s"runtime-audit#$id", "audit key binding mismatch")
      val result = DdbItem(table, pk, key, payload, hash)
      DdbPayloadSchema.validate(result)
      require(
        DdbItem.fingerprint(table, pk, key, payload, None) == hash,
        "audit content hash mismatch"
      )
      require(payload("recordType").str == recordType, "audit record type mismatch")
      result
    }

  private def exact(id: String, digest: String, bytes: Array[Byte]): Option[RuntimeAuditRecord] =
    readItem(id).flatMap { found =>
      val expected = item(id, digest, bytes)
      if found.contentHash != expected.contentHash || found.payload != expected.payload then None
      else {
        val producer = found.payload("record")("producerRow")
        val record = decode[RuntimeAuditRecord](write(producer("recordJson")))
        require(record.provenance.runId == provenance.runId, "audit run binding mismatch")
        Some(record)
      }
    }

  def append(record: RuntimeAuditRecord): Either[StorageFailure, AuditReceipt] = {
    var mutationAttempted = false
    try {
      require(record.provenance.runId == provenance.runId, "audit run differs from configured run")
      val bytes = write(record).getBytes(StandardCharsets.UTF_8)
      val digest = Hashing.sha256(bytes)
      val id = Hashing.sha256(
        s"runtime-audit\u0000${provenance.runId}\u0000${record.queryId}\u0000${record.requestId}\u0000${record.traceId}"
      )
      val candidate = item(id, digest, bytes)
      require(
        DdbWire.serializedItemBytes(candidate) <= maxSerializedItemBytes,
        "audit item exceeds capacity"
      )
      val request = DdbWire.putItem(candidate)
      mutationAttempted = true
      try transport.putItem(request)
      catch {
        case interrupted: InterruptedException =>
          Thread.currentThread().interrupt()
          throw interrupted
        case NonFatal(_) => ()
      }
      exact(id, digest, bytes) match {
        case Some(_) => Right(AuditReceipt(id, digest, bytes.length.toLong))
        case None    =>
          Left(
            StorageFailure(
              "AuditWriteUncertain",
              "audit persistence could not be verified",
              false,
              outcomeUncertain = true
            )
          )
      }
    } catch {
      case interrupted: InterruptedException =>
        Thread.currentThread().interrupt()
        throw interrupted
      case NonFatal(_) if mutationAttempted =>
        Left(
          StorageFailure(
            "AuditWriteUncertain",
            "audit persistence could not be verified",
            false,
            outcomeUncertain = true
          )
        )
      case NonFatal(_) =>
        Left(StorageFailure("AuditWriteFailed", "audit persistence failed", false))
    }
  }

  def read(receipt: AuditReceipt): Either[StorageFailure, RuntimeAuditRecord] =
    try {
      val found = readItem(receipt.recordId).getOrElse(
        throw new IllegalArgumentException("audit record missing")
      )
      val json = found.payload("record")("producerRow")("recordJson")
      val record = decode[RuntimeAuditRecord](write(json))
      val bytes = write(record).getBytes(StandardCharsets.UTF_8)
      require(
        bytes.length.toLong == receipt.bytes && Hashing.sha256(bytes) == receipt.sha256,
        "audit receipt differs from retained record"
      )
      require(record.provenance.runId == provenance.runId, "audit run binding mismatch")
      Right(record)
    } catch {
      case interrupted: InterruptedException =>
        Thread.currentThread().interrupt()
        throw interrupted
      case NonFatal(_) => Left(StorageFailure("AuditReadFailed", "audit readback failed", false))
    }
}
