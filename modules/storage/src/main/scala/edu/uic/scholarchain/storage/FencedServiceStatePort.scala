package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.time.Instant
import ujson.Value

/** Stable, non-secret keys for a retained production reservation. The full idempotency digest is
  * persisted in the head and checked on every lookup to fail closed on collisions.
  */
final case class ProductionJobIdentity(
    jobId: String,
    queryId: String,
    headKey: String,
    keyDigest: String
)

object ProductionJobIdentity {
  def from(callerId: String, operation: String, idempotencyKey: String): ProductionJobIdentity = {
    require(Vector(callerId, operation, idempotencyKey).forall(validPart))
    val digest = Hashing.sha256(s"$callerId\u0000$operation\u0000$idempotencyKey")
    val uuid =
      s"${digest.take(8)}-${digest.slice(8, 12)}-4${digest.slice(13, 16)}-a${digest.slice(17, 20)}-${digest.slice(20, 32)}"
    ProductionJobIdentity(s"job-$uuid", s"query:production:$digest", s"$callerId#$uuid", digest)
  }
  def fromDigest(keyDigest: String): ProductionJobIdentity = {
    require(keyDigest.matches("[0-9a-f]{64}"))
    val uuid =
      s"${keyDigest.take(8)}-${keyDigest.slice(8, 12)}-4${keyDigest.slice(13, 16)}-a${keyDigest.slice(17, 20)}-${keyDigest.slice(20, 32)}"
    ProductionJobIdentity(s"job-$uuid", s"query:production:$keyDigest", s"#$uuid", keyDigest)
  }
  private def validPart(value: String): Boolean =
    value.nonEmpty && value.length <= 256 && !value.exists(_.isControl)
}

final case class FencedClaim(
    reservation: ServiceReservation,
    workerId: String,
    fencingToken: Long,
    leaseUntil: Instant,
    requestJson: Value = ujson.Null
)
enum FencedWriteResult {
  case Updated(value: FencedClaim)
  case Conflict
  case Missing
  case Uncertain
  case Capacity
  case Failed
}

/** All worker transitions carry the monotonically increasing fencing token. Implementations must
  * retain reservation heads permanently and must never use QuerySession TTL as authority.
  */
trait FencedServiceStatePort extends ServiceStatePort {
  def enqueue(
      callerId: String,
      operation: String,
      idempotencyKey: String,
      requestDigest: String,
      requestJson: Value,
      now: Instant,
      expiresAt: Instant,
      deadlineAt: Instant
  ): ReserveResult
  def claim(
      callerId: String,
      jobId: String,
      workerId: String,
      now: Instant,
      leaseUntil: Instant
  ): Either[StorageFailure, Option[FencedClaim]]
  def renew(
      callerId: String,
      jobId: String,
      workerId: String,
      token: Long,
      now: Instant,
      leaseUntil: Instant
  ): FencedWriteResult
  def finish(
      callerId: String,
      jobId: String,
      workerId: String,
      token: Long,
      now: Instant,
      completion: StoredCompletion
  ): FencedWriteResult
  def fail(
      callerId: String,
      jobId: String,
      workerId: String,
      token: Long,
      now: Instant,
      code: String
  ): FencedWriteResult
  def cancel(callerId: String, jobId: String, now: Instant): FencedWriteResult
  def reconcile(
      callerId: String,
      jobId: String,
      now: Instant
  ): Either[StorageFailure, Option[ServiceReservation]]
}

private[storage] object RetainedHeadEncoding {
  val maxRequestBytes = 256 * 1024
  def requestDigest(json: Value): String = {
    val bytes = CanonicalJson.render(json).getBytes(StandardCharsets.UTF_8)
    require(
      bytes.nonEmpty && bytes.length <= maxRequestBytes,
      "request payload exceeds retained-head cap"
    )
    Hashing.sha256(bytes)
  }
}
