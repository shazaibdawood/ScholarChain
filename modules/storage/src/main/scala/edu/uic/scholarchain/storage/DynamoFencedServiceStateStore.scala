package edu.uic.scholarchain.storage

import java.time.Instant
import ujson.*

/** DynamoDB-backed permanent service heads. Every mutation is one conditional replacement on the
  * content hash observed by a strongly consistent read; the full reservation identity remains in
  * the typed ArtifactRegistry v1 payload so truncated-key collisions fail closed.
  */
final class DynamoFencedServiceStateStore(
    transport: DynamoTransport,
    provenance: RunProvenance,
    maxSerializedItemBytes: Int = 250 * 1024,
    expectedRuntimeBindingSha256: Option[String] = None
) extends FencedServiceStatePort {
  require(maxSerializedItemBytes > 0 && maxSerializedItemBytes < 400 * 1024)
  require(expectedRuntimeBindingSha256.forall(_.matches("[0-9a-f]{64}")))

  private val table = DdbTable.ArtifactRegistry
  private val recordType = "production-service-job"
  private val maxEvidencePages = 32
  private val maxEvidencePageSize = 100

  private final case class Head(
      identity: ProductionJobIdentity,
      reservation: ServiceReservation,
      requestJson: Value,
      revision: Long,
      workerId: Option[String],
      token: Long,
      leaseUntil: Option[Instant]
  )
  private final case class Loaded(
      head: Head,
      item: DdbItem,
      provenance: Value,
      runtimeBindingSha256: Option[String]
  )

  private def jobSuffix(jobId: String): String = {
    require(jobId.matches("job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-a[0-9a-f]{3}-[0-9a-f]{12}"))
    jobId.stripPrefix("job-")
  }
  private def sortKey(jobId: String): String = s"job#${jobSuffix(jobId)}"
  private def stateName(s: StoredJobState): String = s.toString.toUpperCase(java.util.Locale.ROOT)
  private def decodeState(s: String): StoredJobState = s match {
    case "QUEUED"    => StoredJobState.Queued
    case "RUNNING"   => StoredJobState.Running
    case "SUCCEEDED" => StoredJobState.Succeeded
    case "FAILED"    => StoredJobState.Failed
    case "UNCERTAIN" => StoredJobState.Uncertain
    case _           => throw new IllegalArgumentException("unknown retained job state")
  }
  private def completionJson(c: Option[StoredCompletion]): Value = c match {
    case None    => Null
    case Some(v) => Obj("result" -> v.result, "evidence" -> Obj.from(v.evidence))
  }
  private def decodeCompletion(v: Value): Option[StoredCompletion] = v match {
    case Null   => None
    case o: Obj =>
      require(o.obj.keySet == Set("result", "evidence") && o("evidence").isInstanceOf[Obj])
      Some(StoredCompletion(o("result"), o("evidence").obj.toMap))
    case _ => throw new IllegalArgumentException("invalid completion payload")
  }
  private def producer(h: Head): Value = {
    val r = h.reservation
    Obj(
      "callerId" -> r.callerId,
      "operation" -> r.operation,
      "keyDigest" -> h.identity.keyDigest,
      "requestDigest" -> r.requestDigest,
      "requestJson" -> h.requestJson,
      "queryId" -> r.queryId,
      "jobId" -> r.jobId,
      "state" -> stateName(r.state),
      "createdAt" -> r.createdAt.toString,
      "updatedAt" -> r.updatedAt.toString,
      "expiresAt" -> r.expiresAt.toString,
      "deadlineAt" -> r.deadlineAt.map(x => Str(x.toString)).getOrElse(Null),
      "completion" -> completionJson(r.completion),
      "stage" -> r.stage.map(Str(_)).getOrElse(Null),
      "errorCode" -> r.errorCode.map(Str(_)).getOrElse(Null),
      "revision" -> JsonNumbers.exactLong(h.revision),
      "workerId" -> h.workerId.map(Str(_)).getOrElse(Null),
      "fencingToken" -> JsonNumbers.exactLong(h.token),
      "leaseUntil" -> h.leaseUntil.map(x => Str(x.toString)).getOrElse(Null),
      "runtimeBindingSha256" -> expectedRuntimeBindingSha256.map(Str(_)).getOrElse(Null)
    )
  }
  private def item(h: Head): DdbItem = {
    val fingerprint = Hashing.sha256(
      s"${h.reservation.callerId}\u0000${h.identity.keyDigest}\u0000${h.reservation.requestDigest}"
    )
    val sourceReferences = Arr()
    val record = Obj(
      "artifactType" -> recordType,
      "fingerprint" -> fingerprint,
      "sourceReferences" -> sourceReferences,
      "producerRow" -> producer(h)
    )
    val payload = DdbPayloadSchema.payload(table, recordType, provenance, record)
    DdbItem(
      table,
      h.reservation.callerId,
      sortKey(h.reservation.jobId),
      payload,
      DdbItem.fingerprint(
        table,
        h.reservation.callerId,
        sortKey(h.reservation.jobId),
        payload,
        None
      )
    )
  }
  private def attr(v: Value, field: String): Value = v.obj.getOrElse(field, Null) match {
    case o: Obj if o.obj.size == 1 =>
      if (o.obj.contains("S")) Str(o("S").str)
      else if (o.obj.contains("N")) Num(o("N").str.toDouble)
      else if (o.obj.contains("NULL")) Null
      else if (o.obj.contains("BOOL")) Bool(o("BOOL").bool)
      else if (o.obj.contains("M")) Obj.from(o("M").obj.toVector.map((k, x) => k -> decoded(x)))
      else if (o.obj.contains("L")) Arr.from(o("L").arr.map(decoded))
      else throw new IllegalArgumentException("unsupported Dynamo attribute")
    case other => decoded(other)
  }
  private def decoded(v: Value): Value = v match {
    case o: Obj if o.obj.size == 1 =>
      if (o.obj.contains("S")) Str(o("S").str)
      else if (o.obj.contains("N")) Num(o("N").str.toDouble)
      else if (o.obj.contains("NULL")) Null
      else if (o.obj.contains("BOOL")) Bool(o("BOOL").bool)
      else if (o.obj.contains("M")) Obj.from(o("M").obj.toVector.map((k, x) => k -> decoded(x)))
      else if (o.obj.contains("L")) Arr.from(o("L").arr.map(decoded))
      else o
    case x => x
  }
  private def decode(
      raw: Value,
      callerId: String,
      expectedJob: Option[String] = None,
      enforceContext: Boolean = true
  ): Loaded = {
    val payload = attr(raw, "payload")
    val contentHash = attr(raw, "content_hash").str
    val pk = attr(raw, table.partitionKey).str
    val sk = attr(raw, table.sortKey).str
    require(pk == callerId && sk.startsWith("job#"), "service head key mismatch")
    val itemValue = DdbItem(table, pk, sk, payload, contentHash)
    DdbPayloadSchema.validate(itemValue)
    require(payload("recordType").str == recordType)
    val p = payload("record")("producerRow")
    val storedRuntimeBinding = p.obj.get("runtimeBindingSha256") match {
      case None | Some(Null)                                 => None
      case Some(Str(value)) if value.matches("[0-9a-f]{64}") => Some(value)
      case _ => throw new IllegalArgumentException("invalid retained runtime binding")
    }
    require(p("callerId").str == callerId)
    val keyDigest = p("keyDigest").str
    val identity = ProductionJobIdentity.fromDigest(keyDigest)
    val jobId = p("jobId").str
    require(identity.jobId == jobId && sk == sortKey(jobId))
    require(identity.queryId == p("queryId").str)
    require(expectedJob.forall(_ == jobId))
    val deadline = p("deadlineAt") match {
      case Null   => None
      case Str(s) => Some(Instant.parse(s))
      case _      => throw new IllegalArgumentException("invalid deadline")
    }
    val reservation = ServiceReservation(
      callerId,
      p("operation").str,
      p("requestDigest").str,
      p("queryId").str,
      jobId,
      decodeState(p("state").str),
      Instant.parse(p("createdAt").str),
      Instant.parse(p("updatedAt").str),
      Instant.parse(p("expiresAt").str),
      decodeCompletion(p("completion")),
      deadline,
      p("stage") match {
        case Null => None; case Str(s) => Some(s);
        case _    => throw new IllegalArgumentException("invalid stage")
      },
      p("errorCode") match {
        case Null => None; case Str(s) => Some(s);
        case _    => throw new IllegalArgumentException("invalid error code")
      }
    )
    val worker = p("workerId") match {
      case Null => None; case Str(s) => Some(s);
      case _    => throw new IllegalArgumentException("invalid worker")
    }
    val lease = p("leaseUntil") match {
      case Null => None; case Str(s) => Some(Instant.parse(s));
      case _    => throw new IllegalArgumentException("invalid lease")
    }
    val request = p("requestJson")
    val legacy =
      request.objOpt.flatMap(_.get("legacyRequestDigest")).contains(Str(reservation.requestDigest))
    require(
      legacy || RetainedHeadEncoding.requestDigest(request) == reservation.requestDigest,
      "retained request digest mismatch"
    )
    val revision = p("revision").num.toLong
    val token = p("fencingToken").num.toLong
    require(revision >= 0 && token >= 0)
    val headProvenance = payload("provenance")
    // A caller with another source/policy/code/build binding cannot reinterpret or mutate a
    // retained head. Strict point reads (including terminal heads) remain on their original
    // binding. Partition evidence scans may structurally validate and skip a foreign head, but
    // never return its completion or rewrite it.
    if (
      enforceContext && (headProvenance != ContractJson.provenance(
        provenance
      ) || storedRuntimeBinding != expectedRuntimeBindingSha256)
    )
      throw StorageFailure(
        "PermanentSourceBindingMismatch",
        "retained service head is bound to another runtime",
        false
      )
    Loaded(
      Head(identity, reservation, request, revision, worker, token, lease),
      itemValue,
      headProvenance,
      storedRuntimeBinding
    )
  }
  private def get(callerId: String, jobId: String): Option[Loaded] =
    transport
      .getItem(DdbWire.getItem(table, callerId, sortKey(jobId)))
      .map(decode(_, callerId, Some(jobId)))
  private def same(observed: DdbItem, h: Head): Boolean = {
    val candidate = item(h)
    observed.contentHash == candidate.contentHash && observed.payload == candidate.payload
  }
  private def conditionalConflict(e: Throwable): Boolean = e match {
    case sf: StorageFailure =>
      DdbFailureKind.classify(sf.code) == DdbFailureKind.ConditionalConflict
    case _ => false
  }
  private def cas(next: Head, expected: Option[String]): FencedWriteResult = {
    val persisted =
      expected.fold(next)(hash => next.copy(revision = Math.addExact(next.revision, 1L)))
    val candidate = item(persisted)
    if (DdbWire.serializedItemBytes(candidate) > maxSerializedItemBytes)
      return FencedWriteResult.Capacity
    val request = DdbWire.putItem(candidate)
    expected match {
      case Some(hash) =>
        request("ConditionExpression") = "#observed = :observed"
        request("ExpressionAttributeNames") = Obj("#observed" -> "content_hash")
        request("ExpressionAttributeValues") = Obj(":observed" -> Obj("S" -> hash))
      case None => ()
    }
    try {
      transport.putItem(request)
      FencedWriteResult.Updated(toClaim(persisted))
    } catch {
      case e if conditionalConflict(e) =>
        val observed = try get(next.reservation.callerId, next.reservation.jobId)
        catch { case _: Exception => None }
        observed match {
          case Some(v) if same(v.item, persisted) =>
            if expected.isEmpty then FencedWriteResult.Conflict
            else FencedWriteResult.Updated(toClaim(v.head))
          case Some(_) => FencedWriteResult.Conflict
          case None    => FencedWriteResult.Conflict
        }
      case _: Exception =>
        val observed = try get(next.reservation.callerId, next.reservation.jobId)
        catch { case _: Exception => None }
        observed match {
          case Some(v) if same(v.item, persisted) => FencedWriteResult.Updated(toClaim(v.head))
          case _                                  => FencedWriteResult.Uncertain
        }
    }
  }
  private def toClaim(h: Head): FencedClaim = FencedClaim(
    h.reservation,
    h.workerId.getOrElse(""),
    h.token,
    h.leaseUntil.getOrElse(Instant.EPOCH),
    h.requestJson
  )
  private def failure[A]: Either[StorageFailure, A] = Left(
    StorageFailure("DynamoStateUnavailable", "durable service state is unavailable", true)
  )
  private def validId(s: String): Boolean = s.nonEmpty && s.length <= 256 && !s.exists(_.isControl)

  private def reserveHead(
      callerId: String,
      operation: String,
      idempotencyKey: String,
      requestDigest: String,
      requestJson: Value,
      identity: ProductionJobIdentity,
      now: Instant,
      expiresAt: Instant,
      deadlineAt: Option[Instant]
  ): ReserveResult = try {
    require(Vector(callerId, operation, idempotencyKey).forall(validId))
    require(
      requestDigest.matches("[0-9a-f]{64}") && !expiresAt.isBefore(now) && deadlineAt.forall(d =>
        !d.isBefore(now)
      )
    )
    val legacy =
      requestJson.objOpt.flatMap(_.get("legacyRequestDigest")).contains(Str(requestDigest))
    require(legacy || RetainedHeadEncoding.requestDigest(requestJson) == requestDigest)
    val existing = get(callerId, identity.jobId)
    existing match {
      case Some(h) if h.head.identity.keyDigest != identity.keyDigest   => ReserveResult.Conflict
      case Some(h) if h.head.reservation.operation != operation         => ReserveResult.Conflict
      case Some(h) if h.head.reservation.requestDigest == requestDigest =>
        ReserveResult.Replay(h.head.reservation)
      case Some(_) => ReserveResult.Conflict
      case None    =>
        val r = ServiceReservation(
          callerId,
          operation,
          requestDigest,
          identity.queryId,
          identity.jobId,
          StoredJobState.Queued,
          now,
          now,
          expiresAt,
          None,
          deadlineAt
        )
        val h = Head(identity, r, requestJson, 0L, None, 0L, None)
        cas(h, None) match {
          case FencedWriteResult.Updated(v) => ReserveResult.Created(v.reservation)
          case FencedWriteResult.Conflict   =>
            get(callerId, identity.jobId) match {
              case Some(prior)
                  if prior.head.identity.keyDigest == identity.keyDigest && prior.head.reservation.requestDigest == requestDigest =>
                ReserveResult.Replay(prior.head.reservation)
              case _ => ReserveResult.Conflict
            }
          case FencedWriteResult.Uncertain => ReserveResult.Failed
          case FencedWriteResult.Capacity  => ReserveResult.Capacity
          case _                           => ReserveResult.Failed
        }
    }
  } catch { case _: Exception => ReserveResult.Failed }

  def enqueue(
      callerId: String,
      operation: String,
      idempotencyKey: String,
      requestDigest: String,
      requestJson: Value,
      now: Instant,
      expiresAt: Instant,
      deadlineAt: Instant
  ): ReserveResult =
    reserveHead(
      callerId,
      operation,
      idempotencyKey,
      requestDigest,
      requestJson,
      ProductionJobIdentity.from(callerId, operation, idempotencyKey),
      now,
      expiresAt,
      Some(deadlineAt)
    )

  def reserve(
      callerId: String,
      operation: String,
      idempotencyKey: String,
      requestDigest: String,
      proposedQueryId: String,
      proposedJobId: String,
      now: Instant,
      expiresAt: Instant,
      deadlineAt: Option[Instant] = None
  ): ReserveResult = try {
    val identity = ProductionJobIdentity.from(callerId, operation, idempotencyKey)
    if (identity.queryId != proposedQueryId || identity.jobId != proposedJobId)
      ReserveResult.Conflict
    else
      reserveHead(
        callerId,
        operation,
        idempotencyKey,
        requestDigest,
        Obj("legacyRequestDigest" -> requestDigest),
        identity,
        now,
        expiresAt,
        deadlineAt
      )
  } catch { case _: Exception => ReserveResult.Failed }

  def transition(
      callerId: String,
      jobId: String,
      expected: StoredJobState,
      next: StoredJobState,
      updatedAt: Instant,
      completion: Option[StoredCompletion] = None,
      stage: Option[String] = None,
      errorCode: Option[String] = None
  ): TransitionResult = TransitionResult.Conflict

  def getJob(callerId: String, jobId: String): Either[StorageFailure, Option[ServiceReservation]] =
    try {
      Right(get(callerId, jobId).map(_.head.reservation))
    } catch {
      case mismatch: StorageFailure if mismatch.code == "PermanentSourceBindingMismatch" =>
        Left(mismatch)
      case _: Exception => failure
    }
  def getQuery(
      callerId: String,
      queryId: String
  ): Either[StorageFailure, Option[ServiceReservation]] = try {
    require(queryId.matches("query:production:[0-9a-f]{64}"))
    val identity = ProductionJobIdentity.fromDigest(queryId.stripPrefix("query:production:"))
    Right(
      get(callerId, identity.jobId)
        .filter(_.head.reservation.queryId == queryId)
        .map(_.head.reservation)
    )
  } catch {
    case mismatch: StorageFailure if mismatch.code == "PermanentSourceBindingMismatch" =>
      Left(mismatch)
    case _: Exception => failure
  }

  def claim(
      callerId: String,
      jobId: String,
      workerId: String,
      now: Instant,
      leaseUntil: Instant
  ): Either[StorageFailure, Option[FencedClaim]] = try {
    require(validId(workerId) && leaseUntil.isAfter(now))
    get(callerId, jobId) match {
      case None                                                                       => Right(None)
      case Some(old) if old.head.reservation.state != StoredJobState.Queued           => Right(None)
      case Some(old) if old.head.reservation.deadlineAt.exists(d => !now.isBefore(d)) =>
        val updated = old.head.copy(reservation =
          old.head.reservation.copy(
            state = StoredJobState.Uncertain,
            updatedAt = now,
            stage = Some("deadline-recovery")
          )
        )
        cas(updated, Some(old.item.contentHash)) match {
          case FencedWriteResult.Uncertain                           => failure
          case FencedWriteResult.Failed | FencedWriteResult.Capacity => failure
          case _                                                     => Right(None)
        }
      case Some(old) =>
        val updated = old.head.copy(
          reservation = old.head.reservation
            .copy(state = StoredJobState.Running, updatedAt = now, stage = Some("running")),
          workerId = Some(workerId),
          token = Math.addExact(old.head.token, 1L),
          leaseUntil = Some(leaseUntil)
        )
        cas(updated, Some(old.item.contentHash)) match {
          case FencedWriteResult.Updated(v) => Right(Some(v))
          case FencedWriteResult.Conflict   => Right(None)
          case FencedWriteResult.Uncertain  => failure
          case _                            => failure
        }
    }
  } catch {
    case mismatch: StorageFailure if mismatch.code == "PermanentSourceBindingMismatch" =>
      Left(mismatch)
    case _: Exception => failure
  }

  private def mutate(caller: String, job: String, worker: String, token: Long, now: Instant)(
      f: Head => Head
  ): FencedWriteResult = try {
    get(caller, job) match {
      case None => FencedWriteResult.Missing
      case Some(old)
          if old.head.reservation.state != StoredJobState.Running ||
            old.head.workerId != Some(worker) || old.head.token != token ||
            !old.head.leaseUntil.exists(now.isBefore) ||
            old.head.reservation.deadlineAt.exists(d => !now.isBefore(d)) =>
        FencedWriteResult.Conflict
      case Some(old) =>
        val next = f(old.head)
        val updated = next.copy(reservation = next.reservation.copy(updatedAt = now))
        cas(updated, Some(old.item.contentHash))
    }
  } catch { case _: Exception => FencedWriteResult.Failed }

  def renew(
      callerId: String,
      jobId: String,
      workerId: String,
      token: Long,
      now: Instant,
      leaseUntil: Instant
  ): FencedWriteResult = {
    if (!leaseUntil.isAfter(now)) FencedWriteResult.Conflict
    else mutate(callerId, jobId, workerId, token, now)(h => h.copy(leaseUntil = Some(leaseUntil)))
  }
  private def completionValid(c: StoredCompletion): Boolean =
    c.result
      .isInstanceOf[Obj] && c.result.obj.contains("outcome") && c.result.obj.contains("explain") &&
      c.evidence.nonEmpty && c.evidence.forall { case (id, value) =>
        validId(id) && value.isInstanceOf[Obj] && value.obj.nonEmpty
      }
  def finish(
      callerId: String,
      jobId: String,
      workerId: String,
      token: Long,
      now: Instant,
      completion: StoredCompletion
  ): FencedWriteResult = {
    if (!completionValid(completion)) FencedWriteResult.Failed
    else
      mutate(callerId, jobId, workerId, token, now) { h =>
        h.copy(
          reservation = h.reservation.copy(
            state = StoredJobState.Succeeded,
            completion = Some(completion),
            stage = Some("complete")
          ),
          workerId = None,
          leaseUntil = None
        )
      }
  }
  def fail(
      callerId: String,
      jobId: String,
      workerId: String,
      token: Long,
      now: Instant,
      code: String
  ): FencedWriteResult = {
    if (!code.matches("[A-Za-z0-9_.-]{1,128}")) FencedWriteResult.Failed
    else
      mutate(callerId, jobId, workerId, token, now) { h =>
        h.copy(
          reservation = h.reservation
            .copy(state = StoredJobState.Failed, errorCode = Some(code), stage = Some("failed")),
          workerId = None,
          leaseUntil = None
        )
      }
  }
  def cancel(callerId: String, jobId: String, now: Instant): FencedWriteResult = try {
    get(callerId, jobId) match {
      case None => FencedWriteResult.Missing
      case Some(old) if old.head.reservation.state == StoredJobState.Queued =>
        cas(
          old.head.copy(reservation =
            old.head.reservation.copy(
              state = StoredJobState.Failed,
              updatedAt = now,
              stage = Some("cancelled"),
              errorCode = Some("cancelled")
            )
          ),
          Some(old.item.contentHash)
        )
      case Some(old) if old.head.reservation.state == StoredJobState.Running =>
        cas(
          old.head.copy(
            reservation = old.head.reservation.copy(
              state = StoredJobState.Uncertain,
              updatedAt = now,
              stage = Some("cancelled-outcome-uncertain")
            ),
            workerId = None,
            leaseUntil = None
          ),
          Some(old.item.contentHash)
        )
      case Some(_) => FencedWriteResult.Conflict
    }
  } catch { case _: Exception => FencedWriteResult.Failed }
  def reconcile(
      callerId: String,
      jobId: String,
      now: Instant
  ): Either[StorageFailure, Option[ServiceReservation]] = try {
    get(callerId, jobId) match {
      case None      => Right(None)
      case Some(old) =>
        val expiredDeadline = old.head.reservation.deadlineAt.exists(d => !now.isBefore(d))
        val expiredLease =
          old.head.reservation.state == StoredJobState.Running && old.head.leaseUntil.exists(d =>
            !now.isBefore(d)
          )
        if (
          (expiredDeadline || expiredLease) && Set(StoredJobState.Queued, StoredJobState.Running)
            .contains(old.head.reservation.state)
        ) {
          val stage = if expiredDeadline then "deadline-recovery" else "lease-expired"
          cas(
            old.head.copy(
              reservation = old.head.reservation
                .copy(state = StoredJobState.Uncertain, updatedAt = now, stage = Some(stage)),
              workerId = None,
              leaseUntil = None
            ),
            Some(old.item.contentHash)
          ) match {
            case FencedWriteResult.Updated(v) => Right(Some(v.reservation))
            case FencedWriteResult.Conflict   =>
              get(callerId, jobId).map(x => x.head.reservation) match {
                case Some(r) => Right(Some(r)); case None => Right(None)
              }
            case _ => failure
          }
        } else Right(Some(old.head.reservation))
    }
  } catch {
    case mismatch: StorageFailure if mismatch.code == "PermanentSourceBindingMismatch" =>
      Left(mismatch)
    case _: Exception => failure
  }

  def readEvidence(callerId: String, evidenceId: String): Either[StorageFailure, Option[Value]] =
    try {
      require(validId(callerId) && validId(evidenceId))
      var start: Option[Value] = None
      var pages = 0
      var found = Vector.empty[Value]
      var done = false
      while (!done && pages < maxEvidencePages) {
        val request = Obj(
          "TableName" -> table.name,
          "KeyConditionExpression" -> "#pk = :pk",
          "ExpressionAttributeNames" -> Obj("#pk" -> table.partitionKey),
          "ExpressionAttributeValues" -> Obj(":pk" -> Obj("S" -> callerId)),
          "ConsistentRead" -> true,
          "Limit" -> maxEvidencePageSize
        )
        start.foreach(k => request("ExclusiveStartKey") = k)
        val result = transport.queryItems(request)
        result.obj.getOrElse("Items", Arr()).arr.foreach { raw =>
          val payload = attr(raw, "payload")
          val itemType =
            payload.objOpt.flatMap(_.get("recordType")).collect { case Str(value) => value }
          if (itemType.contains(this.recordType)) {
            val loaded = decode(raw, callerId, enforceContext = false)
            val sameRuntime = loaded.provenance == ContractJson.provenance(provenance) &&
              loaded.runtimeBindingSha256 == expectedRuntimeBindingSha256
            if (sameRuntime && loaded.head.reservation.state == StoredJobState.Succeeded)
              loaded.head.reservation.completion
                .flatMap(_.evidence.get(evidenceId))
                .foreach(found :+= _)
          }
        }
        start = result.obj.get("LastEvaluatedKey").filter(_ != Null)
        done = start.isEmpty
        pages += 1
      }
      if (!done)
        Left(
          StorageFailure(
            "EvidenceSearchCapacity",
            "caller evidence lookup exceeded its page bound",
            true
          )
        )
      else if (found.map(CanonicalJson.render).distinct.size > 1)
        Left(
          StorageFailure("ConflictingEvidence", "evidence identity has conflicting payloads", false)
        )
      else Right(found.headOption)
    } catch {
      case _: StorageFailure =>
        Left(StorageFailure("DynamoStateReadFailed", "durable evidence read failed", true));
      case _: Exception => failure
    }
}
