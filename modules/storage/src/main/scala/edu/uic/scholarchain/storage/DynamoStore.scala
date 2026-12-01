package edu.uic.scholarchain.storage

import ujson.*

trait DynamoTransport {

  /** Sends low-level DynamoDB JSON PutItem request exactly as encoded by DdbWire. */
  def putItem(request: Value): Unit

  /** Must send GetItem with ConsistentRead=true. Returns decoded scalar/map/list attributes. */
  def getItem(request: Value): Option[Value]

  /** Bounded primary-key partition query used only for caller-scoped embedded evidence lookup.
    * Implementations must honor Limit and return decoded Items plus LastEvaluatedKey.
    */
  def queryItems(request: Value): Value =
    throw StorageFailure("QueryUnsupported", "Dynamo query transport is unavailable", false)
}

object DdbPayloadSchema {
  val currentVersion = "scholarchain.ddb-payload.v1"
  private val provenanceFields = Set(
    "runId",
    "sourceSnapshot",
    "policyVersion",
    "windowLabel",
    "windowStart",
    "windowEnd",
    "sourceHash",
    "identityResolutionHash",
    "policyHash",
    "codeHash",
    "buildHash"
  )
  private val sourceReferenceFields = Set("uri", "versionId", "sha256", "bytes")

  private def exactInt(value: Value, field: String): Int = value match {
    case Num(n)
        if n.isFinite && n.isWhole && n >= Int.MinValue && n <= Int.MaxValue &&
          n.toInt.toDouble == n =>
      n.toInt
    case _ => throw new IllegalArgumentException(s"$field must be an exactly represented Int")
  }

  private def decodeRunProvenance(value: Value): RunProvenance = {
    require(value.isInstanceOf[Obj], "Dynamo provenance must be an object")
    val fields = value.obj
    require(fields.keySet == provenanceFields, "Dynamo payload must retain complete run provenance")
    def requiredString(name: String): String = fields.get(name) match {
      case Some(Str(v)) => v
      case _ => throw new IllegalArgumentException(s"Dynamo provenance $name must be a string")
    }
    def optionalString(name: String): Option[String] = fields.get(name) match {
      case Some(Null)   => None
      case Some(Str(v)) => Some(v)
      case _            =>
        throw new IllegalArgumentException(s"Dynamo provenance $name must be a string or null")
    }
    def optionalInt(name: String): Option[Int] = fields.get(name) match {
      case Some(Null)        => None
      case Some(number: Num) => Some(exactInt(number, s"Dynamo provenance $name"))
      case _                 =>
        throw new IllegalArgumentException(s"Dynamo provenance $name must be an integer or null")
    }
    RunProvenance(
      requiredString("runId"),
      requiredString("sourceSnapshot"),
      requiredString("policyVersion"),
      optionalString("windowLabel"),
      optionalInt("windowStart"),
      optionalInt("windowEnd"),
      requiredString("sourceHash"),
      requiredString("identityResolutionHash"),
      requiredString("policyHash"),
      requiredString("codeHash"),
      requiredString("buildHash")
    )
  }

  private def decodeSourceReferences(value: Value, field: String): Vector[SourceReference] = {
    require(value.isInstanceOf[Arr], s"$field must be an array")
    value.arr.zipWithIndex.map { case (item, index) =>
      require(item.isInstanceOf[Obj], s"$field[$index] must be an object")
      val fields = item.obj
      require(
        fields.keySet == sourceReferenceFields,
        s"$field[$index] has unknown or missing fields"
      )
      def string(name: String): String = fields.get(name) match {
        case Some(Str(v)) => v
        case _ => throw new IllegalArgumentException(s"$field[$index].$name must be a string")
      }
      val size = fields.get("bytes") match {
        case Some(Num(n))
            if n.isFinite && n.isWhole && n >= 0 && n <= JsonNumbers.maxExactInteger &&
              n.toLong.toDouble == n =>
          n.toLong
        case _ =>
          throw new IllegalArgumentException(
            s"$field[$index].bytes must be an exact nonnegative integer"
          )
      }
      val ref = SourceReference(string("uri"), string("versionId"), string("sha256"), size)
      require(SourceReference.validS3Uri(ref.uri) && ref.versionId != "null",
        s"$field[$index] must use an immutable S3 source version")
      ref
    }.toVector
  }

  def payload(
      table: DdbTable,
      recordType: String,
      run: RunProvenance,
      record: Value,
      sourceReferences: Vector[SourceReference] = Vector.empty
  ): Value = {
    require(sourceReferences.forall(ref => SourceReference.validS3Uri(ref.uri)),
      "DynamoDB source references must point to versioned S3 objects")
    Obj(
      "schemaVersion" -> currentVersion,
      "table" -> table.name,
      "recordType" -> recordType,
      "provenance" -> ContractJson.provenance(run),
      "sourceReferences" -> Arr.from(sourceReferences.map(ref => NeptuneManifestJson.source(ref))),
      "record" -> record
    )
  }

  def entityLinkCache(
      run: RunProvenance,
      sourceId: String,
      targetId: String,
      policyVersion: String,
      decision: String,
      decisionRunId: String,
      provenanceRef: String,
      producerRow: Value
  ): Value = payload(
    DdbTable.EntityLinkCache,
    "entity-link-decision",
    run,
    Obj(
      "sourceId" -> sourceId,
      "targetId" -> targetId,
      "policyVersion" -> policyVersion,
      "decision" -> decision,
      "decisionRunId" -> decisionRunId,
      "provenanceRef" -> provenanceRef,
      "producerRow" -> producerRow
    )
  )

  def querySession(
      run: RunProvenance,
      sessionId: String,
      eventTime: String,
      eventId: String,
      eventType: String,
      state: Value,
      expiresAtEpochSeconds: Long
  ): Value = payload(
    DdbTable.QuerySession,
    eventType,
    run,
    Obj(
      "sessionId" -> sessionId,
      "eventTime" -> eventTime,
      "eventId" -> eventId,
      "eventType" -> eventType,
      "state" -> state,
      "expiresAtEpochSeconds" -> JsonNumbers.exactLong(expiresAtEpochSeconds)
    )
  )

  def validate(item: DdbItem): Unit = {
    val value = item.payload
    require(value.isInstanceOf[Obj], "Dynamo payload must be an object")
    val obj = value.obj
    require(
      obj.keySet == Set(
        "schemaVersion",
        "table",
        "recordType",
        "provenance",
        "sourceReferences",
        "record"
      ),
      "Dynamo payload envelope has unknown or missing fields"
    )
    require(
      obj.get("schemaVersion").contains(Str(currentVersion)),
      "unsupported Dynamo payload schema"
    )
    require(
      obj.get("table").contains(Str(item.table.name)),
      "Dynamo payload table differs from item table"
    )
    val recordType = obj.get("recordType").collect { case Str(v) => v }.getOrElse("")
    require(recordType.nonEmpty, "Dynamo payload recordType is required")
    val run = decodeRunProvenance(obj.getOrElse("provenance", Null))
    val refs = decodeSourceReferences(obj.getOrElse("sourceReferences", Null), "sourceReferences")
    val record = obj.getOrElse("record", Null)
    require(record.isInstanceOf[Obj], "Dynamo table record must be an object")
    val data = record.obj
    item.table match {
      case DdbTable.RunLedger =>
        require(
          Set("source-validation", "semantic-ingestion-progress").contains(recordType),
          "unsupported RunLedger record type"
        )
        require(
          data.get("recordType").exists(_.isInstanceOf[Str]) &&
            data.get("recordId").exists(_.isInstanceOf[Str]) &&
            data.get("producerRow").exists(_.isInstanceOf[Obj]),
          "RunLedger requires recordType, recordId and producerRow"
        )
        require(
          data.keySet == Set("recordType", "recordId", "producerRow"),
          "RunLedger record has unknown or missing fields"
        )
        require(data("recordType").str == recordType, "RunLedger record type differs from envelope")
        if (recordType == "semantic-ingestion-progress") {
          val progress = data("producerRow").obj
          require(
            progress.keySet == Set(
              "manifestId",
              "documentId",
              "textHash",
              "outcome",
              "attempts",
              "retries",
              "textReference",
              "vectorIndex",
              "vectorKey",
              "detail",
              "sourceArtifacts",
              "licenseEvidence",
              "templateVersion",
              "chunkerVersion",
              "chunkOrdinal",
              "documentIdentity",
              "embeddingIdentity",
              "failureCodes"
            ),
            "semantic RunLedger progress has unknown or missing fields"
          )
          require(progress("manifestId").str.nonEmpty && progress("documentId").str.nonEmpty)
          require(progress("textHash").str.matches("[0-9a-f]{64}"))
          require(
            Set(
              "completed",
              "skipped-unchanged",
              "rejected-permanent",
              "failed-transient",
              "outcome-uncertain"
            )
              .contains(progress("outcome").str)
          )
          require(
            progress("attempts").num.isWhole && progress("attempts").num >= 0 && progress(
              "attempts"
            ).num <= 12
          )
          require(
            progress("retries").num.isWhole && progress("retries").num >= 0 && progress(
              "retries"
            ).num <= 8
          )
          require(progress("vectorIndex").str.nonEmpty)
          require(
            progress("templateVersion").str.nonEmpty && progress("chunkerVersion").str.nonEmpty
          )
          require(progress("chunkOrdinal").num.isWhole && progress("chunkOrdinal").num >= 0)
          require(progress("documentIdentity").str.matches("[0-9a-f]{64}"))
          val embedding = progress("embeddingIdentity").obj
          require(
            embedding.keySet == Set("version", "model", "settings"),
            "embedding identity has unknown or missing fields"
          )
          val modelFields = embedding("model").obj
          require(
            modelFields.keySet == Set(
              "provider",
              "modelId",
              "revision",
              "artifactSha256",
              "licenseId",
              "dimension"
            ) ||
              modelFields.keySet == Set(
                "provider",
                "modelId",
                "revision",
                "artifactSha256",
                "licenseId",
                "dimension",
                "artifactKind"
              )
          )
          val modelIdentity = EmbeddingModelIdentity(
            modelFields("provider").str,
            modelFields("modelId").str,
            modelFields("revision").str,
            modelFields("artifactSha256").str,
            modelFields("licenseId").str,
            exactInt(modelFields("dimension"), "embeddingIdentity.dimension"),
            modelFields.get("artifactKind").map(_.str).getOrElse("weights")
          )
          val settingFields = embedding("settings").obj
          require(
            settingFields.keySet == Set(
              "normalization",
              "pooling",
              "inputLimitTokens",
              "chunkerVersion",
              "templateVersion",
              "settingsHash"
            )
          )
          val settingsIdentity = EmbeddingSettingsIdentity(
            settingFields("normalization").str,
            settingFields("pooling").str,
            exactInt(settingFields("inputLimitTokens"), "embeddingIdentity.inputLimitTokens"),
            settingFields("chunkerVersion").str,
            settingFields("templateVersion").str,
            settingFields("settingsHash").str
          )
          require(
            embedding("version").str == modelIdentity.version(settingsIdentity),
            "RunLedger embedding identity version mismatch"
          )
          require(
            progress("sourceArtifacts").isInstanceOf[Arr] && progress("licenseEvidence")
              .isInstanceOf[Arr]
          )
          require(progress("failureCodes").isInstanceOf[Arr], "failureCodes must be an array")
          progress("failureCodes").arr.foreach { code =>
            require(
              code.isInstanceOf[Str] && code.str.matches("[A-Za-z0-9_.-]{1,128}"),
              "failure code must be bounded and sanitized"
            )
          }
          progress("sourceArtifacts").arr.foreach { artifact =>
            require(
              artifact.isInstanceOf[Obj] && artifact.obj.keySet == Set("path", "bytes", "sha256")
            )
            require(
              artifact("path").str.nonEmpty && artifact("bytes").num.isWhole && artifact(
                "bytes"
              ).num >= 0
            )
            require(artifact("sha256").str.matches("[0-9a-f]{64}"))
          }
          progress("licenseEvidence").arr.foreach(v =>
            require(v.isInstanceOf[Str] && v.str.nonEmpty)
          )
          require(progress("textReference") == Null || progress("textReference").isInstanceOf[Obj])
          if (progress("textReference").isInstanceOf[Obj]) {
            val pointer = progress("textReference").obj
            require(pointer.keySet == Set("uri", "versionId", "sha256", "bytes"))
            val size = pointer("bytes") match {
              case Num(n)
                  if n.isFinite && n.isWhole && n >= 0 && n <= JsonNumbers.maxExactInteger && n.toLong.toDouble == n =>
                n.toLong
              case _ =>
                throw new IllegalArgumentException(
                  "semantic textReference.bytes must be an exact nonnegative integer"
                )
            }
            val ref = SourceReference(
              pointer("uri").str,
              pointer("versionId").str,
              pointer("sha256").str,
              size
            )
            require(ref.versionId != "null")
          }
          require(progress("vectorKey") == Null || progress("vectorKey").isInstanceOf[Str])
          require(progress("detail") == Null || progress("detail").isInstanceOf[Str])
          require(
            item.sk == s"semantic-ingestion-progress#${data("recordId").str}",
            "semantic RunLedger sort key must match progress record ID"
          )
        }
        require(
          item.pk == run.runId,
          "RunLedger partition key must match provenance run ID"
        )
        require(
          item.sk == s"${data("recordType").str}#${data("recordId").str}",
          "RunLedger sort key must match record type and ID"
        )
      case DdbTable.EntityLinkCache =>
        require(recordType == "entity-link-decision", "unsupported EntityLinkCache record type")
        Vector(
          "sourceId",
          "targetId",
          "policyVersion",
          "decision",
          "decisionRunId",
          "provenanceRef"
        )
          .foreach(key =>
            require(
              data.get(key).exists(_.isInstanceOf[Str]),
              s"EntityLinkCache requires string $key"
            )
          )
        require(
          data.keySet == Set(
            "sourceId",
            "targetId",
            "policyVersion",
            "decision",
            "decisionRunId",
            "provenanceRef",
            "producerRow"
          ) &&
            data.get("producerRow").exists(_.isInstanceOf[Obj]),
          "EntityLinkCache record has unknown/missing fields"
        )
        require(
          item.pk == data(
            "sourceId"
          ).str && item.sk == s"${data("policyVersion").str}#${data("targetId").str}",
          "EntityLinkCache keys must bind source, policy and target"
        )
      case DdbTable.QuerySession =>
        require(recordType.nonEmpty, "QuerySession record type is required")
        Vector("sessionId", "eventTime", "eventId", "eventType")
          .foreach(key =>
            require(data.get(key).exists(_.isInstanceOf[Str]), s"QuerySession requires string $key")
          )
        require(
          data.keySet == Set(
            "sessionId",
            "eventTime",
            "eventId",
            "eventType",
            "state",
            "expiresAtEpochSeconds"
          ) &&
            data("eventType").str == recordType,
          "QuerySession record fields/type differ from envelope"
        )
        require(
          data.get("state").exists(_.isInstanceOf[Obj]),
          "QuerySession state must be an object"
        )
        val expiry = data
          .get("expiresAtEpochSeconds")
          .collect {
            case Num(n)
                if n.isWhole && n >= 1 && n <= JsonNumbers.maxExactInteger &&
                  n.toLong.toDouble == n =>
              n.toLong
          }
          .getOrElse(throw new IllegalArgumentException("QuerySession expiry must be an integer"))
        require(
          item.pk == data(
            "sessionId"
          ).str && item.sk == s"${data("eventTime").str}#${data("eventId").str}",
          "QuerySession keys must match its event"
        )
        require(
          item.ttlExpiresAt.contains(expiry),
          "QuerySession TTL must equal its payload expiry"
        )
      case DdbTable.EvidenceBundle =>
        Vector("bundleId", "version", "evidenceType")
          .foreach(key =>
            require(
              data.get(key).exists(_.isInstanceOf[Str]),
              s"EvidenceBundle requires string $key"
            )
          )
        require(
          data.get("producerRow").exists(_.isInstanceOf[Obj]),
          "EvidenceBundle requires producerRow"
        )
        require(
          item.pk == data("bundleId").str && item.sk.startsWith(data("version").str + "#"),
          "EvidenceBundle keys must match the bundle version"
        )
        data("evidenceType").str match {
          case "maximum-team-evidence" =>
            require(
              recordType == "maximum-team-evidence" && data.keySet == Set(
                "bundleId",
                "version",
                "evidenceType",
                "evidenceIds",
                "supportingWorkIds",
                "producerRow"
              ),
              "maximum-team EvidenceBundle record type/fields differ from schema"
            )
            require(
              data.get("evidenceIds").exists(_.isInstanceOf[Arr]) && data(
                "evidenceIds"
              ).arr.nonEmpty &&
                data("evidenceIds").arr.forall(_.isInstanceOf[Str]),
              "maximum-team EvidenceBundle requires evidenceIds"
            )
            require(
              data.get("supportingWorkIds").exists(_.isInstanceOf[Arr]) &&
                data("supportingWorkIds").arr.forall(_.isInstanceOf[Str]),
              "maximum-team EvidenceBundle requires supportingWorkIds"
            )
          case "paths" =>
            require(
              recordType == "paths" && data.keySet == Set(
                "bundleId",
                "version",
                "evidenceType",
                "pathResearcherIds",
                "pathWorkIds",
                "status",
                "producerRow"
              ),
              "path EvidenceBundle record type/fields differ from schema"
            )
            require(
              data.get("pathResearcherIds").exists(_.isInstanceOf[Arr]) &&
                data("pathResearcherIds").arr.forall(_.isInstanceOf[Str]),
              "path EvidenceBundle requires pathResearcherIds"
            )
            require(
              data.get("pathWorkIds").exists(_.isInstanceOf[Arr]) &&
                data("pathWorkIds").arr.forall(_.isInstanceOf[Str]),
              "path EvidenceBundle requires pathWorkIds"
            )
          case other =>
            throw new IllegalArgumentException(s"unsupported EvidenceBundle type: $other")
        }
      case DdbTable.ArtifactRegistry =>
        Vector("artifactType", "fingerprint")
          .foreach(key =>
            require(
              data.get(key).exists(_.isInstanceOf[Str]),
              s"ArtifactRegistry requires string $key"
            )
          )
        require(
          data("fingerprint").str.matches("[0-9a-f]{64}"),
          "ArtifactRegistry fingerprint must be SHA-256"
        )
        require(
          data.get("producerRow").exists(_.isInstanceOf[Obj]),
          "ArtifactRegistry requires producerRow"
        )
        val recordReferences = decodeSourceReferences(
          data.getOrElse("sourceReferences", Null),
          "record.sourceReferences"
        )
        require(
          recordReferences == refs,
          "ArtifactRegistry nested and envelope source references must match exactly"
        )
        require(
          data.keySet == Set("artifactType", "fingerprint", "sourceReferences", "producerRow") &&
            data("artifactType").str == recordType,
          "ArtifactRegistry record type/fields differ from schema"
        )
        if (recordType == "vector-identity") {
          val identity = data("producerRow").obj
          require(
            identity.keySet == Set(
              "vectorBucketName",
              "index",
              "key",
              "modelVersion",
              "textHash"
            ),
            "vector identity has unknown or missing fields"
          )
          Vector("vectorBucketName", "index", "key", "modelVersion", "textHash").foreach { name =>
            require(
              identity(name).isInstanceOf[Str] && identity(name).str.nonEmpty,
              s"vector identity $name must be a nonempty string"
            )
          }
          val index = identity("index").str
          val key = identity("key").str
          val vectorBucketName = identity("vectorBucketName").str
          val textHash = identity("textHash").str
          require(
            RequiredVectorIndexes.names.contains(index),
            "vector identity index is not configured"
          )
          require(key.length <= 1024, "vector identity key exceeds the service limit")
          require(textHash.matches("[0-9a-f]{64}"), "vector identity textHash must be SHA-256")
          require(
            recordReferences.size == 1 && recordReferences.head.sha256 == textHash,
            "vector identity text hash must match its immutable S3 source reference"
          )
          require(
            vectorBucketName.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"),
            "vector identity bucket is invalid"
          )
          val identityHash = Hashing.sha256(s"$vectorBucketName|$index|$key")
          require(
            item.pk == s"vector:$identityHash" && item.sk == "identity#vector",
            "vector identity keys must bind the bucket, index and vector key"
          )
        }
        if (recordType == "production-service-job") {
          val head = data("producerRow").obj
          val requiredHeadFields = Set(
            "callerId",
            "operation",
            "keyDigest",
            "requestDigest",
            "requestJson",
            "queryId",
            "jobId",
            "state",
            "createdAt",
            "updatedAt",
            "expiresAt",
            "deadlineAt",
            "completion",
            "stage",
            "errorCode",
            "revision",
            "workerId",
            "fencingToken",
            "leaseUntil"
          )
          require(
            head.keySet == requiredHeadFields || head.keySet == requiredHeadFields + "runtimeBindingSha256",
            "production service head has unknown or missing fields"
          )
          Vector(
            "callerId",
            "operation",
            "keyDigest",
            "requestDigest",
            "queryId",
            "jobId",
            "state",
            "createdAt",
            "updatedAt",
            "expiresAt"
          )
            .foreach(name =>
              require(head(name).isInstanceOf[Str], s"service head $name must be a string")
            )
          require(
            head("keyDigest").str.matches("[0-9a-f]{64}") && head("requestDigest").str.matches(
              "[0-9a-f]{64}"
            )
          )
          require(head("requestJson") != Null)
          require(head("revision").num.isWhole && head("revision").num >= 0)
          require(head("fencingToken").num.isWhole && head("fencingToken").num >= 0)
          require(head("deadlineAt") == Null || head("deadlineAt").isInstanceOf[Str])
          require(head("workerId") == Null || head("workerId").isInstanceOf[Str])
          require(head("leaseUntil") == Null || head("leaseUntil").isInstanceOf[Str])
          require(head("completion") == Null || head("completion").isInstanceOf[Obj])
          require(head("stage") == Null || head("stage").isInstanceOf[Str])
          require(head("errorCode") == Null || head("errorCode").isInstanceOf[Str])
          require(
            head
              .get("runtimeBindingSha256")
              .forall(v =>
                v == Null ||
                  (v.isInstanceOf[Str] && v.str.matches("[0-9a-f]{64}"))
              ),
            "service runtime binding must be an optional SHA-256"
          )
          require(
            Set("QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "UNCERTAIN").contains(
              head("state").str
            ),
            "unknown production service state"
          )
          require(
            item.pk == head(
              "callerId"
            ).str && item.sk == s"job#${head("jobId").str.stripPrefix("job-")}"
          )
        }
      case DdbTable.ResearcherMetricCache =>
        require(
          Set("metrics", "temporal-metric-deltas").contains(recordType),
          "unsupported ResearcherMetricCache record type"
        )
        Vector("researcherId", "windowLabel", "runId")
          .foreach(key =>
            require(
              data.get(key).exists(_.isInstanceOf[Str]),
              s"ResearcherMetricCache requires string $key"
            )
          )
        require(
          data.get("metrics").exists(_.isInstanceOf[Obj]),
          "ResearcherMetricCache requires metrics"
        )
        require(
          data.keySet == Set("researcherId", "windowLabel", "runId", "metrics"),
          "ResearcherMetricCache record has unknown or missing fields"
        )
        require(
          item.pk == data("researcherId").str,
          "ResearcherMetricCache partition key must match researcher"
        )
        require(
          item.sk == s"${data("windowLabel").str}#${data("runId").str}",
          "ResearcherMetricCache sort key must match window and run"
        )
    }
  }
}

/** Canonical, storage-local examples for tests and consumers implementing the five required tables.
  * These contain synthetic values only; each item is complete enough to pass the production schema.
  */
object DdbPayloadExamples {
  def validFive(run: RunProvenance): Vector[DdbItem] = {
    val runLedger = DdbItem(
      DdbTable.RunLedger,
      run.runId,
      "source-validation#fixture-count",
      DdbPayloadSchema.payload(
        DdbTable.RunLedger,
        "source-validation",
        run,
        Obj(
          "recordType" -> "source-validation",
          "recordId" -> "fixture-count",
          "producerRow" -> Obj("metric" -> "fixture-count", "value" -> 1)
        )
      )
    )
    val entityLink = DdbItem(
      DdbTable.EntityLinkCache,
      "researcher:source",
      "policy-v1#researcher:target",
      DdbPayloadSchema.entityLinkCache(
        run,
        "researcher:source",
        "researcher:target",
        "policy-v1",
        "accepted",
        run.runId,
        "resolution:fixture",
        Obj("status" -> "accepted")
      )
    )
    val querySession = DdbItem.withTtl(
      DdbTable.QuerySession,
      "session:fixture",
      "2026-11-15T00:00:00Z#event:1",
      DdbPayloadSchema.querySession(
        run,
        "session:fixture",
        "2026-11-15T00:00:00Z",
        "event:1",
        "query",
        Obj("state" -> "complete"),
        2000000000L
      ),
      2000000000L
    )
    val evidence = DdbItem(
      DdbTable.EvidenceBundle,
      "bundle:fixture",
      s"${run.runId}#evidence:fixture",
      DdbPayloadSchema.payload(
        DdbTable.EvidenceBundle,
        "maximum-team-evidence",
        run,
        Obj(
          "bundleId" -> "bundle:fixture",
          "version" -> run.runId,
          "evidenceType" -> "maximum-team-evidence",
          "evidenceIds" -> Arr("evidence:fixture"),
          "supportingWorkIds" -> Arr("work:fixture"),
          "producerRow" -> Obj("evidence_id" -> "evidence:fixture", "work_id" -> "work:fixture")
        )
      )
    )
    val artifact = DdbItem(
      DdbTable.ArtifactRegistry,
      "artifact:fixture",
      s"version#${run.runId}",
      DdbPayloadSchema.payload(
        DdbTable.ArtifactRegistry,
        "source-artifact",
        run,
        Obj(
          "artifactType" -> "source-artifact",
          "fingerprint" -> Hashing.sha256("synthetic-artifact"),
          "sourceReferences" -> Arr(),
          "producerRow" -> Obj("artifactId" -> "artifact:fixture")
        )
      )
    )
    val values = Vector(runLedger, entityLink, querySession, evidence, artifact)
    values.foreach(DdbPayloadSchema.validate)
    values
  }
}

object DdbWire {
  def attribute(value: Value): Value = value match {
    case Str(s)  => Obj("S" -> s)
    case Num(n)  => Obj("N" -> n.toString)
    case Bool(b) => Obj("BOOL" -> b)
    case Null    => Obj("NULL" -> true)
    case a: Arr  => Obj("L" -> Arr.from(a.value.map(attribute)))
    case o: Obj  => Obj("M" -> Obj.from(o.obj.toVector.map { case (k, v) => k -> attribute(v) }))
  }
  def putItem(item: DdbItem): Value = {
    DdbPayloadSchema.validate(item)
    require(
      DdbItem.fingerprint(
        item.table,
        item.pk,
        item.sk,
        item.payload,
        item.ttlExpiresAt
      ) == item.contentHash,
      "Dynamo item changed after its content hash was calculated"
    )
    val t = item.table
    val wireItem = Obj(
      t.partitionKey -> Obj("S" -> item.pk),
      t.sortKey -> Obj("S" -> item.sk),
      "content_hash" -> Obj("S" -> item.contentHash),
      "payload" -> attribute(item.payload)
    )
    item.ttlExpiresAt.foreach(value => wireItem(t.ttl.get) = Obj("N" -> value.toString))
    Obj(
      "TableName" -> t.name,
      "Item" -> wireItem,
      "ConditionExpression" -> "attribute_not_exists(#pk) AND attribute_not_exists(#sk)",
      "ExpressionAttributeNames" -> Obj("#pk" -> t.partitionKey, "#sk" -> t.sortKey),
      "ReturnValues" -> "NONE"
    )
  }
  def getItem(table: DdbTable, pk: String, sk: String): Value = Obj(
    "TableName" -> table.name,
    "Key" -> Obj(table.partitionKey -> Obj("S" -> pk), table.sortKey -> Obj("S" -> sk)),
    "ConsistentRead" -> true
  )
  def createTable(table: DdbTable): Value = Obj(
    "TableName" -> table.name,
    "AttributeDefinitions" -> Arr(
      Obj("AttributeName" -> table.partitionKey, "AttributeType" -> "S"),
      Obj("AttributeName" -> table.sortKey, "AttributeType" -> "S")
    ),
    "KeySchema" -> Arr(
      Obj("AttributeName" -> table.partitionKey, "KeyType" -> "HASH"),
      Obj("AttributeName" -> table.sortKey, "KeyType" -> "RANGE")
    ),
    "BillingMode" -> "PAY_PER_REQUEST"
  )
  def ttl(table: DdbTable): Option[Value] = table.ttl.map(attribute =>
    Obj(
      "TableName" -> table.name,
      "TimeToLiveSpecification" -> Obj("AttributeName" -> attribute, "Enabled" -> true)
    )
  )
  def serializedItemBytes(item: DdbItem): Int =
    CanonicalJson.render(putItem(item)("Item")).getBytes("UTF-8").length
}

trait DynamoProvisioningTransport {
  def createTable(request: Value): Unit
  def updateTimeToLive(request: Value): Unit
}
final class DynamoTableProvisioner(transport: DynamoProvisioningTransport) {
  def createRequiredTables(includeResearcherMetricCache: Boolean): Unit = {
    val tables = DdbTable.values.filter(t =>
      t != DdbTable.ResearcherMetricCache || includeResearcherMetricCache
    )
    tables.foreach(t => transport.createTable(DdbWire.createTable(t)))
    tables.flatMap(DdbWire.ttl).foreach(transport.updateTimeToLive)
  }
}

object AwsErrorMapping {
  def dynamo(code: String, message: String): StorageFailure =
    StorageFailure(code, message, DdbFailureKind.classify(code) == DdbFailureKind.Transient)
  def s3(code: String, message: String): StorageFailure = code match {
    case "SlowDown" | "ServiceUnavailable" | "InternalError" | "RequestTimeout" |
        "ConditionalRequestConflict" =>
      StorageFailure(code, message, true, outcomeUncertain = code == "RequestTimeout")
    case "PreconditionFailed" => StorageFailure(code, message, false)
    case _                    => StorageFailure(code, message, false)
  }
  def vectors(code: String, message: String): StorageFailure = code match {
    case "ThrottlingException" | "TooManyRequestsException" | "RequestTimeoutException" |
        "ServiceUnavailableException" | "InternalServerException" =>
      StorageFailure(code, message, true, outcomeUncertain = code == "RequestTimeoutException")
    case _ => StorageFailure(code, message, false)
  }
  def neptune(code: String, message: String): StorageFailure = code match {
    case "ThrottlingException" | "TooManyRequestsException" | "ServiceUnavailableException" =>
      StorageFailure(code, message, true)
    case _ => StorageFailure(code, message, false)
  }
}

final class ConditionalDynamoStore(
    transport: DynamoTransport,
    maxSerializedItemBytes: Int = 250 * 1024
) {
  require(maxSerializedItemBytes > 0 && maxSerializedItemBytes < 400 * 1024)
  def put(item: DdbItem): ConditionalWriteResult = {
    val table = item.table
    require(
      DdbItem.fingerprint(
        item.table,
        item.pk,
        item.sk,
        item.payload,
        item.ttlExpiresAt
      ) == item.contentHash,
      "Dynamo item payload mutated after hash creation"
    )
    require(
      DdbWire.serializedItemBytes(item) <= maxSerializedItemBytes,
      s"DynamoDB item exceeds application cap $maxSerializedItemBytes"
    )
    try {
      transport.putItem(DdbWire.putItem(item))
      ConditionalWriteResult.Inserted
    } catch {
      case e: StorageFailure
          if DdbFailureKind.classify(e.code) == DdbFailureKind.ConditionalConflict =>
        transport.getItem(DdbWire.getItem(table, item.pk, item.sk)) match {
          case Some(existing) if existing.obj.get("payload").exists { payload =>
                val ttl = existing.obj.get("expires_at").filter(_ != Null).map(_.num.toLong)
                existing.obj.get("content_hash").contains(Str(item.contentHash)) &&
                DdbItem.fingerprint(item.table, item.pk, item.sk, payload, ttl) == item.contentHash
              } =>
            ConditionalWriteResult.AlreadyPresentSame
          case Some(_) => ConditionalWriteResult.Conflict
          case None    =>
            throw StorageFailure(
              "ConditionReadRace",
              "conditional failure followed by missing item",
              true
            )
        }
      case e: StorageFailure => throw e
      case e: Exception      => throw StorageFailure("TransportFailure", e.getMessage, false)
    }
  }

  def accessPatterns: Vector[String] = Vector(
    "RunLedger: run_id + record_type#record_id; run status and artifact counts",
    "EntityLinkCache: source_id + policy_version#target_id; policy-scoped resolution lookup",
    "QuerySession: session_id + event_time#event_id; ordered events; TTL expires_at only",
    "EvidenceBundle: bundle_id + version#evidence_id; immutable bundle version fetch",
    "ArtifactRegistry: artifact_id + version#run_id; source and derived artifact lookup"
  )
}
