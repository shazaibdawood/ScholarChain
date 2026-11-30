package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.nio.ByteBuffer
import java.util.Base64
import ujson.*

/** Strict deterministic serialization for durable manifest-driven replay. The source text bytes are
  * carried inline and protected by both their own SHA-256 and the enclosing manifest digest.
  */
object SemanticManifestCodec {
  val schemaVersion = "scholarchain.semantic-manifest.v1"

  private def runValue(r: RunProvenance): Value = Obj(
    "runId" -> r.runId,
    "sourceSnapshot" -> r.sourceSnapshot,
    "policyVersion" -> r.policyVersion,
    "windowLabel" -> r.windowLabel.map(Str(_)).getOrElse(Null),
    "windowStart" -> r.windowStart.map(Num(_)).getOrElse(Null),
    "windowEnd" -> r.windowEnd.map(Num(_)).getOrElse(Null),
    "sourceHash" -> r.sourceHash,
    "identityResolutionHash" -> r.identityResolutionHash,
    "policyHash" -> r.policyHash,
    "codeHash" -> r.codeHash,
    "buildHash" -> r.buildHash
  )

  private def modelValue(m: EmbeddingModelIdentity): Value = {
    val value = Obj(
      "provider" -> m.provider,
      "modelId" -> m.modelId,
      "revision" -> m.revision,
      "artifactSha256" -> m.artifactSha256,
      "licenseId" -> m.licenseId,
      "dimension" -> m.dimension
    )
    if (m.artifactKind != "weights") value("artifactKind") = m.artifactKind
    value
  }
  private def settingsValue(s: EmbeddingSettingsIdentity): Value = Obj(
    "normalization" -> s.normalization,
    "pooling" -> s.pooling,
    "inputLimitTokens" -> s.inputLimitTokens,
    "chunkerVersion" -> s.chunkerVersion,
    "templateVersion" -> s.templateVersion,
    "settingsHash" -> s.settingsHash
  )
  private def boundsValue(b: SemanticIngestionBounds): Value = Obj(
    "maxDocuments" -> b.maxDocuments,
    "maxTextBytes" -> JsonNumbers.exactLong(b.maxTextBytes),
    "maxBatchDocuments" -> b.maxBatchDocuments,
    "maxBatchBytes" -> JsonNumbers.exactLong(b.maxBatchBytes),
    "maxAttempts" -> b.maxAttempts,
    "deadlineEpochMillis" -> JsonNumbers.exactLong(b.deadlineEpochMillis),
    "maxStageCalls" -> b.maxStageCalls,
    "perCallTimeoutMillis" -> JsonNumbers.exactLong(b.perCallTimeoutMillis)
  )

  private def docValue(d: PreparedSemanticDocument): Value = Obj(
    "index" -> d.index,
    "documentId" -> d.documentId,
    "entityId" -> d.entityId,
    "textBase64" -> Base64.getEncoder.encodeToString(d.textUtf8.toArray),
    "textHash" -> d.textHash,
    "sourceDataset" -> d.sourceDataset,
    "documentType" -> d.documentType,
    "windowLabel" -> d.windowLabel.map(Str(_)).getOrElse(Null),
    "windowStartYear" -> d.windowStartYear.map(Num(_)).getOrElse(Null),
    "windowEndYear" -> d.windowEndYear.map(Num(_)).getOrElse(Null),
    "topicId" -> d.topicId.map(Str(_)).getOrElse(Null),
    "institutionId" -> d.institutionId.map(Str(_)).getOrElse(Null),
    "researcherId" -> d.researcherId.map(Str(_)).getOrElse(Null),
    "communityId" -> d.communityId.map(Str(_)).getOrElse(Null),
    "run" -> runValue(d.run),
    "sources" -> Arr.from(d.sources.map(NeptuneManifestJson.source)),
    "templateVersion" -> d.templateVersion,
    "chunkerVersion" -> d.chunkerVersion,
    "chunkOrdinal" -> d.chunkOrdinal,
    "sourceArtifacts" -> Arr.from(
      d.sourceArtifacts.map(a =>
        Obj(
          "path" -> a.path,
          "bytes" -> JsonNumbers.exactLong(a.bytes),
          "sha256" -> a.sha256
        )
      )
    ),
    "licenseEvidence" -> Arr.from(d.licenseEvidence)
  )

  private def payload(m: SemanticManifest): Value = Obj(
    "schemaVersion" -> schemaVersion,
    "manifestId" -> m.manifestId,
    "run" -> runValue(m.run),
    "documents" -> Arr.from(m.documents.map(docValue)),
    "model" -> modelValue(m.model),
    "settings" -> settingsValue(m.settings),
    "bounds" -> boundsValue(m.bounds)
  )

  def encode(manifest: SemanticManifest, maxBytes: Int = 32 * 1024 * 1024): Array[Byte] = {
    require(maxBytes > 0)
    require(
      manifest.documents == manifest.documents.sortBy(d => (d.index, d.documentId, d.chunkOrdinal)),
      "manifest documents must be in deterministic index/document/chunk order"
    )
    require(
      manifest.documents.size <= manifest.bounds.maxDocuments,
      "manifest exceeds document bound"
    )
    require(
      manifest.documents.foldLeft(0L)((n, d) =>
        Math.addExact(n, d.textUtf8.size.toLong)
      ) <= manifest.bounds.maxTextBytes,
      "manifest exceeds text byte bound"
    )
    val body = payload(manifest)
    val value = Obj.from(body.obj.toSeq :+ ("manifestSha256" -> Str(CanonicalJson.sha256(body))))
    val bytes = CanonicalJson.render(value).getBytes(StandardCharsets.UTF_8)
    require(bytes.length <= maxBytes, s"semantic manifest exceeds $maxBytes byte bound")
    bytes
  }

  private def exactKeys(v: Value, keys: Set[String], label: String): Obj = {
    require(v.isInstanceOf[Obj] && v.obj.keySet == keys, s"$label has unknown or missing fields")
    v.obj match { case _ => v.asInstanceOf[Obj] }
  }
  private def str(v: Value, label: String): String = v match {
    case Str(x) => x
    case _      => throw new IllegalArgumentException(s"$label must be a string")
  }
  private def optStr(v: Value, label: String): Option[String] = v match {
    case Null   => None
    case Str(x) => Some(x)
    case _      => throw new IllegalArgumentException(s"$label must be a string or null")
  }
  private def long(v: Value, label: String): Long = v match {
    case Num(n)
        if n.isFinite && n.isWhole && n >= 0 && n <= JsonNumbers.maxExactInteger && n.toLong.toDouble == n =>
      n.toLong
    case _ => throw new IllegalArgumentException(s"$label must be an exact nonnegative integer")
  }
  private def int(v: Value, label: String): Int = {
    val n = long(v, label)
    require(n <= Int.MaxValue, s"$label exceeds Int range")
    n.toInt
  }
  private def optInt(v: Value, label: String): Option[Int] =
    if (v == Null) None else Some(int(v, label))

  private def readRun(v: Value): RunProvenance = {
    val o = exactKeys(
      v,
      Set(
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
      ),
      "run"
    )
    RunProvenance(
      str(o("runId"), "runId"),
      str(o("sourceSnapshot"), "sourceSnapshot"),
      str(o("policyVersion"), "policyVersion"),
      optStr(o("windowLabel"), "windowLabel"),
      optInt(o("windowStart"), "windowStart"),
      optInt(o("windowEnd"), "windowEnd"),
      str(o("sourceHash"), "sourceHash"),
      str(o("identityResolutionHash"), "identityResolutionHash"),
      str(o("policyHash"), "policyHash"),
      str(o("codeHash"), "codeHash"),
      str(o("buildHash"), "buildHash")
    )
  }
  private def readSource(v: Value): SourceReference = {
    val o = exactKeys(v, Set("uri", "versionId", "sha256", "bytes"), "source reference")
    val ref = SourceReference(
      str(o("uri"), "uri"),
      str(o("versionId"), "versionId"),
      str(o("sha256"), "sha256"),
      long(o("bytes"), "bytes")
    )
    require(ref.versionId != "null", "source reference must identify an immutable object version")
    ref
  }
  private def readModel(v: Value): EmbeddingModelIdentity = {
    val o = v.obj
    require(
      o.keySet == Set(
        "provider",
        "modelId",
        "revision",
        "artifactSha256",
        "licenseId",
        "dimension"
      ) || o.keySet == Set(
        "provider",
        "modelId",
        "revision",
        "artifactSha256",
        "licenseId",
        "dimension",
        "artifactKind"
      ),
      "model has unknown or missing fields"
    )
    EmbeddingModelIdentity(
      str(o("provider"), "provider"),
      str(o("modelId"), "modelId"),
      str(o("revision"), "revision"),
      str(o("artifactSha256"), "artifactSha256"),
      str(o("licenseId"), "licenseId"),
      int(o("dimension"), "dimension"),
      o.get("artifactKind").map(str(_, "artifactKind")).getOrElse("weights")
    )
  }
  private def readSettings(v: Value): EmbeddingSettingsIdentity = {
    val o = exactKeys(
      v,
      Set(
        "normalization",
        "pooling",
        "inputLimitTokens",
        "chunkerVersion",
        "templateVersion",
        "settingsHash"
      ),
      "settings"
    )
    EmbeddingSettingsIdentity(
      str(o("normalization"), "normalization"),
      str(o("pooling"), "pooling"),
      int(o("inputLimitTokens"), "inputLimitTokens"),
      str(o("chunkerVersion"), "chunkerVersion"),
      str(o("templateVersion"), "templateVersion"),
      str(o("settingsHash"), "settingsHash")
    )
  }
  private def readBounds(v: Value): SemanticIngestionBounds = {
    val o = exactKeys(
      v,
      Set(
        "maxDocuments",
        "maxTextBytes",
        "maxBatchDocuments",
        "maxBatchBytes",
        "maxAttempts",
        "deadlineEpochMillis",
        "maxStageCalls",
        "perCallTimeoutMillis"
      ),
      "bounds"
    )
    SemanticIngestionBounds(
      int(o("maxDocuments"), "maxDocuments"),
      long(o("maxTextBytes"), "maxTextBytes"),
      int(o("maxBatchDocuments"), "maxBatchDocuments"),
      long(o("maxBatchBytes"), "maxBatchBytes"),
      int(o("maxAttempts"), "maxAttempts"),
      long(o("deadlineEpochMillis"), "deadlineEpochMillis"),
      int(o("maxStageCalls"), "maxStageCalls"),
      long(o("perCallTimeoutMillis"), "perCallTimeoutMillis")
    )
  }
  private def readDoc(v: Value): PreparedSemanticDocument = {
    val fields = Set(
      "index",
      "documentId",
      "entityId",
      "textBase64",
      "textHash",
      "sourceDataset",
      "documentType",
      "windowLabel",
      "windowStartYear",
      "windowEndYear",
      "topicId",
      "institutionId",
      "researcherId",
      "communityId",
      "run",
      "sources",
      "templateVersion",
      "chunkerVersion",
      "chunkOrdinal",
      "sourceArtifacts",
      "licenseEvidence"
    )
    val o = exactKeys(v, fields, "document")
    val bytes = try Base64.getDecoder.decode(str(o("textBase64"), "textBase64"))
    catch {
      case _: IllegalArgumentException =>
        throw new IllegalArgumentException("invalid document text base64")
    }
    require(
      Base64.getEncoder.encodeToString(bytes) == str(o("textBase64"), "textBase64"),
      "document text base64 is not canonical"
    )
    require(
      Hashing.sha256(bytes) == str(o("textHash"), "textHash"),
      "manifest document text hash mismatch"
    )
    val sources = o("sources") match {
      case a: Arr => a.value.map(readSource).toVector;
      case _      => throw new IllegalArgumentException("sources must be an array")
    }
    val artifacts = o("sourceArtifacts") match {
      case a: Arr =>
        a.value.map { value =>
          val f = exactKeys(value, Set("path", "bytes", "sha256"), "source artifact")
          InputFileDigest(
            str(f("path"), "path"),
            long(f("bytes"), "bytes"),
            str(f("sha256"), "sha256")
          )
        }.toVector
      case _ => throw new IllegalArgumentException("sourceArtifacts must be an array")
    }
    val licenses = o("licenseEvidence") match {
      case a: Arr => a.value.map(str(_, "licenseEvidence")).toVector;
      case _      => throw new IllegalArgumentException("licenseEvidence must be an array")
    }
    PreparedSemanticDocument(
      str(o("index"), "index"),
      str(o("documentId"), "documentId"),
      str(o("entityId"), "entityId"),
      bytes.toVector,
      str(o("sourceDataset"), "sourceDataset"),
      str(o("documentType"), "documentType"),
      optStr(o("windowLabel"), "windowLabel"),
      optInt(o("windowStartYear"), "windowStartYear"),
      optInt(o("windowEndYear"), "windowEndYear"),
      optStr(o("topicId"), "topicId"),
      optStr(o("institutionId"), "institutionId"),
      optStr(o("researcherId"), "researcherId"),
      optStr(o("communityId"), "communityId"),
      readRun(o("run")),
      sources,
      str(o("templateVersion"), "templateVersion"),
      str(o("chunkerVersion"), "chunkerVersion"),
      int(o("chunkOrdinal"), "chunkOrdinal"),
      artifacts,
      licenses
    )
  }

  def decode(bytes: Array[Byte], maxBytes: Int = 32 * 1024 * 1024): SemanticManifest = {
    require(bytes.length <= maxBytes, s"semantic manifest exceeds $maxBytes byte bound")
    val manifestText = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString
    val root = ujson.read(manifestText)
    val fields = Set(
      "schemaVersion",
      "manifestId",
      "run",
      "documents",
      "model",
      "settings",
      "bounds",
      "manifestSha256"
    )
    val o = exactKeys(root, fields, "manifest")
    require(
      str(o("schemaVersion"), "schemaVersion") == schemaVersion,
      "unsupported semantic manifest version"
    )
    val body = Obj.from(o.obj.toSeq.filterNot(_._1 == "manifestSha256"))
    require(
      CanonicalJson.sha256(body) == str(o("manifestSha256"), "manifestSha256"),
      "semantic manifest digest mismatch"
    )
    val documents = o("documents") match {
      case a: Arr => a.value.map(readDoc).toVector;
      case _      => throw new IllegalArgumentException("documents must be an array")
    }
    val manifest = SemanticManifest(
      str(o("manifestId"), "manifestId"),
      readRun(o("run")),
      documents,
      readModel(o("model")),
      readSettings(o("settings")),
      readBounds(o("bounds"))
    )
    require(
      documents.size <= manifest.bounds.maxDocuments,
      "decoded manifest exceeds document bound"
    )
    require(
      documents.foldLeft(0L)((n, d) =>
        Math.addExact(n, d.textUtf8.size.toLong)
      ) <= manifest.bounds.maxTextBytes,
      "decoded manifest exceeds text byte bound"
    )
    manifest
  }
}
