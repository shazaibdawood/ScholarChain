package edu.uic.scholarchain.storage

import ujson.*

final case class DestinationMapping(
    destination: String,
    relation: String,
    rowCount: Long,
    source: String
) {
  require(Set("neptune", "dynamodb", "s3", "s3vectors").contains(destination))
  require(relation.nonEmpty && rowCount >= 0 && source.nonEmpty)
}
final case class InputFileDigest(path: String, bytes: Long, sha256: String) {
  require(
    path.nonEmpty && !path.startsWith("/") && !path.contains("..") && bytes >= 0 && sha256.matches(
      "[0-9a-f]{64}"
    )
  )
}
final case class Phase6SourceProof(
    evidenceRun: String,
    runId: String,
    bindingFileSha256: String,
    relationInventorySha256: String,
    artifactInventorySha256: String,
    storageAuditSha256: String,
    files: Vector[InputFileDigest]
) {
  require(
    Vector(bindingFileSha256, relationInventorySha256, artifactInventorySha256, storageAuditSha256)
      .forall(_.matches("[0-9a-f]{64}"))
  )
  require(files.map(_.path).distinct.size == files.size)
}
final case class RelationRows(
    name: String,
    fields: Vector[String],
    rows: Vector[Value],
    schema: Value = Null,
    schemaSha256CanonicalJson: String = "",
    sourceArtifacts: Vector[InputFileDigest] = Vector.empty
) {
  require(fields.distinct.size == fields.size)
}
final case class Phase6Fixture(
    run: RunProvenance,
    relations: Vector[RelationRows],
    mappings: Vector[DestinationMapping],
    maxFiles: Int,
    maxRows: Long,
    sourceProof: Option[Phase6SourceProof] = None,
    normalizedFixtureSha256: Option[String] = None
)
trait FixtureFileVerifier { def verify(file: InputFileDigest): Unit }
object FixtureFileVerifier {

  /** An explicitly named test-only verifier. Never use it to represent verified local input. */
  val unverifiedForUnitTests: FixtureFileVerifier = new FixtureFileVerifier {
    def verify(file: InputFileDigest): Unit = ()
  }

  /** Verifies only relative paths under an explicit read-only source root. */
  final class LocalPath(root: java.nio.file.Path, maxFileBytes: Long = 256L * 1024 * 1024)
      extends FixtureFileVerifier {
    require(maxFileBytes > 0)
    private val canonicalRoot = root.toRealPath()
    def verify(file: InputFileDigest): Unit = {
      val candidate = canonicalRoot.resolve(file.path).normalize()
      require(
        candidate.startsWith(canonicalRoot),
        s"source artifact escapes pinned root: ${file.path}"
      )
      val canonical = candidate.toRealPath()
      require(
        canonical.startsWith(canonicalRoot),
        s"source artifact resolves outside pinned root: ${file.path}"
      )
      val actualBytes = java.nio.file.Files.size(canonical)
      require(
        actualBytes == file.bytes && actualBytes <= maxFileBytes,
        s"source artifact byte length mismatch or app cap exceeded: ${file.path}"
      )
      val actualHash = Hashing.sha256(java.nio.file.Files.readAllBytes(canonical))
      require(actualHash == file.sha256, s"source artifact SHA-256 mismatch: ${file.path}")
    }
  }
}
final case class ValidatedPhase6Run(
    run: RunProvenance,
    relations: Map[String, RelationRows],
    mappings: Vector[DestinationMapping],
    rowCount: Long
) {
  def relation(name: String): RelationRows =
    relations.getOrElse(name, throw StorageFailure("MissingRelation", name, false))
}

/** Validates a normalized JSON fixture prepared from the exact source Parquet bytes. This input is
  * deliberately separated from the read-only historical Parquet paths.
  */
object Phase6FixtureLoader {
  private val globalRunManifestPath = "manifests/run.json"

  private[storage] def validateSourceReceipts(
      relationFiles: Vector[InputFileDigest],
      proofFiles: Vector[InputFileDigest],
      maxFiles: Int,
      verifier: FixtureFileVerifier
  ): Unit = {
    require(maxFiles > 0 && proofFiles.size <= maxFiles, "source proof exceeds file bound")
    val proofByPath = proofFiles.groupBy(_.path)
    require(proofByPath.size == proofFiles.size, "duplicate source proof paths")
    val manifests = proofFiles.filter(_.path == globalRunManifestPath)
    require(
      manifests.size == 1,
      "source proof must contain exactly one global run manifest receipt"
    )

    val relationReceipts = relationFiles.groupBy(_.path)
    require(
      relationReceipts.values.forall(group => group.distinct.size == 1),
      "conflicting duplicate relation source artifact receipt"
    )
    require(relationReceipts.size == relationFiles.size, "duplicate relation source artifact path")
    val uniqueRelationFiles = relationReceipts.values.map(_.head).toSet
    val expectedRelationFiles = proofFiles.filterNot(_.path == globalRunManifestPath).toSet
    require(
      uniqueRelationFiles == expectedRelationFiles,
      "relation source artifact bytes/hashes differ from pinned source proof"
    )
    proofFiles.foreach(verifier.verify)
  }

  private[storage] def valueMatches(value: Value, schemaType: Value): Boolean = schemaType match {
    case Str("string")  => value.isInstanceOf[Str]
    case Str("boolean") => value.isInstanceOf[Bool]
    case Str("integer") =>
      value match {
        case Num(n) => n.isWhole && n >= Int.MinValue && n <= Int.MaxValue
        case _      => false
      }
    case Str("long")                  => value match { case Num(n) => n.isWhole; case _ => false }
    case Str("double") | Str("float") => value.isInstanceOf[Num]
    case Str("struct")                => value.isInstanceOf[Obj]
    case obj: Obj if obj.obj.get("type").contains(Str("array")) =>
      value match {
        case array: Arr =>
          array.value.forall(item =>
            if (item == Null) obj("containsNull").bool else valueMatches(item, obj("elementType"))
          )
        case _ => false
      }
    case obj: Obj if obj.obj.get("type").contains(Str("map")) =>
      value match {
        case map: Obj =>
          map.obj.forall { case (key, item) =>
            valueMatches(Str(key), obj("keyType")) &&
            (if (item == Null) obj("valueContainsNull").bool
             else valueMatches(item, obj("valueType")))
          }
        case pairs: Arr =>
          val entries = pairs.value.collect {
            case pair: Arr if pair.value.size == 2 => pair.value(0) -> pair.value(1)
          }
          val keys = entries.map(_._1)
          entries.size == pairs.value.size &&
          keys.forall(key => key != Null && valueMatches(key, obj("keyType"))) &&
          keys.map(CanonicalJson.render).distinct.size == keys.size &&
          entries.forall { case (_, item) =>
            if (item == Null) obj("valueContainsNull").bool
            else valueMatches(item, obj("valueType"))
          }
        case _ => false
      }
    case _ => false
  }

  private val expectedPairs: Set[(String, String)] = Set(
    "neptune" -> "authorships",
    "neptune" -> "communities",
    "neptune" -> "community-edges",
    "neptune" -> "components",
    "neptune" -> "coreness",
    "neptune" -> "edge-evidence",
    "neptune" -> "edges",
    "neptune" -> "nodes",
    "neptune" -> "participation",
    "neptune" -> "researchers",
    "neptune" -> "works",
    "dynamodb" -> "maximum-team-evidence",
    "dynamodb" -> "metrics",
    "dynamodb" -> "paths",
    "dynamodb" -> "source-validation",
    "dynamodb" -> "temporal-community-overlap",
    "dynamodb" -> "temporal-component-overlap",
    "dynamodb" -> "temporal-metric-deltas",
    "s3" -> "authorship-observations",
    "s3" -> "communities",
    "s3" -> "components",
    "s3" -> "edge-evidence",
    "s3" -> "edges",
    "s3" -> "metrics",
    "s3" -> "nodes",
    "s3" -> "pair-candidates",
    "s3" -> "paths",
    "s3" -> "resolution-decisions",
    "s3" -> "semantic-summaries",
    "s3" -> "source-integrity-violations",
    "s3" -> "work-observations",
    "s3" -> "work-year-conflicts",
    "s3vectors" -> "semantic-summaries"
  )

  def validate(plan: BoundedRunPlan, fixture: Phase6Fixture): ValidatedPhase6Run =
    validate(
      plan,
      fixture,
      FixtureFileVerifier.unverifiedForUnitTests,
      requireVerifiedFiles = false
    )

  def validate(
      plan: BoundedRunPlan,
      fixture: Phase6Fixture,
      verifier: FixtureFileVerifier
  ): ValidatedPhase6Run =
    validate(plan, fixture, verifier, requireVerifiedFiles = true)

  private def validate(
      plan: BoundedRunPlan,
      fixture: Phase6Fixture,
      verifier: FixtureFileVerifier,
      requireVerifiedFiles: Boolean
  ): ValidatedPhase6Run = {
    require(plan.run == fixture.run, "fixture run provenance differs from pinned plan")
    require(
      fixture.maxFiles > 0 && fixture.maxFiles <= plan.maxFiles,
      "fixture file bound exceeds the plan"
    )
    require(
      fixture.maxRows > 0 && fixture.maxRows <= plan.maxRows,
      "fixture row bound exceeds the plan"
    )
    require(
      fixture.relations.size == 29,
      "expected the 29 producer relations, including empty relations"
    )
    require(fixture.mappings.size == 33, "expected all 33 logical destination descriptors")
    val mappingPairs = fixture.mappings.map(m => m.destination -> m.relation)
    require(
      mappingPairs.distinct.size == mappingPairs.size,
      "duplicate destination/relation mapping"
    )
    require(
      mappingPairs.toSet == expectedPairs,
      "destination/relation mappings differ from Phase 6 contract"
    )
    require(fixture.relations.map(_.name).distinct.size == 29, "duplicate producer relation")
    val expected = plan.relations.map(r => r.name -> r).toMap
    val actual = fixture.relations.map(r => r.name -> r).toMap
    require(
      actual.keySet == expected.keySet,
      "producer relation set differs from pinned schema inventory"
    )
    var total = 0L
    fixture.relations.foreach { relation =>
      val contract = expected(relation.name)
      require(relation.fields == contract.fields, s"schema mismatch for ${relation.name}")
      relation.rows.foreach { row =>
        require(row.isInstanceOf[Obj], s"${relation.name} contains non-object row")
        require(
          row.obj.keySet == relation.fields.toSet,
          s"${relation.name} row fields differ from producer schema"
        )
      }
      if (relation.schema != Null) {
        require(
          CanonicalJson.sha256(relation.schema) == relation.schemaSha256CanonicalJson,
          s"schema digest mismatch for ${relation.name}"
        )
        val schemaFields = relation.schema("fields").arr.map(_("name").str).toVector
        require(schemaFields == relation.fields, s"schema fields differ for ${relation.name}")
        val schemaByName =
          relation.schema("fields").arr.map(field => field("name").str -> field).toMap
        relation.rows.foreach { row =>
          relation.fields.foreach { name =>
            val field = schemaByName(name)
            val value = row(name)
            if (value == Null)
              require(field("nullable").bool, s"null in nonnullable field ${relation.name}.$name")
            else
              require(
                valueMatches(value, field("type")),
                s"value type differs from pinned schema at ${relation.name}.$name"
              )
          }
        }
      }
      require(relation.rows.size == contract.rowCount, s"row-count mismatch for ${relation.name}")
      total = Math.addExact(total, relation.rows.size.toLong)
      relation.rows.foreach { row =>
        row.obj
          .get("run_id")
          .filter(_ != Null)
          .foreach(v => require(v.str == fixture.run.runId, s"cross-run row in ${relation.name}"))
        row.obj
          .get("source_snapshot")
          .filter(_ != Null)
          .foreach(v =>
            require(v.str == fixture.run.sourceSnapshot, s"cross-snapshot row in ${relation.name}")
          )
        row.obj
          .get("policy_version")
          .filter(_ != Null)
          .foreach(v =>
            require(v.str == fixture.run.policyVersion, s"cross-policy row in ${relation.name}")
          )
      }
    }
    require(total <= fixture.maxRows && total <= plan.maxRows, "fixture exceeded row bound")
    val descriptorCounts =
      fixture.mappings.groupBy(_.relation).view.mapValues(_.map(_.rowCount).distinct).toMap
    fixture.mappings.foreach { mapping =>
      require(
        actual.contains(mapping.relation),
        s"mapping names absent relation ${mapping.relation}"
      )
      require(
        mapping.rowCount == actual(mapping.relation).rows.size,
        s"destination row count mismatch for ${mapping.destination}/${mapping.relation}"
      )
      require(
        mapping.source == expected(mapping.relation).source,
        s"mapping source differs for ${mapping.relation}"
      )
    }
    require(fixture.mappings.count(_.destination == "neptune") == 11)
    require(fixture.mappings.count(_.destination == "dynamodb") == 7)
    require(fixture.mappings.count(_.destination == "s3") == 14)
    require(fixture.mappings.count(_.destination == "s3vectors") == 1)
    require(
      descriptorCounts.values.forall(_.size == 1),
      "one relation has inconsistent destination row counts"
    )
    fixture.sourceProof.foreach { proof =>
      require(proof.runId == fixture.run.runId && proof.evidenceRun.nonEmpty)
      val allSourceEntries = fixture.relations.flatMap(_.sourceArtifacts)
      validateSourceReceipts(allSourceEntries, proof.files, fixture.maxFiles, verifier)
    }
    if (requireVerifiedFiles) {
      require(
        fixture.sourceProof.nonEmpty,
        "verified file-receipt validation requires a source proof"
      )
      require(
        fixture.normalizedFixtureSha256.exists(_.matches("[0-9a-f]{64}")),
        "normalized fixture itself must be hash-bound"
      )
      require(
        fixture.relations.forall(r =>
          r.schema != Null && r.schemaSha256CanonicalJson.matches("[0-9a-f]{64}")
        ),
        "all producer schemas must be hash-bound"
      )
    }
    ValidatedPhase6Run(fixture.run, actual, fixture.mappings, total)
  }
}

object Phase6FixtureDecoder {
  private def digest(v: Value, field: String): String = v(field).str
  private def file(v: Value): InputFileDigest = InputFileDigest(
    v("path").str,
    v("bytes").num.toLong,
    v("sha256").str
  )
  def decodeAndValidate(
      bytes: Array[Byte],
      expectedFixtureSha256: String,
      expectedSourceProof: Phase6SourceProof,
      verifier: FixtureFileVerifier,
      maxInputBytes: Long
  ): ValidatedPhase6Run = {
    require(
      maxInputBytes > 0 && bytes.length <= maxInputBytes,
      "normalized fixture exceeds input byte cap"
    )
    require(
      Hashing.sha256(bytes) == expectedFixtureSha256,
      "normalized fixture bytes do not match pinned SHA-256"
    )
    val root = ujson.read(new String(bytes, "UTF-8"))
    val runJson = root("run")
    val run = RunProvenance(
      runJson("runId").str,
      runJson("sourceSnapshot").str,
      runJson("policyVersion").str,
      runJson.obj.get("windowLabel").filter(_ != Null).map(_.str),
      runJson.obj.get("windowStart").filter(_ != Null).map(_.num.toInt),
      runJson.obj.get("windowEnd").filter(_ != Null).map(_.num.toInt),
      digest(runJson, "sourceHash"),
      digest(runJson, "identityResolutionHash"),
      digest(runJson, "policyHash"),
      digest(runJson, "codeHash"),
      digest(runJson, "buildHash")
    )
    val proofJson = root("sourceProof")
    val proof = Phase6SourceProof(
      proofJson("evidenceRun").str,
      proofJson("runId").str,
      proofJson("bindingFileSha256").str,
      proofJson("relationInventorySha256").str,
      proofJson("artifactInventorySha256").str,
      proofJson("storageAuditSha256").str,
      proofJson("files").arr.map(file).toVector
    )
    require(proof == expectedSourceProof, "source proof differs from independently pinned handoff")
    require(proof.runId == run.runId, "fixture run differs from source proof")
    val relations = root("relations").arr.toVector.map { r =>
      RelationRows(
        r("name").str,
        r("fields").arr.map(_.str).toVector,
        r("rows").arr.toVector,
        r("schema"),
        r("schemaSha256CanonicalJson").str,
        r("sourceArtifacts").arr.map(file).toVector
      )
    }
    val mappings = root("mappings").arr.toVector.map { m =>
      DestinationMapping(
        m("destination").str,
        m("relation").str,
        m("rowCount").num.toLong,
        m("source").str
      )
    }
    val fixture = Phase6Fixture(
      run,
      relations,
      mappings,
      root("maxFiles").num.toInt,
      root("maxRows").num.toLong,
      Some(proof),
      Some(expectedFixtureSha256)
    )
    val mappingSource = mappings.map(m => m.relation -> m.source).toMap
    val descriptors = relations.map { r =>
      RelationDescriptor(
        r.name,
        r.rows.size.toLong,
        r.fields,
        mappingSource.getOrElse(r.name, s"/outputs/output/${r.name}")
      )
    }
    val plan = BoundedRunPlan(run, fixture.maxFiles, fixture.maxRows, descriptors)
    Phase6FixtureLoader.validate(plan, fixture, verifier)
  }
}
