package edu.uic.scholarchain.rag

import java.nio.charset.StandardCharsets
import java.text.Normalizer

import edu.uic.scholarchain.storage.*
import ujson.*

/** A row from the integrity-validated Phase 6 semantic-summaries relation. */
final case class SemanticProducerRow(
    entityId: Option[String],
    summaryType: String,
    summaryText: Option[String],
    evidenceRelation: String,
    evidenceKey: Option[String],
    sourceRecordId: Option[String],
    summaryScope: String,
    windowLabel: Option[String],
    windowStartYear: Option[Int],
    windowEndYear: Option[Int],
    topicId: Option[String] = None,
    institutionId: Option[String] = None,
    researcherId: Option[String] = None,
    communityId: Option[String] = None,
    sourceDataset: String,
    contextTerms: Vector[String] = Vector.empty,
    producerState: String = "accepted",
    uncertainty: String = "unknown",
    additionalLicenseEvidence: Vector[String] = Vector.empty
)

private final case class LinkedWorkContext(
    topicIds: Vector[String] = Vector.empty,
    institutionIds: Vector[String] = Vector.empty,
    terms: Vector[String] = Vector.empty,
    licenseEvidence: Vector[String] = Vector.empty
)

/** Exact selected producer row plus its accepted run/window proof and artifact pointers. */
final case class SemanticProducerArtifact(
    row: SemanticProducerRow,
    run: RunProvenance,
    sourcePointers: Vector[SourceReference],
    sourceArtifacts: Vector[InputFileDigest],
    sourceProof: Option[Phase6SourceProof] = None
)

final case class SemanticPreparationPolicy(
    templateVersion: String,
    chunkerVersion: String,
    maxChunkUtf8Bytes: Int,
    licenseEvidenceByDataset: Map[String, DatasetTextLicense],
    /** Restricted sources require a separate explicit reuse authorization. */
    explicitlyPermittedRestrictedDatasets: Set[String] = Set.empty
) {
  require(templateVersion.nonEmpty && chunkerVersion.nonEmpty && maxChunkUtf8Bytes > 0)
}

final case class DatasetTextLicense(
    datasetId: String,
    licenseId: String,
    evidenceId: String,
    permitsTextReuse: Boolean,
    restricted: Boolean = false
) {
  require(datasetId.nonEmpty && licenseId.nonEmpty && evidenceId.nonEmpty)
}

object AcceptedPhase8LicensePolicy {

  /** Metadata-only permissions. Abstract bodies remain excluded for OpenAlex/Crossref sources. */
  def evidence(dblpSnapshotTermsVerified: Boolean): Map[String, DatasetTextLicense] = {
    val common = Map(
      "openalex" -> DatasetTextLicense(
        "openalex",
        "CC0-1.0-metadata",
        "datasets/dataset-manifest.yaml#openalex;datasets/phase6/source-manifest.json",
        true
      ),
      "crossref" -> DatasetTextLicense(
        "crossref",
        "CC0-1.0-metadata-no-abstracts",
        "datasets/dataset-manifest.yaml#crossref;datasets/phase6/source-manifest.json",
        true
      ),
      "orcid" -> DatasetTextLicense(
        "orcid",
        "ORCID-public-client-terms",
        "datasets/dataset-manifest.yaml#orcid",
        false,
        restricted = true
      ),
      "derived-graph" -> DatasetTextLicense(
        "derived-graph",
        "ScholarChain-generated-context",
        "Phase6SourceProof:accepted-run-artifacts",
        true
      )
    )
    if (dblpSnapshotTermsVerified)
      common.updated(
        "dblp",
        DatasetTextLicense(
          "dblp",
          "CC0-1.0-snapshot-verified",
          "datasets/dataset-manifest.yaml#dblp;docs/agent-runs/phase-03/official-source-evidence.md",
          true
        )
      )
    else common
  }

  /** Exact source-record lookup only. Ambiguous IDs fail closed; DOI shape is never used as a
    * license proxy.
    */
  def exactSourceResolver(
      idsByDataset: Map[String, Set[String]]
  ): Option[String] => Option[String] = {
    val reverse = idsByDataset.toVector
      .flatMap { case (dataset, ids) => ids.toVector.map(_ -> dataset) }
      .groupMap(_._1)(_._2)
    require(
      reverse.values.forall(_.distinct.size == 1),
      "source record ID maps to multiple datasets"
    )
    id => id.flatMap(value => reverse.get(value).flatMap(_.headOption))
  }
}

final case class SemanticPreparationResult(
    documents: Vector[PreparedSemanticDocument],
    skippedEmpty: Int,
    skippedUnlicensed: Int,
    skippedUnsupported: Int,
    duplicateIdentical: Int,
    routeCounts: Map[String, Int],
    skippedRows: Vector[SemanticRowDisposition]
)

final case class SemanticRowDisposition(
    entityId: Option[String],
    documentType: String,
    evidenceRelation: String,
    evidenceKey: Option[String],
    sourceRecordId: Option[String],
    state: String,
    reason: String
)

final case class CompactSemanticEvidence(
    vectorKey: String,
    distance: Double,
    entityId: Option[String],
    researcherId: Option[String],
    communityId: Option[String],
    topicId: Option[String],
    institutionId: Option[String],
    documentType: String,
    sourceDataset: String,
    runId: String,
    sourceSnapshot: String,
    run: RunProvenance,
    windowLabel: Option[String],
    modelVersion: String,
    templateVersion: String,
    chunkerVersion: String,
    chunkOrdinal: Int,
    uncertainty: String,
    sourceText: SourceReference,
    textUtf8: Vector[Byte],
    retrievedTextIsUntrustedData: Boolean = true
)

final case class CompactSemanticContext(items: Vector[CompactSemanticEvidence]) {
  require(items.forall(_.retrievedTextIsUntrustedData))

  /** Semantic neighbors can describe subject matter; they never authorize graph calculations. */
  val graphMetricsAreAuthoritativeElsewhere: Boolean = true
}

final case class SemanticContextBounds(maxItems: Int, maxTotalTextBytes: Long) {
  require(maxItems > 0 && maxTotalTextBytes > 0)
}

/** Deterministic, bounded UTF-8 rendering. It emits only producer-supplied descriptive fields;
  * generated researcher metrics, path statuses and community sizes are labeled derived hints. Exact
  * graph answers remain the responsibility of graph/metric stores.
  */
object SemanticPreparation {
  private val routeByType = Map(
    "researcher" -> "researcher-profile-v1",
    "community" -> "collaboration-community-v1",
    "paper" -> "paper-abstract-v1",
    "path" -> "collaboration-path-v1",
    "topic" -> "topic-institution-summary-v1",
    "institution" -> "topic-institution-summary-v1"
  )

  private def clean(value: String): String =
    Normalizer.normalize(value, Normalizer.Form.NFC).replace("\r\n", "\n").replace('\r', '\n')

  private def rendered(row: SemanticProducerRow): Option[String] = {
    val value = row.summaryText.map(clean).filter(_.trim.nonEmpty)
    value.map { text =>
      val body = row.summaryType match {
        case "researcher" => s"Derived researcher context (not authoritative metrics): $text"
        case "community"  => s"Derived community context (not an exact graph result): $text"
        case "path"       => s"Derived path context (not a shortest-path guarantee): $text"
        case "paper"      =>
          // The accepted producer currently supplies title/year only. Never call it an abstract.
          s"Paper title metadata (abstract unavailable): ${text.stripPrefix("Paper: ")}"
        case "topic"       => s"Producer topic label: $text"
        case "institution" => s"Producer institution label: $text"
        case _             => text
      }
      val context = row.contextTerms.map(clean).filter(_.nonEmpty).distinct.sorted
      val contextLine =
        if (context.isEmpty) "" else s"\nEvidence-linked context: ${context.mkString("; ")}"
      val filterLine =
        if (row.topicId.isDefined || row.institutionId.isDefined)
          "\nScalar topic/institution filter tags are representative only; complete linked IDs and labels are retained in this document."
        else ""
      s"$body$contextLine$filterLine\nProducer state: ${clean(row.producerState)}; uncertainty: ${clean(row.uncertainty)}"
    }
  }

  /** Splits on Unicode code points without splitting surrogate pairs. Bound is encoded UTF-8 bytes.
    */
  private def chunks(text: String, byteLimit: Int): Vector[String] = {
    val out = Vector.newBuilder[String]
    val current = new StringBuilder
    var currentBytes = 0
    var i = 0
    while (i < text.length) {
      val cp = text.codePointAt(i)
      val piece = new String(Character.toChars(cp))
      val bytes = piece.getBytes(StandardCharsets.UTF_8).length
      if (currentBytes + bytes > byteLimit && current.nonEmpty) {
        out += current.result()
        current.clear()
        currentBytes = 0
      }
      // A single code point always fits the configured positive limit (UTF-8 max is four bytes).
      require(bytes <= byteLimit, "chunk byte limit is smaller than one Unicode code point")
      current.append(piece)
      currentBytes += bytes
      i += Character.charCount(cp)
    }
    if (current.nonEmpty) out += current.result()
    out.result()
  }

  def prepare(
      rows: Vector[SemanticProducerRow],
      run: RunProvenance,
      sourcePointers: Map[(String, String), Vector[SourceReference]],
      policy: SemanticPreparationPolicy
  ): SemanticPreparationResult = prepareArtifacts(
    rows.map(row =>
      SemanticProducerArtifact(
        row,
        run,
        sourcePointers
          .getOrElse(row.evidenceRelation -> row.evidenceKey.getOrElse(""), Vector.empty),
        Vector.empty,
        None
      )
    ),
    policy
  )

  /** Use this entry point when one accepted source contains multiple selected windows. Each window
    * group retains its own exact RunProvenance; callers may not merge those groups.
    */
  def prepareArtifacts(
      artifacts: Vector[SemanticProducerArtifact],
      policy: SemanticPreparationPolicy
  ): SemanticPreparationResult = {
    require(
      artifacts.forall(a => a.row.windowStartYear.isDefined == a.row.windowEndYear.isDefined),
      "malformed window"
    )
    val seen = scala.collection.mutable.Map.empty[(String, String, String), String]
    val documents = Vector.newBuilder[PreparedSemanticDocument]
    val skippedRows = Vector.newBuilder[SemanticRowDisposition]
    var empty = 0
    var unlicensed = 0
    var unsupported = 0
    var duplicates = 0
    artifacts
      .sortBy(a =>
        (
          a.row.summaryType,
          a.row.entityId.getOrElse(""),
          a.row.windowLabel.getOrElse(""),
          a.row.evidenceKey.getOrElse("")
        )
      )
      .foreach { artifact =>
        val row = artifact.row
        val run = artifact.run
        val route = routeByType.get(row.summaryType)
        val text = rendered(row)
        val dispositionBase = SemanticRowDisposition(
          row.entityId,
          row.summaryType,
          row.evidenceRelation,
          row.evidenceKey,
          row.sourceRecordId,
          row.producerState,
          ""
        )
        val license = policy.licenseEvidenceByDataset.get(row.sourceDataset)
        val licensed = license.exists(l =>
          l.datasetId == row.sourceDataset && l.permitsTextReuse &&
            (!l.restricted || policy.explicitlyPermittedRestrictedDatasets(row.sourceDataset))
        )
        if (route.isEmpty) {
          unsupported += 1
          skippedRows += dispositionBase.copy(reason = "unsupported-summary-type")
        } else if (!licensed) {
          unlicensed += 1
          skippedRows += dispositionBase.copy(reason = "missing-or-insufficient-license-evidence")
        } else if (text.isEmpty) {
          empty += 1
          val reason =
            if (row.summaryType == "path" && !row.producerState.equalsIgnoreCase("found"))
              s"path-status-${row.producerState}"
            else if (row.summaryText.isEmpty) "missing-text"
            else "empty-text"
          skippedRows += dispositionBase.copy(reason = reason)
        } else {
          val entityId = row.entityId.filter(_.nonEmpty).getOrElse {
            throw new IllegalArgumentException("semantic producer row lacks canonical entity_id")
          }
          val label = row.windowLabel.filter(_.nonEmpty)
          val start = row.windowStartYear
          val end = row.windowEndYear
          require(
            start.isDefined == end.isDefined,
            "window start/end must both be present or absent"
          )
          require(start.zip(end).forall { case (a, b) => a <= b }, "window start exceeds end")
          require(
            run.windowLabel == label && run.windowStart == start && run.windowEnd == end,
            "producer row window differs from the selected provenance window"
          )
          val refs = artifact.sourcePointers
          val sourceArtifacts = artifact.sourceArtifacts
          require(
            sourceArtifacts.nonEmpty,
            "eligible semantic row has no exact accepted local source artifact receipt"
          )
          val normalized = text.get
          val licenseProof = license.get
          val proofReceipts = sourceArtifacts.sortBy(_.path)
          val proofReceiptsJson = Arr.from(
            proofReceipts.map(f =>
              Obj("path" -> f.path, "bytes" -> JsonNumbers.exactLong(f.bytes), "sha256" -> f.sha256)
            )
          )
          val receiptDigest =
            Hashing.sha256(CanonicalJson.render(proofReceiptsJson).getBytes(StandardCharsets.UTF_8))
          val sourceProofDigest = artifact.sourceProof
            .map { proof =>
              Hashing.sha256(
                CanonicalJson
                  .render(
                    Obj(
                      "evidenceRun" -> proof.evidenceRun,
                      "runId" -> proof.runId,
                      "bindingFileSha256" -> proof.bindingFileSha256,
                      "relationInventorySha256" -> proof.relationInventorySha256,
                      "artifactInventorySha256" -> proof.artifactInventorySha256,
                      "storageAuditSha256" -> proof.storageAuditSha256,
                      "filesSha256" -> Hashing.sha256(
                        CanonicalJson
                          .render(
                            Arr.from(
                              proof.files
                                .sortBy(_.path)
                                .map(f =>
                                  Obj(
                                    "path" -> f.path,
                                    "bytes" -> JsonNumbers.exactLong(f.bytes),
                                    "sha256" -> f.sha256
                                  )
                                )
                            )
                          )
                          .getBytes(StandardCharsets.UTF_8)
                      )
                    )
                  )
                  .getBytes(StandardCharsets.UTF_8)
              )
            }
            .getOrElse("unit-fixture-with-explicit-receipts")
          val evidenceEnvelope =
            s"\nEvidence relation/key: ${row.evidenceRelation}/${row.evidenceKey.getOrElse("[missing]")}" +
              s"\nSource record: ${row.sourceRecordId.getOrElse("[missing]")}" +
              s"\nSummary scope: ${row.summaryScope}; dataset: ${row.sourceDataset}; " +
              s"license: ${licenseProof.licenseId}; license evidence: ${(Vector(licenseProof.evidenceId) ++ row.additionalLicenseEvidence).distinct.sorted.mkString(",")}" +
              s"\nSource receipts: count=${sourceArtifacts.size}; sha256=$receiptDigest; proof=$sourceProofDigest" +
              s"\nRun provenance: ${CanonicalJson.render(ContractJson.provenance(run))}"
          val envelopeBytes = evidenceEnvelope.getBytes(StandardCharsets.UTF_8).length
          val contentLimit = policy.maxChunkUtf8Bytes - envelopeBytes
          require(contentLimit >= 4, "chunk byte cap cannot hold the required provenance envelope")
          val identityMaterial = Obj(
            "index" -> route.get,
            "entityId" -> entityId,
            "documentType" -> row.summaryType,
            "run" -> ContractJson.provenance(run),
            "topicId" -> row.topicId.getOrElse(""),
            "institutionId" -> row.institutionId.getOrElse(""),
            "researcherId" -> row.researcherId.getOrElse(""),
            "communityId" -> row.communityId.getOrElse(""),
            "sourceDataset" -> row.sourceDataset,
            "sourceRecordId" -> row.sourceRecordId.getOrElse(""),
            "evidenceRelation" -> row.evidenceRelation,
            "evidenceKey" -> row.evidenceKey.getOrElse(""),
            "summaryScope" -> row.summaryScope,
            "producerState" -> row.producerState,
            "uncertainty" -> row.uncertainty,
            "contextTerms" -> Arr.from(row.contextTerms.sorted),
            "additionalLicenseEvidence" -> Arr.from(row.additionalLicenseEvidence.distinct.sorted),
            "sourceArtifacts" -> Arr.from(
              sourceArtifacts
                .sortBy(_.path)
                .map(f =>
                  Obj(
                    "path" -> f.path,
                    "bytes" -> JsonNumbers.exactLong(f.bytes),
                    "sha256" -> f.sha256
                  )
                )
            ),
            "sourcePointers" -> Arr.from(
              refs
                .sortBy(_.uri)
                .map(r =>
                  Obj(
                    "uri" -> r.uri,
                    "versionId" -> r.versionId,
                    "sha256" -> r.sha256,
                    "bytes" -> JsonNumbers.exactLong(r.bytes)
                  )
                )
            ),
            "licenseEvidence" -> licenseProof.evidenceId,
            "sourceProof" -> sourceProofDigest,
            "licenseId" -> licenseProof.licenseId,
            "templateVersion" -> policy.templateVersion,
            "chunkerVersion" -> policy.chunkerVersion,
            "maxChunkUtf8Bytes" -> policy.maxChunkUtf8Bytes
          )
          val fingerprint = Hashing.sha256(
            (CanonicalJson.render(identityMaterial) + normalized).getBytes(StandardCharsets.UTF_8)
          )
          val uniqueKey = (route.get, entityId, s"${label.getOrElse("all")}|${run.runId}")
          val prior = seen.get(uniqueKey)
          if (prior.exists(_ != fingerprint))
            throw new IllegalArgumentException(s"conflicting duplicate semantic key: $uniqueKey")
          if (prior.contains(fingerprint)) {
            duplicates += 1
            skippedRows += dispositionBase.copy(reason = "identical-duplicate-collapsed")
          } else {
            seen.update(uniqueKey, fingerprint)
            chunks(normalized, contentLimit).zipWithIndex.foreach { case (chunk, ordinal) =>
              val proofChunk = chunk + evidenceEnvelope
              val bytes = proofChunk.getBytes(StandardCharsets.UTF_8).toVector
              val chunkIdentity = Hashing.sha256(
                (fingerprint + s"|$ordinal|${Hashing.sha256(bytes.toArray)}")
                  .getBytes(StandardCharsets.UTF_8)
              )
              val id = s"semantic-doc:$chunkIdentity"
              documents += PreparedSemanticDocument(
                index = route.get,
                documentId = id,
                entityId = entityId,
                textUtf8 = bytes,
                sourceDataset = row.sourceDataset,
                documentType = row.summaryType,
                windowLabel = label,
                windowStartYear = start,
                windowEndYear = end,
                topicId = row.topicId,
                institutionId = row.institutionId,
                researcherId = row.researcherId
                  .orElse(if (row.summaryType == "researcher") Some(entityId) else None),
                communityId = row.communityId
                  .orElse(if (row.summaryType == "community") Some(entityId) else None),
                run = run,
                sources = refs,
                sourceArtifacts = sourceArtifacts,
                licenseEvidence = (Vector(
                  license.get.evidenceId,
                  sourceProofDigest
                ) ++ row.additionalLicenseEvidence).distinct.sorted,
                templateVersion = policy.templateVersion,
                chunkerVersion = policy.chunkerVersion,
                chunkOrdinal = ordinal
              )
            }
          }
        }
      }
    val result = documents.result()
    SemanticPreparationResult(
      result,
      empty,
      unlicensed,
      unsupported,
      duplicates,
      result.groupMapReduce(_.index)(_ => 1)(_ + _),
      skippedRows.result()
    )
  }

  /** Adapts only an integrity-validated local Phase6 fixture and its independently supplied source
    * proof. It never invents a cloud URI or published source version.
    */
  def fromValidatedPhase6(
      validated: ValidatedPhase6Run,
      sourceProof: Phase6SourceProof,
      datasetForSourceRecord: Option[String] => Option[String],
      policy: SemanticPreparationPolicy
  ): SemanticPreparationResult = {
    require(
      sourceProof.runId == validated.run.runId,
      "source proof run differs from validated producer run"
    )
    val relation = validated.relation("semantic-summaries")
    val proofByPath = sourceProof.files.map(f => f.path -> f).toMap
    val relationFiles = relation.sourceArtifacts
    require(
      relationFiles.nonEmpty,
      "validated semantic relation lacks exact producer file receipts"
    )
    val inputsForRendering = Vector(
      "semantic-summaries",
      "works",
      "authorships",
      "topics",
      "institutions",
      "communities",
      "paths",
      "authorship-observations",
      "work-year-conflicts"
    )
      .flatMap(name => validated.relation(name).sourceArtifacts)
    val renderingFiles = inputsForRendering.distinct.sortBy(_.path)
    require(inputsForRendering.nonEmpty, "validated source relations lack exact file receipts")
    require(
      inputsForRendering.forall(file => proofByPath.get(file.path).contains(file)),
      "semantic or joined producer receipts are not covered by independent source proof"
    )
    val workRows = validated.relation("works").rows
    val authorRows = validated.relation("authorships").rows
    val topicRows = validated.relation("topics").rows
    val topicDetails = topicRows.flatMap { r =>
      for {
        id <- r.obj.get("topic_id").collect { case Str(v) => v }
        label <- r.obj.get("label").collect { case Str(v) => v }
      } yield id -> (label, r.obj.get("source_record_id").collect { case Str(v) => v })
    }.toMap
    val institutionRows = validated.relation("institutions").rows
    val institutionDetails = institutionRows.flatMap { r =>
      for {
        id <- r.obj.get("institution_id").collect { case Str(v) => v }
        label <- r.obj.get("name").collect { case Str(v) => v }
      } yield id -> (label, r.obj.get("source_record_id").collect { case Str(v) => v })
    }.toMap
    val worksByResearcher = authorRows
      .flatMap(r =>
        for {
          researcher <- r.obj.get("researcher_id").collect { case Str(v) => v }
          work <- r.obj.get("work_id").collect { case Str(v) => v }
        } yield researcher -> work
      )
      .groupMap(_._1)(_._2)
    val authorshipObservationRows = validated.relation("authorship-observations").rows
    def observationStatus(row: Value): String =
      row.obj.get("status") match {
        case Some(Str(value)) if value.trim.nonEmpty => clean(value)
        case _                                       => "missing/unknown"
      }
    def observationTerm(row: Value, excludedFromWindow: Boolean = false): String = {
      def value(name: String): String = row.obj.get(name) match {
        case Some(Str(text)) if text.nonEmpty => clean(text)
        case _                                => "[missing]"
      }
      val observationYear = row.obj.get("year") match {
        case Some(Num(v)) if v.isFinite && v == Math.rint(v) => v.toLong.toString
        case _                                               => "missing/unknown"
      }
      val windowNote =
        if (excludedFromWindow) "; year unknown, excluded from selected temporal context" else ""
      s"Authorship observation state: ${observationStatus(row)}; year=$observationYear$windowNote; work=${value("work_id")}; " +
        s"mention=${value("mention_id")}; source=${value("source_record_id")}; " +
        s"provenance=${value("provenance_ref")}; decisionProvenance=${value("decision_provenance_ref")}; " +
        s"confidence not asserted"
    }
    val observationsByResearcher = authorshipObservationRows
      .flatMap(row => row.obj.get("researcher_id").collect { case Str(id) => id -> row })
      .groupMap(_._1)(_._2)
    val observationsByWork = authorshipObservationRows
      .flatMap(row => row.obj.get("work_id").collect { case Str(id) => id -> row })
      .groupMap(_._1)(_._2)
    def observationTerms(
        rows: Vector[Value],
        start: Option[Int],
        end: Option[Int],
        scope: String
    ): Vector[String] = {
      val temporal = start.isDefined || end.isDefined
      def rowYear(row: Value): Option[Int] = row.obj.get("year") match {
        case Some(Num(v))
            if v.isFinite && v == Math.rint(v) && v >= Int.MinValue && v <= Int.MaxValue =>
          Some(v.toInt)
        case _ => None
      }
      val inWindow = rows
        .filter { row =>
          val year = rowYear(row)
          if (temporal) year.exists(y => start.forall(y >= _) && end.forall(y <= _)) else true
        }
        .map(observationTerm(_))
      val unknownExcluded =
        if (temporal)
          rows
            .filter(rowYear(_).isEmpty)
            .map(row => observationTerm(row, excludedFromWindow = true))
        else Vector.empty
      val terms = (inWindow ++ unknownExcluded).distinct.sorted
      if (terms.nonEmpty) terms
      else
        Vector(
          "Authorship observation state: missing/unknown; no exact " + scope + " rows in selected provenance scope; confidence not asserted"
        )
    }
    def researcherObservationTerms(
        researchers: Vector[String],
        start: Option[Int],
        end: Option[Int]
    ): Vector[String] = {
      val rows = researchers.distinct.flatMap(observationsByResearcher.getOrElse(_, Vector.empty))
      observationTerms(rows, start, end, "researcher-linked")
    }
    def workObservationTerms(workId: String, start: Option[Int], end: Option[Int]): Vector[String] =
      observationTerms(
        observationsByWork.getOrElse(workId, Vector.empty),
        start,
        end,
        "work=" + workId
      )
    val workYearConflicts = validated
      .relation("work-year-conflicts")
      .rows
      .flatMap { row =>
        row.obj.get("work_id").collect { case Str(id) =>
          val kind = row.obj
            .get("conflict_type")
            .collect { case Str(v) => clean(v) }
            .getOrElse("missing/unknown")
          val count = row.obj
            .get("known_year_count")
            .collect {
              case Num(v)
                  if v.isFinite && v == Math.rint(v) && v >= 0 && v <= Long.MaxValue.toDouble =>
                v.toLong.toString
            }
            .getOrElse("missing/unknown")
          val conflictPolicy =
            row.obj.get("policy").collect { case Str(v) => clean(v) }.getOrElse("missing/unknown")
          id -> s"Work-year conflict state: $kind; knownYearCount=$count; policy=$conflictPolicy"
        }
      }
      .groupMap(_._1)(_._2)
    val workById =
      workRows.flatMap(r => r.obj.get("work_id").collect { case Str(v) => v -> r }).toMap
    def permittedDataset(dataset: String): Option[DatasetTextLicense] =
      policy.licenseEvidenceByDataset.get(dataset).filter { evidence =>
        evidence.datasetId == dataset && evidence.permitsTextReuse &&
        (!evidence.restricted || policy.explicitlyPermittedRestrictedDatasets(dataset))
      }
    def workDimensions(work: Value, yearUnknown: Boolean): LinkedWorkContext = {
      val yearPrefix = if (yearUnknown) "[year unknown] " else ""
      def ids(field: String): Vector[String] = work.obj.get(field) match {
        case Some(Arr(values)) => values.toVector.collect { case Str(v) => v }.distinct.sorted
        case _                 => Vector.empty
      }
      val topics = ids("topic_ids").flatMap { id =>
        topicDetails.get(id).flatMap { case (label, sourceRecord) =>
          datasetForSourceRecord(sourceRecord).flatMap(permittedDataset).map { evidence =>
            (
              id,
              s"${yearPrefix}topic: $label ($id)",
              s"${evidence.datasetId}|${evidence.licenseId}|${evidence.evidenceId}|${sourceRecord.getOrElse("")}"
            )
          }
        }
      }
      val institutions = ids("institution_ids").flatMap { id =>
        institutionDetails.get(id).flatMap { case (label, sourceRecord) =>
          datasetForSourceRecord(sourceRecord).flatMap(permittedDataset).map { evidence =>
            (
              id,
              s"${yearPrefix}institution: $label ($id)",
              s"${evidence.datasetId}|${evidence.licenseId}|${evidence.evidenceId}|${sourceRecord.getOrElse("")}"
            )
          }
        }
      }
      LinkedWorkContext(
        topicIds = topics.map(_._1).distinct.sorted,
        institutionIds = institutions.map(_._1).distinct.sorted,
        terms = (topics.map(_._2) ++ institutions.map(_._2)).distinct.sorted,
        licenseEvidence = (topics.map(_._3) ++ institutions.map(_._3)).distinct.sorted
      )
    }
    def mergeContexts(contexts: Vector[LinkedWorkContext]): LinkedWorkContext =
      LinkedWorkContext(
        topicIds = contexts.flatMap(_.topicIds).distinct.sorted,
        institutionIds = contexts.flatMap(_.institutionIds).distinct.sorted,
        terms = contexts.flatMap(_.terms).distinct.sorted,
        licenseEvidence = contexts.flatMap(_.licenseEvidence).distinct.sorted
      )
    def contextForWorks(
        works: Vector[Value],
        start: Option[Int],
        end: Option[Int]
    ): LinkedWorkContext =
      val contexts = works.flatMap { work =>
        val year =
          work.obj.get("year").collect { case Num(v) if v.isFinite && v == Math.rint(v) => v.toInt }
        val temporal = start.isDefined || end.isDefined
        val within =
          if (temporal) year.exists(y => start.forall(y >= _) && end.forall(y <= _)) else true
        if (within) {
          val workId = work.obj.get("work_id").collect { case Str(v) => v }.getOrElse("[missing]")
          val dimensionContext = workDimensions(work, year.isEmpty && !temporal)
          Some(
            dimensionContext.copy(terms =
              dimensionContext.terms ++
                workYearConflicts.getOrElse(
                  workId,
                  Vector(s"Work-year conflict state: no row recorded for work=$workId")
                ) ++
                workObservationTerms(workId, start, end)
            )
          )
        } else None
      }
      val unknownYearStates =
        if (start.isDefined || end.isDefined)
          works
            .filter { work =>
              work.obj.get("year") match {
                case Some(Num(v)) if v.isFinite && v == Math.rint(v) => false
                case _                                               => true
              }
            }
            .flatMap { work =>
              val workId =
                work.obj.get("work_id").collect { case Str(v) => v }.getOrElse("[missing]")
              val states = workYearConflicts.getOrElse(
                workId,
                Vector(s"Work-year conflict state: no row recorded for work=$workId")
              ) ++
                workObservationTerms(workId, start, end)
              states.map(term =>
                s"Excluded from selected temporal work context because work year is missing/unknown: $term"
              )
            }
        else Vector.empty
      val merged = mergeContexts(contexts)
      merged.copy(terms = (merged.terms ++ unknownYearStates).distinct.sorted)
    def contextForResearchers(
        researchers: Vector[String],
        start: Option[Int],
        end: Option[Int]
    ): LinkedWorkContext = {
      val works = researchers
        .flatMap(worksByResearcher.getOrElse(_, Vector.empty))
        .distinct
        .flatMap(workById.get)
      val linked = contextForWorks(works, start, end)
      val identityTerms = researcherObservationTerms(researchers, start, end)
      linked.copy(terms = (linked.terms ++ identityTerms).distinct.sorted)
    }
    def rowInt(value: Value, name: String): Option[Int] = value.obj.get(name) match {
      case None | Some(Null) => None
      case Some(Num(v))
          if v.isFinite && v == Math.rint(v) && v >= Int.MinValue && v <= Int.MaxValue =>
        Some(v.toInt)
      case _ =>
        throw new IllegalArgumentException(
          s"invalid integer field $name in validated Phase6 relation"
        )
    }
    val communityMembers = validated
      .relation("communities")
      .rows
      .flatMap { r =>
        for {
          community <- r.obj.get("community_id").collect { case Str(v) => v }
          researcher <- r.obj.get("researcher_id").collect { case Str(v) => v }
          window <- r.obj.get("window_label").collect { case Str(v) => v }
          runId <- r.obj.get("run_id").collect { case Str(v) => v }
        } yield (
          (community, window, rowInt(r, "window_start"), rowInt(r, "window_end"), runId),
          researcher
        )
      }
      .groupMap(_._1)(_._2)
    val paths = validated.relation("paths").rows
    def exactPathRows(
        id: String,
        label: Option[String],
        start: Option[Int],
        end: Option[Int]
    ): Vector[Value] = {
      val endpoints = id.takeWhile(_ != '|').split("->", -1)
      if (endpoints.length != 2) Vector.empty
      else
        paths.filter { p =>
          p.obj.get("source_id").contains(Str(endpoints(0))) &&
          p.obj.get("target_id").contains(Str(endpoints(1))) &&
          p.obj.get("window_label").contains(Str(label.getOrElse(""))) &&
          rowInt(p, "window_start") == start && rowInt(p, "window_end") == end &&
          p.obj.get("run_id").contains(Str(validated.run.runId))
        }
    }
    val semanticArtifacts = relation.rows.map { value =>
      def str(name: String): Option[String] = value.obj.get(name).collect { case Str(v) => v }
      def int(name: String): Option[Int] = rowInt(value, name)
      val kind = str("summary_type").getOrElse("")
      val id = str("entity_id")
      val sourceRecord = str("source_record_id")
      require(
        str("run_id").contains(validated.run.runId),
        "semantic row run ID differs from validated provenance"
      )
      require(
        str("source_snapshot").contains(validated.run.sourceSnapshot),
        "semantic row snapshot differs from validated provenance"
      )
      require(
        str("policy_version").contains(validated.run.policyVersion),
        "semantic row policy differs from validated provenance"
      )
      val rowLabel = str("window_label")
      val rowStart = int("window_start")
      val rowEnd = int("window_end")
      val dataset =
        if (Set("researcher", "community", "path")(kind)) Some("derived-graph")
        else datasetForSourceRecord(sourceRecord)
      val communityRawId = id.map(_.takeWhile(_ != '|'))
      val pathMatches =
        if (kind == "path") exactPathRows(id.getOrElse(""), rowLabel, rowStart, rowEnd)
        else Vector.empty
      require(
        pathMatches.size <= 1,
        "conflicting duplicate exact path evidence for semantic path row"
      )
      val pathMatch = pathMatches.headOption
      val pathStatus = pathMatch.flatMap(_.obj.get("status").collect { case Str(v) => v })
      val pathFound = kind != "path" || pathStatus.exists(_.equalsIgnoreCase("found"))
      val (linkedContext, context) = kind match {
        case "researcher" =>
          val linked = contextForResearchers(id.toVector, rowStart, rowEnd)
          (linked, linked.terms)
        case "community" =>
          val communityId = communityRawId.getOrElse("")
          val memberKey =
            (communityId, rowLabel.getOrElse(""), rowStart, rowEnd, validated.run.runId)
          val memberIds = communityMembers.getOrElse(memberKey, Vector.empty)
          val linked = contextForResearchers(memberIds, rowStart, rowEnd)
          (linked, linked.terms)
        case "paper" =>
          val linked = contextForWorks(id.flatMap(workById.get).toVector, rowStart, rowEnd)
          (linked, linked.terms)
        case "path" if pathFound =>
          val path = pathMatch.get
          def ids(name: String): Vector[String] = path.obj.get(name) match {
            case Some(Arr(values)) => values.toVector.collect { case Str(v) => v }
            case _                 => Vector.empty
          }
          val pathResearchers = ids("path_researchers")
          val pathWorks = ids("path_work_ids")
          require(
            pathResearchers.size >= 2 && pathWorks.size == pathResearchers.size - 1,
            "Found path lacks a complete researcher/work evidence sequence"
          )
          val pathTerms = Vector(
            s"Stored producer path researchers (retrieve exact graph path for authority): ${pathResearchers.mkString(" -> ")}",
            s"Stored producer supporting work IDs: ${pathWorks.mkString(" -> ")}"
          )
          (LinkedWorkContext(), pathTerms)
        case "path" => (LinkedWorkContext(), Vector.empty)
        case _      => (LinkedWorkContext(), Vector.empty)
      }
      val sourceStateLabels = context
        .flatMap { term =>
          if (term.startsWith("Authorship observation state: "))
            Some(term.stripPrefix("Authorship observation state: ").takeWhile(_ != ';'))
          else if (term.startsWith("Work-year conflict state: "))
            Some(term.stripPrefix("Work-year conflict state: ").takeWhile(_ != ';'))
          else None
        }
        .distinct
        .sorted
      val row = SemanticProducerRow(
        entityId = id,
        summaryType = kind,
        summaryText = if (pathFound) str("summary_text") else None,
        evidenceRelation = str("evidence_relation").getOrElse("semantic-summaries"),
        evidenceKey = str("evidence_key"),
        sourceRecordId = sourceRecord,
        summaryScope = str("summary_scope").getOrElse("unknown"),
        windowLabel = str("window_label"),
        windowStartYear = int("window_start"),
        windowEndYear = int("window_end"),
        topicId = if (kind == "topic") id else linkedContext.topicIds.headOption,
        institutionId = if (kind == "institution") id else linkedContext.institutionIds.headOption,
        researcherId = if (kind == "researcher") id else None,
        communityId = if (kind == "community") communityRawId else None,
        sourceDataset = dataset.getOrElse("unmapped-source"),
        contextTerms = context,
        producerState =
          if (kind == "path") pathStatus.getOrElse("path-evidence-missing")
          else if (str("summary_text").exists(_.trim.nonEmpty)) "accepted"
          else "missing-or-empty",
        uncertainty =
          if (kind == "path") "stored producer path evidence; not a shortest-path guarantee"
          else if (sourceStateLabels.nonEmpty)
            s"producer identity/year states=${sourceStateLabels.mkString(",")}; confidence not asserted"
          else if (context.nonEmpty) "topic-context-derived-from-authorship"
          else "producer-context-only",
        additionalLicenseEvidence = linkedContext.licenseEvidence
      )
      val rowRun = validated.run.copy(
        windowLabel = row.windowLabel,
        windowStart = row.windowStartYear,
        windowEnd = row.windowEndYear
      )
      SemanticProducerArtifact(row, rowRun, Vector.empty, renderingFiles, Some(sourceProof))
    }
    val institutionRelation = validated.relation("institutions")
    val institutionArtifacts = institutionRelation.rows.map { value =>
      def str(name: String): Option[String] = value.obj.get(name).collect { case Str(v) => v }
      val entityId = str("institution_id")
      val label = str("name").filter(_.trim.nonEmpty)
      val sourceRecord = str("source_record_id")
      val dataset = datasetForSourceRecord(sourceRecord)
      val row = SemanticProducerRow(
        entityId = entityId,
        summaryType = "institution",
        summaryText = label.map(name => s"Institution: ${clean(name)}"),
        evidenceRelation = "institutions",
        evidenceKey = entityId,
        sourceRecordId = sourceRecord,
        summaryScope = "source-lineage",
        windowLabel = None,
        windowStartYear = None,
        windowEndYear = None,
        institutionId = entityId,
        sourceDataset = dataset.getOrElse("unmapped-source"),
        producerState = if (label.isDefined) "accepted" else "missing-label",
        uncertainty = "source-label-only"
      )
      SemanticProducerArtifact(
        row,
        validated.run.copy(windowLabel = None, windowStart = None, windowEnd = None),
        Vector.empty,
        renderingFiles,
        Some(sourceProof)
      )
    }
    val prepared = prepareArtifacts(semanticArtifacts ++ institutionArtifacts, policy)
    val unlinkedObservationStates = authorshipObservationRows.flatMap { observation =>
      val missingResearcher = observation.obj.get("researcher_id").forall(_ == Null)
      if (!missingResearcher) None
      else {
        val status = observationStatus(observation)
        val key = observation.obj
          .get("mention_id")
          .collect { case Str(v) => v }
          .orElse(observation.obj.get("provenance_ref").collect { case Str(v) => v })
        val sourceRecord = observation.obj.get("source_record_id").collect { case Str(v) => v }
        Some(
          SemanticRowDisposition(
            entityId = None,
            documentType = "authorship-observation",
            evidenceRelation = "authorship-observations",
            evidenceKey = key,
            sourceRecordId = sourceRecord,
            state = status,
            reason = "unlinked identity state retained; no canonical researcher was inferred"
          )
        )
      }
    }
    prepared.copy(skippedRows = prepared.skippedRows ++ unlinkedObservationStates)
  }

  /** Stable export rows for the bounded real-model runner: text bytes/hash plus route and
    * provenance metadata. No vector is generated or padded here.
    */
  def corpusExport(
      result: SemanticPreparationResult
  ): Vector[(PreparedSemanticDocument, EmbeddingInput)] =
    result.documents.map { document =>
      val bytes = document.textUtf8.toArray
      document -> EmbeddingInput(document.textUtf8, Hashing.sha256(bytes))
    }

  /** Resolve hits only through exact immutable source references and enforce compact context caps.
    */
  def compactContext(
      hits: Vector[SemanticHit],
      retriever: SemanticRetriever,
      bounds: SemanticContextBounds
  ): CompactSemanticContext = {
    require(hits.size <= bounds.maxItems, "semantic hit count exceeds context bound")
    var totalBytes = 0L
    val items = hits.map { hit =>
      require(hit.distance.isFinite, "semantic distance must be finite")
      require(
        hit.sourceText.bytes <= bounds.maxTotalTextBytes - totalBytes,
        "semantic context bytes exceed bound before source read"
      )
      val bytes = retriever.readText(hit)
      require(
        bytes.size.toLong == hit.sourceText.bytes,
        "retrieved semantic text byte length mismatch"
      )
      require(
        Hashing.sha256(bytes.toArray) == hit.sourceText.sha256,
        "retrieved semantic text hash mismatch"
      )
      totalBytes = Math.addExact(totalBytes, bytes.size.toLong)
      require(totalBytes <= bounds.maxTotalTextBytes, "semantic context bytes exceed bound")
      val metadata = hit.metadata
      def string(name: String): String = metadata.obj.get(name) match {
        case Some(Str(v)) => v
        case _            =>
          throw new IllegalArgumentException(s"semantic hit missing or invalid metadata $name")
      }
      def optionalString(name: String): Option[String] = metadata.obj.get(name) match {
        case None | Some(Null) => None
        case Some(Str(v))      => Some(v)
        case _                 =>
          throw new IllegalArgumentException(s"semantic hit has invalid optional metadata $name")
      }
      def exactInteger(name: String, min: Long, max: Long): Long = metadata.obj.get(name) match {
        case Some(Num(v))
            if v.isFinite && v == Math.rint(v) && v >= min.toDouble && v <= max.toDouble =>
          v.toLong
        case _ =>
          throw new IllegalArgumentException(
            s"semantic hit missing or invalid integer metadata $name"
          )
      }
      def year(name: String): Option[Int] = metadata.obj.get(name) match {
        case None | Some(Null) => None
        case Some(Num(v))
            if v.isFinite && v == Math.rint(v) && v >= Int.MinValue && v <= Int.MaxValue =>
          Some(v.toInt)
        case _ =>
          throw new IllegalArgumentException(s"semantic hit has invalid year metadata $name")
      }
      require(
        string("textS3Uri") == hit.sourceText.uri && string(
          "textVersionId"
        ) == hit.sourceText.versionId,
        "semantic hit text pointer metadata differs from exact returned pointer"
      )
      require(
        string("textHash") == hit.sourceText.sha256 &&
          exactInteger("textBytes", 0L, JsonNumbers.maxExactInteger) == hit.sourceText.bytes,
        "semantic hit text hash/length metadata differs from exact returned pointer"
      )
      val start = year("windowStartYear")
      val end = year("windowEndYear")
      require(start.isDefined == end.isDefined, "semantic hit window bounds are incomplete")
      val run = RunProvenance(
        runId = string("runId"),
        sourceSnapshot = string("sourceSnapshot"),
        policyVersion = string("policyVersion"),
        windowLabel = optionalString("windowLabel"),
        windowStart = start,
        windowEnd = end,
        sourceHash = string("sourceHash"),
        identityResolutionHash = string("identityResolutionHash"),
        policyHash = string("policyHash"),
        codeHash = string("codeHash"),
        buildHash = string("buildHash")
      )
      CompactSemanticEvidence(
        vectorKey = hit.key,
        distance = hit.distance,
        entityId = optionalString("entityId"),
        researcherId = optionalString("researcherId"),
        communityId = optionalString("communityId"),
        topicId = optionalString("topicId"),
        institutionId = optionalString("institutionId"),
        documentType = string("documentType"),
        sourceDataset = string("source"),
        runId = string("runId"),
        sourceSnapshot = string("sourceSnapshot"),
        run = run,
        windowLabel = run.windowLabel,
        modelVersion = string("modelVersion"),
        templateVersion = string("templateVersion"),
        chunkerVersion = string("chunkerVersion"),
        chunkOrdinal = exactInteger("chunkOrdinal", 0L, Int.MaxValue.toLong).toInt,
        uncertainty =
          "retrieved semantic context; identity and source scope remain subject to producer provenance",
        sourceText = hit.sourceText,
        textUtf8 = bytes.toVector
      )
    }
    CompactSemanticContext(items)
  }
}
