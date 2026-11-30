package edu.uic.scholarchain.rag

import edu.uic.scholarchain.storage.*
import munit.FunSuite

final class SemanticPreparationSuite extends FunSuite {
  private val digest = "a" * 64
  private val run = RunProvenance(
    "run-phase8-fixture",
    "accepted-fixture-v1",
    "policy-v1",
    Some("2015-2020"),
    Some(2015),
    Some(2020),
    digest,
    digest,
    digest,
    digest,
    digest
  )
  private val sourceFile = InputFileDigest("semantic-summaries/part-00000.parquet", 20, digest)
  private val policy = SemanticPreparationPolicy(
    "phase8-template-v1",
    "unicode-byte-chunker-v1",
    8192,
    Map(
      "dblp-cc0" -> DatasetTextLicense(
        "dblp-cc0",
        "CC0-1.0",
        "docs/agent-runs/phase-03/official-source-evidence.md",
        true
      ),
      "openalex-cc0" -> DatasetTextLicense(
        "openalex-cc0",
        "CC0-1.0",
        "datasets/dataset-manifest.yaml#openalex",
        true
      ),
      "crossref-cc0" -> DatasetTextLicense(
        "crossref-cc0",
        "CC0-1.0",
        "datasets/dataset-manifest.yaml#crossref",
        true
      ),
      "derived-graph" -> DatasetTextLicense(
        "derived-graph",
        "project-derived-graph-context",
        "Phase6SourceProof",
        true
      ),
      "orcid-api" -> DatasetTextLicense(
        "orcid-api",
        "ORCID-public-client-terms",
        "datasets/dataset-manifest.yaml#orcid",
        true,
        restricted = true
      )
    )
  )

  private def row(kind: String, id: String, text: Option[String], dataset: String = "dblp-cc0") =
    SemanticProducerRow(
      Some(id),
      kind,
      text,
      "semantic-summaries",
      Some(id),
      None,
      "window",
      Some("2015-2020"),
      Some(2015),
      Some(2020),
      researcherId = if (kind == "researcher") Some(id) else None,
      communityId = if (kind == "community") Some(id) else None,
      sourceDataset = dataset
    )

  private def prepare(rows: Vector[SemanticProducerRow]) =
    SemanticPreparation.prepareArtifacts(
      rows.map(r => SemanticProducerArtifact(r, run, Vector.empty, Vector(sourceFile))),
      policy
    )

  test("routes all five accepted producer categories deterministically with provenance") {
    val rows = Vector(
      row("researcher", "researcher:1", Some("Derived metrics: P=2, C=3")).copy(
        contextTerms = Vector("distributed systems (topic:1)")
      ),
      row("community", "community:1", Some("Community with 4 researchers")),
      row("paper", "work:1", Some("Paper: Unicode systems; year=2018")),
      row("path", "researcher:1->researcher:2", Some("Path status: found; hops=1")),
      row("topic", "topic:graphs", Some("Topic: graph databases"))
    )
    val first = prepare(rows)
    val second = prepare(rows.reverse)
    assertEquals(first.documents.map(_.documentId), second.documents.map(_.documentId))
    assertEquals(
      first.routeCounts.keySet,
      Set(
        "researcher-profile-v1",
        "collaboration-community-v1",
        "paper-abstract-v1",
        "collaboration-path-v1",
        "topic-institution-summary-v1"
      )
    )
    assert(first.documents.forall(d => d.run == run && d.sourceArtifacts == Vector(sourceFile)))
    assert(first.documents.forall(d => d.templateVersion == policy.templateVersion))
    val paper =
      new String(first.documents.find(_.index == "paper-abstract-v1").get.textUtf8.toArray, "UTF-8")
    assert(paper.contains("abstract unavailable"))
    assert(!paper.toLowerCase.contains("abstract unavailable: paper"))
  }

  test("normalizes Unicode and chunks only at code point boundaries within UTF-8 byte bounds") {
    val result = prepare(
      Vector(
        row(
          "paper",
          "work:unicode",
          Some("Paper: Cafe\u0301 🧪 systems; " + "systems " * 2000 + "year=2018")
        )
      )
    )
    assert(result.documents.size > 1)
    result.documents.foreach { d =>
      assert(d.textUtf8.size <= policy.maxChunkUtf8Bytes)
      val value = new String(d.textUtf8.toArray, "UTF-8")
      assert(!value.contains("\uFFFD"))
      assertEquals(java.text.Normalizer.normalize(value, java.text.Normalizer.Form.NFC), value)
    }
  }

  test("preserves empty, restricted-license and identical duplicate states as counts") {
    val result = prepare(
      Vector(
        row("paper", "empty", Some("  ")),
        row("researcher", "orcid:private-source", Some("Public API profile"), "orcid-api"),
        row("topic", "topic:one", Some("Topic: graphs")),
        row("topic", "topic:one", Some("Topic: graphs"))
      )
    )
    assertEquals(result.skippedEmpty, 1)
    assertEquals(result.skippedUnlicensed, 1)
    assertEquals(result.duplicateIdentical, 1)
    assertEquals(result.documents.size, 1)
  }

  test("rejects conflicting duplicate semantic keys before producing documents") {
    intercept[IllegalArgumentException] {
      prepare(
        Vector(
          row("topic", "topic:one", Some("Topic: graphs")),
          row("topic", "topic:one", Some("Topic: databases"))
        )
      )
    }
  }

  test("rejects mismatched window provenance and missing exact source pointer") {
    val wrongWindow =
      row("topic", "topic:two", Some("Topic: graphs")).copy(windowLabel = Some("all"))
    intercept[IllegalArgumentException](prepare(Vector(wrongWindow)))
    intercept[IllegalArgumentException](
      SemanticPreparation.prepare(
        Vector(row("topic", "topic:three", Some("Topic: graphs"))),
        run,
        Map.empty,
        policy
      )
    )
  }

  test("compact context verifies immutable text and preserves model and complete run provenance") {
    val bytes =
      "Topic: distributed systems\nuncertainty: producer-context-only".getBytes("UTF-8").toVector
    val textRef = SourceReference(
      "s3://semantic-bucket/text/topic-1.txt",
      "version-7",
      Hashing.sha256(bytes.toArray),
      bytes.size
    )
    val model =
      EmbeddingModelIdentity("local-onnx", "MiniLM", "pinned-revision", digest, "Apache-2.0", 384)
    val settings = EmbeddingSettingsIdentity("l2", "mean", 256, "chunk-v1", "template-v1", digest)
    val metadata = VectorsJson.metadata(
      VectorMetadata(
        researcherId = None,
        windowStartYear = run.windowStart,
        windowEndYear = run.windowEnd,
        source = "openalex",
        topicId = Some("topic:1"),
        institutionId = None,
        communityId = None,
        documentType = "topic",
        run = run,
        modelVersion = model.version(settings),
        text = textRef,
        templateVersion = "template-v1",
        chunkerVersion = "chunk-v1",
        chunkOrdinal = 0,
        entityId = Some("topic:1")
      )
    )
    val hit = SemanticHit("vector:topic:1", 0.12, metadata, textRef)
    val retriever = new SemanticRetriever {
      def retrieve(query: SemanticQuery): Vector[SemanticHit] = Vector(hit)
      def readText(value: SemanticHit): Vector[Byte] = bytes
    }
    val context =
      SemanticPreparation.compactContext(Vector(hit), retriever, SemanticContextBounds(3, 1024))
    assertEquals(context.items.head.run, run)
    assertEquals(context.items.head.modelVersion, model.version(settings))
    assertEquals(context.items.head.sourceText, textRef)
    assert(context.items.head.retrievedTextIsUntrustedData)
    assert(context.graphMetricsAreAuthoritativeElsewhere)
  }

  test("validated producer adapter enforces temporal joins and uses exact stored path evidence") {
    def record(fields: (String, ujson.Value)*) = ujson.Obj.from(fields)
    def rel(name: String, rows: Vector[ujson.Value]) = RelationRows(
      name,
      rows.headOption.map(_.obj.keys.toVector).getOrElse(Vector.empty),
      rows,
      sourceArtifacts = Vector(sourceFile)
    )
    def summary(
        id: String,
        kind: String,
        text: String,
        key: String,
        label: String,
        start: Option[Int],
        end: Option[Int],
        sourceRecordId: Option[String] = None
    ) = {
      val value = record(
        "entity_id" -> ujson.Str(id),
        "summary_type" -> ujson.Str(kind),
        "summary_text" -> ujson.Str(text),
        "evidence_relation" -> ujson.Str("metrics"),
        "evidence_key" -> ujson.Str(key),
        "source_record_id" -> sourceRecordId.map(ujson.Str(_)).getOrElse(ujson.Null),
        "summary_scope" -> ujson.Str("window"),
        "window_label" -> ujson.Str(label),
        "window_start" -> start.map(v => ujson.Num(v)).getOrElse(ujson.Null),
        "window_end" -> end.map(v => ujson.Num(v)).getOrElse(ujson.Null),
        "run_id" -> ujson.Str(run.runId),
        "source_snapshot" -> ujson.Str(run.sourceSnapshot),
        "policy_version" -> ujson.Str(run.policyVersion)
      )
      value
    }
    def work(id: String, year: ujson.Value, topic: String, institution: String = "inst:one") =
      record(
        "work_id" -> ujson.Str(id),
        "year" -> year,
        "topic_ids" -> ujson.Arr(ujson.Str(topic)),
        "institution_ids" -> ujson.Arr(ujson.Str(institution))
      )
    val semantic = Vector(
      summary(
        "researcher:one",
        "researcher",
        "Researcher window metrics",
        "r1",
        "2015-2020",
        Some(2015),
        Some(2020)
      ),
      summary(
        "researcher:all",
        "researcher",
        "Researcher all-time metrics",
        "r2",
        "all-observed-source",
        None,
        None
      ),
      summary(
        "work:within",
        "paper",
        "Paper: Evidence-based systems; year=2019",
        "paper-within",
        "2015-2020",
        Some(2015),
        Some(2020),
        Some("openalex:paper")
      ),
      summary(
        "community:one|2015-2020",
        "community",
        "Community with 1 researchers",
        "c1",
        "2015-2020",
        Some(2015),
        Some(2020)
      ),
      summary(
        "researcher:one->researcher:two|2015-2020",
        "path",
        "Path status: Found; hops=1",
        "p1",
        "2015-2020",
        Some(2015),
        Some(2020)
      ),
      summary(
        "researcher:one->researcher:three|2015-2020",
        "path",
        "Path status: Disconnected; hops=0",
        "p2",
        "2015-2020",
        Some(2015),
        Some(2020)
      )
    )
    val relations = Vector(
      rel("semantic-summaries", semantic),
      rel(
        "works",
        Vector(
          work("work:within", ujson.Num(2019), "topic:within"),
          work("work:within2", ujson.Num(2018), "topic:within2", "inst:two"),
          work("work:outside", ujson.Num(2022), "topic:outside"),
          work("work:unknown", ujson.Null, "topic:unknown")
        )
      ),
      rel(
        "authorships",
        Vector(
          record(
            "researcher_id" -> ujson.Str("researcher:one"),
            "work_id" -> ujson.Str("work:within")
          ),
          record(
            "researcher_id" -> ujson.Str("researcher:one"),
            "work_id" -> ujson.Str("work:within2")
          ),
          record(
            "researcher_id" -> ujson.Str("researcher:one"),
            "work_id" -> ujson.Str("work:outside")
          ),
          record(
            "researcher_id" -> ujson.Str("researcher:all"),
            "work_id" -> ujson.Str("work:unknown")
          )
        )
      ),
      rel(
        "authorship-observations",
        Vector(
          record(
            "mention_id" -> ujson.Str("mention:conflict"),
            "work_id" -> ujson.Str("work:within"),
            "researcher_id" -> ujson.Str("researcher:one"),
            "year" -> ujson.Num(2019),
            "status" -> ujson.Str("conflict"),
            "source_record_id" -> ujson.Str("openalex:mention-conflict"),
            "provenance_ref" -> ujson.Str("obs-proof:conflict"),
            "decision_provenance_ref" -> ujson.Str("decision-proof:conflict")
          ),
          record(
            "mention_id" -> ujson.Str("mention:unresolved"),
            "work_id" -> ujson.Str("work:within"),
            "researcher_id" -> ujson.Str("researcher:one"),
            "year" -> ujson.Num(2019),
            "status" -> ujson.Str("unresolved"),
            "source_record_id" -> ujson.Str("openalex:mention-unresolved"),
            "provenance_ref" -> ujson.Str("obs-proof:unresolved")
          ),
          record(
            "mention_id" -> ujson.Str("mention:fallback"),
            "work_id" -> ujson.Str("work:within"),
            "researcher_id" -> ujson.Str("researcher:one"),
            "year" -> ujson.Null,
            "status" -> ujson.Str("unlinked-fallback"),
            "source_record_id" -> ujson.Str("dblp:mention-fallback"),
            "provenance_ref" -> ujson.Str("obs-proof:fallback")
          ),
          record(
            "mention_id" -> ujson.Str("mention:no-researcher"),
            "work_id" -> ujson.Str("work:unknown"),
            "researcher_id" -> ujson.Null,
            "year" -> ujson.Null,
            "status" -> ujson.Str("unresolved"),
            "source_record_id" -> ujson.Str("openalex:mention-unlinked"),
            "provenance_ref" -> ujson.Str("obs-proof:unlinked")
          )
        )
      ),
      rel(
        "work-year-conflicts",
        Vector(
          record(
            "work_id" -> ujson.Str("work:within"),
            "known_year_count" -> ujson.Num(2),
            "conflict_type" -> ujson.Str("year-disagreement"),
            "policy" -> ujson.Str("preserve-conflict")
          )
        )
      ),
      rel(
        "topics",
        Vector(
          record(
            "topic_id" -> ujson.Str("topic:within"),
            "label" -> ujson.Str("Distributed systems"),
            "source_record_id" -> ujson.Str("openalex:topic-within")
          ),
          record(
            "topic_id" -> ujson.Str("topic:within2"),
            "label" -> ujson.Str("Graph retrieval"),
            "source_record_id" -> ujson.Str("openalex:topic-within2")
          ),
          record(
            "topic_id" -> ujson.Str("topic:outside"),
            "label" -> ujson.Str("Future topic"),
            "source_record_id" -> ujson.Str("openalex:topic-outside")
          ),
          record(
            "topic_id" -> ujson.Str("topic:unknown"),
            "label" -> ujson.Str("Uncertain-year topic"),
            "source_record_id" -> ujson.Str("openalex:topic-unknown")
          )
        )
      ),
      rel(
        "institutions",
        Vector(
          record(
            "institution_id" -> ujson.Str("inst:one"),
            "name" -> ujson.Str("UIC"),
            "source_record_id" -> ujson.Str("openalex:inst-one")
          ),
          record(
            "institution_id" -> ujson.Str("inst:two"),
            "name" -> ujson.Str("University of Illinois Chicago"),
            "source_record_id" -> ujson.Str("openalex:inst-two")
          )
        )
      ),
      rel(
        "communities",
        Vector(
          record(
            "community_id" -> ujson.Str("community:one"),
            "researcher_id" -> ujson.Str("researcher:one"),
            "window_label" -> ujson.Str("2015-2020"),
            "window_start" -> ujson.Num(2015),
            "window_end" -> ujson.Num(2020),
            "run_id" -> ujson.Str(run.runId)
          ),
          record(
            "community_id" -> ujson.Str("community:one"),
            "researcher_id" -> ujson.Str("researcher:outside"),
            "window_label" -> ujson.Str("2015-2020"),
            "window_start" -> ujson.Num(2010),
            "window_end" -> ujson.Num(2014),
            "run_id" -> ujson.Str(run.runId)
          )
        )
      ),
      rel(
        "paths",
        Vector(
          record(
            "source_id" -> ujson.Str("researcher:one"),
            "target_id" -> ujson.Str("researcher:two"),
            "window_label" -> ujson.Str("2015-2020"),
            "window_start" -> ujson.Num(2015),
            "window_end" -> ujson.Num(2020),
            "run_id" -> ujson.Str(run.runId),
            "status" -> ujson.Str("Found"),
            "path_researchers" -> ujson.Arr(
              ujson.Str("researcher:one"),
              ujson.Str("researcher:two")
            ),
            "path_work_ids" -> ujson.Arr(ujson.Str("work:within"))
          ),
          record(
            "source_id" -> ujson.Str("researcher:one"),
            "target_id" -> ujson.Str("researcher:three"),
            "window_label" -> ujson.Str("2015-2020"),
            "window_start" -> ujson.Num(2015),
            "window_end" -> ujson.Num(2020),
            "run_id" -> ujson.Str(run.runId),
            "status" -> ujson.Str("Disconnected"),
            "path_researchers" -> ujson.Arr(),
            "path_work_ids" -> ujson.Arr()
          )
        )
      )
    ).map(r => r.name -> r).toMap
    val validated = ValidatedPhase6Run(run, relations, Vector.empty, semantic.size.toLong)
    val proof = Phase6SourceProof(
      "accepted-fixture",
      run.runId,
      digest,
      digest,
      digest,
      digest,
      Vector(sourceFile)
    )
    val licensePolicy = policy.copy(licenseEvidenceByDataset =
      policy.licenseEvidenceByDataset.updated(
        "derived-graph",
        DatasetTextLicense("derived-graph", "generated", "phase6-source-proof", true)
      )
    )
    val acceptedOpenAlexSourceRecords = Set(
      "openalex:paper",
      "openalex:topic-within",
      "openalex:topic-within2",
      "openalex:topic-outside",
      "openalex:topic-unknown",
      "openalex:inst-one",
      "openalex:inst-two"
    )
    val sourceResolver = AcceptedPhase8LicensePolicy.exactSourceResolver(
      Map("openalex-cc0" -> acceptedOpenAlexSourceRecords)
    )
    val result =
      SemanticPreparation.fromValidatedPhase6(validated, proof, sourceResolver, licensePolicy)
    val selectedResearcher = result.documents.find(_.entityId == "researcher:one").get
    val selectedText = new String(selectedResearcher.textUtf8.toArray, "UTF-8")
    assert(selectedText.contains("Distributed systems"))
    assert(selectedText.contains("Graph retrieval"))
    assert(selectedText.contains("topic:within2"))
    assert(selectedText.contains("inst:two"))
    assert(!selectedText.contains("Future topic"))
    assert(selectedText.contains("Authorship observation state: conflict"))
    assert(selectedText.contains("Authorship observation state: unresolved"))
    assert(selectedText.contains("Authorship observation state: unlinked-fallback"))
    assert(selectedText.contains("obs-proof:conflict"))
    assert(selectedText.contains("confidence not asserted"))
    assert(selectedText.contains("Work-year conflict state: year-disagreement"))
    val researcherDoc = result.documents.find(_.entityId == "researcher:one").get
    assertEquals(researcherDoc.topicId, Some("topic:within"))
    assertEquals(researcherDoc.institutionId, Some("inst:one"))
    assertEquals(researcherDoc.communityId, None)
    assert(
      result.documents
        .find(_.entityId == "community:one|2015-2020")
        .exists(_.communityId.contains("community:one"))
    )
    val paperDoc = result.documents.find(_.documentType == "paper").get
    assertEquals(paperDoc.topicId, Some("topic:within"))
    assertEquals(paperDoc.institutionId, Some("inst:one"))
    assert(new String(paperDoc.textUtf8.toArray, "UTF-8").contains("abstract unavailable"))
    val allTimeText = new String(
      result.documents.find(_.entityId == "researcher:all").get.textUtf8.toArray,
      "UTF-8"
    )
    assert(allTimeText.contains("[year unknown]"))
    assertEquals(
      result.documents.find(_.documentType == "community").get.communityId,
      Some("community:one")
    )
    val communityText = new String(
      result.documents.find(_.entityId == "community:one|2015-2020").get.textUtf8.toArray,
      "UTF-8"
    )
    assert(communityText.contains("Authorship observation state: conflict"))
    assert(communityText.contains("unlinked-fallback"))
    val pathDocs = result.documents.filter(_.documentType == "path")
    assertEquals(pathDocs.size, 1)
    val foundText = new String(pathDocs.head.textUtf8.toArray, "UTF-8")
    assert(foundText.contains("researcher:one -> researcher:two"))
    assert(foundText.contains("work:within"))
    assert(result.skippedRows.exists(_.reason == "path-status-Disconnected"))
    assert(
      result.skippedRows.exists(row =>
        row.documentType == "authorship-observation" &&
          row.state == "unresolved" &&
          row.reason.contains("no canonical researcher")
      )
    )
  }

  test("source receipt lists are hash-bound without expanding into provenance-only chunks") {
    val receiptList = (1 to 80)
      .map(i => InputFileDigest(s"semantic-summaries/part-$i.parquet", i, digest + ""))
      .toVector
    val artifacts = Vector(
      SemanticProducerArtifact(
        row("topic", "topic:one", Some("Topic: concise semantic body")),
        run,
        Vector.empty,
        receiptList
      )
    )
    val result = SemanticPreparation.prepareArtifacts(artifacts, policy)
    assertEquals(result.documents.size, 1)
    val document = result.documents.head
    assert(document.textUtf8.size <= policy.maxChunkUtf8Bytes)
    assertEquals(document.sourceArtifacts, receiptList)
    val text = new String(document.textUtf8.toArray, "UTF-8")
    assert(text.contains("Topic: concise semantic body"))
    assert(text.contains("Source receipts: count=80; sha256="))
  }
}
