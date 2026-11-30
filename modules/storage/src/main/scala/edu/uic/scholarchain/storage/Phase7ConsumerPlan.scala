package edu.uic.scholarchain.storage

import ujson.*

final case class S3ArtifactCandidate(
    key: VersionedObjectKey,
    bytes: Array[Byte],
    relation: String,
    rowCount: Long
)
final case class VectorTextCandidate(
    index: String,
    entityId: String,
    textHash: String,
    textObjectKey: VersionedObjectKey,
    textBytes: Array[Byte],
    source: String,
    documentType: String,
    windowLabel: Option[String],
    windowStart: Option[Int],
    windowEnd: Option[Int],
    run: RunProvenance
) {
  require(Hashing.sha256(textBytes) == textHash, "text bytes and source-text SHA-256 differ")
  require(textObjectKey.runId == run.runId)
  def persistText(store: VersionedObjectStore): S3ObjectManifest =
    store.put(textObjectKey, textBytes, run, Vector.empty)
  def sourceReference(
      store: VersionedObjectStore,
      manifest: S3ObjectManifest,
      bucketName: String
  ): SourceReference = {
    require(
      manifest.sha256 == textHash && manifest.bytes == textBytes.length,
      "versioned text object differs from exact source summary bytes"
    )
    store.sourceReference(manifest, bucketName)
  }
  def metadata(textRef: SourceReference, modelVersion: String): VectorMetadata = {
    val selectedRun =
      run.copy(windowLabel = windowLabel, windowStart = windowStart, windowEnd = windowEnd)
    val researcher = if (documentType == "researcher") Some(entityId) else None
    val community = if (documentType == "community") Some(entityId.takeWhile(_ != '|')) else None
    val topic = if (documentType == "topic") Some(entityId) else None
    val institution = if (documentType == "institution") Some(entityId) else None
    VectorMetadata(
      researcher,
      windowStart,
      windowEnd,
      source,
      topic,
      institution,
      community,
      documentType,
      selectedRun,
      modelVersion,
      textRef
    )
  }
  def vectorKey(modelVersion: String): String = VectorRecord.stableKey(
    index,
    entityId,
    windowLabel.getOrElse("all"),
    documentType,
    modelVersion,
    textHash,
    run.copy(windowLabel = windowLabel, windowStart = windowStart, windowEnd = windowEnd)
  )
}
final case class PreparedStorageLoad(
    run: RunProvenance,
    s3: Vector[S3ArtifactCandidate],
    neptuneVertices: Vector[GraphVertex],
    neptuneEdges: Vector[GraphEdge],
    dynamoItems: Vector[DdbItem],
    vectorTexts: Vector[VectorTextCandidate],
    preservedMappings: Map[(String, String), Long],
    neptuneRelationRows: Map[String, Vector[Value]],
    vectorInputRows: Vector[Value],
    emptyVectorSummaryRows: Int,
    neptuneVertexCsv: String,
    neptuneEdgeCsv: String
) {
  require(preservedMappings.size == 33)
}

/** Concrete Phase 6 relation-to-store mapping. It prepares bytes/rows, never opens the AWS
  * transports and never invents embeddings or identity decisions absent from the producer rows.
  */
object Phase7ConsumerPlan {
  private[storage] def acceptedResolutionEdges(
      rows: Vector[Value],
      nodeIds: Set[String],
      run: RunProvenance
  ): Vector[GraphEdge] =
    rows.filter(row => str(row, "status").equalsIgnoreCase("accepted")).map { row =>
      val source = str(row, "source_id")
      val target = str(row, "target_id")
      val missing = Vector(source, target).filterNot(nodeIds)
      if (missing.nonEmpty)
        throw StorageFailure(
          "AcceptedResolutionMissingEndpoint",
          s"accepted decision ${str(row, "decision_run_id")} is missing graph endpoint(s): ${missing.mkString(",")}",
          false
        )
      GraphEdge(
        edgeId("resolves", source, target)(run),
        source,
        target,
        GraphRelation.ResolvesTo,
        Map("decisionRunId" -> row("decision_run_id"), "provenanceRef" -> row("provenance_ref")),
        provenance = Some(run)
      )
    }

  private[storage] def consolidateIdenticalEdges(edges: Vector[GraphEdge]): Vector[GraphEdge] =
    edges.groupBy(_.id).toVector.sortBy(_._1).map { case (id, sameId) =>
      val distinctContent = sameId.distinct
      if (distinctContent.size != 1)
        throw StorageFailure(
          "GraphEdgeIdConflict",
          s"edge ID $id has conflicting content or provenance",
          false
        )
      distinctContent.head
    }

  private def str(row: Value, field: String): String = row(field) match {
    case Str(value) => value
    case _          => throw StorageFailure("MalformedSourceRow", s"$field must be a string", false)
  }
  private def optionalStr(row: Value, field: String): Option[String] =
    row.obj.get(field).filter(_ != Null).map(_.str)
  private def num(row: Value, field: String): Long = row(field) match {
    case Num(value) if value.isWhole => value.toLong
    case _ => throw StorageFailure("MalformedSourceRow", s"$field must be an integer", false)
  }
  private def runToken(run: RunProvenance): String =
    Hashing.sha256(CanonicalJson.render(ContractJson.provenance(run)))
  private def edgeId(kind: String, parts: String*)(run: RunProvenance): String =
    s"$kind:${Hashing.sha256((parts :+ runToken(run)).mkString("|"))}"
  private def contextId(
      kind: String,
      producerId: String,
      window: String,
      run: RunProvenance
  ): String =
    s"$kind:${Hashing.sha256(s"$producerId|$window|${runToken(run)}")}"
  private def jsonl(rows: Vector[Value], run: RunProvenance): Array[Byte] = {
    val wrapped = rows.map(row =>
      Obj("producerRow" -> row, "storageProvenance" -> ContractJson.provenance(run))
    )
    (wrapped.map(CanonicalJson.render).sorted :+ "").mkString("\n").getBytes("UTF-8")
  }
  private def itemKey(relation: String, row: Value): String =
    s"$relation:${Hashing.sha256(CanonicalJson.render(row))}"
  private def ddbItem(run: RunProvenance, relation: String, row: Value): DdbItem = {
    val stable = itemKey(relation, row)
    def item(table: DdbTable, pk: String, sk: String, record: Value): DdbItem =
      DdbItem(table, pk, sk, DdbPayloadSchema.payload(table, relation, run, record))
    val runId = run.runId
    relation match {
      case "maximum-team-evidence" =>
        val evidence = optionalStr(row, "evidence_id").getOrElse(stable)
        val bundleId = s"phase6:$evidence"
        item(
          DdbTable.EvidenceBundle,
          bundleId,
          s"$runId#$evidence",
          Obj(
            "bundleId" -> bundleId,
            "version" -> runId,
            "evidenceType" -> "maximum-team-evidence",
            "evidenceIds" -> Arr(evidence),
            "supportingWorkIds" -> Arr(str(row, "work_id")),
            "producerRow" -> row
          )
        )
      case "metrics" =>
        item(
          DdbTable.ResearcherMetricCache,
          str(row, "researcher_id"),
          s"${str(row, "window_label")}#$runId",
          Obj(
            "researcherId" -> str(row, "researcher_id"),
            "windowLabel" -> str(row, "window_label"),
            "runId" -> runId,
            "metrics" -> row
          )
        )
      case "paths" =>
        val bundle = Hashing.sha256(
          s"${str(row, "source_id")}|${str(row, "target_id")}|${str(row, "window_label")}|$runId"
        )
        val bundleId = s"phase6:path:$bundle"
        item(
          DdbTable.EvidenceBundle,
          bundleId,
          s"$runId#$bundle",
          Obj(
            "bundleId" -> bundleId,
            "version" -> runId,
            "evidenceType" -> "paths",
            "pathResearcherIds" -> row("path_researchers"),
            "pathWorkIds" -> row("path_work_ids"),
            "status" -> row("status"),
            "producerRow" -> row
          )
        )
      case "source-validation" =>
        val recordId = str(row, "metric")
        item(
          DdbTable.RunLedger,
          runId,
          s"source-validation#$recordId",
          Obj("recordType" -> "source-validation", "recordId" -> recordId, "producerRow" -> row)
        )
      case "temporal-metric-deltas" =>
        val windowLabel = s"delta:${str(row, "previous_window")}#${str(row, "current_window")}"
        item(
          DdbTable.ResearcherMetricCache,
          str(row, "researcher_id"),
          s"$windowLabel#$runId",
          Obj(
            "researcherId" -> str(row, "researcher_id"),
            "windowLabel" -> windowLabel,
            "runId" -> runId,
            "metrics" -> row
          )
        )
      case "temporal-community-overlap" | "temporal-component-overlap" =>
        item(
          DdbTable.ArtifactRegistry,
          s"$relation:$stable",
          s"overlap#$runId",
          Obj(
            "artifactType" -> relation,
            "fingerprint" -> Hashing.sha256(CanonicalJson.render(row)),
            "sourceReferences" -> Arr(),
            "producerRow" -> row
          )
        )
      case _ => throw StorageFailure("UnexpectedDynamoMapping", relation, false)
    }
  }

  def prepare(validated: ValidatedPhase6Run): PreparedStorageLoad =
    prepareInternal(validated, renderWholeGraphCsv = true)

  /** Auxiliary consumers that partition the canonical rows before rendering use this entry point.
    * The public `prepare` path retains the existing whole-folder CSV limits and behavior.
    */
  private[storage] def prepareUnrendered(validated: ValidatedPhase6Run): PreparedStorageLoad =
    prepareInternal(validated, renderWholeGraphCsv = false)

  private def prepareInternal(
      validated: ValidatedPhase6Run,
      renderWholeGraphCsv: Boolean
  ): PreparedStorageLoad = {
    val relations = validated.relations
    def rows(name: String): Vector[Value] =
      relations.getOrElse(name, throw StorageFailure("MissingRelation", name, false)).rows

    val fatalIntegrityRows = rows("source-integrity-violations")
    require(
      fatalIntegrityRows.isEmpty,
      s"source-integrity-violations contains ${fatalIntegrityRows.size} fatal rows; load preparation is refused"
    )

    val neptuneMappings = validated.mappings.filter(_.destination == "neptune")
    val nodeRows = rows("nodes")
    val workRows = rows("works").map(row => str(row, "work_id") -> row).toMap
    val researcherRows = rows("researchers").map(row => str(row, "researcher_id") -> row).toMap
    val vertices = nodeRows.map { row =>
      val nodeType = str(row, "node_type")
      val label = nodeType match {
        case "researcher" | "Researcher"   => "Researcher"
        case "work" | "Work"               => "Work"
        case "venue" | "Venue"             => "Venue"
        case "institution" | "Institution" => "Institution"
        case "topic" | "Topic"             => "Topic"
        case "community" | "Community"     => "Community"
        case "component" | "Component"     => "Component"
        case other => throw StorageFailure("UnsupportedGraphNode", other, false)
      }
      val nodeId = str(row, "node_id")
      val sourceProps = Map(
        "nodeType" -> row("node_type"),
        "label" -> row("label"),
        "sourceRecordId" -> row("source_record_id")
      )
      val typeProps = label match {
        case "Work" =>
          val work = workRows.getOrElse(
            nodeId,
            throw StorageFailure(
              "MissingWorkProperties",
              s"work node $nodeId has no works row",
              false
            )
          )
          Map(
            "nativeWorkId" -> work("native_work_id"),
            "title" -> work("title"),
            "publicationYear" -> work("year"),
            "venueId" -> work("venue_id"),
            "topicIdsJson" -> Str(CanonicalJson.render(work("topic_ids"))),
            "institutionIdsJson" -> Str(CanonicalJson.render(work("institution_ids")))
          )
        case "Researcher" =>
          val researcher = researcherRows.getOrElse(
            nodeId,
            throw StorageFailure(
              "MissingResearcherProperties",
              s"researcher node $nodeId has no researchers row",
              false
            )
          )
          Vector(
            "native_identity",
            "is_profile_only",
            "status",
            "decision_run_id",
            "decision_policy_version",
            "decision_provenance_ref"
          )
            .map(name => s"researcher_${name}" -> researcher(name))
            .toMap
        case _ => Map.empty[String, Value]
      }
      val props = sourceProps ++ typeProps
      GraphVertex(nodeId, label, props, Some(validated.run))
    }
    val communityVertices = rows("communities").map { row =>
      val producerCommunityId = str(row, "community_id"); val window = str(row, "window_label")
      GraphVertex(
        contextId("community", producerCommunityId, window, validated.run),
        "Community",
        Map(
          "producerCommunityId" -> Str(producerCommunityId),
          "communitySize" -> row("community_size"),
          "windowLabel" -> row("window_label"),
          "windowStart" -> row("window_start"),
          "windowEnd" -> row("window_end"),
          "validityStatus" -> row("validity_status")
        )
      )
    }
    val componentVertices = rows("components").map { row =>
      val producerComponentId = str(row, "component_id"); val window = str(row, "window_label")
      GraphVertex(
        contextId("component", producerComponentId, window, validated.run),
        "Component",
        Map(
          "producerComponentId" -> Str(producerComponentId),
          "componentSize" -> row("component_size"),
          "windowLabel" -> row("window_label"),
          "windowStart" -> row("window_start"),
          "windowEnd" -> row("window_end"),
          "converged" -> row("converged")
        )
      )
    }
    val metricRows = rows("metrics")
    val corenessRows =
      rows("coreness").map(r => (str(r, "researcher_id"), str(r, "window_label")) -> r).toMap
    val participationRows =
      rows("participation").map(r => (str(r, "researcher_id"), str(r, "window_label")) -> r).toMap
    val metricVertices = metricRows.map { row =>
      val researcher = str(row, "researcher_id"); val window = str(row, "window_label")
      val core = corenessRows.get(researcher -> window);
      val part = participationRows.get(researcher -> window)
      val id = edgeId("researcher-metric", researcher, window)(validated.run)
      val metrics = Vector("P_r", "C_r", "T_r", "A_r", "M_r", "W_r").map(k => k -> row(k)).toMap
      val participationProps = part.toVector
        .flatMap(r =>
          Vector(
            "degree" -> r("degree"),
            "distinctNeighborCommunities" -> r("distinct_neighbor_communities")
          )
        )
        .toMap
      GraphVertex(
        id,
        "ResearcherMetric",
        metrics ++ participationProps ++ Map(
          "researcherId" -> Str(researcher),
          "windowLabel" -> row("window_label"),
          "windowStart" -> row("window_start"),
          "windowEnd" -> row("window_end"),
          "coreness" -> core.map(_("coreness")).getOrElse(Null),
          "participationCoefficient" -> part.map(_("participation_coefficient")).getOrElse(Num(0)),
          "crossCommunityDegree" -> part.map(_("cross_community_degree")).getOrElse(Num(0))
        ),
        Some(validated.run)
      )
    }
    val allVertices = (vertices ++ communityVertices ++ componentVertices ++ metricVertices)
      .groupBy(_.elementId)
      .values
      .map { duplicates =>
        require(
          duplicates
            .map(_.label)
            .distinct
            .size == 1 && duplicates.map(_.properties).distinct.size == 1,
          s"producer node ID collision: ${duplicates.head.elementId}"
        )
        duplicates.head
      }
      .toVector
    val runNodeId = s"ingestion-run:${validated.run.runId}"
    val runVertex = GraphVertex(
      runNodeId,
      "IngestionRun",
      Map(
        "sourceSnapshot" -> Str(validated.run.sourceSnapshot),
        "policyVersion" -> Str(validated.run.policyVersion),
        "sourceHash" -> Str(validated.run.sourceHash),
        "identityResolutionHash" -> Str(validated.run.identityResolutionHash),
        "policyHash" -> Str(validated.run.policyHash),
        "codeHash" -> Str(validated.run.codeHash),
        "buildHash" -> Str(validated.run.buildHash)
      ),
      Some(validated.run)
    )
    val graphVertices = allVertices :+ runVertex
    val nodeIds = graphVertices.map(_.elementId).toSet
    val researcherIds = graphVertices.filter(_.label == "Researcher").map(_.elementId).toSet
    val workIds = rows("works").map(r => str(r, "work_id")).toSet
    val authored = rows("authorships").map { row =>
      val r = str(row, "researcher_id"); val w = str(row, "work_id")
      require(
        researcherIds.contains(r) && workIds.contains(w),
        "AUTHORED endpoint is not a canonical producer node"
      )
      GraphEdge(
        edgeId("authored", r, w)(validated.run),
        r,
        w,
        GraphRelation.Authored,
        Map(
          "runId" -> Str(validated.run.runId),
          "policyVersion" -> Str(validated.run.policyVersion)
        ),
        provenance = Some(validated.run)
      )
    }
    val memberships = rows("communities").map { row =>
      val community = str(row, "community_id"); val researcher = str(row, "researcher_id")
      val window = str(row, "window_label")
      val communityNode = contextId("community", community, window, validated.run)
      GraphEdge(
        edgeId("derived", "community", community, researcher, window)(validated.run),
        communityNode,
        researcher,
        GraphRelation.DerivedFrom,
        Map(
          "windowLabel" -> Str(window),
          "runId" -> row("run_id"),
          "derivationType" -> Str("community-membership")
        ),
        provenance = Some(validated.run)
      )
    } ++ rows("components").map { row =>
      val component = str(row, "component_id"); val researcher = str(row, "researcher_id")
      val window = str(row, "window_label")
      val componentNode = contextId("component", component, window, validated.run)
      GraphEdge(
        edgeId("derived", "component", component, researcher, window)(validated.run),
        componentNode,
        researcher,
        GraphRelation.DerivedFrom,
        Map(
          "windowLabel" -> Str(window),
          "runId" -> row("run_id"),
          "derivationType" -> Str("component-membership")
        ),
        provenance = Some(validated.run)
      )
    }
    val edgeEvidence = rows("edge-evidence").groupBy(r =>
      (str(r, "researcher_a"), str(r, "researcher_b"), str(r, "window_label"))
    )
    val aggregateEdgeKeys = rows("edges")
      .map(r => (str(r, "researcher_a"), str(r, "researcher_b"), str(r, "window_label")))
      .toSet
    require(edgeEvidence.keySet.subsetOf(aggregateEdgeKeys), "orphan supporting edge evidence row")
    val evidenceIds = rows("edge-evidence").map(r => str(r, "evidence_id"))
    require(evidenceIds.distinct.size == evidenceIds.size, "duplicate edge-evidence ID")
    val coauthor = rows("edges").map { row =>
      val a = str(row, "researcher_a"); val b = str(row, "researcher_b")
      val window = str(row, "window_label")
      require(
        researcherIds.contains(a) && researcherIds.contains(b) && a != b,
        s"COAUTHORED_WITH endpoints are invalid: $a / $b"
      )
      val pairEvidence = edgeEvidence.getOrElse((a, b, window), Vector.empty)
      require(
        pairEvidence.map(r => str(r, "work_id")).distinct.size == pairEvidence.size,
        s"duplicate edge/work evidence for $a,$b,$window"
      )
      val workIdsForEdge = pairEvidence.map(r => str(r, "work_id")).distinct.sorted
      val count = num(row, "joint_publication_count")
      require(count == workIdsForEdge.size, s"coauthor count/evidence mismatch for $a,$b,$window")
      val pointer = str(row, "supporting_work_pointer")
      val graphId = edgeId(
        "coauthored",
        Seq(a, b).sorted.mkString("|"),
        window,
        workIdsForEdge.sorted.mkString("|"),
        pointer
      )(validated.run)
      GraphEdge(
        graphId,
        a,
        b,
        GraphRelation.CoauthoredWith,
        Map(
          "jointPublicationCount" -> JsonNumbers.exactLong(count),
          "firstCollaborationYear" -> JsonNumbers.exactLong(num(row, "first_year")),
          "lastCollaborationYear" -> JsonNumbers.exactLong(num(row, "last_year")),
          "windowLabel" -> Str(window),
          "windowStart" -> row("window_start"),
          "windowEnd" -> row("window_end"),
          "supportingWorkPointer" -> Str(pointer),
          "supportingEvidenceIds" ->
            Str(Arr.from(pairEvidence.map(r => str(r, "evidence_id")).sorted.map(Str(_))).render())
        ),
        workIdsForEdge,
        Some(validated.run)
      )
    }
    val works = rows("works")
    val published = works.flatMap { row =>
      optionalStr(row, "venue_id").map { venue =>
        val work = str(row, "work_id")
        GraphEdge(
          edgeId("published", work, venue)(validated.run),
          work,
          venue,
          GraphRelation.PublishedIn,
          Map("sourceRecordId" -> row("source_record_id")),
          provenance = Some(validated.run)
        )
      }
    }
    val topicEdges = works.flatMap { row =>
      row("topic_ids").arr.toVector.map { topicValue =>
        val work = str(row, "work_id"); val topic = topicValue.str
        GraphEdge(
          edgeId("topic", work, topic)(validated.run),
          work,
          topic,
          GraphRelation.HasTopic,
          Map("sourceRecordId" -> row("source_record_id")),
          provenance = Some(validated.run)
        )
      }
    }
    val affiliationEdges = works.flatMap { row =>
      row("institution_ids").arr.toVector.map { institutionValue =>
        val work = str(row, "work_id"); val institution = institutionValue.str
        GraphEdge(
          edgeId("affiliated", work, institution)(validated.run),
          work,
          institution,
          GraphRelation.AffiliatedWith,
          Map("sourceRecordId" -> row("source_record_id"), "scope" -> Str("work-source-context")),
          provenance = Some(validated.run)
        )
      }
    }
    val metricEdges = metricRows.map { row =>
      val researcher = str(row, "researcher_id"); val window = str(row, "window_label")
      val metricId = edgeId("researcher-metric", researcher, window)(validated.run)
      GraphEdge(
        edgeId("metric-derived", metricId, researcher)(validated.run),
        metricId,
        researcher,
        GraphRelation.DerivedFrom,
        Map(
          "windowLabel" -> Str(window),
          "runId" -> row("run_id"),
          "derivationType" -> Str("researcher-metric")
        ),
        provenance = Some(validated.run)
      )
    }
    val runEdges = allVertices.map { vertex =>
      GraphEdge(
        edgeId("derived-from-run", vertex.elementId)(validated.run),
        vertex.elementId,
        runNodeId,
        GraphRelation.DerivedFrom,
        Map("derivationType" -> Str("phase6-run-output")),
        provenance = Some(validated.run)
      )
    }
    val supportedBy = rows("maximum-team-evidence").flatMap { row =>
      optionalStr(row, "researcher_id").flatMap { researcher =>
        optionalStr(row, "work_id").map { work =>
          val window = str(row, "window_label")
          val metricId = edgeId("researcher-metric", researcher, window)(validated.run)
          GraphEdge(
            edgeId(
              "supported-by",
              metricId,
              work,
              optionalStr(row, "evidence_id").getOrElse("missing-evidence")
            )(validated.run),
            metricId,
            work,
            GraphRelation.SupportedBy,
            Map(
              "evidencePointer" -> row("evidence_id"),
              "teamSize" -> row("team_size"),
              "maximumTeamSize" -> row("maximum_team_size"),
              "windowLabel" -> row("window_label")
            ),
            provenance = Some(validated.run)
          )
        }
      }
    }
    val resolves = acceptedResolutionEdges(rows("resolution-decisions"), nodeIds, validated.run)
    val graphEdges = consolidateIdenticalEdges(
      authored ++ coauthor ++ memberships ++ published ++ topicEdges ++ affiliationEdges ++
        metricEdges ++ resolves ++ runEdges ++ supportedBy
    )
    graphEdges.foreach(e =>
      require(nodeIds(e.from) && nodeIds(e.to), s"graph endpoint missing for ${e.id}")
    )
    workIds.foreach(w => require(nodeIds(w), s"producer Work ID missing from nodes: $w"))
    val neptuneVertexCsv =
      if (renderWholeGraphCsv) NeptuneCsv.vertices(graphVertices) else ""
    val neptuneEdgeCsv =
      if (renderWholeGraphCsv) NeptuneCsv.edges(graphEdges, nodeIds, workIds) else ""

    val s3 = validated.mappings.filter(_.destination == "s3").map { m =>
      val prefix = m.relation match {
        case "semantic-summaries"                                => S3Prefix.SemanticContext
        case "source-integrity-violations" | "source-validation" => S3Prefix.Logs
        case "authorship-observations" | "resolution-decisions" | "pair-candidates" |
            "work-observations" =>
          S3Prefix.Curated
        case _ => S3Prefix.Graph
      }
      S3ArtifactCandidate(
        VersionedObjectKey(prefix, m.relation, validated.run.runId, "rows.jsonl"),
        jsonl(rows(m.relation), validated.run),
        m.relation,
        m.rowCount
      )
    }
    val neptuneSourceSidecars = neptuneMappings.map { mapping =>
      S3ArtifactCandidate(
        VersionedObjectKey(
          S3Prefix.Graph,
          s"neptune-source-${mapping.relation}",
          validated.run.runId,
          "rows.jsonl"
        ),
        jsonl(rows(mapping.relation), validated.run),
        s"neptune-source-${mapping.relation}",
        mapping.rowCount
      )
    }
    val ddb = validated.mappings.filter(_.destination == "dynamodb").flatMap { m =>
      rows(m.relation).map(row => ddbItem(validated.run, m.relation, row))
    }
    val vectors = validated.mappings.filter(_.destination == "s3vectors").flatMap { m =>
      rows(m.relation).flatMap { row =>
        val text = optionalStr(row, "summary_text").getOrElse("")
        if (text.trim.isEmpty) None
        else {
          val sourceTextHash = Hashing.sha256(text)
          val entityId = str(row, "entity_id")
          val window = optionalStr(row, "window_label").getOrElse("all")
          val docType = str(row, "summary_type")
          val indexName = docType match {
            case "researcher" => "researcher-profile-v1"
            case "community"  => "collaboration-community-v1"
            case "paper"      => "paper-abstract-v1"
            case "path"       => "collaboration-path-v1"
            case _            => "topic-institution-summary-v1"
          }
          val textBytes = text.getBytes("UTF-8")
          val objectName =
            s"texts/${Hashing.sha256(s"$indexName|$entityId|$window|$docType|$sourceTextHash")}.txt"
          Some(
            VectorTextCandidate(
              indexName,
              entityId,
              sourceTextHash,
              VersionedObjectKey(
                S3Prefix.SemanticContext,
                "semantic-summary-text",
                validated.run.runId,
                objectName
              ),
              textBytes,
              optionalStr(row, "source_record_id").getOrElse(m.relation),
              docType,
              optionalStr(row, "window_label"),
              row.obj.get("window_start").filter(_ != Null).map(_.num.toInt),
              row.obj.get("window_end").filter(_ != Null).map(_.num.toInt),
              validated.run
            )
          )
        }
      }
    }
    val coverage = validated.mappings.groupBy(m => m.destination -> m.relation)
    require(
      coverage.size == 33 && coverage.values.forall(_.size == 1),
      "duplicate or missing destination mapping"
    )
    val vectorRows = rows("semantic-summaries")
    val neptuneRows = neptuneMappings.map(m => m.relation -> rows(m.relation)).toMap
    val textObjects = vectors.map(v =>
      S3ArtifactCandidate(v.textObjectKey, v.textBytes, "semantic-summary-text", 1L)
    )
    PreparedStorageLoad(
      validated.run,
      s3 ++ neptuneSourceSidecars ++ textObjects,
      graphVertices,
      graphEdges,
      ddb,
      vectors,
      validated.mappings.map(m => (m.destination -> m.relation) -> m.rowCount).toMap,
      neptuneRows,
      vectorRows,
      vectorRows.count(r => optionalStr(r, "summary_text").forall(_.trim.isEmpty)),
      neptuneVertexCsv,
      neptuneEdgeCsv
    )
  }
}
