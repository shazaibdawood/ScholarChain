package edu.uic.scholarchain.core

import munit.FunSuite
import upickle.default.{read, write}
import java.nio.file.{Files, Paths}

/** Focused contract tests. Every fixture is synthetic and is never a source claim. */
final class CoreContractSuite extends FunSuite {
  private val runId = Identifiers.run()
  private val p = Provenance(
    SourceType.ScholarChain,
    "synthetic-fixture",
    "fixture-record-1",
    "fixture-snapshot-1",
    Some("https://fixture.invalid/record/1"),
    1,
    runId,
    "synthetic fixture derivation",
    "fixture-policy-v1",
    Vector.empty,
    "2026-01-01T00:00:00Z"
  )
  private val rid = Identifiers.researcher("openalex", Some("A123"), "v1", "synthetic-evidence")
  private val rid2 = Identifiers.researcher("openalex", Some("A124"), "v1", "synthetic-evidence")
  private val wid = Identifiers.work("dblp", "conf/test/1")
  private val wid2 = Identifiers.work("dblp", "conf/test/2")
  private val mentionId = "mention:synthetic-author-1"
  private val mention = AuthorMention(mentionId, "Ada Example", 0, Map.empty, p)
  private val work = WorkRecord(
    wid,
    SourceType.Dblp,
    "conf/test/1",
    "A title",
    "a title",
    Some(2024),
    None,
    Some("10.1234/SYNTHETIC.1"),
    None,
    Vector(mention),
    Some("synthetic-text-ref"),
    p
  )
  private val researcher = CanonicalResearcher(
    rid,
    "Ada Example",
    Map("openalex" -> "A123"),
    Vector("Synthetic University"),
    None,
    p
  )
  private val window = YearWindow(2015, 2024)
  private val edgeId = Identifiers.coauthorEdge(rid, rid2, window, "graph-v1")
  private val evidenceId = Identifiers.evidence("metric", "synthetic-source", runId)
  private val metricContext =
    MetricEvidenceContext(CollaborationMetric.DistinctCoauthorCount, runId, rid, window)

  test("the checked-in frozen enum fixture is loaded and decoded") {
    val json = ujson.read(scala.io.Source.fromResource("core-wire-examples.json").mkString)
    assertEquals(json("fixture").str, "synthetic-only")
    assertEquals(read[SourceType](json("sourceType").render()), SourceType.ScholarChain)
    assertEquals(read[MatchOutcome](json("matchOutcome").render()), MatchOutcome.Unresolved)
    assertEquals(read[EvidenceType](json("evidenceType").render()), EvidenceType.Metric)
    assertEquals(
      read[CollaborationMetric](json("collaborationMetric").render()),
      CollaborationMetric.DistinctCoauthorCount
    )
    assertEquals(
      read[CollaborationMetric](write(CollaborationMetric.MaximumTeamSize)),
      CollaborationMetric.MaximumTeamSize
    )
    assertEquals(
      read[CollaborationMetric](write(CollaborationMetric.AverageTeamSize)),
      CollaborationMetric.AverageTeamSize
    )
    assertEquals(
      read[QueryOperation](json("queryOperation").render()),
      QueryOperation.RankResearchers
    )
    assertEquals(
      read[VerificationStatus](json("verificationStatus").render()),
      VerificationStatus.Verified
    )
    assertEquals(write(SourceType.ScholarChain), json("sourceType").render())
  }

  test(
    "phase four contracts preserve mention evidence, bounded features, enrichment, and authorless works"
  ) {
    val topicId = Identifiers.topic("distributed-systems")
    val institutionId = Identifiers.institution("synthetic-university")
    val enriched = work.copy(
      externalIds = Map("dblp" -> "conf/test/1"),
      topicIds = Vector(topicId),
      institutionIds = Vector(institutionId),
      authors = Vector.empty
    )
    assertEquals(read[WorkRecord](write(enriched)), enriched)

    val emptyTeam = RawPublicationTeam(wid, Vector.empty, 0, Some(2024), p)
    assertEquals(read[RawPublicationTeam](write(emptyTeam)), emptyTeam)
    intercept[IllegalArgumentException](PublicationTeam(wid, Vector.empty, 0, Some(2024), p))

    val authorPaper = AuthorPaper(mentionId, wid, 0, Some(2024), p)
    val mentionPair = CoauthorMentionPair(
      "mention:synthetic-author-1",
      "mention:synthetic-author-2",
      wid,
      0,
      1,
      Some(2024),
      p
    )
    assertEquals(read[AuthorPaper](write(authorPaper)), authorPaper)
    assertEquals(read[CoauthorMentionPair](write(mentionPair)), mentionPair)

    val candidate = MatchCandidate(
      Identifiers.candidateId(MatchEntityType.Work, wid2, wid, "blocking-v1", "features-v1"),
      MatchEntityType.Work,
      wid2,
      wid,
      Some(wid),
      Some(mentionId),
      Some(wid),
      Some("mention:synthetic-author-2"),
      Map("titleSimilarity" -> 1.0, "yearDistance" -> 0.0),
      "features-v1",
      "blocking-v1",
      p
    )
    assertEquals(read[MatchCandidate](write(candidate)), candidate)
    assertEquals(
      Identifiers.candidateId(MatchEntityType.Work, wid2, wid, "blocking-v1", "features-v1"),
      candidate.candidateId
    )
    intercept[IllegalArgumentException] {
      MatchCandidate(
        candidate.candidateId,
        MatchEntityType.Work,
        rid,
        wid,
        Some(wid),
        None,
        Some(wid),
        None,
        Map.empty,
        "features-v1",
        "blocking-v1",
        p
      )
    }
    val malformed = ujson.read(write(candidate)).obj
    malformed.update("entityType", ujson.Str("Researcher"))
    intercept[Exception](read[MatchCandidate](malformed.render()))
  }

  test("checked-in synthetic record fixtures decode and re-encode exactly") {
    val provenanceText = scala.io.Source.fromResource("synthetic-provenance-example.json").mkString
    val metricText = scala.io.Source.fromResource("synthetic-metric-example.json").mkString
    val planText = scala.io.Source.fromResource("synthetic-query-plan-example.json").mkString
    val provenance = read[Provenance](provenanceText)
    val metric = read[ResearcherMetrics](metricText)
    val plan = read[QueryPlan](planText)
    assertEquals(ujson.read(write(provenance)), ujson.read(provenanceText))
    assertEquals(ujson.read(write(metric)), ujson.read(metricText))
    assertEquals(ujson.read(write(plan)), ujson.read(planText))
    assertEquals(metric.provenance, provenance)
    assertEquals(plan.provenance, provenance)
    assertEquals(plan.comparisonWindow, None) // accepted Phase 8 wire without the added field
  }

  test("all twenty domain records round-trip with provenance") {
    val authorship = AuthorshipRecord(wid, rid, mentionId, 0, p)
    val team = PublicationTeam(wid, Vector(mentionId), 1, Some(2024), p)
    val pair = CoauthorPairCandidate(rid, rid2, wid, Some(2024), p)
    val edge = CoauthorEdge(edgeId, rid, rid2, 2, 2018, 2024, Vector(wid), window, p)
    val metrics = ResearcherMetrics(
      rid,
      1,
      1,
      1,
      1.0,
      1,
      Vector(wid),
      2.0,
      Identifiers.component("synthetic"),
      2,
      Some(Identifiers.community("synthetic")),
      Some(0.5),
      Some(1),
      window,
      None,
      p
    )
    val venue = Venue(Identifiers.venue("synthetic"), "Synthetic Venue", Map.empty, p)
    val institution =
      Institution(
        Identifiers.institution("synthetic"),
        "Synthetic University",
        Some("US"),
        Map.empty,
        p
      )
    val topic = Topic(Identifiers.topic("synthetic"), "Synthetic Topic", Map.empty, p)
    val decision = MatchDecision(
      wid,
      rid,
      Map("name" -> 1.0),
      MatchOutcome.Accepted,
      1.0,
      Vector("exact-id"),
      "er-v1",
      runId,
      p
    )
    val node = GraphNode(rid, "Researcher", Map("displayName" -> "Ada Example"), p)
    val graphEdge = GraphEdge(edgeId, rid, "COAUTHORED_WITH", rid2, Map("weight" -> "2"), false, p)
    val item = EvidenceItem(
      evidenceId,
      EvidenceType.Metric,
      Some(wid),
      None,
      None,
      None,
      1.0,
      Some("synthetic metric"),
      p,
      Schema.Current,
      Vector.empty,
      Some(metricContext)
    )
    val bundle = EvidenceBundle(
      Identifiers.bundle("synthetic"),
      Vector(item),
      runId,
      Some("prompt-v1"),
      Some("model-v1"),
      p
    )
    val plan = QueryPlan(
      Vector(QueryOperation.RankResearchers),
      Vector("Ada Example"),
      Some(window),
      Vector.empty,
      Vector.empty,
      Some(CollaborationMetric.DistinctCoauthorCount),
      Vector("Synthetic Venue"),
      10,
      10,
      3,
      p
    )
    val claim = AnswerClaim(
      Identifiers.claim("synthetic"),
      "Synthetic claim",
      Vector(evidenceId),
      VerificationStatus.Verified,
      None,
      p
    )
    val answer = AnswerResponse(
      Identifiers.query("synthetic"),
      "Synthetic answer",
      Vector(claim),
      Vector(metrics),
      bundle.bundleId,
      p
    )
    val encodedRecords = Seq(
      write(mention),
      write(work),
      write(researcher),
      write(authorship),
      write(team),
      write(pair),
      write(edge),
      write(metrics),
      write(venue),
      write(institution),
      write(topic),
      write(decision),
      write(node),
      write(graphEdge),
      write(item),
      write(bundle),
      write(plan),
      write(claim),
      write(answer)
    )
    encodedRecords.foreach { encoded =>
      assert(encoded.contains("provenance"))
      assertEquals(ujson.read(encoded).obj("schemaVersion").num.toInt, 1)
    }
    assertEquals(read[AuthorMention](write(mention)), mention)
    assertEquals(read[WorkRecord](write(work)), work)
    assertEquals(read[CanonicalResearcher](write(researcher)), researcher)
    assertEquals(read[AuthorshipRecord](write(authorship)), authorship)
    assertEquals(read[PublicationTeam](write(team)), team)
    assertEquals(read[CoauthorPairCandidate](write(pair)), pair)
    assertEquals(read[CoauthorEdge](write(edge)), edge)
    assertEquals(read[ResearcherMetrics](write(metrics)), metrics)
    assertEquals(read[Venue](write(venue)), venue)
    assertEquals(read[Institution](write(institution)), institution)
    assertEquals(read[Topic](write(topic)), topic)
    assertEquals(read[MatchDecision](write(decision)), decision)
    assertEquals(read[GraphNode](write(node)), node)
    assertEquals(read[GraphEdge](write(graphEdge)), graphEdge)
    assertEquals(read[EvidenceItem](write(item)), item)
    assertEquals(read[EvidenceBundle](write(bundle)), bundle)
    assertEquals(read[QueryPlan](write(plan)), plan)
    assertEquals(read[AnswerClaim](write(claim)), claim)
    assertEquals(read[AnswerResponse](write(answer)), answer)
    assertEquals(work.abstractTextRef, Some("synthetic-text-ref"))
    assertEquals(metrics.communityId, Some(Identifiers.community("synthetic")))
    assertEquals(metrics.coreness, Some(1))
    val manifest = RunManifest.create(
      Map("dblp" -> "synthetic-snapshot"),
      Map("policy" -> "v1"),
      s"sha256:${Identifiers.sha256(Seq("synthetic-config"))}",
      p
    )
    assertEquals(read[RunManifest](write(manifest)), manifest)
  }

  test(
    "wire boundaries reject missing/null provenance, bad schema, confidence, IDs, pairs, and windows"
  ) {
    val encoded = write(work)
    val missing = ujson.read(encoded).obj
    missing.remove("provenance")
    intercept[Exception](read[WorkRecord](missing.render()))
    val nulled = ujson.read(encoded).obj
    nulled.update("provenance", ujson.Null)
    intercept[Exception](read[WorkRecord](nulled.render()))
    val malformedRun = ujson.read(encoded).obj
    malformedRun("provenance").obj.update("runId", s"run-${"-" * 36}")
    intercept[Exception](read[WorkRecord](malformedRun.render()))
    intercept[IllegalArgumentException](YearWindow(2025, 2024))
    intercept[Exception](
      read[WorkRecord](encoded.replace("\"schemaVersion\":1", "\"schemaVersion\":2"))
    )
    intercept[IllegalArgumentException](work.copy(workId = "work:doi:not-a-doi"))
    intercept[IllegalArgumentException](
      CanonicalResearcher("researcher:orcid:garbage", "x", Map.empty, Vector.empty, None, p)
    )
    intercept[IllegalArgumentException](CoauthorPairCandidate(rid2, rid, wid, Some(2024), p))
    intercept[IllegalArgumentException](
      CoauthorEdge(edgeId, "researcher:openalex:bad", rid2, 1, 2020, 2021, Vector(wid), window, p)
    )
    intercept[IllegalArgumentException](
      CoauthorEdge(edgeId, rid, "researcher:openalex:bad", 1, 2020, 2021, Vector(wid), window, p)
    )
    val lexicalPairWithInvalidA =
      CoauthorEdge(edgeId, rid, rid2, 1, 2020, 2021, Vector(wid), window, p)
    assert("a" < rid2)
    assert(rid < "z")
    intercept[IllegalArgumentException] {
      lexicalPairWithInvalidA.copy(researcherA = "a")
    }
    intercept[IllegalArgumentException] {
      lexicalPairWithInvalidA.copy(researcherB = "z")
    }
    intercept[IllegalArgumentException](
      MatchDecision(
        "source:synthetic",
        rid,
        Map("x" -> Double.NaN),
        MatchOutcome.Accepted,
        0.5,
        Vector.empty,
        "er-v1",
        runId,
        p
      )
    )
    intercept[IllegalArgumentException](
      MatchDecision(
        wid,
        rid,
        Map.empty,
        MatchOutcome.Accepted,
        1.0,
        Vector.empty,
        "er-v1",
        "not-a-run",
        p
      )
    )
    intercept[IllegalArgumentException](
      MatchDecision(
        wid,
        rid,
        Map.empty,
        MatchOutcome.Accepted,
        1.0,
        Vector.empty,
        "er-v1",
        "run-not-a-uuid",
        p
      )
    )
    intercept[IllegalArgumentException](Venue("venue:synthetic", "x", Map.empty, p))
    intercept[IllegalArgumentException](
      Institution("institution:synthetic", "x", None, Map.empty, p)
    )
    intercept[IllegalArgumentException](Topic("topic:synthetic", "x", Map.empty, p))
    intercept[IllegalArgumentException](GraphNode("not-a-node", "Researcher", Map.empty, p))
    intercept[IllegalArgumentException](
      MatchDecision(
        "source:synthetic",
        rid,
        Map.empty,
        MatchOutcome.Accepted,
        1.0,
        Vector.empty,
        "er-v1",
        runId,
        p
      )
    )
    intercept[IllegalArgumentException](
      MatchDecision(
        "source:synthetic",
        rid,
        Map.empty,
        MatchOutcome.Accepted,
        Double.PositiveInfinity,
        Vector.empty,
        "er-v1",
        runId,
        p
      )
    )
  }

  test("wire boundaries reject malformed stable references and non-finite metrics") {
    val authorship = ujson.read(write(AuthorshipRecord(wid, rid, mentionId, 0, p))).obj
    authorship.update("workId", "work:doi:invalid")
    intercept[Exception](read[AuthorshipRecord](authorship.render()))

    val team = ujson.read(write(PublicationTeam(wid, Vector(mentionId), 1, Some(2024), p))).obj
    team.update("authorMentionIds", ujson.Arr("not-a-mention"))
    intercept[Exception](read[PublicationTeam](team.render()))

    val metrics = ujson
      .read(
        write(
          ResearcherMetrics(
            rid,
            1,
            1,
            1,
            1.0,
            1,
            Vector(wid),
            2.0,
            Identifiers.component("synthetic"),
            2,
            Some(Identifiers.community("synthetic")),
            Some(0.5),
            Some(1),
            window,
            None,
            p
          )
        )
      )
      .obj
    metrics.update("maximumTeamWorkIds", ujson.Arr("not-a-work"))
    intercept[Exception](read[ResearcherMetrics](metrics.render()))
    val infinite = ujson
      .read(
        write(
          ResearcherMetrics(
            rid,
            1,
            1,
            1,
            1.0,
            1,
            Vector(wid),
            2.0,
            Identifiers.component("synthetic"),
            2,
            Some(Identifiers.community("synthetic")),
            Some(0.5),
            Some(1),
            window,
            None,
            p
          )
        )
      )
      .obj
    infinite.update("weightedDegree", ujson.Num(Double.PositiveInfinity))
    intercept[Exception](read[ResearcherMetrics](infinite.render()))

    val item = ujson
      .read(
        write(
          EvidenceItem(
            evidenceId,
            EvidenceType.Metric,
            Some(wid),
            None,
            None,
            None,
            1.0,
            Some("synthetic metric"),
            p,
            Schema.Current,
            Vector.empty,
            Some(metricContext)
          )
        )
      )
      .obj
    item.update("workId", "not-a-work")
    intercept[Exception](read[EvidenceItem](item.render()))
    val badChunk = ujson
      .read(
        write(
          EvidenceItem(
            evidenceId,
            EvidenceType.TextChunk,
            None,
            None,
            Some(Identifiers.chunkProfile("entity:synthetic", "v1", "text", Some(0), "a" * 64)),
            None,
            1.0,
            Some("synthetic text"),
            p
          )
        )
      )
      .obj
    badChunk.update("chunkId", "not-a-chunk")
    intercept[Exception](read[EvidenceItem](badChunk.render()))
    val badPath = ujson
      .read(
        write(
          EvidenceItem(
            evidenceId,
            EvidenceType.GraphPath,
            None,
            None,
            None,
            Some(Vector(rid, rid2)),
            1.0,
            None,
            p
          )
        )
      )
      .obj
    badPath.update("graphPath", ujson.Arr("not-a-node"))
    intercept[Exception](read[EvidenceItem](badPath.render()))
    val missingPath = ujson
      .read(
        write(
          EvidenceItem(
            evidenceId,
            EvidenceType.GraphPath,
            None,
            None,
            None,
            Some(Vector(rid, rid2)),
            1.0,
            None,
            p
          )
        )
      )
      .obj
    missingPath.update("graphPath", ujson.Null)
    intercept[Exception](read[EvidenceItem](missingPath.render()))

    val malformedProvenance = ujson.read(write(work)).obj("provenance").obj
    malformedProvenance.update("observedAt", "not-an-instant")
    val malformedWork = ujson.read(write(work)).obj
    malformedWork.update("provenance", malformedProvenance)
    intercept[Exception](read[WorkRecord](malformedWork.render()))
    val missingObservedAt = ujson.read(write(work)).obj
    missingObservedAt("provenance").obj.remove("observedAt")
    intercept[Exception](read[WorkRecord](missingObservedAt.render()))

    val validVenue = Venue(Identifiers.venue("synthetic"), "Synthetic Venue", Map.empty, p)
    val badVenue = ujson.read(write(validVenue)).obj
    badVenue.update("venueId", "venue:synthetic")
    intercept[Exception](read[Venue](badVenue.render()))
    val validInstitution =
      Institution(Identifiers.institution("synthetic"), "Synthetic University", None, Map.empty, p)
    val badInstitution = ujson.read(write(validInstitution)).obj
    badInstitution.update("institutionId", "institution:synthetic")
    intercept[Exception](read[Institution](badInstitution.render()))
    val validTopic = Topic(Identifiers.topic("synthetic"), "Synthetic Topic", Map.empty, p)
    val badTopic = ujson.read(write(validTopic)).obj
    badTopic.update("topicId", "topic:synthetic")
    intercept[Exception](read[Topic](badTopic.render()))
    val validNode = GraphNode(rid, "Researcher", Map.empty, p)
    val badNode = ujson.read(write(validNode)).obj
    badNode.update("nodeId", "not-a-node")
    intercept[Exception](read[GraphNode](badNode.render()))
    val validDecision = MatchDecision(
      wid,
      rid,
      Map.empty,
      MatchOutcome.Accepted,
      1.0,
      Vector.empty,
      "er-v1",
      runId,
      p
    )
    val badSource = ujson.read(write(validDecision)).obj
    badSource.update("sourceId", "source:synthetic")
    intercept[Exception](read[MatchDecision](badSource.render()))
    val badTarget = ujson.read(write(validDecision)).obj
    badTarget.update("targetId", "target:synthetic")
    intercept[Exception](read[MatchDecision](badTarget.render()))

    val validMetricsForComponent = ResearcherMetrics(
      rid,
      1,
      1,
      1,
      1.0,
      1,
      Vector(wid),
      2.0,
      Identifiers.component("synthetic"),
      2,
      Some(Identifiers.community("synthetic")),
      Some(0.5),
      Some(1),
      window,
      None,
      p
    )
    assertEquals(read[ResearcherMetrics](write(validMetricsForComponent)), validMetricsForComponent)
    val badComponent = ujson.read(write(validMetricsForComponent)).obj
    badComponent.update("componentId", "cc:synthetic")
    intercept[Exception](read[ResearcherMetrics](badComponent.render()))

    val validMetricsForCommunity = ResearcherMetrics(
      rid,
      1,
      1,
      1,
      1.0,
      1,
      Vector(wid),
      2.0,
      Identifiers.component("synthetic"),
      2,
      Some(Identifiers.community("synthetic")),
      Some(0.5),
      Some(1),
      window,
      None,
      p
    )
    assertEquals(read[ResearcherMetrics](write(validMetricsForCommunity)), validMetricsForCommunity)
    val badCommunity = ujson.read(write(validMetricsForCommunity)).obj
    badCommunity.update("communityId", "community:synthetic")
    intercept[Exception](read[ResearcherMetrics](badCommunity.render()))
    val validEdge = CoauthorEdge(edgeId, rid, rid2, 1, 2020, 2021, Vector(wid), window, p)
    val badEdge = ujson.read(write(validEdge)).obj
    badEdge.update("edgeId", "edge:" + ("0" * 63) + "g")
    intercept[Exception](read[CoauthorEdge](badEdge.render()))
    val badResearcherA = ujson.read(write(validEdge)).obj
    badResearcherA.update("researcherA", "researcher:openalex:bad")
    intercept[Exception](read[CoauthorEdge](badResearcherA.render()))
    val badResearcherB = ujson.read(write(validEdge)).obj
    badResearcherB.update("researcherB", "researcher:openalex:bad")
    intercept[Exception](read[CoauthorEdge](badResearcherB.render()))
    val lexicalWireA = ujson.read(write(validEdge)).obj
    lexicalWireA.update("researcherA", "a")
    lexicalWireA.update("researcherB", rid2)
    assert("a" < rid2)
    intercept[Exception](read[CoauthorEdge](lexicalWireA.render()))
    val lexicalWireB = ujson.read(write(validEdge)).obj
    lexicalWireB.update("researcherA", rid)
    lexicalWireB.update("researcherB", "z")
    assert(rid < "z")
    intercept[Exception](read[CoauthorEdge](lexicalWireB.render()))
    val lexicalWireBoth = ujson.read(write(validEdge)).obj
    lexicalWireBoth.update("researcherA", "a")
    lexicalWireBoth.update("researcherB", "b")
    assert("a" < "b")
    intercept[Exception](read[CoauthorEdge](lexicalWireBoth.render()))
    val badRun = ujson.read(write(validDecision)).obj
    badRun.update("runId", "not-a-run")
    intercept[Exception](read[MatchDecision](badRun.render()))

    val bundle = ujson
      .read(
        write(
          EvidenceBundle(
            Identifiers.bundle("synthetic"),
            Vector(
              EvidenceItem(
                evidenceId,
                EvidenceType.Metric,
                Some(wid),
                None,
                None,
                None,
                1.0,
                Some("synthetic metric"),
                p,
                Schema.Current,
                Vector.empty,
                Some(metricContext)
              )
            ),
            runId,
            Some("prompt-v1"),
            Some("model-v1"),
            p
          )
        )
      )
      .obj
    bundle.update("metricRunId", "run-invalid")
    intercept[Exception](read[EvidenceBundle](bundle.render()))

    val claim = ujson
      .read(
        write(
          AnswerClaim(
            Identifiers.claim("synthetic"),
            "Synthetic claim",
            Vector(evidenceId),
            VerificationStatus.Verified,
            None,
            p
          )
        )
      )
      .obj
    claim.update("evidenceIds", ujson.Arr("not-an-evidence-id"))
    intercept[Exception](read[AnswerClaim](claim.render()))

    val graphEdge = ujson
      .read(
        write(
          GraphEdge(
            edgeId,
            rid,
            "COAUTHORED_WITH",
            rid2,
            Map.empty,
            false,
            p
          )
        )
      )
      .obj
    graphEdge.update("fromId", "not-a-node")
    intercept[Exception](read[GraphEdge](graphEdge.render()))
  }

  test(
    "IDs are deterministic, length-delimited, Unicode-safe, versioned, and directional when requested"
  ) {
    assertEquals(Identifiers.work("DBLP", "x"), Identifiers.work("dblp", "x"))
    assertNotEquals(Identifiers.sha256(Seq("ab", "c")), Identifiers.sha256(Seq("a", "bc")))
    assertEquals(Identifiers.coauthorEdge(rid2, rid, window, "graph-v1"), edgeId)
    assertNotEquals(Identifiers.coauthorEdge(rid, rid2, window, "graph-v2"), edgeId)
    assertEquals(
      Identifiers.graphEdge("AUTHORED", rid, wid, "v1", Seq("e")),
      Identifiers.graphEdge("AUTHORED", wid, rid, "v1", Seq("e"))
    )
    assertNotEquals(
      Identifiers.graphEdge("AUTHORED", rid, wid, "v1", Seq("e"), directed = true),
      Identifiers.graphEdge("AUTHORED", wid, rid, "v1", Seq("e"), directed = true)
    )
    val hash = "0123456789abcdef" * 4
    assertNotEquals(
      Identifiers.chunkProfile("é", "v1", "profile", None, hash),
      Identifiers.chunkProfile("e", "v1", "profile", None, hash)
    )
    intercept[IllegalArgumentException](
      Identifiers.chunkProfile("x", "v1", "profile", Some(-1), hash)
    )
  }

  test(
    "external identifier normalization accepts ORCID final X, DOI URLs/case, and OpenAlex URIs"
  ) {
    assert(Identifiers.validOrcid("0000-0002-1694-233X"))
    assert(Identifiers.validOrcid("https://orcid.org/000000021694233X"))
    assert(!Identifiers.validOrcid("0000-0002-1694-2330"))
    assert(Identifiers.validDoi("https://doi.org/10.1234/SYNTHETIC.1"))
    assertEquals(
      Identifiers.work("doi", "https://doi.org/10.1234/SYNTHETIC.1"),
      Identifiers.work("doi", "10.1234/synthetic.1")
    )
    assertEquals(
      Identifiers.researcher("openalex", Some("https://openalex.org/A123"), "v1", "e"),
      rid
    )
    assert(
      Identifiers.validResearcherId(Identifiers.researcher("scholarchain", None, "v1", "synthetic"))
    )
    assertEquals(
      Identifiers.canonicalIdentifier("doi", "https://doi.org/10.1234/SYNTHETIC.1"),
      Some("10.1234/synthetic.1")
    )
    assertEquals(
      Identifiers.canonicalIdentifier("doi", "doi:10.1234/SYNTHETIC.1"),
      Some("10.1234/synthetic.1")
    )
    assertEquals(
      Identifiers.canonicalIdentifier("arxiv", "https://arxiv.org/abs/2401.01234v2"),
      Some("2401.01234v2")
    )
    assertEquals(
      Identifiers.canonicalIdentifier("orcid", "https://orcid.org/0000-0002-1694-233X"),
      Some("0000-0002-1694-233X")
    )
    assertEquals(
      Identifiers.canonicalIdentifier("openalex-work", "https://openalex.org/W123"),
      Some("W123")
    )
    assertEquals(Identifiers.canonicalIdentifier("openalex-author", "A123"), Some("A123"))
    assertEquals(Identifiers.canonicalIdentifier("semantic-scholar", " S123 "), Some("S123"))
    assertEquals(
      Identifiers.canonicalIdentifier(
        "semantic-scholar",
        "https://www.semanticscholar.org/paper/ABCDEF0123"
      ),
      Some("paper:abcdef0123")
    )
    assertEquals(
      Identifiers.canonicalIdentifier(
        "semantic-scholar",
        "https://www.semanticscholar.org/author/Jane-Doe/12345"
      ),
      Some("author:12345")
    )
    assertEquals(
      Identifiers.canonicalIdentifier("repository-url", "HTTPS://GitHub.com/u/r/"),
      Some("https://github.com/u/r")
    )
    assertEquals(
      Identifiers.canonicalIdentifier("repository-url", "https://LOCALHOST:8080/u/r?x=1#fragment"),
      Some("https://localhost:8080/u/r?x=1")
    )
    assertNotEquals(
      Identifiers.canonicalIdentifier("repository-url", "https://localhost:8080/u/r"),
      Identifiers.canonicalIdentifier("repository-url", "https://localhost:9090/u/r")
    )
    assertEquals(
      Identifiers.canonicalIdentifier("repository-url", "https://user@example.org/u/r"),
      None
    )
    assertEquals(Identifiers.canonicalIdentifier("openalex-work", "A123"), None)
    assertEquals(Identifiers.canonicalIdentifier("doi", "not-a-doi"), None)
    assertEquals(Identifiers.canonicalIdentifier("unsupported", "x"), None)
  }

  test("run manifests require a supplied config digest and exclusive creation") {
    val digest = s"sha256:${Identifiers.sha256(Seq("synthetic-config-bytes"))}"
    val manifest = RunManifest.create(
      Map("dblp" -> "synthetic-snapshot"),
      Map("policy" -> "v1"),
      digest,
      p
    )
    assertEquals(read[RunManifest](write(manifest)), manifest)
    val path = Files.createTempFile("synthetic-run-manifest", ".json")
    Files.deleteIfExists(path)
    assertEquals(RunManifest.writeExclusive(path, manifest), Right(()))
    val before = Files.readAllBytes(path)
    assert(RunManifest.writeExclusive(path, manifest).isLeft)
    assertEquals(Files.readAllBytes(path).toSeq, before.toSeq)
    Files.deleteIfExists(path)
  }

  test("configuration loads HOCON, nested parameters, environment overrides, and redacted errors") {
    val file = Paths.get(getClass.getResource("/fictional-core.conf").toURI)
    val loaded = ConfigLoader.fromHoconFile(
      file,
      Map(
        "SCHOLARCHAIN_ENVIRONMENT" -> "test-env",
        "SCHOLARCHAIN_BRIDGE_PARAMETERS_JSON" -> "{\"samples\": 32}"
      )
    )
    assertEquals(loaded.map(_.environment), Right("test-env"))
    assertEquals(loaded.map(_.bridgeParameters("samples")), Right("32"))
    val malformed = Files.createTempFile("synthetic-invalid-config", ".conf")
    Files.writeString(malformed, "scholarchain { schemaVersion = 9 secret = \"do-not-return\" }")
    val result = ConfigLoader.fromHoconFile(malformed)
    assert(result.isLeft)
    assert(!result.left.toOption.exists(_.contains("do-not-return")))
    Files.deleteIfExists(malformed)
  }

  test("HOCON environment schema override reaches schema validation") {
    val file = Paths.get(getClass.getResource("/fictional-core.conf").toURI)
    val unsupported = ConfigLoader.fromHoconFile(
      file,
      Map("SCHOLARCHAIN_SCHEMA_VERSION" -> "2")
    )
    assertEquals(unsupported, Left("unsupported configuration schema version"))

    val supported = ConfigLoader.fromHoconFile(
      file,
      Map("SCHOLARCHAIN_SCHEMA_VERSION" -> "1")
    )
    assertEquals(supported.map(_.schemaVersion), Right(1))
  }

  test("internal IDs require labeled SHA-256 payloads") {
    assert(Identifiers.validBundleId(Identifiers.bundle("synthetic")))
    assert(Identifiers.validClaimId(Identifiers.claim("synthetic")))
    assert(Identifiers.validQueryId(Identifiers.query("synthetic")))
    assert(!Identifiers.validBundleId("evidence-bundle:synthetic"))
    assert(!Identifiers.validClaimId("claim:"))
    assert(!Identifiers.validQueryId("query:synthetic:not-a-digest"))
  }

  test("labeled ID generators and validators share one-to-thirty-two character domains") {
    val one = "a"
    val max = "a" + ("b" * 31)
    val tooLong = "a" + ("b" * 32)
    val generated = Seq(
      Identifiers.bundle(one),
      Identifiers.venue(one),
      Identifiers.institution(one),
      Identifiers.topic(one),
      Identifiers.component(one),
      Identifiers.community(one),
      Identifiers.claim(one),
      Identifiers.query(one),
      Identifiers.bundle(max),
      Identifiers.venue(max),
      Identifiers.institution(max),
      Identifiers.topic(max),
      Identifiers.component(max),
      Identifiers.community(max),
      Identifiers.claim(max),
      Identifiers.query(max)
    )
    assert(generated.forall(id => id.split(":").lastOption.exists(_.matches("[0-9a-f]{64}"))))
    assert(Identifiers.validBundleId(Identifiers.bundle(one)))
    assert(Identifiers.validBundleId(Identifiers.bundle(max)))
    assert(Identifiers.validVenueId(Identifiers.venue(one)))
    assert(Identifiers.validVenueId(Identifiers.venue(max)))
    assert(Identifiers.validInstitutionId(Identifiers.institution(one)))
    assert(Identifiers.validInstitutionId(Identifiers.institution(max)))
    assert(Identifiers.validTopicId(Identifiers.topic(one)))
    assert(Identifiers.validTopicId(Identifiers.topic(max)))
    assert(Identifiers.validComponentId(Identifiers.component(one)))
    assert(Identifiers.validComponentId(Identifiers.component(max)))
    assert(Identifiers.validCommunityId(Identifiers.community(one)))
    assert(Identifiers.validCommunityId(Identifiers.community(max)))
    assert(Identifiers.validClaimId(Identifiers.claim(one)))
    assert(Identifiers.validClaimId(Identifiers.claim(max)))
    assert(Identifiers.validQueryId(Identifiers.query(one)))
    assert(Identifiers.validQueryId(Identifiers.query(max)))
    val labeledGenerators: Seq[(String => String, String => Boolean)] = Seq(
      (Identifiers.bundle, Identifiers.validBundleId),
      (Identifiers.venue, Identifiers.validVenueId),
      (Identifiers.institution, Identifiers.validInstitutionId),
      (Identifiers.topic, Identifiers.validTopicId),
      (Identifiers.component, Identifiers.validComponentId),
      (Identifiers.community, Identifiers.validCommunityId),
      (Identifiers.claim, Identifiers.validClaimId),
      (Identifiers.query, Identifiers.validQueryId)
    )
    labeledGenerators.foreach { case (generator, validator) =>
      Seq(one, "ab", "a" + ("b" * 30), max).foreach(label => assert(validator(generator(label))))
      intercept[IllegalArgumentException](generator(""))
      intercept[IllegalArgumentException](generator(tooLong))
    }
    intercept[IllegalArgumentException](Identifiers.researcher("x", Some("A123"), "v1", "e"))
    intercept[IllegalArgumentException](
      Identifiers.researcher("openalex-work", Some("W123"), "v1", "e")
    )
    assert(
      Identifiers.validResearcherId(
        Identifiers.researcher("openalex-author", Some("A123"), "v1", "e")
      )
    )
    assert(
      Identifiers.validResearcherId(
        Identifiers.researcher("ORCID", Some("0000-0002-1694-233X"), "v1", "e")
      )
    )
    assert(
      Identifiers.validResearcherId(Identifiers.researcher("OpenAlex", Some("A123"), "v1", "e"))
    )
    assert(
      Identifiers.validResearcherId(
        Identifiers.researcher("Semantic-Scholar", Some("S123"), "v1", "e")
      )
    )
    assert(Identifiers.validResearcherId(Identifiers.researcher("arbitrary", None, "v", "e")))
    assert(Identifiers.validResearcherId(Identifiers.researcher("arbitrary", None, "v" * 64, "e")))
    intercept[IllegalArgumentException](Identifiers.researcher("arbitrary", None, "v" * 65, "e"))
  }

  test("metric selection is required only for metric-bearing operations") {
    val pathOnly = QueryPlan(
      Vector(QueryOperation.ShortestPath),
      Vector.empty,
      Some(window),
      Vector.empty,
      Vector.empty,
      None,
      Vector.empty,
      10,
      10,
      3,
      p
    )
    assertEquals(pathOnly.requestedMetric, None)
    intercept[IllegalArgumentException] {
      QueryPlan(
        Vector(QueryOperation.RankResearchers),
        Vector("Ada Example"),
        Some(window),
        Vector.empty,
        Vector.empty,
        None,
        Vector.empty,
        10,
        10,
        3,
        p
      )
    }
    val temporal = QueryPlan(
      Vector(QueryOperation.TemporalComparison),
      Vector("Ada Example"),
      Some(YearWindow(2010, 2014)),
      Vector.empty,
      Vector.empty,
      Some(CollaborationMetric.PublicationCount),
      Vector.empty,
      10,
      10,
      3,
      p,
      comparisonWindow = Some(YearWindow(2020, 2024))
    )
    assertEquals(read[QueryPlan](write(temporal)), temporal)
    intercept[IllegalArgumentException] {
      temporal.copy(comparisonWindow = None)
    }
    intercept[IllegalArgumentException] {
      temporal.copy(window = None)
    }
    intercept[IllegalArgumentException] {
      temporal.copy(requestedMetric = None)
    }
  }

  test("phase nine facts and audit contracts round-trip while abstention remains evidence-free") {
    val fact = ClaimFact(
      ClaimFactType.Metric,
      researcherId = Some(rid),
      metric = Some(CollaborationMetric.DistinctCoauthorCount),
      metricValue = Some(0.0),
      metricDefinitionVersion = Some("distinct-coauthors-v1"),
      window = Some(window),
      runId = Some(runId)
    )
    assertEquals(read[ClaimFact](write(fact)), fact)
    val descriptive = ClaimFact(
      ClaimFactType.DescriptiveContext,
      runId = Some(runId),
      sourceUri = Some("s3://local-fixture/chunk-1?version=v1&sha256=" + ("a" * 64)),
      descriptiveText = Some("Synthetic descriptive context; untrusted and not graph evidence.")
    )
    assertEquals(read[ClaimFact](write(descriptive)), descriptive)
    intercept[IllegalArgumentException] {
      ClaimFact(
        ClaimFactType.DescriptiveContext,
        runId = Some(runId),
        sourceUri = Some("fixture://chunk")
      )
    }
    intercept[IllegalArgumentException] {
      descriptive.copy(descriptiveText = Some(" " * 4097))
    }
    val hop = ClaimPathHop(rid, rid2, Vector(wid), Vector(2020), Some(1.0), p)
    val pathFact = ClaimFact(
      ClaimFactType.Path,
      runId = Some(runId),
      window = Some(window),
      pathResearcherIds = Vector(rid, rid2),
      pathHops = Vector(hop)
    )
    assertEquals(read[ClaimFact](write(pathFact)), pathFact)
    intercept[IllegalArgumentException] {
      pathFact.copy(pathHops = Vector(hop.copy(years = Vector(2014))))
    }
    intercept[IllegalArgumentException] {
      pathFact.copy(pathHops = Vector(hop.copy(provenance = p.copy(runId = Identifiers.run()))))
    }
    val producerCommunity = ClaimFact(
      ClaimFactType.Community,
      researcherId = Some(rid),
      window = Some(window),
      runId = Some(runId),
      communityId = Some(rid) // accepted producer leader key, preserved exactly
    )
    val producerComponent = ClaimFact(
      ClaimFactType.Component,
      researcherId = Some(rid),
      window = Some(window),
      runId = Some(runId),
      componentId = Some(rid)
    )
    assertEquals(read[ClaimFact](write(producerCommunity)), producerCommunity)
    assertEquals(read[ClaimFact](write(producerComponent)), producerComponent)
    val legacyClaim = AnswerClaim(
      Identifiers.claim("legacy-phase8-claim"),
      "Legacy typed claim text",
      Vector(evidenceId),
      VerificationStatus.Verified,
      None,
      p
    )
    val legacyWire = ujson.read(write(legacyClaim))
    legacyWire.obj.remove("fact")
    assertEquals(read[AnswerClaim](legacyWire.render()).fact, None)
    intercept[IllegalArgumentException] {
      ClaimFact(ClaimFactType.Metric, researcherId = Some(rid), metricValue = Some(1.0))
    }

    val abstention = AnswerOutcome(
      AnswerDisposition.Abstained,
      None,
      None,
      Some("insufficient-evidence")
    )
    assertEquals(read[AnswerOutcome](write(abstention)), abstention)
    intercept[IllegalArgumentException] {
      AnswerOutcome(AnswerDisposition.Abstained, None, None, None)
    }

    val binding = MetricRunBinding(
      rid,
      CollaborationMetric.DistinctCoauthorCount,
      "distinct-coauthors-v1",
      window,
      runId,
      p
    )
    val audit = RuntimeAuditRecord(
      "request-synthetic-1",
      "trace-synthetic-1",
      Identifiers.query("phase9-audit"),
      None,
      Vector(rid),
      Vector.empty,
      Vector(binding),
      Some(runId),
      Vector("planner-v1"),
      Vector("provider-model-v1"),
      None,
      12,
      Vector(RuntimeStageOutcome("planner", RuntimeStageStatus.Succeeded)),
      None,
      None,
      AnswerDisposition.Abstained,
      p
    )
    assertEquals(read[RuntimeAuditRecord](write(audit)), audit)
    assertEquals(audit.tokenUsage, None) // provider did not expose usage; this is not zero tokens
    val ambiguousAudit = audit.copy(
      resolvedResearcherIds = Vector.empty,
      clarificationCandidateResearcherIds = Vector(rid, rid2)
    )
    assertEquals(read[RuntimeAuditRecord](write(ambiguousAudit)), ambiguousAudit)
    assertEquals(ambiguousAudit.resolvedResearcherIds, Vector.empty)
    assertEquals(ambiguousAudit.clarificationCandidateResearcherIds, Vector(rid, rid2))
    val legacyAuditWire = ujson.read(write(audit))
    assert(!legacyAuditWire.obj.contains("clarificationCandidateResearcherIds"))
    assertEquals(
      read[RuntimeAuditRecord](legacyAuditWire.render()).clarificationCandidateResearcherIds,
      Vector.empty
    )
    intercept[IllegalArgumentException] {
      ambiguousAudit.copy(clarificationCandidateResearcherIds = Vector(rid, rid))
    }
    intercept[IllegalArgumentException] {
      ambiguousAudit.copy(clarificationCandidateResearcherIds = Vector(rid, rid2, rid))
    }
    intercept[IllegalArgumentException] {
      audit.copy(clarificationCandidateResearcherIds = Vector(rid))
    }
    intercept[IllegalArgumentException](audit.copy(evidenceIds = Vector(evidenceId, evidenceId)))
    intercept[IllegalArgumentException](binding.copy(runId = Identifiers.run()))

    val item = EvidenceItem(
      evidenceId,
      EvidenceType.Metric,
      None,
      None,
      None,
      None,
      1.0,
      None,
      p,
      metricContext = Some(metricContext)
    )
    val missing = MissingEvidence("metric", "not_computed")
    assertEquals(read[MissingEvidence](write(missing)), missing)
    val bundle = EvidenceBundle(
      Identifiers.bundle("phase9-missing"),
      Vector(item),
      runId,
      None,
      None,
      p,
      missingEvidence = Vector(missing)
    )
    assertEquals(read[EvidenceBundle](write(bundle)), bundle)
    val oldBundleWire = ujson.read(write(bundle))
    oldBundleWire.obj.remove("missingEvidence")
    assertEquals(read[EvidenceBundle](oldBundleWire.render()).missingEvidence, Vector.empty)
    intercept[IllegalArgumentException](bundle.copy(missingEvidence = Vector(missing, missing)))
    intercept[IllegalArgumentException](MissingEvidence("metric", "raw exception: secret"))
    intercept[IllegalArgumentException](MissingEvidence("metric kind", "not_computed"))
  }

  test("configuration parameter JSON failures are returned as redacted Left values") {
    val file = Paths.get(getClass.getResource("/fictional-core.conf").toURI)
    val cases = Seq("[1]", "{\"nested\":{\"x\":1}}", "{\"x\":1e999}")
    cases.foreach { raw =>
      val result = ConfigLoader.fromHoconFile(
        file,
        Map("SCHOLARCHAIN_BRIDGE_PARAMETERS_JSON" -> raw)
      )
      assert(result.isLeft)
      assert(!result.left.toOption.exists(_.contains(raw)))
    }
    val reversed = ConfigLoader.fromHoconFile(
      file,
      Map("SCHOLARCHAIN_WINDOW_START" -> "2025", "SCHOLARCHAIN_WINDOW_END" -> "2024")
    )
    assert(reversed.isLeft)
  }

  test("all allow-listed environment names map to their intended configuration fields") {
    val file = Paths.get(getClass.getResource("/fictional-core.conf").toURI)
    val environment = Map(
      "SCHOLARCHAIN_SCHEMA_VERSION" -> "1",
      "SCHOLARCHAIN_ENVIRONMENT" -> "env-fixture",
      "SCHOLARCHAIN_RAW_BUCKET" -> "env-raw",
      "SCHOLARCHAIN_CURATED_BUCKET" -> "env-curated",
      "SCHOLARCHAIN_GRAPH_BUCKET" -> "env-graph",
      "SCHOLARCHAIN_RAG_BUCKET" -> "env-rag",
      "SCHOLARCHAIN_EMBEDDING_MODEL" -> "env-embedding",
      "SCHOLARCHAIN_SYNTHESIS_MODEL" -> "env-synthesis",
      "SCHOLARCHAIN_VERIFICATION_MODEL" -> "env-verification",
      "SCHOLARCHAIN_ACCEPT_THRESHOLD" -> "0.91",
      "SCHOLARCHAIN_REJECT_THRESHOLD" -> "0.19",
      "SCHOLARCHAIN_WINDOW_START" -> "2016",
      "SCHOLARCHAIN_WINDOW_END" -> "2025",
      "SCHOLARCHAIN_BRIDGE_POLICY_VERSION" -> "env-bridge-policy",
      "SCHOLARCHAIN_GRAPH_ENDPOINT" -> "https://fixture.invalid/env-graph",
      "SCHOLARCHAIN_VECTOR_ENDPOINT" -> "https://fixture.invalid/env-vector",
      "SCHOLARCHAIN_BRIDGE_ALGORITHM" -> "env-bridge-algorithm",
      "SCHOLARCHAIN_BRIDGE_PARAMETERS_JSON" -> "{\"samples\": 64}",
      "SCHOLARCHAIN_MODEL_PARAMETERS_JSON" -> "{\"temperature\": 0.2}"
    )
    val loaded = ConfigLoader.fromHoconFile(file, environment)
    assertEquals(loaded.map(_.schemaVersion), Right(1))
    assertEquals(loaded.map(_.environment), Right("env-fixture"))
    assertEquals(loaded.map(_.rawBucket), Right("env-raw"))
    assertEquals(loaded.map(_.curatedBucket), Right("env-curated"))
    assertEquals(loaded.map(_.graphBucket), Right("env-graph"))
    assertEquals(loaded.map(_.ragBucket), Right("env-rag"))
    assertEquals(loaded.map(_.embeddingModel), Right("env-embedding"))
    assertEquals(loaded.map(_.synthesisModel), Right("env-synthesis"))
    assertEquals(loaded.map(_.verificationModel), Right("env-verification"))
    assertEquals(loaded.map(_.acceptThreshold), Right(0.91))
    assertEquals(loaded.map(_.rejectThreshold), Right(0.19))
    assertEquals(loaded.map(_.window), Right(YearWindow(2016, 2025)))
    assertEquals(loaded.map(_.bridgePolicyVersion), Right("env-bridge-policy"))
    assertEquals(loaded.map(_.graphEndpoint), Right("https://fixture.invalid/env-graph"))
    assertEquals(loaded.map(_.vectorEndpoint), Right("https://fixture.invalid/env-vector"))
    assertEquals(loaded.map(_.bridgeAlgorithm), Right("env-bridge-algorithm"))
    assertEquals(loaded.map(_.bridgeParameters("samples")), Right("64"))
    assertEquals(loaded.map(_.modelParameters("temperature")), Right("0.2"))
  }
}
