package edu.uic.scholarchain.spark

import munit.FunSuite
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{
  ArrayType,
  DoubleType,
  IntegerType,
  LongType,
  MapType,
  StringType,
  StructField,
  StructType
}
import scala.jdk.CollectionConverters.*
import scala.concurrent.duration.*
import java.nio.file.{Files, Path}
import edu.uic.scholarchain.core.Identifiers

class Phase6AlgorithmsSuite extends FunSuite {
  override val munitTimeout = 120.seconds

  private lazy val spark = SparkSession
    .builder()
    .master("local[2]")
    .appName("phase6-feature-test")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
  override def beforeAll(): Unit = spark.sparkContext.setLogLevel("ERROR")
  override def afterAll(): Unit = if (spark != null) spark.stop()
  private def nodes(ids: Seq[String]) = spark.createDataFrame(
    ids.map(id => Row(id)).asJava,
    StructType(Seq(StructField("researcher_id", StringType, nullable = false)))
  )
  private def edges(rows: Seq[(String, String)]) = spark.createDataFrame(
    rows.map { case (a, b) => Row(a, b) }.asJava,
    StructType(
      Seq(
        StructField("researcher_a", StringType, nullable = false),
        StructField("researcher_b", StringType, nullable = false)
      )
    )
  )
  private def works(rows: Seq[(String, Int)]) = spark.createDataFrame(
    rows.map { case (id, year) => Row(id, year) }.asJava,
    StructType(
      Seq(
        StructField("work_id", StringType, nullable = false),
        StructField("year", IntegerType, nullable = false)
      )
    )
  )
  test("configuration rejects inverted windows and unsafe bounds") {
    intercept[IllegalArgumentException](Phase6Config(2025, 2024))
    intercept[IllegalArgumentException](Phase6Config(2020, 2024, maxPathHops = -1))
    intercept[IllegalArgumentException](Phase6Config(2020, 2024, runId = "run-not-v4"))
    assert(Identifiers.validRun(Phase6Config(2020, 2024).runId))
  }

  test("configuration rejects duplicate window labels") {
    intercept[IllegalArgumentException](
      Phase6Config(
        2020,
        2025,
        windows = Vector(Phase6Window("same", 2020, 2022), Phase6Window("same", 2023, 2025))
      )
    )
  }

  test("fallback canonical IDs use the core-valid ScholarChain namespace") {
    val researcher = "researcher:scholarchain:phase6:" + ("a" * 64)
    val work = "work:scholarchain:phase6:" + ("b" * 64)
    assert(Identifiers.validResearcherId(researcher))
    assert(Identifiers.validWorkId(work))
    assert(!Identifiers.validResearcherId("researcher:phase6:" + ("a" * 64)))
  }

  test("schema contract separates observations from canonical authorships") {
    assert(Phase6Schemas.authorship.contains("work_id"))
    assert(Phase6Schemas.authorshipObservation.contains("author_position"))
    assert(!Phase6Schemas.authorship.contains("author_position"))
  }

  test("observation relation preserves native work provenance") {
    val observations = spark.createDataFrame(
      Seq(Row("mention:a", "work:canonical", "researcher:a")).asJava,
      StructType(
        Seq(
          StructField("mention_id", StringType),
          StructField("work_id", StringType),
          StructField("researcher_id", StringType)
        )
      )
    )
    val relation = Phase6Algorithms.observationRelation(observations)
    assert(relation.columns.contains("native_work_id"))
    assertEquals(relation.columns.head, "mention_id")
    assertEquals(relation.count(), 1L)
  }

  test("canonicalized observations preserve source and decision provenance separately") {
    val observations = spark.createDataFrame(
      Seq(
        Row(
          "mention:a",
          "native-work-1",
          "native-work-1",
          0,
          2020,
          "native-source-1",
          "native-record-1"
        )
      ).asJava,
      StructType(
        Seq(
          StructField("mention_id", StringType),
          StructField("native_work_id", StringType),
          StructField("work_id", StringType),
          StructField("author_position", IntegerType),
          StructField("year", IntegerType),
          StructField("provenance_ref", StringType),
          StructField("source_record_id", StringType)
        )
      )
    )
    val provenance = StructType(
      Seq(StructField("sourceRecordId", StringType), StructField("sourceType", StringType))
    )
    val decision = StructType(
      Seq(
        StructField("sourceId", StringType),
        StructField("targetId", StringType),
        StructField("features", MapType(StringType, DoubleType)),
        StructField("decision", StringType),
        StructField("confidence", DoubleType),
        StructField("reasonCodes", ArrayType(StringType)),
        StructField("runId", StringType),
        StructField("policyVersion", StringType),
        StructField("provenance", provenance),
        StructField("schemaVersion", IntegerType)
      )
    )
    val resolution = spark.createDataFrame(
      Seq(
        Row(
          Seq(
            Row(
              "mention:a",
              "mention:b",
              Map("score" -> 0.99).asJava,
              "accepted",
              0.99,
              Seq("same-person").asJava,
              "decision-run-1",
              "decision-policy-1",
              Row("decision-record-1", "resolver"),
              1
            )
          ).asJava,
          Seq.empty[Row].asJava,
          Seq.empty[Row].asJava,
          Seq.empty[Row].asJava,
          0L
        )
      ).asJava,
      StructType(
        Seq(
          StructField("accepted", ArrayType(decision)),
          StructField("rejected", ArrayType(decision)),
          StructField("unresolved", ArrayType(decision)),
          StructField("conflicts", ArrayType(decision)),
          StructField("duplicateOccurrences", LongType)
        )
      )
    )
    val (enriched, _) = Phase6Queries.canonicalizeMentions(
      observations,
      resolution,
      Phase6Config(2020, 2024, partitions = 2),
      Some(observations.select("mention_id"))
    )
    val relation = Phase6Algorithms.observationRelation(enriched)
    assert(relation.columns.distinct.length == relation.columns.length)
    val row = relation
      .select("provenance_ref", "decision_provenance_ref", "decision_policy_version")
      .first()
    assert(row.getAs[String]("provenance_ref") == "native-source-1")
    assert(row.getAs[String]("decision_provenance_ref") == "decision-record-1")
    assert(row.getAs[String]("decision_policy_version") == "decision-policy-1")
  }

  test("integrity tags retain typed source and related references") {
    val rows = spark.createDataFrame(
      Seq(Row("work:native:1", "record:1")).asJava,
      StructType(
        Seq(
          StructField("native_work_id", StringType),
          StructField("source_record_id", StringType)
        )
      )
    )
    val violations = Phase6Integrity.tag(
      rows,
      "Work",
      "missing-work-id",
      col("native_work_id"),
      lit(null),
      col("source_record_id"),
      "native-root",
      "00000000-0000-4000-8000-000000000000"
    )
    val row = violations.first()
    assert(row.getAs[String]("entity_type") == "Work")
    assert(row.getAs[String]("reason") == "missing-work-id")
    assert(row.getAs[String]("source_record_id") == "record:1")
  }

  test("components retain an isolate and connect a hand-checkable path") {
    val nodeDf = nodes(Seq("A", "B", "C", "D"))
    val edgeDf = edges(Seq(("A", "B"), ("B", "C")))
    val (out, converged, _) =
      Phase6Algorithms.connectedComponents(nodeDf, edgeDf, Phase6Config(2020, 2024))
    val labels = out.collect().map(r => r.getString(0) -> r.getString(1)).toMap
    assert(converged)
    assertEquals(labels("A"), labels("C"))
    assertNotEquals(labels("D"), labels("A"))
  }

  test("label propagation converges on a cycle without synchronous oscillation") {
    val (out, converged, iterations) = Phase6Queries.labelPropagation(
      nodes(Seq("A", "B", "C", "D")),
      edges(Seq(("A", "B"), ("B", "C"), ("C", "D"), ("D", "A"))),
      Phase6Config(2020, 2024, maxCommunityIterations = 20)
    )
    assert(converged)
    assert(iterations > 0)
    assertEquals(out.select("validity_status").distinct().first().getString(0), "valid")
    assertEquals(out.select("community_id").distinct().count(), 1L)
  }

  test("label propagation checkpoints adjacency before iterative MIS joins") {
    val checkpointDir = Files.createTempDirectory("phase6-community-adjacency-checkpoint")
    spark.sparkContext.setCheckpointDir(checkpointDir.toString)
    val (out, converged, _) = Phase6Queries.labelPropagation(
      nodes(Seq("A", "B", "C", "D")),
      edges(Seq(("A", "B"), ("B", "C"), ("C", "D"), ("D", "A"))),
      Phase6Config(
        2020,
        2024,
        maxCommunityIterations = 20,
        checkpointDir = Some(checkpointDir.toString)
      )
    )
    assert(converged)
    assertEquals(out.select("validity_status").distinct().first().getString(0), "valid")
    assertEquals(out.select("community_id").distinct().count(), 1L)
  }

  test("label propagation preserves two dense groups across a weak bridge") {
    val (out, converged, _) = Phase6Queries.labelPropagation(
      nodes(Seq("A", "B", "C", "D", "E", "F")),
      edges(
        Seq(
          ("A", "B"),
          ("B", "C"),
          ("C", "A"),
          ("D", "E"),
          ("E", "F"),
          ("F", "D"),
          ("C", "D")
        )
      ),
      Phase6Config(2020, 2024, maxCommunityIterations = 20)
    )
    assert(converged)
    val sizes = out.groupBy("community_id").count().collect().map(_.getLong(1)).toSet
    assertEquals(sizes, Set(3L))
    assertEquals(out.select("community_id").distinct().count(), 2L)
  }

  test("label propagation resolves equal winning votes deterministically") {
    val (out, converged, _) = Phase6Queries.labelPropagation(
      nodes(Seq("A", "B", "C")),
      edges(Seq(("A", "B"), ("A", "C"))),
      Phase6Config(2020, 2024, maxCommunityIterations = 20)
    )
    assert(converged)
    val labels = out
      .select("researcher_id", "community_id")
      .collect()
      .map(r => r.getString(0) -> r.getString(1))
      .toMap
    assertEquals(labels.values.toSet.size, 1)
    assertEquals(labels("A"), "B")
  }

  test("community exhaustion is marked invalid and the main closure gate quarantines it") {
    val (_, converged, iterations) = Phase6Queries.labelPropagation(
      nodes(Seq("A", "B", "C")),
      edges(Seq(("A", "B"), ("B", "C"))),
      Phase6Config(2020, 2024, maxCommunityIterations = 1)
    )
    assert(!converged)
    assertEquals(iterations, 1)
    intercept[IllegalStateException] {
      Phase6Main.requireConvergedCommunityClosure(Seq(("window", false, iterations)))
    }
    Phase6Main.requireConvergedCommunityClosure(Seq(("window", true, 2)))
  }

  test("configured reliable checkpoints bound persisted RDD registry state") {
    val checkpointDir = Files.createTempDirectory("phase6-iterative-checkpoint")
    spark.sparkContext.setCheckpointDir(checkpointDir.toString)
    val cfg = Phase6Config(
      2020,
      2024,
      maxComponentIterations = 12,
      maxCommunityIterations = 12,
      checkpointDir = Some(checkpointDir.toString)
    )
    val nodeDf = nodes((1 to 12).map(i => s"N$i"))
    val edgeDf = edges((1 until 12).map(i => s"N$i" -> s"N${i + 1}"))
    val before = spark.sparkContext.getPersistentRDDs.size
    val (components, _, _) = Phase6Algorithms.connectedComponents(nodeDf, edgeDf, cfg)
    components.count()
    val afterComponents = spark.sparkContext.getPersistentRDDs.size
    assert(afterComponents <= before + 1)
    components.unpersist(blocking = true)
    val (communities, _, _) = Phase6Queries.labelPropagation(nodeDf, edgeDf, cfg)
    communities.count()
    val afterCommunities = spark.sparkContext.getPersistentRDDs.size
    assert(afterCommunities <= before + 1)
    communities.unpersist(blocking = true)
  }

  test("k-core peeling removes a star for k=2 without collecting graph state") {
    val nodeDf = nodes(Seq("A", "B", "C", "D"))
    val edgeDf = edges(Seq(("A", "B"), ("A", "C"), ("A", "D")))
    val (out, converged, _) = Phase6Algorithms.kCore(nodeDf, edgeDf, 2, Phase6Config(2020, 2024))
    assert(converged)
    assertEquals(out.count(), 0L)
  }

  test("exact coreness assigns all vertices including a tail") {
    val nodeDf = nodes(Seq("A", "B", "C", "D"))
    val edgeDf = edges(Seq(("A", "B"), ("B", "C"), ("C", "A"), ("C", "D")))
    val (out, converged, _) =
      Phase6Algorithms.exactCoreness(nodeDf, edgeDf, Phase6Config(2020, 2024))
    val values = out.collect().map(r => r.getString(0) -> r.getInt(1)).toMap
    assert(converged)
    assertEquals(values, Map("A" -> 2, "B" -> 2, "C" -> 2, "D" -> 1))
  }

  test(
    "canonical authorships deduplicate researcher-work pairs while retaining source observations separately"
  ) {
    val observations = spark.createDataFrame(
      Seq(Row("w1", "r1"), Row("w1", "r1"), Row("w1", "r2")).asJava,
      StructType(Seq(StructField("work_id", StringType), StructField("researcher_id", StringType)))
    )
    val canonical = Phase6Algorithms.canonicalAuthorships(observations)
    assertEquals(canonical.count(), 2L)
    assertEquals(canonical.columns.toSet, Set("work_id", "researcher_id"))
  }

  test("metrics retain an isolate and count distinct canonical works and coauthors") {
    val cfg = Phase6Config(2020, 2024, partitions = 2)
    val observations = spark.createDataFrame(
      Seq(
        Row("w1", "A"),
        Row("w1", "B"),
        Row("w1", "B"),
        Row("w2", "A"),
        Row("w2", "C"),
        Row("w3", "C"),
        Row("w3", "D"),
        Row("w4", "E")
      ).asJava,
      StructType(Seq(StructField("work_id", StringType), StructField("researcher_id", StringType)))
    )
    val authorships = Phase6Algorithms.canonicalAuthorships(observations)
    val workDf = works(Seq("w1" -> 2020, "w2" -> 2021, "w3" -> 2022, "w4" -> 2023))
    val edgeDf = Phase6Algorithms.buildEdges(authorships, workDf, cfg)
    val metrics = Phase6Algorithms.researcherMetrics(
      authorships,
      workDf,
      edgeDf,
      nodes(Seq("A", "B", "C", "D", "E")),
      cfg
    )
    val rows = metrics
      .select("researcher_id", "P_r", "C_r", "T_r", "W_r")
      .collect()
      .map(r => r.getString(0) -> r)
      .toMap
    assertEquals(rows("A").getAs[Long]("P_r"), 2L)
    assertEquals(rows("A").getAs[Long]("C_r"), 2L)
    assertEquals(rows("A").getAs[Long]("T_r"), 2L)
    assertEquals(rows("A").getAs[Double]("W_r"), 2.0)
    assertEquals(rows("E").getAs[Long]("P_r"), 1L)
    assertEquals(rows("E").getAs[Long]("C_r"), 0L)
    assertEquals(rows("E").getAs[Double]("W_r"), 0.0)
  }

  test("accepted work aliases use one earliest canonical year for pair evidence windows") {
    val aliases = works(Seq("work:native:a" -> 2020, "work:native:b" -> 2024))
      .withColumn("work_id", lit("work:canonical:1"))
    val canonicalYears = Phase6Algorithms.canonicalWorkYears(aliases)
    assertEquals(canonicalYears.first().getAs[Int]("canonical_work_year"), 2020)
    val rawPairs = spark.createDataFrame(
      Seq(Row("A", "B", "work:canonical:1", 2024)).asJava,
      StructType(
        Seq(
          StructField("researcher_a", StringType),
          StructField("researcher_b", StringType),
          StructField("work_id", StringType),
          StructField("year", IntegerType)
        )
      )
    )
    val alignedPairs = rawPairs
      .join(canonicalYears, Seq("work_id"))
      .withColumn("native_pair_year", col("year"))
      .withColumn("year", col("canonical_work_year"))
      .drop("canonical_work_year")
    val cfg = Phase6Config(2020, 2025, partitions = 2)
    val early = Phase6Algorithms.mappedPairEvidence(
      alignedPairs,
      cfg,
      Phase6Window("early", 2020, 2023)
    )
    val late = Phase6Algorithms.mappedPairEvidence(
      alignedPairs,
      cfg,
      Phase6Window("late", 2024, 2025)
    )
    assertEquals(early.count(), 1L)
    assertEquals(late.count(), 0L)
  }

  test("temporal metric deltas include participation and team bridges while retaining isolates") {
    val schema = StructType(
      Seq(
        StructField("researcher_id", StringType),
        StructField("P_r", DoubleType),
        StructField("C_r", DoubleType),
        StructField("T_r", DoubleType),
        StructField("A_r", DoubleType),
        StructField("M_r", DoubleType),
        StructField("W_r", DoubleType),
        StructField("participation_coefficient", DoubleType),
        StructField("cross_community_degree", LongType),
        StructField("distinct_neighbor_communities", LongType),
        StructField("maximum_team_size", LongType)
      )
    )
    val previous = spark.createDataFrame(
      Seq(Row("r1", 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 0.2, 2L, 3L, 4L)).asJava,
      schema
    )
    val current = spark.createDataFrame(
      Seq(Row("r1", 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 0.5, 5L, 4L, 6L)).asJava,
      schema
    )
    val deltas = Phase6Queries.temporalMetricDeltas(previous, current, "old", "new")
    val row = deltas.first()
    assert(row.getAs[Double]("delta_participation_coefficient") == 0.3)
    assert(row.getAs[Long]("delta_cross_community_degree") == 3L)
    assert(row.getAs[Long]("delta_distinct_neighbor_communities") == 1L)
    assert(row.getAs[Long]("delta_maximum_team_size") == 2L)
  }

  test("window metric frame keeps the researcher metric team-size column unambiguous") {
    val metrics = spark.createDataFrame(
      Seq(Row("r1", 2L, 1L, 1L, 1L, 4L, "old")).asJava,
      StructType(
        Seq(
          StructField("researcher_id", StringType),
          StructField("P_r", LongType),
          StructField("C_r", LongType),
          StructField("T_r", LongType),
          StructField("A_r", LongType),
          StructField("maximum_team_size", LongType),
          StructField("window_label", StringType)
        )
      )
    )
    val participation = spark.createDataFrame(
      Seq(Row("r1", 0.25, 2L, 2L, "old")).asJava,
      StructType(
        Seq(
          StructField("researcher_id", StringType),
          StructField("participation_coefficient", DoubleType),
          StructField("cross_community_degree", LongType),
          StructField("distinct_neighbor_communities", LongType),
          StructField("window_label", StringType)
        )
      )
    )
    val frame = Phase6Main.windowMetricFrame(metrics, participation, "old")
    assertEquals(frame.columns.count(_ == "maximum_team_size"), 1)
    assertEquals(frame.first().getAs[Long]("maximum_team_size"), 4L)
  }

  test("window metadata helper preserves temporal identity on graph rows") {
    val cfg = Phase6Config(2020, 2025, runId = "run-00000000-0000-4000-8000-000000000001")
    val window = Phase6Window("late", 2023, 2025)
    val input = spark.range(1).select(lit("r1").alias("researcher_id"))
    val row = Phase6Main.withWindowMetadata(input, window, cfg).first()
    assertEquals(row.getAs[String]("window_label"), "late")
    assertEquals(row.getAs[Int]("window_start"), 2023)
    assertEquals(row.getAs[Int]("window_end"), 2025)
    assertEquals(row.getAs[String]("run_id"), cfg.runId)
  }

  test("researcher lineage export retains fallback decisions and profile-only identities") {
    val mappingSchema = StructType(
      Seq(
        StructField("canonical_researcher_id", StringType),
        StructField("mention_id", StringType),
        StructField("status", StringType),
        StructField("decision_run_id", StringType),
        StructField("decision_policy_version", StringType),
        StructField("decision_provenance_ref", StringType)
      )
    )
    val mapping = spark.createDataFrame(
      Seq(
        Row(
          "researcher:accepted",
          "mention-accepted",
          "accepted",
          "run-decision",
          "policy-1",
          "decision-1"
        ),
        Row("researcher:fallback", "profile-only", "unlinked-fallback", null, null, null)
      ).asJava,
      mappingSchema
    )
    val labels = spark.createDataFrame(
      Seq(Row("mention-accepted", "Accepted"), Row("profile-only", "Profile")).asJava,
      StructType(Seq(StructField("mention_id", StringType), StructField("label", StringType)))
    )
    val observed = spark.createDataFrame(
      Seq(Row("mention-accepted")).asJava,
      StructType(Seq(StructField("observed_mention_id", StringType)))
    )
    val nodes = Phase6Main.researcherLineageNodes(mapping, labels, observed)
    assertEquals(nodes.select("researcher_id").distinct().count(), 2L)
    val accepted = nodes.where(col("native_identity") === lit("mention-accepted")).first()
    assertEquals(accepted.getAs[String]("status"), "accepted")
    assertEquals(accepted.getAs[String]("decision_policy_version"), "policy-1")
    assertEquals(accepted.getAs[String]("decision_provenance_ref"), "decision-1")
    assert(!accepted.getAs[Boolean]("is_profile_only"))
    val fallback = nodes.where(col("native_identity") === lit("profile-only")).first()
    assertEquals(fallback.getAs[String]("status"), "unlinked-fallback")
    assert(fallback.getAs[Boolean]("is_profile_only"))
    assert(fallback.isNullAt(fallback.fieldIndex("decision_provenance_ref")))
  }

  test("manifest runtime metadata uses registered Spark SQL defaults") {
    val runtime = Phase6IO.runtimeMetadata(spark)
    assert(!runtime("sparkVersion").str.isEmpty)
    assert(!runtime("sqlShufflePartitions").str.isEmpty)
    assert(
      runtime("sqlAdaptiveExecutionEnabled").str == "true" || runtime(
        "sqlAdaptiveExecutionEnabled"
      ).str == "false"
    )
    assert(
      runtime("sqlAdaptiveCoalescePartitionsEnabled").str == "true" || runtime(
        "sqlAdaptiveCoalescePartitionsEnabled"
      ).str == "false"
    )
    assert(!runtime("sqlShufflePartitions").str.equalsIgnoreCase("unknown"))
  }

  test("venue relation preserves native IDs and does not merge same-name venues") {
    val workVenues = spark.createDataFrame(
      Seq(
        Row(
          "work-1",
          "venue:venue-a:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
          "work-source-1"
        ),
        Row(
          "work-2",
          "venue:venue-b:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
          "work-source-2"
        ),
        Row(
          "work-3",
          "venue:venue-c:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
          "work-source-3"
        ),
        Row(
          "work-ambiguous",
          "venue:venue-d:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
          "source-a"
        ),
        Row(
          "work-ambiguous",
          "venue:venue-e:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
          "source-b"
        )
      ).asJava,
      StructType(
        Seq(
          StructField("work_id", StringType),
          StructField("venue_id", StringType),
          StructField("work_source_record_id", StringType)
        )
      )
    )
    val metadata = spark.createDataFrame(
      Seq(
        Row("work-1", "Same Venue", "metadata-1"),
        Row("work-2", "Same Venue", "metadata-2"),
        Row("metadata-only-work", "Metadata Only Venue", "metadata-only"),
        Row("work-ambiguous", "Venue A", "source-a"),
        Row("work-ambiguous", "Venue B", "source-b")
      ).asJava,
      StructType(
        Seq(
          StructField("work_id", StringType),
          StructField("name", StringType),
          StructField("metadata_source_record_id", StringType)
        )
      )
    )
    val venues = Phase6IO.nativeVenueRelation(workVenues, metadata)
    assertEquals(venues.count(), 4L)
    assertEquals(venues.select("venue_id").distinct().count(), 4L)
    assertEquals(venues.where(col("venue_id").contains("venue-c")).count(), 0L)
    assertEquals(
      venues.where(col("venue_id").contains("venue-d")).first().getAs[String]("name"),
      "Venue A"
    )
    assertEquals(
      venues.where(col("venue_id").contains("venue-e")).first().getAs[String]("name"),
      "Venue B"
    )
  }

  test("native venue reader accepts a graph export with no metadata relation") {
    val root = Files.createTempDirectory("phase6-native-venues")
    val workDir = Files.createDirectories(root.resolve("kind=work"))
    val workJson =
      """{"workId":"work:test:1","source":"Test","sourceRecordId":"test-1","title":"Fixture","normalizedTitle":"fixture","year":2024,"venueId":"venue:venue-test:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","doi":null,"arxivId":null,"authors":[],"abstractTextRef":null,"provenance":{"sourceType":"Test","sourceName":"test","sourceRecordId":"test-1","snapshotVersion":"fixture","sourceUri":"fixture","schemaVersion":1,"runId":"run-00000000-0000-4000-8000-000000000001","derivation":"test","policyVersion":"test","parentIds":[],"observedAt":"2026-01-01T00:00:00Z"},"schemaVersion":1,"externalIds":{},"topicIds":[],"institutionIds":[]}"""
    Files.writeString(workDir.resolve("part-00000.jsonl"), workJson)
    try {
      val works = Phase6IO.nativeWorks(spark, root.toString)
      assertEquals(works.count(), 1L)
      val venues = Phase6IO.nativeVenues(spark, root.toString)
      assertEquals(venues.count(), 0L)
      assertEquals(venues.schema.fieldNames.toSeq, Seq("venue_id", "name", "source_record_id"))
    } finally {
      def delete(path: Path): Unit = {
        if (Files.isDirectory(path)) {
          val stream = Files.list(path)
          try stream.iterator().asScala.foreach(delete)
          finally stream.close()
        }
        Files.deleteIfExists(path)
      }
      delete(root)
    }
  }

  test("bounded BFS reports found, disconnected, missing-target, and self-query states") {
    val cfg = Phase6Config(2020, 2024, maxPathHops = 4, maxFrontierRows = 10, partitions = 2)
    val evidence = spark.createDataFrame(
      Seq(Row("A", "B", "w1"), Row("B", "C", "w2")).asJava,
      StructType(
        Seq(
          StructField("researcher_a", StringType),
          StructField("researcher_b", StringType),
          StructField("work_id", StringType)
        )
      )
    )
    def status(source: String, target: String) = Phase6Queries
      .selectedPairBfsWithEvidence(nodes(Seq("A", "B", "C", "D")), evidence, source, target, cfg)
      .first()
      .getAs[String]("status")
    assertEquals(status("A", "C"), PathStatus.Found.toString)
    assertEquals(status("A", "D"), PathStatus.Disconnected.toString)
    assertEquals(status("A", "Z"), PathStatus.MissingTarget.toString)
    assertEquals(status("A", "A"), PathStatus.SelfQuery.toString)
  }

  test("semantic summaries retain window scope, lineage, and evidence pointers") {
    val runCfg = Phase6Config(2020, 2025, runId = "run-00000000-0000-4000-8000-000000000001")
    val metricSchema = StructType(
      Seq(
        StructField("researcher_id", StringType),
        StructField("P_r", LongType),
        StructField("C_r", LongType),
        StructField("T_r", LongType),
        StructField("W_r", LongType),
        StructField("window_label", StringType),
        StructField("window_start", IntegerType),
        StructField("window_end", IntegerType)
      )
    )
    val metrics = spark.createDataFrame(
      Seq(
        Row("r1", 2L, 1L, 1L, 1L, "old", 2020, 2022),
        Row("r2", 2L, 1L, 1L, 1L, "old", 2020, 2022),
        Row("r1", 3L, 2L, 1L, 2L, "new", 2023, 2025),
        Row("r2", 3L, 2L, 1L, 2L, "new", 2023, 2025),
        Row("r3", 3L, 1L, 1L, 1L, "new", 2023, 2025)
      ).asJava,
      metricSchema
    )
    val communitySchema = StructType(
      Seq(
        StructField("researcher_id", StringType),
        StructField("community_id", StringType),
        StructField("window_label", StringType),
        StructField("window_start", IntegerType),
        StructField("window_end", IntegerType)
      )
    )
    val communities = spark.createDataFrame(
      Seq(
        Row("r1", "c1", "old", 2020, 2022),
        Row("r2", "c1", "old", 2020, 2022),
        Row("r1", "c1", "new", 2023, 2025)
      ).asJava,
      communitySchema
    )
    val pathSchema = StructType(
      Seq(
        StructField("source_id", StringType),
        StructField("target_id", StringType),
        StructField("status", StringType),
        StructField("hops", IntegerType),
        StructField("path_work_ids", ArrayType(StringType)),
        StructField("window_label", StringType),
        StructField("window_start", IntegerType),
        StructField("window_end", IntegerType)
      )
    )
    val paths = spark.createDataFrame(
      Seq(
        Row("r1", "r2", "Found", 1, Seq("w1").asJava, "old", 2020, 2022),
        Row("r1", "r2", "Disconnected", 0, Seq.empty[String].asJava, "new", 2023, 2025)
      ).asJava,
      pathSchema
    )
    val workSchema = StructType(
      Seq(
        StructField("work_id", StringType),
        StructField("title", StringType),
        StructField("year", IntegerType),
        StructField("source_record_id", StringType)
      )
    )
    val works = spark.createDataFrame(
      Seq(Row("w1", "Untimed paper", null, "source-w1")).asJava,
      workSchema
    )
    val topicSchema = StructType(
      Seq(
        StructField("topic_id", StringType),
        StructField("label", StringType),
        StructField("source_record_id", StringType)
      )
    )
    val topics = spark.createDataFrame(Seq.empty[Row].asJava, topicSchema)

    val summaries = Phase6Main.semanticSummaries(works, topics, communities, paths, metrics, runCfg)
    val communityRows = summaries.where(col("summary_type") === lit("community")).collect()
    assertEquals(communityRows.length, 2)
    assertEquals(communityRows.map(_.getAs[Long]("evidence_count")).toSet, Set(1L, 2L))
    assertEquals(
      communityRows
        .map(row => row.getAs[String]("window_label") -> row.getAs[Long]("evidence_count"))
        .toMap,
      Map("old" -> 2L, "new" -> 1L)
    )

    val researcherRows = summaries.where(col("summary_type") === lit("researcher")).collect()
    assertEquals(researcherRows.count(_.getAs[String]("window_label") == "old"), 2)
    assertEquals(researcherRows.count(_.getAs[String]("window_label") == "new"), 3)

    val pathRows = summaries.where(col("summary_type") === lit("path")).collect()
    assertEquals(pathRows.map(_.getAs[String]("window_label")).toSet, Set("old", "new"))
    assertEquals(
      pathRows.map(_.getAs[String]("summary_text")).toSet,
      Set("Path status: Found; hops=1", "Path status: Disconnected; hops=0")
    )

    val paper = summaries.where(col("summary_type") === lit("paper")).first()
    assertEquals(paper.getAs[String]("summary_scope"), "source-lineage")
    assertEquals(paper.getAs[String]("window_label"), "all-observed-source")
    assert(paper.isNullAt(paper.fieldIndex("window_start")))
    assertEquals(paper.getAs[String]("evidence_relation"), "works")
    assertEquals(paper.getAs[String]("evidence_key"), "w1")
    assertEquals(paper.getAs[String]("source_record_id"), "source-w1")
  }
}
