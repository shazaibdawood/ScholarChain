package edu.uic.scholarchain.phase6

import edu.uic.scholarchain.spark.*
import edu.uic.scholarchain.core.*
import munit.FunSuite
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{DoubleType, IntegerType, LongType, StringType, StructField, StructType}
import upickle.default.write

import java.nio.file.Files
import scala.jdk.CollectionConverters.*
import scala.concurrent.duration.*

/** Hand-expected Spark boundary tests; expected values are not derived from the implementation. */
class Phase6AdversarialContractSuite extends FunSuite {
  private lazy val checkpointDir = Files.createTempDirectory("phase6-adversarial-checkpoint-").toString
  private lazy val spark: SparkSession = SparkSession.builder()
    .master("local[2]")
    .appName("phase6-adversarial-contract-tests")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def beforeAll(): Unit = {
    spark.sparkContext.setCheckpointDir(checkpointDir)
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()
  override val munitTimeout = 120.seconds

  private def stringSchema(names: String*): StructType = StructType(names.map(name => StructField(name, StringType, nullable = false)))
  private def twoStrings(rows: Seq[(String, String)], names: (String, String)): DataFrame =
    spark.createDataFrame(rows.map { case (a, b) => Row(a, b) }.asJava, stringSchema(names._1, names._2))
  private def oneString(rows: Seq[String], name: String): DataFrame =
    spark.createDataFrame(rows.map(Row(_)).asJava, stringSchema(name))
  private def stringInt(rows: Seq[(String, Int)], names: (String, String)): DataFrame =
    spark.createDataFrame(rows.map { case (a, b) => Row(a, b) }.asJava, StructType(Seq(StructField(names._1, StringType, false), StructField(names._2, IntegerType, false))))
  private def stringNullableInt(rows: Seq[(String, java.lang.Integer)], names: (String, String)): DataFrame =
    spark.createDataFrame(rows.map { case (a, b) => Row(a, b) }.asJava, StructType(Seq(StructField(names._1, StringType, false), StructField(names._2, IntegerType, true))))
  private val decisionRun = "run-00000000-0000-4000-8000-000000000001"
  private def outcome(value: String): MatchOutcome = value match {
    case "Accepted"  => MatchOutcome.Accepted
    case "Rejected"  => MatchOutcome.Rejected
    case "Unresolved" => MatchOutcome.Unresolved
    case "Conflict"  => MatchOutcome.Conflict
    case other       => fail(s"unsupported synthetic match outcome: $other")
  }

  /** Encode the actual core MatchDecision model; these fixtures must not invent a legacy JSON shape. */
  private def decision(source: String, target: String, value: String, record: String): String =
    write(
      MatchDecision(
        source,
        target,
        Map("test_score" -> 0.9),
        outcome(value),
        0.9,
        Vector("phase6-test"),
        "phase6-test-v1",
        decisionRun,
        Provenance(
          SourceType.ScholarChain,
          "phase6-test",
          record,
          "phase6-test-v1",
          Some("synthetic://phase6"),
          Schema.Current,
          decisionRun,
          "test",
          "phase6-test-v1",
          Vector.empty,
          "2026-10-20T00:00:00Z"
        )
      )
    )

  private def decisionEnvelope(accepted: Seq[String] = Seq.empty, rejected: Seq[String] = Seq.empty, unresolved: Seq[String] = Seq.empty, conflicts: Seq[String] = Seq.empty): String =
    ujson.Obj(
      "accepted" -> ujson.Arr.from(accepted.map(value => ujson.read(value))),
      "rejected" -> ujson.Arr.from(rejected.map(value => ujson.read(value))),
      "unresolved" -> ujson.Arr.from(unresolved.map(value => ujson.read(value))),
      "conflicts" -> ujson.Arr.from(conflicts.map(value => ujson.read(value))),
      "humanQueue" -> ujson.Arr(),
      "duplicateOccurrences" -> 0,
      "retainedCandidates" -> ujson.Arr(),
      "policyVersion" -> "phase6-test-v1",
      "runId" -> decisionRun,
      "originalCandidates" -> ujson.Arr(),
      "candidateAliases" -> ujson.Obj(),
      "auditTrace" -> ujson.Arr()
    ).render()

  /** Keep the fixture file alive while Spark evaluates its lazy plan. */
  private def withResolutionFixture(json: String)(use: DataFrame => Unit): Unit = {
    val path = Files.createTempFile("phase6-resolution-", ".json")
    Files.writeString(path, json)
    try use(Phase6IO.readResolutionOutput(spark, path.toString))
    finally Files.deleteIfExists(path)
  }

  private def fixture: (DataFrame, DataFrame, DataFrame, Phase6Config) = {
    import spark.implicits.*
    val authorships = Seq(
      ("w1", "A"), ("w1", "B"), ("w1", "B"), // duplicate observation must not inflate counts
      ("w2", "B"), ("w2", "C"),
      ("w3", "C"), ("w3", "D"),
      ("w4", "D"), ("w4", "E"),
      ("w5", "A"),                         // solo author
      ("w6", "A"), ("w6", "C"),
      ("w7", "A"), ("w7", "D"),
      ("w8", "A"), ("w8", "B")            // 2025 boundary
    )
    val works = Seq(
      ("w1", 2020), ("w2", 2021), ("w3", 2022), ("w4", 2023),
      ("w5", 2023), ("w6", 2024), ("w7", 2024), ("w8", 2025)
    )
    val population = Seq("A", "B", "C", "D", "E", "F")
    (twoStrings(authorships, ("work_id", "researcher_id")), stringInt(works, ("work_id", "year")), oneString(population, "researcher_id"), Phase6Config(2020, 2024, partitions = 2, maxPathHops = 1))
  }

  test("canonical authorships and edges remove duplicate observations and self-loops") {
    val (authorships, works, _, cfg) = fixture
    val canonical = Phase6Algorithms.canonicalAuthorships(authorships)
    assertEquals(canonical.count(), 15L, "canonical authorship deduplication")
    val edges = Phase6Algorithms.buildEdges(canonical, works, cfg)
    val actual = edges.select("researcher_a", "researcher_b", "joint_publication_count", "first_year", "last_year")
      .collect().map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getInt(3), r.getInt(4))).toSet
    val expected = Set(
      ("A", "B", 1L, 2020, 2020), ("A", "C", 1L, 2024, 2024), ("A", "D", 1L, 2024, 2024),
      ("B", "C", 1L, 2021, 2021), ("C", "D", 1L, 2022, 2022), ("D", "E", 1L, 2023, 2023)
    )
    assertEquals(actual, expected, "undirected pair aggregation")
    assert(actual.forall { case (a, b, _, _, _) => a < b }, "edge endpoints must be canonically ordered")
  }

  test("all researcher metrics include solo authors and isolates, with tied maxima evidence") {
    val (authorships, works, population, cfg) = fixture
    val canonical = Phase6Algorithms.canonicalAuthorships(authorships)
    val edges = Phase6Algorithms.buildEdges(canonical, works, cfg)
    val metrics = Phase6Algorithms.researcherMetrics(canonical, works, edges, population, cfg)
      .select("researcher_id", "publication_count", "distinct_coauthor_count", "total_coauthor_occurrences", "average_coauthors_per_paper", "maximum_coauthors_on_one_paper", "weighted_degree")
      .collect().map(r => r.getString(0) -> (r.getLong(1), r.getLong(2), r.getLong(3), r.getDouble(4), r.getLong(5), r.getDouble(6))).toMap
    assertEquals(metrics("A"), (4L, 3L, 3L, 0.75, 1L, 3.0), "A metrics")
    assertEquals(metrics("B"), (2L, 2L, 2L, 1.0, 1L, 2.0), "B metrics")
    assertEquals(metrics("E"), (1L, 1L, 1L, 1.0, 1L, 1.0), "E metrics")
    assertEquals(metrics("F"), (0L, 0L, 0L, 0.0, 0L, 0.0), "F isolate metrics")
    val maxima = Phase6Algorithms.maximumTeamEvidence(canonical, works, cfg)
      .select("researcher_id", "work_id").collect().map(r => (r.getString(0), r.getString(1))).toSet
    assert(maxima.contains(("A", "w1")) && maxima.contains(("A", "w6")) && maxima.contains(("A", "w7")), "A maximum-team ties")
  }

  test("components preserve singleton denominator and bounded paths distinguish outcomes") {
    val (_, _, population, cfg) = fixture
    import spark.implicits.*
    val edges = twoStrings(Seq(("A", "B"), ("B", "C"), ("C", "D"), ("D", "E")), ("researcher_a", "researcher_b"))
    val (components, converged, _) = Phase6Algorithms.connectedComponents(population, edges, cfg.copy(maxComponentIterations = 20))
    assert(converged, "components converge")
    assertEquals(components.filter("researcher_id = 'F'").select("component_id").head().getString(0), "F", "F singleton component")
    assertEquals(components.filter("component_id = 'A'").count(), 5L, "largest component size")
    assertEquals(Phase6Queries.selectedPairBfs(population, edges, "A", "E", cfg).select("status").head().getString(0), "SearchLimitExhausted", "bounded path exhaustion")
    assertEquals(Phase6Queries.selectedPairBfs(population, edges, "A", "F", cfg.copy(maxPathHops = 8)).select("status").head().getString(0), "Disconnected", "disconnected path")
    assertEquals(Phase6Queries.selectedPairBfs(population, edges, "A", "A", cfg).select("status").head().getString(0), "SelfQuery", "self path")
    assertEquals(Phase6Queries.selectedPairBfs(population, edges, "Z", "A", cfg).select("status").head().getString(0), "MissingSource", "missing source")
  }

  test("accepted transitive links share one fallback canonical identity while unlinked mentions remain") {
    import spark.implicits.*
    val observations = oneString(Seq("mention:m-a", "mention:m-b", "mention:m-c", "mention:m-d"), "mention_id")
    withResolutionFixture(decisionEnvelope(
      accepted = Seq(decision("mention:m-a", "researcher:semantic-scholar:r-a", "Accepted", "accepted-a"), decision("mention:m-b", "researcher:semantic-scholar:r-a", "Accepted", "accepted-b")),
      rejected = Seq(decision("mention:m-c", "researcher:semantic-scholar:r-c", "Rejected", "rejected-c")),
      unresolved = Seq(decision("mention:m-d", "researcher:semantic-scholar:r-d", "Unresolved", "unresolved-d"))
    )) { resolution =>
      val (mapped, mapping) = Phase6Queries.canonicalizeMentions(observations, resolution, Phase6Config(2020, 2024, maxComponentIterations = 10, checkpointDir = Some(checkpointDir)))
      assertEquals(mapped.count(), 4L, "all mentions retained")
      assertEquals(mapping.count(), 4L, "all mention mappings retained")
      val idRows = mapping.select("mention_id", "canonical_researcher_id").collect()
      val ids = idRows.map(r => r.getString(0) -> r.getString(1)).toMap
      assertEquals(ids("mention:m-a"), ids("mention:m-b"), "accepted aliases merge")
      assert(ids("mention:m-c") != ids("mention:m-a"), "rejected mention remains distinct")
      assert(ids("mention:m-d") != ids("mention:m-a"), "unresolved mention remains distinct")
      assert(ids.values.forall(Identifiers.validResearcherId), "canonical IDs satisfy core contract")
      val statuses = mapping.select("mention_id", "status").collect().map(r => r.getString(0) -> r.getString(1)).toMap
      assertEquals(statuses("mention:m-a"), "accepted", "accepted status A")
      assertEquals(statuses("mention:m-b"), "accepted", "accepted status B")
      assertEquals(statuses("mention:m-c"), "rejected", "rejected status C")
      assertEquals(statuses("mention:m-d"), "unresolved", "unresolved status D")
      assert(mapped.select("researcher_status").collect().map(_.getString(0)).toSet == Set("accepted", "rejected", "unresolved"), "all statuses preserved")
    }
  }

  test("accepted work links merge transitively without collapsing unrelated works") {
    import spark.implicits.*
    val works = oneString(Seq("work:synthetic:w1", "work:synthetic:w2", "work:synthetic:w3", "work:synthetic:w4"), "work_id")
    withResolutionFixture(decisionEnvelope(
      accepted = Seq(decision("work:synthetic:w1", "work:synthetic:w2", "Accepted", "accepted-w1"), decision("work:synthetic:w2", "work:synthetic:w3", "Accepted", "accepted-w2"))
    )) { resolution =>
      val cfg = Phase6Config(2020, 2024, maxComponentIterations = 10)
      val mapping = Phase6Queries.canonicalizeWorks(works, resolution, cfg)
        .select("native_work_id", "canonical_work_id").collect().map(r => r.getString(0) -> r.getString(1)).toMap
      assertEquals(mapping("work:synthetic:w1"), mapping("work:synthetic:w2"), "accepted work aliases merge")
      assertEquals(mapping("work:synthetic:w2"), mapping("work:synthetic:w3"), "accepted work aliases merge transitively")
      assert(mapping("work:synthetic:w4") != mapping("work:synthetic:w1"), "unrelated work remains distinct")
    }
  }

  test("profile-only accepted identities join the observed population without losing observation provenance") {
    import spark.implicits.*
    val observations = twoStrings(Seq(("mention:observed", "work:synthetic:w1")), ("mention_id", "native_work_id"))
      .withColumn("work_id", col("native_work_id"))
      .withColumn("author_position", lit(0))
      .withColumn("year", lit(2024))
      .withColumn("provenance_ref", lit("source-observation-1"))
      .withColumn("source_record_id", lit("source-row-1"))
    val additional = oneString(Seq("mention:profile-only", "mention:profile-isolate"), "mention_id")
    withResolutionFixture(decisionEnvelope(
      accepted = Seq(decision("mention:profile-only", "mention:observed", "Accepted", "decision-profile"))
    )) { resolution =>
      val (enriched, mapping) = Phase6Queries.canonicalizeMentions(observations, resolution, Phase6Config(2020, 2025, maxComponentIterations = 10, checkpointDir = Some(checkpointDir)), Some(additional))
      val mapped = mapping.select("mention_id", "canonical_researcher_id").collect().map(r => r.getString(0) -> r.getString(1)).toMap
      assertEquals(mapped.size, 3, "observed and both profile-only identities enter population")
      assert(Identifiers.validResearcherId(mapped("mention:observed")), "observed canonical ID")
      assert(Identifiers.validResearcherId(mapped("mention:profile-only")), "accepted profile canonical ID")
      assert(Identifiers.validResearcherId(mapped("mention:profile-isolate")), "fallback profile canonical ID")
      assertEquals(mapped("mention:profile-only"), mapped("mention:observed"), "accepted profile merge")
      assert(mapped("mention:profile-isolate") != mapped("mention:observed"), "unlinked profile remains distinct")
      assertEquals(enriched.count(), 1L, "authorship observations remain unchanged")
      val separated = Phase6Algorithms.observationRelation(enriched).head()
      assertEquals(separated.getAs[String]("native_work_id"), "work:synthetic:w1", "native work lineage")
      assertEquals(separated.getAs[String]("provenance_ref"), "source-observation-1", "source observation provenance")
      assertEquals(separated.getAs[String]("decision_provenance_ref"), "decision-profile", "decision provenance remains separate")
    }
  }

  test("participation coefficient follows hand-calculated bridge invariant") {
    import spark.implicits.*
    val edges = twoStrings(Seq(("A", "B"), ("A", "C"), ("B", "C"), ("A", "D")), ("researcher_a", "researcher_b"))
    val communities = twoStrings(Seq(("A", "one"), ("B", "one"), ("C", "one"), ("D", "two")), ("researcher_id", "community_id"))
    val row = Phase6Algorithms.participation(edges, communities).filter("researcher_id = 'A'").select("participation_coefficient").head().getDouble(0)
    assertEqualsDouble(row, 4.0 / 9.0, 1e-9, "hand-calculated participation coefficient")
  }

  test("k-core retains the triangle and removes the leaf at k=2") {
    import spark.implicits.*
    val nodes = oneString(Seq("A", "B", "C", "D"), "researcher_id")
    val edges = twoStrings(Seq(("A", "B"), ("B", "C"), ("C", "A"), ("C", "D")), ("researcher_a", "researcher_b"))
    val (core, converged, _) = Phase6Algorithms.kCore(nodes, edges, 2, Phase6Config(2020, 2024, maxKCoreIterations = 10))
    assert(converged, "k-core converges")
    assertEquals(core.select("researcher_id").collect().map(_.getString(0)).toSet, Set("A", "B", "C"), "triangle survives k=2")
  }

  test("inclusive temporal boundary excludes missing years and includes both endpoints") {
    import spark.implicits.*
    val authorships = twoStrings(Seq(("old", "A"), ("boundary", "A"), ("new", "A"), ("missing", "A")), ("work_id", "researcher_id"))
    val works = stringNullableInt(Seq(("old", 2019), ("boundary", 2020), ("new", 2024), ("missing", null)), ("work_id", "year"))
    val edges = Phase6Algorithms.buildEdges(authorships, works, Phase6Config(2020, 2024, partitions = 2))
    assertEquals(edges.count(), 0L, "solo records do not create edges")
    val metrics = Phase6Algorithms.researcherMetrics(authorships, works, edges, oneString(Seq("A"), "researcher_id"), Phase6Config(2020, 2024, partitions = 2))
    assertEquals(metrics.select("publication_count").head().getLong(0), 2L, "inclusive temporal work count")
  }

  test("Parquet round trip and manifest retain relation counts and provenance") {
    import spark.implicits.*
    val root = Files.createTempDirectory("phase6-contract-").toString
    val df = spark.createDataFrame(Seq(Row("A", 2L), Row("B", 1L)).asJava, StructType(Seq(StructField("researcher_id", StringType, false), StructField("degree", LongType, false))))
    val cfg = Phase6Config(2020, 2024, runId = "run-00000000-0000-4000-8000-000000000001", sourceSnapshot = "synthetic-phase6-v1", policyVersion = "phase6-test-v1")
    Phase6IO.writePartitioned(df, root, "metrics", Seq.empty)
    val roundTrip = spark.read.parquet(s"$root/metrics")
    assertEquals(roundTrip.count(), 2L, "Parquet row count")
    val manifest = Phase6IO.writeManifest(spark, root, cfg, Map("metrics" -> roundTrip))
    val manifestJson = ujson.read(Files.readString(java.nio.file.Paths.get(manifest))).obj
    val relation = manifestJson("relations").arr
      .map(_.obj)
      .find(_("relation").str == "metrics")
      .getOrElse(fail("manifest relation metrics"))
    def canonicalLong(value: ujson.Value): Long = value match {
      case ujson.Str(raw) if raw.matches("0|[1-9][0-9]*") =>
        raw.toLongOption.getOrElse(fail(s"manifest Long is out of range: $raw"))
      case ujson.Num(number) if number.isWhole && number >= 0 => number.toLong
      case other => fail(s"manifest count must be a nonnegative canonical Long, got ${other.render()}")
    }
    assertEquals(relation("relation").str, "metrics", "manifest relation")
    assertEquals(canonicalLong(relation("count")), 2L, "manifest count")
    assertEquals(relation("location").str, s"$root/metrics", "manifest relation location")
    assertEquals(relation("schema"), ujson.read(roundTrip.schema.json), "manifest schema")
    val provenance = relation("provenance").obj
    assertEquals(provenance("runId").str, cfg.runId, "manifest run provenance")
    assertEquals(provenance("sourceSnapshot").str, cfg.sourceSnapshot, "manifest source provenance")
    assertEquals(provenance("policyVersion").str, cfg.policyVersion, "manifest policy provenance")
  }
}
