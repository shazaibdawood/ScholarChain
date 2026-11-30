package edu.uic.scholarchain.phase11

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.hadoop.*
import edu.uic.scholarchain.spark.*
import munit.FunSuite
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.{StringType, StructField, StructType}

import java.nio.file.Files
import java.security.MessageDigest
import scala.jdk.CollectionConverters.*
import upickle.default.write

/** Cross-module boundary cases for bounded candidate retention and empty graph queries. */
final class Phase11CoverageBoundarySuite extends FunSuite {
  private val cap = 16
  private val count = 4096
  private val runId = "run-00000000-0000-4000-8000-000000000211"
  private val provenance = Provenance(
    SourceType.ScholarChain,
    "phase11-fixture",
    "candidate-record",
    "fixture-v1",
    None,
    Schema.Current,
    runId,
    "bounded-candidate-test",
    "fixture-policy-v1",
    Vector.empty,
    "2026-11-17T12:00:00Z"
  )

  private def candidate(index: Int, titleSuffix: String = ""): String = {
    val sourceId = f"W$index%05d"
    val work = WorkRecord(
      "work:openalex:" + sourceId,
      SourceType.OpenAlex,
      sourceId,
      s"Synthetic work $sourceId$titleSuffix",
      s"synthetic work $sourceId$titleSuffix",
      Some(2020),
      None,
      None,
      None,
      Vector.empty,
      None,
      provenance
    )
    JsonLine.encode(BlockEntity(Some(work), Vector.empty, None, "openalex", provenance))
  }

  test(
    "candidate reducer consumes a large one-pass stream and deterministically retains the smallest IDs"
  ) {
    val inputs = (count - 1 to 0 by -1).map(candidate(_)).toVector
    val lateDuplicate = candidate(0)
    val lateConflict = candidate(0, " conflict")
    var traversals = 0
    var consumed = 0
    val onePass = new IterableOnce[String] {
      override def iterator: Iterator[String] = {
        traversals += 1
        require(traversals == 1, "candidate reducer traversed input more than once")
        (inputs.iterator ++ Iterator(lateDuplicate, lateConflict)).map { value =>
          consumed += 1
          value
        }
      }
    }
    val retained = CandidateReducerLogic.retain(onePass, cap, variantBound = 4)
    val expectedIds = (0 until cap)
      .map(index => "work:openalex:" + f"W$index%05d")
      .toVector

    assertEquals(traversals, 1)
    assertEquals(consumed, count + 2)
    assertEquals(retained.map(_.entity.work.get.workId), expectedIds)
    assertEquals(retained.size, cap)
    val lateEvidence = retained.head
    assertEquals(lateEvidence.observationCount, 3L)
    assertEquals(lateEvidence.duplicateCount, 1L)
    assertEquals(lateEvidence.conflictFingerprints.size, 1)
    assert(lateEvidence.evidence.exists(_.contains("duplicate-count:")))
    assert(lateEvidence.evidence.exists(_.startsWith("conflict:")))

    val permuted = CandidateReducerLogic.retain(inputs.reverse, cap, variantBound = 4)
    assertEquals(permuted.map(_.entity.work.get.workId), expectedIds)
  }

  test(
    "empty schema-correct graph converges empty and bounded BFS returns declared missing statuses"
  ) {
    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("phase11-empty-graph-boundary")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try {
      val nodes = spark.createDataFrame(
        Seq.empty[Row].asJava,
        StructType(Seq(StructField("researcher_id", StringType, nullable = false)))
      )
      val edges = spark.createDataFrame(
        Seq.empty[Row].asJava,
        StructType(
          Seq(
            StructField("researcher_a", StringType, nullable = false),
            StructField("researcher_b", StringType, nullable = false)
          )
        )
      )
      val cfg = Phase6Config(2020, 2024, partitions = 2, runId = runId)
      val (components, converged, iterations) =
        Phase6Algorithms.connectedComponents(nodes, edges, cfg)
      assertEquals(
        components.select("researcher_id", "component_id").collect().toVector,
        Vector.empty
      )
      assert(converged)
      assertEquals(iterations, 1)

      def status(source: String, target: String): Row =
        Phase6Queries.selectedPairBfs(nodes, edges, source, target, cfg).first()
      val missingSource = status("researcher:missing-source", "researcher:missing-target")
      assertEquals(missingSource.getAs[String]("status"), PathStatus.MissingSource.toString)
      assertEquals(missingSource.getAs[Int]("hops"), 0)
      assertEquals(missingSource.getAs[Seq[String]]("path_researchers"), Seq.empty[String])
      assertEquals(missingSource.getAs[Long]("frontier_rows"), 0L)

    } finally spark.stop()
  }

  test("resolution decisions preserve uncertainty through canonicalization and coauthor edges") {
    val decisionRun = "run-00000000-0000-4000-8000-000000000212"
    val decisionProvenance = (record: String) =>
      Provenance(
        SourceType.ScholarChain,
        "phase11-resolution-fixture",
        record,
        "fixture-v1",
        None,
        Schema.Current,
        decisionRun,
        "decision-fixture",
        "phase11-policy-v1",
        Vector.empty,
        "2026-11-17T12:00:00Z"
      )
    val decision = (source: String, target: String, outcome: MatchOutcome, record: String) =>
      MatchDecision(
        source,
        target,
        Map("fixture_score" -> 0.9),
        outcome,
        0.9,
        Vector("phase11-boundary"),
        "phase11-policy-v1",
        decisionRun,
        decisionProvenance(record)
      )
    val unresolvedTarget = "researcher:semantic-scholar:r-unresolved"
    val conflictTarget = "researcher:semantic-scholar:r-conflict"
    assert(
      Identifiers.validMatchReference(unresolvedTarget),
      s"unresolved target fixture must be a valid match reference: $unresolvedTarget"
    )
    assert(
      Identifiers.validMatchReference(conflictTarget),
      s"conflict target fixture must be a valid match reference: $conflictTarget"
    )
    val envelope = ujson
      .Obj(
        "accepted" -> ujson.Arr.from(
          Seq(
            decision("mention:alias-a", "mention:alias-b", MatchOutcome.Accepted, "accepted-link")
          )
            .map(value => ujson.read(write(value)))
        ),
        "rejected" -> ujson.Arr(),
        "unresolved" -> ujson.Arr.from(
          Seq(
            decision(
              "mention:uncertain",
              unresolvedTarget,
              MatchOutcome.Unresolved,
              "unresolved-link"
            )
          )
            .map(value => ujson.read(write(value)))
        ),
        "conflicts" -> ujson.Arr.from(
          Seq(
            decision(
              "mention:contested",
              conflictTarget,
              MatchOutcome.Conflict,
              "conflict-link"
            )
          )
            .map(value => ujson.read(write(value)))
        ),
        "duplicateOccurrences" -> 0
      )
      .render()
    val resolutionPath = Files.createTempFile("phase11-resolution-boundary-", ".json")
    val sourceBytes = envelope.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    Files.write(resolutionPath, sourceBytes)
    def expectedCanonicalId(component: String): String =
      "researcher:scholarchain:phase6:" +
        MessageDigest
          .getInstance("SHA-256")
          .digest(component.getBytes(java.nio.charset.StandardCharsets.UTF_8))
          .map(byte => f"${byte & 0xff}%02x")
          .mkString

    val spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("phase11-resolution-graph-boundary")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    val cfg = Phase6Config(2020, 2021, partitions = 2, runId = runId)
    try {
      val observationRows = for {
        (work, year) <- Seq(("work:phase11:w2020", 2020), ("work:phase11:w2021", 2021))
        (mention, position) <- Seq(
          "mention:alias-a" -> 1,
          "mention:alias-b" -> 2,
          "mention:uncertain" -> 3,
          "mention:contested" -> 4
        )
      } yield Row(
        mention,
        work,
        work,
        position,
        year,
        s"observation-$work-$position",
        s"source-$work-$position"
      )
      val observationSchema = StructType(
        Seq(
          StructField("mention_id", StringType, nullable = false),
          StructField("work_id", StringType, nullable = false),
          StructField("native_work_id", StringType, nullable = false),
          StructField("author_position", org.apache.spark.sql.types.IntegerType, nullable = false),
          StructField("year", org.apache.spark.sql.types.IntegerType, nullable = false),
          StructField("provenance_ref", StringType, nullable = false),
          StructField("source_record_id", StringType, nullable = false)
        )
      )
      val observations = spark.createDataFrame(observationRows.asJava, observationSchema)
      val originalObservations = observations.collect().toVector
      val resolution = Phase6IO.readResolutionOutput(spark, resolutionPath.toString)
      val (mapped, mapping) = Phase6Queries.canonicalizeMentions(observations, resolution, cfg)

      val expectedAliasId = expectedCanonicalId("mention:alias-a")
      val mappingRows = mapping
        .select(
          "mention_id",
          "canonical_researcher_id",
          "status",
          "decision_run_id",
          "decision_policy_version",
          "decision_provenance_ref"
        )
        .collect()
        .map(row => row.getString(0) -> row)
        .toMap
      assertEquals(
        mappingRows.keySet,
        Set("mention:alias-a", "mention:alias-b", "mention:uncertain", "mention:contested")
      )
      assertEquals(mappingRows("mention:alias-a").getString(1), expectedAliasId)
      assertEquals(mappingRows("mention:alias-b").getString(1), expectedAliasId)
      assertEquals(
        mappingRows("mention:uncertain").getAs[String]("canonical_researcher_id"),
        expectedCanonicalId("mention:uncertain")
      )
      assertEquals(
        mappingRows("mention:contested").getAs[String]("canonical_researcher_id"),
        expectedCanonicalId("mention:contested")
      )
      assertEquals(mappingRows.values.map(_.getString(1)).toSet.size, 3)
      assertEquals(
        mappingRows.map { case (id, row) => id -> row.getString(2) }.toMap,
        Map(
          "mention:alias-a" -> "accepted",
          "mention:alias-b" -> "accepted",
          "mention:uncertain" -> "unresolved",
          "mention:contested" -> "conflict"
        )
      )
      assert(mappingRows.values.forall(_.getString(3) == decisionRun))
      assert(mappingRows.values.forall(_.getString(4) == "phase11-policy-v1"))
      assertEquals(mappingRows("mention:alias-a").getString(5), "accepted-link")
      assertEquals(mappingRows("mention:alias-b").getString(5), "accepted-link")
      assertEquals(mappingRows("mention:uncertain").getString(5), "unresolved-link")
      assertEquals(mappingRows("mention:contested").getString(5), "conflict-link")

      val mappedRows = mapped
        .select(
          "mention_id",
          "native_researcher_id",
          "researcher_status",
          "researcher_id",
          "work_id",
          "native_work_id",
          "year",
          "author_position",
          "provenance_ref",
          "source_record_id",
          "decision_run_id",
          "decision_policy_version",
          "decision_provenance_ref"
        )
        .collect()
        .toVector
      assertEquals(mappedRows.size, 8)
      assert(mappedRows.forall(row => row.getString(0) == row.getString(1)))
      assert(mappedRows.forall(row => row.getString(5) == row.getString(4)))
      val mappedObservationFields = mappedRows.map { row =>
        (
          row.getString(0),
          row.getString(4),
          row.getString(5),
          row.getInt(7),
          row.getInt(6),
          row.getString(8),
          row.getString(9)
        )
      }.toSet
      val originalObservationFields = originalObservations.map { row =>
        (
          row.getString(0),
          row.getString(1),
          row.getString(2),
          row.getInt(3),
          row.getInt(4),
          row.getString(5),
          row.getString(6)
        )
      }.toSet
      assertEquals(mappedObservationFields.size, 8)
      assertEquals(mappedObservationFields, originalObservationFields)
      assert(mappedRows.forall(row => row.getString(10) == decisionRun))
      assert(mappedRows.forall(row => row.getString(11) == "phase11-policy-v1"))
      assert(mappedRows.forall { row =>
        row.getString(12) == (row.getString(0) match {
          case "mention:alias-a" | "mention:alias-b" => "accepted-link"
          case "mention:uncertain"                   => "unresolved-link"
          case "mention:contested"                   => "conflict-link"
        })
      })
      assertEquals(
        mappedRows.map(row => row.getString(0) -> row.getString(2)).toMap,
        mappingRows.map { case (id, row) => id -> row.getString(2) }
      )
      assertEquals(observations.collect().toSet, originalObservations.toSet)

      val works = spark.createDataFrame(
        Seq(Row("work:phase11:w2020", 2020), Row("work:phase11:w2021", 2021)).asJava,
        StructType(
          Seq(
            StructField("work_id", StringType, nullable = false),
            StructField("year", org.apache.spark.sql.types.IntegerType, nullable = false)
          )
        )
      )
      val canonicalAuthorships = Phase6Algorithms.canonicalAuthorships(mapped)
      val canonicalAuthorshipRows = canonicalAuthorships
        .select("work_id", "researcher_id")
        .collect()
        .map(row => row.getString(0) -> row.getString(1))
        .toVector
      val expectedCanonicalAuthorships = Set(
        ("work:phase11:w2020", expectedAliasId),
        ("work:phase11:w2020", expectedCanonicalId("mention:uncertain")),
        ("work:phase11:w2020", expectedCanonicalId("mention:contested")),
        ("work:phase11:w2021", expectedAliasId),
        ("work:phase11:w2021", expectedCanonicalId("mention:uncertain")),
        ("work:phase11:w2021", expectedCanonicalId("mention:contested"))
      )
      assertEquals(canonicalAuthorshipRows.size, 6)
      assertEquals(canonicalAuthorshipRows.toSet, expectedCanonicalAuthorships)
      val actualEdges = Phase6Algorithms
        .buildEdges(canonicalAuthorships, works, cfg)
        .select(
          "researcher_a",
          "researcher_b",
          "joint_publication_count",
          "first_year",
          "last_year"
        )
        .collect()
        .toVector
        .map(row =>
          (row.getString(0), row.getString(1), row.getLong(2), row.getInt(3), row.getInt(4))
        )
      val uncertainId = expectedCanonicalId("mention:uncertain")
      val contestedId = expectedCanonicalId("mention:contested")
      val expectedEdges = Set(
        (expectedAliasId, uncertainId, 2L, 2020, 2021),
        (expectedAliasId, contestedId, 2L, 2020, 2021),
        (uncertainId, contestedId, 2L, 2020, 2021)
      ).map { case (a, b, count, first, last) =>
        (if (a < b) a else b, if (a < b) b else a, count, first, last)
      }
      assertEquals(actualEdges.size, 3)
      assertEquals(actualEdges.toSet, expectedEdges)
      assert(actualEdges.forall { case (a, b, _, _, _) => a < b })
      assertEquals(Files.readAllBytes(resolutionPath).toVector, sourceBytes.toVector)
    } finally {
      spark.stop()
      Files.deleteIfExists(resolutionPath)
    }
  }
}
