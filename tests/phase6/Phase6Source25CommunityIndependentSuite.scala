package edu.uic.scholarchain.spark

import edu.uic.scholarchain.spark.*
import munit.FunSuite
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types.{
  ArrayType,
  IntegerType,
  LongType,
  StringType,
  StructField,
  StructType
}
import org.apache.spark.sql.functions.{col, concat, lit}

import java.nio.file.Files
import scala.jdk.CollectionConverters.*
import scala.concurrent.duration.*

/** Independent Source25 community regressions. Expected assertions use small hand-checkable graphs
  * and partition equivalence, never the implementation's label values.
  */
class Phase6Source25CommunityIndependentSuite extends FunSuite {
  private lazy val checkpointDir = Files.createTempDirectory("phase6-source25-community-").toString
  private lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("phase6-source25-community-independent")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def beforeAll(): Unit = {
    spark.sparkContext.setCheckpointDir(checkpointDir)
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = spark.stop()
  override val munitTimeout = 120.seconds

  private val edgeSchema = StructType(
    Seq(
      StructField("researcher_a", StringType, nullable = false),
      StructField("researcher_b", StringType, nullable = false)
    )
  )
  private val edgeWindowSchema = StructType(
    Seq(
      StructField("researcher_a", StringType, nullable = false),
      StructField("researcher_b", StringType, nullable = false),
      StructField("window_label", StringType, nullable = false),
      StructField("run_id", StringType, nullable = false)
    )
  )
  private val nodeSchema = StructType(
    Seq(StructField("researcher_id", StringType, nullable = false))
  )

  private def nodes(ids: Seq[String]): DataFrame =
    spark.createDataFrame(ids.map(Row(_)).asJava, nodeSchema)

  private def edges(pairs: Seq[(String, String)]): DataFrame =
    spark.createDataFrame(pairs.map { case (a, b) => Row(a, b) }.asJava, edgeSchema)

  private def windowEdges(pairs: Seq[(String, String)], window: String = "primary"): DataFrame =
    spark.createDataFrame(
      pairs.map { case (a, b) =>
        Row(a, b, window, "run-00000000-0000-4000-8000-000000000001")
      }.asJava,
      edgeWindowSchema
    )

  private def config(maxIterations: Int = 20): Phase6Config =
    Phase6Config(2020, 2025, maxCommunityIterations = maxIterations, partitions = 2)

  private def canonicalPartition(labels: DataFrame): Set[Set[String]] =
    labels
      .select("researcher_id", "community_id")
      .collect()
      .groupBy(_.getString(1))
      .values
      .map(_.map(_.getString(0)).toSet)
      .toSet

  private def assertValidMetadata(labels: DataFrame, expectedValid: Boolean = true): Unit = {
    assert(labels.columns.toSet.contains("converged"), "labels must expose convergence metadata")
    assert(
      labels.columns.toSet.contains("validity_status"),
      "labels must expose validity_status metadata"
    )
    assert(
      labels.columns.toSet.contains("schedule_passes"),
      "labels must expose schedule_passes metadata"
    )
    val metadata = labels.select("converged", "validity_status", "schedule_passes").collect()
    assert(metadata.nonEmpty, "labels metadata must not be empty")
    assert(
      metadata.forall(_.getBoolean(0) == expectedValid),
      s"unexpected converged metadata: $expectedValid"
    )
    if (expectedValid)
      assert(metadata.forall(_.getString(1) == "valid"), "converged labels need valid status")
    else
      assert(
        metadata.forall(_.getString(1) == "exhausted-invalid"),
        "bounded invalid labels need exhausted-invalid status"
      )
    assert(
      metadata.forall(row => row.get(2).asInstanceOf[Number].longValue() >= 0L),
      "schedule_passes must be a non-negative count"
    )
  }

  private def assertPartitionCoherent(labels: DataFrame, population: Set[String]): Unit = {
    val rows = labels.select("researcher_id", "community_id", "community_size").collect()
    assertEquals(
      rows.map(_.getString(0)).toSet,
      population,
      "every researcher appears exactly once"
    )
    assertEquals(rows.length, population.size, "no duplicate researcher memberships")
    val actualSizes = rows.groupBy(_.getString(1)).view.mapValues(_.length).toMap
    assert(
      rows.forall(row => row.getLong(2) == actualSizes(row.getString(1))),
      "community_size matches membership"
    )
  }

  private def withWindow(df: DataFrame, label: String): DataFrame =
    df.withColumn("window_label", lit(label))
      .withColumn("window_start", lit(2020))
      .withColumn("window_end", lit(2025))

  private def metricFrame(participation: DataFrame, label: String): DataFrame =
    participation
      .withColumn("P_r", lit(1L))
      .withColumn("C_r", col("degree").cast(LongType))
      .withColumn("T_r", col("degree").cast(LongType))
      .withColumn("A_r", lit(1.0))
      .withColumn("M_r", lit(1L))
      .withColumn("W_r", col("degree").cast("double"))
      .withColumn("window_label", lit(label))
      .withColumn("window_start", lit(2020))
      .withColumn("window_end", lit(2025))

  private def emptyPaths: DataFrame = {
    val schema = StructType(
      Seq(
        StructField("source_id", StringType, false),
        StructField("target_id", StringType, false),
        StructField("status", StringType, false),
        StructField("hops", IntegerType, false),
        StructField("path_work_ids", ArrayType(StringType, containsNull = false), false),
        StructField("window_label", StringType, false),
        StructField("window_start", IntegerType, false),
        StructField("window_end", IntegerType, false)
      )
    )
    spark.createDataFrame(java.util.Collections.emptyList[Row](), schema)
  }

  test("two-node graph converges to one coherent community") {
    val population = Set("A", "B")
    val (labels, converged, iterations) =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(Seq("A" -> "B")), config())
    assert(converged, "two-node graph must converge")
    assert(iterations <= 20)
    assertValidMetadata(labels)
    assertPartitionCoherent(labels, population)
    assertEquals(canonicalPartition(labels), Set(population), "connected pair community")
  }

  test("even C4 converges without synchronous label oscillation") {
    val population = Set("A", "B", "C", "D")
    val cycle = Seq("A" -> "B", "B" -> "C", "C" -> "D", "D" -> "A")
    val (labels, converged, iterations) =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(cycle), config())
    assert(converged, "C4 must not oscillate to the iteration bound")
    assert(iterations <= 20)
    assertValidMetadata(labels)
    assertPartitionCoherent(labels, population)
  }

  test("complete bipartite K2,3 is deterministic and valid") {
    val population = Set("A", "B", "X", "Y", "Z")
    val graph = for {
      left <- Seq("A", "B")
      right <- Seq("X", "Y", "Z")
    } yield left -> right
    val first = Phase6Queries.labelPropagation(nodes(population.toSeq), edges(graph), config())
    val second =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(graph).repartition(3), config())
    assert(first._2 && second._2, "K2,3 must converge")
    assertValidMetadata(first._1)
    assertValidMetadata(second._1)
    assertEquals(
      canonicalPartition(first._1),
      canonicalPartition(second._1),
      "partition is independent of execution partitioning"
    )
    assertPartitionCoherent(first._1, population)
  }

  test("ties retain a stable partition without relying on opaque label values") {
    val population = Set("A", "B", "C", "D")
    val tieGraph = Seq("A" -> "B", "A" -> "C", "B" -> "D", "C" -> "D")
    val runs = (1 to 3).map(_ =>
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(tieGraph), config())._1
    )
    runs.foreach { labels =>
      assertValidMetadata(labels)
      assertPartitionCoherent(labels, population)
    }
    assert(
      runs.forall(labels => canonicalPartition(labels) == canonicalPartition(runs.head)),
      "ties must be deterministic"
    )
  }

  test("isolates and disconnected components remain represented") {
    val population = Set("A", "B", "C", "D", "E", "F")
    val disconnected = Seq("A" -> "B", "B" -> "C", "D" -> "E")
    val (labels, converged, _) =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(disconnected), config())
    assert(converged)
    assertValidMetadata(labels)
    assertPartitionCoherent(labels, population)
    val isolate = labels.filter("researcher_id = 'F'").head()
    assertEquals(isolate.getAs[Long]("community_size"), 1L, "isolate community size")
  }

  test("two dense triangles with one weak bridge yield exact bridge metrics") {
    val population = Set("A", "B", "C", "D", "E", "F")
    val graph =
      Seq("A" -> "B", "B" -> "C", "C" -> "A", "D" -> "E", "E" -> "F", "F" -> "D", "C" -> "D")
    val (labels, converged, _) =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(graph), config())
    assert(converged)
    assertValidMetadata(labels)
    assertPartitionCoherent(labels, population)
    assertEquals(
      canonicalPartition(labels),
      Set(Set("A", "B", "C"), Set("D", "E", "F")),
      "dense communities"
    )

    val communityEdges = Phase6Queries
      .communityEdges(windowEdges(graph), labels)
      .select("researcher_a", "researcher_b")
      .collect()
      .map(row => Set(row.getString(0), row.getString(1)))
      .toSet
    assertEquals(communityEdges, Set(Set("C", "D")), "only weak bridge crosses communities")

    val participation = Phase6Algorithms
      .participation(edges(graph), labels)
      .collect()
      .map(row => row.getString(0) -> (row.getLong(1), row.getDouble(2), row.getLong(4)))
      .toMap
    assertEquals(participation("C")._1, 3L, "C degree")
    assertEqualsDouble(participation("C")._2, 4.0 / 9.0, 1e-9, "C participation")
    assertEquals(participation("C")._3, 1L, "C cross-community degree")
    assertEqualsDouble(participation("D")._2, 4.0 / 9.0, 1e-9, "D participation")
  }

  test("exhausted community bound is invalid and cannot be treated as analytical output") {
    val population = Set("A", "B", "C", "D", "E")
    val path = Seq("A" -> "B", "B" -> "C", "C" -> "D", "D" -> "E")
    val (labels, converged, iterations) = Phase6Queries.labelPropagation(
      nodes(population.toSeq),
      edges(path),
      config(maxIterations = 1)
    )
    assert(!converged, "one iteration cannot propagate the path to a fixed point")
    assertEquals(iterations, 1)
    assertValidMetadata(labels, expectedValid = false)
    assertPartitionCoherent(labels, population)
  }

  test("Phase6Main quarantines the entire community-derived closure on any invalid window") {
    intercept[IllegalStateException] {
      Phase6Main.requireConvergedCommunityClosure(
        Seq(("early", true, 2), ("late", false, 1))
      )
    }
    Phase6Main.requireConvergedCommunityClosure(Seq(("early", true, 2), ("late", true, 3)))
  }

  test("actual LPA partitions feed community summaries with member evidence counts") {
    val population = Set("A", "B", "C", "D", "E", "F")
    val graph =
      Seq("A" -> "B", "B" -> "C", "C" -> "A", "D" -> "E", "E" -> "F", "F" -> "D", "C" -> "D")
    val (partition, converged, _) =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(graph), config())
    assert(converged)
    val communities = withWindow(partition, "early")
    val works = spark.createDataFrame(
      Seq(Row("w1", "Bridge work", 2020, "source-w1")).asJava,
      StructType(
        Seq(
          StructField("work_id", StringType, false),
          StructField("title", StringType, false),
          StructField("year", IntegerType, false),
          StructField("source_record_id", StringType, false)
        )
      )
    )
    val topics = spark.createDataFrame(
      Seq(Row("t1", "Graph", "source-t1")).asJava,
      StructType(
        Seq(
          StructField("topic_id", StringType, false),
          StructField("label", StringType, false),
          StructField("source_record_id", StringType, false)
        )
      )
    )
    val metrics = metricFrame(Phase6Algorithms.participation(edges(graph), partition), "early")
    val summaries = Phase6Main
      .semanticSummaries(works, topics, communities, emptyPaths, metrics, config())
      .filter(col("summary_type") === "community")
      .collect()
    val expectedSizes = partition
      .groupBy("community_id")
      .count()
      .collect()
      .map(row => row.getString(0) -> row.getLong(1))
      .toMap
    assertEquals(
      summaries.length,
      expectedSizes.size,
      "one community summary per actual LPA community"
    )
    summaries.foreach { row =>
      val communityId = row.getString(0).stripSuffix("|early")
      assertEquals(row.getString(4), "communities", "community summary evidence relation")
      assertEquals(row.getString(7), "window", "community summary scope")
      assertEquals(row.getLong(3), expectedSizes(communityId), "community summary evidence count")
    }
  }

  test(
    "actual two-window partitions compare by membership and expose bridge metric changes despite renamed labels"
  ) {
    val population = Set("A", "B", "C", "D", "E", "F")
    val earlyGraph = Seq("A" -> "B", "B" -> "C", "C" -> "A", "D" -> "E", "E" -> "F", "F" -> "D")
    val lateGraph = earlyGraph :+ ("C" -> "D")
    val (earlyRaw, earlyConverged, _) =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(earlyGraph), config())
    val (lateRaw, lateConverged, _) =
      Phase6Queries.labelPropagation(nodes(population.toSeq), edges(lateGraph), config())
    assert(earlyConverged && lateConverged)
    val early = withWindow(earlyRaw, "early")
    val late = withWindow(
      lateRaw.withColumn("community_id", concat(lit("renamed-"), col("community_id"))),
      "late"
    )
    val overlap = Phase6Queries.temporalCommunityOverlap(early, late, "early", "late").collect()
    assert(overlap.nonEmpty, "temporal overlap must be emitted from actual partitions")
    assert(overlap.forall(_.getLong(2) > 0L), "overlap uses member intersections")
    assert(
      overlap.forall(!_.getAs[String]("previous_community_id").startsWith("renamed-")),
      "previous labels remain distinct from renamed current labels"
    )
    assert(
      overlap.forall(_.getAs[String]("current_community_id").startsWith("renamed-")),
      "current labels are intentionally renamed"
    )

    val earlyParticipation = Phase6Algorithms.participation(edges(earlyGraph), earlyRaw)
    val lateParticipation = Phase6Algorithms.participation(edges(lateGraph), lateRaw)
    val deltas = Phase6Queries
      .temporalMetricDeltas(
        metricFrame(earlyParticipation, "early"),
        metricFrame(lateParticipation, "late"),
        "early",
        "late"
      )
      .filter(col("researcher_id").isin("C", "D"))
      .collect()
    assertEquals(deltas.length, 2, "bridge endpoints have temporal metric deltas")
    assert(
      deltas.forall(_.getLong(deltas.head.schema.fieldIndex("delta_cross_community_degree")) == 1L),
      "bridge endpoints gain cross-community degree"
    )
  }
}
