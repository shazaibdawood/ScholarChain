package edu.uic.scholarchain.phase11

import munit.FunSuite
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types.*

import scala.jdk.CollectionConverters.*

/** Independent synthetic fixtures for the private Source25 export checker helpers. */
class Phase11TemporalOracleSuite extends FunSuite {
  private lazy val spark = SparkSession
    .builder()
    .master("local[2]")
    .appName("phase11-temporal-oracle")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
  override def afterAll(): Unit = if (spark != null) spark.stop()

  private def frame(schema: StructType, rows: Seq[Row]): DataFrame =
    spark.createDataFrame(rows.asJava, schema)
  private def invoke(name: String, params: Seq[Class[?]], args: Seq[AnyRef]): Long = {
    val method = Class.forName("Source25CommunityOutputCheck").getDeclaredMethod(name, params*)
    method.setAccessible(true)
    method.invoke(null, args*).asInstanceOf[java.lang.Long].longValue
  }
  private val ds = classOf[org.apache.spark.sql.Dataset[?]]
  private val str = classOf[String]
  private def communitySchema = StructType(
    Seq(
      StructField("researcher_id", StringType),
      StructField("community_id", StringType),
      StructField("window_label", StringType)
    )
  )
  private def overlapSchema = StructType(
    Seq(
      StructField("previous_community_id", StringType),
      StructField("current_community_id", StringType),
      StructField("intersection_count", LongType),
      StructField("previous_size", LongType),
      StructField("current_size", LongType),
      StructField("union_size", LongType),
      StructField("membership_jaccard", DoubleType),
      StructField("previous_window", StringType),
      StructField("current_window", StringType)
    )
  )

  private def communities: DataFrame = frame(
    communitySchema,
    Seq(
      Row("r1", "A", "w1"),
      Row("r2", "A", "w1"),
      Row("r3", "B", "w1"),
      Row("r1", "X", "w2"),
      Row("r3", "Y", "w2"),
      Row("r4", "Y", "w2"),
      Row("r2", "ignored", "w3")
    )
  )
  private def overlapActual: DataFrame = frame(
    overlapSchema,
    Seq(
      Row("A", "X", 1L, 2L, 1L, 2L, 0.5d, "w1", "w2"),
      Row("B", "Y", 1L, 1L, 2L, 2L, 0.5d, "w1", "w2"),
      Row("A", "X", 99L, 99L, 99L, 99L, 0.0d, "w2", "w3")
    )
  )
  private def overlapCount(c: DataFrame, a: DataFrame): Long =
    invoke("temporalOverlapMismatches", Seq(ds, ds, str, str), Seq(c, a, "w1", "w2"))

  test("temporal overlap accepts hand-calculated exact rows and scopes windows") {
    assertEquals(overlapCount(communities, overlapActual), 0L)
    assertEquals(
      overlapCount(frame(communitySchema, Seq.empty), frame(overlapSchema, Seq.empty)),
      0L
    )
  }

  test("temporal overlap rejects extra and duplicated observations, including empty expectation") {
    val exact = overlapActual
    val extra =
      frame(overlapSchema, Seq(Row("unexpected", "row", 1L, 1L, 1L, 1L, 1.0d, "w1", "w2")))
    assert(
      overlapCount(communities, exact.unionByName(extra)) > 0L,
      "an unreferenced pair in the requested transition must be reported"
    )
    assert(
      overlapCount(
        communities,
        exact.unionByName(
          exact.filter(org.apache.spark.sql.functions.col("previous_community_id") === "A")
        )
      ) > 0L,
      "a duplicate correct pair must be reported"
    )
    assert(
      overlapCount(frame(communitySchema, Seq.empty), extra) > 0L,
      "observations for an empty expected transition must be reported"
    )
  }

  private val metricSchema = StructType(
    Seq(
      StructField("researcher_id", StringType),
      StructField("participation_coefficient", DoubleType),
      StructField("cross_community_degree", LongType),
      StructField("window_label", StringType)
    )
  )
  private val deltaSchema = StructType(
    Seq(
      StructField("researcher_id", StringType),
      StructField("delta_participation_coefficient", DoubleType),
      StructField("delta_cross_community_degree", LongType),
      StructField("previous_window", StringType),
      StructField("current_window", StringType)
    )
  )
  private def metricExpected: DataFrame = frame(
    metricSchema,
    Seq(
      Row("r1", 0.2d, 1L, "w1"),
      Row("r1", 0.7d, 3L, "w2"),
      Row("r2", 0.3d, 2L, "w1"),
      Row("r2", 0.1d, 1L, "w2"),
      Row("r1", 0.9d, 8L, "w3")
    )
  )
  private def exactDeltas: DataFrame = frame(
    deltaSchema,
    Seq(
      Row("r1", 0.5d, 2L, "w1", "w2"),
      Row("r2", -0.2d, -1L, "w1", "w2"),
      Row("r1", 0.2d, 5L, "w2", "w3")
    )
  )
  private def metricCount(e: DataFrame, a: DataFrame): Long =
    invoke("temporalMetricMismatches", Seq(ds, ds, str, str), Seq(e, a, "w1", "w2"))

  test("temporal metric deltas accept hand-calculated values within epsilon") {
    assertEquals(metricCount(metricExpected, exactDeltas), 0L)
    assertEquals(metricCount(frame(metricSchema, Seq.empty), frame(deltaSchema, Seq.empty)), 0L)
  }

  test(
    "temporal metric deltas reject extra and duplicated observations, including empty expectation"
  ) {
    val extra = frame(deltaSchema, Seq(Row("unexpected", 0.0d, 0L, "w1", "w2")))
    assert(
      metricCount(metricExpected, exactDeltas.unionByName(extra)) > 0L,
      "an unreferenced researcher delta in the requested transition must be reported"
    )
    assert(
      metricCount(
        metricExpected,
        exactDeltas.unionByName(
          exactDeltas.filter(org.apache.spark.sql.functions.col("researcher_id") === "r1")
        )
      ) > 0L,
      "a duplicate correct delta must be reported"
    )
    assert(
      metricCount(frame(metricSchema, Seq.empty), extra) > 0L,
      "observations for an empty expected transition must be reported"
    )
  }

  test("per-window participation and summary checks reject surplus output rows") {
    val expectedSchema = StructType(
      Seq(
        StructField("researcher_id", StringType),
        StructField("degree", LongType),
        StructField("participation_coefficient", DoubleType),
        StructField("distinct_neighbor_communities", LongType),
        StructField("cross_community_degree", LongType)
      )
    )
    val actualSchema = expectedSchema.add("window_label", StringType)
    val expected = frame(expectedSchema, Seq(Row("r1", 2L, 0.5d, 2L, 1L)))
    val participation = frame(actualSchema, Seq(Row("r1", 2L, 0.5d, 2L, 1L, "w1")))
    def participationCount(e: DataFrame, a: DataFrame): Long =
      invoke("participationMismatches", Seq(ds, ds, str), Seq(e, a, "w1"))
    assertEquals(participationCount(expected, participation), 0L)
    val emptyExpected = frame(expectedSchema, Seq.empty)
    val emptyActual = frame(actualSchema, Seq.empty)
    assertEquals(participationCount(emptyExpected, emptyActual), 0L)
    val extraParticipation = frame(actualSchema, Seq(Row("r2", 0L, 0.0d, 0L, 0L, "w1")))
    assert(
      participationCount(expected, participation.unionByName(extraParticipation)) > 0L,
      "an unexpected participant must be reported"
    )
    assert(
      participationCount(expected, participation.unionByName(participation)) > 0L,
      "duplicate participant rows must be reported"
    )
    assert(
      participationCount(emptyExpected, extraParticipation) > 0L,
      "participants with no expected records must be reported"
    )

    val summaryCommunitySchema = communitySchema
    val summariesSchema = StructType(
      Seq(
        StructField("entity_id", StringType),
        StructField("evidence_count", LongType),
        StructField("evidence_relation", StringType),
        StructField("summary_scope", StringType),
        StructField("evidence_key", StringType),
        StructField("summary_type", StringType),
        StructField("window_label", StringType)
      )
    )
    val summaryCommunities = frame(summaryCommunitySchema, Seq(Row("r1", "A", "w1")))
    val summary = Row("A|w1", 1L, "communities", "window", "A|w1", "community", "w1")
    val summaries = frame(summariesSchema, Seq(summary))
    def summaryCount(c: DataFrame, a: DataFrame): Long =
      invoke("summaryMismatches", Seq(ds, ds, str), Seq(c, a, "w1"))
    assertEquals(summaryCount(summaryCommunities, summaries), 0L)
    val extraSummary = frame(
      summariesSchema,
      Seq(Row("unexpected|w1", 1L, "communities", "window", "unexpected|w1", "community", "w1"))
    )
    assert(
      summaryCount(summaryCommunities, summaries.unionByName(extraSummary)) > 0L,
      "an unexpected community summary must be reported"
    )
    assert(
      summaryCount(summaryCommunities, summaries.unionByName(summaries)) > 0L,
      "duplicate community summaries must be reported"
    )
    assert(
      summaryCount(frame(summaryCommunitySchema, Seq.empty), extraSummary) > 0L,
      "summaries with no expected communities must be reported"
    )
  }
}
