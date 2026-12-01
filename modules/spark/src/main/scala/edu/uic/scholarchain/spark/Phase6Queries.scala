package edu.uic.scholarchain.spark

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{
  ArrayType,
  LongType,
  StringType,
  StructField,
  StructType,
  IntegerType
}
import org.apache.spark.sql.functions.{
  array,
  col,
  coalesce,
  concat,
  count,
  countDistinct,
  explode,
  lit,
  max,
  min,
  row_number,
  sha2,
  size,
  when
}
import org.apache.spark.sql.expressions.Window
import scala.jdk.CollectionConverters.*

enum PathStatus {
  case MissingSource, MissingTarget, SelfQuery, Found, Disconnected, SearchLimitExhausted
}

object Phase6Queries {
  private val decisionArrays = Seq("accepted", "rejected", "unresolved", "conflicts")

  def decisionRelation(resolution: DataFrame): DataFrame = {
    val pieces = decisionArrays.map { name =>
      resolution
        .select(explode(col(name)).alias("decision"))
        .select(
          col("decision.sourceId").alias("source_id"),
          col("decision.targetId").alias("target_id"),
          col("decision.features").alias("features"),
          col("decision.decision").alias("decision"),
          col("decision.confidence").alias("confidence"),
          col("decision.reasonCodes").alias("reason_codes"),
          lit(name.stripSuffix("s")).alias("status"),
          col("decision.runId").alias("decision_run_id"),
          col("decision.policyVersion").alias("policy_version"),
          col("decision.provenance.sourceRecordId").alias("provenance_ref"),
          col("decision.provenance.sourceType").alias("source_type"),
          col("decision.schemaVersion").alias("schema_version")
        )
    }
    pieces
      .reduce(_.unionByName(_))
      .withColumn(
        "entity_type",
        when(
          col("source_id").startsWith("work:") || col("target_id").startsWith("work:"),
          lit("Work")
        ).otherwise(lit("Researcher"))
      )
  }

  def acceptedMappings(resolution: DataFrame): DataFrame =
    decisionRelation(resolution).filter(col("status") === "accepted")

  /** Map every mention. Accepted decisions only connect components; every non-accepted mention
    * retains its native ID.
    */
  def canonicalizeMentions(
      observations: DataFrame,
      resolution: DataFrame,
      cfg: Phase6Config,
      additionalMentions: Option[DataFrame] = None
  ): (DataFrame, DataFrame) = {
    val observedMentions = observations
      .select(col("mention_id").alias("researcher_id"))
      .filter(col("researcher_id").isNotNull)
    val mentions = additionalMentions
      .map(
        _.select(col("mention_id").alias("researcher_id")).filter(col("researcher_id").isNotNull)
      )
      .map(observedMentions.unionByName(_))
      .getOrElse(observedMentions)
      .dropDuplicates()
    val accepted = acceptedMappings(resolution)
      .filter(col("entity_type") === "Researcher")
      .filter(
        (col("source_id")
          .startsWith("mention:") || col("source_id").startsWith("researcher:")) && (col(
          "target_id"
        ).startsWith("mention:") || col("target_id").startsWith("researcher:"))
      )
      .select(col("source_id").alias("researcher_a"), col("target_id").alias("researcher_b"))
      .dropDuplicates()
    val componentNodes = mentions
      .union(accepted.select(col("researcher_a").alias("researcher_id")))
      .union(accepted.select(col("researcher_b").alias("researcher_id")))
      .dropDuplicates()
    val (components, converged, iterations) =
      Phase6Algorithms.connectedComponents(componentNodes, accepted, cfg)
    val mapping = components
      .join(mentions, Seq("researcher_id"), "inner")
      .select(col("researcher_id").alias("mention_id"), col("component_id"))
      .withColumn(
        "canonical_researcher_id",
        concat(lit("researcher:scholarchain:phase6:"), sha2(col("component_id"), 256))
      )
      .withColumn("linkage_converged", lit(converged))
      .withColumn("linkage_iterations", lit(iterations))
      .join(
        decisionStatusByEntity(decisionRelation(resolution), "Researcher")
          .withColumnRenamed("entity_id", "mention_id")
          .withColumnRenamed("policy_version", "decision_policy_version")
          .withColumnRenamed("provenance_ref", "decision_provenance_ref"),
        Seq("mention_id"),
        "left"
      )
      .withColumn("status", coalesce(col("status"), lit("unlinked-fallback")))
    val enriched = observations
      .join(
        mapping.select(
          "mention_id",
          "canonical_researcher_id",
          "status",
          "decision_run_id",
          "decision_policy_version",
          "decision_provenance_ref"
        ),
        Seq("mention_id"),
        "left"
      )
      .withColumn("native_researcher_id", col("mention_id"))
      .withColumnRenamed("canonical_researcher_id", "researcher_id")
      .withColumnRenamed("status", "researcher_status")
    (enriched, mapping)
  }

  /** Work identity links are separate from researcher links and never merge through shared
    * authorship.
    */
  def canonicalizeWorks(works: DataFrame, resolution: DataFrame, cfg: Phase6Config): DataFrame = {
    val nodes = works
      .filter(col("work_id").isNotNull)
      .select(col("work_id").alias("researcher_id"))
      .dropDuplicates()
    val links = acceptedMappings(resolution)
      .filter(col("entity_type") === "Work")
      .select(col("source_id").alias("researcher_a"), col("target_id").alias("researcher_b"))
    val workNodes = nodes
      .union(links.select(col("researcher_a").alias("researcher_id")))
      .union(links.select(col("researcher_b").alias("researcher_id")))
      .dropDuplicates()
    val (components, converged, iterations) =
      Phase6Algorithms.connectedComponents(workNodes, links, cfg)
    components
      .join(nodes, Seq("researcher_id"), "inner")
      .select(col("researcher_id").alias("native_work_id"), col("component_id"))
      .withColumn(
        "canonical_work_id",
        concat(lit("work:scholarchain:phase6:"), sha2(col("component_id"), 256))
      )
      .withColumn("work_linkage_converged", lit(converged))
      .withColumn("work_linkage_iterations", lit(iterations))
  }

  private def decisionStatusByEntity(decisions: DataFrame, entityType: String): DataFrame = {
    val rank = when(col("status") === "accepted", 1)
      .when(col("status") === "conflict", 2)
      .when(col("status") === "unresolved", 3)
      .otherwise(4)
    val endpoints = decisions
      .filter(col("entity_type") === entityType)
      .select(
        col("source_id").alias("entity_id"),
        col("status"),
        col("decision_run_id"),
        col("policy_version"),
        col("provenance_ref")
      )
      .unionByName(
        decisions
          .filter(col("entity_type") === entityType)
          .select(
            col("target_id").alias("entity_id"),
            col("status"),
            col("decision_run_id"),
            col("policy_version"),
            col("provenance_ref")
          )
      )
    val w = Window
      .partitionBy("entity_id")
      .orderBy(rank.asc, col("decision_run_id").asc, col("provenance_ref").asc)
    endpoints.withColumn("rn", row_number().over(w)).filter(col("rn") === 1).drop("rn")
  }

  private def checkpointIteration(df: DataFrame, cfg: Phase6Config): DataFrame =
    if (cfg.checkpointDir.nonEmpty) df.checkpoint(eager = true)
    else df.localCheckpoint(eager = true)

  /** Select a maximal independent set from the current strictly improving vertices. */
  private def maximalEligibleIndependentSet(
      eligible: DataFrame,
      undirected: DataFrame,
      cfg: Phase6Config
  ): (DataFrame, Boolean, Long) = {
    var remaining = checkpointIteration(eligible.select("researcher_id").dropDuplicates(), cfg)
    var selected = eligible.select("researcher_id").limit(0)
    val passBound = remaining.count()
    var passes = 0L
    var complete = false
    while (!complete && passes < passBound) {
      val neighborMinimum = undirected
        .join(remaining.select(col("researcher_id").alias("a")), Seq("a"), "inner")
        .join(remaining.select(col("researcher_id").alias("b")), Seq("b"), "inner")
        .groupBy("a")
        .agg(min("b").alias("minimum_remaining_neighbor"))
      val localMinima = remaining
        .join(
          neighborMinimum,
          remaining("researcher_id") === neighborMinimum("a"),
          "left"
        )
        .filter(
          col("minimum_remaining_neighbor").isNull ||
            col("researcher_id") < col("minimum_remaining_neighbor")
        )
        .select("researcher_id")
        .dropDuplicates()
      val selectedCount = localMinima.limit(1).count()
      if (selectedCount == 0L) {
        remaining.unpersist(blocking = false)
        return (selected, false, passes)
      }
      val forbidden = localMinima
        .select(col("researcher_id").alias("a"))
        .union(
          undirected
            .join(localMinima.select(col("researcher_id").alias("a")), Seq("a"), "inner")
            .select(col("b").alias("a"))
        )
        .select(col("a").alias("researcher_id"))
        .dropDuplicates()
      val nextRemaining = checkpointIteration(
        remaining.join(forbidden, Seq("researcher_id"), "left_anti"),
        cfg
      )
      val nextSelected = checkpointIteration(selected.union(localMinima).dropDuplicates(), cfg)
      selected.unpersist(blocking = false)
      selected = nextSelected
      remaining.unpersist(blocking = false)
      remaining = nextRemaining
      complete = remaining.limit(1).count() == 0L
      passes += 1L
    }
    remaining.unpersist(blocking = false)
    (selected, complete, passes)
  }

  /** Deterministic asynchronous label propagation. A round updates a maximal independent set of the
    * strictly improving vertices, so updates cannot affect one another's votes while every possible
    * improving state remains represented in the schedule. A vertex changes only when the winning
    * label has strictly more votes than its current label; tied maxima retain the current label.
    * Therefore each accepted update strictly increases the finite sum of per-vertex neighbor
    * agreement, while all other vertices remain fixed. Exhaustion before a zero-update round is
    * reported as invalid and must not be exported by the Phase 6 runner.
    */
  def labelPropagation(
      nodes: DataFrame,
      edges: DataFrame,
      cfg: Phase6Config,
      seed: Long = 0L
  ): (DataFrame, Boolean, Int) = {
    var labels = nodes
      .select("researcher_id")
      .dropDuplicates()
      .withColumn("community_id", col("researcher_id"))
      .transform(df => checkpointIteration(df, cfg))
    val undirected = edges
      .select(col("researcher_a").alias("a"), col("researcher_b").alias("b"))
      .union(edges.select(col("researcher_b").alias("a"), col("researcher_a").alias("b")))
      .filter(col("a") =!= col("b"))
      .dropDuplicates("a", "b")
      // MIS repeatedly joins this relation to changing checkpointed vertex sets. Truncate its
      // logical lineage once as well; otherwise Catalyst's join-size estimation can recursively
      // expand the same upstream graph plan at every bounded MIS pass.
      .transform(df => checkpointIteration(df, cfg))
    var i = 0; var converged = false
    var valid = true
    var totalSchedulePasses = 0L
    while (i < cfg.maxCommunityIterations && !converged && valid) {
      val votes = undirected
        .join(labels, undirected("b") === labels("researcher_id"))
        .select(undirected("a").alias("researcher_id"), col("community_id"))
        .groupBy("researcher_id", "community_id")
        .agg(count(lit(1)).alias("votes"))
      val currentVotes = votes
        .join(
          labels.select(
            col("researcher_id").alias("current_researcher_id"),
            col("community_id").alias("current_community_id")
          ),
          col("researcher_id") === col("current_researcher_id") && col("community_id") === col(
            "current_community_id"
          ),
          "inner"
        )
        .groupBy("researcher_id")
        .agg(max("votes").alias("current_votes"))
      val rank =
        Window.partitionBy("researcher_id").orderBy(col("votes").desc, col("community_id").asc)
      val winners = votes
        .withColumn("rank", row_number().over(rank))
        .filter(col("rank") === 1)
        .join(currentVotes, Seq("researcher_id"), "left")
        .filter(col("votes") > coalesce(col("current_votes"), lit(0L)))
        .select("researcher_id", "community_id")
      val eligible = winners.select("researcher_id").dropDuplicates()
      if (eligible.limit(1).count() == 0) {
        converged = true
      } else {
        val (scheduled, scheduleComplete, _) =
          maximalEligibleIndependentSet(eligible, undirected, cfg)
        try {
          if (!scheduleComplete || scheduled.limit(1).count() == 0L) {
            valid = false
          } else {
            val proposed = winners
              .join(scheduled, Seq("researcher_id"), "inner")
              .select("researcher_id", "community_id")
            val next = labels
              .alias("old")
              .join(proposed.alias("p"), Seq("researcher_id"), "left")
              .select(
                col("researcher_id"),
                coalesce(col("p.community_id"), col("old.community_id")).alias("community_id")
              )
              .transform(df => checkpointIteration(df, cfg))
            totalSchedulePasses += 1L
            labels.unpersist(blocking = false)
            labels = next
            i += 1
          }
        } finally {
          scheduled.unpersist(blocking = false)
        }
      }
    }
    val sizes = labels.groupBy("community_id").agg(count(lit(1)).alias("community_size"))
    (
      labels
        .join(sizes, Seq("community_id"))
        .withColumn("seed", lit(seed))
        .withColumn("iterations", lit(i))
        .withColumn("converged", lit(converged && valid))
        .withColumn(
          "validity_status",
          lit(
            if (!valid) "schedule-invalid"
            else if (converged) "valid"
            else "exhausted-invalid"
          )
        )
        .withColumn("schedule_passes", lit(totalSchedulePasses)),
      converged && valid,
      i
    )
  }

  def communityEdges(edges: DataFrame, communities: DataFrame): DataFrame = {
    val a =
      communities.select(col("researcher_id").alias("a"), col("community_id").alias("community_a"))
    val b =
      communities.select(col("researcher_id").alias("b"), col("community_id").alias("community_b"))
    edges
      .select("researcher_a", "researcher_b", "window_label", "run_id")
      .withColumnRenamed("researcher_a", "a")
      .withColumnRenamed("researcher_b", "b")
      .join(a, Seq("a"), "left")
      .join(b, Seq("b"), "left")
      .filter(col("community_a") =!= col("community_b"))
      .select(
        col("a").alias("researcher_a"),
        col("b").alias("researcher_b"),
        col("community_a"),
        col("community_b"),
        col("window_label"),
        col("run_id")
      )
  }

  /** Community labels are compared by member overlap, not by label equality. */
  def temporalCommunityOverlap(
      previous: DataFrame,
      current: DataFrame,
      previousLabel: String,
      currentLabel: String
  ): DataFrame = {
    val p =
      previous.select(col("researcher_id"), col("community_id").alias("previous_community_id"))
    val c = current.select(col("researcher_id"), col("community_id").alias("current_community_id"))
    val intersection = p
      .join(c, Seq("researcher_id"))
      .groupBy("previous_community_id", "current_community_id")
      .agg(countDistinct("researcher_id").alias("intersection_count"))
    val ps =
      p.groupBy("previous_community_id").agg(countDistinct("researcher_id").alias("previous_size"))
    val cs =
      c.groupBy("current_community_id").agg(countDistinct("researcher_id").alias("current_size"))
    intersection
      .join(ps, Seq("previous_community_id"))
      .join(cs, Seq("current_community_id"))
      .withColumn(
        "union_size",
        col("previous_size") + col("current_size") - col("intersection_count")
      )
      .withColumn("membership_jaccard", col("intersection_count") / col("union_size"))
      .withColumn("previous_window", lit(previousLabel))
      .withColumn("current_window", lit(currentLabel))
  }

  /** Numeric deltas are joined by stable researcher identity; community/component comparability is
    * emitted separately by member overlap.
    */
  def temporalMetricDeltas(
      previous: DataFrame,
      current: DataFrame,
      previousLabel: String,
      currentLabel: String
  ): DataFrame = {
    val optionalMetricColumns = Seq(
      "participation_coefficient",
      "cross_community_degree",
      "distinct_neighbor_communities",
      "maximum_team_size"
    ).filter(name => previous.columns.contains(name) && current.columns.contains(name))
    val p = previous.select(
      (Seq(
        col("researcher_id"),
        col("P_r").alias("previous_P_r"),
        col("C_r").alias("previous_C_r"),
        col("T_r").alias("previous_T_r"),
        col("A_r").alias("previous_A_r"),
        col("M_r").alias("previous_M_r"),
        col("W_r").alias("previous_W_r")
      ) ++ optionalMetricColumns.map(name => col(name).alias(s"previous_$name")))*
    )
    val c = current.select(
      (Seq(
        col("researcher_id"),
        col("P_r").alias("current_P_r"),
        col("C_r").alias("current_C_r"),
        col("T_r").alias("current_T_r"),
        col("A_r").alias("current_A_r"),
        col("M_r").alias("current_M_r"),
        col("W_r").alias("current_W_r")
      ) ++ optionalMetricColumns.map(name => col(name).alias(s"current_$name")))*
    )
    val joined = p
      .join(c, Seq("researcher_id"), "outer")
      .na
      .fill(
        0.0,
        Seq(
          "previous_P_r",
          "previous_C_r",
          "previous_T_r",
          "previous_A_r",
          "previous_M_r",
          "previous_W_r",
          "current_P_r",
          "current_C_r",
          "current_T_r",
          "current_A_r",
          "current_M_r",
          "current_W_r"
        )
      )
    val filled = joined.na
      .fill(
        0.0,
        optionalMetricColumns
          .filter(_ == "participation_coefficient")
          .flatMap(name => Seq(s"previous_$name", s"current_$name"))
      )
      .na
      .fill(
        0L,
        optionalMetricColumns
          .filter(_ != "participation_coefficient")
          .flatMap(name => Seq(s"previous_$name", s"current_$name"))
      )
    optionalMetricColumns
      .foldLeft(
        filled
          .withColumn("delta_P_r", col("current_P_r") - col("previous_P_r"))
          .withColumn("delta_C_r", col("current_C_r") - col("previous_C_r"))
          .withColumn("delta_T_r", col("current_T_r") - col("previous_T_r"))
          .withColumn("delta_A_r", col("current_A_r") - col("previous_A_r"))
          .withColumn("delta_M_r", col("current_M_r") - col("previous_M_r"))
          .withColumn("delta_W_r", col("current_W_r") - col("previous_W_r"))
      ) { (df, name) =>
        df.withColumn(s"delta_$name", col(s"current_$name") - col(s"previous_$name"))
      }
      .withColumn("previous_window", lit(previousLabel))
      .withColumn("current_window", lit(currentLabel))
  }

  /** Selected-query BFS. Frontier bounds are checked before advancing; rows are never silently
    * truncated.
    */
  def selectedPairBfs(
      nodes: DataFrame,
      edges: DataFrame,
      source: String,
      target: String,
      cfg: Phase6Config
  ): DataFrame = {
    val evidence =
      if (edges.columns.contains("supporting_work_pointer"))
        edges.select(
          col("researcher_a"),
          col("researcher_b"),
          col("supporting_work_pointer").alias("work_id")
        )
      else edges.select(col("researcher_a"), col("researcher_b"), lit("edge").alias("work_id"))
    selectedPairBfsWithEvidence(nodes, evidence, source, target, cfg)
  }

  def selectedPairBfsWithEvidence(
      nodes: DataFrame,
      evidence: DataFrame,
      source: String,
      target: String,
      cfg: Phase6Config
  ): DataFrame = {
    val spark = nodes.sparkSession
    val sourceExists = nodes.filter(col("researcher_id") === source).limit(1).count() > 0
    val targetExists = nodes.filter(col("researcher_id") === target).limit(1).count() > 0
    def result(
        status: String,
        hops: Any = 0,
        researchers: Any = null,
        works: Any = null,
        frontier: Long = 0L
    ): DataFrame = {
      val rs = if (researchers == null) Seq.empty[String] else researchers.asInstanceOf[Seq[String]]
      val ws = if (works == null) Seq.empty[String] else works.asInstanceOf[Seq[String]]
      val schema = StructType(
        Seq(
          StructField("source_id", StringType),
          StructField("target_id", StringType),
          StructField("status", StringType),
          StructField("hops", IntegerType),
          StructField("path_researchers", ArrayType(StringType)),
          StructField("path_work_ids", ArrayType(StringType)),
          StructField("frontier_rows", LongType),
          StructField("run_id", StringType)
        )
      )
      spark.createDataFrame(
        Seq(
          Row(
            source,
            target,
            status,
            hops.toString.toInt,
            rs.asJava,
            ws.asJava,
            frontier,
            cfg.runId
          )
        ).asJava,
        schema
      )
    }
    if (!sourceExists) result(PathStatus.MissingSource.toString)
    else if (!targetExists) result(PathStatus.MissingTarget.toString)
    else if (source == target) result(PathStatus.SelfQuery.toString, 0, Seq(source), Seq.empty)
    else {
      val undirected = evidence
        .select(
          col("researcher_a").alias("from"),
          col("researcher_b").alias("to"),
          col("work_id").alias("work_id")
        )
        .union(
          evidence.select(
            col("researcher_b").alias("from"),
            col("researcher_a").alias("to"),
            col("work_id").alias("work_id")
          )
        )
        .dropDuplicates("from", "to", "work_id")
      val frontierSchema = StructType(
        Seq(
          StructField("node_id", StringType),
          StructField("path_researchers", ArrayType(StringType)),
          StructField("path_work_ids", ArrayType(StringType))
        )
      )
      var frontier = spark.createDataFrame(
        Seq(Row(source, Seq(source).asJava, Seq.empty[String].asJava)).asJava,
        frontierSchema
      )
      var visited = frontier.select("node_id"); var hop = 0; var status: Option[DataFrame] = None;
      var exhausted = false
      while (hop < cfg.maxPathHops && status.isEmpty && !exhausted) {
        val next = frontier
          .join(undirected, frontier("node_id") === undirected("from"))
          .select(
            col("to").alias("node_id"),
            concat(col("path_researchers"), array(col("to"))).alias("path_researchers"),
            concat(col("path_work_ids"), array(col("work_id"))).alias("path_work_ids")
          )
          .join(visited, Seq("node_id"), "left_anti")
          .dropDuplicates("node_id")
        val n = next.count()
        if (n > cfg.maxFrontierRows)
          status = Some(result(PathStatus.SearchLimitExhausted.toString, hop + 1, frontier = n))
        else {
          val found = next.filter(col("node_id") === target).limit(1)
          if (found.count() > 0)
            status = Some(
              found.select(
                lit(source).alias("source_id"),
                lit(target).alias("target_id"),
                lit(PathStatus.Found.toString).alias("status"),
                (size(col("path_researchers")) - 1).alias("hops"),
                col("path_researchers"),
                col("path_work_ids"),
                lit(n).alias("frontier_rows"),
                lit(cfg.runId).alias("run_id")
              )
            )
          visited = visited.union(next.select("node_id")).dropDuplicates(); frontier = next;
          exhausted = n == 0; hop += 1
        }
      }
      status.getOrElse(
        if (exhausted) result(PathStatus.Disconnected.toString, frontier = 0L)
        else result(PathStatus.SearchLimitExhausted.toString, frontier = cfg.maxFrontierRows)
      )
    }
  }
}
