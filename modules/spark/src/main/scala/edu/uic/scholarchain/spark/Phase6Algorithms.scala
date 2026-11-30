package edu.uic.scholarchain.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{
  array,
  coalesce,
  col,
  concat,
  count,
  countDistinct,
  expr,
  first,
  greatest,
  least,
  lit,
  max,
  min,
  sha2,
  sum,
  when
}

/** Distributed graph construction and analytics. Graph state is always a DataFrame. */
object Phase6Algorithms {
  def canonicalAuthorships(observations: DataFrame): DataFrame =
    observations
      .filter(col("researcher_id").isNotNull && col("work_id").isNotNull)
      .select("work_id", "researcher_id")
      .dropDuplicates("work_id", "researcher_id")

  def canonicalWorkYears(works: DataFrame): DataFrame =
    works
      .filter(col("work_id").isNotNull && col("year").isNotNull)
      .groupBy("work_id")
      .agg(min("year").alias("canonical_work_year"))

  def observationRelation(observations: DataFrame): DataFrame = {
    val required = Seq(
      "mention_id",
      "native_work_id",
      "work_id",
      "researcher_id",
      "native_researcher_id",
      "author_position",
      "year",
      "status",
      "decision_run_id",
      "decision_policy_version",
      "provenance_ref",
      "decision_provenance_ref",
      "source_record_id"
    )
    required
      .foldLeft(observations) { (df, name) =>
        if (df.columns.contains(name)) df else df.withColumn(name, lit(null).cast("string"))
      }
      .select(required.map(col)*)
  }

  private def inWindow(df: DataFrame, cfg: Phase6Config, window: Phase6Window): DataFrame =
    df.filter(col("year").isNotNull && col("year").between(window.startYear, window.endYear))

  /** Pair evidence is complete; the aggregate only carries a pointer into edge-evidence. */
  def buildEdges(authorships: DataFrame, works: DataFrame, cfg: Phase6Config): DataFrame =
    buildEdges(authorships, works, cfg, cfg.effectiveWindows.head)

  def buildEdges(
      authorships: DataFrame,
      works: DataFrame,
      cfg: Phase6Config,
      window: Phase6Window
  ): DataFrame = {
    val aw = inWindow(authorships.join(works, Seq("work_id"), "left"), cfg, window)
      .select("work_id", "year", "researcher_id")
      .dropDuplicates("work_id", "researcher_id")
    val left = aw.select(col("work_id"), col("year"), col("researcher_id").alias("a"))
    val right = aw.select(col("work_id").alias("right_work_id"), col("researcher_id").alias("b"))
    val paired = left
      .join(right, left("work_id") === right("right_work_id") && left("a") < right("b"))
      .select(
        left("work_id"),
        left("year"),
        least(col("a"), col("b")).alias("researcher_a"),
        greatest(col("a"), col("b")).alias("researcher_b")
      )
      .dropDuplicates("work_id", "researcher_a", "researcher_b")
    val key = concat(col("researcher_a"), lit("|"), col("researcher_b"))
    paired
      .repartition(cfg.partitions, col("researcher_a"), col("researcher_b"))
      .groupBy("researcher_a", "researcher_b")
      .agg(
        countDistinct("work_id").alias("joint_publication_count"),
        min("year").alias("first_year"),
        max("year").alias("last_year")
      )
      .withColumn("supporting_work_pointer", concat(lit("edge-evidence:"), sha2(key, 256)))
      .withColumn("window_label", lit(window.label))
      .withColumn("window_start", lit(window.startYear))
      .withColumn("window_end", lit(window.endYear))
      .withColumn("run_id", lit(cfg.runId))
  }

  /** Complete pair/work evidence relation. No evidence is hidden in a first(work_id) field. */
  def edgeEvidence(authorships: DataFrame, works: DataFrame, cfg: Phase6Config): DataFrame =
    edgeEvidence(authorships, works, cfg, cfg.effectiveWindows.head)

  def edgeEvidence(
      authorships: DataFrame,
      works: DataFrame,
      cfg: Phase6Config,
      window: Phase6Window
  ): DataFrame = {
    val aw = inWindow(authorships.join(works, Seq("work_id"), "left"), cfg, window)
      .select("work_id", "year", "researcher_id")
      .dropDuplicates("work_id", "researcher_id")
    val l = aw.select(col("work_id"), col("year"), col("researcher_id").alias("a"))
    val r = aw.select(col("work_id").alias("right_work_id"), col("researcher_id").alias("b"))
    val rows = l
      .join(r, l("work_id") === r("right_work_id") && l("a") < r("b"))
      .select(
        least(col("a"), col("b")).alias("researcher_a"),
        greatest(col("a"), col("b")).alias("researcher_b"),
        col("work_id"),
        col("year")
      )
      .dropDuplicates("researcher_a", "researcher_b", "work_id")
    rows
      .withColumn(
        "evidence_id",
        concat(
          lit("edge-evidence:"),
          sha2(
            concat(col("researcher_a"), lit("|"), col("researcher_b"), lit("|"), col("work_id")),
            256
          )
        )
      )
      .withColumn("window_label", lit(window.label))
      .withColumn("window_start", lit(window.startYear))
      .withColumn("window_end", lit(window.endYear))
      .withColumn("run_id", lit(cfg.runId))
  }

  /** Canonical evidence from Hadoop's pair-candidate relation. Self-loops and duplicate
    * observations are removed only after both endpoints and work IDs are mapped.
    */
  def mappedPairEvidence(
      mappedPairs: DataFrame,
      cfg: Phase6Config,
      window: Phase6Window
  ): DataFrame = {
    val pairs = mappedPairs
      .filter(
        col("year").isNotNull && col("year").between(window.startYear, window.endYear) && col(
          "researcher_a"
        ) =!= col("researcher_b")
      )
      .select(
        least(col("researcher_a"), col("researcher_b")).alias("researcher_a"),
        greatest(col("researcher_a"), col("researcher_b")).alias("researcher_b"),
        col("work_id"),
        col("year")
      )
      .dropDuplicates("researcher_a", "researcher_b", "work_id")
    pairs
      .withColumn(
        "evidence_id",
        concat(
          lit("edge-evidence:"),
          sha2(
            concat(col("researcher_a"), lit("|"), col("researcher_b"), lit("|"), col("work_id")),
            256
          )
        )
      )
      .withColumn("window_label", lit(window.label))
      .withColumn("window_start", lit(window.startYear))
      .withColumn("window_end", lit(window.endYear))
      .withColumn("run_id", lit(cfg.runId))
  }

  def edgesFromEvidence(evidence: DataFrame, cfg: Phase6Config): DataFrame = {
    val key = concat(col("researcher_a"), lit("|"), col("researcher_b"))
    evidence
      .repartition(cfg.partitions, col("researcher_a"), col("researcher_b"))
      .groupBy(
        "researcher_a",
        "researcher_b",
        "window_label",
        "window_start",
        "window_end",
        "run_id"
      )
      .agg(
        countDistinct("work_id").alias("joint_publication_count"),
        min("year").alias("first_year"),
        max("year").alias("last_year")
      )
      .withColumn("supporting_work_pointer", concat(lit("edge-evidence:"), sha2(key, 256)))
  }

  /** P/C/T/A/M/W, with the full researcher population left-joined so isolates remain. */
  def researcherMetrics(
      authorships: DataFrame,
      works: DataFrame,
      edges: DataFrame,
      population: DataFrame,
      cfg: Phase6Config
  ): DataFrame =
    researcherMetrics(authorships, works, edges, population, cfg, cfg.effectiveWindows.head)

  def researcherMetrics(
      authorships: DataFrame,
      works: DataFrame,
      edges: DataFrame,
      population: DataFrame,
      cfg: Phase6Config,
      window: Phase6Window
  ): DataFrame = {
    val aw = inWindow(authorships.join(works, Seq("work_id"), "left"), cfg, window)
      .select("work_id", "researcher_id")
      .dropDuplicates("work_id", "researcher_id")
    val team = aw.groupBy("work_id").agg(countDistinct("researcher_id").alias("team_size"))
    val memberships = aw.join(team, Seq("work_id"))
    val pub = aw.groupBy("researcher_id").agg(countDistinct("work_id").alias("publication_count"))
    val co = memberships
      .alias("m")
      .join(
        memberships.alias("n"),
        col("m.work_id") === col("n.work_id") && col("m.researcher_id") =!= col("n.researcher_id")
      )
      .select(
        col("m.researcher_id").alias("researcher_id"),
        col("m.work_id"),
        col("n.researcher_id").alias("coauthor_id"),
        (col("n.team_size") - 1).alias("coauthors_on_work")
      )
      .dropDuplicates("researcher_id", "work_id", "coauthor_id")
    val coAgg = co
      .groupBy("researcher_id")
      .agg(
        countDistinct("coauthor_id").alias("distinct_coauthor_count"),
        count("coauthor_id").alias("total_coauthor_occurrences"),
        max("coauthors_on_work").alias("maximum_coauthors_on_one_paper")
      )
    val teamAgg =
      memberships.groupBy("researcher_id").agg(max("team_size").alias("maximum_team_size"))
    val maxWorks = memberships
      .join(teamAgg, Seq("researcher_id"))
      .filter(col("team_size") === col("maximum_team_size"))
      .groupBy("researcher_id")
      .agg(min("work_id").alias("maximum_team_work_pointer"))
    val degree = edges
      .filter(col("window_label") === window.label)
      .select(
        col("researcher_a").alias("researcher_id"),
        col("joint_publication_count").cast("double").alias("w")
      )
      .unionByName(
        edges
          .filter(col("window_label") === window.label)
          .select(
            col("researcher_b").alias("researcher_id"),
            col("joint_publication_count").cast("double").alias("w")
          )
      )
      .groupBy("researcher_id")
      .agg(sum("w").alias("weighted_degree"))
    population
      .select("researcher_id")
      .dropDuplicates("researcher_id")
      .join(pub, Seq("researcher_id"), "left")
      .join(coAgg, Seq("researcher_id"), "left")
      .join(teamAgg, Seq("researcher_id"), "left")
      .join(maxWorks, Seq("researcher_id"), "left")
      .join(degree, Seq("researcher_id"), "left")
      .na
      .fill(
        0L,
        Seq(
          "publication_count",
          "distinct_coauthor_count",
          "total_coauthor_occurrences",
          "maximum_coauthors_on_one_paper",
          "maximum_team_size"
        )
      )
      .na
      .fill(0.0, Seq("weighted_degree"))
      .withColumn(
        "average_coauthors_per_paper",
        when(
          col("publication_count") > 0,
          col("total_coauthor_occurrences") / col("publication_count")
        ).otherwise(0.0)
      )
      .withColumn("P_r", col("publication_count"))
      .withColumn("C_r", col("distinct_coauthor_count"))
      .withColumn("T_r", col("total_coauthor_occurrences"))
      .withColumn("A_r", col("average_coauthors_per_paper"))
      .withColumn("M_r", col("maximum_coauthors_on_one_paper"))
      .withColumn("W_r", col("weighted_degree"))
      .withColumn("window_label", lit(window.label))
      .withColumn("window_start", lit(window.startYear))
      .withColumn("window_end", lit(window.endYear))
      .withColumn("run_id", lit(cfg.runId))
  }

  /** Separate all-ties relation for M_r/team maxima. */
  def maximumTeamEvidence(authorships: DataFrame, works: DataFrame, cfg: Phase6Config): DataFrame =
    maximumTeamEvidence(authorships, works, cfg, cfg.effectiveWindows.head)

  def maximumTeamEvidence(
      authorships: DataFrame,
      works: DataFrame,
      cfg: Phase6Config,
      window: Phase6Window
  ): DataFrame = {
    val aw = inWindow(authorships.join(works, Seq("work_id"), "left"), cfg, window)
      .select("work_id", "researcher_id")
      .dropDuplicates()
    val team = aw.groupBy("work_id").agg(countDistinct("researcher_id").alias("team_size"))
    val memberships = aw.join(team, Seq("work_id"))
    val maxima =
      memberships.groupBy("researcher_id").agg(max("team_size").alias("maximum_team_size"))
    memberships
      .join(maxima, Seq("researcher_id"))
      .filter(col("team_size") === col("maximum_team_size"))
      .withColumn(
        "evidence_id",
        concat(
          lit("max-team:"),
          sha2(
            concat(col("researcher_id"), lit("|"), col("work_id"), lit("|"), lit(window.label)),
            256
          )
        )
      )
      .withColumn("window_label", lit(window.label))
      .withColumn("window_start", lit(window.startYear))
      .withColumn("window_end", lit(window.endYear))
      .withColumn("run_id", lit(cfg.runId))
  }

  private def undirected(edges: DataFrame): DataFrame =
    edges
      .select(col("researcher_a").alias("a"), col("researcher_b").alias("b"))
      .union(edges.select(col("researcher_b").alias("a"), col("researcher_a").alias("b")))
      .filter(col("a") =!= col("b"))
      .dropDuplicates("a", "b")

  private def checkpoint(df: DataFrame, cfg: Phase6Config): DataFrame = {
    /*
     * Spark 3.5.7 can retain stale expression identities in a DataFrame plan
     * built from unions.  Dataset.checkpoint then asks LogicalRDD.fromDataset
     * to rewrite those constraints and may fail with an AttributeMap lookup
     * for an otherwise valid column.  Recreate the same distributed rows and
     * schema as a fresh LogicalRDD before either checkpoint mode.  This keeps
     * the cut distributed (there is no driver collect) while removing the
     * problematic plan/constraint lineage.
     */
    val checkpointInput = df.sparkSession.createDataFrame(df.rdd, df.schema)
    if (cfg.checkpointDir.nonEmpty) checkpointInput.checkpoint(eager = true)
    else checkpointInput.localCheckpoint(eager = true)
  }

  /** Cut shared canonicalization lineage without collecting rows on the driver. */
  def materializeBoundary(df: DataFrame, cfg: Phase6Config): DataFrame =
    checkpoint(df, cfg)

  /** Min-label connected components over an explicitly undirected relation. */
  def connectedComponents(
      nodes: DataFrame,
      edges: DataFrame,
      cfg: Phase6Config
  ): (DataFrame, Boolean, Int) = {
    val adj = undirected(edges)
    var labels = checkpoint(
      nodes
        .select(col("researcher_id"))
        .dropDuplicates()
        .withColumn("component_id", col("researcher_id")),
      cfg
    )
    var converged = false; var i = 0
    while (i < cfg.maxComponentIterations && !converged) {
      val candidates = labels
        .select(col("researcher_id").alias("a"), col("component_id").alias("la"))
        .join(adj, Seq("a"), "inner")
        .select(col("b").alias("researcher_id"), col("la").alias("component_id"))
        .unionByName(labels.select("researcher_id", "component_id"))
      val next = checkpoint(
        candidates.groupBy("researcher_id").agg(min("component_id").alias("component_id")),
        cfg
      )
      val changed = labels
        .alias("old")
        .join(next.alias("new"), Seq("researcher_id"), "full")
        .filter(!col("old.component_id").eqNullSafe(col("new.component_id")))
        .limit(1)
        .count()
      converged = changed == 0
      labels.unpersist(blocking = false)
      labels = next
      i += 1
    }
    (labels, converged, i)
  }

  /** Participation coefficient, cross-community degree, and distinct linked communities. */
  def participation(edges: DataFrame, communities: DataFrame): DataFrame = {
    val labelsA =
      communities.select(col("researcher_id").alias("a"), col("community_id").alias("community_a"))
    val labelsB =
      communities.select(col("researcher_id").alias("b"), col("community_id").alias("community_b"))
    val e = edges
      .select(col("researcher_a").alias("a"), col("researcher_b").alias("b"))
      .dropDuplicates()
      .join(labelsA, Seq("a"), "inner")
      .join(labelsB, Seq("b"), "inner")
    val directed = e
      .select(
        col("a").alias("researcher_id"),
        col("b").alias("neighbor_id"),
        col("community_a").alias("own_community"),
        col("community_b").alias("neighbor_community")
      )
      .unionByName(
        e.select(
          col("b").alias("researcher_id"),
          col("a").alias("neighbor_id"),
          col("community_b").alias("own_community"),
          col("community_a").alias("neighbor_community")
        )
      )
    val degree = directed.groupBy("researcher_id").agg(countDistinct("neighbor_id").alias("degree"))
    val byCommunity = directed
      .groupBy("researcher_id", "neighbor_community")
      .agg(countDistinct("neighbor_id").alias("krc"))
    val cross = directed
      .filter(col("own_community") =!= col("neighbor_community"))
      .groupBy("researcher_id")
      .agg(countDistinct("neighbor_id").alias("cross_community_degree"))
    byCommunity
      .join(degree, Seq("researcher_id"))
      .withColumn("term", expr("pow(krc / degree, 2)"))
      .groupBy("researcher_id", "degree")
      .agg(
        (lit(1.0) - sum("term")).alias("participation_coefficient"),
        countDistinct("neighbor_community").alias("distinct_neighbor_communities")
      )
      .join(cross, Seq("researcher_id"), "left")
      .na
      .fill(0L, Seq("cross_community_degree"))
  }

  /** Exact all-vertex coreness by distributed min-degree peeling. */
  def exactCoreness(
      nodes: DataFrame,
      edges: DataFrame,
      cfg: Phase6Config
  ): (DataFrame, Boolean, Int) = {
    val adj = undirected(edges)
    var active = nodes.select("researcher_id").dropDuplicates()
    var result =
      nodes.select(col("researcher_id")).limit(0).withColumn("coreness", lit(0).cast("int"))
    var boundReached = false; var iterations = 0; var k = 0
    while (active.limit(1).count() > 0 && iterations < cfg.maxKCoreIterations) {
      val activeNeighbors = adj
        .join(
          active.select(col("researcher_id").alias("active_a")),
          col("a") === col("active_a"),
          "inner"
        )
        .join(
          active.select(col("researcher_id").alias("active_b")),
          col("b") === col("active_b"),
          "inner"
        )
        .select(col("a").alias("id"), col("b"))
      val degrees = active
        .select(col("researcher_id").alias("id"))
        .join(activeNeighbors, Seq("id"), "left")
        .groupBy("id")
        .agg(countDistinct("b").alias("degree"))
      val minDegree = degrees.agg(min("degree")).first().get(0) match {
        case null => 0; case x: Number => x.intValue()
      }
      if (minDegree > k) k = minDegree
      val remove = degrees.filter(col("degree") <= k).select(col("id").alias("researcher_id"))
      val n = remove.count()
      if (n == 0) { k += 1 }
      else {
        val nextResult =
          checkpoint(result.unionByName(remove.withColumn("coreness", lit(k).cast("int"))), cfg)
        val nextActive = checkpoint(active.join(remove, Seq("researcher_id"), "left_anti"), cfg)
        result.unpersist(blocking = false)
        active.unpersist(blocking = false)
        result = nextResult
        active = nextActive
      }
      iterations += 1
    }
    boundReached = active.limit(1).count() > 0
    (result, !boundReached, iterations)
  }

  /** Compatibility API: vertices surviving the requested k-core. */
  def kCore(
      nodes: DataFrame,
      edges: DataFrame,
      k: Int,
      cfg: Phase6Config
  ): (DataFrame, Boolean, Int) = {
    require(k >= 0, "k must be non-negative")
    val adj = undirected(edges)
    var active = nodes.select("researcher_id").dropDuplicates(); var done = false; var i = 0
    while (i < cfg.maxKCoreIterations && !done) {
      val activeA = active.select(col("researcher_id").alias("active_a"))
      val activeB = active.select(col("researcher_id").alias("active_b"))
      val incident = adj
        .join(activeA, col("a") === col("active_a"), "inner")
        .join(activeB, col("b") === col("active_b"), "inner")
        .select(col("a").alias("researcher_id"), col("b").alias("other"))
        .dropDuplicates("researcher_id", "other")
        .groupBy("researcher_id")
        .agg(countDistinct("other").alias("degree"))
      val remove = active
        .join(incident, Seq("researcher_id"), "left")
        .na
        .fill(0L, Seq("degree"))
        .filter(col("degree") < k)
        .select("researcher_id")
      val n = remove.count(); done = n == 0
      if (!done) {
        val nextActive = checkpoint(active.join(remove, Seq("researcher_id"), "left_anti"), cfg)
        active.unpersist(blocking = false)
        active = nextActive
      }
      i += 1
    }
    (active.withColumn("coreness_at_least", lit(k)), done, i)
  }
}
