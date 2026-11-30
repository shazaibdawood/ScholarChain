package edu.uic.scholarchain.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{
  coalesce,
  col,
  concat,
  count,
  countDistinct,
  explode,
  from_json,
  lit,
  min,
  sha2,
  size,
  to_json
}
import org.apache.spark.sql.types.{ArrayType, StringType}
import org.apache.spark.storage.StorageLevel
import scala.io.Source
import ujson.Value

/** Native Phase 6 runner: gzip JSONL graph-export + ordinary Phase 5 JSON -> all relations. */
object Phase6Main {
  private final case class WindowResult(
      edges: DataFrame,
      evidence: DataFrame,
      metrics: DataFrame,
      components: DataFrame,
      communities: DataFrame,
      communityEdges: DataFrame,
      participation: DataFrame,
      coreness: DataFrame,
      componentsConverged: Boolean,
      componentIterations: Int,
      communitiesConverged: Boolean,
      communityIterations: Int,
      corenessConverged: Boolean,
      corenessIterations: Int
  )
  private def required(obj: Value, key: String): Value =
    obj.obj.getOrElse(key, throw new IllegalArgumentException(s"missing config key: $key"))
  private def string(obj: Value, key: String): String = required(obj, key).str
  private def integer(obj: Value, key: String): Int = required(obj, key).num.toInt
  private def optionalString(obj: Value, key: String): Option[String] = obj.obj.get(key).map(_.str)

  /** Community-derived relations are a single closure: never publish a partial attempt when any
    * window exhausted label propagation.
    */
  private[spark] def requireConvergedCommunityClosure(
      statuses: Seq[(String, Boolean, Int)]
  ): Unit = {
    val invalid = statuses.filterNot(_._2)
    if (invalid.nonEmpty) {
      val detail =
        invalid.map { case (window, _, iterations) => s"$window@$iterations" }.mkString(",")
      throw new IllegalStateException(
        s"community closure invalid: label propagation did not converge for $detail; " +
          "community edges, participation, bridge degrees, summaries, and temporal community comparisons were quarantined"
      )
    }
  }

  private def config(json: Value): Phase6Config = {
    val windows = json.obj
      .get("windows")
      .map(_.arr.toVector.map { w =>
        Phase6Window(w("label").str, w("startYear").num.toInt, w("endYear").num.toInt)
      })
      .getOrElse(Vector.empty)
    val start = json.obj
      .get("startYear")
      .map(_.num.toInt)
      .getOrElse(
        windows.headOption
          .map(_.startYear)
          .getOrElse(throw new IllegalArgumentException("missing startYear"))
      )
    val end = json.obj
      .get("endYear")
      .map(_.num.toInt)
      .getOrElse(
        windows.headOption
          .map(_.endYear)
          .getOrElse(throw new IllegalArgumentException("missing endYear"))
      )
    Phase6Config(
      start,
      end,
      missingYearPolicy =
        json.obj.get("missingYearPolicy").map(_.str).getOrElse("exclude-temporal-retain-lineage"),
      maxComponentIterations =
        json.obj.get("maxComponentIterations").map(_.num.toInt).getOrElse(100),
      maxCommunityIterations =
        json.obj.get("maxCommunityIterations").map(_.num.toInt).getOrElse(20),
      maxKCoreIterations = json.obj.get("maxKCoreIterations").map(_.num.toInt).getOrElse(100),
      maxPathHops = json.obj.get("maxPathHops").map(_.num.toInt).getOrElse(8),
      maxFrontierRows = json.obj.get("maxFrontierRows").map(_.num.toLong).getOrElse(1000000L),
      maxEvidencePerEdge = json.obj.get("maxEvidencePerEdge").map(_.num.toInt).getOrElse(32),
      partitions = json.obj.get("partitions").map(_.num.toInt).getOrElse(32),
      runId = string(json, "runId"),
      sourceSnapshot = string(json, "sourceSnapshot"),
      policyVersion = string(json, "policyVersion"),
      checkpointDir = optionalString(json, "checkpointDir"),
      windows = windows,
      sourceHash = json.obj.get("sourceHash").map(_.str).getOrElse("unavailable"),
      resolutionHash = json.obj.get("resolutionHash").map(_.str).getOrElse("unavailable"),
      policyHash = json.obj.get("policyHash").map(_.str).getOrElse("unavailable"),
      codeHash = json.obj.get("codeHash").map(_.str).getOrElse("unavailable"),
      buildHash = json.obj.get("buildHash").map(_.str).getOrElse("unavailable")
    )
  }

  private def withWindow(df: DataFrame, window: Phase6Window, cfg: Phase6Config): DataFrame =
    df.withColumn("window_label", lit(window.label))
      .withColumn("window_start", lit(window.startYear))
      .withColumn("window_end", lit(window.endYear))
      .withColumn("run_id", lit(cfg.runId))

  private[spark] def semanticSummaries(
      works: DataFrame,
      topics: DataFrame,
      communities: DataFrame,
      paths: DataFrame,
      metrics: DataFrame,
      cfg: Phase6Config
  ): DataFrame = {
    def finalize(df: DataFrame): DataFrame =
      df.select(
        col("entity_id"),
        col("summary_type"),
        col("summary_text"),
        col("evidence_count").cast("long"),
        col("evidence_relation"),
        col("evidence_key"),
        col("source_record_id"),
        col("summary_scope"),
        col("window_label"),
        col("window_start"),
        col("window_end")
      )

    val researcher = metrics.select(
      col("researcher_id").alias("entity_id"),
      lit("researcher").alias("summary_type"),
      concat(
        lit("Researcher window metrics: P="),
        col("P_r"),
        lit(", C="),
        col("C_r"),
        lit(", T="),
        col("T_r"),
        lit(", W="),
        col("W_r")
      ).alias("summary_text"),
      col("P_r").alias("evidence_count"),
      lit("metrics").alias("evidence_relation"),
      concat(col("researcher_id"), lit("|"), col("window_label")).alias("evidence_key"),
      lit(null).cast("string").alias("source_record_id"),
      lit("window").alias("summary_scope"),
      col("window_label"),
      col("window_start"),
      col("window_end")
    )
    val paper = works.select(
      col("work_id").alias("entity_id"),
      lit("paper").alias("summary_type"),
      concat(lit("Paper: "), col("title"), lit("; year="), col("year")).alias("summary_text"),
      lit(1L).alias("evidence_count"),
      lit("works").alias("evidence_relation"),
      col("work_id").alias("evidence_key"),
      col("source_record_id"),
      lit("source-lineage").alias("summary_scope"),
      lit("all-observed-source").alias("window_label"),
      lit(null).cast("int").alias("window_start"),
      lit(null).cast("int").alias("window_end")
    )
    val topic = topics.select(
      col("topic_id").alias("entity_id"),
      lit("topic").alias("summary_type"),
      concat(lit("Topic: "), col("label")).alias("summary_text"),
      lit(1L).alias("evidence_count"),
      lit("topics").alias("evidence_relation"),
      col("topic_id").alias("evidence_key"),
      col("source_record_id"),
      lit("source-lineage").alias("summary_scope"),
      lit("all-observed-source").alias("window_label"),
      lit(null).cast("int").alias("window_start"),
      lit(null).cast("int").alias("window_end")
    )
    val community = communities
      .groupBy("window_label", "window_start", "window_end", "community_id")
      .agg(countDistinct("researcher_id").alias("support_count"))
      .select(
        concat(col("community_id"), lit("|"), col("window_label")).alias("entity_id"),
        lit("community").alias("summary_type"),
        concat(lit("Community with "), col("support_count"), lit(" researchers"))
          .alias("summary_text"),
        col("support_count").alias("evidence_count"),
        lit("communities").alias("evidence_relation"),
        concat(col("community_id"), lit("|"), col("window_label")).alias("evidence_key"),
        lit(null).cast("string").alias("source_record_id"),
        lit("window").alias("summary_scope"),
        col("window_label"),
        col("window_start"),
        col("window_end")
      )
    val path = paths.select(
      concat(col("source_id"), lit("->"), col("target_id"), lit("|"), col("window_label"))
        .alias("entity_id"),
      lit("path").alias("summary_type"),
      concat(lit("Path status: "), col("status"), lit("; hops="), col("hops"))
        .alias("summary_text"),
      size(col("path_work_ids")).cast("long").alias("evidence_count"),
      lit("paths").alias("evidence_relation"),
      concat(col("source_id"), lit("->"), col("target_id"), lit("|"), col("window_label"))
        .alias("evidence_key"),
      lit(null).cast("string").alias("source_record_id"),
      lit("window").alias("summary_scope"),
      col("window_label"),
      col("window_start"),
      col("window_end")
    )
    Seq(researcher, paper, topic, community, path)
      .map(finalize)
      .reduce(_.unionByName(_))
      .withColumn("run_id", lit(cfg.runId))
      .withColumn("source_snapshot", lit(cfg.sourceSnapshot))
      .withColumn("policy_version", lit(cfg.policyVersion))
  }

  private[spark] def windowMetricFrame(
      metrics: DataFrame,
      participation: DataFrame,
      windowLabel: String
  ): DataFrame = {
    val participationWindow = participation
      .filter(col("window_label") === windowLabel)
      .select(
        col("researcher_id"),
        col("window_label"),
        col("participation_coefficient"),
        col("cross_community_degree"),
        col("distinct_neighbor_communities")
      )
      .dropDuplicates("researcher_id", "window_label")
    metrics
      .filter(col("window_label") === windowLabel)
      .join(participationWindow, Seq("researcher_id", "window_label"), "left")
      .na
      .fill(0.0, Seq("participation_coefficient"))
      .na
      .fill(
        0L,
        Seq("cross_community_degree", "distinct_neighbor_communities", "maximum_team_size")
      )
  }

  private[spark] def withWindowMetadata(
      df: DataFrame,
      window: Phase6Window,
      cfg: Phase6Config
  ): DataFrame =
    df.withColumn("window_label", lit(window.label))
      .withColumn("window_start", lit(window.startYear))
      .withColumn("window_end", lit(window.endYear))
      .withColumn("run_id", lit(cfg.runId))

  private[spark] def researcherLineageNodes(
      researcherMapping: DataFrame,
      mentionLabels: DataFrame,
      observedAuthorMentions: DataFrame
  ): DataFrame = {
    researcherMapping
      .select(
        col("canonical_researcher_id").alias("researcher_id"),
        col("mention_id").alias("native_identity"),
        col("mention_id"),
        col("status"),
        col("decision_run_id"),
        col("decision_policy_version"),
        col("decision_provenance_ref")
      )
      .join(
        mentionLabels.select(col("mention_id"), col("label")),
        col("native_identity") === mentionLabels("mention_id"),
        "left"
      )
      .join(
        observedAuthorMentions,
        col("native_identity") === col("observed_mention_id"),
        "left"
      )
      .withColumn("is_profile_only", col("observed_mention_id").isNull)
      .select(
        "researcher_id",
        "label",
        "native_identity",
        "is_profile_only",
        "status",
        "decision_run_id",
        "decision_policy_version",
        "decision_provenance_ref"
      )
      .dropDuplicates("researcher_id", "native_identity")
  }

  def main(args: Array[String]): Unit = {
    require(
      args.length == 2 || args.length == 4,
      "usage: Phase6Main --config <json> [--execution-binding <json>]"
    )
    require(
      args(0) == "--config" && (args.length == 2 || args(2) == "--execution-binding"),
      "invalid arguments"
    )
    val configPath = java.nio.file.Paths.get(args(1))
    require(
      java.nio.file.Files
        .isRegularFile(configPath) && java.nio.file.Files.size(configPath) <= 1048576,
      "config must be a regular file <= 1 MiB"
    )
    val configBytes = java.nio.file.Files.readAllBytes(configPath)
    val json = ujson.read(new String(configBytes, java.nio.charset.StandardCharsets.UTF_8))
    val baseCfg = config(json)
    val nativeRoot = string(json, "nativeGraphRoot")
    val resolutionPath = string(json, "resolutionPath")
    val outputRoot = string(json, "outputRoot")
    val policyPath = optionalString(json, "policyPath").getOrElse(
      "../entity-resolution/src/main/resources/phase5-policy.conf"
    )
    val codeRoot = optionalString(json, "codeRoot").getOrElse("src/main")
    val buildPath = optionalString(json, "buildPath").getOrElse("../../build.sbt")
    val spark = SparkSession
      .builder()
      .appName("scholarchain-phase6")
      .config("spark.sql.shuffle.partitions", baseCfg.partitions.toString)
      .getOrCreate()
    val nativeEvidence = try {
      if (args.length == 4) Some(Phase6NativeExecution.load(args(3), configBytes, json, spark))
      else None
    } catch {
      case t: Throwable => spark.stop(); throw t
    }
    spark.conf.set("spark.sql.shuffle.partitions", baseCfg.partitions.toString)
    def resolveHash(bound: String, path: String): String = {
      val actual = Phase6IO.sha256Path(path, spark.sparkContext.hadoopConfiguration)
      require(
        actual.matches("(?i)^[0-9a-f]{64}$"),
        s"unable to compute reproducibility hash for $path"
      )
      if (bound != "unavailable" && bound.nonEmpty) {
        require(
          bound.matches("(?i)^[0-9a-f]{64}$") && bound.equalsIgnoreCase(actual),
          s"supplied hash does not match $path"
        )
      }
      actual
    }
    val cfg = baseCfg.copy(
      sourceHash = resolveHash(baseCfg.sourceHash, nativeRoot),
      resolutionHash = resolveHash(baseCfg.resolutionHash, resolutionPath),
      policyHash = resolveHash(baseCfg.policyHash, policyPath),
      codeHash = resolveHash(baseCfg.codeHash, codeRoot),
      buildHash = resolveHash(baseCfg.buildHash, buildPath)
    )
    cfg.checkpointDir.foreach(spark.sparkContext.setCheckpointDir)
    try {
      val rawObservations = Phase6IO.nativeAuthorPapers(spark, nativeRoot)
      val rawWorks = Phase6IO.nativeWorks(spark, nativeRoot)
      val rawAuthorMentions = Phase6IO.nativeAuthorMentions(spark, nativeRoot)
      val rawProfiles = Phase6IO.nativeProfiles(spark, nativeRoot)
      val resolution = Phase6IO.readResolutionOutput(spark, resolutionPath)
      val decisions = Phase6Queries.decisionRelation(resolution)
      val (mentionObservations, researcherMapping) =
        Phase6Queries.canonicalizeMentions(
          rawObservations,
          resolution,
          cfg,
          Some(rawAuthorMentions.select("mention_id").unionByName(rawProfiles.select("mention_id")))
        )
      val workMapping = Phase6Queries.canonicalizeWorks(rawWorks, resolution, cfg)
      val works = Phase6Algorithms.materializeBoundary(
        rawWorks
          .join(
            workMapping.select("native_work_id", "canonical_work_id"),
            Seq("native_work_id"),
            "left"
          )
          .withColumn("work_id", coalesce(col("canonical_work_id"), col("native_work_id")))
          .drop("canonical_work_id"),
        cfg
      )
      val observations = mentionObservations
        .join(
          workMapping.select("native_work_id", "canonical_work_id"),
          Seq("native_work_id"),
          "left"
        )
        .withColumn("work_id", coalesce(col("canonical_work_id"), col("native_work_id")))
        .drop("canonical_work_id")
      val observationOutput = Phase6Algorithms.observationRelation(
        observations
          .withColumnRenamed("researcher_status", "status")
          .withColumnRenamed("source_record_id", "source_record_id")
      )
      val authorships = Phase6Algorithms.materializeBoundary(
        Phase6Algorithms.canonicalAuthorships(observationOutput),
        cfg
      )
      val canonicalWorkYears = Phase6Algorithms.canonicalWorkYears(works)
      val rawPairs = Phase6IO.nativePairCandidates(spark, nativeRoot)
      val validNativeWorkIds = rawWorks
        .filter(col("native_work_id").isNotNull)
        .select("native_work_id")
        .dropDuplicates()
      val pairResearchersA = researcherMapping.select(
        col("mention_id").alias("mention_a"),
        col("canonical_researcher_id").alias("researcher_a")
      )
      val pairResearchersB = researcherMapping.select(
        col("mention_id").alias("mention_b"),
        col("canonical_researcher_id").alias("researcher_b")
      )
      val mappedPairCandidates = rawPairs
        .join(pairResearchersA, Seq("mention_a"), "left")
        .join(pairResearchersB, Seq("mention_b"), "left")
        .join(
          workMapping.select("native_work_id", "canonical_work_id"),
          Seq("native_work_id"),
          "left"
        )
        .join(validNativeWorkIds, Seq("native_work_id"), "inner")
        .withColumn("work_id", coalesce(col("canonical_work_id"), col("native_work_id")))
        .join(canonicalWorkYears, Seq("work_id"), "left")
        .withColumn("native_pair_year", col("year"))
        .withColumn("year", coalesce(col("canonical_work_year"), col("year")))
        .drop("canonical_work_year")
        .filter(
          col("researcher_a").isNotNull && col("researcher_b").isNotNull && col("work_id").isNotNull
        )
      val validAuthorshipEndpoints = authorships
        .select("researcher_id", "work_id")
        .dropDuplicates()
      val mappedPairs = Phase6Algorithms.materializeBoundary(
        mappedPairCandidates
          .join(
            validAuthorshipEndpoints.select(
              col("researcher_id").alias("auth_a"),
              col("work_id").alias("auth_work_a")
            ),
            col("researcher_a") === col("auth_a") && col("work_id") === col("auth_work_a"),
            "inner"
          )
          .join(
            validAuthorshipEndpoints.select(
              col("researcher_id").alias("auth_b"),
              col("work_id").alias("auth_work_b")
            ),
            col("researcher_b") === col("auth_b") && col("work_id") === col("auth_work_b"),
            "inner"
          )
          .drop("auth_a", "auth_work_a", "auth_b", "auth_work_b"),
        cfg
      )

      val mentionLabels = rawAuthorMentions
        .unionByName(rawProfiles)
        .dropDuplicates("mention_id")
      val observedAuthorMentions = rawObservations
        .select(col("mention_id").alias("observed_mention_id"))
        .dropDuplicates()
      val researcherNodes = researcherLineageNodes(
        researcherMapping,
        mentionLabels,
        observedAuthorMentions
      )
      val allResearcherNodes = researcherNodes
      val population = Phase6Algorithms.materializeBoundary(
        allResearcherNodes.select("researcher_id").dropDuplicates(),
        cfg
      )
      val workObservations = works.select(
        "work_id",
        "native_work_id",
        "title",
        "year",
        "venue_id",
        "source_record_id",
        "source_run_id",
        "topic_ids",
        "institution_ids"
      )
      val workRowsForAggregate = workObservations
        .withColumn("topic_json", to_json(col("topic_ids")))
        .withColumn("institution_json", to_json(col("institution_ids")))
      val worksOutput = workRowsForAggregate
        .filter(col("work_id").isNotNull)
        .groupBy("work_id")
        .agg(
          min("native_work_id").alias("native_work_id"),
          min("title").alias("title"),
          min("year").alias("year"),
          min("venue_id").alias("venue_id"),
          min("source_record_id").alias("source_record_id"),
          min("topic_json").alias("topic_json"),
          min("institution_json").alias("institution_json")
        )
        .withColumn("topic_ids", from_json(col("topic_json"), ArrayType(StringType)))
        .withColumn("institution_ids", from_json(col("institution_json"), ArrayType(StringType)))
        .drop("topic_json", "institution_json")
      val workYearConflicts = workObservations
        .filter(col("work_id").isNotNull && col("year").isNotNull)
        .groupBy("work_id")
        .agg(countDistinct("year").alias("known_year_count"))
        .filter(col("known_year_count") > 1)
        .withColumn("conflict_type", lit("work-year-conflict"))
        .withColumn("policy", lit("earliest-known-year-selected"))
      val rawTopics = Phase6IO.nativeTopics(spark, nativeRoot)
      val rawInstitutions = Phase6IO.nativeInstitutions(spark, nativeRoot)
      val topics = rawTopics.filter(col("topic_id").isNotNull).dropDuplicates("topic_id")
      val institutions = rawInstitutions
        .filter(col("institution_id").isNotNull)
        .dropDuplicates("institution_id")
      val venues = Phase6IO.nativeVenues(spark, nativeRoot)
      val rawSourceViolations = Seq(
        Phase6Integrity.tag(
          rawWorks.filter(col("native_work_id").isNull),
          "Work",
          "missing-work-id",
          col("native_work_id"),
          lit(null),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawObservations.filter(col("mention_id").isNull),
          "Authorship",
          "missing-mention-id",
          col("mention_id"),
          col("native_work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawObservations.filter(col("native_work_id").isNull),
          "Authorship",
          "missing-work-id",
          col("mention_id"),
          col("native_work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawObservations
            .filter(col("native_work_id").isNotNull)
            .join(validNativeWorkIds, Seq("native_work_id"), "left_anti"),
          "Authorship",
          "unknown-native-work",
          col("mention_id"),
          col("native_work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawPairs.filter(col("mention_a").isNull || col("mention_b").isNull),
          "PairCandidate",
          "missing-pair-endpoint",
          col("mention_a"),
          col("mention_b"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawPairs.filter(col("native_work_id").isNull),
          "PairCandidate",
          "missing-work-id",
          col("mention_a"),
          col("native_work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawPairs
            .filter(col("mention_a").isNotNull)
            .join(pairResearchersA, Seq("mention_a"), "left")
            .filter(col("researcher_a").isNull),
          "PairCandidate",
          "unknown-researcher-a",
          col("mention_a"),
          col("mention_b"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawPairs
            .filter(col("mention_b").isNotNull)
            .join(pairResearchersB, Seq("mention_b"), "left")
            .filter(col("researcher_b").isNull),
          "PairCandidate",
          "unknown-researcher-b",
          col("mention_b"),
          col("mention_a"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawPairs
            .filter(col("native_work_id").isNotNull)
            .join(validNativeWorkIds, Seq("native_work_id"), "left_anti"),
          "PairCandidate",
          "unknown-native-work",
          col("native_work_id"),
          col("mention_a"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          mappedPairCandidates
            .join(
              validAuthorshipEndpoints.select(
                col("researcher_id").alias("auth_a"),
                col("work_id").alias("auth_work_a")
              ),
              col("researcher_a") === col("auth_a") && col("work_id") === col("auth_work_a"),
              "left_anti"
            ),
          "PairCandidate",
          "missing-authorship-endpoint-a",
          col("researcher_a"),
          col("work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          mappedPairCandidates
            .join(
              validAuthorshipEndpoints.select(
                col("researcher_id").alias("auth_b"),
                col("work_id").alias("auth_work_b")
              ),
              col("researcher_b") === col("auth_b") && col("work_id") === col("auth_work_b"),
              "left_anti"
            ),
          "PairCandidate",
          "missing-authorship-endpoint-b",
          col("researcher_b"),
          col("work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          observationOutput.filter(col("researcher_id").isNull),
          "Authorship",
          "unmapped-researcher",
          col("mention_id"),
          col("work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          observationOutput.filter(col("work_id").isNull),
          "Authorship",
          "unmapped-work",
          col("mention_id"),
          col("work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          observationOutput
            .filter(col("work_id").isNotNull)
            .join(worksOutput.select("work_id"), Seq("work_id"), "left_anti"),
          "Authorship",
          "unknown-canonical-work",
          col("work_id"),
          col("researcher_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          workObservations
            .select(
              col("work_id"),
              col("source_record_id"),
              explode(col("topic_ids")).alias("reference_id")
            )
            .join(
              topics.select(col("topic_id").alias("known_id")),
              col("reference_id") === col("known_id"),
              "left_anti"
            ),
          "Topic",
          "unknown-topic-reference",
          col("reference_id"),
          col("work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          workObservations
            .select(
              col("work_id"),
              col("source_record_id"),
              explode(col("institution_ids")).alias("reference_id")
            )
            .join(
              institutions.select(col("institution_id").alias("known_id")),
              col("reference_id") === col("known_id"),
              "left_anti"
            ),
          "Institution",
          "unknown-institution-reference",
          col("reference_id"),
          col("work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawTopics.filter(col("topic_id").isNull),
          "Topic",
          "missing-topic-id",
          col("topic_id"),
          lit(null),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          rawInstitutions.filter(col("institution_id").isNull),
          "Institution",
          "missing-institution-id",
          col("institution_id"),
          lit(null),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        ),
        Phase6Integrity.tag(
          workObservations
            .filter(col("venue_id").isNotNull)
            .join(
              venues.select(col("venue_id").alias("known_id")),
              col("venue_id") === col("known_id"),
              "left_anti"
            ),
          "Venue",
          "unknown-venue-reference",
          col("venue_id"),
          col("work_id"),
          col("source_record_id"),
          nativeRoot,
          cfg.runId
        )
      ).reduce(_.unionByName(_))

      val perWindow = cfg.effectiveWindows.map { window =>
        val evidence = Phase6Algorithms.mappedPairEvidence(mappedPairs, cfg, window)
        val edges = Phase6Algorithms.edgesFromEvidence(evidence, cfg)
        val metrics = Phase6Algorithms.researcherMetrics(
          authorships,
          worksOutput,
          edges,
          population,
          cfg,
          window
        )
        val (components0, componentsConverged, componentIterations) =
          Phase6Algorithms.connectedComponents(population, edges, cfg)
        val componentSizes = components0
          .groupBy("component_id")
          .agg(countDistinct("researcher_id").alias("component_size"))
        val components = components0
          .join(componentSizes, Seq("component_id"))
          .withColumn("converged", lit(componentsConverged))
          .withColumn("iterations", lit(componentIterations))
          .withColumn("window_label", lit(window.label))
          .withColumn("window_start", lit(window.startYear))
          .withColumn("window_end", lit(window.endYear))
          .withColumn("run_id", lit(cfg.runId))
        val (communities0, communitiesConverged, communityIterations) =
          Phase6Queries.labelPropagation(population, edges, cfg)
        val communities = communities0
          .withColumn("window_label", lit(window.label))
          .withColumn("window_start", lit(window.startYear))
          .withColumn("window_end", lit(window.endYear))
          .withColumn("window_end", lit(window.endYear))
          .withColumn("run_id", lit(cfg.runId))
        val communityEdges = Phase6Queries.communityEdges(edges, communities)
        val participation = withWindowMetadata(
          population
            .join(Phase6Algorithms.participation(edges, communities), Seq("researcher_id"), "left")
            .na
            .fill(0L, Seq("degree", "distinct_neighbor_communities", "cross_community_degree"))
            .na
            .fill(0.0, Seq("participation_coefficient")),
          window,
          cfg
        )
        val (coreness, corenessConverged, corenessIterations) =
          Phase6Algorithms.exactCoreness(population, edges, cfg)
        val corenessWithMetadata = withWindowMetadata(coreness, window, cfg)
        WindowResult(
          edges,
          evidence,
          metrics,
          components,
          communities,
          communityEdges,
          participation,
          corenessWithMetadata,
          componentsConverged,
          componentIterations,
          communitiesConverged,
          communityIterations,
          corenessConverged,
          corenessIterations
        )
      }
      requireConvergedCommunityClosure(
        cfg.effectiveWindows.zip(perWindow).map { case (window, result) =>
          (window.label, result.communitiesConverged, result.communityIterations)
        }
      )
      val edges = perWindow.map(_.edges).reduce(_.unionByName(_));
      val evidence = perWindow.map(_.evidence).reduce(_.unionByName(_));
      val metrics = perWindow.map(_.metrics).reduce(_.unionByName(_))
      val components = perWindow.map(_.components).reduce(_.unionByName(_));
      val communities = perWindow.map(_.communities).reduce(_.unionByName(_));
      val communityEdges = perWindow.map(_.communityEdges).reduce(_.unionByName(_))
      val participation =
        perWindow.map(_.participation).reduce(_.unionByName(_, allowMissingColumns = true));
      val coreness = perWindow.map(_.coreness).reduce(_.unionByName(_, allowMissingColumns = true))
      val maximumTeams = cfg.effectiveWindows
        .map(w => Phase6Algorithms.maximumTeamEvidence(authorships, worksOutput, cfg, w))
        .reduce(_.unionByName(_))
      val metricFrames =
        cfg.effectiveWindows.map(window => windowMetricFrame(metrics, participation, window.label))
      val queryJson = json.obj.get("selectedQueries").map(_.arr.toVector).getOrElse(Vector.empty)
      val paths =
        if (queryJson.isEmpty)
          cfg.effectiveWindows
            .map(window =>
              spark
                .range(0)
                .select(
                  lit(null).cast("string").alias("source_id"),
                  lit(null).cast("string").alias("target_id"),
                  lit(null).cast("string").alias("status"),
                  lit(null).cast("int").alias("hops"),
                  lit(null).cast("array<string>").alias("path_researchers"),
                  lit(null).cast("array<string>").alias("path_work_ids"),
                  lit(null).cast("long").alias("frontier_rows"),
                  lit(cfg.runId).alias("run_id"),
                  lit(window.label).alias("window_label"),
                  lit(window.startYear).alias("window_start"),
                  lit(window.endYear).alias("window_end")
                )
            )
            .reduce(_.unionByName(_))
        else
          cfg.effectiveWindows
            .flatMap(window =>
              queryJson.map(q =>
                Phase6Queries
                  .selectedPairBfsWithEvidence(
                    population,
                    evidence.filter(col("window_label") === window.label),
                    q("source").str,
                    q("target").str,
                    cfg
                  )
                  .withColumn("window_label", lit(window.label))
                  .withColumn("window_start", lit(window.startYear))
                  .withColumn("window_end", lit(window.endYear))
              )
            )
            .reduce(_.unionByName(_))
      val overlaps =
        if (cfg.effectiveWindows.size < 2)
          spark
            .range(0)
            .select(
              lit(null).cast("string").alias("previous_community_id"),
              lit(null).cast("string").alias("current_community_id"),
              lit(null).cast("long").alias("intersection_count"),
              lit(null).cast("long").alias("previous_size"),
              lit(null).cast("long").alias("current_size"),
              lit(null).cast("long").alias("union_size"),
              lit(null).cast("double").alias("membership_jaccard"),
              lit(null).cast("string").alias("previous_window"),
              lit(null).cast("string").alias("current_window")
            )
        else
          cfg.effectiveWindows
            .sliding(2)
            .map { pair =>
              Phase6Queries.temporalCommunityOverlap(
                communities.filter(col("window_label") === pair.head.label),
                communities.filter(col("window_label") === pair.last.label),
                pair.head.label,
                pair.last.label
              )
            }
            .reduce(_.unionByName(_))
      val componentOverlaps =
        if (cfg.effectiveWindows.size < 2)
          spark
            .range(0)
            .select(
              lit(null).cast("string").alias("previous_community_id"),
              lit(null).cast("string").alias("current_community_id"),
              lit(null).cast("long").alias("intersection_count"),
              lit(null).cast("long").alias("previous_size"),
              lit(null).cast("long").alias("current_size"),
              lit(null).cast("long").alias("union_size"),
              lit(null).cast("double").alias("membership_jaccard"),
              lit(null).cast("string").alias("previous_window"),
              lit(null).cast("string").alias("current_window")
            )
        else
          cfg.effectiveWindows
            .sliding(2)
            .map { pair =>
              Phase6Queries.temporalCommunityOverlap(
                components
                  .filter(col("window_label") === pair.head.label)
                  .select(col("researcher_id"), col("component_id").alias("community_id")),
                components
                  .filter(col("window_label") === pair.last.label)
                  .select(col("researcher_id"), col("component_id").alias("community_id")),
                pair.head.label,
                pair.last.label
              )
            }
            .reduce(_.unionByName(_))
      val metricDeltas =
        if (cfg.effectiveWindows.size < 2)
          Phase6Queries.temporalMetricDeltas(
            metricFrames.head.limit(0),
            metricFrames.head.limit(0),
            "",
            ""
          )
        else
          cfg.effectiveWindows
            .sliding(2)
            .map { pair =>
              Phase6Queries.temporalMetricDeltas(
                metricFrames(cfg.effectiveWindows.indexOf(pair.head)),
                metricFrames(cfg.effectiveWindows.indexOf(pair.last)),
                pair.head.label,
                pair.last.label
              )
            }
            .reduce(_.unionByName(_))
      val semantic =
        semanticSummaries(worksOutput, topics, communities, paths, metrics, cfg)
      val duplicateOccurrences = resolution.select("duplicateOccurrences").first().get(0) match {
        case null => 0L; case n: Number => n.longValue()
      }
      val decisionCounts = decisions
        .groupBy("status", "entity_type")
        .count()
        .withColumn("metric", concat(lit("decision:"), col("status"), lit(":"), col("entity_type")))
        .select(col("metric"), col("count").cast("long").alias("value"))
      val violationCounts = rawSourceViolations
        .groupBy("entity_type", "reason")
        .count()
        .withColumn(
          "metric",
          concat(lit("violation:"), col("entity_type"), lit(":"), col("reason"))
        )
        .select(col("metric"), col("count").cast("long").alias("value"))
      val duplicateCount = spark
        .range(1)
        .select(
          lit("duplicate_occurrences").alias("metric"),
          lit(duplicateOccurrences).alias("value")
        )
      val sourceValidation = decisionCounts
        .unionByName(violationCounts)
        .unionByName(duplicateCount)
        .withColumn("source", lit(resolutionPath))
        .withColumn("run_id", lit(cfg.runId))
      val allNodes = allResearcherNodes
        .select(
          col("researcher_id").alias("node_id"),
          lit("Researcher").alias("node_type"),
          col("label"),
          col("native_identity").alias("source_record_id")
        )
        .unionByName(
          worksOutput.select(
            col("work_id").alias("node_id"),
            lit("Work").alias("node_type"),
            col("title").alias("label"),
            col("source_record_id")
          ),
          allowMissingColumns = true
        )
        .unionByName(
          topics.select(
            col("topic_id").alias("node_id"),
            lit("Topic").alias("node_type"),
            col("label"),
            col("source_record_id")
          ),
          allowMissingColumns = true
        )
        .unionByName(
          institutions.select(
            col("institution_id").alias("node_id"),
            lit("Institution").alias("node_type"),
            col("name").alias("label"),
            col("source_record_id")
          ),
          allowMissingColumns = true
        )
        .unionByName(
          venues.select(
            col("venue_id").alias("node_id"),
            lit("Venue").alias("node_type"),
            col("name").alias("label"),
            col("source_record_id")
          ),
          allowMissingColumns = true
        )
        .groupBy("node_id", "node_type")
        .agg(min("label").alias("label"), min("source_record_id").alias("source_record_id"))
        .withColumn("run_id", lit(cfg.runId))
        .withColumn("source_snapshot", lit(cfg.sourceSnapshot))
        .withColumn("policy_version", lit(cfg.policyVersion))
      val baseRelations = Map(
        "nodes" -> allNodes,
        "researchers" -> allResearcherNodes,
        "works" -> worksOutput,
        "work-observations" -> workObservations,
        "work-year-conflicts" -> workYearConflicts,
        "topics" -> topics,
        "institutions" -> institutions,
        "venues" -> venues,
        "authorships" -> authorships,
        "authorship-observations" -> observationOutput,
        "resolution-decisions" -> decisions,
        "pair-candidates" -> mappedPairs,
        "edges" -> edges,
        "edge-evidence" -> evidence,
        "metrics" -> metrics,
        "maximum-team-evidence" -> maximumTeams,
        "components" -> components,
        "communities" -> communities,
        "community-edges" -> communityEdges,
        "participation" -> participation,
        "coreness" -> coreness,
        "temporal-community-overlap" -> overlaps,
        "temporal-component-overlap" -> componentOverlaps,
        "temporal-metric-deltas" -> metricDeltas,
        "paths" -> paths,
        "semantic-summaries" -> semantic,
        "source-validation" -> sourceValidation,
        "source-integrity-violations" -> rawSourceViolations
      )
      val cachedRelations = baseRelations.map { case (name, df) =>
        name -> df.persist(StorageLevel.MEMORY_AND_DISK)
      }
      try {
        val loadManifests = Phase6IO.writeLoadManifest(spark, outputRoot, cfg, cachedRelations)
        val relations = cachedRelations +
          ("load-manifests" -> loadManifests.persist(StorageLevel.MEMORY_AND_DISK))
        try {
          relations.foreach { case (name, df) =>
            nativeEvidence.foreach(_.begin(s"write:$name"))
            try
              Phase6IO.writePartitioned(
                df,
                outputRoot,
                name,
                if (Set("edges", "metrics", "components", "communities").contains(name))
                  Seq("window_label")
                else Seq.empty
              )
            finally nativeEvidence.foreach(_.finish(s"write:$name", df, s"$outputRoot/$name"))
          }
          nativeEvidence.foreach(_.begin("manifest-counts-and-publication"))
          Phase6IO.writeManifest(
            spark,
            outputRoot,
            cfg,
            relations,
            Map(
              "components" -> perWindow.forall(_.componentsConverged),
              "communities" -> perWindow.forall(_.communitiesConverged),
              "coreness" -> perWindow.forall(_.corenessConverged)
            )
          )
          nativeEvidence.foreach(
            _.finish("manifest-counts-and-publication", null, s"$outputRoot/manifests/run.json")
          )
          nativeEvidence.foreach(_.publish(spark, outputRoot, relations))
        } finally {
          loadManifests.unpersist(blocking = false)
        }
      } finally {
        cachedRelations.values.foreach(_.unpersist(blocking = false))
      }
    } catch {
      case t: Throwable =>
        nativeEvidence.foreach(_.failed(t))
        nativeEvidence.foreach { evidence =>
          try evidence.publishFailure(spark, outputRoot)
          catch {
            case publication: Throwable =>
              System.err.println(
                s"Native execution evidence unavailable: ${publication.getClass.getName}: ${Option(publication.getMessage).getOrElse("")}"
              )
          }
        }
        System.err.println(
          s"Phase 6 failed: ${t.getClass.getName}: ${Option(t.getMessage).getOrElse("")}"
        )
        t.printStackTrace(System.err)
        throw t
    } finally spark.stop()
  }
}
