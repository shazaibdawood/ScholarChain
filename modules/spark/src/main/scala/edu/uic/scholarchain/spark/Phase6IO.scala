package edu.uic.scholarchain.spark

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.security.MessageDigest
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.hadoop.util.VersionInfo
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}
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
import org.apache.spark.sql.functions.{
  array,
  coalesce,
  col,
  concat,
  countDistinct,
  lit,
  lower,
  min,
  sha2,
  split,
  struct,
  trim,
  when
}
import scala.jdk.CollectionConverters.*
import scala.collection.mutable.ArrayBuffer
import ujson.{Arr, Obj, Value}

/** Native Hadoop readers and safe, partitioned Phase 6 output writers. */
object Phase6IO {
  private val emptyProvenance = StructType(
    Seq(StructField("sourceRecordId", StringType), StructField("runId", StringType))
  )
  private val emptyMention = StructType(
    Seq(
      StructField("mentionId", StringType),
      StructField("displayName", StringType),
      StructField("provenance", emptyProvenance)
    )
  )
  private def emptyNative(spark: SparkSession, kind: String): DataFrame = {
    val schema = kind match {
      case "profile" =>
        StructType(
          Seq(StructField("mention", emptyMention), StructField("provenance", emptyProvenance))
        )
      case "topic" =>
        StructType(
          Seq(
            StructField("topicId", StringType),
            StructField("label", StringType),
            StructField("provenance", emptyProvenance)
          )
        )
      case "institution" =>
        StructType(
          Seq(
            StructField("institutionId", StringType),
            StructField("name", StringType),
            StructField("countryCode", StringType),
            StructField("provenance", emptyProvenance)
          )
        )
      case "metadata" =>
        StructType(
          Seq(
            StructField("venue", StringType),
            StructField("workId", StringType),
            StructField("provenance", emptyProvenance)
          )
        )
      case "author-mention" =>
        StructType(
          Seq(
            StructField("mentionId", StringType),
            StructField("displayName", StringType),
            StructField("provenance", emptyProvenance)
          )
        )
      case other => throw new IllegalArgumentException(s"missing required native relation: $other")
    }
    spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
  }

  private def readOptionalNativeGraphExport(
      spark: SparkSession,
      root: String,
      kind: String
  ): DataFrame = {
    val path = new HadoopPath(s"$root/kind=$kind")
    val fs = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    if (fs.exists(path)) readNativeGraphExport(spark, root, kind) else emptyNative(spark, kind)
  }

  /** Stable SHA-256 for a file or recursively for a directory (relative names included). */
  def sha256Path(path: String): String = sha256Path(path, new Configuration())

  def sha256Path(path: String, conf: Configuration): String = {
    val local = try Some(Paths.get(path))
    catch { case _: RuntimeException => None }
    if (local.exists(p => Files.exists(p)) && !path.contains("://")) {
      val root = local.get
      val digest = MessageDigest.getInstance("SHA-256")
      val files =
        if (Files.isRegularFile(root)) Seq(root)
        else
          Files
            .walk(root)
            .iterator()
            .asScala
            .filter(Files.isRegularFile(_))
            .toSeq
            .sortBy(_.toString)
      files.foreach { file =>
        digest.update(root.relativize(file).toString.getBytes(StandardCharsets.UTF_8))
        val in = Files.newInputStream(file)
        try {
          val buffer = new Array[Byte](65536); var n = in.read(buffer)
          while (n >= 0) { if (n > 0) digest.update(buffer, 0, n); n = in.read(buffer) }
        } finally in.close()
      }
      digest.digest().map(b => f"$b%02x").mkString
    } else {
      try {
        val root = new HadoopPath(path); val fs = root.getFileSystem(conf)
        if (!fs.exists(root)) "unavailable"
        else {
          val digest = MessageDigest.getInstance("SHA-256")
          val rootStatus = fs.getFileStatus(root)
          val statuses =
            if (rootStatus.isFile) Seq(rootStatus)
            else {
              val found = ArrayBuffer.empty[org.apache.hadoop.fs.FileStatus];
              val iterator = fs.listFiles(root, true)
              while (iterator.hasNext) found += iterator.next()
              found.toSeq.sortBy(_.getPath.toString)
            }
          statuses.foreach { status =>
            digest.update(status.getPath.toString.getBytes(StandardCharsets.UTF_8))
            val in = fs.open(status.getPath)
            try {
              val buffer = new Array[Byte](65536); var n = in.read(buffer)
              while (n >= 0) { if (n > 0) digest.update(buffer, 0, n); n = in.read(buffer) }
            } finally in.close()
          }
          digest.digest().map(b => f"$b%02x").mkString
        }
      } catch { case _: RuntimeException => "unavailable" }
    }
  }

  private def writeBytes(path: String, bytes: Array[Byte], conf: Configuration): Unit = {
    val local = try Some(Paths.get(path))
    catch { case _: RuntimeException => None }
    if (local.exists(p => p.getParent != null) && !path.contains("://")) {
      val localPath = local.get
      Files.createDirectories(localPath.getParent)
      Files.write(localPath, bytes)
    } else {
      val target = new HadoopPath(path)
      val fs = target.getFileSystem(conf)
      val out = fs.create(target, true)
      try out.write(bytes)
      finally out.close()
    }
  }

  /** Publish optional native execution evidence once, without replacing an existing artifact. */
  private[spark] def writeNativeExecution(spark: SparkSession, root: String, json: String): Unit = {
    val bytes = json.getBytes(StandardCharsets.UTF_8)
    require(bytes.length <= 1048576, "native execution evidence exceeds 1 MiB")
    val path = s"$root/manifests/native-execution.json"
    val target = new HadoopPath(path)
    val fs = target.getFileSystem(spark.sparkContext.hadoopConfiguration)
    require(
      fs.mkdirs(target.getParent) || fs.exists(target.getParent),
      s"cannot create evidence directory: ${target.getParent}"
    )
    require(!fs.exists(target), s"native execution evidence already exists: $path")
    val out = fs.create(target, false)
    try out.write(bytes)
    finally out.close()
  }

  def readNativeTsv(
      spark: SparkSession,
      path: String,
      columns: Seq[String],
      gzip: Boolean = false
  ): DataFrame = {
    val reader =
      spark.read.option("sep", "\t").option("header", "false").option("inferSchema", "false")
    val raw = if (gzip) reader.option("compression", "gzip").csv(path) else reader.csv(path)
    require(
      raw.columns.length == columns.length,
      s"native TSV column count ${raw.columns.length} != ${columns.length}"
    )
    raw.toDF(columns*)
  }

  def readResolutionOutput(spark: SparkSession, path: String): DataFrame = {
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
    val schema = StructType(
      Seq("accepted", "rejected", "unresolved", "conflicts").map(name =>
        StructField(name, ArrayType(decision), nullable = true)
      ) :+ StructField("duplicateOccurrences", LongType, nullable = true)
    )
    spark.read.schema(schema).option("multiLine", "true").json(path)
  }

  def readNativeGraphExport(spark: SparkSession, root: String, kind: String): DataFrame = {
    val localPartPaths =
      try {
        val kindPath = Paths.get(root).resolve(s"kind=$kind")
        if (Files.isDirectory(kindPath)) {
          val stream = Files.list(kindPath)
          try {
            stream
              .iterator()
              .asScala
              .filter(path =>
                Files.isRegularFile(path) && path.getFileName.toString.startsWith("part-")
              )
              .toSeq
              .sortBy(_.toString)
              .map(_.toString)
          } finally stream.close()
        } else Seq.empty
      } catch { case _: RuntimeException => Seq.empty }
    val reader = spark.read.option("multiLine", "false")
    if (localPartPaths.nonEmpty) reader.json(localPartPaths*)
    else reader.json(s"$root/kind=$kind/part-*")
  }

  def nativeAuthorPapers(spark: SparkSession, root: String): DataFrame = {
    val raw = readNativeGraphExport(spark, root, "author-paper")
    raw
      .select(
        col("mentionId").alias("mention_id"),
        col("workId").alias("native_work_id"),
        col("workId").alias("work_id"),
        col("authorPosition").alias("author_position"),
        col("year"),
        col("provenance.sourceRecordId").alias("source_record_id"),
        col("provenance.sourceRecordId").alias("provenance_ref"),
        col("provenance.runId").alias("source_run_id")
      )
  }

  def nativePairCandidates(spark: SparkSession, root: String): DataFrame = {
    val raw = readNativeGraphExport(spark, root, "pair-candidate")
    raw
      .select(
        col("mentionA").alias("mention_a"),
        col("mentionB").alias("mention_b"),
        col("workId").alias("native_work_id"),
        col("year"),
        col("authorPositionA").alias("author_position_a"),
        col("authorPositionB").alias("author_position_b"),
        col("provenance.sourceRecordId").alias("source_record_id"),
        col("provenance.runId").alias("source_run_id")
      )
  }

  def nativeWorks(spark: SparkSession, root: String): DataFrame = {
    val raw = readNativeGraphExport(spark, root, "work")
    raw
      .select(
        col("workId").alias("native_work_id"),
        col("workId").alias("work_id"),
        col("title"),
        col("year"),
        col("venueId").alias("venue_id"),
        col("sourceRecordId").alias("record_source_record_id"),
        col("provenance.sourceRecordId").alias("source_record_id"),
        col("topicIds").alias("topic_ids"),
        col("institutionIds").alias("institution_ids"),
        col("provenance.runId").alias("source_run_id")
      )
      .withColumn(
        "topic_ids",
        when(col("topic_ids").isNull, array().cast("array<string>")).otherwise(col("topic_ids"))
      )
      .withColumn(
        "institution_ids",
        when(col("institution_ids").isNull, array().cast("array<string>"))
          .otherwise(col("institution_ids"))
      )
  }

  def nativeAuthorMentions(spark: SparkSession, root: String): DataFrame = {
    val raw = readOptionalNativeGraphExport(spark, root, "author-mention")
    raw
      .select(
        col("mentionId").alias("mention_id"),
        col("displayName").alias("label"),
        col("provenance.sourceRecordId").alias("source_record_id"),
        col("provenance.runId").alias("source_run_id")
      )
  }

  def nativeProfiles(spark: SparkSession, root: String): DataFrame = {
    val raw = readOptionalNativeGraphExport(spark, root, "profile")
    raw
      .select(
        col("mention.mentionId").alias("mention_id"),
        col("mention.displayName").alias("label"),
        col("provenance.sourceRecordId").alias("source_record_id"),
        col("provenance.runId").alias("source_run_id")
      )
  }

  def nativeTopics(spark: SparkSession, root: String): DataFrame =
    readOptionalNativeGraphExport(spark, root, "topic")
      .select(
        col("topicId").alias("topic_id"),
        col("label"),
        col("provenance.sourceRecordId").alias("source_record_id")
      )

  def nativeInstitutions(spark: SparkSession, root: String): DataFrame =
    readOptionalNativeGraphExport(spark, root, "institution")
      .select(
        col("institutionId").alias("institution_id"),
        col("name"),
        col("countryCode").alias("country_code"),
        col("provenance.sourceRecordId").alias("source_record_id")
      )

  def nativeVenues(spark: SparkSession, root: String): DataFrame = {
    val workVenues = nativeWorks(spark, root)
      .filter(col("venue_id").isNotNull)
      .select(
        col("native_work_id").alias("work_id"),
        col("venue_id"),
        col("source_record_id").alias("work_source_record_id")
      )
    val metadata = readOptionalNativeGraphExport(spark, root, "metadata")
      .select(
        col("workId").alias("work_id"),
        trim(col("venue")).alias("name"),
        col("provenance.sourceRecordId").alias("metadata_source_record_id")
      )
    nativeVenueRelation(workVenues, metadata)
  }

  /** Preserve Phase 4 venue IDs; metadata supplies labels/provenance but never identity. */
  private[spark] def nativeVenueRelation(workVenues: DataFrame, metadata: DataFrame): DataFrame = {
    val labeledMetadata = metadata.filter(col("name").isNotNull && col("name") =!= "")
    val work = workVenues.alias("work")
    val meta = labeledMetadata.alias("meta")
    val exact = work
      .join(
        meta,
        col("work.work_id") === col("meta.work_id") &&
          col("work.work_source_record_id") === col("meta.metadata_source_record_id"),
        "inner"
      )
      .select(
        col("work.venue_id"),
        col("meta.name"),
        col("meta.metadata_source_record_id").alias("source_record_id")
      )
    val unambiguousByWork = labeledMetadata
      .groupBy("work_id")
      .agg(countDistinct("metadata_source_record_id").alias("metadata_source_count"))
      .withColumnRenamed("work_id", "metadata_work_id")
      .filter(col("metadata_source_count") === 1L)
    val fallback = work
      .join(meta, col("work.work_id") === col("meta.work_id"), "inner")
      .join(unambiguousByWork, col("work.work_id") === col("metadata_work_id"), "inner")
      .select(
        col("work.venue_id"),
        col("meta.name"),
        coalesce(col("meta.metadata_source_record_id"), col("work.work_source_record_id"))
          .alias("source_record_id")
      )
    exact
      .unionByName(fallback)
      .groupBy("venue_id")
      .agg(min(struct(col("name"), col("source_record_id"))).alias("metadata"))
      .select(
        col("venue_id"),
        col("metadata.name").alias("name"),
        col("metadata.source_record_id").alias("source_record_id")
      )
  }

  def writePartitioned(
      df: DataFrame,
      root: String,
      relation: String,
      partitions: Seq[String]
  ): Unit = {
    val out = s"$root/$relation"
    val writer = df.write.mode(SaveMode.ErrorIfExists)
    if (partitions.nonEmpty) writer.partitionBy(partitions*).parquet(out) else writer.parquet(out)
  }

  /** Manifest serialization uses ujson so schema/provenance strings are escaped safely. */
  def writeManifest(
      spark: SparkSession,
      root: String,
      cfg: Phase6Config,
      relations: Map[String, DataFrame],
      convergence: Map[String, Boolean] = Map.empty
  ): String = {
    val relationRows = relations.toSeq.sortBy(_._1).map { case (name, df) =>
      Obj(
        "relation" -> name,
        "count" -> df.count(),
        "observedDataFramePartitions" -> df.rdd.getNumPartitions,
        "location" -> s"$root/$name",
        "schema" -> ujson.read(df.schema.json),
        "provenance" -> Obj(
          "runId" -> cfg.runId,
          "sourceSnapshot" -> cfg.sourceSnapshot,
          "policyVersion" -> cfg.policyVersion
        )
      )
    }
    val windows = Arr.from(
      cfg.effectiveWindows.map(w =>
        Obj("label" -> w.label, "start" -> w.startYear, "end" -> w.endYear)
      )
    )
    val hashes = Obj(
      "sourceHash" -> cfg.sourceHash,
      "resolutionHash" -> cfg.resolutionHash,
      "policyHash" -> cfg.policyHash,
      "codeHash" -> cfg.codeHash,
      "buildHash" -> cfg.buildHash
    )
    val algorithmParameters = Obj(
      "componentIterations" -> cfg.maxComponentIterations,
      "communityIterations" -> cfg.maxCommunityIterations,
      "kCoreIterations" -> cfg.maxKCoreIterations,
      "pathMaxHops" -> cfg.maxPathHops,
      "pathMaxFrontierRows" -> cfg.maxFrontierRows,
      "requestedPartitions" -> cfg.partitions,
      "edgeEvidence" -> Obj(
        "complete" -> true,
        "maxEvidencePerEdge" -> cfg.maxEvidencePerEdge,
        "truncation" -> false
      ),
      "labelPropagation" -> Obj(
        "method" -> "strict-improvement-independent-set-LPA",
        "votes" -> "unweighted-neighbor-votes",
        "schedule" -> "deterministic-maximal-distributed-greedy-independent-set-from-eligible-local-minima",
        "schedulePasses" -> "outer-label-propagation-rounds",
        "tieBreak" -> "strictly-greater-vote-required; equal-maxima-retain-current-label; community-id-ascending-winner-order",
        "seed" -> "output-tag-only; not-random; does-not-affect-scheduling",
        "validityPolicy" -> "fail-closed-on-schedule-invalid-or-iteration-exhaustion-before-no-eligible-vertex"
      ),
      "kCore" -> Obj(
        "method" -> "exact-distributed-peeling"
      )
    )
    val runtime = runtimeMetadata(spark)
    val checkpoint = Obj(
      "strategy" -> cfg.checkpointDir.map(_ => "reliable-checkpoint").getOrElse("local-checkpoint"),
      "path" -> cfg.checkpointDir.getOrElse("")
    )
    val json = Obj(
      "runId" -> cfg.runId,
      "sourceSnapshot" -> cfg.sourceSnapshot,
      "policyVersion" -> cfg.policyVersion,
      "windowPolicy" -> "inclusive",
      "missingYearPolicy" -> cfg.missingYearPolicy,
      "windows" -> windows,
      "hashes" -> hashes,
      "algorithmParameters" -> algorithmParameters,
      "checkpoint" -> checkpoint,
      "runtime" -> runtime,
      "convergence" -> Obj.from(convergence.toSeq.map { case (k, v) => k -> ujson.Bool(v) }),
      "relations" -> Arr.from(relationRows)
    )
    val path = s"$root/manifests/run.json"
    writeBytes(
      path,
      ujson.write(json, indent = 2).getBytes(StandardCharsets.UTF_8),
      spark.sparkContext.hadoopConfiguration
    )
    path
  }

  /** Whitelisted runtime facts only; typed SQL settings use Spark's registered defaults. */
  private[spark] def runtimeMetadata(spark: SparkSession): Obj = Obj(
    "sparkVersion" -> SPARK_VERSION,
    "hadoopVersion" -> VersionInfo.getVersion,
    "javaVersion" -> System.getProperty("java.version"),
    "master" -> spark.sparkContext.master,
    "defaultParallelism" -> spark.sparkContext.defaultParallelism,
    "sqlShufflePartitions" -> spark.conf.get("spark.sql.shuffle.partitions"),
    "sqlAdaptiveExecutionEnabled" -> spark.conf.get("spark.sql.adaptive.enabled"),
    "sqlAdaptiveCoalescePartitionsEnabled" -> spark.conf.get(
      "spark.sql.adaptive.coalescePartitions.enabled"
    ),
    "maxMemoryBytes" -> Runtime.getRuntime.maxMemory,
    "availableProcessors" -> Runtime.getRuntime.availableProcessors
  )

  def writeLoadManifest(
      spark: SparkSession,
      root: String,
      cfg: Phase6Config,
      relations: Map[String, DataFrame]
  ): DataFrame = {
    val destinations = Map(
      "neptune" -> Set(
        "nodes",
        "researchers",
        "works",
        "authorships",
        "edges",
        "edge-evidence",
        "components",
        "communities",
        "community-edges",
        "participation",
        "coreness"
      ),
      "dynamodb" -> Set(
        "metrics",
        "maximum-team-evidence",
        "paths",
        "temporal-community-overlap",
        "temporal-component-overlap",
        "temporal-metric-deltas",
        "source-validation"
      ),
      "s3vectors" -> Set("semantic-summaries"),
      "s3" -> Set(
        "nodes",
        "work-observations",
        "work-year-conflicts",
        "authorship-observations",
        "resolution-decisions",
        "pair-candidates",
        "source-integrity-violations",
        "edges",
        "edge-evidence",
        "metrics",
        "components",
        "communities",
        "paths",
        "semantic-summaries"
      )
    )
    val rowCounts = relations.map { case (relation, df) => relation -> df.count() }
    val rows = destinations.toSeq.sortBy(_._1).flatMap { case (destination, relationNames) =>
      relationNames.toSeq.sorted.flatMap { relation =>
        relations.get(relation).map { df =>
          Row(
            destination,
            relation,
            s"$root/$relation",
            rowCounts(relation),
            df.schema.json,
            cfg.runId,
            cfg.sourceSnapshot,
            cfg.policyVersion,
            ujson.write(
              Obj(
                "runId" -> cfg.runId,
                "sourceSnapshot" -> cfg.sourceSnapshot,
                "policyVersion" -> cfg.policyVersion
              )
            )
          )
        }
      }
    }
    val schema = StructType(
      Seq(
        StructField("destination", StringType, nullable = false),
        StructField("relation", StringType, nullable = false),
        StructField("source_location", StringType, nullable = false),
        StructField("row_count", LongType, nullable = false),
        StructField("schema_json", StringType, nullable = false),
        StructField("run_id", StringType, nullable = false),
        StructField("source_snapshot", StringType, nullable = false),
        StructField("policy_version", StringType, nullable = false),
        StructField("provenance_json", StringType, nullable = false)
      )
    )
    spark.createDataFrame(rows.asJava, schema)
  }
}
