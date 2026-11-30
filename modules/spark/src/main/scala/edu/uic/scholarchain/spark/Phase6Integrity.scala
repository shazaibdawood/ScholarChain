package edu.uic.scholarchain.spark

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.lit

/** Explicit source-integrity evidence retained beside Phase 6 analytics. */
object Phase6Integrity {
  val columns = Seq(
    "validation_type",
    "entity_type",
    "reference_id",
    "related_id",
    "reason",
    "source_record_id",
    "source",
    "run_id"
  )

  def empty(spark: SparkSession): DataFrame =
    spark
      .range(0)
      .select(
        lit(null).cast("string").alias("validation_type"),
        lit(null).cast("string").alias("entity_type"),
        lit(null).cast("string").alias("reference_id"),
        lit(null).cast("string").alias("related_id"),
        lit(null).cast("string").alias("reason"),
        lit(null).cast("string").alias("source_record_id"),
        lit(null).cast("string").alias("source"),
        lit(null).cast("string").alias("run_id")
      )

  def tag(
      rows: DataFrame,
      entityType: String,
      reason: String,
      reference: Column,
      related: Column,
      sourceRecord: Column,
      source: String,
      runId: String
  ): DataFrame =
    rows.select(
      lit("integrity").alias("validation_type"),
      lit(entityType).alias("entity_type"),
      reference.cast("string").alias("reference_id"),
      related.cast("string").alias("related_id"),
      lit(reason).alias("reason"),
      sourceRecord.cast("string").alias("source_record_id"),
      lit(source).alias("source"),
      lit(runId).alias("run_id")
    )
}
