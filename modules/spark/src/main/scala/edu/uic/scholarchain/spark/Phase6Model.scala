package edu.uic.scholarchain.spark

/** A fixed, inclusive temporal window. Community comparisons use member overlap, never the numeric
  * value of a window-local community label.
  */
final case class Phase6Window(label: String, startYear: Int, endYear: Int) {
  require(label.trim.nonEmpty && startYear <= endYear, "invalid Phase 6 window")
}

/** Phase 6 configuration is intentionally local to the Spark module. */
final case class Phase6Config(
    startYear: Int,
    endYear: Int,
    missingYearPolicy: String = "exclude-temporal-retain-lineage",
    maxComponentIterations: Int = 100,
    maxCommunityIterations: Int = 20,
    maxKCoreIterations: Int = 100,
    maxPathHops: Int = 8,
    maxFrontierRows: Long = 1000000L,
    maxEvidencePerEdge: Int = 32,
    partitions: Int = 32,
    runId: String = "run-00000000-0000-4000-8000-000000000001",
    sourceSnapshot: String = "unknown",
    policyVersion: String = "unknown",
    checkpointDir: Option[String] = None,
    windows: Vector[Phase6Window] = Vector.empty,
    sourceHash: String = "unavailable",
    resolutionHash: String = "unavailable",
    policyHash: String = "unavailable",
    codeHash: String = "unavailable",
    buildHash: String = "unavailable"
) {
  require(startYear <= endYear, "startYear must be <= endYear")
  require(edu.uic.scholarchain.core.Identifiers.validRun(runId), "runId must be a valid UUID v4")
  require(maxComponentIterations > 0 && maxCommunityIterations > 0)
  require(maxKCoreIterations > 0 && maxPathHops >= 0 && maxFrontierRows > 0)
  require(maxEvidencePerEdge > 0 && partitions > 0)
  require(
    effectiveWindows.map(_.label).distinct.size == effectiveWindows.size,
    "window labels must be unique"
  )

  def effectiveWindows: Vector[Phase6Window] =
    if (windows.nonEmpty) windows else Vector(Phase6Window("primary", startYear, endYear))
}

final case class Phase6RunSummary(
    runId: String,
    windows: String,
    sourceSnapshot: String,
    policyVersion: String,
    outputRoot: String,
    counts: Map[String, Long],
    convergence: Map[String, Boolean],
    schemas: Map[String, String]
)

object Phase6Schemas {
  val nodes = Seq(
    "node_id",
    "node_type",
    "label",
    "source_record_id",
    "run_id",
    "source_snapshot",
    "policy_version"
  )
  val researcher = Seq(
    "researcher_id",
    "label",
    "native_identity",
    "is_profile_only",
    "status",
    "decision_run_id",
    "decision_policy_version",
    "decision_provenance_ref"
  )
  val work = Seq(
    "work_id",
    "native_work_id",
    "title",
    "year",
    "venue_id",
    "source_record_id",
    "topic_ids",
    "institution_ids"
  )
  val topic = Seq("topic_id", "label", "source_record_id")
  val institution = Seq("institution_id", "name", "country_code", "source_record_id")
  val venue = Seq("venue_id", "name", "source_record_id")
  val authorshipObservation = Seq(
    "mention_id",
    "work_id",
    "native_work_id",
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
  val authorship = Seq("work_id", "researcher_id")
  val edges = Seq(
    "researcher_a",
    "researcher_b",
    "joint_publication_count",
    "first_year",
    "last_year",
    "supporting_work_pointer",
    "window_label",
    "window_start",
    "window_end",
    "run_id"
  )
  val edgeEvidence = Seq(
    "evidence_id",
    "researcher_a",
    "researcher_b",
    "work_id",
    "year",
    "window_label",
    "window_start",
    "window_end",
    "run_id"
  )
  val metrics = Seq(
    "researcher_id",
    "P_r",
    "C_r",
    "T_r",
    "A_r",
    "M_r",
    "W_r",
    "publication_count",
    "distinct_coauthor_count",
    "total_coauthor_occurrences",
    "average_coauthors_per_paper",
    "maximum_coauthors_on_one_paper",
    "maximum_team_size",
    "maximum_team_work_pointer",
    "weighted_degree",
    "window_label",
    "window_start",
    "window_end",
    "run_id"
  )
  val components = Seq(
    "researcher_id",
    "component_id",
    "component_size",
    "converged",
    "iterations",
    "window_label",
    "window_start",
    "window_end",
    "run_id"
  )
  val communities = Seq(
    "researcher_id",
    "community_id",
    "community_size",
    "converged",
    "iterations",
    "validity_status",
    "schedule_passes",
    "window_label",
    "window_start",
    "window_end",
    "run_id"
  )
  val paths = Seq(
    "source_id",
    "target_id",
    "status",
    "hops",
    "path_researchers",
    "path_work_ids",
    "frontier_rows",
    "run_id"
  )
}
