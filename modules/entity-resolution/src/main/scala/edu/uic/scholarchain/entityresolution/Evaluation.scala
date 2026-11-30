package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import upickle.default.*

/** A human receipt for one reviewed pair.  Machine output is never a valid label. */
@upickle.implicits.serializeDefaults(true)
final case class HumanLabel(
    pairId: String,
    entityType: MatchEntityType,
    sourceId: String,
    targetId: String,
    label: String,
    rationale: Option[String],
    annotator: String,
    labelVersion: String,
    annotationDate: String = "",
    importStatus: String = "reviewed",
    receiptVersion: String = "human-label-receipt-v1"
) derives ReadWriter {
  require(pairId.nonEmpty && sourceId.nonEmpty && targetId.nonEmpty && sourceId != targetId)
  require(Set("same", "different", "insufficient", "ambiguous").contains(label.toLowerCase))
  require(
    annotator.trim.nonEmpty && !Set("machine", "model", "system", "llm").contains(
      annotator.toLowerCase
    )
  )
  require(labelVersion.trim.nonEmpty && receiptVersion.trim.nonEmpty)
}

final case class ConfusionMatrix(
    tp: Int = 0,
    fp: Int = 0,
    fn: Int = 0,
    tn: Int = 0,
    unresolved: Int = 0,
    conflict: Int = 0,
    abstain: Int = 0
) derives upickle.default.ReadWriter {
  def denominator: Int = tp + fp + fn + tn + unresolved + conflict + abstain
  def decided: Int = tp + fp + fn + tn
}

@upickle.implicits.serializeDefaults(true)
final case class EvaluationMetrics(
    precision: Option[Double],
    recall: Option[Double],
    f1: Option[Double],
    confusion: ConfusionMatrix,
    coverage: Double,
    unresolvedRate: Double,
    conflictRate: Double = 0d,
    abstentionRate: Double = 0d,
    insufficient: Int = 0,
    humanReviewed: Int = 0,
    denominator: Int = 0,
    undefinedReason: Option[String] = None,
    entityType: MatchEntityType = MatchEntityType.Work,
    path: String = "all"
) derives upickle.default.ReadWriter

final case class EvaluationSplit(
    development: Vector[HumanLabel],
    finalEvaluation: Vector[HumanLabel]
) derives upickle.default.ReadWriter
final case class GoldSetGate(
    eligible: Boolean,
    reviewedCount: Int,
    workCount: Int,
    researcherCount: Int,
    reason: String
) derives upickle.default.ReadWriter
@upickle.implicits.serializeDefaults(true)
final case class SensitivityPoint(
    threshold: Double,
    metrics: EvaluationMetrics,
    acceptedThreshold: Double,
    rejectedThreshold: Double,
    identicalToBaseline: Boolean = false
) derives upickle.default.ReadWriter
@upickle.implicits.serializeDefaults(true)
final case class EvaluationError(
    pairId: String,
    sourceId: String,
    targetId: String,
    truth: String,
    prediction: String,
    reasonCodes: Vector[String],
    features: Map[String, Double],
    originalSourceId: Option[String] = None,
    originalTargetId: Option[String] = None
) derives upickle.default.ReadWriter
final case class TypedDecision(
    pairId: String,
    entityType: MatchEntityType,
    decision: MatchDecision,
    originalSourceId: Option[String] = None,
    originalTargetId: Option[String] = None
) derives upickle.default.ReadWriter
@upickle.implicits.serializeDefaults(true)
final case class EvaluationReport(
    category: MatchEntityType,
    all: EvaluationMetrics,
    byPath: Map[String, EvaluationMetrics],
    unattributed: Int,
    fallbackBuckets: Map[String, Int],
    uniquePairs: Int,
    skippedRows: Int,
    errorCount: Int,
    errorExamples: Vector[(String, String)],
    falsePositiveCount: Int = 0,
    falseNegativeCount: Int = 0,
    falsePositiveExamples: Vector[EvaluationError] = Vector.empty,
    falseNegativeExamples: Vector[EvaluationError] = Vector.empty,
    uncertaintyCount: Int = 0,
    inventoryCount: Int = 0,
    reviewedSubsetCount: Int = 0,
    unreviewedInventoryCount: Int = 0,
    duplicateDecisionCount: Int = 0,
    inventoryByPath: Map[String, Int] = Map.empty,
    reviewedByPath: Map[String, Int] = Map.empty,
    unreviewedByPath: Map[String, Int] = Map.empty,
    schemaVersion: String = "evaluation-report-v2",
    missingReviewedPredictionCount: Int = 0,
    reviewedMatchedCount: Int = 0,
    reviewedFallbackBuckets: Map[String, Int] = Map.empty,
    inventoryByOutcome: Map[String, Int] = Map.empty,
    reviewedByOutcome: Map[String, Int] = Map.empty
) derives upickle.default.ReadWriter

/** Evaluation only: it consumes frozen decisions and human receipts and never tunes them. */
object Evaluation {
  val Paths: Set[String] =
    Set("exact-identifier", "deterministic-bibliographic", "probabilistic", "llm-adjudicated")

  private def pair(a: String, b: String): (String, String) = Normalization.pair(a, b)
  private def labelKey(l: HumanLabel): (MatchEntityType, String, String) = {
    val (a, b) = pair(l.sourceId, l.targetId); (l.entityType, a, b)
  }
  private def decisionKey(d: MatchDecision): (String, String) = pair(d.sourceId, d.targetId)

  /** Join category only through the frozen packet's typed pair membership. */
  def typedJoin(
      packetDecisions: Vector[PacketDecision],
      packet: Map[String, PacketMembership]
  ): Either[String, Vector[TypedDecision]] = {
    val unknown = packetDecisions.map(_.pairId).filterNot(packet.contains).distinct
    if (unknown.nonEmpty) Left("decision-pair-not-in-frozen-packet:" + unknown.mkString(","))
    else {
      val malformed = packetDecisions
        .filter(pd =>
          pd.sourceId != pd.decisionRecord.sourceId || pd.targetId != pd.decisionRecord.targetId
        )
        .map(_.pairId)
        .distinct
      if (malformed.nonEmpty) Left("decision-record-id-mismatch:" + malformed.mkString(","))
      else
        Right(packetDecisions.map { pd =>
          val m = packet(pd.pairId)
          TypedDecision(pd.pairId, m.entityType, pd.decisionRecord, Some(m.leftId), Some(m.rightId))
        })
    }
  }

  /** Reject contradictory receipts and silently collapse only exact/reversed duplicates. */
  def validateLabels(labels: Seq[HumanLabel]): Either[String, Vector[HumanLabel]] = {
    val grouped = labels.toVector.groupBy(labelKey)
    val conflicts = grouped.collect {
      case (k, xs) if xs.map(_.label.toLowerCase).distinct.size > 1 => k
    }
    if (conflicts.nonEmpty) Left("conflicting-human-labels:" + conflicts.mkString(","))
    else
      Right(
        grouped.values
          .map(_.sortBy(x => (x.labelVersion, x.pairId)).head)
          .toVector
          .sortBy(x => x.pairId)
      )
  }

  /** Import is deliberately strict: only human receipts can enter the gold set. */
  def importLabels(labels: Seq[HumanLabel]): Either[String, Vector[HumanLabel]] =
    if (
      labels
        .exists(l => !Set("reviewed", "accepted", "verified").contains(l.importStatus.toLowerCase))
    )
      Left("label-receipt-not-reviewed")
    else if (
      labels.exists(l => l.annotator.toLowerCase == "machine" || l.annotator.toLowerCase == "model")
    )
      Left("machine-labels-cannot-be-promoted")
    else validateLabels(labels)

  /** The professor gate is a reportable check; it never fabricates missing receipts. */
  def finalHoldoutGate(labels: Seq[HumanLabel]): GoldSetGate = {
    val reviewed = importLabels(labels).toOption.getOrElse(Vector.empty)
    val work = reviewed.count(_.entityType == MatchEntityType.Work)
    val researcher = reviewed.count(_.entityType == MatchEntityType.Researcher)
    val receiptComplete = reviewed.forall(l =>
      l.annotationDate.trim.nonEmpty && l.rationale.exists(
        _.trim.nonEmpty
      ) && l.receiptVersion.trim.nonEmpty
    )
    val ok = reviewed.size >= 200 && work > 0 && researcher > 0 && receiptComplete
    GoldSetGate(
      ok,
      reviewed.size,
      work,
      researcher,
      if (ok) "eligible" else "requires-human-reviewed-final-holdout"
    )
  }

  private def pathOf(d: MatchDecision): Option[String] =
    d.reasonCodes
      .collectFirst { case x if x.startsWith("path:") => x.drop(5).toLowerCase }
      .map {
        case "exact" | "exact-id" | "exact-identifier"       => "exact-identifier"
        case "bibliographic" | "deterministic-bibliographic" => "deterministic-bibliographic"
        case "llm" | "llm-adjudication" | "llm-adjudicated"  => "llm-adjudicated"
        case x                                               => x
      }

  /** Computes conditional binary metrics. Unresolved, conflict and abstain are retained in the
    * denominator and reported separately; they are never FP/FN.
    */
  def metrics(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType,
      path: String
  ): EvaluationMetrics = {
    val canonical =
      validateLabels(labels).fold(msg => throw IllegalArgumentException(msg), identity)
    val pathName = path.toLowerCase
    val selected = canonical.filter(_.entityType == entityType)
    val allDecisionGroups = decisions.groupBy(decisionKey)
    val allDecisionConflicts = allDecisionGroups.collect {
      case (k, xs) if xs.map(d => (d.decision, pathOf(d))).distinct.size > 1 => k
    }
    if (allDecisionConflicts.nonEmpty)
      throw IllegalArgumentException(
        "conflicting-decisions-for-pair:" + allDecisionConflicts.mkString(",")
      )
    val filteredDecisions = decisions.filter(d => pathName == "all" || pathOf(d).contains(pathName))
    val ds = filteredDecisions.groupBy(decisionKey)
    val rows: Vector[(HumanLabel, Option[MatchDecision])] = selected.flatMap { l =>
      val prediction = ds.get(pair(l.sourceId, l.targetId)).flatMap(deterministicDecision)
      if (pathName == "all" || prediction.nonEmpty) Some(l -> prediction) else None
    }
    var cm = ConfusionMatrix(); var insufficient = 0
    rows.foreach { case (l, maybeDecision) =>
      val truth = l.label.toLowerCase
      if (truth == "insufficient" || truth == "ambiguous") { insufficient += 1 }
      else
        maybeDecision match {
          case None => cm = cm.copy(unresolved = cm.unresolved + 1)
          case Some(d) if d.reasonCodes.exists(_.toLowerCase.contains("abstain")) =>
            cm = cm.copy(abstain = cm.abstain + 1)
          case Some(d) =>
            d.decision match {
              case MatchOutcome.Accepted if truth == "same" => cm = cm.copy(tp = cm.tp + 1)
              case MatchOutcome.Accepted                    => cm = cm.copy(fp = cm.fp + 1)
              case MatchOutcome.Rejected if truth == "same" => cm = cm.copy(fn = cm.fn + 1)
              case MatchOutcome.Rejected                    => cm = cm.copy(tn = cm.tn + 1)
              case MatchOutcome.Unresolved => cm = cm.copy(unresolved = cm.unresolved + 1)
              case MatchOutcome.Conflict   => cm = cm.copy(conflict = cm.conflict + 1)
            }
        }
    }
    val binary = cm.denominator
    val p = if (cm.tp + cm.fp > 0) Some(cm.tp.toDouble / (cm.tp + cm.fp)) else None
    val r = if (cm.tp + cm.fn > 0) Some(cm.tp.toDouble / (cm.tp + cm.fn)) else None
    val f =
      if (cm.tp == 0 && cm.fp + cm.fn > 0) Some(0d)
      else
        (p, r) match {
          case (Some(x), Some(y)) if x + y > 0 => Some(2d * x * y / (x + y))
          case (Some(_), Some(_))              => Some(0d)
          case _                               => None
        }
    val reason = if (binary == 0) Some("no-binary-human-labels") else None
    EvaluationMetrics(
      p,
      r,
      f,
      cm,
      if (binary == 0) 0d else cm.decided.toDouble / binary,
      if (binary == 0) 0d else cm.unresolved.toDouble / binary,
      if (binary == 0) 0d else cm.conflict.toDouble / binary,
      if (binary == 0) 0d else cm.abstain.toDouble / binary,
      insufficient,
      rows.size,
      binary,
      reason,
      entityType,
      pathName
    )
  }

  def metricsByPath(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType
  ): Map[String, EvaluationMetrics] =
    Paths.map(path => path -> metrics(labels, decisions, entityType, path)).toMap

  /** Reports a predeclared threshold grid; it never selects a threshold using labels. */
  def sensitivity(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType,
      path: String,
      thresholds: Vector[Double]
  ): Vector[SensitivityPoint] =
    sensitivityGrid(
      labels,
      decisions,
      entityType,
      path,
      thresholds.map(t => (t, ResolutionPolicy().rejectedThreshold))
    )

  /** Explicit acceptance/rejection grid. The production baseline is always included by callers. */
  def sensitivityGrid(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType,
      path: String,
      grid: Vector[(Double, Double)]
  ): Vector[SensitivityPoint] = {
    val selectedKeys = labels.filter(_.entityType == entityType).map(labelKey).toSet
    val scopedDecisions = decisions.filter(d =>
      selectedKeys.contains((entityType, decisionKey(d)._1, decisionKey(d)._2))
    )
    grid.distinct.sortBy { case (accept, reject) => (-accept, -reject) }.map {
      case (accept, reject) =>
        require(accept >= 0d && accept <= 1d && reject >= 0d && reject <= 1d && reject < accept)
        val adjusted = scopedDecisions.map { d =>
          val sourceMissing = d.features.getOrElse("source_context_missing", 0d) > 0d || d.features
            .getOrElse("unresolved_flag", 0d) > 0d || d.features.getOrElse(
            "eligibility_flag",
            1d
          ) <= 0d || d.reasonCodes.exists(_.toLowerCase.contains("source-missing"))
          val abstain = d.reasonCodes.exists(_.toLowerCase.contains("abstain"))
          val terminal = sourceMissing || abstain || pathOf(d).exists(p =>
            Set("exact-identifier", "deterministic-bibliographic", "llm-adjudicated").contains(p)
          ) || d.decision == MatchOutcome.Conflict
          val outcome =
            if (terminal) d.decision
            else if (d.features.get("policy_score").getOrElse(d.confidence) >= accept)
              MatchOutcome.Accepted
            else if (d.features.get("policy_score").getOrElse(d.confidence) <= reject)
              MatchOutcome.Rejected
            else MatchOutcome.Unresolved
          d.copy(decision = outcome)
        }
        val same = adjusted.map(_.decision) == scopedDecisions.map(_.decision)
        SensitivityPoint(accept, metrics(labels, adjusted, entityType, path), accept, reject, same)
    }
  }

  /** Returns observed binary errors, capped only after establishing the actual count. */
  def errorRows(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType,
      path: String
  ): Vector[(HumanLabel, MatchDecision)] = {
    errorRowsAll(labels, decisions, entityType, path)
  }

  def errorRowsAll(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType,
      path: String
  ): Vector[(HumanLabel, MatchDecision)] = {
    validateDecisionGroups(decisions)
    val canonical =
      validateLabels(labels).fold(msg => throw IllegalArgumentException(msg), identity)
    val ds = decisions
      .filter(d => path.toLowerCase == "all" || pathOf(d).contains(path.toLowerCase))
      .groupBy(decisionKey)
    canonical.filter(_.entityType == entityType).flatMap { l =>
      ds.get(pair(l.sourceId, l.targetId))
        .flatMap(deterministicDecision)
        .filter { d =>
          !d.reasonCodes.exists(_.toLowerCase.contains("abstain")) &&
          ((l.label.toLowerCase == "same" && d.decision == MatchOutcome.Rejected) ||
            (l.label.toLowerCase == "different" && d.decision == MatchOutcome.Accepted))
        }
        .map(l -> _)
    }
  }

  private def deterministicDecision(xs: Vector[MatchDecision]): Option[MatchDecision] =
    xs.sortBy(d =>
      (
        d.runId,
        d.policyVersion,
        d.confidence,
        d.reasonCodes.mkString("|"),
        d.features.toVector.sortBy(_._1).mkString("|"),
        d.provenance.sourceRecordId
      )
    ).lastOption

  private def validateDecisionGroups(decisions: Vector[MatchDecision]): Unit = {
    val conflicts = decisions.groupBy(decisionKey).collect {
      case (k, xs) if xs.map(d => (d.decision, pathOf(d))).distinct.size > 1 => k
    }
    if (conflicts.nonEmpty)
      throw IllegalArgumentException("conflicting-decisions-for-pair:" + conflicts.mkString(","))
  }

  private def fallbackBucket(d: MatchDecision): String =
    if (d.decision == MatchOutcome.Conflict) "conflict"
    else if (d.reasonCodes.exists(_.toLowerCase.contains("abstain"))) "abstain"
    else if (d.decision == MatchOutcome.Unresolved) "unresolved"
    else "unattributed"

  private def canonicalTyped(
      typed: Vector[TypedDecision]
  ): Either[String, (Vector[TypedDecision], Int)] = {
    val grouped = typed.groupBy(t => (t.entityType, pair(t.decision.sourceId, t.decision.targetId)))
    val conflicts = grouped.collect {
      case (k, xs)
          if xs
            .map(x => (x.decision.decision, x.decision.reasonCodes.mkString("|")))
            .distinct
            .size > 1 =>
        k
    }
    if (conflicts.nonEmpty) Left("conflicting-typed-decisions:" + conflicts.mkString(","))
    else {
      val canonical = grouped.toVector.sortBy(_._1.toString).flatMap { case (_, raw) =>
        val xs = raw.sortBy(_.pairId)
        deterministicDecision(xs.map(_.decision)).flatMap(d => xs.find(_.decision == d))
      }
      Right((canonical.sortBy(_.pairId), typed.size - canonical.size))
    }
  }

  private def reportCategory(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType,
      skippedRows: Int = 0
  ): EvaluationReport = {
    val canonicalLabels = validateLabels(labels)
      .fold(msg => throw IllegalArgumentException(msg), identity)
      .filter(_.entityType == entityType)
    validateDecisionGroups(decisions)
    val all = metrics(canonicalLabels, decisions, entityType, "all")
    val byPath = metricsByPath(canonicalLabels, decisions, entityType)
    val unattributed = decisions.count(d => pathOf(d).forall(p => !Paths.contains(p)))
    val fallbackBuckets = decisions
      .filter(d => pathOf(d).forall(p => !Paths.contains(p)))
      .groupBy(fallbackBucket)
      .view
      .mapValues(_.size)
      .toMap
    val pairs = decisions.map(d => Normalization.pair(d.sourceId, d.targetId)).distinct.size
    val errors = errorRowsAll(labels, decisions, entityType, "all")
    val fp = errors.filter { case (l, d) =>
      l.label.toLowerCase == "different" && d.decision == MatchOutcome.Accepted
    }
    val fn = errors.filter { case (l, d) =>
      l.label.toLowerCase == "same" && d.decision == MatchOutcome.Rejected
    }
    def errorRow(l: HumanLabel, d: MatchDecision) = EvaluationError(
      l.pairId,
      l.sourceId,
      l.targetId,
      l.label,
      d.decision.toString,
      d.reasonCodes,
      d.features
    )
    val uncertainty =
      all.confusion.unresolved + all.confusion.conflict + all.confusion.abstain + all.insufficient
    val inventoryByPath = decisions
      .groupBy(d => pathOf(d).filter(Paths.contains).getOrElse("fallback"))
      .view
      .mapValues(_.size)
      .toMap
    val decisionMap = decisions.groupBy(decisionKey)
    val reviewedPairs = canonicalLabels.flatMap(l =>
      decisionMap.get(pair(l.sourceId, l.targetId)).flatMap(deterministicDecision).map(l -> _)
    )
    val reviewedMatched = reviewedPairs.size
    val reviewedMissing = canonicalLabels.size - reviewedMatched
    val reviewedByPath = reviewedPairs
      .groupBy { case (_, d) => pathOf(d).filter(Paths.contains).getOrElse("fallback") }
      .view
      .mapValues(_.size)
      .toMap
      .updated("missing-prediction", reviewedMissing)
    EvaluationReport(
      entityType,
      all,
      byPath,
      unattributed,
      fallbackBuckets,
      pairs,
      skippedRows,
      errors.size,
      (fp.take(10) ++ fn.take(10)).map { case (l, d) => (l.pairId, d.decision.toString) },
      fp.size,
      fn.size,
      fp.take(10).map { case (l, d) => errorRow(l, d) },
      fn.take(10).map { case (l, d) => errorRow(l, d) },
      uncertainty,
      inventoryCount = decisions.size,
      reviewedSubsetCount = all.humanReviewed,
      unreviewedInventoryCount = math.max(0, decisions.size - reviewedMatched),
      inventoryByPath = inventoryByPath,
      reviewedByPath = reviewedByPath,
      unreviewedByPath =
        inventoryByPath.map { case (k, v) => k -> math.max(0, v - reviewedByPath.getOrElse(k, 0)) },
      missingReviewedPredictionCount = reviewedMissing,
      reviewedMatchedCount = reviewedMatched,
      reviewedFallbackBuckets = reviewedPairs
        .collect { case (_, d) if pathOf(d).forall(p => !Paths.contains(p)) => d }
        .groupBy(fallbackBucket)
        .view
        .mapValues(_.size)
        .toMap
        .updated("missing-prediction", reviewedMissing),
      inventoryByOutcome =
        decisions.groupBy(_.decision.toString.toLowerCase).view.mapValues(_.size).toMap,
      reviewedByOutcome = reviewedPairs
        .map(_._2)
        .groupBy(_.decision.toString.toLowerCase)
        .view
        .mapValues(_.size)
        .toMap
    )
  }

  /** Legacy wrapper: callers without typed inventory receive reviewed-scope accounting only. */
  def report(
      labels: Vector[HumanLabel],
      decisions: Vector[MatchDecision],
      entityType: MatchEntityType,
      skippedRows: Int = 0
  ): EvaluationReport = {
    val keys = labels.filter(_.entityType == entityType).map(labelKey).toSet
    val scoped =
      decisions.filter(d => keys.contains((entityType, decisionKey(d)._1, decisionKey(d)._2)))
    validateDecisionGroups(scoped)
    val deduped = scoped.groupBy(decisionKey).toVector.sortBy(_._1.toString).flatMap {
      case (_, ds) => deterministicDecision(ds)
    }
    reportCategory(labels, deduped, entityType, skippedRows)
  }

  /** Category-aware report; every decision is joined by packet pairId and typed category. */
  def reportTyped(
      labels: Vector[HumanLabel],
      typed: Vector[TypedDecision],
      entityType: MatchEntityType,
      skippedRows: Int = 0
  ): EvaluationReport = {
    val categoryInput = typed.filter(_.entityType == entityType)
    val (canonical, duplicateCount) = canonicalTyped(categoryInput) match {
      case Left(error)  => throw IllegalArgumentException(error)
      case Right(value) => value
    }
    val category = canonical
    val report0 = reportCategory(labels, category.map(_.decision), entityType, skippedRows)
    val originals = category.map(t => pair(t.decision.sourceId, t.decision.targetId) -> t).toMap
    def withOriginal(e: EvaluationError): EvaluationError =
      originals
        .get(pair(e.sourceId, e.targetId))
        .fold(e)(t =>
          e.copy(originalSourceId = t.originalSourceId, originalTargetId = t.originalTargetId)
        )
    report0.copy(
      inventoryCount = category.size,
      duplicateDecisionCount = duplicateCount,
      falsePositiveExamples = report0.falsePositiveExamples.map(withOriginal),
      falseNegativeExamples = report0.falseNegativeExamples.map(withOriginal)
    )
  }

  /** Deterministic entity-component split. Labels never influence component construction. */
  def split(labels: Vector[HumanLabel], finalFraction: Double = 0.2): EvaluationSplit = {
    require(finalFraction >= 0d && finalFraction <= 1d)
    val canonical =
      validateLabels(labels).fold(msg => throw IllegalArgumentException(msg), identity)
    val parent = scala.collection.mutable.Map.empty[String, String]
    def find(x: String): String = {
      parent.getOrElseUpdate(x, x);
      if (parent(x) == x) x else { parent(x) = find(parent(x)); parent(x) }
    }
    def union(a: String, b: String): Unit = {
      val x = find(a); val y = find(b); if (x != y) parent(x) = y
    }
    canonical.foreach(l => { union(l.sourceId, l.targetId) })
    val components = canonical.groupBy(l => find(l.sourceId)).toVector.sortBy(_._1)
    val target = math.round(canonical.size * finalFraction).toInt
    val selected = scala.collection.mutable.Set.empty[String]; var count = 0
    components.reverseIterator.foreach { case (root, xs) =>
      if (count < target) { selected += root; count += xs.size }
    }
    EvaluationSplit(
      canonical.filterNot(l => selected.contains(find(l.sourceId))),
      canonical.filter(l => selected.contains(find(l.sourceId)))
    )
  }
}
