package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.{MatchDecision, MatchEntityType}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.util.regex.Pattern
import scala.util.control.NonFatal
import upickle.default.*

/** Frozen, machine-readable membership for a human review packet. */
final case class PacketMembership(
    pairId: String,
    entityType: MatchEntityType,
    leftId: String,
    rightId: String,
    packetVersion: String,
    manifestHash: String,
    split: String = "final_evaluation"
) derives ReadWriter
final case class LabelImportReport(
    labels: Vector[HumanLabel],
    rejectedRows: Vector[String],
    packetVersion: String,
    manifestHash: String,
    finalGate: GoldSetGate,
    rejectedRowsByCategory: Map[MatchEntityType, Int] = Map.empty,
    unattributedRejectedRows: Int = 0
) derives ReadWriter
final case class QualificationInfo(
    excludedPairIds: Set[String],
    reason: String,
    qualificationManifestHash: String
) derives ReadWriter

/** Imports annotations only; it never infers a label from a resolver decision. */
object GoldLabelImporter {
  private def readBounded(path: Path, maxBytes: Long): Option[Array[Byte]] = {
    val in = Files.newInputStream(path)
    try {
      val out = new java.io.ByteArrayOutputStream(math.max(0L, math.min(maxBytes, 8192L)).toInt)
      val buffer = new Array[Byte](8192)
      var total = 0L
      def readLength: Int = {
        val remaining = maxBytes - total
        if (remaining >= buffer.length) buffer.length else math.max(1L, remaining + 1L).toInt
      }
      var n = in.read(buffer, 0, readLength)
      while (n >= 0 && total + n <= maxBytes) {
        out.write(buffer, 0, n)
        total += n
        if (total == maxBytes) {
          val extra = in.read()
          return if (extra < 0) Some(out.toByteArray) else None
        }
        n = in.read(buffer, 0, readLength)
      }
      if (n < 0) Some(out.toByteArray) else None
    } finally in.close()
  }
  private def digest(value: String): String = MessageDigest
    .getInstance("SHA-256")
    .digest(value.getBytes(StandardCharsets.UTF_8))
    .map(b => f"$b%02x")
    .mkString
  private def parseRow(line: String): Vector[String] = {
    val out = scala.collection.mutable.ArrayBuffer.empty[String]; val current = new StringBuilder;
    var quoted = false; var i = 0
    while (i < line.length) {
      val c = line.charAt(i)
      if (c == '"' && quoted && i + 1 < line.length && line.charAt(i + 1) == '"') {
        current.append('"'); i += 1
      } else if (c == '"') quoted = !quoted
      else if (c == ',' && !quoted) { out += current.result(); current.clear() }
      else current.append(c)
      i += 1
    }
    out += current.result(); out.toVector
  }
  private def parseCsv(text: String, maxRows: Int = Int.MaxValue): Vector[Vector[String]] = {
    val rows = scala.collection.mutable.ArrayBuffer.empty[Vector[String]];
    val row = new StringBuilder
    val fields = scala.collection.mutable.ArrayBuffer.empty[String]; var quoted = false; var i = 0
    def finishField(): Unit = { fields += row.result(); row.clear() }
    def finishRow(): Unit = { finishField(); rows += fields.toVector; fields.clear() }
    while (i < text.length) {
      val c = text.charAt(i)
      if (c == '"' && quoted && i + 1 < text.length && text.charAt(i + 1) == '"') {
        row.append('"'); i += 1
      } else if (c == '"') quoted = !quoted
      else if (c == ',' && !quoted) finishField()
      else if ((c == '\n' || c == '\r') && !quoted) {
        if (c == '\r' && i + 1 < text.length && text.charAt(i + 1) == '\n') i += 1
        finishRow()
        if (rows.size > maxRows) return rows.toVector
      } else row.append(c)
      i += 1
    }
    if (row.nonEmpty || fields.nonEmpty) finishRow()
    rows.toVector
  }
  private def entity(value: String): Option[MatchEntityType] = value.trim.toLowerCase match {
    case "work"       => Some(MatchEntityType.Work);
    case "researcher" => Some(MatchEntityType.Researcher); case _ => None
  }
  def loadPacket(
      path: Path,
      expectedManifestHash: String,
      maxBytes: Long = 64L * 1024L * 1024L,
      maxRecords: Int = 10000
  ): Either[String, Map[String, PacketMembership]] = try {
    val bounded = readBounded(path, maxBytes)
    if (bounded.isEmpty) Left("packet-byte-bound-exceeded")
    else {
      val bytes = bounded.get
      val actual = MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"$b%02x").mkString
      if (actual != expectedManifestHash) Left(s"packet-hash-mismatch:$actual")
      else {
        val lines =
          Pattern.compile("\\r?\\n").splitAsStream(new String(bytes, StandardCharsets.UTF_8))
        val rows = scala.collection.mutable.ArrayBuffer.empty[PacketMembership]
        val iterator = lines.iterator()
        try {
          while (iterator.hasNext && rows.size <= maxRecords) {
            val line = iterator.next()
            if (line.trim.nonEmpty) {
              val json = ujson.read(line)
              val category = entity(json("category").str)
                .getOrElse(throw IllegalArgumentException("invalid-category"))
              val split = json.obj
                .get("split")
                .map(_.str)
                .getOrElse(throw IllegalArgumentException("missing-packet-split"))
              if (!Set("final_evaluation", "development").contains(split))
                throw IllegalArgumentException("invalid-packet-split")
              rows += PacketMembership(
                json("pair_id").str,
                category,
                json("left_id").str,
                json("right_id").str,
                "supplied",
                expectedManifestHash,
                split
              )
            }
          }
        } finally lines.close()
        if (rows.size > maxRecords) Left("packet-record-bound-exceeded")
        else {
          val duplicateIds = rows.groupBy(_.pairId).collect { case (id, xs) if xs.size > 1 => id }
          val duplicatePairs =
            rows.groupBy(p => (p.entityType, Normalization.pair(p.leftId, p.rightId))).collect {
              case (key, xs) if xs.size > 1 => key
            }
          if (duplicateIds.nonEmpty)
            Left("duplicate-packet-pair-id:" + duplicateIds.mkString(","))
          else if (duplicatePairs.nonEmpty)
            Left("duplicate-unordered-packet-pair:" + duplicatePairs.mkString(","))
          else Right(rows.map(p => p.pairId -> p).toMap)
        }
      }
    }
  } catch { case NonFatal(e) => Left("packet-import-failed:" + e.getMessage) }
  def loadDecisions(path: Path): Either[String, Vector[PacketDecision]] = try {
    val text = Files.readString(path, StandardCharsets.UTF_8).trim
    val values =
      if (text.startsWith("[")) read[Vector[PacketDecision]](text)
      else
        text
          .split("\\r?\\n")
          .toVector
          .filter(_.trim.nonEmpty)
          .map(line => read[PacketDecision](line))
    val duplicateIds = values.groupBy(_.pairId).collect {
      case (id, xs)
          if xs.map(x => (x.sourceId, x.targetId, x.decisionRecord.decision)).distinct.size > 1 =>
        id
    }
    val duplicateMappedPairs =
      values.groupBy(x => Normalization.pair(x.sourceId, x.targetId)).collect {
        case (pair, xs) if xs.size > 1 => pair
      }
    val mismatchedRecords = values
      .filter(x =>
        x.sourceId != x.decisionRecord.sourceId || x.targetId != x.decisionRecord.targetId
      )
      .map(_.pairId)
      .distinct
    if (mismatchedRecords.nonEmpty)
      Left("packet-decision-record-mismatch:" + mismatchedRecords.mkString(","))
    else if (duplicateIds.nonEmpty)
      Left("conflicting-packet-decisions:" + duplicateIds.mkString(","))
    else if (duplicateMappedPairs.nonEmpty)
      Left("duplicate-mapped-pairs:" + duplicateMappedPairs.mkString(","))
    else Right(values)
  } catch { case NonFatal(e) => Left("decision-import-failed:" + e.getMessage) }
  def loadQualification(
      path: Path,
      expectedPacketHash: String,
      packet: Map[String, PacketMembership]
  ): Either[String, QualificationInfo] = try {
    val qualificationBytes = Files.readAllBytes(path)
    val qualificationHash =
      MessageDigest.getInstance("SHA-256").digest(qualificationBytes).map(b => f"$b%02x").mkString
    val json = ujson.read(new String(qualificationBytes, StandardCharsets.UTF_8)).obj
    if (json.get("packet_pairs_sha256").map(_.str).getOrElse("") != expectedPacketHash)
      Left("qualification-packet-hash-mismatch")
    else {
      val id = json.get("excluded_pair_id").map(_.str).getOrElse("")
      if (id.isEmpty || !packet.contains(id)) Left("qualification-pair-not-in-packet")
      else if (packet(id).leftId != packet(id).rightId) Left("qualification-pair-not-self-anomaly")
      else if (json.get("excluded_pair_id_sha256").map(_.str).getOrElse("") != digest(id))
        Left("qualification-pair-hash-mismatch")
      else
        Right(
          QualificationInfo(
            Set(id),
            json.get("qualification_rule").map(_.str).getOrElse("qualified-exclusion"),
            qualificationHash
          )
        )
    }
  } catch { case NonFatal(e) => Left("qualification-import-failed:" + e.getMessage) }
  def automaticExclusions(packet: Map[String, PacketMembership]): Set[String] =
    packet.values.filter(p => p.leftId == p.rightId).map(_.pairId).toSet
  def importCsv(
      annotationPath: Path,
      packet: Map[String, PacketMembership],
      expectedPacketVersion: String,
      expectedManifestHash: String,
      maxBytes: Long = 64L * 1024L * 1024L,
      maxRows: Int = 10000,
      excludedPairIds: Set[String] = Set.empty
  ): Either[String, LabelImportReport] = try {
    val bounded = readBounded(annotationPath, maxBytes)
    if (bounded.isEmpty) return Left("annotation-byte-bound-exceeded")
    val rows = parseCsv(new String(bounded.get, StandardCharsets.UTF_8), maxRows + 1)
    if (rows.size > maxRows + 1) return Left("annotation-row-bound-exceeded")
    if (rows.isEmpty) Left("empty-annotation-file")
    else {
      val header = rows.head.map(_.trim)
      val required = Vector(
        "pair_id",
        "split",
        "category",
        "left_id",
        "right_id",
        "annotation_status",
        "human_choice",
        "human_rationale",
        "reviewer_identity",
        "reviewed_at"
      )
      val missing = required.filterNot(header.contains)
      if (missing.nonEmpty) Left("missing-columns:" + missing.mkString(","))
      else {
        val index = header.zipWithIndex.toMap;
        val errors = scala.collection.mutable.ArrayBuffer.empty[String]
        val rejectedByCategory =
          scala.collection.mutable.Map.empty[MatchEntityType, Int].withDefaultValue(0)
        var unattributedRejected = 0
        def recordError(id: String, message: String): Unit = {
          errors += message
          packet.get(id).map(_.entityType) match {
            case Some(category) =>
              rejectedByCategory.update(category, rejectedByCategory(category) + 1)
            case None => unattributedRejected += 1
          }
        }
        val labels = rows.tail.zipWithIndex.flatMap { case (row, offset) =>
          if (row.forall(_.trim.isEmpty)) None
          else {
            def col(name: String) = row.lift(index(name)).getOrElse("").trim
            val id = col("pair_id"); val member = packet.get(id);
            val choice = col("human_choice").toLowerCase
            if (excludedPairIds.contains(id)) {
              recordError(id, s"row-${offset + 2}:qualification-excluded")
              None
            } else {
              val label = choice match {
                case "same entity" | "same"                                 => Some("same");
                case "different entity" | "different"                       => Some("different");
                case "insufficient evidence" | "insufficient" | "ambiguous" => Some("insufficient");
                case _                                                      => None
              }
              val valid = for {
                m <- member.toRight("unknown-pair");
                typ <- entity(col("category")).toRight("invalid-category")
                _ <- Either.cond(
                  typ == m.entityType && col("left_id") == m.leftId && col("right_id") == m.rightId,
                  (),
                  "packet-membership-mismatch"
                )
                _ <- Either.cond(
                  Set("reviewed", "verified", "accepted").contains(
                    col("annotation_status").toLowerCase
                  ),
                  (),
                  "status-not-reviewed"
                )
                l <- label.toRight("invalid-human-choice")
                _ <- Either.cond(
                  col("human_rationale").nonEmpty && col("reviewer_identity").nonEmpty && col(
                    "reviewed_at"
                  ).matches("\\d{4}-\\d{2}-\\d{2}.*"),
                  (),
                  "incomplete-human-receipt"
                )
                _ <- Either.cond(
                  m.manifestHash == expectedManifestHash,
                  (),
                  "packet-version-or-manifest-mismatch"
                )
                _ <- Either.cond(
                  col("split") == "final_evaluation" && m.split == "final_evaluation",
                  (),
                  "non-final-evaluation-row"
                )
              } yield HumanLabel(
                id,
                typ,
                col("left_id"),
                col("right_id"),
                l,
                Some(col("human_rationale")),
                col("reviewer_identity"),
                expectedPacketVersion,
                col("reviewed_at"),
                col("annotation_status"),
                "human-label-receipt-v1"
              )
              valid match {
                case Right(value) => Some(value);
                case Left(error)  => recordError(id, s"row-${offset + 2}:$error"); None
              }
            }
          }
        }
        Evaluation
          .importLabels(labels)
          .map(valid =>
            LabelImportReport(
              valid,
              errors.toVector,
              expectedPacketVersion,
              expectedManifestHash,
              Evaluation.finalHoldoutGate(valid),
              rejectedByCategory.toMap,
              unattributedRejected
            )
          )
      }
    }
  } catch { case NonFatal(e) => Left("annotation-import-failed:" + e.getMessage) }
}

/** Local bounded report command. Decisions are joined by the frozen unordered pair only. */
object GoldEvaluationCli {
  def main(args: Array[String]): Unit = {
    def arg(name: String): String = args
      .sliding(2)
      .collectFirst { case Array(`name`, value) => value }
      .getOrElse(throw IllegalArgumentException(s"missing $name"))
    val outputPath = Path.of(arg("--output"))
    if (Files.exists(outputPath))
      throw IllegalArgumentException("refusing-to-overwrite-output:" + outputPath)
    val packet =
      GoldLabelImporter.loadPacket(Path.of(arg("--packet")), arg("--manifest-hash")) match {
        case Left(error)  => throw IllegalArgumentException(error)
        case Right(value) => value
      }
    val packetVersion = arg("--packet-version")
    val packetHash = arg("--manifest-hash")
    val automaticExcluded = GoldLabelImporter.automaticExclusions(packet)
    val qualification = args.sliding(2).collectFirst { case Array("--qualification", value) =>
      Path.of(value)
    } match {
      case Some(path) =>
        GoldLabelImporter.loadQualification(path, packetHash, packet) match {
          case Left(error)  => throw IllegalArgumentException(error)
          case Right(value) => value
        }
      case None => QualificationInfo(Set.empty, "automatic-self-pair-anomaly-exclusion", "")
    }
    val excluded = automaticExcluded ++ qualification.excludedPairIds
    val imported = GoldLabelImporter.importCsv(
      Path.of(arg("--annotations")),
      packet,
      packetVersion,
      packetHash,
      excludedPairIds = excluded
    ) match {
      case Left(error)  => throw IllegalArgumentException(error)
      case Right(value) => value
    }
    val packetDecisions = GoldLabelImporter.loadDecisions(Path.of(arg("--decisions"))) match {
      case Left(error)  => throw IllegalArgumentException(error)
      case Right(value) => value
    }
    val typedDecisions = Evaluation.typedJoin(packetDecisions, packet) match {
      case Left(error)  => throw IllegalArgumentException(error)
      case Right(value) => value
    }
    val decisions = typedDecisions.map(_.decision)
    val workDecisions = typedDecisions.filter(_.entityType == MatchEntityType.Work).map(_.decision)
    val researcherDecisions =
      typedDecisions.filter(_.entityType == MatchEntityType.Researcher).map(_.decision)
    val workInventory = Evaluation.reportTyped(Vector.empty, typedDecisions, MatchEntityType.Work)
    val researcherInventory =
      Evaluation.reportTyped(Vector.empty, typedDecisions, MatchEntityType.Researcher)
    val mappedByPair = packetDecisions.map(d => d.pairId -> d).toMap
    val mappedLabels = imported.labels.flatMap { l =>
      mappedByPair.get(l.pairId).map(d => l.copy(sourceId = d.sourceId, targetId = d.targetId))
    }
    if (mappedLabels.size != imported.labels.size)
      throw IllegalArgumentException("human-label-pair-missing-from-decisions")
    val grid = Vector((0.90, 0.30), (0.85, 0.30), (0.80, 0.30), (0.70, 0.30), (0.60, 0.30))
    val reports =
      if (!imported.finalGate.eligible) ujson.Obj()
      else
        ujson.Obj(
          "work" -> ujson.read(
            write(
              Evaluation
                .reportTyped(
                  mappedLabels,
                  typedDecisions,
                  MatchEntityType.Work,
                  imported.rejectedRowsByCategory.getOrElse(MatchEntityType.Work, 0)
                )
            )
          ),
          "researcher" -> ujson.read(
            write(
              Evaluation.reportTyped(
                mappedLabels,
                typedDecisions,
                MatchEntityType.Researcher,
                imported.rejectedRowsByCategory.getOrElse(MatchEntityType.Researcher, 0)
              )
            )
          )
        )
    val sensitivity =
      if (!imported.finalGate.eligible) ujson.Obj()
      else
        ujson.Obj(
          "work" -> ujson.read(
            write(
              Evaluation
                .sensitivityGrid(mappedLabels, workDecisions, MatchEntityType.Work, "all", grid)
            )
          ),
          "researcher" -> ujson.read(
            write(
              Evaluation
                .sensitivityGrid(
                  mappedLabels,
                  researcherDecisions,
                  MatchEntityType.Researcher,
                  "all",
                  grid
                )
            )
          )
        )
    val summary = ujson.Obj(
      "reviewedCount" -> imported.finalGate.reviewedCount,
      "workCount" -> imported.finalGate.workCount,
      "researcherCount" -> imported.finalGate.researcherCount,
      "eligible" -> imported.finalGate.eligible,
      "reason" -> imported.finalGate.reason,
      "decisionCount" -> decisions.size,
      "predictionInventory" -> ujson.Obj(
        "work" -> ujson.Obj(
          "count" -> workInventory.inventoryCount,
          "uniquePairs" -> workInventory.uniquePairs,
          "byPath" -> ujson.Obj.from(workInventory.inventoryByPath.map { case (k, v) =>
            k -> ujson.Num(v.toDouble)
          })
        ),
        "researcher" -> ujson.Obj(
          "count" -> researcherInventory.inventoryCount,
          "uniquePairs" -> researcherInventory.uniquePairs,
          "byPath" -> ujson.Obj.from(researcherInventory.inventoryByPath.map { case (k, v) =>
            k -> ujson.Num(v.toDouble)
          })
        )
      ),
      "rejectedAnnotationRows" -> imported.rejectedRows.size,
      "rejectedAnnotationRowsByCategory" -> ujson.Obj(
        "work" -> imported.rejectedRowsByCategory.getOrElse(MatchEntityType.Work, 0),
        "researcher" -> imported.rejectedRowsByCategory.getOrElse(MatchEntityType.Researcher, 0),
        "unattributed" -> imported.unattributedRejectedRows
      ),
      "qualificationExcludedCount" -> excluded.size,
      "qualificationExcludedPairIds" -> excluded.toVector.sorted,
      "qualificationReason" -> qualification.reason,
      "qualificationManifestHash" -> qualification.qualificationManifestHash,
      "policyMetadata" -> ujson.Obj(
        "policyVersion" -> ResolutionPolicy().version,
        "featureVersion" -> ResolutionPolicy().featureVersion,
        "acceptedThreshold" -> ResolutionPolicy().acceptedThreshold,
        "rejectedThreshold" -> ResolutionPolicy().rejectedThreshold,
        "terminalRules" -> ujson.Arr(
          "conflict",
          "exact-identifier",
          "deterministic-bibliographic",
          "llm-adjudicated",
          "source-missing",
          "abstain"
        )
      ),
      "metricsByCategory" -> reports,
      "sensitivityGrid" -> grid.map { case (a, r) =>
        ujson.Obj("acceptedThreshold" -> a, "rejectedThreshold" -> r)
      },
      "sensitivityByCategory" -> sensitivity
    )
    Files.writeString(outputPath, summary.render(), StandardCharsets.UTF_8)
    if (!imported.finalGate.eligible) throw IllegalStateException(imported.finalGate.reason)
  }
}
