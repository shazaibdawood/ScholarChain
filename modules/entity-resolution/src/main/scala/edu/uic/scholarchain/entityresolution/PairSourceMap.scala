package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.util.control.NonFatal
import upickle.default.*

/** Source-grounded packet input.  The original pair id is retained for label joins. */
final case class PairMapRecord(
    pairId: String,
    category: MatchEntityType,
    candidate: MatchCandidate,
    originalPairId: String,
    sourceEvidence: Vector[String] = Vector.empty
)
final case class PairMapLoad(records: Vector[PairMapRecord], context: Phase4SourceContext)
final case class PacketDecision(
    pairId: String,
    candidateId: String,
    sourceId: String,
    targetId: String,
    decisionRecord: MatchDecision
) derives ReadWriter

object PairSourceMap {
  private def digest(s: String): String = Identifiers.sha256(Seq(s))
  private def canonical(v: ujson.Value): String = v match {
    case o: ujson.Obj =>
      o.value.toVector
        .sortBy(_._1)
        .map { case (k, x) => s"$k=${canonical(x)}" }
        .mkString("{", "|", "}")
    case a: ujson.Arr => a.value.map(canonical).mkString("[", "|", "]")
    case _            => v.render()
  }
  private def strOpt(e: ujson.Value, key: String): Option[String] =
    e.obj.get(key).flatMap(v => scala.util.Try(v.str).toOption).filter(_.nonEmpty)
  private def sourceOrigin(wrapper: ujson.Value, evidence: ujson.Value): String =
    strOpt(evidence, "source")
      .orElse(strOpt(wrapper, "source"))
      .orElse(strOpt(wrapper, "typed_source_id").flatMap(_.split(':').headOption))
      .getOrElse("packet")
  private def sourceUri(evidence: ujson.Value): Option[String] =
    strOpt(evidence, "sourceUri").orElse(strOpt(evidence, "source_uri"))
  private val forbidden =
    Set("human_decision", "human_label", "human_choice", "human_rationale", "annotation", "status")
  private def containsForbidden(v: ujson.Value): Boolean = v match {
    case o: ujson.Obj =>
      o.value.exists { case (k, x) => forbidden.contains(k) || containsForbidden(x) }
    case a: ujson.Arr => a.value.exists(containsForbidden)
    case _            => false
  }
  private def prov(
      source: String,
      record: String,
      runId: String,
      observedAt: String = "1970-01-01T00:00:00Z",
      uri: Option[String] = None
  ): Provenance = {
    val st = source.toLowerCase(java.util.Locale.ROOT) match {
      case "openalex" | "openalex-author" | "openalex-work" => SourceType.OpenAlex;
      case "orcid"                                          => SourceType.Orcid
      case "crossref" | "crossref-author" | "crossref-work" => SourceType.Crossref;
      case "arxiv"                                          => SourceType.Arxiv
      case "semantic_scholar" | "semantic-scholar"          => SourceType.SemanticScholar
      case "dblp" => SourceType.Dblp; case _ => SourceType.ScholarChain
    }
    Provenance(
      st,
      source,
      record,
      "pair-source-map-v3",
      uri,
      Schema.Current,
      runId,
      if observedAt == "1970-01-01T00:00:00Z" then "phase5-packet-import:missing-retrieved-at"
      else "phase5-packet-import",
      "phase5-provisional-v4",
      Vector.empty,
      observedAt
    )
  }
  private def workId(
      e: ujson.Value,
      pairId: String,
      side: String,
      typedOverride: Option[String] = None
  ): String = {
    val source = strOpt(e, "source").getOrElse("packet")
    val typed =
      typedOverride
        .orElse(strOpt(e, "typed_source_id"))
        .orElse(strOpt(e, "source_record_id"))
        .getOrElse("unknown")
    s"work:scholarchain:obs-${digest(source + ":" + typed + ":" + canonical(e))}"
  }
  private def researcherId(
      e: ujson.Value,
      pairId: String,
      side: String,
      typedOverride: Option[String] = None
  ): String =
    s"mention:${digest(strOpt(e, "source").getOrElse("packet") + ":" + typedOverride.orElse(strOpt(e, "typed_source_id")).orElse(strOpt(e, "source_record_id")).getOrElse("") + ":" + canonical(e)).take(48)}"
  def load(
      path: Path,
      runId: String,
      maxBytes: Long = 64L * 1024L * 1024L,
      maxRecords: Int = 100000
  ): Either[String, PairMapLoad] = {
    if (!Files.exists(path)) Left(s"missing-pair-map:$path")
    else {
      val mentions = scala.collection.mutable.ArrayBuffer.empty[AuthorMention]
      val works = scala.collection.mutable.ArrayBuffer.empty[WorkRecord]
      val coauthors = scala.collection.mutable.Map.empty[String, Vector[String]]
      val out = scala.collection.mutable.ArrayBuffer.empty[PairMapRecord]
      val errors = scala.collection.mutable.ArrayBuffer.empty[String]
      var bytes = 0L; var records = 0
      val input = new java.io.PushbackInputStream(
        new java.io.BufferedInputStream(Files.newInputStream(path))
      )
      var eof = false
      def nextBoundedLine(): Option[(String, Long)] = {
        val line = new java.io.ByteArrayOutputStream()
        var ended = false
        var count = 0L
        while (!ended && !eof && errors.isEmpty) {
          val b = input.read()
          if (b < 0) eof = true
          else {
            if (b == '\n') {
              ended = true
            } else if (b == '\r') {
              ended = true
              val following = input.read()
              if (following >= 0 && following != '\n') input.unread(following)
            } else {
              count += 1
              if (bytes + count > maxBytes) errors += "pair-map-byte-bound-exceeded"
              else line.write(b)
            }
          }
        }
        if (errors.nonEmpty || (eof && count == 0 && line.size() == 0)) None
        else {
          val raw = line.toByteArray
          Some((new String(raw, StandardCharsets.UTF_8), count))
        }
      }
      var current =
        if (maxRecords <= 0) {
          if (input.read() >= 0) errors += "pair-map-record-bound-exceeded"
          None
        } else nextBoundedLine()
      while (current.nonEmpty && errors.isEmpty && records < maxRecords) {
        val (line, lineBytes) = current.get; records += 1; bytes += lineBytes
        if (bytes > maxBytes) errors += "pair-map-byte-bound-exceeded"
        else {
          try {
            val row = ujson.read(line).obj
            if (containsForbidden(row) || row.get("human_fields_excluded").exists(v => !v.bool))
              errors += "human-fields-present"
            else {
              val pid = row("pair_id").str;
              val cat = row("category").str.toLowerCase(java.util.Locale.ROOT) match {
                case "work"       => MatchEntityType.Work;
                case "researcher" => MatchEntityType.Researcher;
                case _            => throw IllegalArgumentException("invalid-category")
              }
              val l = row("left").obj.get("source_evidence").getOrElse(row("left"));
              val r = row("right").obj.get("source_evidence").getOrElse(row("right"));
              val lp = prov(
                sourceOrigin(row("left"), l),
                strOpt(l, "source_record_id").getOrElse(pid),
                runId,
                strOpt(l, "retrieved_at").getOrElse("1970-01-01T00:00:00Z"),
                sourceUri(l)
              );
              val rp = prov(
                sourceOrigin(row("right"), r),
                strOpt(r, "source_record_id").getOrElse(pid),
                runId,
                strOpt(r, "retrieved_at").getOrElse("1970-01-01T00:00:00Z"),
                sourceUri(r)
              )
              val leftTyped = strOpt(row("left"), "typed_source_id")
              val rightTyped = strOpt(row("right"), "typed_source_id")
              val (a, b) =
                if (cat == MatchEntityType.Work)
                  (workId(l, pid, "left", leftTyped), workId(r, pid, "right", rightTyped))
                else
                  (
                    researcherId(l, pid, "left", leftTyped),
                    researcherId(r, pid, "right", rightTyped)
                  )
              if (cat == MatchEntityType.Work) {
                Vector(l, r).foreach { e =>
                  val side = if (e == l) "left" else "right";
                  val wid = workId(e, pid, side, if (e == l) leftTyped else rightTyped);
                  val pp = prov(
                    sourceOrigin(if (e == l) row("left") else row("right"), e),
                    strOpt(e, "source_record_id").getOrElse(pid),
                    runId,
                    strOpt(e, "retrieved_at").getOrElse("1970-01-01T00:00:00Z"),
                    sourceUri(e)
                  )
                  val title = strOpt(e, "title").getOrElse("")
                  val authors = e.obj
                    .get("authors")
                    .toVector
                    .flatMap(_.arr.zipWithIndex.flatMap { case (a, i) =>
                      val nm = strOpt(a, "display_name")
                        .orElse(
                          for (g <- strOpt(a, "given"); f <- strOpt(a, "family")) yield s"$g $f"
                        )
                        .getOrElse("")
                      if (nm.nonEmpty)
                        Vector(
                          AuthorMention(
                            s"mention:${digest(wid + ":" + i + ":" + nm).take(32)}",
                            nm,
                            i,
                            a.obj
                              .get("orcid")
                              .flatMap(v => scala.util.Try(v.str).toOption)
                              .map(x => Map("orcid" -> x))
                              .getOrElse(Map.empty),
                            pp,
                            affiliations = a.obj
                              .get("institutions")
                              .toVector
                              .flatMap(v =>
                                scala.util.Try(v.arr.map(_.str).toVector).getOrElse(Vector.empty)
                              )
                          )
                        )
                      else Vector.empty
                    })
                  works += WorkRecord(
                    wid,
                    pp.sourceType,
                    pp.sourceRecordId,
                    title,
                    Normalization.text(title),
                    e.obj.get("year").flatMap(v => scala.util.Try(v.num.toInt).toOption),
                    None,
                    strOpt(e, "doi"),
                    None,
                    authors,
                    None,
                    pp,
                    externalIds = e.obj
                      .get("doi")
                      .flatMap(v => scala.util.Try(v.str).toOption)
                      .map(x => Map("doi" -> x))
                      .getOrElse(Map.empty)
                  )
                  mentions ++= authors
                }
              } else {
                Vector(l, r).foreach { e =>
                  val side = if (e == l) "left" else "right";
                  val rid = researcherId(e, pid, side, if (e == l) leftTyped else rightTyped);
                  val pp = prov(
                    sourceOrigin(if (e == l) row("left") else row("right"), e),
                    strOpt(e, "source_record_id").getOrElse(pid),
                    runId,
                    strOpt(e, "retrieved_at").getOrElse("1970-01-01T00:00:00Z"),
                    sourceUri(e)
                  )
                  val name = strOpt(e, "display_name").getOrElse("unknown")
                  val ids = strOpt(e, "orcid").map(x => Map("orcid" -> x)).toVector ++ strOpt(
                    e,
                    "author_id"
                  ).map(x => Map("openalex-author" -> x)).toVector
                  mentions += AuthorMention(
                    rid,
                    name,
                    0,
                    ids.foldLeft(Map.empty[String, String])(_ ++ _),
                    pp,
                    affiliations = e.obj
                      .get("institutions")
                      .toVector
                      .flatMap(v =>
                        scala.util.Try(v.arr.map(_.str).toVector).getOrElse(Vector.empty)
                      )
                  )
                  coauthors.update(
                    rid,
                    e.obj
                      .get("coauthors")
                      .toVector
                      .flatMap(v =>
                        scala.util
                          .Try(v.arr.flatMap(x => scala.util.Try(x.str).toOption).toVector)
                          .getOrElse(Vector.empty)
                      )
                  )
                }
              }
              val candId =
                Identifiers.candidateId(cat, a, b, "phase5-provisional-v4", "phase5-features-v3")
              val p = lp.copy(parentIds = Vector(pid))
              val c = MatchCandidate(
                candId,
                cat,
                a,
                b,
                if (cat == MatchEntityType.Work) Some(a) else None,
                None,
                if (cat == MatchEntityType.Work) Some(b) else None,
                None,
                Map.empty,
                "phase5-features-v3",
                "phase5-provisional-v4",
                p
              )
              out += PairMapRecord(pid, cat, c, pid, Vector(l.render(), r.render()))
            }
          } catch {
            case NonFatal(e) =>
              errors += s"invalid-pair-map:record=$records:class=${e.getClass.getSimpleName}:message=${Option(e.getMessage).getOrElse("no-message")}"
          }
        }
        if (errors.isEmpty && records < maxRecords) current = nextBoundedLine()
        else current = None
      }
      if (records >= maxRecords && errors.isEmpty) {
        if (input.read() >= 0) errors += "pair-map-record-bound-exceeded"
      }
      input.close()
      if (errors.nonEmpty) Left(errors.distinct.mkString(";"))
      else
        Right(
          PairMapLoad(
            out.toVector,
            Phase4SourceContext(
              works.toVector,
              mentions.toVector,
              Vector.empty,
              Vector.empty,
              Vector.empty,
              Vector.empty,
              Vector.empty,
              coauthors.toMap
            )
          )
        )
    }
  }
}

/** Bounded packet runner that emits source-grounded label-join keys. */
object PacketResolverCli {
  def main(args: Array[String]): Unit = {
    val pair = args.sliding(2, 1).collectFirst { case Array("--pair-map", p) => Path.of(p) }
    val output = args.sliding(2, 1).collectFirst { case Array("--output", p) => Path.of(p) }
    require(
      pair.nonEmpty && output.nonEmpty,
      "usage: --pair-map <pair-source-map.jsonl> --output <json>"
    )
    require(!Files.exists(output.get), s"refusing to overwrite existing output: ${output.get}")
    val runId = args
      .sliding(2, 1)
      .collectFirst { case Array("--run-id", v) => v }
      .getOrElse(s"run-${java.util.UUID.randomUUID()}")
    PairSourceMap.load(pair.get, runId) match {
      case Left(error)  => throw IllegalArgumentException(error)
      case Right(input) =>
        val batch = Resolver.resolve(
          input.records.map(_.candidate),
          ResolutionContext(runId = runId, sourceContext = Some(input.context))
        )
        val byRef = (batch.accepted ++ batch.rejected ++ batch.unresolved ++ batch.conflicts)
          .map(d => Normalization.pair(d.sourceId, d.targetId) -> d)
          .toMap
        val rows = input.records.flatMap(r =>
          byRef
            .get(Normalization.pair(r.candidate.sourceRef, r.candidate.targetRef))
            .map(d =>
              PacketDecision(
                r.originalPairId,
                r.candidate.candidateId,
                r.candidate.sourceRef,
                r.candidate.targetRef,
                d
              )
            )
        )
        Files.writeString(output.get, write(rows), StandardCharsets.UTF_8)
    }
  }
}
