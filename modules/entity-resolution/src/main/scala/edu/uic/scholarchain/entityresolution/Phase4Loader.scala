package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import java.io.{BufferedInputStream, ByteArrayOutputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.zip.GZIPInputStream
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import upickle.default.*
import ujson.*

/** Strict, bounded reader for accepted Phase 4 graph exports and candidate reducer output. */
object Phase4Loader {
  private val InputSuffixes = Set(".gz", ".jsonl", ".json", ".tsv")

  def load(
      paths: Seq[Path],
      maxRecords: Int = 100000,
      maxBytes: Long = 64L * 1024L * 1024L
  ): Either[String, Vector[MatchCandidate]] =
    loadArtifacts(paths, maxBytes, maxRecords).flatMap { r =>
      if (r.errors.nonEmpty) Left(r.errors.mkString(";")) else Right(r.candidates)
    }

  def loadArtifacts(
      paths: Seq[Path],
      maxBytes: Long = 64L * 1024L * 1024L,
      maxRecords: Int = 100000,
      maxFiles: Int = 1000
  ): Either[String, Phase4LoadResult] = {
    loadArtifactsWithWalk(paths, maxBytes, maxRecords, maxFiles, p => Files.walk(p))
  }

  /** Package-scoped traversal seam; production and instrumented tests share discovery logic. */
  private[entityresolution] def loadArtifactsWithWalk(
      paths: Seq[Path],
      maxBytes: Long,
      maxRecords: Int,
      maxFiles: Int,
      walk: Path => java.util.stream.Stream[Path]
  ): Either[String, Phase4LoadResult] = {
    if (maxBytes < 0 || maxRecords < 0 || maxFiles < 0) return Left("invalid-loader-bounds")
    try {
      val files = discover(paths, maxFiles, walk); var bytes = 0L; var count = 0
      val records = scala.collection.mutable.ArrayBuffer.empty[Phase4ArtifactRecord]
      val candidates = scala.collection.mutable.ArrayBuffer.empty[MatchCandidate]
      files.foreach { file =>
        eachLine(file, maxBytes, bytes) { (line, lineBytes, lineNo) =>
          bytes += lineBytes; count += 1
          if (count > maxRecords)
            throw LoaderFailure(s"record-bound-exceeded:$file:$lineNo:maxRecords=$maxRecords")
          if (line.trim.nonEmpty) {
            val (kind, payload) = classify(file, line); val json = parseJson(payload, file, lineNo);
            validateSchema(json, file, lineNo)
            if (kind == "match-candidate" || kind == "candidate") try
              candidates += upickle.default.read[MatchCandidate](json)
            catch {
              case NonFatal(e) =>
                throw LoaderFailure(s"invalid-match-candidate:$file:$lineNo:${message(e)}")
            }
            records += Phase4ArtifactRecord(kind, file.toString, lineNo, json)
          }
        }
      }
      Right(Phase4LoadResult(candidates.toVector, records.toVector, Vector.empty, bytes, count))
    } catch { case e: LoaderFailure => Left(e.getMessage); case NonFatal(e) => Left(message(e)) }
  }

  def typedContext(result: Phase4LoadResult): Either[String, Phase4SourceContext] = {
    val works = scala.collection.mutable.ArrayBuffer.empty[WorkRecord];
    val mentions = scala.collection.mutable.ArrayBuffer.empty[AuthorMention]
    val profiles = scala.collection.mutable.ArrayBuffer.empty[Phase4Profile];
    val researchers = scala.collection.mutable.ArrayBuffer.empty[CanonicalResearcher]
    val metadata = scala.collection.mutable.ArrayBuffer.empty[Phase4Metadata];
    val exact = scala.collection.mutable.ArrayBuffer.empty[Phase4ExactIndex]
    val blocks = scala.collection.mutable.ArrayBuffer.empty[Phase4ArtifactRecord];
    val errors = scala.collection.mutable.ArrayBuffer.empty[String]
    def fail(r: Phase4ArtifactRecord, e: Throwable): Unit =
      errors += s"invalid-typed-context:${r.sourcePath}:${r.lineNumber}:${message(e)}"
    result.sourceRecords.foreach { r =>
      try
        r.kind match {
          case "work"           => works += upickle.default.read[WorkRecord](unwrap(r.json, "work"))
          case "author-mention" =>
            mentions += upickle.default.read[AuthorMention](unwrap(r.json, "mention"))
          case "profile" =>
            val p = upickle.default.read[Phase4Profile](unwrap(r.json, "profile")); profiles += p;
            mentions += p.mention
          case "researcher" =>
            researchers += upickle.default.read[CanonicalResearcher](unwrap(r.json, "researcher"))
          case "metadata" =>
            metadata += upickle.default.read[Phase4Metadata](unwrap(r.json, "metadata"))
          case "exact-index"  => exact += parseExactIndex(r.json)
          case "block-report" =>
            blocks += r
            if (ujson.read(r.json).obj.get("record").exists(!_.isNull))
              parseBlockContext(r.json, works, mentions, profiles, metadata)
          case "source-envelope" => parseBlockContext(r.json, works, mentions, profiles, metadata)
          case "match-candidate" | "candidate" | "reject" | "author-paper" | "pair-candidate" |
              "team" | "topic" | "institution" =>
            ()
          case other =>
            errors += s"unsupported-typed-context:${r.sourcePath}:${r.lineNumber}:$other"
        }
      catch { case NonFatal(e) => fail(r, e) }
    }
    if (errors.nonEmpty) Left(errors.mkString(";"))
    else
      Right(
        Phase4SourceContext(
          works.toVector,
          mentions.toVector,
          profiles.toVector,
          researchers.toVector,
          metadata.toVector,
          exact.toVector,
          blocks.toVector
        )
      )
  }

  private def parseBlockContext(
      raw: String,
      works: scala.collection.mutable.ArrayBuffer[WorkRecord],
      mentions: scala.collection.mutable.ArrayBuffer[AuthorMention],
      profiles: scala.collection.mutable.ArrayBuffer[Phase4Profile],
      metadata: scala.collection.mutable.ArrayBuffer[Phase4Metadata]
  ): Unit = {
    val outer = ujson.read(raw).obj
    val o = outer.get("record").filterNot(_.isNull).map(_.obj).getOrElse(outer)
    if (
      !o.contains("work") && !o.contains("mentions") && !o
        .contains("profile") && !o.contains("metadata")
    )
      throw IllegalArgumentException("source envelope has no typed context fields")
    o.get("work")
      .filterNot(_.isNull)
      .foreach(x => works += upickle.default.read[WorkRecord](x.render()))
    o.get("mentions")
      .filterNot(_.isNull)
      .foreach(_.arr.foreach(x => mentions += upickle.default.read[AuthorMention](x.render())))
    o.get("metadata")
      .filterNot(_.isNull)
      .foreach(x => metadata += upickle.default.read[Phase4Metadata](x.render()))
    o.get("profile")
      .filterNot(_.isNull)
      .foreach(x => {
        val p = upickle.default.read[Phase4Profile](x.render()); profiles += p;
        mentions += p.mention
      })
  }

  private def parseExactIndex(raw: String): Phase4ExactIndex = {
    val o = ujson.read(raw).obj
    val refs = o.get("refs").toVector.flatMap { v =>
      if (v.isInstanceOf[Arr]) v.arr.toVector.map(x => x.obj.get("ref").map(_.str).getOrElse(x.str))
      else if (v.isInstanceOf[Str]) try parseExactRefs(ujson.read(v.str))
      catch { case NonFatal(_) => Vector(v.str) }
      else Vector.empty
    }
    Phase4ExactIndex(
      o.get("identifier").orElse(o.get("key")).map(_.str).getOrElse(""),
      refs,
      o.get("conflict").exists(_.bool)
    )
  }
  private def parseExactRefs(v: Value): Vector[String] = if (v.isInstanceOf[Arr])
    v.arr.toVector.map(x => x.obj.get("ref").map(_.str).getOrElse(x.str))
  else Vector.empty
  private def unwrap(raw: String, field: String): String =
    ujson.read(raw).obj.get(field).map(_.render()).getOrElse(raw)
  private def validateSchema(json: String, file: Path, line: Long): Unit = try {
    ujson
      .read(json)
      .obj
      .get("schemaVersion")
      .foreach(v =>
        if (v.num.toInt != 1) throw LoaderFailure(s"unsupported-schema-version:$file:$line")
      )
  } catch {
    case e: LoaderFailure => throw e;
    case NonFatal(e)      => throw LoaderFailure(s"invalid-json:$file:$line:${message(e)}")
  }
  private def parseJson(payload: String, file: Path, line: Long): String = try {
    ujson.read(payload); payload
  } catch { case NonFatal(e) => throw LoaderFailure(s"invalid-json:$file:$line:${message(e)}") }
  private def classify(file: Path, line: String): (String, String) = {
    val parts = line.split("\\t", 2); val key = if (parts.length == 2) parts(0) else "";
    val payload = if (parts.length == 2) parts(1) else line
    if (key.startsWith("block-report:")) ("block-report", payload)
    else if (key.startsWith("candidate:")) ("match-candidate", payload)
    else
      file
        .iterator()
        .asScala
        .map(_.toString)
        .find(_.startsWith("kind="))
        .map(_.stripPrefix("kind="))
        .map(_ -> payload)
        .getOrElse {
          try {
            val o = ujson.read(payload).obj
            val kind =
              if (o.contains("candidateId")) "match-candidate"
              else if (o.contains("source") && (o.contains("work") || o.contains("mentions")))
                "source-envelope"
              else if (o.contains("workId") && o.contains("title")) "work"
              else if (o.contains("mentionId") && o.contains("displayName")) "author-mention"
              else if (o.contains("refs")) "exact-index"
              else "json"
            (kind, payload)
          } catch { case NonFatal(_) => ("json", payload) }
        }
  }
  private def discover(
      paths: Seq[Path],
      maxFiles: Int,
      walk: Path => java.util.stream.Stream[Path]
  ): Vector[Path] = {
    val files = scala.collection.mutable.ArrayBuffer.empty[Path]
    paths.foreach { p =>
      if (!Files.exists(p)) throw LoaderFailure(s"missing-input:$p")
      else if (Files.isDirectory(p)) {
        val stream = walk(p)
        try {
          val iterator = stream.iterator()
          while (iterator.hasNext) {
            val q = iterator.next()
            if (
              Files.isRegularFile(q) && InputSuffixes.exists(q.toString.toLowerCase.endsWith) &&
              !q.getFileName.toString.startsWith(".") && q.getFileName.toString != "_SUCCESS"
            ) {
              files += q
              if (files.size > maxFiles)
                throw LoaderFailure(s"file-bound-exceeded:${files.size}:maxFiles=$maxFiles")
            }
          }
        } finally stream.close()
      } else {
        files += p
        if (files.size > maxFiles)
          throw LoaderFailure(s"file-bound-exceeded:${files.size}:maxFiles=$maxFiles")
      }
    }
    files.toVector.sortBy(_.toAbsolutePath.normalize().toString)
  }
  private def eachLine(file: Path, maxBytes: Long, initialBytes: Long)(
      consume: (String, Long, Long) => Unit
  ): Unit = {
    val base = new BufferedInputStream(Files.newInputStream(file))
    val input: InputStream =
      try
        if (file.toString.toLowerCase.endsWith(".gz")) new GZIPInputStream(base) else base
      catch {
        case NonFatal(e) =>
          base.close()
          throw e
      }
    var total = initialBytes; var lineNo = 0L;
    try {
      val line = new ByteArrayOutputStream(); var n = input.read();
      while (n >= 0) {
        line.write(n); total += 1;
        if (total > maxBytes)
          throw LoaderFailure(s"byte-bound-exceeded:$file:$lineNo:maxBytes=$maxBytes");
        if (n == '\n') {
          lineNo += 1; val b = line.toByteArray;
          consume(new String(b.dropRight(1), StandardCharsets.UTF_8), b.length, lineNo);
          line.reset()
        };
        n = input.read()
      };
      if (line.size() > 0) {
        lineNo += 1; val b = line.toByteArray;
        consume(new String(b, StandardCharsets.UTF_8), b.length, lineNo)
      }
    } finally input.close()
  }
  private final case class LoaderFailure(msg: String) extends RuntimeException(msg)
  private def message(e: Throwable): String =
    Option(e.getMessage).getOrElse(e.getClass.getSimpleName).replace('\n', ' ')
}
