package edu.uic.scholarchain.hadoop
import edu.uic.scholarchain.core.*
import java.io.StringReader
import java.time.Instant
import java.util.Locale
import javax.xml.stream.{XMLInputFactory, XMLStreamConstants, XMLStreamException}
import scala.collection.mutable.ArrayBuffer
final case class DblpSourceContext(
    uri: String,
    snapshot: String,
    runId: String,
    observedAt: String,
    policyVersion: String,
    sourceRunId: Option[String] = None
) {
  require(
    uri.nonEmpty && snapshot.nonEmpty && Identifiers.validRun(runId) && Instant.parse(
      observedAt
    ) != null
  )
}
object DblpXmlNormalizer {
  private val roots = Set(
    "article",
    "inproceedings",
    "proceedings",
    "book",
    "incollection",
    "phdthesis",
    "mastersthesis",
    "www"
  )
  private val fields = Set("title", "author", "year", "booktitle", "journal", "ee", "url")
  private def reject(
      c: DblpSourceContext,
      detail: String,
      id: Option[String] = None
  ): RejectRecord = {
    val rid = id.getOrElse("unknown");
    val p = Provenance(
      SourceType.Dblp,
      "dblp",
      rid,
      c.snapshot,
      Some(c.uri),
      Schema.Current,
      c.runId,
      "reject",
      c.policyVersion,
      c.sourceRunId.toVector,
      c.observedAt
    );
    RejectRecord("dblp", id, "malformed-or-unsupported", detail, c.uri, None, p)
  }
  def parse(input: String, c: DblpSourceContext): Either[RejectRecord, NormalizedRecord] = {
    val f = XMLInputFactory.newFactory(); f.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    f.setProperty("javax.xml.stream.isSupportingExternalEntities", false);
    f.setXMLResolver((_, _, _, _) => throw new XMLStreamException("external entity disabled"));
    var x: javax.xml.stream.XMLStreamReader = null;
    try {
      x = f.createXMLStreamReader(new StringReader(input)); var root = ""; var key = "";
      var title = ""; var year: Option[Int] = None; var venue: Option[String] = None;
      val authors = ArrayBuffer.empty[String]; val urls = ArrayBuffer.empty[String];
      val eeLinks = ArrayBuffer.empty[String]; var rootClosed = false;
      var current: Option[String] = None; val text = new StringBuilder;
      while (x.hasNext) {
        x.next() match {
          case XMLStreamConstants.START_ELEMENT =>
            val n = x.getLocalName;
            if (rootClosed) throw new XMLStreamException("trailing XML after work");
            if (root.isEmpty) {
              if (!roots.contains(n)) throw new XMLStreamException("expected work"); root = n;
              key = Option(x.getAttributeValue(null, "key")).getOrElse("").trim
            } else if (fields.contains(n)) { current = Some(n); text.clear() };
          case XMLStreamConstants.DTD => throw new XMLStreamException("DTD disabled");
          case XMLStreamConstants.CHARACTERS | XMLStreamConstants.CDATA =>
            if (current.nonEmpty) text.append(x.getText);
          case XMLStreamConstants.END_ELEMENT =>
            val n = x.getLocalName;
            if (current.contains(n)) {
              val v = text.toString.trim;
              if (v.nonEmpty) n match {
                case "title"                 => title = v; case "author"   => authors += v;
                case "year"                  => year = v.toIntOption;
                case "booktitle" | "journal" => venue = Some(v); case "ee" => eeLinks += v;
                case "url"                   => urls += v; case _          => ()
              };
              current = None
            };
            if (n == root) rootClosed = true;
          case _ => ()
        }
      };
      if (!rootClosed) throw new XMLStreamException("unterminated work");
      build(root, key, title, year, venue, authors.toVector, urls.toVector, eeLinks.toVector, c)
    } catch {
      case e: Exception => Left(reject(c, Option(e.getMessage).getOrElse("malformed XML")))
    } finally { if (x != null) x.close() }
  }
  private def build(
      kind: String,
      key: String,
      title: String,
      year: Option[Int],
      venue: Option[String],
      authors: Vector[String],
      urls: Vector[String],
      eeLinks: Vector[String],
      c: DblpSourceContext
  ): Either[RejectRecord, NormalizedRecord] = {
    if (key.isEmpty) Left(reject(c, "missing DBLP key"))
    else if (title.trim.isEmpty) Left(reject(c, "missing title", Some(key)))
    else {
      val p = Provenance(
        SourceType.Dblp,
        "dblp",
        key,
        c.snapshot,
        Some(c.uri),
        Schema.Current,
        c.runId,
        "normalize",
        c.policyVersion,
        c.sourceRunId.toVector,
        c.observedAt
      );
      val wid = Identifiers.work("dblp", key);
      val doi = (urls ++ eeLinks).flatMap(u => IdentifierNormalizer.canonical("doi", u)).headOption;
      val ms = authors.zipWithIndex.map { case (n, i) =>
        AuthorMention(
          s"mention:${Identifiers.sha256(Seq("Dblp", key, i.toString))}",
          n,
          i,
          Map.empty,
          p
        )
      }.toVector;
      val w = WorkRecord(
        wid,
        SourceType.Dblp,
        key,
        title,
        title.toLowerCase(Locale.ROOT).trim,
        year,
        None,
        doi,
        None,
        ms,
        None,
        p,
        externalIds = Map("dblp" -> key) ++ doi.map("doi" -> _).toMap
      );
      Right(
        NormalizedRecord(
          w,
          ms,
          SourceMetadata(
            wid,
            SourceType.Dblp,
            key,
            Some(kind),
            urls,
            eeLinks,
            venue,
            None,
            Vector.empty,
            Vector.empty,
            Map("dblp" -> key),
            p
          )
        )
      )
    }
  }
  def parse(
      input: String,
      uri: String,
      snapshot: String,
      runId: String
  ): Either[RejectRecord, NormalizedRecord] =
    context(uri, snapshot, runId).flatMap(c => parse(input, c))
  def normalize(input: String, uri: String, snapshot: String, runId: String) =
    parse(input, uri, snapshot, runId)
  def normalize(input: String, c: DblpSourceContext) = parse(input, c)
  private def context(
      uri: String,
      snapshot: String,
      runId: String
  ): Either[RejectRecord, DblpSourceContext] =
    sys.props.get("phase4.observedAt").orElse(sys.env.get("PHASE4_OBSERVED_AT")) match {
      case Some(v) =>
        try
          Right(
            DblpSourceContext(
              uri,
              snapshot,
              runId,
              v,
              sys.props.getOrElse("phase4.policyVersion", "phase4-bounded-v1")
            )
          )
        catch {
          case _: Exception => throw new IllegalArgumentException("invalid immutable DBLP context")
        };
      case None => throw new IllegalArgumentException("phase4.observedAt is required")
    }
}
