package edu.uic.scholarchain.hadoop
import edu.uic.scholarchain.core.*
import scala.util.control.NonFatal
import upickle.default.ReadWriter

final case class NormalizationContext(
    uri: String,
    snapshot: String,
    runId: String,
    observedAt: String,
    policyVersion: String,
    sourceRunId: String
) {
  require(
    uri.nonEmpty && snapshot.nonEmpty && policyVersion.nonEmpty && sourceRunId.nonEmpty && Identifiers
      .validRun(runId)
  );
  java.time.Instant.parse(observedAt)
}
@upickle.implicits.serializeDefaults(true)
final case class SourceProfile(
    mention: AuthorMention,
    sourceIdentifier: String,
    rawIdentifiers: Map[String, String],
    provenance: Provenance,
    schemaVersion: Int = 1
) derives ReadWriter {
  require(
    sourceIdentifier.nonEmpty && schemaVersion == 1 && mention != null && provenance != null && mention.provenance == provenance
  )
}
@upickle.implicits.serializeDefaults(true)
final case class SourceBundle(
    works: Vector[NormalizedRecord],
    profiles: Vector[SourceProfile],
    topics: Vector[Topic],
    institutions: Vector[Institution],
    rejects: Vector[RejectRecord] = Vector.empty
) derives ReadWriter

object NativeSourceParser {
  def parse(
      source: String,
      input: String,
      c: NormalizationContext
  ): Either[RejectRecord, SourceBundle] = try {
    val root = ujson.read(input);
    val vals = source.toLowerCase match {
      case "openalex" =>
        root.obj
          .get("results")
          .collect { case ujson.Arr(xs) => xs.toVector }
          .getOrElse(Vector(root));
      case "crossref" =>
        root.obj
          .get("message")
          .flatMap(_.obj.get("items"))
          .collect { case ujson.Arr(xs) => xs.toVector }
          .getOrElse(Vector(root));
      case "orcid" => Vector(root);
      case _       =>
        return Left(
          NormalizerSupport.contextReject(
            source,
            c,
            "unsupported source",
            reasonCode = "unsupported-source-v1"
          )
        )
    }
    val w = Vector.newBuilder[NormalizedRecord]; val p = Vector.newBuilder[SourceProfile];
    val t = Vector.newBuilder[Topic]; val i = Vector.newBuilder[Institution];
    val r = Vector.newBuilder[RejectRecord]
    vals.foreach { x =>
      try
        source.toLowerCase match {
          case "openalex" =>
            OpenAlexNormalizer.normalize(ujson.write(x), c) match {
              case Right(v) =>
                val (e, ts, is) = NativeSourceReaders.enrich(x, v, c); w += e; ts.foreach(t += _);
                is.foreach(i += _);
              case Left(e) => r += e
            };
          case "crossref" =>
            CrossrefNormalizer.normalize(ujson.write(x), c) match {
              case Right(v) =>
                val (e, ts, is) = NativeSourceReaders.enrich(x, v, c); w += e; ts.foreach(t += _);
                is.foreach(i += _);
              case Left(e) => r += e
            };
          case "orcid" =>
            OrcidNormalizer.normalizeProfile(ujson.write(x), c) match {
              case Right(v) => p += v; case Left(e) => r += e
            }
        }
      catch {
        case NonFatal(e) =>
          r += NormalizerSupport.contextReject(
            source,
            c,
            "schema failure: " + Option(e.getMessage).getOrElse("invalid record"),
            reasonCode = "schema-failure-v1"
          )
      }
    }
    Right(
      SourceBundle(
        w.result(),
        p.result(),
        t.result().distinctBy(_.topicId).sortBy(_.topicId),
        i.result().distinctBy(_.institutionId).sortBy(_.institutionId),
        r.result()
      )
    )
  } catch {
    case NonFatal(e) =>
      Left(
        NormalizerSupport.contextReject(
          source,
          c,
          "invalid JSON: " + Option(e.getMessage).getOrElse("parse failure"),
          reasonCode = "schema-failure-v1"
        )
      )
  }
}

private object NativeSourceReaders {
  private final class MissingIdentifier extends RuntimeException
  private def s(v: ujson.Value, k: String*): Option[String] = v match {
    case o: ujson.Obj =>
      NormalizerSupport
        .text(o, k*)
        .orElse(
          k.iterator
            .flatMap(x => o.value.get(x).flatMap(_.numOpt.map(_.toInt.toString)))
            .toSeq
            .headOption
        )
        .orElse(
          o.value
            .get("author")
            .collect { case a: ujson.Obj => NormalizerSupport.text(a, k*) }
            .flatten
        );
    case _ => None
  }
  private def os(v: ujson.Value, k: String) =
    v.obj.get(k).collect { case ujson.Arr(xs) => xs.toVector }.getOrElse(Vector.empty)
  private def p(t: SourceType, id: String, c: NormalizationContext, phase: String = "normalize") =
    Provenance(
      t,
      t.toString.toLowerCase,
      id,
      c.snapshot,
      Some(c.uri),
      Schema.Current,
      c.runId,
      phase,
      c.policyVersion,
      Vector(c.sourceRunId),
      c.observedAt
    )
  private def can(k: String, x: Option[String]) = x.flatMap(IdentifierNormalizer.canonical(k, _))
  private def can(k: String, x: String): Option[String] = IdentifierNormalizer.canonical(k, x)
  private def slug(prefix: String, id: String) = prefix + "-" + Identifiers.sha256(Seq(id)).take(16)
  private def authorName(a: ujson.Value): Option[String] = s(a, "name", "display_name").orElse {
    val parts = Vector(
      s(a, "given").orElse(s(a, "given-names")),
      s(a, "family").orElse(s(a, "family-name"))
    ).flatten
    Option.when(parts.nonEmpty)(parts.mkString(" "))
  }
  private def abstractText(v: ujson.Value): Option[String] = s(v, "abstract").orElse {
    v.obj
      .get("abstract_inverted_index")
      .collect { case o: ujson.Obj =>
        val pairs = o.value.toVector.flatMap {
          case (tok, ujson.Arr(xs)) => xs.toVector.flatMap(_.numOpt.map(_.toInt).map(_ -> tok));
          case _                    => Vector.empty
        }
        if pairs.exists(_._1 < 0) || pairs.map(_._1).distinct.size != pairs.size then
          throw IllegalArgumentException("invalid abstract inverted index")
        pairs.sortBy(_._1).map(_._2).mkString(" ")
      }
      .filter(_.nonEmpty)
  }
  def enrich(
      raw: ujson.Value,
      n: NormalizedRecord,
      c: NormalizationContext
  ): (NormalizedRecord, Vector[Topic], Vector[Institution]) = {
    val topics = if n.work.source == SourceType.OpenAlex then
      os(raw, "topics").flatMap { x =>
        for { id <- s(x, "id"); label <- s(x, "display_name") } yield Topic(
          Identifiers.topic(slug("openalex", id)),
          label,
          Map("openalex-topic" -> id),
          n.work.provenance
        )
      }
    else Vector.empty
    val inst = if n.work.source == SourceType.OpenAlex then
      os(raw, "authorships")
        .flatMap(_.obj.get("institutions").toVector.flatMap {
          case ujson.Arr(xs) => xs.toVector; case _ => Vector.empty
        })
        .flatMap { x =>
          for {
            name <- s(x, "display_name"); id = s(x, "id").getOrElse(slug("openalex-name", name))
          } yield Institution(
            Identifiers.institution(slug("openalex", id)),
            name,
            s(x, "country_code"),
            Map.empty[String, String] ++ s(x, "id").map("openalex-institution" -> _) ++ s(x, "ror")
              .map("ror" -> _),
            n.work.provenance
          )
        }
    else
      os(raw, "author").flatMap { a =>
        os(a, "affiliation").flatMap(x => s(x, "name")).map { name =>
          Institution(
            Identifiers.institution(slug("crossref-name", name)),
            name,
            None,
            Map("crossref-affiliation-name" -> name),
            n.work.provenance
          )
        }
      }
    val tw = topics.map(_.topicId); val iw = inst.map(_.institutionId);
    val perAff = if n.work.source == SourceType.OpenAlex then
      os(raw, "authorships").map(a =>
        os(a, "affiliations").flatMap(x => s(x, "raw_affiliation_string")) ++ os(a, "institutions")
          .flatMap(x => s(x, "display_name"))
      )
    else os(raw, "author").map(a => os(a, "affiliation").flatMap(x => s(x, "name")));
    val mentions = n.mentions.zipWithIndex.map { case (m, j) =>
      m.copy(affiliations = (m.affiliations ++ perAff.lift(j).getOrElse(Vector.empty)).distinct)
    };
    val venue = if n.work.source == SourceType.OpenAlex then
      raw.obj
        .get("primary_location")
        .flatMap(_.obj.get("source"))
        .flatMap(x => s(x, "display_name"))
    else os(raw, "container-title").headOption.flatMap(_.strOpt);
    val urls = Vector(
      s(raw, "id"),
      s(raw, "URL"),
      raw.obj.get("primary_location").flatMap(x => s(x, "landing_page_url")),
      raw.obj.get("primary_location").flatMap(x => s(x, "pdf_url"))
    ).flatten.distinct;
    (
      n.copy(
        work = n.work.copy(
          authors = mentions,
          topicIds = tw,
          institutionIds = iw,
          venueId = venue.map(x => Identifiers.venue(slug("venue", x))),
          abstractTextRef = abstractText(raw).map(_ => s"metadata:${n.work.workId}#abstractText")
        ),
        mentions = mentions,
        metadata = n.metadata.copy(
          topics = topics.map(_.externalIds("openalex-topic")),
          institutions = inst.flatMap(_.externalIds.get("openalex-institution")),
          venue = venue,
          urls = urls,
          abstractText = abstractText(raw)
        )
      ),
      topics,
      inst
    )
  }
  def work(
      t: SourceType,
      in: String,
      c: NormalizationContext
  ): Either[RejectRecord, NormalizedRecord] = try {
    val v = ujson.read(in);
    val id =
      (if t == SourceType.OpenAlex then s(v, "id", "openalex_id") else s(v, "DOI", "doi", "id"))
        .getOrElse(throw new MissingIdentifier);
    val title = (if t == SourceType.OpenAlex then s(v, "title", "display_name")
                 else os(v, "title").headOption.flatMap(_.strOpt).orElse(s(v, "title")))
      .getOrElse(throw new IllegalArgumentException("missing title"));
    val pr = p(t, id, c);
    val as = if t == SourceType.OpenAlex then
      os(v, "authorships").flatMap(a =>
        a.obj.get("author").toVector.flatMap(x => s(x, "display_name")).map(_ -> a)
      )
    else os(v, "author").flatMap(a => authorName(a).map(_ -> a));
    if (
        (t == SourceType.OpenAlex && os(v, "authorships").exists(a =>
          a.obj.get("author").flatMap(x => authorName(x)).isEmpty
        )) || (t == SourceType.Crossref && os(v, "author").exists(a => authorName(a).isEmpty))
      )
    then throw IllegalArgumentException("missing author name");
    val ms = as.zipWithIndex.map { case ((nm, a), j) =>
      val rawAuthorId =
        a.obj.get("author").flatMap(_.obj.get("id")).flatMap(_.strOpt).orElse(s(a, "id"))
      val rawOrcid =
        s(a, "orcid", "ORCID").orElse(a.obj.get("author").flatMap(x => s(x, "orcid", "ORCID")))
      val ext = rawAuthorId
        .map("source-raw-openalex-author" -> _)
        .toMap ++ rawOrcid.map("source-raw-orcid" -> _).toMap ++ a.obj
        .get("author")
        .flatMap(_.obj.get("id"))
        .flatMap(_.strOpt)
        .flatMap(can("openalex-author", _))
        .map("openalex-author" -> _) ++ s(a, "orcid", "ORCID")
        .orElse(a.obj.get("author").flatMap(x => s(x, "orcid", "ORCID")))
        .flatMap(can("orcid", _))
        .map("orcid" -> _);
      val aff = if t == SourceType.OpenAlex then
        os(a, "affiliations").flatMap(x => s(x, "raw_affiliation_string")) ++ os(a, "institutions")
          .flatMap(x => s(x, "display_name"))
      else os(a, "affiliation").flatMap(x => s(x, "name"));
      AuthorMention(
        s"mention:${Identifiers.sha256(Seq(t.toString, id, j.toString))}",
        nm,
        j,
        ext,
        pr,
        affiliations = aff.distinct
      )
    };
    val y = v.obj
      .get("publication_year")
      .flatMap(_.numOpt.map(_.toInt))
      .orElse(v.obj.get("published").flatMap(_.obj.get("date-parts")).flatMap {
        case ujson.Arr(xs) =>
          xs.headOption.flatMap(_.arr.headOption.flatMap(_.numOpt.map(_.toInt)));
        case _ => None
      });
    val w = WorkRecord(
      Identifiers.work(if t == SourceType.OpenAlex then "openalex" else "doi", id),
      t,
      id,
      title,
      title.toLowerCase(java.util.Locale.ROOT).trim,
      y,
      None,
      can("doi", s(v, "doi", "DOI")),
      None,
      ms,
      None,
      pr,
      externalIds = Map(
        "source-record-id" -> id
      ) ++ (if t == SourceType.OpenAlex then
              can("openalex-work", Some(id)).map("openalex-work" -> _)
            else Map.empty) ++ can("doi", s(v, "doi", "DOI")).map("doi" -> _)
    );
    Right(
      enrich(
        v,
        NormalizedRecord(
          w,
          ms,
          SourceMetadata(
            w.workId,
            t,
            id,
            None,
            Vector.empty,
            Vector.empty,
            None,
            None,
            Vector.empty,
            Vector.empty,
            w.externalIds,
            pr
          )
        ),
        c
      )._1
    )
  } catch {
    case _: MissingIdentifier =>
      Left(
        NormalizerSupport.contextReject(
          t.toString,
          c,
          "missing source identifier",
          reasonCode = "missing-identifier-v1"
        )
      )
    case NonFatal(e) =>
      val detail = Option(e.getMessage).getOrElse("malformed source record")
      Left(
        NormalizerSupport.contextReject(
          t.toString,
          c,
          detail,
          reasonCode = "schema-failure-v1"
        )
      )
  }
  def profile(in: String, c: NormalizationContext): Either[RejectRecord, SourceProfile] = try {
    val v = ujson.read(in);
    val raw = s(v, "orcid")
      .orElse(v.obj.get("orcid-identifier").flatMap(x => s(x, "path")))
      .getOrElse(throw new MissingIdentifier);
    val id = can("orcid", Some(raw)).getOrElse(
      throw new IllegalArgumentException("invalid ORCID identifier")
    );
    val nm = v.obj
      .get("person")
      .flatMap(_.obj.get("name"))
      .flatMap(x =>
        s(x, "credit-name").orElse(for {
          g <- x.obj.get("given-names").flatMap(_.obj.get("value")).flatMap(_.strOpt);
          f <- x.obj.get("family-name").flatMap(_.obj.get("value")).flatMap(_.strOpt)
        } yield s"$g $f")
      )
      .getOrElse(throw new IllegalArgumentException("missing profile name"));
    val pr = p(SourceType.Orcid, id, c, "profile");
    Right(
      SourceProfile(
        AuthorMention(
          s"mention:${Identifiers.sha256(Seq("Orcid", id))}",
          nm,
          0,
          Map("orcid" -> id),
          pr
        ),
        id,
        Map("orcid" -> id, "source-raw-id" -> raw),
        pr
      )
    )
  } catch {
    case _: MissingIdentifier =>
      Left(
        NormalizerSupport.contextReject(
          "orcid",
          c,
          "missing ORCID identifier",
          reasonCode = "missing-identifier-v1"
        )
      )
    case NonFatal(e) =>
      val detail = Option(e.getMessage).getOrElse("malformed ORCID profile")
      Left(
        NormalizerSupport.contextReject(
          "orcid",
          c,
          detail,
          reasonCode = "schema-failure-v1"
        )
      )
  }
}
