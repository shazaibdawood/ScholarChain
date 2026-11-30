package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import java.text.Normalizer as JNormalizer
import java.net.URI

final case class FeatureVector(values: Map[String, Double], path: String)

/** Features are derived from retained Phase 4 records. Missing fields stay absent. */
object FeatureEngineering {
  private val WorkNamespaces =
    Set("doi", "arxiv", "openalex-work", "semantic-scholar-work", "repository")
  private val PersonNamespaces = Set("orcid", "openalex-author", "semantic-scholar-author")
  private final case class Person(
      ref: String,
      name: String,
      affiliations: Vector[String],
      ids: Map[String, String],
      provenance: Provenance
  )

  /** A candidate without source context is never accepted from producer flags. */
  def forCandidate(c: MatchCandidate): FeatureVector = FeatureVector(
    Map(
      "evidence_count" -> 0d,
      "eligibility_flag" -> 0d,
      "unresolved_flag" -> 1d,
      "source_context_missing" -> 1d,
      "policy_score" -> 0d
    ),
    "unresolved-missing-context"
  )

  def forCandidate(c: MatchCandidate, computed: FeatureVector): FeatureVector = computed

  def fromContext(c: MatchCandidate, ctx: Phase4SourceContext): FeatureVector = {
    val lw = works(c.sourceRef, c.sourceWorkId, ctx);
    val rw = works(c.targetRef, c.targetWorkId, ctx)
    val lp = people(c.sourceRef, c.sourceMentionId, ctx);
    val rp = people(c.targetRef, c.targetMentionId, ctx)
    val ns = if (c.entityType == MatchEntityType.Work) WorkNamespaces else PersonNamespaces
    val li = ids(c.sourceRef, lw, lp, ctx, ns); val ri = ids(c.targetRef, rw, rp, ctx, ns)
    var conflict = false
    var values = Map.empty[String, Double]
    def put(k: String, v: Double): Unit = if (v.isFinite) values += k -> v
    if (exactIndexConflict(c, ctx)) conflict = true
    val citationSets = (
      citationRefs(
        c.sourceWorkId.orElse(
          if (c.entityType == MatchEntityType.Work) Some(c.sourceRef) else None
        ),
        ctx
      ),
      citationRefs(
        c.targetWorkId.orElse(
          if (c.entityType == MatchEntityType.Work) Some(c.targetRef) else None
        ),
        ctx
      )
    )
    val citationMissing = citationSets match {
      case (Some(a), Some(b)) if a.nonEmpty && b.nonEmpty =>
        put("citationNeighborhoodJaccard", jaccard(a, b)); 0d
      case _ => 1d
    }
    if (
      variantConflict(lw) || variantConflict(rw) || personVariantConflict(
        lp
      ) || personVariantConflict(rp)
    ) conflict = true
    ns.foreach { n =>
      val a = li.getOrElse(n, Set.empty); val b = ri.getOrElse(n, Set.empty)
      if (a.size > 1 || b.size > 1) conflict = true
      if (a.nonEmpty && b.nonEmpty) {
        if (a.size == 1 && b.size == 1 && a == b) put("identifier_agreement_" + n, 1d)
        else conflict = true
      }
    }
    val exact = values.keys.exists(_.startsWith("identifier_agreement_")) && !conflict
    if (c.entityType == MatchEntityType.Work) {
      val pairs = for (a <- lw; b <- rw) yield (a, b)
      if (pairs.nonEmpty) {
        val te = pairs.forall { case (a, b) => title(a).nonEmpty && title(a) == title(b) }
        val ye = pairs.forall { case (a, b) => a.year.nonEmpty && a.year == b.year }
        val ae = pairs.forall { case (a, b) => compatible(a.authors, b.authors) }
        put(
          "titleSimilarity",
          if (te) 1d
          else
            pairs.map { case (a, b) => jaccard(tokens(a.title), tokens(b.title)) }.sum / pairs.size
        )
        if (ye) put("yearAgreement", 1d)
        else {
          val d = pairs.flatMap { case (a, b) =>
            for (x <- a.year; y <- b.year) yield math.abs(x - y).toDouble
          }
          if (d.nonEmpty) put("yearDistance", d.sum / d.size)
        }
        if (ae) put("authorOrderAgreement", 1d)
        else {
          val s = pairs.flatMap { case (a, b) => authorSimilarity(a.authors, b.authors) }
          if (s.nonEmpty) put("authorOrderAgreement", s.sum / s.size)
        }
        val v = pairs.flatMap { case (a, b) =>
          for (x <- a.venueId; y <- b.venueId) yield if (norm(x) == norm(y)) 1d else 0d
        }
        if (v.nonEmpty) put("venueOverlap", v.sum / v.size)
        put("sourceReliability", reliability(lw.map(_.provenance) ++ rw.map(_.provenance)))
        if (te && ye && ae && !conflict) {
          val e = math.max(3, values.keys.count(_ != "sourceReliability")).toDouble
          return FeatureVector(
            values ++ Map(
              "evidence_count" -> e,
              "eligibility_flag" -> 1d,
              "unresolved_flag" -> 0d,
              "citation_context_missing" -> citationMissing,
              "policy_score" -> 1d
            ),
            if (exact) "exact-identifier" else "deterministic-bibliographic"
          )
        }
      }
    } else {
      val pairs = for (a <- lp; b <- rp) yield (a, b)
      if (pairs.nonEmpty) {
        put(
          "nameSimilarity",
          pairs.map { case (a, b) => similarity(a.name, b.name) }.sum / pairs.size
        )
        val ini = pairs.map { case (a, b) =>
          if (initials(a.name).nonEmpty && initials(a.name) == initials(b.name)) 1d else 0d
        }
        if (ini.exists(_ > 0d)) put("initialSimilarity", ini.sum / ini.size)
        val aff = pairs.flatMap { case (a, b) =>
          if (a.affiliations.nonEmpty && b.affiliations.nonEmpty)
            Some(
              jaccard(a.affiliations.flatMap(tokens).toSet, b.affiliations.flatMap(tokens).toSet)
            )
          else None
        }
        if (aff.nonEmpty) put("affiliationOverlap", aff.sum / aff.size)
        val co = coauthorJaccard(c, lp, rp, ctx)
        co.foreach(x => put("coauthorJaccard", x))
        put("sourceReliability", reliability(lp.map(_.provenance) ++ rp.map(_.provenance)))
      }
    }
    val corroborated = values.keySet.intersect(
      Set(
        "affiliationOverlap",
        "coauthorJaccard",
        "authorOrderAgreement",
        "titleSimilarity",
        "venueOverlap",
        "yearAgreement",
        "citationNeighborhoodJaccard"
      )
    )
    val workSignals = values.keySet.intersect(
      Set("titleSimilarity", "authorOrderAgreement", "yearAgreement", "venueOverlap")
    )
    val eligible =
      !conflict && (exact || (if (c.entityType == MatchEntityType.Work) workSignals.size >= 2
                              else values.contains("nameSimilarity") && corroborated.size >= 1))
    val rawScore =
      if (exact && !conflict) 1d else if (eligible) weighted(values, c.entityType) else 0d
    val score =
      if (c.entityType == MatchEntityType.Researcher && !exact) math.min(rawScore, .85d)
      else rawScore
    val identityEvidenceCount = values.keys.count(k => k != "sourceReliability").toDouble
    val extras = Map(
      "evidence_count" -> identityEvidenceCount,
      "eligibility_flag" -> (if (eligible) 1d else 0d),
      "unresolved_flag" -> (if (eligible && !conflict) 0d else 1d),
      "citation_context_missing" -> citationMissing,
      "policy_score" -> score
    )
    FeatureVector(
      values ++ extras ++ (if (conflict) Map("authoritative_id_conflict" -> 1d) else Map.empty),
      if (conflict) "conflict"
      else if (exact) "exact-identifier"
      else if (eligible) "probabilistic"
      else "unresolved-missing-evidence"
    )
  }

  private def works(ref: String, id: Option[String], c: Phase4SourceContext): Vector[WorkRecord] = {
    val keys = (Vector(ref) ++ id.toVector).toSet
    c.works.filter(w => keys.contains(w.workId) || w.externalIds.values.exists(keys.contains))
  }
  private def people(
      ref: String,
      mention: Option[String],
      c: Phase4SourceContext
  ): Vector[Person] = {
    val keys = (Vector(ref) ++ mention.toVector).toSet
    val rs = c.researchers
      .filter(x => keys.contains(x.researcherId))
      .map(x => Person(x.researcherId, x.displayName, x.affiliations, x.externalIds, x.provenance))
    val direct = c.mentions
      .filter(x => keys.contains(x.mentionId))
      .map(x => Person(x.mentionId, x.displayName, x.affiliations, x.externalIds, x.provenance))
    val profiles = c.profiles
      .filter(x => keys.contains(x.sourceIdentifier) || keys.contains(x.mention.mentionId))
      .map(x =>
        Person(
          x.mention.mentionId,
          x.mention.displayName,
          x.mention.affiliations,
          x.mention.externalIds ++ x.rawIdentifiers,
          x.mention.provenance
        )
      )
    val ms = direct ++ profiles
    (rs ++ ms).distinct
  }
  private def ids(
      ref: String,
      ws: Vector[WorkRecord],
      ps: Vector[Person],
      c: Phase4SourceContext,
      allowed: Set[String]
  ): Map[String, Set[String]] = {
    val raw =
      if (allowed == PersonNamespaces) ps.flatMap(_.ids.toVector)
      else
        ws.flatMap(w =>
          w.doi.map("doi" -> _) ++ w.arxivId
            .map("arxiv" -> _) ++ w.externalIds.toVector ++ c.metadata
            .filter(_.workId == w.workId)
            .flatMap(_.rawIdentifiers.toVector)
        )
    raw
      .flatMap { case (k, v) =>
        namespace(k, v)
          .map { n0 =>
            val key = norm(k)
            val n =
              if (
                n0 == "semantic-scholar-work" && allowed == PersonNamespaces && !key.contains(
                  "work"
                )
              ) "semantic-scholar-author"
              else n0
            n -> canonical(n, v)
          }
          .filter { case (n, value) => allowed.contains(n) && value.nonEmpty }
      }
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.toSet)
      .toMap
  }
  private def namespace(k: String, v: String): Option[String] = {
    val x = norm(k) + " " + norm(v)
    if (norm(v).startsWith("10.") || x.contains("doi")) Some("doi")
    else if (x.contains("arxiv")) Some("arxiv")
    else if (x.contains("orcid")) Some("orcid")
    else if (
      x.contains("openalex") && (x.contains("author") || norm(k).contains("author") || v.trim
        .toLowerCase(java.util.Locale.ROOT)
        .replaceFirst("^https?://openalex\\.org/", "")
        .matches("a[0-9]+"))
    ) Some("openalex-author")
    else if (x.contains("openalex")) Some("openalex-work")
    else if (x.contains("semantic") && (x.contains("author") || norm(k).contains("author")))
      Some("semantic-scholar-author")
    else if (x.contains("semantic")) Some("semantic-scholar-work")
    else if (x.contains("repository") || norm(k) == "url") Some("repository")
    else None
  }
  private def canonical(n: String, v: String): String = n match {
    case "doi"   => Normalization.doi(v)
    case "orcid" =>
      v.trim
        .toLowerCase(java.util.Locale.ROOT)
        .replaceFirst("^https?://orcid\\.org/", "")
        .replaceFirst("^orcid:", "")
        .replaceAll("[^0-9x-]", "")
    case "arxiv" =>
      v.trim
        .toLowerCase(java.util.Locale.ROOT)
        .replaceFirst("^https?://arxiv\\.org/(abs|pdf)/", "")
        .replaceFirst("^arxiv:", "")
        .replaceAll("\\.pdf$", "")
        .replaceFirst("v\\d+$", "")
    case "openalex-work" | "openalex-author" =>
      v.trim
        .toLowerCase(java.util.Locale.ROOT)
        .replaceFirst("^https?://openalex\\.org/", "")
        .replaceAll("[^a-z0-9]", "")
    case "semantic-scholar-work" | "semantic-scholar-author" =>
      v.trim
        .toLowerCase(java.util.Locale.ROOT)
        .replaceFirst("^https?://(www\\.)?semanticscholar\\.org/(paper|author)/", "")
        .replaceAll("[^a-z0-9-]", "")
    case "repository" =>
      try {
        val u = URI.create(v.trim)
        if (u.getScheme != null && u.getHost != null)
          new URI(
            u.getScheme.toLowerCase(java.util.Locale.ROOT),
            u.getUserInfo,
            u.getHost.toLowerCase(java.util.Locale.ROOT),
            u.getPort,
            u.getPath,
            u.getQuery,
            u.getFragment
          ).toString.replaceAll("/+$", "")
        else v.trim
      } catch { case _: IllegalArgumentException => v.trim }
    case _ => norm(v).replace(" ", "")
  }
  private def title(w: WorkRecord): String = norm(
    if (w.normalizedTitle.nonEmpty) w.normalizedTitle else w.title
  )
  private def norm(s: String): String = JNormalizer
    .normalize(Option(s).getOrElse(""), JNormalizer.Form.NFKC)
    .toLowerCase(java.util.Locale.ROOT)
    .replaceAll("<[^>]+>", " ")
    .replace("&amp;", " and ")
    .replace("&quot;", " ")
    .replaceAll("&#x27;|&#39;", " ")
    .replaceAll("[\\p{Punct}]", " ")
    .replaceAll("\\s+", " ")
    .trim
  private def tokens(s: String): Set[String] = norm(s).split(" ").filter(_.nonEmpty).toSet
  private def initials(s: String): String = tokens(s).toVector.sorted.flatMap(_.headOption).mkString
  private def similarity(a: String, b: String): Double = jaccard(tokens(a), tokens(b))
  private def jaccard(a: Set[String], b: Set[String]): Double =
    if (a.isEmpty || b.isEmpty) 0d else a.intersect(b).size.toDouble / a.union(b).size
  private def compatible(a: Vector[AuthorMention], b: Vector[AuthorMention]): Boolean =
    a.nonEmpty && a.size == b.size && a.zip(b).forall { case (x, y) =>
      authorKey(x.displayName).exists(k =>
        authorKey(y.displayName).exists(q =>
          k._1 == q._1 && (k._2 == q._2 || (k._2.nonEmpty && q._2.nonEmpty && k._2.head == q._2.head))
        )
      )
    }
  private def authorKey(s: String): Option[(String, Vector[String])] = {
    val comma = Option(s).toVector.flatMap(_.split(",", 2).toVector).map(norm).filter(_.nonEmpty)
    if (comma.size == 2) {
      val givenTokens = comma(1).split(" ").filter(_.nonEmpty).toVector
      if (givenTokens.isEmpty || givenTokens.forall(_.length == 1)) None
      else Some(comma(0) -> givenTokens)
    } else {
      val parts = norm(s).split(" ").filter(_.nonEmpty).toVector
      if (parts.size < 2 || parts.forall(_.length == 1)) None
      else Some(parts.last -> parts.dropRight(1))
    }
  }
  private def authorSimilarity(a: Vector[AuthorMention], b: Vector[AuthorMention]): Option[Double] =
    if (a.isEmpty || b.isEmpty) None
    else
      Some(
        a.zip(b).map { case (x, y) => similarity(x.displayName, y.displayName) }.sum / math
          .max(a.size, b.size)
      )
  private def coauthorJaccard(
      c: MatchCandidate,
      a: Vector[Person],
      b: Vector[Person],
      ctx: Phase4SourceContext
  ): Option[Double] = {
    def supplied(ref: String, mention: Option[String]): Option[Set[String]] =
      ctx.coauthorNames.get(mention.getOrElse(ref)).map(_.map(norm).filter(_.nonEmpty).toSet)
    val aw = works(c.sourceRef, c.sourceWorkId, ctx);
    val bw = works(c.targetRef, c.targetWorkId, ctx)
    val an = supplied(c.sourceRef, c.sourceMentionId).getOrElse(
      a.flatMap(p =>
        aw.flatMap(_.authors).filterNot(x => x.mentionId == p.ref).map(x => norm(x.displayName))
      ).toSet
    )
    val bn = supplied(c.targetRef, c.targetMentionId).getOrElse(
      b.flatMap(p =>
        bw.flatMap(_.authors).filterNot(x => x.mentionId == p.ref).map(x => norm(x.displayName))
      ).toSet
    )
    if (an.nonEmpty && bn.nonEmpty) Some(jaccard(an, bn)) else None
  }
  private def exactIndexConflict(c: MatchCandidate, ctx: Phase4SourceContext): Boolean = {
    val endpoints = Set(
      c.sourceRef,
      c.targetRef
    ) ++ c.sourceWorkId ++ c.targetWorkId ++ c.sourceMentionId ++ c.targetMentionId
    val allowed = if (c.entityType == MatchEntityType.Work) WorkNamespaces else PersonNamespaces
    ctx.exactIndex.exists { entry =>
      entry.conflict && entry.refs.exists(endpoints.contains) && namespace("", entry.identifier)
        .exists(allowed.contains)
    }
  }
  private def variantConflict(ws: Vector[WorkRecord]): Boolean =
    ws.groupBy(_.workId).exists { case (_, xs) =>
      xs.map(w =>
        (
          title(w),
          w.year,
          w.venueId.map(norm),
          w.doi.map(Normalization.doi),
          w.arxivId.map(norm),
          w.authors.map(a => (norm(a.displayName), a.sequence, a.externalIds.toVector.sortBy(_._1)))
        )
      ).distinct
        .size > 1
    }
  private def citationRefs(workId: Option[String], ctx: Phase4SourceContext): Option[Set[String]] =
    workId.map { id =>
      ctx.metadata
        .filter(_.workId == id)
        .flatMap(_.citationNeighborhood)
        .flatMap(safeCitation)
        .toSet
    }
  private def safeCitation(raw: String): Option[String] = {
    val value = Option(raw).map(_.trim).filter(_.nonEmpty).getOrElse("")
    if (value.isEmpty) None
    else if (
      value.toLowerCase(java.util.Locale.ROOT).startsWith("doi:") || value.matches("(?i)^10\\.\\S+")
    ) Some(Normalization.doi(value))
    else
      try {
        val uri = URI.create(value)
        if (uri.getScheme != null && uri.getHost != null)
          Some(
            new URI(
              uri.getScheme.toLowerCase(java.util.Locale.ROOT),
              uri.getUserInfo,
              uri.getHost.toLowerCase(java.util.Locale.ROOT),
              uri.getPort,
              uri.getPath,
              uri.getQuery,
              uri.getFragment
            ).toString
          )
        else Some(value)
      } catch { case _: IllegalArgumentException => Some(value) }
  }
  private def personVariantConflict(ps: Vector[Person]): Boolean =
    ps.groupBy(_.ref).exists { case (_, xs) =>
      xs.map(p => (norm(p.name), p.affiliations.map(norm).sorted, p.ids.toVector.sortBy(_._1)))
        .distinct
        .size > 1
    }
  private def reliability(ps: Seq[Provenance]): Double = if (ps.isEmpty) 0d
  else
    ps.map(_.sourceType match {
      case SourceType.Dblp => .95; case SourceType.OpenAlex => .9; case SourceType.Crossref => .85;
      case SourceType.SemanticScholar => .85; case _ => .75
    }).sum / ps.size
  private def weighted(f: Map[String, Double], t: MatchEntityType): Double = {
    val ws =
      if (t == MatchEntityType.Work)
        Map(
          "titleSimilarity" -> .35,
          "authorOrderAgreement" -> .25,
          "yearAgreement" -> .15,
          "venueOverlap" -> .1,
          "citationNeighborhoodJaccard" -> .1,
          "sourceReliability" -> .15
        )
      else
        Map(
          "nameSimilarity" -> .35,
          "initialSimilarity" -> .1,
          "affiliationOverlap" -> .2,
          "coauthorJaccard" -> .2,
          "citationNeighborhoodJaccard" -> .1,
          "sourceReliability" -> .15
        )
    val p = ws.flatMap { case (k, w) => f.get(k).filter(_.isFinite).map(v => w -> v) }
    if (p.isEmpty) 0d else (p.map { case (w, v) => w * v }.sum / p.map(_._1).sum).max(0d).min(1d)
  }
}
