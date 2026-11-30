package edu.uic.scholarchain.hadoop
import edu.uic.scholarchain.core.*
final case class TeamExpansion(
    team: RawPublicationTeam,
    authorPapers: Vector[AuthorPaper],
    pairs: Iterable[CoauthorMentionPair],
    excludedPairs: Long,
    pairCount: Long
)
object PublicationTeamExpander {
  def expand(work: WorkRecord, maxTeamSize: Int): TeamExpansion = {
    val as = work.authors.sortBy(_.sequence);
    val t =
      RawPublicationTeam(work.workId, as.map(_.mentionId), as.size, work.year, work.provenance);
    val ps =
      as.map(a => AuthorPaper(a.mentionId, work.workId, a.sequence, work.year, work.provenance))
    // maxTeamSize is a warning/chunk threshold. It never suppresses retained
    // work pairs: the iterator keeps only the author list and current indices
    // live while Hadoop consumes each emitted record.
    val count = as.size.toLong * (as.size - 1L) / 2L
    val pairs = new Iterable[CoauthorMentionPair] {
      override def iterator: Iterator[CoauthorMentionPair] = new Iterator[CoauthorMentionPair] {
        private var i = 0
        private var j = 1
        override def hasNext: Boolean = i < as.size - 1
        override def next(): CoauthorMentionPair = {
          if !hasNext then throw new NoSuchElementException("pair iterator exhausted")
          val a = as(i); val b = as(j)
          val x = if a.mentionId < b.mentionId then a else b
          val y = if a.mentionId < b.mentionId then b else a
          j += 1
          if j >= as.size then { i += 1; j = i + 1 }
          CoauthorMentionPair(
            x.mentionId,
            y.mentionId,
            work.workId,
            x.sequence,
            y.sequence,
            work.year,
            work.provenance
          )
        }
      }
    }
    TeamExpansion(t, ps, pairs, 0L, count)
  }
}
object BlockingKeyBuilder {
  def mentionKeys(name: String): Vector[String] = {
    def norm(s: String) = java.text.Normalizer
      .normalize(s, java.text.Normalizer.Form.NFC)
      .toLowerCase(java.util.Locale.ROOT)
      .replaceAll("[\\p{Z}\\s]+", " ")
      .trim;
    val p = norm(name).split("\\s+").filter(_.nonEmpty);
    Vector(
      "b:name:" + norm(name),
      "b:surname:" + p.lastOption.getOrElse(""),
      "b:initial:" + p.headOption
        .flatMap(_.headOption)
        .map(_.toString)
        .getOrElse("") + ":" + p.lastOption.getOrElse("")
    ).filter(_.lastOption.exists(_ != ':')).distinct.sorted
  }
  def keys(work: WorkRecord): Vector[String] = keys(work, work.venueId)
  def keys(work: WorkRecord, venue: Option[String]): Vector[String] = {
    def norm(s: String) = java.text.Normalizer
      .normalize(s, java.text.Normalizer.Form.NFC)
      .toLowerCase(java.util.Locale.ROOT)
      .replaceAll("[\\p{Z}\\s]+", " ")
      .trim
    val names = work.authors.flatMap(a => mentionKeys(a.displayName).map(_.drop(2)))
    val aff = work.authors.flatMap(_.affiliations).map(x => "affiliation:" + norm(x))
    val coauthors =
      if (work.authors.size >= 2)
        Vector("coauthors:" + work.authors.map(a => norm(a.displayName)).sorted.mkString("|"))
      else Vector.empty
    (names ++ aff ++ coauthors ++ Vector(
      "title:" + norm(work.normalizedTitle),
      "year:" + work.year.map(_.toString).getOrElse(""),
      "venue:" + venue.map(norm).getOrElse(""),
      "source:" + work.source.toString.toLowerCase
    )).filter(_.lastOption.exists(_ != ':')).distinct.sorted.map("b:" + _)
  }
}
