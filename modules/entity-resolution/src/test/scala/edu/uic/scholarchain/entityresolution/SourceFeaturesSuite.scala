package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import munit.FunSuite

class SourceFeaturesSuite extends FunSuite {
  private val run = "run-00000000-0000-4000-8000-000000000000"
  private val p = Provenance(
    SourceType.Crossref,
    "fixture",
    "r1",
    "v1",
    None,
    1,
    run,
    "test",
    "phase5",
    Vector.empty,
    "2020-01-01T00:00:00Z"
  )
  private def candidate(a: String, b: String, t: MatchEntityType = MatchEntityType.Work) =
    MatchCandidate(
      Identifiers.candidateId(t, a, b, "p", "f"),
      t,
      a,
      b,
      if (t == MatchEntityType.Work) Some(a) else None,
      None,
      if (t == MatchEntityType.Work) Some(b) else None,
      None,
      Map("exact_doi" -> 1d),
      "f",
      "p",
      p
    )
  private def work(id: String, doi: Option[String], title: String, author: String) = WorkRecord(
    id,
    SourceType.Crossref,
    id,
    title,
    title,
    Some(2020),
    None,
    doi,
    None,
    Vector(
      AuthorMention("mention:" + Identifiers.sha256(Seq(id, author)), author, 0, Map.empty, p)
    ),
    None,
    p
  )

  test("producer exact flags cannot create evidence without typed context") {
    val a = Identifiers.work("doi", "10.1000/a")
    val b = Identifiers.work("doi", "10.1000/b")
    val f = FeatureEngineering.forCandidate(candidate(a, b))
    assertEquals(f.path, "unresolved-missing-context")
    assertEquals(f.values("policy_score"), 0d)
  }

  test("normalization canonicalizes DOI prefixes and Unicode punctuation") {
    assertEquals(Normalization.doi("https://doi.org/10.1000/ABC"), "10.1000/abc")
    assertEquals(Normalization.text(" Héllo,   world! "), "héllo world")
  }

  test("researcher names alone remain ineligible") {
    val a = Identifiers.researcher("scholarchain", None, "a", "one")
    val b = Identifiers.researcher("scholarchain", None, "b", "two")
    val f = FeatureEngineering.fromContext(
      candidate(a, b, MatchEntityType.Researcher),
      Phase4SourceContext(Vector.empty, Vector.empty, Vector.empty)
    )
    assertEquals(f.values("eligibility_flag"), 0d)
    assertEquals(f.values("unresolved_flag"), 1d)
  }

  test("missing context is explicit rather than zero-valued agreement") {
    val a = Identifiers.work("doi", "10.1000/a")
    val b = Identifiers.work("doi", "10.1000/b")
    val f = FeatureEngineering.fromContext(
      candidate(a, b),
      Phase4SourceContext(Vector.empty, Vector.empty, Vector.empty)
    )
    assertEquals(f.path, "unresolved-missing-evidence")
    assert(!f.values.contains("titleSimilarity"))
  }

  test("typed DOI evidence is exact and uses source records") {
    val a = Identifiers.work("dblp", "rec-a")
    val b = Identifiers.work("dblp", "rec-b")
    val ctx = Phase4SourceContext(
      Vector(
        work(a, Some("10.1000/ABC"), "<i>Shared</i> title", "Ada Lovelace"),
        work(b, Some("10.1000/abc"), "shared title", "Ada Lovelace")
      ),
      Vector.empty,
      Vector.empty
    )
    val f = FeatureEngineering.fromContext(candidate(a, b), ctx)
    assertEquals(f.path, "exact-identifier")
    assertEquals(f.values("policy_score"), 1d)
  }

  test("different full names with the same initials do not form bibliographic identity") {
    val a = Identifiers.work("dblp", "rec-a")
    val b = Identifiers.work("dblp", "rec-b")
    val ctx = Phase4SourceContext(
      Vector(
        work(a, None, "same title", "Adam Baker"),
        work(b, None, "same title", "Andrew Black")
      ),
      Vector.empty,
      Vector.empty
    )
    val f = FeatureEngineering.fromContext(candidate(a, b), ctx)
    assert(f.path != "deterministic-bibliographic")
  }

  test("citation neighborhood is source supplied and remains missing when one side is absent") {
    val a = Identifiers.work("dblp", "rec-cite-a")
    val b = Identifiers.work("dblp", "rec-cite-b")
    val works = Vector(
      work(a, None, "citation work a", "Ada Lovelace"),
      work(b, None, "citation work b", "Ada Lovelace")
    )
    val supplied = Phase4SourceContext(
      works = works,
      mentions = Vector.empty,
      profiles = Vector.empty,
      researchers = Vector.empty,
      metadata = Vector(
        Phase4Metadata(a, Map.empty, p, Vector("10.1000/shared", "10.1000/left-only")),
        Phase4Metadata(b, Map.empty, p, Vector("10.1000/shared", "10.1000/right-only"))
      ),
      exactIndex = Vector.empty,
      blockReports = Vector.empty
    )
    val present = FeatureEngineering.fromContext(candidate(a, b), supplied)
    assertEquals(present.values("citation_context_missing"), 0d)
    assertEquals(present.values("citationNeighborhoodJaccard"), 1d / 3d)

    val missing = FeatureEngineering.fromContext(
      candidate(a, b),
      supplied.copy(metadata = Vector(Phase4Metadata(a, Map.empty, p, Vector("10.1000/shared"))))
    )
    assertEquals(missing.values("citation_context_missing"), 1d)
    assert(!missing.values.contains("citationNeighborhoodJaccard"))
  }

  test("conflicting authoritative exact index is terminal and entity scoped") {
    val a = Identifiers.work("dblp", "index-a")
    val b = Identifiers.work("dblp", "index-b")
    def context(index: Phase4ExactIndex, sourceWorks: Vector[WorkRecord] = Vector.empty) =
      Phase4SourceContext(
        works = sourceWorks,
        mentions = Vector.empty,
        profiles = Vector.empty,
        researchers = Vector.empty,
        metadata = Vector.empty,
        exactIndex = Vector(index),
        blockReports = Vector.empty
      )
    val sourceWorks = Vector(
      work(a, Some("10.1000/shared"), "same title", "Ada Lovelace"),
      work(b, Some("10.1000/shared"), "same title", "Ada Lovelace")
    )
    val conflict = FeatureEngineering.fromContext(
      candidate(a, b),
      context(Phase4ExactIndex("doi:10.1000/conflict", Vector(a), conflict = true), sourceWorks)
    )
    assertEquals(conflict.path, "conflict")
    assertEquals(conflict.values("authoritative_id_conflict"), 1d)
    val unrelated = FeatureEngineering.fromContext(
      candidate(a, b),
      context(
        Phase4ExactIndex("doi:10.1000/conflict", Vector("work:doi:10.1000/other"), conflict = true),
        sourceWorks
      )
    )
    assert(!unrelated.values.contains("authoritative_id_conflict"))
    val cleanExact = FeatureEngineering.fromContext(
      candidate(a, b),
      context(Phase4ExactIndex("doi:10.1000/conflict", Vector(a), conflict = false), sourceWorks)
    )
    assertEquals(cleanExact.path, "exact-identifier")

    val ra = Identifiers.researcher("scholarchain", None, "index-ra", "one")
    val rb = Identifiers.researcher("scholarchain", None, "index-rb", "two")
    val workNamespaceOnResearcher = FeatureEngineering.fromContext(
      candidate(ra, rb, MatchEntityType.Researcher),
      context(Phase4ExactIndex("doi:10.1000/conflict", Vector(ra), conflict = true))
    )
    assert(!workNamespaceOnResearcher.values.contains("authoritative_id_conflict"))
    val personNamespaceOnWork = FeatureEngineering.fromContext(
      candidate(a, b),
      context(Phase4ExactIndex("orcid:0000-0000-0000-0000", Vector(a), conflict = true))
    )
    assert(!personNamespaceOnWork.values.contains("authoritative_id_conflict"))
  }
}
