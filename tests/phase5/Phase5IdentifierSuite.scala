package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.*
import munit.FunSuite

/**
  * Independent source-context identifier matrix. The records below are typed
  * Phase 4 observations; no exact_* producer feature flags are supplied.
  */
final class Phase5IdentifierSuite extends FunSuite {
  private val runId = "run-c241111a-9085-4764-a348-bbf951506d2f"

  private def provenance(source: SourceType = SourceType.ScholarChain, id: String = "phase5-identifier") =
    Provenance(source, "phase5-identifier", id, "phase5-identifier-snapshot", Some("https://fixture.invalid/phase5"), 1, runId, "test", "phase5-identifier-policy", Vector.empty, "2026-01-01T00:00:00Z")

  private def mention(id: String, name: String, ids: Map[String, String] = Map.empty, affiliations: Vector[String] = Vector.empty) =
    AuthorMention(id, name, 0, ids, provenance(), affiliations = affiliations)

  private def work(
      id: String,
      title: String,
      year: Int = 2024,
      ids: Map[String, String] = Map.empty,
      doi: Option[String] = None,
      arxiv: Option[String] = None,
      author: AuthorMention
  ) =
    WorkRecord(id, SourceType.Crossref, id, title, title, Some(year), None, doi, arxiv, Vector(author), None, provenance(SourceType.Crossref, id), externalIds = ids)

  private def context(
      works: Vector[WorkRecord] = Vector.empty,
      mentions: Vector[AuthorMention] = Vector.empty,
      metadata: Vector[Phase4Metadata] = Vector.empty,
      profiles: Vector[Phase4Profile] = Vector.empty,
      exact: Vector[Phase4ExactIndex] = Vector.empty
  ) = Phase4SourceContext(works, mentions, profiles, Vector.empty, metadata, exact, Vector.empty)

  private def candidate(n: Int, entityType: MatchEntityType, source: String, target: String): MatchCandidate =
    MatchCandidate(
      f"candidate:identifier:$n%064x",
      entityType,
      source,
      target,
      if entityType == MatchEntityType.Work then Some(source) else None,
      if entityType == MatchEntityType.Researcher then Some(source) else None,
      if entityType == MatchEntityType.Work then Some(target) else None,
      if entityType == MatchEntityType.Researcher then Some(target) else None,
      Map.empty,
      "phase5-identifier-features",
      "phase5-identifier-policy",
      provenance()
    )

  private def resolve(c: MatchCandidate, ctx: Phase4SourceContext): ResolutionBatch =
    Phase5Resolver.resolve(Vector(c), ResolutionContext(runId = runId, sourceContext = Some(ctx)))

  test("typed DOI, arXiv, OpenAlex work, Semantic Scholar work, and repository identifiers normalize") {
    val author = mention("mention:phase5-id-work-author", "Ada Lovelace")
    val pairs = Vector(
      (work("work:dblp:phase5-doi-left", "DOI work", ids = Map.empty, doi = Some("https://doi.org/10.1234/ABC.1"), author = author),
       work("work:crossref:phase5-doi-right", "DOI work", doi = Some("DOI:10.1234/abc.1"), author = author)),
      (work("work:dblp:phase5-arxiv-left", "arXiv work", ids = Map("arxiv" -> "https://arxiv.org/abs/2301.12345v2"), arxiv = Some("2301.12345v2"), author = author),
       work("work:crossref:phase5-arxiv-right", "arXiv work", ids = Map("arxiv" -> "arXiv:2301.12345"), arxiv = Some("2301.12345"), author = author)),
      (work("work:dblp:phase5-openalex-left", "OpenAlex work", ids = Map("openalex-work" -> "https://openalex.org/W12345"), author = author),
       work("work:crossref:phase5-openalex-right", "OpenAlex work", ids = Map("openalex-work" -> "W12345"), author = author)),
      (work("work:dblp:phase5-semantic-left", "Semantic work", ids = Map("semantic-scholar" -> "https://www.semanticscholar.org/paper/AbC123"), author = author),
       work("work:crossref:phase5-semantic-right", "Semantic work", ids = Map("semantic-scholar" -> "abc123"), author = author)),
      (work("work:dblp:phase5-repository-left", "Repository work", ids = Map("repository-url" -> "HTTPS://Repo.Example.org/Paper/1"), author = author),
       work("work:crossref:phase5-repository-right", "Repository work", ids = Map("repository-url" -> "https://repo.example.org/Paper/1"), author = author))
    )
    val allWorks = pairs.flatMap(pair => Vector(pair._1, pair._2))
    val ctx = context(allWorks, Vector(author))
    val results = pairs.zipWithIndex.map { case ((left, right), i) => resolve(candidate(i + 1, MatchEntityType.Work, left.workId, right.workId), ctx) }
    assert(results.forall(_.accepted.size == 1), results.map(r => r.unresolved ++ r.conflicts).mkString(";"))
    assert(results.forall(_.accepted.head.reasonCodes.exists(_.contains("path:exact-identifier"))))
  }

  test("repository URL host matching is case-insensitive while path matching remains case-sensitive") {
    val author = mention("mention:phase5-repository-author", "Ada Lovelace")
    val left = work("work:dblp:phase5-repository-case-left", "Repository A", ids = Map("repository-url" -> "https://Repo.Example.org/Repo/PaperA"), author = author)
    val samePath = work("work:crossref:phase5-repository-case-same", "Repository A", ids = Map("repository-url" -> "https://repo.example.org/Repo/PaperA"), author = author)
    val differentPath = work("work:crossref:phase5-repository-case-different", "Repository A", ids = Map("repository-url" -> "https://repo.example.org/repo/papera"), author = author)
    val same = resolve(candidate(10, MatchEntityType.Work, left.workId, samePath.workId), context(Vector(left, samePath), Vector(author)))
    val different = resolve(candidate(11, MatchEntityType.Work, left.workId, differentPath.workId), context(Vector(left, differentPath), Vector(author)))
    assertEquals(same.accepted.size, 1)
    assertEquals(different.accepted.size, 0)
  }

  test("typed ORCID, OpenAlex author, and Semantic Scholar author identifiers normalize from URL and bare forms") {
    val pairs = Vector(
      (mention("mention:phase5-orcid-left", "Ada Lovelace", Map("orcid" -> "https://orcid.org/0000-0002-1694-233X")), mention("mention:phase5-orcid-right", "Ada Lovelace", Map("orcid" -> "0000-0002-1694-233X"))),
      (mention("mention:phase5-openalex-author-left", "Ada Lovelace", Map("openalex-author" -> "https://openalex.org/A12345")), mention("mention:phase5-openalex-author-right", "Ada Lovelace", Map("openalex-author" -> "A12345"))),
      (mention("mention:phase5-semantic-author-left", "Ada Lovelace", Map("semantic-scholar-author" -> "https://www.semanticscholar.org/author/12345")), mention("mention:phase5-semantic-author-right", "Ada Lovelace", Map("semantic-scholar-author" -> "12345")))
    )
    val ctx = context(mentions = pairs.flatMap(p => Vector(p._1, p._2)))
    val results = pairs.zipWithIndex.map { case ((left, right), i) => resolve(candidate(i + 20, MatchEntityType.Researcher, left.mentionId, right.mentionId), ctx) }
    assert(results.forall(_.accepted.size == 1))
    assert(results.forall(_.accepted.head.reasonCodes.exists(_.contains("path:exact-identifier"))))
  }

  test("author IDs cannot establish Work identity, and Work IDs cannot establish Researcher identity") {
    val authorA = mention("mention:phase5-cross-type-a", "Ada Lovelace", Map("openalex-author" -> "A12345"))
    val authorB = mention("mention:phase5-cross-type-b", "Ada Lovelace", Map("openalex-author" -> "A12345"))
    val workA = work("work:dblp:phase5-cross-type-a", "Unrelated work A", 2020, Map("openalex-author" -> "A12345"), author = authorA)
    val workB = work("work:crossref:phase5-cross-type-b", "Unrelated work B", 2021, Map("openalex-author" -> "A12345"), author = authorB)
    val workResult = resolve(candidate(30, MatchEntityType.Work, workA.workId, workB.workId), context(Vector(workA, workB), Vector(authorA, authorB)))
    assertEquals(workResult.accepted.size, 0)

    val workIdA = mention("mention:phase5-cross-type-work-a", "Ada Lovelace", Map("openalex-work" -> "W12345"))
    val workIdB = mention("mention:phase5-cross-type-work-b", "Ada Lovelace", Map("openalex-work" -> "W12345"))
    val researcherResult = resolve(candidate(31, MatchEntityType.Researcher, workIdA.mentionId, workIdB.mentionId), context(mentions = Vector(workIdA, workIdB)))
    assertEquals(researcherResult.accepted.size, 0)
  }

  test("name order, Unicode normalization, markup, and initials preserve uncertainty without corroboration") {
    val comma = mention("mention:phase5-name-comma", "Doe, Jane", affiliations = Vector.empty)
    val reordered = mention("mention:phase5-name-reordered", "Jane Doe", affiliations = Vector.empty)
    val unicodeA = mention("mention:phase5-name-unicode-a", "Jörg Müller")
    val unicodeB = mention("mention:phase5-name-unicode-b", "Jörg Müller")
    val initialsA = mention("mention:phase5-name-initial-a", "J. Smith")
    val initialsB = mention("mention:phase5-name-initial-b", "John Smith")
    val ctx = context(mentions = Vector(comma, reordered, unicodeA, unicodeB, initialsA, initialsB))
    val commaCandidate = candidate(40, MatchEntityType.Researcher, comma.mentionId, reordered.mentionId)
    val unicodeCandidate = candidate(41, MatchEntityType.Researcher, unicodeA.mentionId, unicodeB.mentionId)
    val initialsCandidate = candidate(42, MatchEntityType.Researcher, initialsA.mentionId, initialsB.mentionId)
    val commaFeatures = FeatureEngineering.fromContext(commaCandidate, ctx)
    assertEquals(commaFeatures.values.get("nameSimilarity"), Some(1d))
    assertEquals(FeatureEngineering.fromContext(unicodeCandidate, ctx).values.get("nameSimilarity"), Some(1d))
    assert(FeatureEngineering.fromContext(initialsCandidate, ctx).values.getOrElse("nameSimilarity", 0d) < 1d)
    val outputs = Vector(commaCandidate, unicodeCandidate, initialsCandidate).map(c => resolve(c, ctx))
    assert(outputs.forall(_.accepted.isEmpty))
    assert(outputs.forall(_.unresolved.nonEmpty))
  }

  test("title markup normalizes as bibliographic evidence, while missing citation context remains explicit") {
    val author = mention("mention:phase5-title-author", "Ada Lovelace")
    val left = work("work:dblp:phase5-title-left", "<i>Deep</i> &amp; Learning", author = author)
    val right = work("work:crossref:phase5-title-right", "Deep and Learning", author = author)
    val result = resolve(candidate(50, MatchEntityType.Work, left.workId, right.workId), context(Vector(left, right), Vector(author)))
    assert(result.accepted.nonEmpty)
    assertEquals(result.accepted.head.features.get("citation_context_missing"), Some(1d))
  }

  test("duplicate authoritative source variants become conflict and retain full variant provenance") {
    val author = mention("mention:phase5-variant-author", "Ada Lovelace")
    val id = "work:dblp:phase5-variant"
    val first = work(id, "Variant title A", author = author)
    val second = work(id, "Variant title B", year = 2025, author = author)
    val target = work("work:crossref:phase5-variant-target", "Target", year = 2023, author = author)
    val c = candidate(60, MatchEntityType.Work, id, target.workId)
    val result = resolve(c, context(Vector(first, second, target), Vector(author)))
    assertEquals(result.accepted.size, 0)
    assertEquals(result.conflicts.size, 1)
    assert(result.conflicts.head.reasonCodes.exists(_.contains("authoritative-conflict")))
    assertEquals(result.retainedCandidates.size, 1)
    assert(result.conflicts.head.provenance.parentIds.isEmpty)
  }

  test("strict adjudication rejects foreign source IDs, malformed reason codes, and unknown fields") {
    val request = AdjudicationRequest("candidate:identifier:" + "a" * 64, "Work", "work:doi:10.1234/a", "work:doi:10.1234/b", Map.empty, Vector("source.title"), Map("source.title" -> "A"))
    val foreign = AdjudicationResponse(request.candidateId, AdjudicationDecision.Accept, 0.9, Vector("supported"), Vector("source.title"), Some("work:doi:10.1234/other"), Some(request.targetId))
    assertEquals(Adjudication.validate(request, foreign), Left("source-target-mismatch"))
    val badReason = foreign.copy(sourceId = Some(request.sourceId), reasonCodes = Vector("not valid"))
    assertEquals(Adjudication.validate(request, badReason), Left("invalid-reason-codes"))
    val unknownField = "{\"candidateId\":\"" + request.candidateId + "\",\"decision\":\"accept\",\"confidence\":0.9,\"reasonCodes\":[\"supported\"],\"evidenceRefs\":[\"source.title\"],\"unexpected\":true}"
    assertEquals(Adjudication.parseAndValidate(request, unknownField), Left("unexpected-fields"))
  }
}
