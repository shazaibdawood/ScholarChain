package edu.uic.scholarchain.phase4

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.hadoop.*
import munit.FunSuite
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.lib.input.FileSplit
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.hadoop.mapreduce.TaskAttemptID
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.jdk.CollectionConverters.*

/** Independent cross-module Phase 4 tests. Fixtures are deliberately fictional. */
final class Phase4AdversarialSuite extends FunSuite {
  private val runId = Identifiers.run()
  private val provenance = Provenance(
    SourceType.Dblp,
    "dblp-fixture",
    "conf/fixture/1",
    "snapshot-fixture-1",
    Some("https://fixture.invalid/dblp/1"),
    Schema.Current,
    runId,
    "synthetic fixture",
    "phase4-test-v1",
    Vector.empty,
    "2026-01-01T00:00:00Z"
  )
  private val normalizationContext = NormalizationContext(
    "https://fixture.invalid/source",
    "snapshot-fixture-1",
    runId,
    "2026-01-01T00:00:00Z",
    "phase4-test-v1",
    runId
  )
  private val dblpContext = DblpSourceContext(
    "https://fixture.invalid/dblp",
    "snapshot-fixture-1",
    runId,
    "2026-01-01T00:00:00Z",
    "phase4-test-v1"
  )

  private def work(authorNames: Vector[String], id: String = "conf/fixture/1"): WorkRecord = {
    val wid = Identifiers.work("dblp", id)
    WorkRecord(
      wid,
      SourceType.Dblp,
      id,
      "Unicode collaboration study",
      "unicode collaboration study",
      Some(2024),
      None,
      None,
      None,
      authorNames.zipWithIndex.map { case (name, index) =>
        AuthorMention(
          s"mention:dblp:${id.replace('/', '_')}:$index",
          name,
          index,
          Map.empty,
          provenance
        )
      },
      None,
      provenance.copy(sourceRecordId = id),
      externalIds = Map("dblp" -> id)
    )
  }

  test("team expansion preserves ordered mentions and emits exact n(n-1)/2 pairs") {
    val expanded =
      PublicationTeamExpander.expand(work(Vector("Ada Lovelace", "张伟", "Ada Lovelace")), 10)
    assertEquals(expanded.team.authorCount, 3)
    assertEquals(
      expanded.team.authorMentionIds,
      Vector(
        "mention:dblp:conf_fixture_1:0",
        "mention:dblp:conf_fixture_1:1",
        "mention:dblp:conf_fixture_1:2"
      )
    )
    assertEquals(expanded.authorPapers.map(_.authorPosition), Vector(0, 1, 2))
    assertEquals(expanded.pairs.size, 3)
    assertEquals(
      expanded.pairs.map(p => (p.authorPositionA, p.authorPositionB)).toVector,
      Vector((0, 1), (0, 2), (1, 2))
    )
    assert(expanded.pairs.forall(p => p.mentionA != p.mentionB))
    assert(expanded.pairs.forall(p => p.provenance.sourceRecordId == "conf/fixture/1"))
  }

  test("same display name remains two distinct mention identities") {
    val expanded = PublicationTeamExpander.expand(work(Vector("Ada Lovelace", "Ada Lovelace")), 10)
    assertEquals(expanded.pairs.size, 1)
    assertNotEquals(expanded.pairs.head.mentionA, expanded.pairs.head.mentionB)
    assertEquals(expanded.pairs.head.authorPositionA, 0)
    assertEquals(expanded.pairs.head.authorPositionB, 1)
  }

  test(
    "oversized teams retain ordered team and author-paper records while streaming complete pairs"
  ) {
    val expanded = PublicationTeamExpander.expand(work(Vector("A", "B", "C", "D")), 3)
    assertEquals(expanded.team.authorCount, 4)
    assertEquals(expanded.authorPapers.size, 4)
    assertEquals(expanded.pairs.take(6).size, 6)
    assertEquals(expanded.pairCount, 6L)
    assertEquals(expanded.excludedPairs, 0L)
  }

  test("a larger non-oversized team emits every unordered pair with stable year and provenance") {
    val expanded = PublicationTeamExpander.expand(work(Vector("A", "B", "C", "D", "E")), 8)
    assertEquals(expanded.pairs.size, 10)
    assertEquals(
      expanded.pairs.map(p => (p.authorPositionA, p.authorPositionB)).toVector,
      Vector((0, 1), (0, 2), (0, 3), (0, 4), (1, 2), (1, 3), (1, 4), (2, 3), (2, 4), (3, 4))
    )
    assert(expanded.pairs.forall(_.year == Some(2024)))
    assert(expanded.pairs.forall(_.provenance.snapshotVersion == "snapshot-fixture-1"))
  }

  test("giant teams are bounded without integer overflow") {
    val names = Vector.tabulate(1000)(i => s"Author $i")
    val expanded = PublicationTeamExpander.expand(work(names, "conf/fixture/giant"), 8)
    assertEquals(expanded.team.authorCount, 1000)
    assertEquals(expanded.authorPapers.size, 1000)
    assertEquals(expanded.pairs.take(32).size, 32)
    assertEquals(expanded.pairCount, 499500L)
    assertEquals(expanded.excludedPairs, 0L)
  }

  test("candidate retention is permutation independent and preserves duplicate/conflict evidence") {
    val first = JsonLine.encode(
      BlockEntity(
        Some(work(Vector("Ada", "Grace"), "conf/fixture/conflict").copy(title = "Title A")),
        Vector.empty,
        None,
        "work",
        provenance
      )
    )
    val second = JsonLine.encode(
      BlockEntity(
        Some(
          work(Vector("Ada", "Grace"), "conf/fixture/conflict")
            .copy(title = "Title B", year = Some(2025))
        ),
        Vector.empty,
        None,
        "work",
        provenance.copy(derivation = "conflict-variant")
      )
    )
    val distinct = JsonLine.encode(
      BlockEntity(
        Some(work(Vector("Ada", "Grace"), "conf/fixture/distinct")),
        Vector.empty,
        None,
        "work",
        provenance
      )
    )
    val values = Vector(first, first, second, distinct)
    def signature(xs: Vector[CandidateRetention]) = xs
      .map(r =>
        (
          JsonLine.encode(r.entity),
          r.observationCount,
          r.duplicateCount,
          r.conflictFingerprints,
          r.variantRefs,
          r.evidence
        )
      )
      .sortBy(_._1)
    val a = CandidateConstruction.retain(values, 8, 8)
    val all =
      values.permutations.map(p => signature(CandidateConstruction.retain(p, 8, 8))).toVector
    assert(all.forall(_ == all.head))
    assertEquals(signature(a), all.head)
    val conflict = a.find(_.entity.work.exists(_.workId.endsWith("conf/fixture/conflict"))).get
    assertEquals(conflict.observationCount, 3L)
    assertEquals(conflict.duplicateCount, 1L)
    assert(conflict.conflictFingerprints.nonEmpty)
    assert(conflict.variantRefs.nonEmpty)
    assert(conflict.evidence.exists(_.startsWith("conflict:")))
    assert(conflict.evidence.exists(_.startsWith("duplicate-count:")))
  }

  test(
    "repair fixture v4 carries valid optional fields and nested mention IDs in every permutation"
  ) {
    for (i <- 0 until 3) {
      val path =
        java.nio.file.Paths.get(s"tests/phase4/repair01/fixtures/candidates-v4-order-$i.jsonl")
      assert(java.nio.file.Files.exists(path), s"missing fixture $path")
      val lines = java.nio.file.Files.readAllLines(path, StandardCharsets.UTF_8)
      assertEquals(lines.size(), 4)
      lines.asScala.foreach { line =>
        val payload = line.substring(line.indexOf('\t') + 1)
        val decoded = JsonLine.decode[BlockEntity](payload)
        assert(decoded.isRight, decoded.left.toOption.getOrElse("fixture decode failed"))
        val w = decoded.toOption.get.work.get
        assertEquals(w.doi, None)
        assertEquals(w.arxivId, None)
        assertEquals(w.abstractTextRef, None)
        assert(w.authors.forall(_.mentionId.matches("^mention:[A-Za-z0-9._:-]+$")))
        assert(decoded.toOption.get.mentions.map(_.mentionId) == w.authors.map(_.mentionId))
      }
    }
  }

  test("one-author and authorless retained works have no pairs") {
    val one = PublicationTeamExpander.expand(work(Vector("Solo")), 10)
    assertEquals(one.team.authorCount, 1)
    assertEquals(one.authorPapers.size, 1)
    assert(!one.pairs.iterator.hasNext)
    val none = PublicationTeamExpander.expand(work(Vector.empty), 10)
    assertEquals(none.team.authorCount, 0)
    assertEquals(none.authorPapers, Vector.empty)
    assert(!none.pairs.iterator.hasNext)
  }

  test("normalizers canonicalize DOI and preserve source provenance") {
    val input =
      """{"id":"https://openalex.org/W123","title":"  A Unicode résumé  ","publication_year":2024,"doi":"https://doi.org/10.1234/ABC.1","authors":["Ada Lovelace"]}"""
    val result = OpenAlexNormalizer.normalize(
      input,
      normalizationContext.copy(
        uri = "https://fixture.invalid/openalex/W123",
        snapshot = "openalex-fixture-1"
      )
    )
    assert(result.isRight)
    val record = result.toOption.get
    assertEquals(record.work.source, SourceType.OpenAlex)
    assertEquals(record.work.sourceRecordId, "https://openalex.org/W123")
    assertEquals(record.work.doi, Some("10.1234/abc.1"))
    assertEquals(record.work.year, Some(2024))
    assertEquals(record.work.title, "A Unicode résumé")
    assertEquals(record.metadata.abstractText, None)
    assertEquals(record.work.provenance.sourceUri, Some("https://fixture.invalid/openalex/W123"))
    assertEquals(record.work.provenance.snapshotVersion, "openalex-fixture-1")
    assertEquals(record.work.provenance.runId, runId)
  }

  test("malformed JSON and missing source identifiers become rejects without leaking content") {
    val malformed = CrossrefNormalizer.normalize(
      "{not-json",
      normalizationContext.copy(uri = "https://fixture.invalid/x", snapshot = "crossref-fixture")
    )
    assert(malformed.isLeft)
    val missing = CrossrefNormalizer.normalize(
      """{"title":"No identifier"}""",
      normalizationContext.copy(uri = "https://fixture.invalid/x", snapshot = "crossref-fixture")
    )
    assert(missing.isLeft)
    val reject = missing.left.toOption.get
    assertEquals(reject.reason, "missing-identifier-v1")
    assert(!reject.detail.contains("No identifier"))
    assert(!reject.detail.contains("fixture.invalid"))
    assertEquals(reject.provenance.snapshotVersion, "crossref-fixture")
    assertEquals(reject.provenance.runId, runId)
    assertEquals(malformed.left.toOption.get.reason, "schema-failure-v1")
  }

  test(
    "external mixed envelopes classify missing identifiers, schema failures, and malformed envelopes"
  ) {
    val mixed =
      """{"message":{"items":[{"DOI":"10.5555/mixed.1","title":["Valid"]},{"title":["Missing DOI"]},{"DOI":"10.5555/mixed.2","published":{"date-parts":[[2024]]}}]}}"""
    val parsed = NativeSourceParser.parse("crossref", mixed, normalizationContext)
    assert(parsed.isRight)
    val bundle = parsed.toOption.get
    assertEquals(bundle.works.size, 1)
    assertEquals(bundle.rejects.size, 2)
    assertEquals(
      bundle.rejects.map(_.reason).toSet,
      Set("missing-identifier-v1", "schema-failure-v1")
    )
    val malformed = NativeSourceParser.parse("crossref", "{bad-json", normalizationContext)
    assert(malformed.isLeft)
    assertEquals(malformed.left.toOption.get.reason, "schema-failure-v1")
  }

  test("DBLP XML parser rejects external entities instead of resolving them") {
    val xml =
      "<!DOCTYPE dblp [<!ENTITY secret SYSTEM \"file:///phase4-test-secret\">]><article key=\"safe/1\"><author>Ada</author><title>&secret;</title></article>"
    val result = DblpXmlNormalizer.parse(
      xml,
      dblpContext.copy(uri = "https://fixture.invalid/xml", snapshot = "snapshot")
    )
    assert(result.isLeft)
    assert(result.left.toOption.exists(_.reason == "malformed-or-unsupported"))
  }

  test("DBLP XML parser preserves multiline title and repeated author mentions") {
    val xml = """<article key="safe/2">
      <author>Ada Lovelace</author>
      <author>Ada Lovelace</author>
      <title> A multiline
        Unicode résumé </title>
      <year>2023</year>
    </article>"""
    val result = DblpXmlNormalizer.parse(
      xml,
      dblpContext.copy(uri = "https://fixture.invalid/xml", snapshot = "snapshot")
    )
    assert(result.isRight)
    val record = result.toOption.get
    assertEquals(record.work.year, Some(2023))
    assertEquals(record.work.authors.map(_.displayName), Vector("Ada Lovelace", "Ada Lovelace"))
    assertNotEquals(record.work.authors.head.mentionId, record.work.authors(1).mentionId)
    assert(record.work.title.contains("Unicode résumé"))
  }

  test("DBLP XML parser rejects malformed closing tags") {
    val malformed = "<article key=\"safe/3\"><author>Ada</author><title>Broken</article>"
    assert(
      DblpXmlNormalizer
        .parse(
          malformed,
          dblpContext.copy(uri = "https://fixture.invalid/xml", snapshot = "snapshot")
        )
        .isLeft
    )
  }

  test("OpenAlex native authorships preserve IDs, institutions, topics, and numeric year") {
    val input =
      """{"id":"https://openalex.org/W999","display_name":"Native shape","publication_year":2022,"authorships":[{"author":{"id":"https://openalex.org/A1","display_name":"Ada"},"institutions":[{"id":"https://openalex.org/I1","display_name":"UIC"}]}],"topics":[{"id":"https://openalex.org/T1","display_name":"Systems"}]}"""
    val context = normalizationContext.copy(
      uri = "https://fixture.invalid/openalex/W999",
      snapshot = "snapshot"
    )
    val result = OpenAlexNormalizer.normalize(input, context)
    assert(result.isRight)
    val bundle = NativeSourceParser.parse("openalex", input, context).toOption.get
    assertEquals(bundle.works.size, 1)
    assertEquals(bundle.topics.map(_.label), Vector("Systems"))
    assertEquals(bundle.institutions.map(_.name), Vector("UIC"))
    assert(bundle.topics.head.externalIds.values.exists(_.contains("T1")))
    assert(bundle.institutions.head.externalIds.values.exists(_.contains("I1")))
    val record = result.toOption.get
    assertEquals(record.work.year, Some(2022))
    assertEquals(record.work.authors.map(_.displayName), Vector("Ada"))
    assertEquals(record.work.authors.head.externalIds.get("openalex-author"), Some("A1"))
    assertEquals(record.work.authors.head.affiliations, Vector("UIC"))
    assert(record.metadata.rawIdentifiers.values.exists(_.contains("W999")))
  }

  test("Crossref native title, author array, and published date are retained") {
    val input =
      """{"DOI":"10.1234/native.1","title":["Native title"],"container-title":["Synthetic Venue"],"published":{"date-parts":[[2021,6,1]]},"author":[{"ORCID":"https://orcid.org/0000-0002-1694-233X","given":"Ada","family":"Lovelace","affiliation":[{"name":"UIC"}]}]}"""
    val result = CrossrefNormalizer.normalize(
      input,
      normalizationContext.copy(
        uri = "https://fixture.invalid/crossref/10.1234/native.1",
        snapshot = "snapshot"
      )
    )
    assert(result.isRight)
    val record = result.toOption.get
    assertEquals(record.work.doi, Some("10.1234/native.1"))
    assertEquals(record.work.year, Some(2021))
    assertEquals(record.work.title, "Native title")
    assertEquals(record.work.authors.map(_.displayName), Vector("Ada Lovelace"))
    assertEquals(record.work.authors.head.externalIds.get("orcid"), Some("0000-0002-1694-233X"))
    assertEquals(record.work.authors.head.affiliations, Vector("UIC"))
    assertEquals(record.metadata.venue, Some("Synthetic Venue"))
  }

  test("ORCID person profile with no works does not fabricate a WorkRecord") {
    val input =
      """{"orcid-identifier":{"path":"0000-0002-1694-233X"},"person":{"name":{"given-names":{"value":"Ada"},"family-name":{"value":"Lovelace"}}},"activities-summary":{}}"""
    val result = OrcidNormalizer.normalizeProfile(
      input,
      normalizationContext.copy(
        uri = "https://fixture.invalid/orcid/0000-0002-1694-233X",
        snapshot = "snapshot"
      )
    )
    assert(result.isRight)
    val profile = result.toOption.get
    assertEquals(profile.mention.displayName, "Ada Lovelace")
    assertEquals(profile.sourceIdentifier, "0000-0002-1694-233X")
    assert(!profile.rawIdentifiers.contains("work"))
  }

  test("OpenAlex nested author enrichment stays mention-local and preserves ORCID") {
    val input =
      """{"id":"https://openalex.org/W900001","display_name":"Affiliation isolation","publication_year":2024,"authorships":[{"author":{"id":"https://openalex.org/A1","display_name":"Ada","orcid":"https://orcid.org/0000-0002-1694-233X"},"institutions":[{"id":"https://openalex.org/I1","display_name":"UIC"}]},{"author":{"id":"https://openalex.org/A2","display_name":"Grace","orcid":"https://orcid.org/0000-0003-0655-7347"},"institutions":[{"id":"https://openalex.org/I2","display_name":"MIT"}]}]}"""
    val result = OpenAlexNormalizer.normalize(input, normalizationContext)
    assert(
      result.isRight,
      result.left.toOption.map(_.detail).getOrElse("OpenAlex normalization failed")
    )
    val record = result.toOption.get
    assertEquals(record.work.authors, record.mentions)
    assertEquals(record.mentions.map(_.displayName), Vector("Ada", "Grace"))
    assertEquals(record.mentions.map(_.affiliations), Vector(Vector("UIC"), Vector("MIT")))
    assertEquals(record.mentions.map(_.externalIds("openalex-author")), Vector("A1", "A2"))
    assertEquals(
      record.mentions.map(_.externalIds("orcid")),
      Vector("0000-0002-1694-233X", "0000-0003-0655-7347")
    )
    assert(!record.mentions.head.affiliations.contains("MIT"))
    assert(!record.mentions(1).affiliations.contains("UIC"))
  }

  test("source abstracts preserve OpenAlex inverted-index order and Crossref metadata") {
    val openAlex =
      """{"id":"https://openalex.org/W910001","display_name":"Abstract fixture","publication_year":2024,"abstract_inverted_index":{"Second":[1],"First":[0],"word":[2]}}"""
    val oa = OpenAlexNormalizer.normalize(
      openAlex,
      normalizationContext.copy(uri = "https://fixture.invalid/openalex/W910001")
    )
    assert(oa.isRight, oa.left.toOption.map(_.detail).getOrElse("OpenAlex normalization failed"))
    val oaRecord = oa.toOption.get
    assertEquals(oaRecord.metadata.abstractText, Some("First Second word"))
    assertEquals(
      oaRecord.work.abstractTextRef,
      Some(s"metadata:${oaRecord.work.workId}#abstractText")
    )
    val crossref =
      """{"DOI":"10.1234/abstract.1","title":["Abstract fixture"],"abstract":"<jats:p>Crossref abstract text.</jats:p>","author":[{"family":"OnlyFamily"},{"name":"Consortium"}]}"""
    val cr = CrossrefNormalizer.normalize(
      crossref,
      normalizationContext.copy(uri = "https://fixture.invalid/crossref/abstract.1")
    )
    assert(cr.isRight)
    val crRecord = cr.toOption.get
    assertEquals(crRecord.metadata.abstractText, Some("<jats:p>Crossref abstract text.</jats:p>"))
    assertEquals(crRecord.mentions.map(_.displayName), Vector("OnlyFamily", "Consortium"))
    assertEquals(crRecord.mentions.map(_.sequence), Vector(0, 1))
    assertEquals(
      crRecord.work.abstractTextRef,
      Some(s"metadata:${crRecord.work.workId}#abstractText")
    )
  }

  test("identifier normalizer rejects blank and unsupported values while preserving Unicode") {
    assertEquals(IdentifierNormalizer.canonical("doi", " 10.1234/AbC.1 "), Some("10.1234/abc.1"))
    assertEquals(IdentifierNormalizer.canonical("doi", "not-a-doi"), None)
    assertEquals(
      IdentifierNormalizer.canonical("openalex-work", "https://openalex.org/W123"),
      Some("W123")
    )
    assertEquals(IdentifierNormalizer.canonical("doi", ""), None)
    assertEquals(IdentifierNormalizer.canonical("unsupported", "résumé"), None)
  }

  test("blocking keys collapse whitespace and exclude control characters") {
    val first = work(Vector("Common Name"), "conf/fixture/block-one").copy(
      title = "A\n  multiline\tblock",
      normalizedTitle = "a\n  multiline\tblock"
    )
    val second = first.copy(title = "A multiline block", normalizedTitle = "a multiline block")
    val firstKeys = BlockingKeyBuilder.keys(first)
    val secondKeys = BlockingKeyBuilder.keys(second)
    assertEquals(firstKeys, secondKeys)
    assert(firstKeys.forall(key => !key.exists(_.isControl)))
  }

  test("split-aware DBLP reader returns complete publication records at forced split boundaries") {
    val xml = "<dblp><article key=\"a\"><author>Ada</author><title>One</title></article>" +
      "<inproceedings key=\"b\"><author>张伟</author><title>Two</title></inproceedings></dblp>"
    val path = Files.createTempFile("phase4-dblp", ".xml")
    try {
      Files.writeString(path, xml, StandardCharsets.UTF_8)
      val conf = new Configuration(false)
      conf.set("fs.defaultFS", "file:///" + path.getRoot.toString.replace('\\', '/'))
      conf.setInt("phase4.maxRecordBytes", 1024 * 1024)
      val context = new TaskAttemptContextImpl(conf, new TaskAttemptID())
      val values = scala.collection.mutable.ArrayBuffer.empty[String]
      val bytes = xml.getBytes(StandardCharsets.UTF_8)
      val starts = Vector(0L, 1L, 7L, 18L, bytes.length - 1L).distinct.sorted
      starts.zipWithIndex.foreach { case (start, index) =>
        val end = if index + 1 < starts.size then starts(index + 1) else bytes.length.toLong
        val reader = new DblpRecordReader
        reader.initialize(
          new FileSplit(new Path(path.toUri), start, end - start, Array.empty),
          context
        )
        while (reader.nextKeyValue()) values += reader.getCurrentValue.toString
        reader.close()
      }
      val keys = values.flatMap(_.split("key=\"").drop(1).headOption.map(_.takeWhile(_ != '"')))
      assertEquals(keys.toSet, Set("a", "b"))
      assertEquals(keys.groupBy(identity).view.mapValues(_.size).toMap, Map("a" -> 1, "b" -> 1))
      assert(values.forall(v => v.contains("</article>") || v.contains("</inproceedings>")))
    } finally Files.deleteIfExists(path)
  }
}
