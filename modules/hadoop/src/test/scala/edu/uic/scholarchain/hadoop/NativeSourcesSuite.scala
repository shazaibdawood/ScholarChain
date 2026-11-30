package edu.uic.scholarchain.hadoop

import munit.FunSuite
import java.nio.file.{Files, Path}

final class NativeSourcesSuite extends FunSuite {
  private val run = "run-123e4567-e89b-42d3-a456-426614174000"
  private val c = NormalizationContext(
    "fixture://native",
    "synthetic-native-v1",
    run,
    "2026-01-01T00:00:00Z",
    "phase4-bounded-v1",
    "source-run-1"
  )
  test("Crossref message container preserves DOI and ordered authors") {
    val input =
      """{"message":{"items":[{"DOI":"10.0000/synthetic-1","title":["Synthetic bibliographic fixture"],"author":[{"given":"Test","family":"Author"}],"published":{"date-parts":[[2024]]}}]}}"""
    val out = NativeSourceParser.parse("crossref", input, c).toOption.get
    assertEquals(out.works.head.work.doi, Some("10.0000/synthetic-1"));
    assertEquals(out.works.head.mentions.head.sequence, 0)
  }
  test("ORCID person is a profile and never a work") {
    val input =
      """{"orcid-identifier":{"path":"0000-0002-1694-233X"},"person":{"name":{"given-names":{"value":"Mamoru"},"family-name":{"value":"Shoji"}}}}"""
    val out = NativeSourceParser.parse("orcid", input, c).toOption.get
    assertEquals(out.works, Vector.empty); assertEquals(out.profiles.size, 1)
  }
  test("OpenAlex native fields retain numeric year, author IDs, topics, and institutions") {
    val input =
      """{"id":"https://openalex.org/W123","title":"Native work","publication_year":2020,"topics":[{"id":"https://openalex.org/T1","display_name":"Fusion"}],"authorships":[{"author":{"id":"https://openalex.org/A9","orcid":"https://orcid.org/0000-0002-1694-233X","display_name":"A Researcher"},"affiliations":[{"raw_affiliation_string":"Institute X"}],"institutions":[{"display_name":"Institute X"}]}]}"""
    val out = NativeSourceParser
      .parse("openalex", input, c)
      .fold(e => throw new RuntimeException(e.detail), identity)
    assertEquals(out.works.head.work.year, Some(2020));
    assertEquals(out.works.head.mentions.head.externalIds("openalex-author"), "A9");
    assertEquals(out.topics.size, 1); assertEquals(out.institutions.size, 1)
  }
  test("acquired native portfolio keeps source counts and provenance") {
    def root(start: Path): Path = Iterator
      .iterate(start)(_.getParent)
      .takeWhile(_ != null)
      .find(p => Files.exists(p.resolve("datasets/dataset-manifest.yaml")))
      .get
    val base = root(Path.of(".").toAbsolutePath.normalize()).resolve("datasets/samples/acquired")
    def read(name: String) = scala.io.Source.fromFile(base.resolve(name).toFile, "UTF-8").mkString
    val oa = NativeSourceParser.parse("openalex", read("openalex.metadata"), c).toOption.get
    val cr = NativeSourceParser.parse("crossref", read("crossref.metadata"), c).toOption.get
    val or = NativeSourceParser.parse("orcid", read("orcid.metadata"), c).toOption.get
    assertEquals(oa.works.size, 4); assertEquals(cr.works.size, 4); assertEquals(or.works.size, 0);
    assertEquals(or.profiles.size, 1)
    assert(oa.works.exists(_.work.year.nonEmpty));
    assert(oa.works.forall(_.work.provenance.parentIds.contains(c.sourceRunId)))
    assert(cr.works.forall(_.work.externalIds.contains("source-record-id")))
  }
  test("malformed native work is rejected with actionable source reason") {
    val out = NativeSourceParser
      .parse("crossref", "{\"message\":{\"items\":[{\"title\":[\"missing id\"]}]}}", c)
      .toOption
      .get
    assertEquals(out.works, Vector.empty); assert(out.rejects.head.detail.nonEmpty)
  }
  test("reject reason code distinguishes typed missing identifiers from malformed text") {
    val missing = NativeSourceParser
      .parse("crossref", "{\"message\":{\"items\":[{\"title\":[\"Synthetic\"]}]}}", c)
      .toOption
      .get
    assertEquals(missing.rejects.head.reason, "missing-identifier-v1")
    val malformed = NativeSourceParser
      .parse("crossref", "{bad-json missing source identifier", c)
      .left
      .toOption
      .map(_.reason)
      .getOrElse("unexpected-bundle")
    assertEquals(malformed, "schema-failure-v1")
  }
  test("Crossref family-only and literal names retain author positions") {
    val in =
      """{"message":{"items":[{"DOI":"10.0000/names","title":["Names"],"author":[{"family":"Solo"},{"name":"Literal"}] }]}}"""
    val out = NativeSourceParser.parse("crossref", in, c).toOption.get
    assertEquals(out.works.head.mentions.map(_.displayName), Vector("Solo", "Literal"))
  }
  test("raw and canonical OpenAlex author IDs coexist") {
    val in =
      """{"id":"https://openalex.org/W123","title":"IDs","publication_year":2020,"authorships":[{"author":{"id":"https://openalex.org/A9","orcid":"https://orcid.org/0000-0002-1694-233X","display_name":"Author"}}]}"""
    val out =
      NativeSourceParser.parse("openalex", in, c).toOption.get.works.head.mentions.head.externalIds
    assert(out.contains("source-raw-openalex-author")); assert(out.contains("openalex-author"));
    assert(out.contains("source-raw-orcid")); assert(out.contains("orcid"))
  }
}
