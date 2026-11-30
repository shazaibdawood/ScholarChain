package edu.uic.scholarchain.hadoop
import munit.FunSuite
import edu.uic.scholarchain.core.*
final class DblpXmlSuite extends FunSuite {
  private val c = DblpSourceContext(
    "file:/dblp.xml",
    "fixture-v1",
    Identifiers.run(),
    "2026-01-01T00:00:00Z",
    "phase4-test"
  );
  test("safe XML preserves fields and order") {
    val r = DblpXmlNormalizer
      .parse(
        "<inproceedings key=\"x\"><author>Ada</author><author>Ada</author><title>A <i>μ</i> title</title><year>2024</year><booktitle>Conf</booktitle><ee>https://e</ee><url>https://u</url></inproceedings>",
        c
      )
      .toOption
      .get;
    assertEquals(r.work.title, "A μ title");
    assertEquals(r.mentions.map(_.displayName), Vector("Ada", "Ada"));
    assertEquals(r.metadata.urls, Vector("https://u"));
    assertEquals(r.metadata.eeLinks, Vector("https://e"));
    assertEquals(r.work.provenance.observedAt, c.observedAt)
  };
  test("malformed XML rejects") {
    assert(DblpXmlNormalizer.parse("<article key=\"x\"><title>x</article>", c).isLeft);
    assert(
      DblpXmlNormalizer
        .parse("<article key=\"x\"><title>x</title></article><article key=\"y\"/>", c)
        .isLeft
    )
  }
}
