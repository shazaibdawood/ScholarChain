package edu.uic.scholarchain.hadoop
import munit.FunSuite
import java.nio.file.Files
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.lib.input.FileSplit
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.hadoop.mapreduce.TaskAttemptID
final class DblpInputSuite extends FunSuite {
  // Load Hadoop's default resources once; each reader still receives an independent copy.
  private val baseConfiguration = {
    val configuration = new Configuration()
    configuration.size()
    configuration
  }

  private def reader(
      path: java.nio.file.Path,
      start: Long,
      length: Long,
      limit: Int,
      max: Long = Long.MaxValue
  ) = {
    val c = new Configuration(baseConfiguration); c.setInt("phase4.maxRecordBytes", limit);
    c.setLong("phase4.maxRecords", max); val r = new DblpRecordReader();
    r.initialize(
      new FileSplit(new Path(path.toString), start, length, null),
      new TaskAttemptContextImpl(c, new TaskAttemptID())
    );
    r
  }
  test("one-byte splits own real records once and ignore fake comment/CDATA markup") {
    val d = Files.createTempDirectory("dblp-"); val p = d.resolve("x.xml");
    val x =
      """<dblp><!-- <article key="fake"/> --><article key="a"><title><![CDATA[<article key="fake-cdata">]]></title></article><inproceedings key="b"><title>B</title></inproceedings></dblp>""";
    Files.writeString(p, x);
    val seen = (0L until Files.size(p)).flatMap { i =>
      val r = reader(p, i, 1, 10000); val o = scala.collection.mutable.ArrayBuffer.empty[String];
      while (r.nextKeyValue()) o += r.getCurrentKey.get.toString; r.close(); o
    };
    assertEquals(seen.distinct.size, 2); assertEquals(seen.size, 2)
  }
  test("exact UTF-8 byte limit accepts and one less rejects") {
    val d = Files.createTempDirectory("dblp-");
    Vector("<article key=\"a\"><title>μ</title></article>", "<article key=\"a\"/>").zipWithIndex
      .foreach { case (x, i) =>
        val p = d.resolve(i.toString); Files.writeString(p, x);
        val n = x.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        val a = reader(p, 0, n, n); assert(a.nextKeyValue()); a.close();
        val b = reader(p, 0, n, n - 1); intercept[IllegalArgumentException](b.nextKeyValue());
        b.close()
      }
  }
  test("global maxRecords counts prefix publications") {
    val d = Files.createTempDirectory("dblp-"); val p = d.resolve("x");
    val x =
      "<dblp><!-- <article key=\"fake\"/> --><article key=\"a\"/><article key=\"b\"/><article key=\"c\"/></dblp>";
    Files.writeString(p, x); val third = x.indexOf("<article key=\"c\"/>"); assert(third >= 0);
    val r = reader(p, third, 1, 1000, 2); intercept[IllegalArgumentException](r.nextKeyValue());
    r.close()
  }
}
