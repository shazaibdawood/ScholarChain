package edu.uic.scholarchain.hadoop
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import org.apache.hadoop.fs.FSDataInputStream
import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapreduce.{InputSplit, RecordReader, TaskAttemptContext}
import org.apache.hadoop.mapreduce.lib.input.{FileInputFormat, FileSplit}
final class DblpRecordReader extends RecordReader[LongWritable, Text] {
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
  private var split: FileSplit = null; private var input: FSDataInputStream = null;
  private var maxBytes: Int = -1; private var maxRecords: Long = Long.MaxValue;
  private var encountered: Long = 0L; private var done = false
  private val key = new LongWritable; private val value = new Text
  override def initialize(raw: InputSplit, c: TaskAttemptContext): Unit = {
    split = raw.asInstanceOf[FileSplit];
    maxBytes = c.getConfiguration.getInt("phase4.maxRecordBytes", -1);
    maxRecords = c.getConfiguration.getLong("phase4.maxRecords", Long.MaxValue);
    require(maxBytes > 0, "phase4.maxRecordBytes must be configured");
    require(
      !split.getPath.getName.toLowerCase.endsWith(".gz"),
      "compressed DBLP input is not splittable"
    );
    input = split.getPath.getFileSystem(c.getConfiguration).open(split.getPath); input.seek(0)
  }
  private def markup(out: ByteArrayOutputStream): (String, Boolean, Boolean) = {
    var b = input.read(); out.write(b);
    if (b == 33) {
      val a = input.read(); out.write(a); val z = input.read(); out.write(z);
      if (a == 45 && z == 45) {
        var p = 0;
        while ({
          if (out.size > maxBytes)
            throw new IllegalArgumentException("DBLP markup exceeds configured bound");
          b = input.read(); b >= 0
        }) {
          out.write(b);
          if (b == 45) p = math.min(2, p + 1)
          else if (b == 62 && p >= 2) return ("", false, true)
          else p = 0
        }
      } else if (a == 91 && z == 67) {
        var p = 0;
        while ({
          if (out.size > maxBytes)
            throw new IllegalArgumentException("DBLP markup exceeds configured bound");
          b = input.read(); b >= 0
        }) {
          out.write(b);
          if (b == 93) p = math.min(2, p + 1)
          else if (b == 62 && p == 2) return ("", false, true)
          else p = 0
        }
      } else {
        while ({
          if (out.size > maxBytes)
            throw new IllegalArgumentException("DBLP markup exceeds configured bound");
          b = input.read(); b >= 0
        }) { out.write(b); if (b == 62) return ("", false, true) }
      }
    } else if (b == 63) {
      while ({
        if (out.size > maxBytes)
          throw new IllegalArgumentException("DBLP markup exceeds configured bound");
        b = input.read(); b >= 0
      }) { out.write(b); if (b == 62) return ("", false, true) }
    } else {
      var q = -1;
      while ({
        if (out.size > maxBytes)
          throw new IllegalArgumentException("DBLP markup exceeds configured bound");
        b = input.read(); b >= 0
      }) {
        out.write(b);
        if (q >= 0) { if (b == q) q = -1 }
        else if (b == 39 || b == 34) q = b
        else if (b == 62) {
          val s = new String(out.toByteArray, StandardCharsets.UTF_8).drop(1).dropRight(1).trim;
          val cl = s.startsWith("/"); val se = s.endsWith("/");
          val n = s
            .drop(if (cl) 1 else 0)
            .trim
            .takeWhile(c => c.isLetterOrDigit || c == '_' || c == ':' || c == '-');
          return (n, cl, se)
        }
      }
    };
    ("", false, false)
  }
  private def rec(start: Long, open: Array[Byte], root: String, self: Boolean): Boolean = {
    val o = new ByteArrayOutputStream; o.write(open); var d = if (self) 0 else 1;
    while (d > 0) {
      if (o.size > maxBytes)
        throw new IllegalArgumentException(
          s"DBLP record exceeds phase4.maxRecordBytes=$maxBytes at offset $start"
        );
      val b = input.read();
      if (b < 0) {
        if (o.size > maxBytes)
          throw new IllegalArgumentException(
            s"DBLP record exceeds phase4.maxRecordBytes=$maxBytes at offset $start"
          );
        key.set(start); value.set(o.toByteArray); done = true; return true
      };
      o.write(b);
      if (b == 60) {
        val t = new ByteArrayOutputStream; t.write(b); val (n, c, s) = markup(t);
        o.write(t.toByteArray.drop(1));
        if (o.size > maxBytes)
          throw new IllegalArgumentException(
            s"DBLP record exceeds phase4.maxRecordBytes=$maxBytes at offset $start"
          );
        if (n == root) { if (c) d -= 1 else if (!s) d += 1 }
      }
    };
    if (o.size > maxBytes)
      throw new IllegalArgumentException(
        s"DBLP record exceeds phase4.maxRecordBytes=$maxBytes at offset $start"
      )
    key.set(start); value.set(o.toByteArray); true
  }
  override def nextKeyValue(): Boolean = {
    if (done) return false; var b = input.read();
    while (b >= 0) {
      if (input.getPos - 1 >= split.getStart + split.getLength) { done = true; return false };
      if (b == 60) {
        val st = input.getPos - 1; val t = new ByteArrayOutputStream; t.write(b);
        val (n, c, s) = markup(t);
        if (!c && roots.contains(n)) {
          encountered += 1;
          if (encountered > maxRecords)
            throw new IllegalArgumentException(s"DBLP max record count exceeded: $maxRecords");
          if (st >= split.getStart && st < split.getStart + split.getLength)
            return rec(st, t.toByteArray, n, s)
        }
      };
      b = input.read()
    };
    done = true; false
  }
  override def getCurrentKey() = key; override def getCurrentValue() = value;
  override def getProgress() = if (split.getLength == 0) 1f
  else math.min(1f, math.max(0f, (input.getPos - split.getStart).toFloat / split.getLength));
  override def close() = if (input != null) input.close()
}
final class DblpInputFormat extends FileInputFormat[LongWritable, Text] {
  override def createRecordReader(s: InputSplit, c: TaskAttemptContext) = new DblpRecordReader;
  override def isSplitable(
      c: org.apache.hadoop.mapreduce.JobContext,
      p: org.apache.hadoop.fs.Path
  ) = !p.getName.toLowerCase.endsWith(".gz")
}
