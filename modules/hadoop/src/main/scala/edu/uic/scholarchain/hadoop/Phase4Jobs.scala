package edu.uic.scholarchain.hadoop
import edu.uic.scholarchain.core.*
import org.apache.hadoop.io.{LongWritable, Text, NullWritable};
import org.apache.hadoop.mapreduce.{Mapper, Reducer, Job};
import org.apache.hadoop.mapreduce.lib.input.{
  FileInputFormat,
  TextInputFormat,
  KeyValueTextInputFormat,
  MultipleInputs
};
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat; import org.apache.hadoop.fs.Path;
import scala.util.control.NonFatal; import scala.jdk.CollectionConverters.*
object Phase4Counters {
  val Input = "INPUT_RECORDS"; val Accepted = "ACCEPTED_RECORDS"; val Rejected = "REJECTED_RECORDS";
  val Duplicate = "DUPLICATE_RECORDS"; val Conflict = "CONFLICT_RECORDS";
  val OversizedBlock = "OVERSIZED_BLOCK"; val OversizedTeam = "OVERSIZED_TEAM";
  val PairEmitted = "PAIR_EMITTED"; val PairExcluded = "PAIR_EXCLUDED";
  val SchemaFailure = "SCHEMA_FAILURE"; val MissingKey = "MISSING_KEY"
  def classifyReject(reason: String): String = reason match {
    case "missing-identifier-v1" => MissingKey
    case _                       => SchemaFailure
  }
}
final class ExtractionMapper extends StageMapper {
  override def process(k: Object, v: Object, c: StageContext): Unit = {
    c.getCounter("phase4", Phase4Counters.Input).increment(1); val q = c.getConfiguration;
    val ctx = DblpSourceContext(
      q.get("phase4.inputUri"),
      q.get("phase4.snapshot"),
      q.get("phase4.runId"),
      q.get("phase4.observedAt"),
      q.get("phase4.policyVersion"),
      Option(q.get("phase4.sourceRunId"))
    );
    DblpXmlNormalizer.parse(v.toString, ctx) match {
      case Right(n) =>
        c.getCounter("phase4", Phase4Counters.Accepted).increment(1);
        c.write(new Text(n.work.workId), new Text(JsonLine.encode(n)));
      case Left(e) =>
        c.getCounter("phase4", Phase4Counters.Rejected).increment(1);
        if (e.detail.toLowerCase.contains("missing") && e.detail.toLowerCase.contains("key"))
          c.getCounter("phase4", Phase4Counters.MissingKey).increment(1)
        else c.getCounter("phase4", Phase4Counters.SchemaFailure).increment(1);
        c.write(new Text("reject"), new Text(JsonLine.encode(e)))
    }
  }
}
final class IdentityReducer extends StageReducer {
  override def process(k: Object, vs: java.lang.Iterable[Object], c: StageContext): Unit =
    vs.asScala.foreach(v => c.write(new Text(k.toString), new Text(v.toString)))
}
final class BlockingMapper extends StageMapper {
  override def process(k: Object, v: Object, c: StageContext): Unit = {
    if (
      k.toString.startsWith("topic:") || k.toString.startsWith("institution:") || k.toString
        .startsWith("reject:") || k.toString == "reject"
    ) { return };
    JsonLine.decode[NormalizedRecord](v.toString) match {
      case Right(n) =>
        val cap = c.getConfiguration.getInt("phase4.maxTeamSize", 1);
        val bounded = n.mentions.take(cap);
        val e = BlockEntity(
          Some(n.work.copy(authors = n.work.authors.take(cap))),
          bounded,
          Some(n.metadata),
          "work",
          n.work.provenance
        );
        if (n.mentions.size > cap)
          c.write(
            new Text("block-report:context:" + n.work.workId),
            new Text(
              ujson
                .Obj(
                  "schemaVersion" -> 1,
                  "total" -> n.mentions.size,
                  "retained" -> bounded.size,
                  "excluded" -> (n.mentions.size - bounded.size),
                  "provenance" -> ujson.read(JsonLine.encode(n.work.provenance))
                )
                .render()
            )
          );
        BlockingKeyBuilder
          .keys(e.work.get, n.metadata.venue)
          .foreach(x => c.write(new Text(x), new Text(JsonLine.encode(e))));
      case _ =>
        JsonLine.decode[SourceProfile](v.toString) match {
          case Right(p) =>
            val e = BlockEntity(None, Vector(p.mention), None, "profile", p.provenance);
            BlockingKeyBuilder
              .mentionKeys(p.mention.displayName)
              .foreach(x => c.write(new Text(x), new Text(JsonLine.encode(e))));
          case _ => c.getCounter("phase4", Phase4Counters.SchemaFailure).increment(1)
        }
    }
  }
}
final class BlockingReducer extends StageReducer {
  override def process(k: Object, vs: java.lang.Iterable[Object], c: StageContext): Unit = {
    if (k.toString.startsWith("block-report:context:")) {
      vs.asScala.foreach(v => c.write(new Text(k.toString), new Text(v.toString))); return
    };
    val max = c.getConfiguration.getInt("phase4.maxBlockSize", 1);
    val xs = scala.collection.mutable.TreeSet.empty[String]; var total = 0L;
    vs.asScala.foreach(x => {
      total += 1; val raw = x.toString;
      xs += raw; if (xs.size > max) xs.remove(xs.last)
    });
    val base = xs.headOption
      .flatMap(s => JsonLine.decode[BlockEntity](s).toOption)
      .map(e =>
        e.provenance.copy(
          derivation = "blocking",
          parentIds = (e.provenance.parentIds ++ xs.toVector.flatMap(s =>
            JsonLine
              .decode[BlockEntity](s)
              .toOption
              .toVector
              .flatMap(x =>
                x.provenance.parentIds ++ x.work.map(_.workId).toVector ++ x.mentions
                  .map(_.mentionId)
              )
          )).distinct.sorted
        )
      );
    val report = ujson.Obj(
      "schemaVersion" -> 1,
      "block" -> k.toString,
      "total" -> total,
      "observedRecords" -> total,
      "retainedUnique" -> xs.size,
      "retained" -> xs.size.min(max),
      "excluded" -> math.max(0, total - xs.size),
      "oversized" -> (total > max),
      "provenance" -> base
        .map(JsonLine.encode(_))
        .map(s => ujson.read(s))
        .getOrElse(
          throw IllegalArgumentException("blocking report requires retained BlockEntity provenance")
        )
    );
    c.write(new Text("block-report:" + k.toString), new Text(report.render()));
    if (total > max) c.getCounter("phase4", Phase4Counters.OversizedBlock).increment(1);
    xs.foreach(x => c.write(new Text(k.toString), new Text(x)))
  }
}
object Phase4Pipeline {
  def extractionJob(conf: org.apache.hadoop.conf.Configuration, in: Path, out: Path): Job = {
    val j = Job.getInstance(conf, "phase4-extraction"); j.setJarByClass(classOf[ExtractionMapper]);
    j.setInputFormatClass(classOf[DblpInputFormat]); j.setMapperClass(classOf[ExtractionMapper]);
    j.setReducerClass(classOf[IdentityReducer]); j.setMapOutputKeyClass(classOf[Text]);
    j.setMapOutputValueClass(classOf[Text]); j.setOutputKeyClass(classOf[Text]);
    j.setOutputValueClass(classOf[Text]); j.setNumReduceTasks(conf.getInt("phase4.partitions", 1));
    FileInputFormat.addInputPath(j, in); FileOutputFormat.setOutputPath(j, out); j
  }
  def externalJob(
      conf: org.apache.hadoop.conf.Configuration,
      in: Path,
      out: Path,
      source: String,
      uri: String
  ): Job = {
    conf.set("phase4.source", source); conf.set("phase4.sourceUri", uri);
    val j = Job.getInstance(conf, "phase4-normalize-" + source);
    j.setJarByClass(classOf[ExternalNormalizationMapper]);
    j.setInputFormatClass(classOf[WholeJsonInputFormat]);
    j.setMapperClass(classOf[ExternalNormalizationMapper]);
    j.setReducerClass(classOf[IdentityReducer]); j.setMapOutputKeyClass(classOf[Text]);
    j.setMapOutputValueClass(classOf[Text]); j.setOutputKeyClass(classOf[Text]);
    j.setOutputValueClass(classOf[Text]); j.setNumReduceTasks(conf.getInt("phase4.partitions", 1));
    FileInputFormat.addInputPath(j, in); FileOutputFormat.setOutputPath(j, out); j
  }
  def blockingJob(conf: org.apache.hadoop.conf.Configuration, in: Path, out: Path): Job = {
    val j = Job.getInstance(conf, "phase4-blocking"); j.setJarByClass(classOf[BlockingMapper]);
    j.setInputFormatClass(classOf[TextInputFormat]); j.setMapperClass(classOf[BlockingMapper]);
    j.setReducerClass(classOf[BlockingReducer]); j.setMapOutputKeyClass(classOf[Text]);
    j.setMapOutputValueClass(classOf[Text]); j.setOutputKeyClass(classOf[Text]);
    j.setOutputValueClass(classOf[Text]); j.setNumReduceTasks(conf.getInt("phase4.partitions", 1));
    FileInputFormat.addInputPath(j, in); FileOutputFormat.setOutputPath(j, out); j
  }
  def combinedBlockingJob(
      conf: org.apache.hadoop.conf.Configuration,
      ins: Vector[Path],
      out: Path
  ): Job = {
    val j = Job.getInstance(conf, "phase4-blocking-combined");
    j.setJarByClass(classOf[BlockingMapper]); j.setMapperClass(classOf[BlockingMapper]);
    j.setReducerClass(classOf[BlockingReducer]); j.setMapOutputKeyClass(classOf[Text]);
    j.setMapOutputValueClass(classOf[Text]); j.setOutputKeyClass(classOf[Text]);
    j.setOutputValueClass(classOf[Text]); j.setNumReduceTasks(conf.getInt("phase4.partitions", 1));
    ins.foreach(p =>
      MultipleInputs.addInputPath(j, p, classOf[KeyValueTextInputFormat], classOf[BlockingMapper])
    );
    FileOutputFormat.setOutputPath(j, out); j
  }
  def run(c: HadoopConfig): Either[String, (Boolean, Boolean)] = Phase4Driver.runAll(c)
}
final class GraphExportMapper extends StageMapper {
  override def process(k: Object, v: Object, c: StageContext): Unit = {
    val key = k.toString; val raw = v.toString
    JsonLine.decode[NormalizedRecord](raw).toOption.foreach { n =>
      c.write(new Text("work|" + n.work.workId), new Text(JsonLine.encode(n.work)));
      n.mentions.foreach(m =>
        c.write(new Text("author-mention|" + m.mentionId), new Text(JsonLine.encode(m)))
      );
      c.write(new Text("metadata|" + n.work.workId), new Text(JsonLine.encode(n.metadata)))
    }
    if (raw.startsWith("rawteam	")) c.write(new Text("team|" + key), new Text(raw.drop(8)))
    else if (raw.startsWith("authorpaper	"))
      c.write(new Text("author-paper|" + key), new Text(raw.drop(12)))
    else if (raw.startsWith("pair	"))
      c.write(new Text("pair-candidate|" + key), new Text(raw.drop(5)))
    else if (key.startsWith("candidate:"))
      c.write(new Text("match-candidate|" + key.drop(10)), new Text(raw))
    else if (key.startsWith("block-report:"))
      c.write(new Text("block-report|" + key.drop(12)), new Text(raw))
    else if (key.startsWith("reject")) c.write(new Text("reject|" + key), new Text(raw))
    else if (key.startsWith("profile:")) {
      c.write(new Text("profile|" + key.drop(8)), new Text(raw));
      JsonLine
        .decode[SourceProfile](raw)
        .toOption
        .foreach(p =>
          c.write(
            new Text("author-mention|" + p.mention.mentionId),
            new Text(JsonLine.encode(p.mention))
          )
        )
    } else if (key.startsWith("topic:")) c.write(new Text("topic|" + key.drop(6)), new Text(raw))
    else if (key.startsWith("institution:"))
      c.write(new Text("institution|" + key.drop(12)), new Text(raw))
    else if (key.startsWith("exact:"))
      c.write(new Text("exact-index|" + key.drop(6)), new Text(raw))
  }
}
object GraphExportJob {
  def apply(conf: org.apache.hadoop.conf.Configuration, ins: Vector[Path], out: Path): Job = {
    val j = Job.getInstance(conf, "phase4-graph-export");
    j.setJarByClass(classOf[GraphExportMapper]); j.setMapperClass(classOf[GraphExportMapper]);
    j.setReducerClass(classOf[KindExportReducer]); j.setMapOutputKeyClass(classOf[Text]);
    j.setMapOutputValueClass(classOf[Text]); j.setOutputKeyClass(classOf[NullWritable]);
    j.setOutputValueClass(classOf[Text]);
    j.setOutputFormatClass(
      classOf[org.apache.hadoop.mapreduce.lib.output.TextOutputFormat[NullWritable, Text]]
    );
    j.setNumReduceTasks(conf.getInt("phase4.partitions", 1));
    ins.foreach(p =>
      MultipleInputs.addInputPath(
        j,
        p,
        classOf[KeyValueTextInputFormat],
        classOf[GraphExportMapper]
      )
    );
    FileOutputFormat.setOutputPath(j, out); j
  }
}
object Phase4Driver {
  def runAll(c: HadoopConfig): Either[String, (Boolean, Boolean)] = {
    InputVerifier.verify(c)
    c.executionBinding.foreach { binding =>
      NativeExecutionBinding.summary(
        binding,
        c.runId,
        HadoopFiles.sha256(HadoopFiles.bytes(c.inputManifest, c.maxInputBytes))
      )
    }
    val x = new org.apache.hadoop.conf.Configuration();
    x.set("mapreduce.framework.name", c.frameworkName); x.set("phase4.runId", c.runId);
    x.set("phase4.snapshot", c.snapshot); x.set("phase4.policyVersion", c.policyVersion);
    x.set("phase4.featureVersion", c.featureVersion);
    x.setInt("phase4.maxBlockSize", c.maxBlockSize); x.setInt("phase4.maxTeamSize", c.maxTeamSize);
    x.setInt("phase4.maxRecords", c.maxRecords.toInt);
    x.setInt("phase4.maxRecordBytes", c.maxRecordBytes);
    x.setLong("phase4.maxInputBytes", c.maxInputBytes);
    x.setLong("phase4.splitBytes", c.splitBytes); x.setInt("phase4.partitions", c.partitionCount);
    x.setBoolean("mapreduce.map.output.compress", c.compression);
    x.set("mapreduce.map.output.compress.codec", "org.apache.hadoop.io.compress.GzipCodec");
    x.setBoolean("mapreduce.output.fileoutputformat.compress", c.compression);
    x.set(
      "mapreduce.output.fileoutputformat.compress.codec",
      "org.apache.hadoop.io.compress.GzipCodec"
    )
    x.setLong("mapreduce.input.fileinputformat.split.maxsize", c.splitBytes);
    val root = new Path(c.outputRoot + "/run=" + c.runId + "/snapshot=" + c.snapshot);
    val fs = root.getFileSystem(x);
    if fs.exists(root) then Left("output already exists")
    else {
      val d = new Path(root, "dblp"); val oa = new Path(root, "openalex");
      val cr = new Path(root, "crossref"); val or = new Path(root, "orcid");
      val exact = new Path(root, "exact")
      def descriptor(p: String): (String, String, String) = {
        val o = ujson.read(HadoopFiles.text(p, c.maxInputBytes)).obj;
        (
          o.get("source_url").flatMap(_.strOpt).getOrElse(p),
          o.get("retrieved_at")
            .flatMap(_.strOpt)
            .getOrElse(throw IllegalArgumentException("missing retrieved_at")),
          o.get("runId")
            .orElse(o.get("source_run_id"))
            .flatMap(_.strOpt)
            .getOrElse(throw IllegalArgumentException("missing source run id"))
        )
      }
      val (du, dt, dr) = descriptor(c.dblpSidecar); x.set("phase4.inputUri", du);
      x.set("phase4.observedAt", dt); x.set("phase4.sourceRunId", dr);
      val j1 = Phase4Pipeline.extractionJob(x, new Path(c.inputUri), d);
      val ok1 = j1.waitForCompletion(true)
      val (ou, ot, orr) = descriptor(c.openAlexSidecar); x.set("phase4.observedAt", ot);
      x.set("phase4.sourceRunId", orr);
      val j2 = Phase4Pipeline.externalJob(x, new Path(c.openAlexInput), oa, "openalex", ou);
      val ok2 = ok1 && j2.waitForCompletion(true)
      val (cu, ct, crr) = descriptor(c.crossrefSidecar); x.set("phase4.observedAt", ct);
      x.set("phase4.sourceRunId", crr);
      val j3 = Phase4Pipeline.externalJob(x, new Path(c.crossrefInput), cr, "crossref", cu);
      val ok3 = ok2 && j3.waitForCompletion(true)
      val (ru, rt, ror) = descriptor(c.orcidSidecar); x.set("phase4.observedAt", rt);
      x.set("phase4.sourceRunId", ror);
      val j4 = Phase4Pipeline.externalJob(x, new Path(c.orcidInput), or, "orcid", ru);
      val ok4 = ok3 && j4.waitForCompletion(true)
      val je = ExactIdentifierJob(x, Vector(d, oa, cr, or), exact);
      val oke = ok4 && je.waitForCompletion(true)
      val b = new Path(root, "blocking");
      val jb = Phase4Pipeline.combinedBlockingJob(x, Vector(d, oa, cr, or), b);
      val okb = oke && jb.waitForCompletion(true)
      val candidates = new Path(root, "candidates");
      val jc = Phase4AdditionalJobs.candidates(x, b, candidates);
      val okc = okb && jc.waitForCompletion(true)
      val teams = new Path(root, "teams");
      val jt = Phase4AdditionalJobs.teamsAll(x, Vector(d, oa, cr, or), teams);
      val okt = okc && jt.waitForCompletion(true)
      val graph = new Path(root, "graph-export");
      val jg = GraphExportJob(x, Vector(d, oa, cr, or, teams, candidates, exact), graph);
      val okg = okt && jg.waitForCompletion(true)
      val aggregate = scala.collection.mutable.Map.empty[String, Long].withDefaultValue(0L);
      def jobInfo(j: Job, name: String): ujson.Value = {
        val id = Option(j.getJobID);
        if (id.isEmpty)
          ujson.Obj(
            "name" -> name,
            "jobId" -> "",
            "status" -> "NOT_SUBMITTED",
            "counters" -> ujson.Obj()
          )
        else {
          val cs = Option(j.getCounters);
          val groups = cs.toVector.flatMap(
            _.iterator().asScala.map(g =>
              g.getName -> ujson.Obj.from(
                g.iterator()
                  .asScala
                  .map(cn => {
                    if (g.getName == "phase4")
                      aggregate(cn.getName) = aggregate(cn.getName) + cn.getValue;
                    cn.getName -> cn.getValue
                  })
              )
            )
          );
          ujson.Obj(
            "name" -> name,
            "jobId" -> id.get.toString,
            "status" -> (if j.isSuccessful then "SUCCEEDED" else "FAILED"),
            "counters" -> ujson.Obj.from(groups)
          )
        }
      }
      val summary = new Path(root, "summary.json");
      val jobs = ujson.Arr(
        jobInfo(j1, "normalize-dblp"),
        jobInfo(j2, "normalize-openalex"),
        jobInfo(j3, "normalize-crossref"),
        jobInfo(j4, "normalize-orcid"),
        jobInfo(je, "exact-identifiers"),
        jobInfo(jb, "blocking"),
        jobInfo(jc, "candidates"),
        jobInfo(jt, "teams"),
        jobInfo(jg, "graph-export")
      );
      val required = Vector(
        "INPUT_RECORDS",
        "ACCEPTED_RECORDS",
        "REJECTED_RECORDS",
        "DUPLICATE_RECORDS",
        "CONFLICT_RECORDS",
        "OVERSIZED_BLOCK",
        "OVERSIZED_TEAM",
        "PAIR_EMITTED",
        "PAIR_EXCLUDED",
        "SCHEMA_FAILURE",
        "MISSING_KEY"
      );
      required.foreach(k => aggregate.getOrElseUpdate(k, 0L));
      val counters = ujson.Obj.from(aggregate.toMap.map((k, v) => k -> ujson.Num(v.toDouble)));
      val bytes = ujson
        .Obj(
          "schemaVersion" -> 1,
          "runId" -> c.runId,
          "snapshot" -> c.snapshot,
          "status" -> (if okg then "SUCCEEDED" else "FAILED"),
          "output" -> root.toString,
          "jobs" -> jobs,
          "counters" -> counters
        )
      c.executionBinding.foreach { binding =>
        val actualManifestSha =
          HadoopFiles.sha256(HadoopFiles.bytes(c.inputManifest, c.maxInputBytes))
        bytes("nativeBinding") = NativeExecutionBinding.summary(binding, c.runId, actualManifestSha)
        val verifiedInputs = Vector(
          ("dblp", c.inputUri, c.dblpSidecar),
          ("openalex", c.openAlexInput, c.openAlexSidecar),
          ("crossref", c.crossrefInput, c.crossrefSidecar),
          ("orcid", c.orcidInput, c.orcidSidecar)
        ).map { case (name, path, sidecar) =>
          val digest = HadoopFiles.sha256(HadoopFiles.bytes(path, c.maxInputBytes))
          val sidecarDigest = HadoopFiles.sha256(HadoopFiles.bytes(sidecar, c.maxInputBytes))
          name -> ujson.Obj(
            "path" -> path,
            "sha256" -> digest,
            "sidecarPath" -> sidecar,
            "sidecarSha256" -> sidecarDigest
          )
        }
        bytes("nativeBinding").obj("inputs") = ujson.Obj.from(verifiedInputs)
        bytes("nativeBinding").obj("jobs") = jobs
        bytes("nativeBinding").obj("counters") = counters
        bytes("nativeBinding").obj("status") = ujson.Str(if okg then "SUCCEEDED" else "FAILED")
      }
      val rendered = bytes
        .render()
        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
      val out = summary.getFileSystem(x).create(summary, false); out.write(rendered); out.close()
      Right(ok1 -> okg)
    }
  }
}
object Phase4LocalMain {
  def main(args: Array[String]): Unit = {
    require(args.length == 1, "usage: Phase4LocalMain <hadoop.conf>")
    HadoopConfigLoader.load(java.nio.file.Paths.get(args(0))) match {
      case Left(error)   => sys.error(error)
      case Right(config) =>
        require(config.frameworkName == "local", "Phase4LocalMain requires frameworkName=local")
        Phase4Driver.runAll(config) match {
          case Right((true, true)) =>
            println(s"PHASE4_SUCCESS run=${config.runId} snapshot=${config.snapshot}")
          case other => sys.error(s"PHASE4_FAILED $other")
        }
    }
  }
}
object Phase4Main {
  def main(args: Array[String]): Unit = {
    require(args.length == 3, "usage: Phase4Main <config-uri> <expected-sha256> <expected-bytes>")
    val expectedBytes = args(2).toLong;
    val bytes = HadoopFiles.verify(args(0), args(1), expectedBytes, expectedBytes);
    ujson.read(bytes)
    val tmp = java.nio.file.Files.createTempFile("scholarchain-phase4-", ".conf")
    try {
      java.nio.file.Files.write(tmp, bytes);
      HadoopConfigLoader.load(tmp, Map.empty) match {
        case Left(e)  => sys.error(e);
        case Right(c) =>
          require(c.frameworkName == "yarn" || c.frameworkName == "local");
          Phase4Driver.runAll(c) match {
            case Right((true, true)) =>
              println(s"PHASE4_SUCCESS run=${c.runId} snapshot=${c.snapshot}");
            case other => sys.error(s"PHASE4_FAILED $other")
          }
      }
    } finally java.nio.file.Files.deleteIfExists(tmp)
  }
}

final class CandidateMapper extends StageMapper {
  override def process(k: Object, v: Object, c: StageContext): Unit = if (
    k.toString.startsWith("block-report:")
  ) { c.write(new Text(k.toString), new Text(v.toString)) }
  else
    JsonLine.decode[BlockEntity](v.toString) match {
      case Right(e) => c.write(new Text(k.toString), new Text(v.toString))
      case _        => c.getCounter("phase4", Phase4Counters.SchemaFailure).increment(1)
    }
}

/** Deterministic, bounded reducer-side retention for block values. Hadoop does not promise value
  * arrival order. For one entity id the lexicographically smallest serialized record is the
  * representative; duplicate multiplicity and distinct conflicting fingerprints are retained as
  * bounded provenance markers for downstream candidates.
  */
final case class CandidateRetention(
    entity: BlockEntity,
    observationCount: Long,
    duplicateCount: Long,
    conflictFingerprints: Vector[String],
    variantRefs: Vector[String],
    variantReports: Vector[String]
) {
  def evidence: Vector[String] =
    (Vector(
      if duplicateCount > 0 then Some(s"duplicate-count:${entityId}:$duplicateCount") else None,
      Some(s"observation-count:${entityId}:$observationCount")
    ).flatten ++
      conflictFingerprints.map(h => s"conflict:${entityId}:$h") ++
      variantRefs.map(r => s"conflict-ref:${entityId}:$r"))
  private def entityId = entity.work
    .map(_.workId)
    .orElse(entity.mentions.headOption.map(_.mentionId))
    .getOrElse(entity.source)
}
object CandidateConstruction {
  private final case class Variant(
      fullCanonical: String,
      stableCanonical: String,
      entity: BlockEntity,
      var count: Long
  )
  private final case class Acc(
      id: String,
      var observations: Long,
      variants: scala.collection.mutable.TreeMap[String, Variant]
  )
  private def canonical(
      v: ujson.Value,
      inProvenance: Boolean = false,
      normalizeRunId: Boolean = false
  ): String = v match {
    case ujson.Obj(fields) =>
      fields.toVector
        .sortBy(_._1)
        .map { case (k, x) =>
          val value =
            if normalizeRunId && inProvenance && k == "runId" then ujson.Str("<run-id>") else x
          ujson.write(k) + ":" + canonical(value, inProvenance || k == "provenance", normalizeRunId)
        }
        .mkString("{", ",", "}")
    case ujson.Arr(xs) =>
      xs.map(x => canonical(x, inProvenance, normalizeRunId)).mkString("[", ",", "]")
    case x => ujson.write(x)
  }
  private def canonicalBlock(raw: String): Option[(String, String, BlockEntity)] =
    JsonLine.decode[BlockEntity](raw).toOption.flatMap { e =>
      try {
        val typed = ujson.read(JsonLine.encode(e))
        Some((canonical(typed), canonical(typed, normalizeRunId = true), e))
      } catch case _: Exception => None
    }
  def retain(
      values: IterableOnce[String],
      cap: Int,
      variantBound: Int
  ): Vector[CandidateRetention] = {
    require(cap > 0, "candidate retention cap must be positive")
    require(variantBound > 0, "candidate variant bound must be positive")
    val byId = scala.collection.mutable.TreeMap.empty[String, Acc]
    values.iterator.foreach { raw =>
      canonicalBlock(raw).foreach { case (fullCanon, stableCanon, e) =>
        val id =
          e.work.map(_.workId).orElse(e.mentions.headOption.map(_.mentionId)).getOrElse(e.source)
        byId.get(id) match {
          case Some(a) =>
            a.observations += 1
            a.variants.get(fullCanon) match {
              case Some(v) => v.count += 1
              case None    =>
                require(a.variants.size < variantBound, s"candidate variant bound exceeded for $id")
                a.variants.update(fullCanon, Variant(fullCanon, stableCanon, e, 1L))
            }
          case None =>
            byId.update(
              id,
              Acc(
                id,
                1L,
                scala.collection.mutable.TreeMap(
                  fullCanon -> Variant(fullCanon, stableCanon, e, 1L)
                )
              )
            )
        }
        while byId.size > cap do byId.remove(byId.lastKey)
      }
    }
    byId.toVector.map { case (_, a) =>
      val ordered = a.variants.toVector.sortBy { case (_, v) =>
        (v.stableCanonical, v.fullCanonical)
      }
      val representative = ordered.head._2.entity
      val exactDuplicates = ordered.map(_._2.count - 1L).sum
      val stableHashes = ordered.map { case (_, v) =>
        Identifiers.sha256(Seq(v.stableCanonical))
      }.distinct
      val hashes = if stableHashes.size > 1 then stableHashes.tail else Vector.empty
      val refs = if ordered.size > 1 then stableHashes
      else Vector.empty
      val reports = if ordered.size > 1 then
        ordered.map { case (_, v) =>
          ujson
            .Obj(
              "schemaVersion" -> 1,
              "entityId" -> a.id,
              "variantSha256" -> Identifiers.sha256(Seq(v.stableCanonical)),
              "canonicalRecord" -> v.stableCanonical,
              "record" -> ujson.read(JsonLine.encode(v.entity)),
              "observations" -> v.count,
              "provenance" -> ujson.read(JsonLine.encode(v.entity.provenance))
            )
            .render()
        }
      else Vector.empty
      CandidateRetention(representative, a.observations, exactDuplicates, hashes, refs, reports)
    }
  }
}
object CandidateReducerLogic {
  def retain(
      values: IterableOnce[String],
      cap: Int,
      variantBound: Int
  ): Vector[CandidateRetention] =
    CandidateConstruction.retain(values, cap, variantBound)
}
final class CandidateReducerV2 extends StageReducer {
  override def process(k: Object, vs: java.lang.Iterable[Object], c: StageContext): Unit = {
    if (k.toString.startsWith("block-report:")) {
      vs.asScala.foreach(v => c.write(new Text(k.toString), new Text(v.toString))); return
    }
    val cap = c.getConfiguration.getInt("phase4.maxBlockSize", 1);
    val variantBound = c.getConfiguration.getInt("phase4.maxRecords", 1)
    var total = 0L
    val values = new Iterable[String] {
      override def iterator: Iterator[String] = vs.asScala.iterator.map(v => {
        total += 1
        require(total <= variantBound, "candidate observation bound exceeded")
        v.toString
      })
    }
    val ents = CandidateConstruction.retain(values, cap, variantBound)
    if (total > cap) c.getCounter("phase4", Phase4Counters.OversizedBlock).increment(1)
    val xs = ents
    xs.foreach(
      _.variantReports.foreach(report =>
        c.write(
          new Text("block-report:variant:" + ujson.read(report).obj("variantSha256").str),
          new Text(report)
        )
      )
    )
    for { i <- xs.indices; j <- (i + 1) until xs.size } {
      val a = xs(i); val b = xs(j)
      for (wa <- a.entity.work; wb <- b.entity.work if wa.workId != wb.workId) {
        val id = Identifiers.candidateId(
          MatchEntityType.Work,
          wa.workId,
          wb.workId,
          c.getConfiguration.get("phase4.policyVersion"),
          c.getConfiguration.get("phase4.featureVersion")
        )
        val f = Map(
          "titleSimilarity" -> CandidateFeatures.titleSimilarity(wa.title, wb.title),
          "yearAgreement" -> (if wa.year.nonEmpty && wb.year.nonEmpty && wa.year == wb.year then 1.0
                              else 0.0),
          "yearDistance" -> (for { x <- wa.year; y <- wb.year } yield math.abs(x - y).toDouble)
            .getOrElse(-1.0),
          "venueOverlap" -> CandidateFeatures.overlap(wa.venueId.toVector, wb.venueId.toVector),
          "sameSource" -> (if wa.source == wb.source then 1.0 else 0.0)
        )
        val prov = wa.provenance.copy(parentIds =
          (wa.provenance.parentIds ++ wb.provenance.parentIds ++ Vector(wa.workId, wb.workId) ++
            a.evidence ++ b.evidence).distinct.sorted
        );
        c.write(
          new Text("candidate:" + id),
          new Text(
            JsonLine.encode(
              MatchCandidate(
                id,
                MatchEntityType.Work,
                wa.workId,
                wb.workId,
                Some(wa.workId),
                None,
                Some(wb.workId),
                None,
                f,
                c.getConfiguration.get("phase4.featureVersion"),
                c.getConfiguration.get("phase4.policyVersion"),
                prov
              )
            )
          )
        )
      }
      for (ma <- a.entity.mentions; mb <- b.entity.mentions if ma.mentionId != mb.mentionId) {
        val ((l, le), (r, re)) =
          if ma.mentionId < mb.mentionId then ((ma, a.entity), (mb, b.entity))
          else ((mb, b.entity), (ma, a.entity));
        val id = Identifiers.candidateId(
          MatchEntityType.Researcher,
          l.mentionId,
          r.mentionId,
          c.getConfiguration.get("phase4.policyVersion"),
          c.getConfiguration.get("phase4.featureVersion")
        )
        val lw = le.work; val rw = re.work;
        val title =
          for { x <- lw; y <- rw } yield CandidateFeatures.titleSimilarity(x.title, y.title);
        val yearDistance =
          for { x <- lw.flatMap(_.year); y <- rw.flatMap(_.year) } yield math.abs(x - y).toDouble;
        val venue =
          CandidateFeatures.overlap(lw.flatMap(_.venueId).toVector, rw.flatMap(_.venueId).toVector);
        val coauthors = CandidateFeatures.overlap(
          (le.mentions.filterNot(_.mentionId == l.mentionId).map(_.displayName)),
          (re.mentions.filterNot(_.mentionId == r.mentionId).map(_.displayName))
        );
        val sameSource = (for { x <- lw; y <- rw } yield x.source == y.source)
          .getOrElse(le.provenance.sourceUri == re.provenance.sourceUri);
        val f = Map(
          "nameSimilarity" -> CandidateFeatures.nameSimilarity(l.displayName, r.displayName),
          "initialSimilarity" -> CandidateFeatures.initialSimilarity(l.displayName, r.displayName),
          "titleSimilarity" -> title.getOrElse(0.0),
          "yearAgreement" -> (for {
            x <- lw.flatMap(_.year); y <- rw.flatMap(_.year) if x == y
          } yield 1.0).getOrElse(0.0),
          "yearDistance" -> yearDistance.getOrElse(-1.0),
          "venueOverlap" -> venue,
          "affiliationOverlap" -> CandidateFeatures.overlap(l.affiliations, r.affiliations),
          "coauthorJaccard" -> coauthors,
          "sameSource" -> (if sameSource then 1.0 else 0.0)
        )
        val prov = l.provenance.copy(parentIds =
          (l.provenance.parentIds ++ r.provenance.parentIds ++ Vector(
            l.mentionId,
            r.mentionId
          ) ++ lw.map(_.workId).toVector ++ rw
            .map(_.workId)
            .toVector ++ a.evidence ++ b.evidence).distinct.sorted
        );
        c.write(
          new Text("candidate:" + id),
          new Text(
            JsonLine.encode(
              MatchCandidate(
                id,
                MatchEntityType.Researcher,
                l.mentionId,
                r.mentionId,
                lw.map(_.workId),
                Some(l.mentionId),
                rw.map(_.workId),
                Some(r.mentionId),
                f,
                c.getConfiguration.get("phase4.featureVersion"),
                c.getConfiguration.get("phase4.policyVersion"),
                prov
              )
            )
          )
        )
      }
    }
  }
}
final class TeamExportMapper extends StageMapper {
  override def process(k: Object, v: Object, c: StageContext): Unit =
    JsonLine.decode[NormalizedRecord](v.toString).toOption.foreach { n =>
      val e = PublicationTeamExpander.expand(
        n.work,
        c.getConfiguration.getInt("phase4.maxTeamSize", Int.MaxValue)
      );
      c.getCounter("phase4", "TEAMS_EMITTED").increment(1);
      c.getCounter("phase4", "AUTHOR_PAPERS_EMITTED").increment(e.authorPapers.size);
      c.getCounter("phase4", "PAIR_EXCLUDED").increment(e.excludedPairs);
      if (n.work.authors.size > c.getConfiguration.getInt("phase4.maxTeamSize", Int.MaxValue))
        c.getCounter("phase4", Phase4Counters.OversizedTeam).increment(1)
      c.write(new Text(n.work.workId), new Text("rawteam\t" + JsonLine.encode(e.team)));
      e.authorPapers.foreach(x =>
        c.write(new Text(n.work.workId), new Text("authorpaper\t" + JsonLine.encode(x)))
      );
      e.pairs.iterator.foreach(x => {
        c.write(new Text(n.work.workId), new Text("pair\t" + JsonLine.encode(x)))
        c.getCounter("phase4", "PAIR_EMITTED").increment(1)
      })
    }
}
final class ExportReducer extends StageReducer {
  override def process(k: Object, vs: java.lang.Iterable[Object], c: StageContext): Unit =
    vs.asScala.foreach(v => c.write(new Text(k.toString), new Text(v.toString)))
}
object Phase4AdditionalJobs {
  def candidates(conf: org.apache.hadoop.conf.Configuration, in: Path, out: Path): Job = {
    val j = Job.getInstance(conf, "phase4-candidates"); j.setJarByClass(classOf[CandidateMapper]);
    j.setInputFormatClass(classOf[KeyValueTextInputFormat]);
    j.setMapperClass(classOf[CandidateMapper]); j.setReducerClass(classOf[CandidateReducerV2]);
    j.setMapOutputKeyClass(classOf[Text]); j.setMapOutputValueClass(classOf[Text]);
    j.setOutputKeyClass(classOf[Text]); j.setOutputValueClass(classOf[Text]);
    j.setNumReduceTasks(conf.getInt("phase4.partitions", 1)); FileInputFormat.addInputPath(j, in);
    FileOutputFormat.setOutputPath(j, out); j
  }
  def teams(conf: org.apache.hadoop.conf.Configuration, in: Path, out: Path): Job = {
    val j = Job.getInstance(conf, "phase4-team-export"); j.setJarByClass(classOf[TeamExportMapper]);
    j.setInputFormatClass(classOf[KeyValueTextInputFormat]);
    j.setMapperClass(classOf[TeamExportMapper]); j.setReducerClass(classOf[ExportReducer]);
    j.setMapOutputKeyClass(classOf[Text]); j.setMapOutputValueClass(classOf[Text]);
    j.setOutputKeyClass(classOf[Text]); j.setOutputValueClass(classOf[Text]);
    FileInputFormat.addInputPath(j, in); FileOutputFormat.setOutputPath(j, out); j
  }
  def teamsAll(conf: org.apache.hadoop.conf.Configuration, ins: Vector[Path], out: Path): Job = {
    val j = Job.getInstance(conf, "phase4-team-export-all");
    j.setJarByClass(classOf[TeamExportMapper]); j.setMapperClass(classOf[TeamExportMapper]);
    j.setReducerClass(classOf[ExportReducer]); j.setMapOutputKeyClass(classOf[Text]);
    j.setMapOutputValueClass(classOf[Text]); j.setOutputKeyClass(classOf[Text]);
    j.setOutputValueClass(classOf[Text]); j.setNumReduceTasks(conf.getInt("phase4.partitions", 1));
    ins.foreach(p =>
      MultipleInputs.addInputPath(j, p, classOf[KeyValueTextInputFormat], classOf[TeamExportMapper])
    );
    FileOutputFormat.setOutputPath(j, out); j
  }
}

final class ExactIdentifierMapper extends StageMapper {
  override def process(k: Object, v: Object, c: StageContext): Unit = {
    JsonLine.decode[NormalizedRecord](v.toString).toOption.foreach { n =>
      val ids = n.work.externalIds ++ n.work.doi.map("doi" -> _) ++ n.work.arxivId.map("arxiv" -> _)
      ids.toVector
        .flatMap((ns, raw) => IdentifierNormalizer.canonical(ns, raw).map(ns -> _))
        .foreach { case (ns, key) =>
          c.write(
            new Text("exact:" + ns + ":" + key),
            new Text(
              ujson
                .Obj(
                  "entityKind" -> "work",
                  "ref" -> n.work.workId,
                  "sourceRecordId" -> n.work.provenance.sourceRecordId,
                  "title" -> n.work.title,
                  "year" -> n.work.year.getOrElse(-1),
                  "provenance" -> ujson.read(JsonLine.encode(n.work.provenance))
                )
                .render()
            )
          )
        }
      n.mentions.foreach { m =>
        m.externalIds.toVector
          .flatMap((ns, raw) => IdentifierNormalizer.canonical(ns, raw).map(ns -> _))
          .foreach { case (ns, key) =>
            c.write(
              new Text("exact:" + ns + ":" + key),
              new Text(
                ujson
                  .Obj(
                    "entityKind" -> "mention",
                    "ref" -> m.mentionId,
                    "sourceRecordId" -> m.provenance.sourceRecordId,
                    "displayName" -> m.displayName,
                    "provenance" -> ujson.read(JsonLine.encode(m.provenance))
                  )
                  .render()
              )
            )
          }
      }
    };
    JsonLine.decode[SourceProfile](v.toString).toOption.foreach { p =>
      p.rawIdentifiers.toVector
        .flatMap((ns, raw) => IdentifierNormalizer.canonical(ns, raw).map(ns -> _))
        .foreach { case (ns, key) =>
          c.write(
            new Text("exact:" + ns + ":" + key),
            new Text(
              ujson
                .Obj(
                  "entityKind" -> "mention",
                  "ref" -> p.mention.mentionId,
                  "sourceRecordId" -> p.provenance.sourceRecordId,
                  "displayName" -> p.mention.displayName,
                  "provenance" -> ujson.read(JsonLine.encode(p.mention.provenance))
                )
                .render()
            )
          )
        }
    }
  }
}
final class ExactIdentifierReducer extends StageReducer {
  override def process(k: Object, vs: java.lang.Iterable[Object], c: StageContext): Unit = {
    val refs = scala.collection.mutable.TreeSet.empty[String]; var signature: Option[String] = None;
    var conflict = false; var n = 0L
    vs.asScala.foreach(v => {
      n += 1; val s = v.toString; refs += s;
      try {
        val o = ujson.read(s).obj;
        require(
          o.contains("ref") && o.contains("provenance"),
          "exact evidence requires ref and provenance"
        );
        val current = o.get("entityKind").flatMap(_.strOpt).getOrElse("") + "|" + o
          .get("title")
          .flatMap(_.strOpt)
          .getOrElse("") + "|" + o
          .get("displayName")
          .flatMap(_.strOpt)
          .map(_.toLowerCase(java.util.Locale.ROOT))
          .getOrElse("") + "|" + o.get("year").flatMap(_.numOpt).map(_.toString).getOrElse("");
        signature match {
          case Some(old) if old != current => conflict = true;
          case None                        => signature = Some(current); case _ => ()
        }
      } catch {
        case e: Exception =>
          c.getCounter("phase4", Phase4Counters.SchemaFailure).increment(1); throw e
      }
      if (refs.size > c.getConfiguration.getInt("phase4.maxRecords", 1)) refs.remove(refs.last)
    })
    if (n > 1) c.getCounter("phase4", Phase4Counters.Duplicate).increment(n - 1)
    if (conflict) c.getCounter("phase4", Phase4Counters.Conflict).increment(1)
    val retained = refs.toVector.map(s => ujson.read(s));
    val parents = ujson.Arr.from(retained.flatMap(_.obj.get("ref").flatMap(_.strOpt)));
    val prov = retained.headOption
      .flatMap(_.obj.get("provenance"))
      .flatMap(v => JsonLine.decode[Provenance](v.render()).toOption)
      .map(p =>
        ujson.read(
          JsonLine.encode(
            p.copy(
              derivation = "exact-index",
              parentIds = (p.parentIds ++ retained.flatMap(
                _.obj.get("ref").flatMap(_.strOpt)
              )).distinct.sorted
            )
          )
        )
      )
      .getOrElse(throw IllegalArgumentException("exact index requires typed provenance"));
    val obj = ujson.Obj(
      "schemaVersion" -> 1,
      "identifier" -> k.toString,
      "refs" -> ujson.Arr.from(retained),
      "count" -> n,
      "excluded" -> (n - refs.size),
      "conflict" -> conflict,
      "provenance" -> prov
    )
    c.write(new Text(k.toString), new Text(obj.render()))
  }
}
object ExactIdentifierJob {
  def apply(conf: org.apache.hadoop.conf.Configuration, ins: Vector[Path], out: Path): Job = {
    val j = Job.getInstance(conf, "phase4-exact-identifiers");
    j.setJarByClass(classOf[ExactIdentifierMapper]);
    j.setMapperClass(classOf[ExactIdentifierMapper]);
    j.setReducerClass(classOf[ExactIdentifierReducer]); j.setMapOutputKeyClass(classOf[Text]);
    j.setMapOutputValueClass(classOf[Text]); j.setOutputKeyClass(classOf[Text]);
    j.setOutputValueClass(classOf[Text]); j.setNumReduceTasks(conf.getInt("phase4.partitions", 1));
    ins.foreach(p =>
      MultipleInputs.addInputPath(
        j,
        p,
        classOf[KeyValueTextInputFormat],
        classOf[ExactIdentifierMapper]
      )
    );
    FileOutputFormat.setOutputPath(j, out); j
  }
}
final class WholeJsonReader extends org.apache.hadoop.mapreduce.RecordReader[LongWritable, Text] {
  private var value = new Text; private var done = false
  override def initialize(
      s: org.apache.hadoop.mapreduce.InputSplit,
      c: org.apache.hadoop.mapreduce.TaskAttemptContext
  ): Unit = {
    val sp = s.asInstanceOf[org.apache.hadoop.mapreduce.lib.input.FileSplit]
    val limit = c.getConfiguration.getLong("phase4.maxInputBytes", 0L);
    require(limit > 0 && sp.getLength <= limit, "source exceeds phase4.maxInputBytes")
    val in = sp.getPath.getFileSystem(c.getConfiguration).open(sp.getPath);
    val bytes = new Array[Byte](sp.getLength.toInt); in.readFully(bytes); in.close();
    value.set(bytes, 0, bytes.length)
  }
  override def nextKeyValue(): Boolean = if (done) false else { done = true; true }
  override def getCurrentKey = new LongWritable(0L); override def getCurrentValue = value
  override def getProgress = if (done) 1f else 0f; override def close() = ()
}
final class WholeJsonInputFormat
    extends org.apache.hadoop.mapreduce.lib.input.FileInputFormat[LongWritable, Text] {
  override def isSplitable(c: org.apache.hadoop.mapreduce.JobContext, p: Path) = false
  override def createRecordReader(
      s: org.apache.hadoop.mapreduce.InputSplit,
      c: org.apache.hadoop.mapreduce.TaskAttemptContext
  ) = new WholeJsonReader
}
final class ExternalNormalizationMapper extends StageMapper {
  override def process(k: Object, v: Object, c: StageContext): Unit = {
    val q = c.getConfiguration; val source = q.get("phase4.source");
    val ctx = NormalizationContext(
      q.get("phase4.sourceUri"),
      q.get("phase4.snapshot"),
      q.get("phase4.runId"),
      q.get("phase4.observedAt"),
      q.get("phase4.policyVersion"),
      q.get("phase4.sourceRunId")
    )
    c.getCounter("phase4", Phase4Counters.Input).increment(1)
    NativeSourceParser.parse(source, v.toString, ctx) match {
      case Right(bundle) =>
        val bundleCount = bundle.works.size + bundle.profiles.size + bundle.rejects.size;
        require(
          bundleCount <= q.getInt("phase4.maxRecords", Int.MaxValue),
          "source bundle exceeds phase4.maxRecords"
        )
        bundle.works.foreach(n => c.write(new Text(n.work.workId), new Text(JsonLine.encode(n))))
        bundle.profiles.foreach(p =>
          c.write(new Text("profile:" + p.sourceIdentifier), new Text(JsonLine.encode(p)))
        )
        bundle.topics.foreach(t =>
          c.write(new Text("topic:" + t.topicId), new Text(JsonLine.encode(t)))
        )
        bundle.institutions.foreach(i =>
          c.write(new Text("institution:" + i.institutionId), new Text(JsonLine.encode(i)))
        )
        bundle.rejects.foreach(r =>
          c.write(
            new Text("reject:" + r.sourceRecordId.getOrElse(k.toString)),
            new Text(JsonLine.encode(r))
          )
        )
        bundle.rejects.foreach(r =>
          c.getCounter("phase4", Phase4Counters.classifyReject(r.reason)).increment(1)
        )
        c.getCounter("phase4", Phase4Counters.Input)
          .increment(
            math.max(0, bundle.works.size + bundle.profiles.size + bundle.rejects.size - 1)
          )
        c.getCounter("phase4", Phase4Counters.Accepted)
          .increment(bundle.works.size + bundle.profiles.size)
        c.getCounter("phase4", Phase4Counters.Rejected).increment(bundle.rejects.size)
      case Left(r) =>
        c.getCounter("phase4", Phase4Counters.Rejected).increment(1);
        c.getCounter("phase4", Phase4Counters.classifyReject(r.reason)).increment(1);
        c.write(new Text("reject:" + k), new Text(JsonLine.encode(r)))
    }
  }
}
object InputVerifier {
  def verify(c: HadoopConfig): Unit = {
    require(
      c.maxInputBytes > 0 && c.maxInputBytes <= Int.MaxValue && c.maxRecords > 0 && c.maxRecords <= Int.MaxValue && c.maxRecordBytes > 0 && c.maxRecordBytes <= Int.MaxValue,
      "bounded Hadoop inputs must fit JVM array and counter limits"
    )
    val paths = Vector(
      c.inputUri,
      c.openAlexInput,
      c.orcidInput,
      c.crossrefInput,
      c.inputManifest,
      c.dblpSidecar,
      c.openAlexSidecar,
      c.orcidSidecar,
      c.crossrefSidecar
    )
    require(
      paths.forall(p => p.nonEmpty && HadoopFiles.exists(p)),
      "all source, sidecar, and manifest paths must exist"
    )
    Vector(c.dblpSidecar, c.openAlexSidecar, c.orcidSidecar, c.crossrefSidecar).foreach { p =>
      val obj = ujson.read(HadoopFiles.text(p, c.maxInputBytes)).obj
      require(
        obj.contains("retrieved_at") && obj
          .contains("source_url") && (obj.contains("runId") || obj.contains("source_run_id")),
        "sidecar lacks immutable provenance"
      )
    }
    Vector(
      (c.inputUri, c.dblpSidecar),
      (c.openAlexInput, c.openAlexSidecar),
      (c.orcidInput, c.orcidSidecar),
      (c.crossrefInput, c.crossrefSidecar)
    ).foreach { case (input, side) =>
      val so = ujson.read(HadoopFiles.text(side, c.maxInputBytes)).obj
      val expected =
        so.get("output_sha256").orElse(so.get("sha256")).flatMap(_.strOpt).getOrElse("")
      val size = new org.apache.hadoop.fs.Path(input)
        .getFileSystem(new org.apache.hadoop.conf.Configuration())
        .getFileStatus(new org.apache.hadoop.fs.Path(input))
        .getLen;
      require(size <= c.maxInputBytes && expected.nonEmpty, "input digest/size metadata missing");
      val bytes = HadoopFiles.bytes(input, c.maxInputBytes);
      require(bytes.length == size, "input changed during verification")
      val md = java.security.MessageDigest.getInstance("SHA-256");
      val actual = md.digest(bytes).map("%02x".format(_)).mkString;
      require(actual.equalsIgnoreCase(expected), "input SHA-256 mismatch")
      so.get("output_bytes")
        .flatMap(_.numOpt)
        .foreach(n => require(n.toLong == bytes.length, "sidecar byte mismatch"));
      so.get("records")
        .flatMap(_.numOpt)
        .foreach(n => require(n.toLong <= c.maxRecords, "sidecar record bound exceeded"))
    }
  }
}
