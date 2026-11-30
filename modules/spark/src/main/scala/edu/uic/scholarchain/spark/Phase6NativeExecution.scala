package edu.uic.scholarchain.spark

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.security.MessageDigest
import scala.collection.mutable.ArrayBuffer
import org.apache.spark.SparkContext
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import ujson.{Arr, Obj, Value}

/** Explicitly enabled, bounded evidence of actions performed by this native Spark run. */
private[spark] final class Phase6NativeExecution private (
    binding: Value,
    inputDigest: String,
    configDigest: String,
    runId: String,
    sc: SparkContext
) {
  private final case class Action(
      group: String,
      jobs: Seq[Int],
      states: Seq[String],
      state: String,
      count: Value,
      schema: Value,
      location: String
  )
  private val records = ArrayBuffer.empty[Action]
  private val tracker = sc.statusTracker
  private val maxRecords = 128
  private val maxJobs = 4096
  private val executionId = binding("executionId").str
  private var overflow = false
  private var driverFailure: Option[String] = None
  private def groupId(group: String): String = s"phase6-native-$executionId-$runId-$group"
  def begin(group: String): Unit = sc.setJobGroup(groupId(group), group, interruptOnCancel = false)
  def finish(group: String, df: DataFrame, location: String): Unit = {
    val ids = tracker.getJobIdsForGroup(groupId(group)).toSeq.sorted
    val excessJobs = ids.size > maxJobs
    val boundedIds = ids.take(maxJobs)
    val states =
      boundedIds.map(id => tracker.getJobInfo(id).map(_.status.toString).getOrElse("UNCERTAIN"))
    val state =
      if (ids.isEmpty || excessJobs || states.contains("UNCERTAIN")) "UNCERTAIN"
      else if (states.contains("FAILED")) "FAILED"
      else if (states.forall(_ == "SUCCEEDED")) "SUCCEEDED"
      else "UNCERTAIN"
    if (records.size >= maxRecords || excessJobs) overflow = true
    else
      records += Action(
        groupId(group),
        boundedIds,
        states,
        state,
        ujson.Null,
        if (df == null) ujson.Null else ujson.read(df.schema.json),
        location
      )
    sc.clearJobGroup()
  }
  def failed(t: Throwable): Unit = driverFailure = Some(t.getClass.getName)
  private def payload(relations: Map[String, DataFrame], root: String): String = {
    val rows = relations.toSeq.sortBy(_._1).map { case (name, df) =>
      val action = records.find(_.group.endsWith(s"write:$name"))
      Obj(
        "relation" -> name,
        "count" -> ujson.Null,
        "schema" -> ujson.read(df.schema.json),
        "location" -> s"$root/$name",
        "groupId" -> action.map(a => ujson.Str(a.group)).getOrElse(ujson.Str("")),
        "jobIds" -> Arr.from(action.toSeq.flatMap(_.jobs)),
        "jobStates" -> Arr.from(action.toSeq.flatMap(_.states)),
        "state" -> action.map(_.state).getOrElse("UNCERTAIN")
      )
    }
    val states = records.map(_.state)
    val overall =
      if (driverFailure.nonEmpty || states.contains("FAILED")) "FAILED"
      else if (overflow || states.contains("UNCERTAIN") || states.contains("RUNNING")) "UNCERTAIN"
      else if (states.nonEmpty && states.forall(_ == "SUCCEEDED")) "SUCCEEDED"
      else "UNCERTAIN"
    ujson.write(
      Obj(
        "schema" -> "scholarchain.spark-native-execution.v1",
        "binding" -> binding,
        "inputManifestSha256" -> inputDigest,
        "configSha256" -> configDigest,
        "runId" -> runId,
        "applicationId" -> sc.applicationId,
        "state" -> overall,
        "driverFailure" -> driverFailure.map(ujson.Str(_)).getOrElse(ujson.Null),
        "recordOverflow" -> overflow,
        "actions" -> Arr.from(
          records.map(a =>
            Obj(
              "groupId" -> a.group,
              "jobIds" -> Arr.from(a.jobs),
              "jobStates" -> Arr.from(a.states),
              "state" -> a.state,
              "location" -> a.location
            )
          )
        ),
        "relations" -> Arr.from(rows)
      ),
      indent = 2
    )
  }
  def publish(spark: SparkSession, root: String, relations: Map[String, DataFrame]): Unit =
    Phase6IO.writeNativeExecution(spark, root, payload(relations, root))
  def publishFailure(spark: SparkSession, root: String): Unit =
    Phase6IO.writeNativeExecution(spark, root, payload(Map.empty, root))
}

private[spark] object Phase6NativeExecution {
  private def sha(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"$b%02x").mkString
  private def readLocalBounded(path: String, limit: Long): Array[Byte] = {
    val p = Paths.get(path)
    require(Files.isRegularFile(p), "file must be regular")
    val in = Files.newInputStream(p)
    try {
      val bytes = in.readNBytes(Math.toIntExact(limit + 1L))
      require(bytes.length.toLong <= limit, s"file exceeds $limit bytes")
      bytes
    } finally in.close()
  }
  def load(
      path: String,
      configBytes: Array[Byte],
      config: Value,
      spark: SparkSession
  ): Phase6NativeExecution = {
    require(configBytes.length <= 1048576, "config exceeds 1 MiB")
    val bindingBytes = readLocalBounded(path, 65536L)
    val binding = ujson.read(new String(bindingBytes, StandardCharsets.UTF_8))
    require(
      binding("schema").str == "scholarchain.native-execution-binding.v1",
      "unsupported binding schema"
    )
    def hex(key: String, size: Int): String = {
      val v = binding(key).str; require(v.matches(s"(?i)^[0-9a-f]{$size}$$"), s"invalid $key"); v
    }
    val sourceCommit = hex("sourceCommit", 40); val candidate = hex("candidateSha256", 64)
    val expectedInput = hex("inputManifestSha256", 64); val expectedConfig = hex("configSha256", 64)
    val executionId = binding("executionId").str
    require(executionId.nonEmpty && executionId.length <= 128, "invalid executionId")
    require(
      binding("runId").str == config("runId").str,
      "binding runId does not match configured runId"
    )
    val inputPath = new HadoopPath(binding("inputManifestPath").str)
    val inputFs = inputPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val inputStatus = inputFs.getFileStatus(inputPath)
    require(
      inputStatus.isFile && inputStatus.getLen <= 1048576L,
      "input manifest missing or exceeds 1 MiB"
    )
    val inputStream = inputFs.open(inputPath)
    val inputBytes = try {
      val out = new java.io.ByteArrayOutputStream()
      val buffer = new Array[Byte](8192)
      var read = inputStream.read(buffer)
      var total = 0
      while (read >= 0) {
        if (read > 0) {
          total += read; require(total <= 1048576, "input manifest exceeds 1 MiB");
          out.write(buffer, 0, read)
        }
        read = inputStream.read(buffer)
      }
      out.toByteArray
    } finally inputStream.close()
    val inputHash = sha(inputBytes)
    require(inputHash.equalsIgnoreCase(expectedInput), "input manifest hash mismatch")
    val configHash = sha(configBytes)
    require(configHash.equalsIgnoreCase(expectedConfig), "raw config SHA-256 mismatch")
    val normalized = Obj(
      "schema" -> binding("schema"),
      "sourceCommit" -> sourceCommit,
      "candidateSha256" -> candidate,
      "inputManifestSha256" -> inputHash,
      "configSha256" -> configHash,
      "executionId" -> executionId,
      "runId" -> binding("runId")
    )
    new Phase6NativeExecution(
      normalized,
      inputHash,
      configHash,
      binding("runId").str,
      spark.sparkContext
    )
  }
}
