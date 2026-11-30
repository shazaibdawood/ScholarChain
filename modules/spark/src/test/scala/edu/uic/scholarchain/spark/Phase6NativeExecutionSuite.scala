package edu.uic.scholarchain.spark

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.security.MessageDigest
import scala.concurrent.duration.*
import munit.FunSuite
import org.apache.spark.sql.SparkSession
import org.apache.hadoop.fs.Path
import ujson.*

class Phase6NativeExecutionSuite extends FunSuite {
  override val munitTimeout = 120.seconds
  private lazy val spark = SparkSession
    .builder()
    .master("local[2]")
    .appName("phase6-native-test")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
  override def beforeAll(): Unit = spark.sparkContext.setLogLevel("ERROR")
  override def afterAll(): Unit = if (spark != null) spark.stop()
  private def sha(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"$b%02x").mkString
  private def fixture(): (java.nio.file.Path, Array[Byte]) = {
    val dir = Files.createTempDirectory("phase6-native-binding")
    val input = dir.resolve("input.json"); val inputBytes = "{}".getBytes(StandardCharsets.UTF_8);
    Files.write(input, inputBytes)
    val run = "00000000-0000-4000-8000-000000000001"
    val configBytes = s"{\"runId\":\"$run\"}".getBytes(StandardCharsets.UTF_8)
    val binding = Obj(
      "schema" -> "scholarchain.native-execution-binding.v1",
      "sourceCommit" -> ("a" * 40),
      "candidateSha256" -> ("b" * 64),
      "inputManifestSha256" -> sha(inputBytes),
      "configSha256" -> sha(configBytes),
      "executionId" -> "execution-test",
      "runId" -> run,
      "inputManifestPath" -> input.toString
    )
    val path = dir.resolve("binding.json");
    Files.write(path, ujson.write(binding).getBytes(StandardCharsets.UTF_8))
    (path, configBytes)
  }
  test("raw config bytes bind execution and reject even whitespace changes") {
    val (path, bytes) = fixture()
    val config = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    assert(Phase6NativeExecution.load(path.toString, bytes, config, spark) != null)
    intercept[IllegalArgumentException] {
      Phase6NativeExecution.load(
        path.toString,
        (new String(bytes, StandardCharsets.UTF_8) + " ").getBytes(StandardCharsets.UTF_8),
        config,
        spark
      )
    }
  }
  test("local Spark action is grouped and evidence publication preserves existing artifact") {
    val (path, bytes) = fixture();
    val config = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    val evidence = Phase6NativeExecution.load(path.toString, bytes, config, spark)
    evidence.begin("write:tiny")
    import spark.implicits.*
    Seq(1, 2, 3).toDF("value").count()
    evidence.finish("write:tiny", Seq(1, 2, 3).toDF("value"), "tiny")
    val root = Files.createTempDirectory("phase6-native-output").toUri.toString
    evidence.publish(spark, root, Map.empty)
    val target = new Path(s"$root/manifests/native-execution.json")
    val fs = target.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val before = fs.getFileStatus(target).getLen
    intercept[IllegalArgumentException](evidence.publish(spark, root, Map.empty))
    assert(fs.getFileStatus(target).getLen == before)
  }
  test("missing Spark jobs and record-cap semantics resolve to uncertainty") {
    val (path, bytes) = fixture();
    val config = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    val evidence = Phase6NativeExecution.load(path.toString, bytes, config, spark)
    evidence.begin("never-launched")
    evidence.finish("never-launched", null, "missing")
    val root = Files.createTempDirectory("phase6-native-uncertain").toUri.toString
    evidence.publish(spark, root, Map.empty)
    val target = new Path(s"$root/manifests/native-execution.json")
    val fs = target.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val in = fs.open(target); val bytesOut = new Array[Byte](fs.getFileStatus(target).getLen.toInt)
    try in.readFully(0, bytesOut)
    finally in.close()
    assert(ujson.read(new String(bytesOut, StandardCharsets.UTF_8))("state").str == "UNCERTAIN")
  }
  test("driver failure is publishable without a completed run manifest") {
    val (path, bytes) = fixture();
    val config = ujson.read(new String(bytes, StandardCharsets.UTF_8))
    val evidence = Phase6NativeExecution.load(path.toString, bytes, config, spark)
    evidence.failed(new IllegalStateException("synthetic driver failure"))
    val root = Files.createTempDirectory("phase6-native-failure").toUri.toString
    evidence.publishFailure(spark, root)
    val target = new Path(s"$root/manifests/native-execution.json")
    val fs = target.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val in = fs.open(target); val result = new Array[Byte](fs.getFileStatus(target).getLen.toInt)
    try in.readFully(0, result)
    finally in.close()
    val payload = ujson.read(new String(result, StandardCharsets.UTF_8))
    assert(payload("state").str == "FAILED")
    assert(payload("driverFailure").str == classOf[IllegalStateException].getName)
    assert(!payload("driverFailure").str.contains("synthetic driver failure"))
    assert(!fs.exists(new Path(s"$root/manifests/run.json")))
  }
}
