package edu.uic.scholarchain.hadoop

import munit.FunSuite
import java.nio.file.Files

final class HadoopFilesSuite extends FunSuite {
  test("local URI verifies exact bytes and SHA") {
    val p = Files.createTempFile("phase4-bytes", ".json");
    val data = "{\"runId\":\"r\"}".getBytes("UTF-8"); Files.write(p, data)
    val got = HadoopFiles.verify(p.toString, HadoopFiles.sha256(data), data.length, data.length)
    assertEquals(got.toSeq, data.toSeq); Files.deleteIfExists(p)
  }
  test("wrong SHA, length, and oversize are rejected") {
    val p = Files.createTempFile("phase4-bytes", ".json"); val data = "{}".getBytes("UTF-8");
    Files.write(p, data)
    intercept[IllegalArgumentException](
      HadoopFiles.verify(p.toString, "0" * 64, data.length, data.length)
    )
    intercept[IllegalArgumentException](
      HadoopFiles.verify(p.toString, HadoopFiles.sha256(data), data.length + 1, data.length + 1)
    )
    intercept[IllegalArgumentException](HadoopFiles.bytes(p.toString, 1)); Files.deleteIfExists(p)
  }
  test("native execution binding validates identities and observed run and manifest") {
    val binding = NativeExecutionBinding("a" * 40, "b" * 64, "c" * 64, "d" * 64, "exec-1", "run-1")
    val encoded = NativeExecutionBinding.summary(binding, "run-1", "c" * 64)
    assertEquals(encoded("executionId").str, "exec-1")
    assertEquals(encoded("inputManifestSha256").str, "c" * 64)
    intercept[IllegalArgumentException](NativeExecutionBinding.summary(binding, "run-2", "c" * 64))
    intercept[IllegalArgumentException](NativeExecutionBinding.summary(binding, "run-1", "e" * 64))
    intercept[IllegalArgumentException](
      NativeExecutionBinding("bad", "b" * 64, "c" * 64, "d" * 64, "exec-1", "run-1")
    )
  }
  test("external native binding verifies bounded files and exact config bytes") {
    val manifest = Files.createTempFile("phase4-binding-manifest", ".json")
    val bindingFile = Files.createTempFile("phase4-binding", ".json")
    val configBytes = "inputManifest = \"ignored-by-loader\"\n".getBytes("UTF-8")
    val manifestBytes = "{\"runId\":\"run-1\"}".getBytes("UTF-8")
    Files.write(manifest, manifestBytes)
    val manifestPath = manifest.toUri.toString
    val bindingJson = ujson
      .Obj(
        "sourceCommit" -> ("a" * 40),
        "candidateSha256" -> ("b" * 64),
        "inputManifestSha256" -> HadoopFiles.sha256(manifestBytes),
        "configSha256" -> HadoopFiles.sha256(configBytes),
        "executionId" -> "exec-1",
        "runId" -> "run-1",
        "inputManifestPath" -> manifestPath
      )
      .render()
      .getBytes("UTF-8")
    Files.write(bindingFile, bindingJson)
    val loaded = NativeExecutionBinding.loadExternal(
      bindingFile.toUri.toString,
      configBytes,
      manifestPath,
      1024,
      "run-1"
    )
    assertEquals(loaded.executionId, "exec-1")
    intercept[IllegalArgumentException](
      NativeExecutionBinding.loadExternal(
        bindingFile.toUri.toString,
        "different".getBytes("UTF-8"),
        manifestPath,
        1024,
        "run-1"
      )
    )
    intercept[IllegalArgumentException](
      NativeExecutionBinding.loadExternal(
        bindingFile.toUri.toString,
        configBytes,
        "other-manifest",
        1024,
        "run-1"
      )
    )
    Files.deleteIfExists(bindingFile); Files.deleteIfExists(manifest)
  }
  test("sealed config requires JSON before Hadoop execution") {
    val p = Files.createTempFile("phase4-config", ".conf");
    val data = "runId = x".getBytes("UTF-8"); Files.write(p, data)
    intercept[Exception](
      Phase4Main.main(Array(p.toUri.toString, HadoopFiles.sha256(data), data.length.toString))
    );
    Files.deleteIfExists(p)
  }
  test("framework loader accepts local and yarn and rejects bogus") {
    val json =
      """{"runId":"run-00000000-0000-4000-8000-000000000001","snapshot":"s","dblpInput":"d","outputRoot":"o","schemaVersion":1,"featureVersion":"f","policyVersion":"p","maxBlockSize":2,"maxTeamSize":2,"partitions":1,"compression":false,"openAlexInput":"a","crossrefInput":"c","orcidInput":"r","maxInputBytes":100,"maxRecords":10,"maxRecordBytes":100,"splitBytes":10,"observedAt":"2026-01-01T00:00:00Z","inputManifest":"m","dblpSidecar":"ds","openAlexSidecar":"os","orcidSidecar":"rs","crossrefSidecar":"cs"}"""
    val p = Files.createTempFile("phase4-config", ".json"); Files.writeString(p, json)
    assertEquals(HadoopConfigLoader.load(p, Map.empty).map(_.frameworkName), Right("local"))
    assertEquals(
      HadoopConfigLoader
        .load(p, Map("SCHOLARCHAIN_HADOOP_FRAMEWORK_NAME" -> "yarn"))
        .map(_.frameworkName),
      Right("yarn")
    )
    assert(HadoopConfigLoader.load(p, Map("SCHOLARCHAIN_HADOOP_FRAMEWORK_NAME" -> "bogus")).isLeft);
    Files.deleteIfExists(p)
  }
}
