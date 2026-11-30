package edu.uic.scholarchain.phase11

import edu.uic.scholarchain.entityresolution.{GoldLabelImporter, PairSourceMap, Phase4Loader}
import munit.FunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit

class Phase11BoundedImportProcessSuite extends FunSuite {
  private val childClass = "edu.uic.scholarchain.phase11.Phase11BoundedImportChild"
  private val sparseSize = 96L * 1024L * 1024L
  private val deadlineSeconds = 20L

  test(
    "packet, annotation, pair-map, and Phase 4 loader byte bounds hold before large allocation"
  ) {
    val directory = Files.createTempDirectory("phase11-bounded-import-")
    val input = directory.resolve("oversized-sparse-input")
    val processLog = directory.resolve("child-output.log")
    var activeChild: Process = null
    try {
      val file = new java.io.RandomAccessFile(input.toFile, "rw")
      try file.setLength(sparseSize)
      finally file.close()

      Seq("packet", "csv", "pair-map", "phase4-loader").foreach { scenario =>
        val process = new ProcessBuilder(
          javaExecutable,
          "-Xmx64m",
          "-cp",
          System.getProperty("java.class.path"),
          childClass,
          scenario,
          input.toString
        ).redirectErrorStream(true).redirectOutput(processLog.toFile).start()
        activeChild = process
        val completed = try process.waitFor(deadlineSeconds, TimeUnit.SECONDS)
        catch {
          case interrupted: InterruptedException =>
            process.destroyForcibly()
            Thread.currentThread().interrupt()
            throw interrupted
        }
        if (!completed) {
          process.destroyForcibly()
          process.waitFor(5, TimeUnit.SECONDS)
          fail(s"$scenario child exceeded ${deadlineSeconds}s deadline")
        }
        val output = Files.readString(processLog, StandardCharsets.UTF_8)
        assertEquals(process.exitValue(), 0, s"$scenario child output: $output")
        assert(output.contains("BOUND_REJECTED"), s"$scenario child output: $output")
        activeChild = null
      }
    } finally {
      if (activeChild != null && activeChild.isAlive) {
        activeChild.destroyForcibly()
        activeChild.waitFor(5, TimeUnit.SECONDS)
      }
      Files.deleteIfExists(processLog)
      Files.deleteIfExists(input)
      Files.deleteIfExists(directory)
    }
  }

  private def javaExecutable: String = {
    val executable =
      if (System.getProperty("os.name").toLowerCase.contains("win")) "java.exe" else "java"
    Path.of(System.getProperty("java.home"), "bin", executable).toString
  }
}

object Phase11BoundedImportChild {
  def main(args: Array[String]): Unit = {
    require(args.length == 2, "expected scenario and input path")
    val path = Path.of(args(1))
    val maxBytes = 1024L
    val observed = args(0) match {
      case "packet" =>
        GoldLabelImporter.loadPacket(path, "irrelevant", maxBytes) match {
          case Left(error) if error == "packet-byte-bound-exceeded" => "BOUND_REJECTED"
          case other => throw new AssertionError(s"unexpected packet result: $other")
        }
      case "csv" =>
        GoldLabelImporter.importCsv(path, Map.empty, "packet-v1", "manifest-v1", maxBytes) match {
          case Left(error) if error == "annotation-byte-bound-exceeded" => "BOUND_REJECTED"
          case other => throw new AssertionError(s"unexpected annotation result: $other")
        }
      case "pair-map" =>
        PairSourceMap.load(path, "phase11-bounded-child", maxBytes) match {
          case Left(error) if error == "pair-map-byte-bound-exceeded" => "BOUND_REJECTED"
          case other => throw new AssertionError(s"unexpected pair-map result: $other")
        }
      case "phase4-loader" =>
        Phase4Loader.load(Seq(path), maxBytes = maxBytes) match {
          case Left(error) if error == s"byte-bound-exceeded:$path:0:maxBytes=1024" =>
            "BOUND_REJECTED"
          case other => throw new AssertionError(s"unexpected Phase 4 loader result: $other")
        }
      case other => throw IllegalArgumentException(s"unknown scenario: $other")
    }
    println(observed)
  }
}
