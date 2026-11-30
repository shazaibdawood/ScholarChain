package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import munit.FunSuite

/** Synthetic subprocess protocol tests only; they do not load or represent the MiniLM model. */
object MiniLmSyntheticWorkerProcess {
  private val model = ujson.Obj(
    "provider" -> "onnxruntime-cpu",
    "modelId" -> "sentence-transformers/all-MiniLM-L6-v2",
    "revision" -> "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "artifactSha256" -> "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "licenseId" -> "Apache-2.0",
    "dimension" -> 384
  )
  private val settings = ujson.Obj(
    "normalization" -> "l2",
    "pooling" -> "attention-mask-mean",
    "inputLimitTokens" -> 256,
    "chunkerVersion" -> "unicode-utf8-codepoint-v1",
    "templateVersion" -> "phase8-template-v1",
    "settingsHash" -> "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
  )
  def main(args: Array[String]): Unit = {
    val mode = args(0)
    if (mode == "environment") {
      val names = Vector(
        "LANG",
        "OPENBLAS_NUM_THREADS",
        "OMP_NUM_THREADS",
        "MKL_NUM_THREADS",
        "RAYON_NUM_THREADS",
        "TOKENIZERS_PARALLELISM",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY"
      )
      val environment = ujson.Obj.from(
        names.map(name =>
          name -> Option(System.getenv(name)).map(value => ujson.Str(value)).getOrElse(ujson.Null)
        )
      )
      System.out.println(environment.render())
      return
    }
    if (mode == "hang") Thread.sleep(10000L)
    if (mode == "overflow") { System.out.print("x" * 20000); System.out.flush(); return }
    val expectedHash = args(1)
    val input = System.in.readAllBytes()
    require(input.startsWith("GO\n".getBytes(StandardCharsets.US_ASCII)))
    val request = ujson.read(new String(input.drop(3), StandardCharsets.UTF_8))
    val textBytes = request("text").str.getBytes(StandardCharsets.UTF_8)
    val hash = if (mode == "wrong-hash") "f" * 64 else Hashing.sha256(textBytes)
    require(hash == expectedHash || mode == "wrong-hash")
    val outputModel = ujson.read(model.render())
    if (mode == "wrong-model") outputModel("modelId") = "other-model"
    val response = ujson.Obj(
      "status" -> "OK",
      "textHash" -> hash,
      "model" -> outputModel,
      "settings" -> settings,
      "modelVersion" -> "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712",
      "tokenCount" -> 2,
      "originalTokenCount" -> 2,
      "truncated" -> false,
      "vector" -> ujson.Arr.from(Vector(1.0) ++ Vector.fill(383)(0.0))
    )
    val normal = response.render()
    val rendered = if (mode == "nonfinite") {
      val malicious = normal.replaceFirst("\"vector\":\\[[^,]+", "\"vector\":[1e9999")
      require(
        malicious != normal && malicious.contains("\"vector\":[1e9999"),
        "synthetic nonfinite response was not constructed"
      )
      malicious
    } else normal
    System.out.write((rendered + "\n").getBytes(StandardCharsets.UTF_8))
    System.out.flush()
  }
}

final class ProductionMiniLmProcessEmbeddingProviderSuite extends FunSuite {
  private val javaExecutable = Path
    .of(
      System.getProperty("java.home"),
      "bin",
      if (System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT).contains("win"))
        "java.exe"
      else "java"
    )
    .toAbsolutePath
  private val classpath = System.getProperty("java.class.path")
  private val workDir = Path.of(System.getProperty("user.dir")).toAbsolutePath
  private val binding = MiniLmWorkerBinding(
    workDir.resolve("synthetic-prlimit"),
    "0" * 64,
    workDir.resolve("synthetic-python"),
    workDir.resolve("local_minilm_worker.py"),
    workDir.resolve("synthetic-assets"),
    workDir,
    processTimeoutMillis = 2000L
  )
  private val query = "bounded synthetic query"
  private val inputBytes = query.getBytes(StandardCharsets.UTF_8).toVector
  private val input = EmbeddingInput(inputBytes, Hashing.sha256(inputBytes.toArray))

  private final class SubprocessExecutor(mode: String) extends MiniLmProcessExecutor {
    def execute(request: Array[Byte], textHash: String): MiniLmProcessOutput =
      BoundedMiniLmProcessRunner.execute(
        Vector(
          javaExecutable.toString,
          "-cp",
          classpath,
          "edu.uic.scholarchain.storage.MiniLmSyntheticWorkerProcess",
          mode,
          textHash
        ),
        workDir,
        request,
        binding.processTimeoutMillis,
        binding.maxResponseBytes,
        binding.maxStderrBytes
      )
  }

  test("actual subprocess protocol sends GO and one query on stdin and returns accepted identity") {
    val provider =
      ProductionMiniLmProcessEmbeddingProvider.forTests(binding, new SubprocessExecutor("ok"))
    val result = provider.embed(Vector(input))
    assertEquals(result.size, 1)
    assertEquals(result.head.textHash, input.textHash)
    assertEquals(result.head.values.size, 384)
    assertEquals(result.head.values.head, 1.0f)
  }

  test("worker response text hash and model identity mismatches fail closed") {
    val badHash = ProductionMiniLmProcessEmbeddingProvider.forTests(
      binding,
      new SubprocessExecutor("wrong-hash")
    )
    intercept[IllegalArgumentException](badHash.embed(Vector(input)))
    val badModel = ProductionMiniLmProcessEmbeddingProvider.forTests(
      binding,
      new SubprocessExecutor("wrong-model")
    )
    intercept[IllegalArgumentException](badModel.embed(Vector(input)))
    val nonfinite = ProductionMiniLmProcessEmbeddingProvider.forTests(
      binding,
      new SubprocessExecutor("nonfinite")
    )
    intercept[Exception](nonfinite.embed(Vector(input)))
  }

  test("batch size, input hash and UTF-8 bounds are checked before process launch") {
    val executor = new SubprocessExecutor("ok")
    val provider = ProductionMiniLmProcessEmbeddingProvider.forTests(binding, executor)
    intercept[IllegalArgumentException](provider.embed(Vector(input, input)))
    intercept[IllegalArgumentException](provider.embed(Vector(input.copy(textHash = "0" * 64))))
    val invalidUtf8 = EmbeddingInput(Vector(0xff.toByte), Hashing.sha256(Array(0xff.toByte)))
    intercept[Exception](provider.embed(Vector(invalidUtf8)))
  }

  test("subprocess deadline and output caps terminate the child") {
    val timeout = intercept[StorageFailure] {
      BoundedMiniLmProcessRunner.execute(
        Vector(
          javaExecutable.toString,
          "-cp",
          classpath,
          "edu.uic.scholarchain.storage.MiniLmSyntheticWorkerProcess",
          "hang",
          "a" * 64
        ),
        workDir,
        "GO\n{}".getBytes(StandardCharsets.UTF_8),
        100L,
        16 * 1024,
        256
      )
    }
    assertEquals(timeout.code, "EmbeddingWorkerDeadline")
    intercept[StorageFailure] {
      BoundedMiniLmProcessRunner.execute(
        Vector(
          javaExecutable.toString,
          "-cp",
          classpath,
          "edu.uic.scholarchain.storage.MiniLmSyntheticWorkerProcess",
          "overflow",
          "a" * 64
        ),
        workDir,
        Array.emptyByteArray,
        2000L,
        64,
        256
      )
    }
  }

  test("child receives bounded numerical thread settings and no ambient AWS credentials") {
    val output = BoundedMiniLmProcessRunner.execute(
      Vector(
        javaExecutable.toString,
        "-cp",
        classpath,
        "edu.uic.scholarchain.storage.MiniLmSyntheticWorkerProcess",
        "environment",
        "a" * 64
      ),
      workDir,
      "GO\n{}".getBytes(StandardCharsets.UTF_8),
      2000L,
      16 * 1024,
      256
    )
    val environment = ujson.read(new String(output.stdout, StandardCharsets.UTF_8).trim)
    assertEquals(environment("OPENBLAS_NUM_THREADS"), ujson.Str("1"))
    assertEquals(environment("OMP_NUM_THREADS"), ujson.Str("1"))
    assertEquals(environment("MKL_NUM_THREADS"), ujson.Str("1"))
    assertEquals(environment("RAYON_NUM_THREADS"), ujson.Str("1"))
    assertEquals(environment("TOKENIZERS_PARALLELISM"), ujson.Str("false"))
    assertEquals(environment("AWS_ACCESS_KEY_ID"), ujson.Null)
    assertEquals(environment("AWS_SECRET_ACCESS_KEY"), ujson.Null)
  }

  test("cgroup v1/v2 memory guard requires a finite bounded container limit") {
    val root = Files.createTempDirectory("minilm-cgroup-fixture-")
    try {
      Files.writeString(root.resolve("memory.max"), "2147483648\n")
      assertEquals(
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024),
        2L * 1024 * 1024 * 1024
      )
      Files.writeString(root.resolve("memory.max"), "4294967296\n")
      intercept[Exception](
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024)
      )
      Files.writeString(root.resolve("memory.max"), "max\n")
      intercept[Exception](
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024)
      )
      Files.write(root.resolve("memory.max"), Array.emptyByteArray)
      intercept[Exception](
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024)
      )
      assertEquals(
        CgroupMemoryResourceGuard.parseMemoryValue(
          0L,
          "2147483648".getBytes(StandardCharsets.US_ASCII)
        ),
        "2147483648"
      )
      intercept[IllegalArgumentException](
        CgroupMemoryResourceGuard.parseMemoryValue(0L, Array.emptyByteArray)
      )
      intercept[IllegalArgumentException](
        CgroupMemoryResourceGuard.parseMemoryValue(0L, Array.fill[Byte](129)('1'.toByte))
      )
      Files.writeString(root.resolve("memory.max"), "2GiB\n")
      intercept[Exception](
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024)
      )
      Files.writeString(root.resolve("memory.max"), "2147483649\n")
      intercept[Exception](
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024)
      )
      Files.delete(root.resolve("memory.max"))
      Files.writeString(root.resolve("memory-target"), "2147483648\n")
      Files.createSymbolicLink(root.resolve("memory.max"), root.resolve("memory-target"))
      intercept[Exception](
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024)
      )
      Files.delete(root.resolve("memory.max"))
      Files.delete(root.resolve("memory-target"))
      Files.createDirectory(root.resolve("memory"))
      Files.writeString(root.resolve("memory/memory.limit_in_bytes"), "1073741824\n")
      assertEquals(
        CgroupMemoryResourceGuard.requireBoundedAt(root, 2L * 1024 * 1024 * 1024),
        1024L * 1024 * 1024
      )
    } finally {
      Files.deleteIfExists(root.resolve("memory/memory.limit_in_bytes"))
      Files.deleteIfExists(root.resolve("memory"))
      Files.deleteIfExists(root.resolve("memory.max"))
      Files.deleteIfExists(root)
    }
  }

  test("production provider rejects a worker script whose pinned digest differs") {
    val script = workDir.resolve("scripts/phase13/local_minilm_worker.py")
    if (Files.isRegularFile(script)) {
      val bad = binding.copy(workerScript = script, workerScriptSha256 = "0" * 64)
      intercept[IllegalArgumentException](ProductionMiniLmProcessEmbeddingProvider.create(bad))
      val badLimit =
        binding.copy(workerScript = script, prlimitExecutable = script, prlimitSha256 = "0" * 64)
      intercept[IllegalArgumentException](ProductionMiniLmProcessEmbeddingProvider.create(badLimit))
    }
  }
}
