package edu.uic.scholarchain.storage

import java.io.ByteArrayOutputStream
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.nio.file.{Files, LinkOption, Path}
import java.util.concurrent.{FutureTask, TimeUnit, TimeoutException}
import scala.util.control.NonFatal
import ujson.*

final case class MiniLmWorkerBinding(
    prlimitExecutable: Path,
    prlimitSha256: String,
    pythonExecutable: Path,
    workerScript: Path,
    assetRoot: Path,
    workingDirectory: Path,
    workerScriptSha256: String = "2c4bb8a4d32e8195f3d7d4cb023724ded34fc676cd6f334bc7a5250b53849007",
    processTimeoutMillis: Long = 300000L,
    maxRequestBytes: Int = 16 * 1024,
    maxResponseBytes: Int = 16 * 1024,
    maxStderrBytes: Int = 256,
    maximumMemoryBytes: Long = 2L * 1024 * 1024 * 1024,
    maximumWorkerCpuSeconds: Int = 300,
    maximumWorkerProcesses: Int = 512
) {
  require(
    prlimitExecutable.isAbsolute && prlimitSha256.matches(
      "[0-9a-f]{64}"
    ) && pythonExecutable.isAbsolute && workerScript.isAbsolute && assetRoot.isAbsolute && workingDirectory.isAbsolute
  )
  require(workerScriptSha256.matches("[0-9a-f]{64}"))
  require(processTimeoutMillis > 0 && processTimeoutMillis <= 300000L)
  require(
    maxRequestBytes > 0 && maxRequestBytes <= 16 * 1024 && maxResponseBytes > 0 && maxResponseBytes <= 16 * 1024 && maxStderrBytes > 0 && maxStderrBytes <= 256
  )
  require(maximumMemoryBytes > 0 && maximumMemoryBytes <= 2L * 1024 * 1024 * 1024)
  require(
    maximumWorkerCpuSeconds > 0 && maximumWorkerCpuSeconds <= 300 && maximumWorkerProcesses >= 8 && maximumWorkerProcesses <= 4096
  )
  require(processTimeoutMillis <= maximumWorkerCpuSeconds.toLong * 1000L)
  override def toString: String =
    s"MiniLmWorkerBinding(python=<explicit>,worker=<explicit>,assets=<explicit>,limits=memory:$maximumMemoryBytes,cpuSeconds:$maximumWorkerCpuSeconds,pids:$maximumWorkerProcesses)"
}

private[storage] final case class MiniLmProcessOutput(
    stdout: Array[Byte],
    stderrBytes: Int,
    exitCode: Int
)
private[storage] trait MiniLmProcessExecutor {
  def execute(request: Array[Byte], textHash: String): MiniLmProcessOutput
}

/** Java owns wall-clock timeout and pipe caps. The host role container must enforce its finite
  * memory cgroup; the pinned prlimit executable applies finite worker CPU-time and process-count
  * limits, including when the container runtime exposes CPU shares without a quota.
  */
private[storage] object BoundedMiniLmProcessRunner {
  def execute(
      command: Vector[String],
      workingDirectory: Path,
      request: Array[Byte],
      timeoutMillis: Long,
      stdoutCap: Int,
      stderrCap: Int
  ): MiniLmProcessOutput = {
    require(command.nonEmpty && request.length <= 16 * 1024 && timeoutMillis > 0)
    val builder = new ProcessBuilder(command*)
    builder.directory(workingDirectory.toFile)
    val childEnvironment = builder.environment()
    childEnvironment.clear()
    childEnvironment.put("LANG", "C.UTF-8")
    childEnvironment.put("OPENBLAS_NUM_THREADS", "1")
    childEnvironment.put("OMP_NUM_THREADS", "1")
    childEnvironment.put("MKL_NUM_THREADS", "1")
    childEnvironment.put("RAYON_NUM_THREADS", "1")
    childEnvironment.put("TOKENIZERS_PARALLELISM", "false")
    val process = try builder.start()
    catch {
      case NonFatal(_) =>
        throw StorageFailure(
          "EmbeddingWorkerStartFailed",
          "pinned embedding worker could not start",
          false
        )
    }

    def reader(stream: java.io.InputStream, cap: Int): FutureTask[Array[Byte]] =
      new FutureTask[Array[Byte]](() => {
        val output = new ByteArrayOutputStream(math.min(cap, 4096))
        val buffer = new Array[Byte](1024)
        var total = 0
        var count = stream.read(buffer)
        while (count >= 0) {
          total = Math.addExact(total, count)
          if (total > cap) {
            process.destroyForcibly()
            throw StorageFailure(
              "EmbeddingWorkerOutputLimit",
              "embedding worker exceeded its output bound",
              false
            )
          }
          output.write(buffer, 0, count)
          count = stream.read(buffer)
        }
        output.toByteArray
      })
    val stdoutTask = reader(process.getInputStream, stdoutCap)
    val stderrTask = reader(process.getErrorStream, stderrCap)
    val stdoutThread = new Thread(stdoutTask, "minilm-worker-stdout")
    val stderrThread = new Thread(stderrTask, "minilm-worker-stderr")
    stdoutThread.setDaemon(true)
    stderrThread.setDaemon(true)
    stdoutThread.start()
    stderrThread.start()
    def killTree(): Unit = {
      try process.toHandle.descendants().forEach(handle => { handle.destroyForcibly(); () })
      catch { case NonFatal(_) => () }
      if (process.isAlive) process.destroyForcibly()
    }
    try {
      val stdin = process.getOutputStream
      stdin.write("GO\n".getBytes(StandardCharsets.US_ASCII))
      stdin.write(request)
      stdin.close()
      if (!process.waitFor(timeoutMillis, TimeUnit.MILLISECONDS)) {
        killTree()
        process.waitFor(10, TimeUnit.SECONDS)
        throw StorageFailure(
          "EmbeddingWorkerDeadline",
          "embedding worker exceeded its deadline",
          false
        )
      }
      val stdout = stdoutTask.get(10, TimeUnit.SECONDS)
      val stderr = stderrTask.get(10, TimeUnit.SECONDS)
      if (process.exitValue() != 0 || stderr.nonEmpty)
        throw StorageFailure(
          "EmbeddingWorkerFailed",
          "embedding worker failed without a usable response",
          false
        )
      MiniLmProcessOutput(stdout, stderr.length, process.exitValue())
    } catch {
      case failure: StorageFailure =>
        killTree()
        throw failure
      case _: TimeoutException =>
        killTree()
        throw StorageFailure(
          "EmbeddingWorkerDeadline",
          "embedding worker exceeded its deadline",
          false
        )
      case _: InterruptedException =>
        killTree()
        Thread.currentThread().interrupt()
        throw StorageFailure(
          "EmbeddingWorkerInterrupted",
          "embedding worker was interrupted",
          false
        )
      case NonFatal(_) =>
        killTree()
        throw StorageFailure(
          "EmbeddingWorkerFailed",
          "embedding worker failed without a usable response",
          false
        )
    } finally {
      try process.getOutputStream.close()
      catch { case NonFatal(_) => () }
      if (process.isAlive) killTree()
    }
  }
}

private[storage] object CgroupMemoryResourceGuard {
  private val systemRoot = Path.of("/sys/fs/cgroup")
  def requireBounded(maxMemoryBytes: Long): Long = requireBoundedAt(systemRoot, maxMemoryBytes)
  private[storage] def parseMemoryValue(declaredSize: Long, bytes: Array[Byte]): String = {
    require(declaredSize >= 0 && declaredSize <= 128, "cgroup resource value exceeds byte bound")
    require(bytes.nonEmpty && bytes.length <= 128, "cgroup resource value is empty or oversized")
    val text = new String(bytes, StandardCharsets.US_ASCII).trim
    require(text.matches("[0-9]+"), "cgroup resource value is not numeric")
    text
  }

  private[storage] def requireBoundedAt(root: Path, maxMemoryBytes: Long): Long = {
    require(
      Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(root),
      "Linux cgroup memory boundary is unavailable"
    )
    def read(path: Path): String = {
      require(
        Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(path),
        "Linux cgroup memory limit is unavailable"
      )
      val size = Files.size(path)
      require(size >= 0 && size <= 128, "cgroup resource value exceeds byte bound")
      val input = Files.newInputStream(path)
      val bytes = try input.readNBytes(129)
      finally input.close()
      parseMemoryValue(size, bytes)
    }
    val v2 = root.resolve("memory.max")
    val v1 = root.resolve("memory").resolve("memory.limit_in_bytes")
    val memory =
      if (Files.isRegularFile(v2, LinkOption.NOFOLLOW_LINKS)) read(v2).toLong
      else if (Files.isRegularFile(v1, LinkOption.NOFOLLOW_LINKS)) read(v1).toLong
      else throw new IllegalArgumentException("Linux cgroup v1/v2 memory controller is unavailable")
    require(
      memory > 0 && memory <= maxMemoryBytes,
      "container memory limit exceeds accepted MiniLM bound"
    )
    memory
  }
}

private[storage] final class DirectMiniLmProcessExecutor(binding: MiniLmWorkerBinding)
    extends MiniLmProcessExecutor {
  private def verifyPath(path: Path, directory: Boolean): Unit = {
    require(
      !Files.isSymbolicLink(path) && (if (directory)
                                        Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
                                      else Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)),
      "pinned model input path is unavailable"
    )
    val canonical = path.toRealPath(LinkOption.NOFOLLOW_LINKS)
    require(canonical == path.normalize(), "pinned model input path is not canonical")
  }
  private def verifyWorker(): Unit = {
    verifyPath(binding.workerScript, directory = false)
    val size = Files.size(binding.workerScript)
    require(size > 0 && size <= 128 * 1024, "pinned worker script exceeds byte bound")
    val digest = Hashing.sha256(Files.readAllBytes(binding.workerScript))
    require(digest == binding.workerScriptSha256, "pinned worker implementation digest mismatch")
    verifyPath(binding.prlimitExecutable, directory = false)
    val prlimitSize = Files.size(binding.prlimitExecutable)
    require(
      prlimitSize > 0 && prlimitSize <= 32 * 1024 * 1024,
      "pinned prlimit executable exceeds bound"
    )
    require(
      Hashing.sha256(Files.readAllBytes(binding.prlimitExecutable)) == binding.prlimitSha256,
      "pinned prlimit executable digest mismatch"
    )
    verifyPath(binding.assetRoot, directory = true)
    verifyPath(binding.pythonExecutable, directory = false)
    verifyPath(binding.workingDirectory, directory = true)
    CgroupMemoryResourceGuard.requireBounded(binding.maximumMemoryBytes)
  }
  def validateRuntime(): Unit = verifyWorker()
  def execute(request: Array[Byte], textHash: String): MiniLmProcessOutput = {
    verifyWorker()
    val command = Vector(
      binding.prlimitExecutable.toString,
      s"--cpu=${binding.maximumWorkerCpuSeconds}:${binding.maximumWorkerCpuSeconds}",
      s"--nproc=${binding.maximumWorkerProcesses}:${binding.maximumWorkerProcesses}",
      "--",
      binding.pythonExecutable.toString,
      "-I",
      "-B",
      binding.workerScript.toString,
      "--asset-root",
      binding.assetRoot.toString,
      "--_worker",
      "--expected-text-hash",
      textHash
    )
    BoundedMiniLmProcessRunner.execute(
      command,
      binding.workingDirectory,
      request,
      binding.processTimeoutMillis,
      binding.maxResponseBytes,
      binding.maxStderrBytes
    )
  }
}

/** One exact query per fresh, resource-limited worker process. Raw query bytes are sent only over
  * stdin and never added to arguments, logs, errors, receipts, or ambient process environment.
  */
final class ProductionMiniLmProcessEmbeddingProvider private[storage] (
    binding: MiniLmWorkerBinding,
    executor: MiniLmProcessExecutor
) extends EmbeddingProvider {
  val model = EmbeddingModelIdentity(
    "onnxruntime-cpu",
    "sentence-transformers/all-MiniLM-L6-v2",
    "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "Apache-2.0",
    384
  )
  val settings = EmbeddingSettingsIdentity(
    "l2",
    "attention-mask-mean",
    256,
    "unicode-utf8-codepoint-v1",
    "phase8-template-v1",
    "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
  )
  private val acceptedModelVersion =
    "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"
  require(
    binding != null && executor != null && model.version(settings) == acceptedModelVersion,
    "accepted Phase 8 MiniLM identity differs from worker binding"
  )

  private def decodeUtf8(input: Vector[Byte]): String =
    StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
      .decode(java.nio.ByteBuffer.wrap(input.toArray))
      .toString

  private def response(output: Array[Byte], expectedHash: String): EmbeddedVector = {
    require(
      output.nonEmpty && output.length <= binding.maxResponseBytes && output.last == '\n'.toByte,
      "worker response is malformed or oversized"
    )
    require(
      output.dropRight(1).forall(b => b != '\n'.toByte && b != '\r'.toByte),
      "worker returned multiple response lines"
    )
    val responseText = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
      .decode(java.nio.ByteBuffer.wrap(output))
      .toString
    val value = ujson.read(responseText)
    val fields = Set(
      "status",
      "textHash",
      "model",
      "settings",
      "modelVersion",
      "tokenCount",
      "originalTokenCount",
      "truncated",
      "vector"
    )
    require(
      value.isInstanceOf[Obj] && value.obj.keySet == fields,
      "worker response schema mismatch"
    )
    require(
      value("status") == Str("OK") && value("textHash") == Str(expectedHash),
      "worker text binding mismatch"
    )
    val expectedModel = Obj(
      "provider" -> model.provider,
      "modelId" -> model.modelId,
      "revision" -> model.revision,
      "artifactSha256" -> model.artifactSha256,
      "licenseId" -> model.licenseId,
      "dimension" -> model.dimension
    )
    val expectedSettings = Obj(
      "normalization" -> settings.normalization,
      "pooling" -> settings.pooling,
      "inputLimitTokens" -> settings.inputLimitTokens,
      "chunkerVersion" -> settings.chunkerVersion,
      "templateVersion" -> settings.templateVersion,
      "settingsHash" -> settings.settingsHash
    )
    require(
      value("model") == expectedModel && value("settings") == expectedSettings &&
        value("modelVersion") == Str(acceptedModelVersion),
      "worker model or settings identity mismatch"
    )
    def int(name: String): Int = value(name) match {
      case Num(n) if n.isFinite && n.isWhole && n >= 0 && n <= Int.MaxValue => n.toInt
      case _ => throw new IllegalArgumentException("invalid worker token receipt")
    }
    val tokenCount = int("tokenCount")
    val originalCount = int("originalTokenCount")
    require(
      tokenCount >= 1 && tokenCount <= settings.inputLimitTokens && originalCount >= tokenCount
    )
    require(
      value("truncated") == Bool(originalCount > settings.inputLimitTokens),
      "worker truncation receipt mismatch"
    )
    val raw = value("vector") match {
      case a: Arr if a.arr.size == model.dimension =>
        a.arr.toVector.map {
          case Num(n) if n.isFinite && n.toFloat.isFinite => n.toFloat
          case _ => throw new IllegalArgumentException("worker vector is not finite")
        }
      case _ => throw new IllegalArgumentException("worker vector dimension mismatch")
    }
    val norm = math.sqrt(raw.iterator.map(v => v.toDouble * v.toDouble).sum)
    require(norm.isFinite && math.abs(norm - 1.0) <= 1e-3, "worker vector is not L2 normalized")
    EmbeddedVector(expectedHash, raw)
  }

  def embed(inputs: Vector[EmbeddingInput]): Vector[EmbeddedVector] = {
    require(inputs.size == 1, "MiniLM worker accepts exactly one query per process")
    val input = inputs.head
    val text = decodeUtf8(input.textUtf8)
    val bytes = input.textUtf8.toArray
    require(
      text.nonEmpty && bytes.length <= 4096,
      "MiniLM query is empty or exceeds its UTF-8 byte bound"
    )
    val digest = Hashing.sha256(bytes)
    require(input.textHash == digest, "MiniLM input hash differs from exact UTF-8 query bytes")
    val request = ujson.Obj("text" -> text).render().getBytes(StandardCharsets.UTF_8)
    require(request.length <= binding.maxRequestBytes, "MiniLM request exceeds protocol byte bound")
    val output = executor.execute(request, digest)
    Vector(response(output.stdout, digest))
  }
}

object ProductionMiniLmProcessEmbeddingProvider {
  def create(binding: MiniLmWorkerBinding): ProductionMiniLmProcessEmbeddingProvider = {
    val executor = new DirectMiniLmProcessExecutor(binding)
    executor.validateRuntime()
    new ProductionMiniLmProcessEmbeddingProvider(binding, executor)
  }

  private[storage] def forTests(
      binding: MiniLmWorkerBinding,
      executor: MiniLmProcessExecutor
  ): ProductionMiniLmProcessEmbeddingProvider =
    new ProductionMiniLmProcessEmbeddingProvider(binding, executor)
}
