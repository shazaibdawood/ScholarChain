package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.Identifiers
import java.io.BufferedInputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path, StandardOpenOption}
import java.security.MessageDigest
import java.util.zip.GZIPInputStream
import scala.util.control.NonFatal
import upickle.default.write

/** Explicitly bounded, model-free Phase 5 bridge over the frozen Phase4Loader and Resolver. */
object BoundedLocalResolverCli {
  private val MaxBytesHard = 512L * 1024L * 1024L
  private val MaxRecordsHard = 1000000
  private val MaxFilesHard = 4096
  private val MaxOutputHard = 16L * 1024L * 1024L
  private val PolicyBytesHard = 64L * 1024L
  private val InputSuffixes = Set(".gz", ".jsonl", ".json", ".tsv")
  private val Options = Set(
    "--input", "--output", "--policy", "--run-id", "--max-uncompressed-bytes",
    "--max-records", "--max-files", "--max-output-bytes"
  )

  final case class Summary(runId: String, records: Long, bytes: Long, outputBytes: Long, sha256: String)

  def main(args: Array[String]): Unit = run(args) match {
    case Right(summary) =>
      System.out.println(
        s"PHASE5_RESOLUTION_COMPLETE runId=${summary.runId} records=${summary.records} " +
          s"inputBytes=${summary.bytes} outputBytes=${summary.outputBytes} sha256=${summary.sha256}"
      )
    case Left(error) =>
      System.err.println(s"PHASE5_RESOLUTION_REFUSED reason=$error")
      System.exit(2)
  }

  /**
    * Arguments are all required, including every finite bound. The graph is measured before the
    * frozen loader allocates typed records; the loader receives the exact same bounds afterward.
    */
  def run(args: Array[String]): Either[String, Summary] = {
    try {
      val values = parseArgs(args)
      val input = Path.of(values("--input")).toAbsolutePath.normalize()
      val output = Path.of(values("--output")).toAbsolutePath.normalize()
      val policyPath = Path.of(values("--policy")).toAbsolutePath.normalize()
      val runId = values("--run-id")
      val maxBytes = positiveLong(values("--max-uncompressed-bytes"), "max-uncompressed-bytes", MaxBytesHard)
      val maxRecords = positiveInt(values("--max-records"), "max-records", MaxRecordsHard)
      val maxFiles = positiveInt(values("--max-files"), "max-files", MaxFilesHard)
      val maxOutputBytes = positiveLong(values("--max-output-bytes"), "max-output-bytes", MaxOutputHard)

      require(Identifiers.validRun(runId), "invalid-run-id")
      require(Files.isDirectory(input, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(input), "input-must-be-a-real-directory")
      require(Files.isRegularFile(policyPath, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(policyPath), "policy-must-be-a-regular-file")
      require(Files.size(policyPath) <= PolicyBytesHard, "policy-byte-bound-exceeded")
      val parent = output.getParent
      require(parent != null && Files.isDirectory(parent, LinkOption.NOFOLLOW_LINKS), "output-parent-must-exist")
      require(!Files.exists(output, LinkOption.NOFOLLOW_LINKS), "refusing-to-overwrite-existing-output")

      val measured = measure(input, maxBytes, maxRecords, maxFiles)
      val loaded = Phase4Loader.loadArtifacts(Seq(input), maxBytes, maxRecords, maxFiles) match {
        case Left(error) => throw IllegalArgumentException(s"phase4-load-refused:$error")
        case Right(value) => value
      }
      require(loaded.bytesRead == measured.bytes && loaded.recordsRead == measured.records,
        "phase4-preflight-loader-measurement-mismatch")
      val context = Phase4Loader.typedContext(loaded) match {
        case Left(error) => throw IllegalArgumentException(s"phase4-typed-context-refused:$error")
        case Right(value) => value
      }
      val policy = ResolutionPolicy.load(policyPath)
      val batch = Resolver.resolve(
        loaded.candidates,
        ResolutionContext(policy = policy, runId = runId, sourceContext = Some(context))
      )
      val json = write(
        CliResolutionOutput(
          batch.accepted, batch.rejected, batch.unresolved, batch.conflicts, batch.humanQueue,
          batch.duplicateOccurrences, batch.retainedCandidates, policy.version, runId,
          batch.originalCandidates, batch.candidateAliases, batch.auditTrace
        )
      )
      val outputBytes = json.getBytes(StandardCharsets.UTF_8)
      require(outputBytes.length.toLong <= maxOutputBytes, "resolution-output-byte-bound-exceeded")
      val digest = sha256(outputBytes)
      // Prepare beside the destination, then move without REPLACE_EXISTING.
      val pending = Files.createTempFile(parent, ".phase5-resolution-", ".pending")
      try {
        Files.write(pending, outputBytes, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)
        Files.move(pending, output)
      } finally Files.deleteIfExists(pending)
      Right(Summary(runId, measured.records, measured.bytes, outputBytes.length.toLong, digest))
    } catch {
      case NonFatal(error) => Left(safeMessage(error))
    }
  }

  private final case class Measurement(records: Long, bytes: Long)

  private def parseArgs(args: Array[String]): Map[String, String] = {
    require(args.length == Options.size * 2, "all-eight-options-required")
    val pairs = args.grouped(2).map {
      case Array(key, value) if Options.contains(key) && value.nonEmpty => key -> value
      case _ => throw IllegalArgumentException("invalid-option-argument-pair")
    }.toVector
    require(pairs.map(_._1).distinct.size == Options.size, "duplicate-or-missing-option")
    pairs.toMap
  }

  private def positiveLong(raw: String, name: String, hard: Long): Long = {
    val value = raw.toLong
    require(value > 0 && value <= hard, s"unsafe-$name-bound")
    value
  }

  private def positiveInt(raw: String, name: String, hard: Int): Int = {
    val value = raw.toInt
    require(value > 0 && value <= hard, s"unsafe-$name-bound")
    value
  }

  private def measure(root: Path, maxBytes: Long, maxRecords: Int, maxFiles: Int): Measurement = {
    val stream = Files.walk(root)
    val discovered = scala.collection.mutable.ArrayBuffer.empty[Path]
    try {
      val iterator = stream.iterator()
      while (iterator.hasNext) {
        val path = iterator.next()
        if (Files.isSymbolicLink(path)) throw IllegalArgumentException("symbolic-link-input-refused")
        val supported = Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) &&
          InputSuffixes.exists(path.getFileName.toString.toLowerCase(java.util.Locale.ROOT).endsWith) &&
          !path.getFileName.toString.startsWith(".") && path.getFileName.toString != "_SUCCESS"
        if (supported) {
          discovered += path
          if (discovered.size > maxFiles)
            throw IllegalArgumentException(s"input-file-bound-exceeded:${discovered.size}:maxFiles=$maxFiles")
        }
      }
    } finally stream.close()
    val files = discovered.toVector.sortBy(_.toAbsolutePath.normalize().toString)
    require(files.nonEmpty, "no-phase4-input-files")

    var totalBytes = 0L
    var totalRecords = 0L
    files.foreach { file =>
      val base = new BufferedInputStream(Files.newInputStream(file))
      val in = try {
        if (file.getFileName.toString.toLowerCase(java.util.Locale.ROOT).endsWith(".gz"))
          new GZIPInputStream(base) else base
      } catch {
        case NonFatal(error) => base.close(); throw error
      }
      try {
        var fileBytes = 0L
        var fileRecords = 0L
        var last = -1
        var next = in.read()
        while (next >= 0) {
          fileBytes += 1
          totalBytes += 1
          if (next == '\n') fileRecords += 1
          if (totalBytes > maxBytes) throw IllegalArgumentException(s"input-byte-bound-exceeded:maxBytes=$maxBytes")
          if (totalRecords + fileRecords > maxRecords) throw IllegalArgumentException(s"input-record-bound-exceeded:maxRecords=$maxRecords")
          last = next
          next = in.read()
        }
        if (fileBytes > 0 && last != '\n') fileRecords += 1
        totalRecords += fileRecords
        if (totalRecords > maxRecords) throw IllegalArgumentException(s"input-record-bound-exceeded:maxRecords=$maxRecords")
      } finally in.close()
    }
    Measurement(totalRecords, totalBytes)
  }

  private def sha256(bytes: Array[Byte]): String = MessageDigest.getInstance("SHA-256")
    .digest(bytes).map(b => f"$b%02x").mkString

  private def safeMessage(error: Throwable): String =
    Option(error.getMessage).getOrElse(error.getClass.getSimpleName).replace('\n', ' ')
}
