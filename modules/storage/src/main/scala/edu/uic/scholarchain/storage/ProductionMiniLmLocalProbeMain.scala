package edu.uic.scholarchain.storage

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.Path
import scala.util.control.NonFatal
import ujson.*

/** Read-only diagnostic entry point for exercising the production MiniLM process boundary in its
  * bounded Linux role image. Arguments are explicit pinned executable and asset paths; the query is
  * fixed in code and is never printed. This probe makes no cloud or credential calls.
  */
object ProductionMiniLmLocalProbeMain {
  private val probeText = "What is the publication date?"

  private def sha256(bytes: Array[Byte]): String = Hashing.sha256(bytes)

  def main(args: Array[String]): Unit = {
    try {
      require(args.length == 6, "invalid probe arguments")
      val binding = MiniLmWorkerBinding(
        Path.of(args(0)),
        args(1),
        Path.of(args(2)),
        Path.of(args(3)),
        Path.of(args(4)),
        Path.of(args(5))
      )
      val provider = ProductionMiniLmProcessEmbeddingProvider.create(binding)
      val bytes = probeText.getBytes(StandardCharsets.UTF_8)
      val textHash = sha256(bytes)
      val vector = provider.embed(Vector(EmbeddingInput(bytes.toVector, textHash))).head
      val vectorBytes = ByteBuffer.allocate(vector.values.size * java.lang.Float.BYTES)
      vector.values.foreach(value => { vectorBytes.putFloat(value); () })
      val norm = math.sqrt(vector.values.iterator.map(value => value.toDouble * value.toDouble).sum)
      val report = Obj(
        "status" -> "OK",
        "modelVersion" -> provider.model.version(provider.settings),
        "modelId" -> provider.model.modelId,
        "settingsHash" -> provider.settings.settingsHash,
        "textSha256" -> textHash,
        "vectorSha256" -> sha256(vectorBytes.array()),
        "vectorEncoding" -> "float32-big-endian",
        "dimension" -> vector.values.size,
        "l2Norm" -> norm
      )
      println(report.render())
    } catch {
      case NonFatal(_) =>
        System.err.println("MiniLM local probe failed; details omitted")
        System.exit(2)
    }
  }
}
