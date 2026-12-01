package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import munit.FunSuite
import ujson.*

final class LocalCosineSemanticRetrieverSuite extends FunSuite {
  private val model = EmbeddingModelIdentity(
    "test-local", "test-model", "revision-1", "a" * 64, "test-license", 3
  )
  private val settings = EmbeddingSettingsIdentity(
    "l2", "test-pooling", 8, "test-chunker-v1", "test-template-v1", "b" * 64
  )
  private val version = model.version(settings)

  private def metadata(source: String, documentId: String): Obj = Obj(
    "modelVersion" -> version,
    "templateVersion" -> "test-template-v1",
    "chunkerVersion" -> "test-chunker-v1",
    "entityId" -> s"researcher:$documentId",
    "documentId" -> documentId,
    "runId" -> "run-00000000-0000-4000-8000-000000000001",
    "sourceSnapshot" -> "real-local-test-snapshot",
    "policyVersion" -> "name-keyed-v1",
    "identityResolutionHash" -> ("c" * 64),
    "sourceHash" -> ("d" * 64),
    "policyHash" -> ("e" * 64),
    "codeHash" -> ("f" * 64),
    "buildHash" -> ("0" * 64),
    "source" -> source,
    "documentType" -> "paper",
    "chunkOrdinal" -> 0
  )

  private def row(index: String, key: String, vector: Vector[Double], source: String,
      documentId: String, textPath: String): Value = Obj(
    "index" -> index,
    "key" -> key,
    "vector" -> Arr.from(vector),
    "metadata" -> metadata(source, documentId),
    "textPath" -> textPath
  )

  private def runId = "run-00000000-0000-4000-8000-000000000001"
  private def run = RunProvenance(runId, "local-snapshot", "name-keyed-v1", None, None, None,
    "d" * 64, "c" * 64, "e" * 64, "f" * 64, "0" * 64)

  test("local cosine index ranks real file-backed text and applies metadata filters") {
    val root = Files.createTempDirectory("local-semantic-index")
    val textA = "collaboration graph methods and networks".getBytes(StandardCharsets.UTF_8)
    val textB = "protein assay and quantitative expression".getBytes(StandardCharsets.UTF_8)
    Files.write(root.resolve("a.txt"), textA)
    Files.write(root.resolve("b.txt"), textB)
    val rows = Vector(
      row("paper-abstract-v1", "doi-a", Vector(1, 0, 0), "https://doi.org/10.1234/a", "doc-a", "a.txt"),
      row("paper-abstract-v1", "doi-b", Vector(0, 1, 0), "https://doi.org/10.1234/b", "doc-b", "b.txt")
    )
    val index = root.resolve("index.jsonl")
    Files.write(index, (rows.map(_.render()).mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8))
    val retriever = LocalCosineSemanticRetriever.load(index, root, model, settings, maxEntries = 2)
    val result = retriever.retrieve(SemanticQuery(
      "paper-abstract-v1", Vector(0.99f, 0.01f, 0.0f), 2,
      VectorFilter(source = Some("https://doi.org/10.1234/a")), model, settings
    ))
    assertEquals(result.map(_.key), Vector("doi-a"))
    assertEquals(retriever.readText(result.head).toArray.toVector, textA.toVector)
    assert(result.head.sourceText.uri.startsWith("file:"))
    assertEquals(result.head.sourceText.versionId, s"sha256:${result.head.sourceText.sha256}")
  }

  test("local text readback fails if source bytes change after the index was loaded") {
    val root = Files.createTempDirectory("local-semantic-integrity")
    Files.write(root.resolve("a.txt"), "actual source text".getBytes(StandardCharsets.UTF_8))
    val index = root.resolve("index.jsonl")
    Files.write(index, (row("paper-abstract-v1", "doi-a", Vector(1, 0, 0),
      "https://doi.org/10.1234/a", "doc-a", "a.txt").render() + "\n")
      .getBytes(StandardCharsets.UTF_8))
    val retriever = LocalCosineSemanticRetriever.load(index, root, model, settings)
    val hit = retriever.retrieve(SemanticQuery("paper-abstract-v1", Vector(1, 0, 0), 1,
      VectorFilter(), model, settings)).head
    Files.write(root.resolve("a.txt"), "changed source text".getBytes(StandardCharsets.UTF_8))
    intercept[IllegalArgumentException](retriever.readText(hit))
  }

  test("source references preserve S3 validation and require content-versioned local files") {
    val hash = "a" * 64
    assert(SourceReference("s3://source.example/text.txt", "version-1", hash, 1).uri.startsWith("s3://"))
    val local = Files.createTempFile("source-ref", ".txt").toUri.toString
    assert(SourceReference(local, s"sha256:$hash", hash, 1).uri.startsWith("file:"))
    intercept[IllegalArgumentException](SourceReference(local, "not-content-bound", hash, 1))
  }

  test("adapter refuses vectors or source paths outside the declared bounded contract") {
    val root = Files.createTempDirectory("local-semantic-bounds")
    Files.write(root.resolve("a.txt"), "x".getBytes(StandardCharsets.UTF_8))
    val index = root.resolve("index.jsonl")
    Files.write(index, (row("paper-abstract-v1", "doi-a", Vector(2, 0, 0),
      "https://doi.org/10.1234/a", "doc-a", "a.txt").render() + "\n")
      .getBytes(StandardCharsets.UTF_8))
    intercept[IllegalArgumentException](LocalCosineSemanticRetriever.load(index, root, model, settings))
    Files.write(index, (row("paper-abstract-v1", "doi-a", Vector(1, 0, 0),
      "https://doi.org/10.1234/a", "doc-a", "../outside.txt").render() + "\n")
      .getBytes(StandardCharsets.UTF_8))
    intercept[IllegalArgumentException](LocalCosineSemanticRetriever.load(index, root, model, settings))
  }
}
