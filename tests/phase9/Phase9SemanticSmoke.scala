package edu.uic.scholarchain.rag

import java.nio.file.{Files, Path, StandardOpenOption}
import java.time.Instant
import ujson.*

/** Reuses byte/hash-pinned Phase 8 local vectors; performs no new embedding inference. */
object Phase9SemanticSmoke {
  def main(args: Array[String]): Unit = {
    val result = Phase9IntegrationSuite.runReusedSemanticSmoke()
    val output = Path.of("target/phase9-semantic")
    Files.createDirectories(output)
    val timestamp = Instant.now().toString.replace(":", "-")
    val resultPath = output.resolve(s"smoke-$timestamp.json")
    Files.writeString(resultPath, ujson.write(result, indent = 2) + "\n", StandardOpenOption.CREATE_NEW)
    val completed = result("semanticQueries").arr.count(_("status").str == "RETRIEVAL_COMPLETE_INJECTED_LOCAL_INDEX")
    val incomplete = result("semanticQueries").arr.size != 3 || completed != 3
    val qualified = result("semanticQueries").arr.count(row =>
      row("status").str == "RETRIEVAL_COMPLETE_INJECTED_LOCAL_INDEX" && row("acceptedPredeclaredTop5ExpectedSetRetrieved").bool)
    val traceOnly = result("semanticQueries").arr.count(row =>
      row("status").str != "RETRIEVAL_COMPLETE_INJECTED_LOCAL_INDEX" && row("acceptedPredeclaredTop5ExpectedSetRetrieved").bool)
    val strict = result("semanticQueries").arr.count(row =>
      row("status").str == "RETRIEVAL_COMPLETE_INJECTED_LOCAL_INDEX" && row("strictTop5OrderedMatch").bool)
    println(s"Reused accepted local vectors for $completed of 3 queries; qualified expected-set retrieval $qualified/3; partial-trace ID matches $traceOnly; strict ordered top-5 $strict/3; no new inference; raw: $resultPath")
    require(!incomplete, s"semantic smoke execution was incomplete; raw results preserved at $resultPath")
  }
}
