package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.Instant
import munit.FunSuite
import ujson.*

final class LocalCohortReadAdapterSuite extends FunSuite {
  private val runId = "run-00000000-0000-4000-8000-000000000001"
  private val run = RunProvenance(
    runId, "bounded-dblp-test-snapshot", "exact-name-heuristic-v1", None, None, None,
    "a" * 64, "b" * 64, "c" * 64, "d" * 64, "e" * 64
  )

  test("DBLP local cohort derives exact-name coauthor paths and never invents a DOI") {
    val root = Files.createTempDirectory("local-cohort-read")
    val path = root.resolve("papers.json")
    val records = Vector(
      Obj("doi" -> Null, "sourceRecordId" -> "data/10/work-a", "title" -> "Graph collaboration",
        "year" -> "2024", "authors" -> Arr("Andrew Reynolds 0001", "Abdalrhman Mohamed"),
        "sourceUrl" -> "https://dblp.org/rec/data/10/work-a",
        "provenance" -> Obj("sourceHash" -> ("1" * 64))),
      Obj("doi" -> Null, "sourceRecordId" -> "data/10/work-b", "title" -> "Verified graph retrieval",
        "year" -> "2025", "authors" -> Arr("Abdalrhman Mohamed", "Corina S. Pasareanu"),
        "sourceUrl" -> "https://dblp.org/rec/data/10/work-b",
        "provenance" -> Obj("sourceHash" -> ("2" * 64)))
    )
    val json = Obj(
      "schema" -> "bounded-real-dblp-collaboration-papers-v1",
      "dataset" -> "DBLP 2026-11-01 prepared title and author metadata",
      "identityPolicy" -> "exact-source-display-name-heuristic; not globally resolved researcher identities",
      "boundedWorkCount" -> records.size,
      "records" -> Arr.from(records)
    )
    Files.write(path, json.render().getBytes(StandardCharsets.UTF_8))
    val adapter = new LocalCohortReadAdapter(path, run)
    val window = YearWindow(2024, 2025)
    val a = Identifiers.researcher("scholarchain", None, "local-name-v1", "andrew reynolds 0001")
    val c = Identifiers.researcher("scholarchain", None, "local-name-v1", "corina s. pasareanu")
    val result = adapter.shortestPath(a, c, window, runId, 4, 20, Instant.now().plusSeconds(2))
    val pathResult = result match {
      case BoundedRead.Found(value, _, true) => value
      case other => fail(s"expected bounded local path result, got $other")
    }
    assertEquals(pathResult.researcherIds, Vector(a,
      Identifiers.researcher("scholarchain", None, "local-name-v1", "abdalrhman mohamed"), c))
    assertEquals(pathResult.hops.map(_.supportingWorkIds.size), Vector(1, 1))
    assert(pathResult.hops.flatMap(_.supportingWorkIds).forall(_.startsWith("work:scholarchain:")))
    assertEquals(pathResult.status, PathSearchStatus.SourceIncomplete)

    val publicationCount = adapter.read(a, CollaborationMetric.PublicationCount, window, runId)
    assert(publicationCount match {
      case BoundedRead.Found(metric, _, false) => metric.exactValue == Num(1)
      case _ => false
    })
    val component = adapter.read(a, window, runId, 10)
    assert(component match {
      case BoundedRead.Found(value, _, true) =>
        value.componentSize.contains(3L) && value.communityId.isEmpty && value.communitySize.isEmpty
      case _ => false
    })
  }
}
