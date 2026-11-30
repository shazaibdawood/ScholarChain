package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.time.Instant
import munit.FunSuite
import ujson.*

final class NeptuneBoundedGraphSuite extends FunSuite {
  private val runId = "run-00000000-0000-4000-8000-000000000000"
  private val hash = "a" * 64
  private val window = YearWindow(2000, 2020)
  private val run = RunProvenance(
    runId,
    "snapshot-fixture",
    "policy-v1",
    Some("inclusive2000-2020"),
    Some(2000),
    Some(2020),
    hash,
    hash,
    hash,
    hash,
    hash
  )
  private def researcher(c: Char): String = "researcher:scholarchain:phase6:" + c.toString * 64
  private val a = researcher('a'); private val b = researcher('b'); private val c = researcher('c');
  private val d = researcher('d'); private val z = researcher('e')
  private val deadline = Instant.now().plusSeconds(120)

  private final class GraphTransport(
      edges: Map[String, Vector[(String, String)]],
      sleepMillis: Long = 0L,
      reverseRows: Boolean = false
  ) extends NeptuneQueryTransport {
    private val graph = edges.toVector
      .flatMap { case (from, links) =>
        links.flatMap { case (to, workId) => Vector(from -> (to, workId), to -> (from, workId)) }
      }
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.distinct)
      .toMap
    var seenQuery = ""
    var seenParams: Value = Null
    def executeReadOnlyOpenCypher(query: String, parameters: Value): Value = {
      seenQuery = query
      seenParams = parameters
      assertEquals(query, NeptuneQueries.adjacency)
      if sleepMillis > 0 then Thread.sleep(sleepMillis)
      val node = parameters("researcherId").str
      val after = parameters("afterId").str
      val sorted = graph.getOrElse(node, Vector.empty).filter(_._1 > after).sortBy(_._1)
      val page = if reverseRows then sorted.reverse else sorted
      val rows = page.map { case (neighbor, work) =>
        Obj(
          "researcherId" -> neighbor,
          "jointPublicationCount" -> 1,
          "firstYear" -> 2010,
          "lastYear" -> 2010,
          "publications" -> Arr(Obj("workId" -> work, "year" -> 2010))
        )
      }
      Obj("results" -> Arr.from(rows.take(101)))
    }
  }

  private def reader(
      t: NeptuneQueryTransport,
      complete: Boolean = true,
      maxRequests: Int = 100,
      maxExpanded: Int = 100
  ) =
    new NeptuneBoundedGraphReader(
      new NeptuneReadStore(t, "local-read-test"),
      run,
      complete,
      maxRequests,
      1L * 1024 * 1024,
      1000L,
      100,
      100
    )

  private def work(c: Char): String = "work:scholarchain:phase6:" + c.toString * 64

  test("Neptune adjacency is a static allowlisted parameterized template") {
    val transport = new GraphTransport(Map.empty)
    val reader = new NeptuneReadStore(transport, "role")
    val injected = "'); MATCH (n) DETACH DELETE n //"
    val params = Obj(
      "researcherId" -> a,
      "afterId" -> injected,
      "windowLabel" -> run.windowLabel.get,
      "runId" -> run.runId,
      "sourceHash" -> run.sourceHash,
      "windowStart" -> 2000,
      "windowEnd" -> 2020
    )
    reader.query(NeptuneQueries.adjacency, params)
    assertEquals(transport.seenQuery, NeptuneQueries.adjacency)
    assertEquals(transport.seenParams("afterId").str, injected)
    assert(!NeptuneQueries.adjacency.contains(injected))
    assert(NeptuneQueries.allowlist.contains(NeptuneQueries.adjacency))
    assertEquals(NeptuneQueries.parameterNames(NeptuneQueries.adjacency), params.obj.keySet.toSet)
    intercept[IllegalArgumentException] { reader.query(injected, Obj()) }
  }

  test("BFS returns deterministic shortest route through a diamond") {
    val transport = new GraphTransport(
      Map(
        a -> Vector(b -> work('1'), c -> work('2')),
        b -> Vector(d -> work('3')),
        c -> Vector(d -> work('4'))
      )
    )
    val result = reader(transport).shortestPath(a, d, window, runId, 4, 20, deadline)
    val path = result.asInstanceOf[BoundedRead.Found[PathSearch]].value
    assertEquals(path.status, PathSearchStatus.GloballyShortest)
    assertEquals(path.researcherIds, Vector(a, b, d))
    assertEquals(path.hops.map(_.supportingWorkIds), Vector(Vector(work('1')), Vector(work('3'))))
    assertEquals(path.hops.map(_.years), Vector(Vector(2010), Vector(2010)))
  }

  test("one-hop route is provably shortest without whole-source completeness") {
    val transport = new GraphTransport(Map(a -> Vector(d -> work('1'))))
    val result =
      reader(transport, complete = false).shortestPath(a, d, window, runId, 4, 20, deadline)
    assertEquals(
      result.asInstanceOf[BoundedRead.Found[PathSearch]].value.status,
      PathSearchStatus.GloballyShortest
    )
  }

  test("no path is reported only after complete bounded exhaustion") {
    assert(Identifiers.validResearcherId(z))
    val transport = new GraphTransport(Map(a -> Vector(b -> work('1')), b -> Vector.empty))
    val exhaustive = reader(transport).shortestPath(a, z, window, runId, 4, 20, deadline)
    assertEquals(
      exhaustive.asInstanceOf[BoundedRead.Found[PathSearch]].value.status,
      PathSearchStatus.NoPath
    )
    val incomplete =
      reader(transport, complete = false).shortestPath(a, z, window, runId, 4, 20, deadline)
    assertEquals(
      incomplete.asInstanceOf[BoundedRead.Found[PathSearch]].value.status,
      PathSearchStatus.SourceIncomplete
    )
  }

  test("depth, graph expansion, request, and wall-clock limits stay explicit") {
    val chain =
      Map(a -> Vector(b -> work('1')), b -> Vector(c -> work('2')), c -> Vector(d -> work('3')))
    val shallow =
      reader(new GraphTransport(chain)).shortestPath(a, d, window, runId, 2, 20, deadline)
    assertEquals(
      shallow.asInstanceOf[BoundedRead.Truncated[PathSearch]].value.status,
      PathSearchStatus.DepthExhausted
    )
    val expansions =
      reader(new GraphTransport(chain)).shortestPath(a, d, window, runId, 4, 1, deadline)
    assertEquals(
      expansions.asInstanceOf[BoundedRead.Truncated[PathSearch]].value.status,
      PathSearchStatus.ExpansionLimit
    )
    val requests = reader(new GraphTransport(chain), maxRequests = 1).shortestPath(
      a,
      d,
      window,
      runId,
      4,
      20,
      deadline
    )
    assertEquals(
      requests.asInstanceOf[BoundedRead.Truncated[PathSearch]].value.status,
      PathSearchStatus.RequestLimit
    )
    val timeout = reader(new GraphTransport(chain, 100L)).shortestPath(
      a,
      d,
      window,
      runId,
      4,
      20,
      Instant.now().plusMillis(15)
    )
    assertEquals(
      timeout.asInstanceOf[BoundedRead.Truncated[PathSearch]].value.status,
      PathSearchStatus.Deadline
    )
  }

  test("keyset paging enforces result limits and rejects unordered pages") {
    val many = (1 to 101).map { n =>
      val id = "researcher:scholarchain:phase6:" + f"$n%064x"
      id -> work('1')
    }.toVector
    val limited =
      reader(new GraphTransport(Map(a -> many))).neighbors(a, window, runId, 100, deadline)
    assertEquals(
      limited.asInstanceOf[BoundedRead.Truncated[Vector[PathHop]]].reason,
      ReadLimitReason.ResultLimit
    )
    val malformed = reader(
      new GraphTransport(Map(a -> Vector(b -> work('1'), c -> work('2'))), reverseRows = true)
    )
      .shortestPath(a, d, window, runId, 3, 20, deadline)
    assert(malformed.isInstanceOf[BoundedRead.Failed])
  }
}
