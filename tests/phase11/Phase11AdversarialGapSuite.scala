package edu.uic.scholarchain.phase11

import edu.uic.scholarchain.entityresolution.Normalization
import edu.uic.scholarchain.entityresolution.FeatureEngineering
import edu.uic.scholarchain.entityresolution.Phase4SourceContext
import edu.uic.scholarchain.hadoop.*
import edu.uic.scholarchain.storage.*
import edu.uic.scholarchain.core.*
import munit.FunSuite
import ujson.*

import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

/** Focused independent regressions for gaps identified in the Phase 11 inventory. */
class Phase11AdversarialGapSuite extends FunSuite {
  test("work author order is order-sensitive corroboration and blocks a reversed-list merge") {
    val runId = "run-00000000-0000-4000-8000-000000000000"
    val provenance = Provenance(
      SourceType.Crossref,
      "phase11-author-order",
      "source-record",
      "v1",
      None,
      1,
      runId,
      "fixture",
      "phase11",
      Vector.empty,
      "2026-01-01T00:00:00Z"
    )
    val ada = AuthorMention(
      "mention:" + Identifiers.sha256(Seq("phase11-ada")),
      "Ada Lovelace",
      0,
      Map.empty,
      provenance
    )
    val grace = AuthorMention(
      "mention:" + Identifiers.sha256(Seq("phase11-grace")),
      "Grace Hopper",
      1,
      Map.empty,
      provenance
    )
    val leftId = Identifiers.work("dblp", "phase11-author-order-left")
    val rightId = Identifiers.work("crossref", "phase11-author-order-right")
    def work(id: String, source: SourceType, authors: Vector[AuthorMention]) = WorkRecord(
      id,
      source,
      id,
      "Order Sensitive Systems",
      "Order Sensitive Systems",
      Some(2024),
      None,
      None,
      None,
      authors,
      None,
      provenance
    )
    val left = work(leftId, SourceType.Dblp, Vector(ada, grace))
    val sameOrder = work(rightId, SourceType.Crossref, Vector(ada.copy(), grace.copy()))
    val reversed = work(
      rightId,
      SourceType.Crossref,
      Vector(ada.copy(sequence = 1), grace.copy(sequence = 0)).reverse
    )
    val candidate = MatchCandidate(
      Identifiers.candidateId(MatchEntityType.Work, leftId, rightId, "phase11", "author-order"),
      MatchEntityType.Work,
      leftId,
      rightId,
      Some(leftId),
      None,
      Some(rightId),
      None,
      Map.empty,
      "author-order",
      "phase11",
      provenance
    )

    val positive = FeatureEngineering.fromContext(
      candidate,
      Phase4SourceContext(Vector(left, sameOrder), Vector.empty, Vector.empty)
    )
    val reversedFeatures = FeatureEngineering.fromContext(
      candidate,
      Phase4SourceContext(Vector(left, reversed), Vector.empty, Vector.empty)
    )

    assertEquals(positive.values("authorOrderAgreement"), 1d, "same author order must agree")
    assertEquals(positive.path, "deterministic-bibliographic")
    assertEquals(
      reversedFeatures.values("authorOrderAgreement"),
      0d,
      "reversed author order must not agree"
    )
    assertNotEquals(reversedFeatures.path, "deterministic-bibliographic")
    assertEquals(
      left.authors.map(a => (a.displayName, a.sequence)),
      Vector(("Ada Lovelace", 0), ("Grace Hopper", 1))
    )
    assertEquals(
      reversed.authors.map(a => (a.displayName, a.sequence)),
      Vector(("Grace Hopper", 0), ("Ada Lovelace", 1))
    )
  }

  test("truncated DBLP work rejects as one record without accepting a partial publication") {
    val context = DblpSourceContext(
      "file:/synthetic-truncated.xml",
      "synthetic-truncated-v1",
      Identifiers.run(),
      "2026-01-01T00:00:00Z",
      "phase11-truncation"
    )
    val truncated = "<article key=\"synthetic:partial\"><author>Ada Lovelace</author><title>Partial"

    val result = DblpXmlNormalizer.parse(truncated, context)

    assert(result.isLeft, "an unterminated publication must not become a positive work")
    assertEquals(result.left.toOption.map(_.reason), Some("malformed-or-unsupported"))
  }

  test("Latin and Cyrillic homoglyph author names remain distinct after normalization") {
    val latin = "paypal"
    val cyrillic = "раypal" // first two letters are Cyrillic U+0440 and U+0430

    assertEquals(Normalization.text(latin), latin)
    assertEquals(Normalization.text(cyrillic), cyrillic)
    assertNotEquals(Normalization.text(latin), Normalization.text(cyrillic))
  }

  test("Neptune OpenCypher dispatch timeout propagates without retry or a fabricated response") {
    val endpoint =
      URI.create("https://neptune-fixture.cluster-abc.us-east-1.neptune.amazonaws.com:8182")
    val endpoints = Map(
      "s3" -> URI.create("https://s3.us-east-1.amazonaws.com"),
      "dynamodb" -> URI.create("https://dynamodb.us-east-1.amazonaws.com"),
      "s3vectors" -> URI.create("https://s3vectors.us-east-1.api.aws"),
      "neptune-db" -> endpoint
    )
    var sends = 0
    var observedTimeout = 0L
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val failure = new AtomicReference[Throwable]()
    val signer = new StorageHttpSigner {
      override def sign(request: StorageHttpRequest): StorageHttpRequest = request
    }
    val exchange = new StorageHttpExchange {
      override def send(
          request: StorageHttpRequest,
          timeoutMillis: Long,
          maxResponseBodyBytes: Long
      ): StorageHttpResponse = {
        sends += 1
        observedTimeout = timeoutMillis
        started.countDown()
        var released = false
        while (!released) {
          try released = release.await(20, java.util.concurrent.TimeUnit.MILLISECONDS)
          catch { case _: InterruptedException => () }
        }
        StorageHttpResponse(200, Map.empty, "{\"results\":[]}".getBytes(StandardCharsets.UTF_8))
      }
    }
    val guard = new StorageCallGuard(
      4,
      4096,
      System.currentTimeMillis() + 5000,
      250,
      () => System.currentTimeMillis()
    )
    val dispatcher = new BoundedHttpDispatcher(
      endpoints,
      Set(endpoint.getAuthority),
      Set("/phase11-fixture-bucket/graph/neptune-load/run_id=phase11/"),
      4096,
      250,
      guard,
      signer,
      exchange
    )
    var caller: Thread = null
    try {
      caller = new Thread(new Runnable {
        override def run(): Unit = {
          try
            dispatcher.dispatch(
              StorageHttpRequest(
                StorageHttpOperation.NeptuneOpenCypherRead,
                URI.create(s"${endpoint.toString}/opencypher"),
                endpoint.getAuthority,
                Map("Content-Type" -> "application/json"),
                Obj(
                  "query" -> NeptuneQueries.collaborators,
                  "parameters" -> CanonicalJson.render(
                    Obj(
                      "researcherId" -> "researcher:synthetic:a",
                      "windowLabel" -> "w",
                      "runId" -> "phase11-run",
                      "sourceHash" -> ("a" * 64)
                    )
                  )
                ).render().getBytes(StandardCharsets.UTF_8)
              )
            )
          catch { case error: Throwable => failure.set(error) }
          ()
        }
      })
      caller.start()
      assert(
        started.await(2, java.util.concurrent.TimeUnit.SECONDS),
        "Neptune exchange did not start"
      )
      caller.join(2000)
      assert(!caller.isAlive, "Neptune dispatch did not enforce the bounded timeout")
      val error = failure.get().asInstanceOf[StorageFailure]

      assertEquals(error.code, "ContractTimeout")
      assertEquals(error.outcomeUncertain, true)
      assertEquals(sends, 1, "a timed out Neptune read must not be retried")
      assertEquals(observedTimeout, 250L)
      assertEquals(guard.requestCount, 1)
    } finally {
      release.countDown()
      if (caller != null) {
        caller.interrupt()
        caller.join(2000)
      }
      dispatcher.close()
    }
  }
}
