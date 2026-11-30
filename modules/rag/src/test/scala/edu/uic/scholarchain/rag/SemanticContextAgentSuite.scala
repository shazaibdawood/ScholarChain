package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.time.Instant
import munit.FunSuite

final class SemanticContextAgentSuite extends FunSuite {
  private val model = EmbeddingModelIdentity(
    "onnxruntime-cpu",
    "sentence-transformers/all-MiniLM-L6-v2",
    "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "Apache-2.0",
    384
  )
  private val settings = EmbeddingSettingsIdentity(
    "l2",
    "attention-mask-mean",
    256,
    "unicode-utf8-codepoint-v1",
    "phase8-template-v1",
    "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
  )
  private val provenance = Provenance(
    SourceType.ScholarChain,
    "runtime-test",
    "semantic-retrieval",
    "fixture-v1",
    None,
    Schema.Current,
    "run-6d6f6a2a-9d9c-4e55-9b73-d47ad3dcd402",
    "semantic-retrieval",
    "policy-v1",
    Vector.empty,
    "2026-11-20T12:00:00Z"
  )
  private val plan = QueryPlan(
    Vector(QueryOperation.SemanticContext),
    Vector.empty,
    None,
    Vector.empty,
    Vector.empty,
    None,
    Vector.empty,
    graphLimit = 10,
    vectorLimit = 6,
    maxPathDepth = 1,
    provenance = provenance
  )

  test("restores caller interruption when embedding dependency throws InterruptedException") {
    val embedding = new QueryEmbeddingProvider {
      def embed(
          query: String,
          requestedModel: EmbeddingModelIdentity,
          requestedSettings: EmbeddingSettingsIdentity,
          deadline: Instant
      ): QueryEmbedding = throw new InterruptedException("embedding interrupted")
    }
    val retriever = new SemanticRetriever {
      def retrieve(query: SemanticQuery): Vector[SemanticHit] =
        throw new AssertionError("retriever must not run after embedding interruption")
      def readText(hit: SemanticHit): Vector[Byte] =
        throw new AssertionError("text read must not run after embedding interruption")
    }
    val agent = new SemanticContextAgent(
      embedding,
      retriever,
      model,
      settings,
      maxResultsPerRoute = 2,
      maxTotalTextBytes = 1024
    )
    try {
      assert(!Thread.currentThread().isInterrupted)
      val result = agent.retrieve("query", plan, None, Instant.now().plusSeconds(5))
      assertEquals(result, Left("semantic-retrieval-failed"))
      assert(Thread.currentThread().isInterrupted)
    } finally {
      Thread.interrupted()
    }
  }

  test("caller cancellation during bounded embedding retains interrupt status") {
    val started = new java.util.concurrent.CountDownLatch(1)
    val embedding = new QueryEmbeddingProvider {
      def embed(
          query: String,
          requestedModel: EmbeddingModelIdentity,
          requestedSettings: EmbeddingSettingsIdentity,
          deadline: Instant
      ): QueryEmbedding = {
        started.countDown()
        new java.util.concurrent.CountDownLatch(1).await()
        throw new AssertionError("embedding wait should be interrupted")
      }
    }
    val retriever = new SemanticRetriever {
      def retrieve(query: SemanticQuery): Vector[SemanticHit] =
        throw new AssertionError("retriever must not run after embedding cancellation")
      def readText(hit: SemanticHit): Vector[Byte] =
        throw new AssertionError("text read must not run after embedding cancellation")
    }
    val agent = new SemanticContextAgent(
      embedding,
      retriever,
      model,
      settings,
      maxResultsPerRoute = 2,
      maxTotalTextBytes = 1024
    )
    val result =
      new java.util.concurrent.atomic.AtomicReference[Either[String, SemanticRetrievalResult]]()
    val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
    val caller = new Thread(() => {
      result.set(agent.retrieve("query", plan, None, Instant.now().plusSeconds(5)))
      interrupted.set(Thread.currentThread().isInterrupted)
    })
    caller.start()
    try {
      assert(started.await(2, java.util.concurrent.TimeUnit.SECONDS))
      caller.interrupt()
      caller.join(2000)
      assert(!caller.isAlive)
      assertEquals(result.get(), Left("semantic-retrieval-failed"))
      assert(interrupted.get())
    } finally {
      caller.interrupt()
      caller.join(2000)
    }
  }
}
