package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.time.Instant
import ujson.*

final case class QueryEmbedding(
    vector: Vector[Float],
    model: EmbeddingModelIdentity,
    settings: EmbeddingSettingsIdentity,
    usage: Option[RuntimeTokenUsage]
) {
  require(vector.nonEmpty && vector.forall(_.isFinite))
}

/** Runtime seam is injected and version pinned. It has no database, tools, or control-plane access.
  */
trait QueryEmbeddingProvider {
  def embed(
      query: String,
      model: EmbeddingModelIdentity,
      settings: EmbeddingSettingsIdentity,
      deadline: Instant
  ): QueryEmbedding
}

/** Adapts a storage-owned embedding provider to one query embedding. Provider and query identity
  * must match exactly; this adapter does not select a model or change the configured profile. The
  * owning runtime configuration and storage provider enforce the approved model/settings binding.
  */
final class StorageQueryEmbeddingProvider(
    provider: EmbeddingProvider,
    expectedModel: EmbeddingModelIdentity,
    expectedSettings: EmbeddingSettingsIdentity,
    maxInputBytes: Int = 4096,
    clock: java.time.Clock = java.time.Clock.systemUTC(),
    normalizedTolerance: Double = 1e-3
) extends QueryEmbeddingProvider {
  require(maxInputBytes > 0 && maxInputBytes <= 4096)
  require(normalizedTolerance > 0.0 && normalizedTolerance <= 0.01)

  override def embed(
      query: String,
      model: EmbeddingModelIdentity,
      settings: EmbeddingSettingsIdentity,
      deadline: Instant
  ): QueryEmbedding = {
    require(
      model == expectedModel && settings == expectedSettings,
      "query embedding identity mismatch"
    )
    require(
      provider.model == expectedModel && provider.settings == expectedSettings,
      "storage embedding provider identity mismatch"
    )
    require(query != null && query.nonEmpty, "query text is empty")
    val encoder = StandardCharsets.UTF_8
      .newEncoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    val encoded = encoder.encode(java.nio.CharBuffer.wrap(query))
    val bytes = new Array[Byte](encoded.remaining())
    encoded.get(bytes)
    require(bytes.length <= maxInputBytes, "query embedding input exceeds byte bound")
    if (!deadline.isAfter(clock.instant())) throw BoundedProviderCallFailure("deadline-exhausted")
    val hash = Hashing.sha256(bytes)
    val rows = BoundedProviderExecutor.invoke(deadline, clock) {
      provider.embed(Vector(EmbeddingInput(bytes.toVector, hash)))
    }
    if (!deadline.isAfter(clock.instant())) throw BoundedProviderCallFailure("deadline-exhausted")
    require(rows.size == 1, "query embedding provider must return exactly one vector")
    val row = rows.head
    require(row.textHash == hash, "query embedding text hash mismatch")
    require(row.values.size == expectedModel.dimension, "query embedding dimension mismatch")
    require(row.values.forall(_.isFinite), "query embedding contains non-finite value")
    val norm = math.sqrt(row.values.iterator.map(v => v.toDouble * v.toDouble).sum)
    require(
      norm.isFinite && math.abs(norm - 1.0) <= normalizedTolerance,
      "query embedding is not l2 normalized"
    )
    QueryEmbedding(row.values, expectedModel, expectedSettings, None)
  }
}

final case class SemanticRoute(index: String, documentTypes: Vector[String]) {
  require(
    index.nonEmpty && documentTypes.nonEmpty && documentTypes.distinct.size == documentTypes.size
  )
}

final case class SemanticRetrievalResult(
    evidence: Vector[EvidenceItem],
    tokenUsage: Option[RuntimeTokenUsage],
    modelVersion: String,
    routeCount: Int,
    totalTextBytes: Long
)

trait SemanticContextStage {
  def retrieve(
      question: String,
      plan: QueryPlan,
      researcherId: Option[String],
      deadline: Instant
  ): Either[String, SemanticRetrievalResult]
}

object FiveSemanticRoutes {
  val all: Vector[SemanticRoute] = Vector(
    SemanticRoute("researcher-profile-v1", Vector("researcher")),
    SemanticRoute("collaboration-community-v1", Vector("community")),
    SemanticRoute("paper-abstract-v1", Vector("paper")),
    SemanticRoute("collaboration-path-v1", Vector("path")),
    SemanticRoute("topic-institution-summary-v1", Vector("topic", "institution"))
  )
}

/** User/model content selects no index or filter. The application maps each fixed route itself. */
final class SemanticContextAgent(
    embeddingProvider: QueryEmbeddingProvider,
    retriever: SemanticRetriever,
    expectedModel: EmbeddingModelIdentity,
    expectedSettings: EmbeddingSettingsIdentity,
    maxResultsPerRoute: Int,
    maxTotalTextBytes: Long,
    routes: Vector[SemanticRoute] = FiveSemanticRoutes.all
) extends SemanticContextStage {
  require(maxResultsPerRoute > 0 && maxResultsPerRoute <= 20 && maxTotalTextBytes > 0)
  require(routes.map(_.index).distinct.size == routes.size)
  require(
    routes.toSet == FiveSemanticRoutes.all.toSet,
    "all five accepted Phase 8 routes must be configured exactly"
  )

  private final case class BoundedSemanticFailure(code: String) extends RuntimeException(code)

  def retrieve(
      question: String,
      plan: QueryPlan,
      researcherId: Option[String],
      deadline: Instant
  ): Either[String, SemanticRetrievalResult] = try {
    require(Instant.now().isBefore(deadline), "semantic deadline expired before embedding")
    val queryEmbedding = BoundedProviderExecutor.invoke(deadline, java.time.Clock.systemUTC()) {
      embeddingProvider.embed(question, expectedModel, expectedSettings, deadline)
    }
    require(Instant.now().isBefore(deadline), "semantic embedding deadline exceeded")
    require(
      queryEmbedding.model == expectedModel && queryEmbedding.settings == expectedSettings,
      "query embedding identity mismatch"
    )
    require(
      queryEmbedding.vector.size == expectedModel.dimension,
      "query embedding dimension mismatch"
    )
    val windowFilter =
      plan.window.map(window => (Some(window.start), Some(window.end))).getOrElse((None, None))
    val topicId = plan.topics match {
      case Vector()                                   => None
      case Vector(id) if Identifiers.validTopicId(id) => Some(id)
      case _                                          =>
        throw new IllegalArgumentException("semantic topic filter requires one canonical topic ID")
    }
    val institutionId = plan.institutions match {
      case Vector()                                         => None
      case Vector(id) if Identifiers.validInstitutionId(id) => Some(id)
      case _                                                =>
        throw new IllegalArgumentException(
          "semantic institution filter requires one canonical institution ID"
        )
    }
    require(plan.venues.isEmpty, "semantic retrieval cannot apply venue filter")
    val queryRoutes = routes.flatMap(route => route.documentTypes.map(route -> _))
    require(
      plan.vectorLimit >= queryRoutes.size,
      "vector limit too small to query every semantic route"
    )
    var remaining = plan.vectorLimit
    val routesQueried = scala.collection.mutable.Set.empty[String]
    val hits = queryRoutes.zipWithIndex.flatMap { case ((route, documentType), index) =>
      require(Instant.now().isBefore(deadline), "semantic route deadline exceeded")
      val remainingQueries = queryRoutes.size - index
      val k = math.min(maxResultsPerRoute, math.max(1, remaining / remainingQueries))
      remaining -= k
      val filter = VectorFilter(
        researcherId = researcherId,
        windowStartYear = windowFilter._1,
        windowEndYear = windowFilter._2,
        topicId = topicId,
        institutionId = institutionId,
        documentType = Some(documentType)
      )
      if (k <= 0) Vector.empty
      else {
        routesQueried += route.index
        RuntimeDependencyWait.within(deadline) {
          retriever.retrieve(
            SemanticQuery(
              route.index,
              queryEmbedding.vector,
              k,
              filter,
              expectedModel,
              expectedSettings
            )
          )
        } match {
          case Right(values) => values
          case Left(failure) => throw BoundedSemanticFailure(safeCode(failure.code))
        }
      }
    }
    val maxHits = plan.vectorLimit
    require(hits.size <= maxHits, "semantic hit count exceeds route bound")
    val compact = RuntimeDependencyWait.within(deadline) {
      SemanticPreparation.compactContext(
        hits,
        retriever,
        SemanticContextBounds(maxHits, maxTotalTextBytes)
      )
    } match {
      case Right(value)  => value
      case Left(failure) => throw BoundedSemanticFailure(safeCode(failure.code))
    }
    val evidence = compact.items.map { context =>
      val text = decodeUtf8(context.textUtf8.toArray)
      val sourceProof = Obj(
        "sourceDataset" -> Str(context.sourceDataset),
        "sourceSnapshot" -> Str(context.sourceSnapshot),
        "sourceUri" -> Str(context.sourceText.uri),
        "sourceVersionId" -> Str(context.sourceText.versionId),
        "sourceSha256" -> Str(context.sourceText.sha256),
        "sourceBytes" -> JsonNumbers.exactLong(context.sourceText.bytes),
        "modelVersion" -> Str(context.modelVersion),
        "templateVersion" -> Str(context.templateVersion),
        "chunkerVersion" -> Str(context.chunkerVersion),
        "chunkOrdinal" -> Num(context.chunkOrdinal),
        "vectorKey" -> Str(context.vectorKey),
        "distance" -> Num(context.distance),
        "windowLabel" -> context.windowLabel.map(Str(_)).getOrElse(Null),
        "runId" -> Str(context.runId),
        "textIsUntrusted" -> Bool(true)
      )
      val semanticProvenance = Provenance(
        SourceType.ScholarChain,
        context.sourceDataset,
        context.vectorKey,
        context.sourceSnapshot,
        Some(context.sourceText.uri),
        Schema.Current,
        context.runId,
        "phase8-exact-semantic-text-readback",
        context.run.policyVersion,
        Vector(context.sourceText.sha256, context.run.sourceHash, context.run.policyHash),
        Instant.now().toString
      )
      EvidenceItem(
        evidenceId("semantic", context.sourceText.sha256 + ":" + context.vectorKey),
        EvidenceType.TextChunk,
        None,
        Some(
          s"${context.sourceText.uri}?versionId=${context.sourceText.versionId}&sha256=${context.sourceText.sha256}"
        ),
        Some("chunk:" + Hashing.sha256(context.vectorKey)),
        None,
        math.max(0.0, context.distance),
        Some("UNTRUSTED DESCRIPTIVE TEXT: " + text + "\nSOURCE PROOF: " + sourceProof.render()),
        semanticProvenance
      )
    }
    val totalBytes = compact.items.map(_.textUtf8.size.toLong).sum
    Right(
      SemanticRetrievalResult(
        evidence,
        queryEmbedding.usage,
        expectedModel.version(expectedSettings),
        routesQueried.size,
        totalBytes
      )
    )
  } catch {
    case BoundedSemanticFailure(code) => Left(code)
    case _: IllegalArgumentException  => Left("semantic-contract-invalid")
    case e: StorageFailure            => Left(safeCode(e.code))
    case _: InterruptedException      =>
      Thread.currentThread().interrupt()
      Left("semantic-retrieval-failed")
    case _: Exception => Left("semantic-retrieval-failed")
  }

  private def decodeUtf8(bytes: Array[Byte]): String =
    StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
      .decode(ByteBuffer.wrap(bytes))
      .toString

  private def evidenceId(kind: String, key: String): String =
    "evidence:" + Hashing.sha256(kind + ":" + key)
  private def safeCode(value: String): String =
    if (value != null && value.matches("[A-Za-z0-9._-]{1,128}")) value else "storage-failure"
}
