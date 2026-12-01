package edu.uic.scholarchain.storage

import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.nio.file.{Files, LinkOption, Path}
import ujson.*

/** A bounded, local-only semantic index over real text files and real model vectors.
  * The input is JSONL with one record per chunk: index, key, vector, metadata and root-relative
  * textPath. `metadata` carries the same provenance fields as VectorsJson, except the four text
  * pointer fields which are derived from the exact local file read here.
  */
final class LocalCosineSemanticRetriever private (
    entries: Vector[LocalCosineSemanticRetriever.Entry],
    model: EmbeddingModelIdentity,
    settings: EmbeddingSettingsIdentity,
    textRoot: Path,
    maxTotalTextBytes: Long
) extends SemanticRetriever {
  import LocalCosineSemanticRetriever.*

  private val expectedVersion = model.version(settings)
  private val entriesByUri = entries.map(e => e.reference.uri -> e).toMap

  def retrieve(query: SemanticQuery): Vector[SemanticHit] = {
    require(query.index.nonEmpty && query.k >= 1 && query.k <= 100)
    require(
      query.expectedModel == model && query.expectedSettings == settings,
      "local vector index model/settings identity mismatch"
    )
    require(query.vector.size == model.dimension && query.vector.forall(_.isFinite))
    val queryNorm = norm(query.vector)
    require(queryNorm.isFinite && queryNorm > 0.0, "query vector has invalid norm")

    entries.iterator
      .filter(_.index == query.index)
      .filter(entry => matches(entry.metadata, query.filter))
      .map { entry =>
        val dot = entry.vector.iterator.zip(query.vector.iterator).map { case (a, b) =>
          a.toDouble * b.toDouble
        }.sum
        val distance = 1.0 - dot / (entry.norm * queryNorm)
        require(distance.isFinite, "cosine distance is not finite")
        SemanticHit(entry.key, math.max(0.0, distance), entry.metadata, entry.reference)
      }
      .toVector
      .sortBy(hit => (hit.distance, hit.key))
      .take(query.k)
  }

  def readText(hit: SemanticHit): Vector[Byte] = {
    val entry = entriesByUri.getOrElse(
      hit.sourceText.uri,
      throw StorageFailure("UnknownLocalText", "local text pointer is not in this index", false)
    )
    require(entry.reference == hit.sourceText, "local text pointer differs from indexed reference")
    val path = Path.of(java.net.URI.create(hit.sourceText.uri))
    val real = path.toRealPath()
    require(real.startsWith(textRoot) && !Files.isSymbolicLink(path) &&
      Files.size(real) == hit.sourceText.bytes && Files.size(real) <= maxTotalTextBytes)
    val bytes = Files.readAllBytes(real)
    require(
      bytes.length.toLong == hit.sourceText.bytes && Hashing.sha256(bytes) == hit.sourceText.sha256,
      "local source text changed after vector indexing"
    )
    bytes.toVector
  }

  private def matches(metadata: Value, filter: VectorFilter): Boolean = {
    def string(field: String, expected: Option[String]): Boolean =
      expected.forall(value => metadata.obj.get(field).contains(Str(value)))
    def year(field: String, expected: Option[Int]): Boolean =
      expected.forall(value => metadata.obj.get(field).contains(Num(value)))
    string("researcherId", filter.researcherId) &&
    year("windowStartYear", filter.windowStartYear) &&
    year("windowEndYear", filter.windowEndYear) &&
    string("source", filter.source) &&
    string("topicId", filter.topicId) &&
    string("institutionId", filter.institutionId) &&
    string("communityId", filter.communityId) &&
    string("documentType", filter.documentType)
  }
}

object LocalCosineSemanticRetriever {
  private val RequiredMetadata = Set(
    "modelVersion", "templateVersion", "chunkerVersion", "entityId", "documentId", "runId",
    "sourceSnapshot", "policyVersion", "identityResolutionHash", "sourceHash", "policyHash",
    "codeHash", "buildHash", "source", "documentType", "chunkOrdinal"
  )
  private val OptionalMetadata = Set(
    "researcherId", "windowStartYear", "windowEndYear", "windowLabel", "topicId",
    "institutionId", "communityId"
  )
  private val AllowedMetadata = RequiredMetadata ++ OptionalMetadata
  private val PointerFields = Set("textS3Uri", "textVersionId", "textHash", "textBytes")
  private val MaxIndexBytes = 32L * 1024 * 1024
  private val MaxLineBytes = 128 * 1024

  private final case class Entry(
      index: String,
      key: String,
      vector: Vector[Float],
      norm: Double,
      metadata: Value,
      reference: SourceReference
  )

  /** Loads a small, explicitly bounded local JSONL index. Every text file must resolve beneath
    * `textRoot`; exact bytes are hashed at load and rechecked on every read.
    */
  def load(
      indexJsonl: Path,
      textRoot: Path,
      model: EmbeddingModelIdentity,
      settings: EmbeddingSettingsIdentity,
      maxEntries: Int = 1000,
      maxTotalTextBytes: Long = 16L * 1024 * 1024
  ): LocalCosineSemanticRetriever = {
    require(maxEntries > 0 && maxEntries <= 1000 && maxTotalTextBytes > 0 &&
      maxTotalTextBytes <= 16L * 1024 * 1024)
    val root = textRoot.toRealPath()
    require(Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(textRoot))
    require(Files.isRegularFile(indexJsonl, LinkOption.NOFOLLOW_LINKS) &&
      !Files.isSymbolicLink(indexJsonl) && Files.size(indexJsonl) <= MaxIndexBytes)
    val raw = Files.readAllBytes(indexJsonl)
    val decoder = StandardCharsets.UTF_8.newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    val content = decoder.decode(java.nio.ByteBuffer.wrap(raw)).toString
    val lines = content.split("\\n", -1).toVector.filter(_.nonEmpty)
    require(lines.nonEmpty && lines.size <= maxEntries, "local vector index entry bound exceeded")
    var totalTextBytes = 0L
    val seenKeys = scala.collection.mutable.Set.empty[(String, String)]
    val expectedVersion = model.version(settings)
    val entries = lines.map { line =>
      require(line.getBytes(StandardCharsets.UTF_8).length <= MaxLineBytes,
        "local vector index line exceeds byte bound")
      val value = ujson.read(line)
      require(value.isInstanceOf[Obj] && value.obj.keySet == Set(
        "index", "key", "vector", "metadata", "textPath"
      ), "local vector index row schema mismatch")
      val index = nonempty(value("index"))
      val key = nonempty(value("key"))
      require(seenKeys.add(index -> key), "duplicate local vector key")
      val vector = value("vector") match {
        case array: Arr if array.arr.size == model.dimension => array.arr.toVector.map {
          case Num(number) if number.isFinite && number.toFloat.isFinite => number.toFloat
          case _ => throw new IllegalArgumentException("local vector contains nonfinite value")
        }
        case _ => throw new IllegalArgumentException("local vector dimension mismatch")
      }
      val vectorNorm = norm(vector)
      require(vectorNorm.isFinite && math.abs(vectorNorm - 1.0) <= 1e-3,
        "local vector is not L2 normalized")
      val sourceMetadata = value("metadata")
      require(sourceMetadata.isInstanceOf[Obj], "local vector metadata must be an object")
      require(sourceMetadata.obj.keySet.subsetOf(AllowedMetadata) &&
        (sourceMetadata.obj.keySet intersect PointerFields).isEmpty &&
        RequiredMetadata.subsetOf(sourceMetadata.obj.keySet), "local vector metadata schema mismatch")
      require(sourceMetadata("modelVersion") == Str(expectedVersion),
        "local vector model/settings identity mismatch")
      validateMetadata(sourceMetadata)

      val textRelative = Path.of(value("textPath").str)
      require(!textRelative.isAbsolute && textRelative.normalize() == textRelative &&
        !textRelative.startsWith(".."),
        "local text path must be root-relative")
      val candidate = root.resolve(textRelative).normalize()
      require(candidate.startsWith(root) && Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS) &&
        !Files.isSymbolicLink(candidate), "local text file is unavailable or outside root")
      val textFile = candidate.toRealPath()
      require(textFile.startsWith(root), "local text file resolves outside root")
      val textBytes = Files.readAllBytes(textFile)
      totalTextBytes = Math.addExact(totalTextBytes, textBytes.length.toLong)
      require(totalTextBytes <= maxTotalTextBytes, "local text byte bound exceeded")
      val hash = Hashing.sha256(textBytes)
      val reference = SourceReference(textFile.toUri.toString, s"sha256:$hash", hash, textBytes.length.toLong)
      val metadata = Obj.from(sourceMetadata.obj.toSeq)
      metadata("textS3Uri") = Str(reference.uri)
      metadata("textVersionId") = Str(reference.versionId)
      metadata("textHash") = Str(reference.sha256)
      metadata("textBytes") = Num(reference.bytes.toDouble)
      Entry(index, key, vector, vectorNorm, metadata, reference)
    }
    new LocalCosineSemanticRetriever(entries, model, settings, root, maxTotalTextBytes)
  }

  private def nonempty(value: Value): String = value match {
    case Str(text) if text.nonEmpty => text
    case _ => throw new IllegalArgumentException("local vector index has invalid string field")
  }

  private def validateMetadata(metadata: Value): Unit = {
    RequiredMetadata.filterNot(_ == "chunkOrdinal").foreach(field => nonempty(metadata(field)))
    metadata("chunkOrdinal") match {
      case Num(n) if n.isFinite && n.isWhole && n >= 0 && n <= Int.MaxValue => ()
      case _ => throw new IllegalArgumentException("local vector metadata has invalid chunkOrdinal")
    }
    Vector("identityResolutionHash", "sourceHash", "policyHash", "codeHash", "buildHash")
      .foreach(field => require(metadata(field).str.matches("[0-9a-f]{64}"),
        s"local vector metadata has invalid $field"))
    for (field <- Vector("windowStartYear", "windowEndYear"))
      metadata.obj.get(field).filter(_ != Null).foreach {
        case Num(n) if n.isFinite && n.isWhole && n >= Int.MinValue && n <= Int.MaxValue => ()
        case _ => throw new IllegalArgumentException(s"local vector metadata has invalid $field")
      }
    val windowStart = metadata.obj.get("windowStartYear").filter(_ != Null)
    val windowEnd = metadata.obj.get("windowEndYear").filter(_ != Null)
    require(windowStart.isDefined == windowEnd.isDefined,
      "local vector metadata has incomplete year bounds")
    require(windowStart.zip(windowEnd).forall { case (start, end) => start.num <= end.num },
      "local vector metadata has reversed year bounds")
  }

  private def norm(vector: Vector[Float]): Double =
    math.sqrt(vector.iterator.map(value => value.toDouble * value.toDouble).sum)
}
