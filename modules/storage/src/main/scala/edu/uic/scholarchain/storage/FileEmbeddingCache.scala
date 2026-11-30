package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path}
import java.nio.channels.{FileChannel, FileLock}
import java.nio.file.StandardOpenOption
import ujson.*

private[storage] trait EmbeddingCachePublisher {
  def publish(completeTemporaryFile: Path, immutableTarget: Path): Unit
}

private[storage] object AtomicLinkEmbeddingCachePublisher extends EmbeddingCachePublisher {
  def publish(completeTemporaryFile: Path, immutableTarget: Path): Unit =
    Files.createLink(immutableTarget, completeTemporaryFile)
}

/** Bounded immutable local cache, safe to reopen in another process. Cache identity is text hash
  * plus the full model/settings version; run, destination, and vector key are intentionally absent.
  */
final class FileEmbeddingCache(
    root: Path,
    maxEntries: Int,
    maxBytes: Long,
    publisher: EmbeddingCachePublisher = AtomicLinkEmbeddingCachePublisher
) extends EmbeddingCache {
  require(maxEntries > 0 && maxBytes > 0)
  private val directory = root.toAbsolutePath.normalize()

  private def identity(key: EmbeddingCacheKey): String = {
    require(key.textHash.matches("[0-9a-f]{64}"))
    key.model.version(key.settings)
  }
  private def path(key: EmbeddingCacheKey): Path =
    directory.resolve(Hashing.sha256(s"${key.textHash}|${identity(key)}") + ".json")
  private def identityPayload(key: EmbeddingCacheKey): Value = {
    val payload = Obj(
      "provider" -> key.model.provider,
      "modelId" -> key.model.modelId,
      "revision" -> key.model.revision,
      "artifactSha256" -> key.model.artifactSha256,
      "licenseId" -> key.model.licenseId,
      "dimension" -> key.model.dimension,
      "normalization" -> key.settings.normalization,
      "pooling" -> key.settings.pooling,
      "inputLimitTokens" -> key.settings.inputLimitTokens,
      "chunkerVersion" -> key.settings.chunkerVersion,
      "templateVersion" -> key.settings.templateVersion,
      "settingsHash" -> key.settings.settingsHash
    )
    if (key.model.artifactKind != "weights") payload("artifactKind") = key.model.artifactKind
    payload
  }
  private def payload(key: EmbeddingCacheKey, vector: Vector[Float]): Value = Obj(
    "schemaVersion" -> "scholarchain.embedding-cache.v1",
    "textHash" -> key.textHash,
    "identityVersion" -> identity(key),
    "identity" -> identityPayload(key),
    "float32Bits" -> Arr.from(vector.map(v => f"${java.lang.Float.floatToRawIntBits(v)}%08x"))
  )
  private def bytes(key: EmbeddingCacheKey, vector: Vector[Float]): Array[Byte] = {
    require(vector.size == key.model.dimension && vector.forall(_.isFinite))
    val body = payload(key, vector)
    val wrapped = Obj.from(body.obj.toSeq :+ ("payloadSha256" -> Str(CanonicalJson.sha256(body))))
    CanonicalJson.render(wrapped).getBytes(StandardCharsets.UTF_8)
  }
  private def ensureDirectory(): Unit = {
    if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) Files.createDirectories(directory)
    require(
      Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(directory),
      "embedding cache path must be a real directory"
    )
  }

  private def withCapacityLock[A](operation: => A): A = {
    ensureDirectory()
    val lockPath = directory.resolve(".embedding-cache.lock")
    require(!Files.isSymbolicLink(lockPath), "embedding cache lock cannot be a symbolic link")
    val channel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE)
    var lock: FileLock = null
    val deadline = System.nanoTime() + 5000000000L
    try {
      while (lock == null && System.nanoTime() < deadline) {
        if (Thread.currentThread().isInterrupted)
          throw StorageFailure(
            "EmbeddingCacheLockInterrupted",
            "cache capacity lock interrupted",
            true
          )
        try lock = channel.tryLock()
        catch { case _: java.nio.channels.OverlappingFileLockException => () }
        if (lock == null) Thread.sleep(10L)
      }
      if (lock == null)
        throw StorageFailure("EmbeddingCacheLockTimeout", "cache capacity lock timed out", true)
      operation
    } finally {
      if (lock != null) lock.release()
      channel.close()
    }
  }

  def get(key: EmbeddingCacheKey): Option[Vector[Float]] = synchronized {
    ensureDirectory()
    val file = path(key)
    if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) None
    else {
      require(
        !Files.isSymbolicLink(file) && Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS),
        "embedding cache entry is not a regular file"
      )
      val size = Files.size(file)
      require(
        size > 0 && size <= maxBytes && size <= Int.MaxValue,
        "embedding cache entry exceeds byte bound"
      )
      val rootValue = ujson.read(new String(Files.readAllBytes(file), StandardCharsets.UTF_8))
      val fields = Set(
        "schemaVersion",
        "textHash",
        "identityVersion",
        "identity",
        "float32Bits",
        "payloadSha256"
      )
      require(
        rootValue.isInstanceOf[Obj] && rootValue.obj.keySet == fields,
        "embedding cache entry has unknown or missing fields"
      )
      val obj = rootValue.obj
      val body = Obj.from(obj.toSeq.filterNot(_._1 == "payloadSha256"))
      require(
        obj("schemaVersion") == Str("scholarchain.embedding-cache.v1"),
        "unsupported embedding cache schema"
      )
      require(
        obj("textHash") == Str(key.textHash) && obj("identityVersion") == Str(identity(key)),
        "embedding cache identity mismatch"
      )
      require(
        obj("identity") == identityPayload(key),
        "embedding cache full model/settings identity mismatch"
      )
      require(
        obj("payloadSha256") == Str(CanonicalJson.sha256(body)),
        "embedding cache payload hash mismatch"
      )
      val values = obj("float32Bits") match {
        case a: Arr =>
          a.value.map { item =>
            item match {
              case Str(bits) if bits.matches("[0-9a-f]{8}") =>
                java.lang.Float.intBitsToFloat(java.lang.Long.parseLong(bits, 16).toInt)
              case _ => throw new IllegalArgumentException("invalid float32 cache encoding")
            }
          }.toVector
        case _ => throw new IllegalArgumentException("float32Bits must be an array")
      }
      require(
        values.size == key.model.dimension && values.forall(_.isFinite),
        "cached embedding has invalid dimensions or values"
      )
      Some(values)
    }
  }

  def putIfAbsent(key: EmbeddingCacheKey, vector: Vector[Float]): Unit = synchronized {
    ensureDirectory()
    val file = path(key)
    val encoded = bytes(key, vector)
    withCapacityLock {
      if (Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
        val existing = get(key)
        if (!existing.contains(vector))
          throw StorageFailure("EmbeddingCacheConflict", key.textHash, false)
      } else {
        val entries = Files.newDirectoryStream(directory, "*.json")
        var count = 0
        var totalBytes = 0L
        try {
          val iterator = entries.iterator()
          while (iterator.hasNext && count <= maxEntries && totalBytes <= maxBytes) {
            val entry = iterator.next()
            require(
              !Files.isSymbolicLink(entry) && Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS),
              "embedding cache contains a nonregular entry"
            )
            count += 1
            totalBytes = Math.addExact(totalBytes, Files.size(entry))
          }
        } finally entries.close()
        require(
          count < maxEntries && encoded.length.toLong <= maxBytes - totalBytes,
          "embedding cache capacity exceeded"
        )
        val temp = Files.createTempFile(directory, ".embedding-cache-", ".tmp")
        try {
          Files.write(temp, encoded)
          try publisher.publish(temp, file)
          catch {
            case _: UnsupportedOperationException =>
              throw StorageFailure(
                "AtomicPublicationUnavailable",
                "filesystem does not support atomic no-replace embedding cache publication",
                false
              )
            case _: java.nio.file.FileAlreadyExistsException =>
              if (!get(key).contains(vector))
                throw StorageFailure("EmbeddingCacheConflict", key.textHash, false)
          }
        } finally Files.deleteIfExists(temp)
      }
    }
  }
}
