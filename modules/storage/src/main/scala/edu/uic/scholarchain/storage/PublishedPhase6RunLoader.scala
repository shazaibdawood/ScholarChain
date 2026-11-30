package edu.uic.scholarchain.storage

/** Independently pinned published fixture and proof references. Each source receipt maps to an
  * immutable versioned S3 object; no local path or ambient latest-object lookup is supported.
  */
final case class PublishedPhase6RunBinding(
    bucket: String,
    prefix: String,
    fixture: S3ObjectManifest,
    fixtureSha256: String,
    expectedRun: RunProvenance,
    expectedProof: Phase6SourceProof,
    proofObjectsByPath: Map[String, SourceReference],
    maxFixtureBytes: Long,
    maxProofObjectBytes: Long,
    maxProofObjects: Int = 512,
    maxTotalReadBytes: Long = 64L * 1024 * 1024,
    maxS3Reads: Int = 513,
    startupDeadlineMillis: Long = 120000L
) {
  require(bucket.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"))
  require(
    prefix.nonEmpty && !prefix.startsWith("/") && prefix.endsWith("/") && !prefix.contains("..")
  )
  require(fixture.key.startsWith(prefix) && fixture.versionId != "null")
  require(fixture.run == expectedRun && fixtureSha256 == fixture.sha256)
  require(expectedProof.runId == expectedRun.runId && fixture.sources.nonEmpty)
  require(
    fixture.bytes <= maxFixtureBytes && maxFixtureBytes > 0 && maxFixtureBytes <= 64L * 1024 * 1024
  )
  require(maxProofObjectBytes > 0 && maxProofObjectBytes <= 64L * 1024 * 1024)
  require(proofObjectsByPath.keySet == expectedProof.files.map(_.path).toSet)
  require(maxProofObjects > 0 && maxProofObjects <= 512 && maxS3Reads > 0 && maxS3Reads <= 513)
  require(startupDeadlineMillis > 0 && startupDeadlineMillis <= 120000L)
  require(expectedProof.files.size <= maxProofObjects && expectedProof.files.size + 1 <= maxS3Reads)
  private val totalReadBytes =
    proofObjectsByPath.valuesIterator.map(_.bytes).foldLeft(fixture.bytes) { (total, bytes) =>
      Math.addExact(total, bytes)
    }
  require(
    maxTotalReadBytes > 0 && maxTotalReadBytes <= 64L * 1024 * 1024 && totalReadBytes <= maxTotalReadBytes
  )
}

private[storage] trait StartupDeadlineS3Transport extends S3Transport {
  def getUntil(key: String, versionId: String, deadlineEpochMillis: Long): Array[Byte]
}

object PublishedPhase6RunLoader {
  def load(
      binding: PublishedPhase6RunBinding,
      s3: StartupDeadlineS3Transport,
      clockMillis: () => Long = () => System.currentTimeMillis()
  ): ValidatedPhase6Run = {
    require(s3 != null)
    val deadline = Math.addExact(clockMillis(), binding.startupDeadlineMillis)
    def readExact(key: String, version: String, expectedBytes: Long): Array[Byte] = {
      val remaining = deadline - clockMillis()
      require(remaining > 0L, "published Phase6 startup deadline elapsed")
      val bytes = s3.getUntil(key, version, deadline)
      require(
        clockMillis() <= deadline && bytes.length.toLong == expectedBytes && bytes.length.toLong <= binding.maxTotalReadBytes,
        "published Phase6 object exceeded startup bounds"
      )
      bytes
    }
    require(
      binding.fixture.sources.toSet == binding.proofObjectsByPath.values.toSet,
      "published fixture manifest sources differ from the pinned proof object bindings"
    )
    val proofByPath = binding.expectedProof.files.map(f => f.path -> f).toMap
    binding.proofObjectsByPath.foreach { case (path, ref) =>
      val proof = proofByPath(path)
      require(
        ref.uri.startsWith(s"s3://${binding.bucket}/${binding.prefix}"),
        "proof object is outside the published prefix"
      )
      require(ref.versionId != "null" && ref.bytes <= binding.maxProofObjectBytes)
      require(
        ref.sha256 == proof.sha256 && ref.bytes == proof.bytes,
        "proof receipt differs from pinned source proof"
      )
    }
    val verifier = new FixtureFileVerifier {
      def verify(file: InputFileDigest): Unit = {
        val ref = binding.proofObjectsByPath.getOrElse(
          file.path,
          throw new IllegalArgumentException("source proof object is not explicitly version bound")
        )
        require(
          ref.sha256 == file.sha256 && ref.bytes == file.bytes,
          "source proof differs from version binding"
        )
        val uriPrefix = s"s3://${binding.bucket}/"
        require(ref.uri.startsWith(uriPrefix), "source proof URI uses another bucket")
        val key = ref.uri.substring(uriPrefix.length)
        require(
          key.startsWith(binding.prefix) && !key.contains(".."),
          "source proof object is outside prefix"
        )
        val bytes = readExact(key, ref.versionId, file.bytes)
        require(
          bytes.length.toLong == file.bytes && Hashing.sha256(bytes) == file.sha256,
          "versioned source proof object failed exact integrity check"
        )
      }
    }
    val fixtureBytes =
      readExact(binding.fixture.key, binding.fixture.versionId, binding.fixture.bytes)
    require(
      fixtureBytes.length.toLong == binding.fixture.bytes && Hashing.sha256(
        fixtureBytes
      ) == binding.fixture.sha256,
      "published fixture failed exact integrity check"
    )
    val validated = Phase6FixtureDecoder.decodeAndValidate(
      fixtureBytes,
      binding.fixtureSha256,
      binding.expectedProof,
      verifier,
      binding.maxFixtureBytes
    )
    require(clockMillis() <= deadline, "published Phase6 startup deadline elapsed")
    require(
      validated.run == binding.expectedRun,
      "published fixture run differs from deployment binding"
    )
    validated
  }
}
