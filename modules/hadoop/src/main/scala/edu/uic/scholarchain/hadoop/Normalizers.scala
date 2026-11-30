package edu.uic.scholarchain.hadoop

import edu.uic.scholarchain.core.*

object NormalizerSupport {
  def text(v: ujson.Value, keys: String*): Option[String] =
    keys.iterator.flatMap(k => v.obj.get(k).flatMap(_.strOpt)).map(_.trim).find(_.nonEmpty)
  def arr(v: ujson.Value, key: String): Vector[String] = v.obj
    .get(key)
    .toVector
    .flatMap { case ujson.Arr(xs) => xs.toVector.flatMap(_.strOpt); case x => x.strOpt.toVector }
    .map(_.trim)
    .filter(_.nonEmpty)
  def id(v: ujson.Value, keys: String*): Option[String] = text(v, keys*)
  def reject(
      s: String,
      u: String,
      r: String,
      snap: String,
      d: String,
      id: Option[String] = None
  ) = {
    val observed = sys.props
      .get("phase4.observedAt")
      .orElse(sys.env.get("PHASE4_OBSERVED_AT"))
      .getOrElse(throw IllegalArgumentException("explicit observedAt context is required"));
    RejectRecord(
      s,
      id,
      "malformed-or-unsupported",
      d,
      u,
      None,
      Provenance(
        SourceType.ScholarChain,
        s,
        id.getOrElse("unknown"),
        snap,
        Some(u),
        Schema.Current,
        r,
        "reject",
        "phase4-bounded-v1",
        Vector.empty,
        observed
      )
    )
  }
  def contextReject(
      s: String,
      c: NormalizationContext,
      d: String,
      id: Option[String] = None,
      reasonCode: String = "schema-failure-v1"
  ) =
    RejectRecord(
      s,
      id,
      reasonCode,
      d,
      c.uri,
      None,
      Provenance(
        SourceType.ScholarChain,
        s,
        id.getOrElse("unknown"),
        c.snapshot,
        Some(c.uri),
        Schema.Current,
        c.runId,
        "reject",
        c.policyVersion,
        Vector(c.sourceRunId),
        c.observedAt
      )
    )
}
trait SourceNormalizer {
  def normalize(
      input: String,
      context: NormalizationContext
  ): Either[RejectRecord, NormalizedRecord];
  def normalize(
      input: String,
      uri: String,
      snapshot: String,
      runId: String
  ): Either[RejectRecord, NormalizedRecord] = Left(
    NormalizerSupport.reject(
      "unknown",
      uri,
      runId,
      snapshot,
      "explicit NormalizationContext is required"
    )
  )
}
object OpenAlexNormalizer extends SourceNormalizer {
  def normalize(input: String, c: NormalizationContext) =
    NativeSourceReaders.work(SourceType.OpenAlex, input, c)
}
object CrossrefNormalizer extends SourceNormalizer {
  def normalize(input: String, c: NormalizationContext) =
    NativeSourceReaders.work(SourceType.Crossref, input, c)
}
object OrcidNormalizer {
  def normalizeProfile(
      input: String,
      c: NormalizationContext
  ): Either[RejectRecord, SourceProfile] = NativeSourceReaders.profile(input, c);
  def normalize(input: String, c: NormalizationContext) = normalizeProfile(input, c);
  def normalize(
      input: String,
      uri: String,
      snapshot: String,
      runId: String
  ): Either[RejectRecord, SourceProfile] = Left(
    NormalizerSupport.reject(
      "orcid",
      uri,
      runId,
      snapshot,
      "explicit NormalizationContext is required"
    )
  )
}
