package edu.uic.scholarchain.core

import upickle.default.{ReadWriter, readwriter}

/** Explicit retrieval backend selection for runtime query constraints. */
enum RetrievalMode(val wireName: String) {
  case GraphOnly extends RetrievalMode("graph-only")
  case S3VectorsOnly extends RetrievalMode("s3-vectors-only")
  case Fused extends RetrievalMode("fused")
}

object RetrievalMode {
  def fromWire(value: String): Option[RetrievalMode] =
    values.find(_.wireName == value)

  given ReadWriter[RetrievalMode] =
    readwriter[String].bimap[RetrievalMode](
      _.wireName,
      value => fromWire(value).getOrElse(throw new IllegalArgumentException(s"unknown retrieval mode: $value"))
    )
}
