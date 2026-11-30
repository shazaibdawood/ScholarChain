package edu.uic.scholarchain.core

import upickle.default.ReadWriter

/** Explicit constraints supplied with a runtime query request.
  *
  * Optional filters preserve the difference between an omitted constraint (`None`) and an
  * explicitly empty filter (`Some(Vector.empty)`). Operations in `requiredOperations` and
  * `forbiddenOperations` are authoritative request intent and must not be inferred from prose.
  * Retrieval limits are optional upper bounds; callers may apply a lower runtime limit.
  */
@upickle.implicits.serializeDefaults(true)
final case class RuntimeQueryConstraints(
    window: Option[YearWindow] = None,
    topics: Option[Vector[String]] = None,
    institutions: Option[Vector[String]] = None,
    venues: Option[Vector[String]] = None,
    requestedMetric: Option[CollaborationMetric] = None,
    requiredOperations: Vector[QueryOperation] = Vector.empty,
    forbiddenOperations: Vector[QueryOperation] = Vector.empty,
    graphLimit: Option[Int] = None,
    vectorLimit: Option[Int] = None,
    maxPathDepth: Option[Int] = None,
    @upickle.implicits.serializeDefaults(false)
    retrievalMode: Option[RetrievalMode] = None
) derives ReadWriter {
  import RuntimeQueryConstraints.*

  require(
    requiredOperations.distinct.size == requiredOperations.size,
    "duplicate required operation"
  )
  require(
    forbiddenOperations.distinct.size == forbiddenOperations.size,
    "duplicate forbidden operation"
  )
  require(
    requiredOperations.toSet.intersect(forbiddenOperations.toSet).isEmpty,
    "an operation cannot be both required and forbidden"
  )
  require(topics.forall(_.forall(_.trim.nonEmpty)), "topics must be non-empty strings")
  require(institutions.forall(_.forall(_.trim.nonEmpty)), "institutions must be non-empty strings")
  require(venues.forall(_.forall(_.trim.nonEmpty)), "venues must be non-empty strings")
  require(
    graphLimit.forall(n => n >= 1 && n <= MaxGraphLimit),
    s"graphLimit must be between 1 and $MaxGraphLimit"
  )
  require(
    vectorLimit.forall(n => n >= 1 && n <= MaxVectorLimit),
    s"vectorLimit must be between 1 and $MaxVectorLimit"
  )
  require(
    maxPathDepth.forall(n => n >= 1 && n <= MaxPathDepth),
    s"maxPathDepth must be between 1 and $MaxPathDepth"
  )
}

object RuntimeQueryConstraints {
  val MaxGraphLimit = 100
  val MaxVectorLimit = 100
  val MaxPathDepth = 32
}
