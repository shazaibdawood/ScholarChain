package edu.uic.scholarchain.rag

import edu.uic.scholarchain.core.*
import edu.uic.scholarchain.storage.*
import java.time.Instant
import ujson.*

sealed trait RuntimeReadResult[+A]
object RuntimeReadResult {
  final case class Found[A](value: A, provenance: Provenance, complete: Boolean)
      extends RuntimeReadResult[A]
  final case class Missing(reason: String) extends RuntimeReadResult[Nothing]
  final case class Failed(code: String) extends RuntimeReadResult[Nothing]
  final case class Partial[A](value: A, reason: String) extends RuntimeReadResult[A]
  case object NoPath extends RuntimeReadResult[Nothing]
}

final case class ResolvedCandidate(candidate: ResearcherCandidate, provenance: Provenance)
sealed trait ResolutionResult
object ResolutionResult {
  final case class Resolved(value: ResolvedCandidate) extends ResolutionResult
  final case class Ambiguous(candidates: Vector[ResolvedCandidate]) extends ResolutionResult
  final case class Unresolved(reason: String) extends ResolutionResult
  final case class Failed(code: String) extends ResolutionResult
}

/** Never silently picks a first candidate. A single accepted result is resolved; two or more
  * require clarification.
  */
final class ResearcherResolverAgent(port: ResearcherResolutionReadPort, maxCandidates: Int) {
  require(maxCandidates >= 2 && maxCandidates <= 100)

  def resolve(
      name: String,
      window: YearWindow,
      runId: String,
      expectedDecisionRunId: Option[String] = None,
      deadline: Instant = Instant.now().plusSeconds(30)
  ): ResolutionResult = {
    if (name == null || name.trim.isEmpty) return ResolutionResult.Unresolved("empty-name")
    RuntimeDependencyWait.read(deadline) {
      port.candidates(name.trim, window, runId, maxCandidates)
    } match {
      case BoundedRead.Found(values, provenance, complete) =>
        if (!complete) ResolutionResult.Unresolved("incomplete-candidates")
        else {
          val grouped = values
            .filter(v => Identifiers.validResearcherId(v.researcherId))
            .groupBy(_.researcherId)
          val conflictingDuplicates = grouped.values.exists(_.distinct.size > 1)
          val checked = grouped.values.map(_.head).toVector
          if (conflictingDuplicates) ResolutionResult.Unresolved("conflicting-duplicate-candidates")
          else
            checked match {
              case Vector(one)
                  if one.decisionStatus.equalsIgnoreCase("accepted") &&
                    one.decisionRunId.exists(Identifiers.validRun) &&
                    expectedDecisionRunId.forall(one.decisionRunId.contains) &&
                    one.decisionProvenanceRef.nonEmpty && !one.isProfileOnly =>
                ResolutionResult.Resolved(ResolvedCandidate(one, provenance))
              case Vector(one) =>
                ResolutionResult.Unresolved(s"identity-${one.decisionStatus.toLowerCase}")
              case many if many.size > 1 =>
                ResolutionResult.Ambiguous(
                  many.sortBy(_.researcherId).map(ResolvedCandidate(_, provenance))
                )
              case _ => ResolutionResult.Unresolved("no-candidate")
            }
        }
      case BoundedRead.Truncated(_, _) => ResolutionResult.Unresolved("candidate-list-truncated")
      case BoundedRead.Missing         => ResolutionResult.Unresolved("no-candidate")
      case BoundedRead.Failed(failure) => ResolutionResult.Failed(failure.code)
    }
  }
}

final case class RetrievedMetric(metric: StoredMetric, complete: Boolean)
final case class RetrievedRanking(rows: Vector[RankedMetric], complete: Boolean)
final class CollaborationMetricsAgent(port: MetricReadPort) {
  def read(
      id: String,
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String,
      deadline: Instant = Instant.now().plusSeconds(30)
  ): RuntimeReadResult[RetrievedMetric] =
    RuntimeDependencyWait.read(deadline)(port.read(id, metric, window, runId)) match {
      case BoundedRead.Found(value, _, complete)
          if value.researcherId == id && value.metric == metric && value.binding.runId == runId && value.binding.window == window =>
        RuntimeReadResult.Found(
          RetrievedMetric(value, complete),
          value.binding.provenance,
          complete
        )
      case BoundedRead.Found(_, _, _) => RuntimeReadResult.Failed("metric-binding-mismatch")
      case BoundedRead.Missing        => RuntimeReadResult.Missing("metric-not-stored")
      case BoundedRead.Truncated(value, reason) =>
        RuntimeReadResult.Partial(RetrievedMetric(value, false), reason.toString)
      case BoundedRead.Failed(failure) => RuntimeReadResult.Failed(failure.code)
    }

  def rank(
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      topic: Option[String],
      institution: Option[String],
      venue: Option[String],
      deadline: Instant
  ): RuntimeReadResult[RetrievedRanking] = {
    require(maxResults > 0)
    RuntimeDependencyWait.read(deadline) {
      port.rank(metric, window, runId, maxResults, topic, institution, venue, deadline)
    } match {
      case BoundedRead.Found(rows, provenance, complete)
          if validRankingRows(rows, metric, window, runId, maxResults) =>
        if (complete)
          RuntimeReadResult.Found(
            RetrievedRanking(rows, true),
            provenance,
            true
          )
        else
          RuntimeReadResult.Partial(
            RetrievedRanking(rows, false),
            "source-incomplete"
          )
      case BoundedRead.Found(_, _, _) =>
        RuntimeReadResult.Failed("ranking-binding-or-order-invalid")
      case BoundedRead.Truncated(rows, reason) =>
        RuntimeReadResult.Partial(RetrievedRanking(rows, false), reason.toString)
      case BoundedRead.Missing         => RuntimeReadResult.Missing("ranking-not-stored")
      case BoundedRead.Failed(failure) => RuntimeReadResult.Failed(failure.code)
    }
  }

  private def validRankingRows(
      rows: Vector[RankedMetric],
      metric: CollaborationMetric,
      window: YearWindow,
      runId: String,
      maxResults: Int
  ): Boolean = {
    val values = rows.map(_.metric.exactValue match {
      case Num(value)
          if value.isFinite && math.abs(value) <= JsonNumbers.maxExactInteger.toDouble =>
        Some(value)
      case _ => None
    })
    rows.size <= maxResults && rows.map(_.metric.researcherId).distinct.size == rows.size &&
    rows.zipWithIndex.forall { case (row, index) =>
      row.rank == index + 1 && row.metric.metric == metric && row.metric.binding.runId == runId &&
      row.metric.binding.window == window && row.metric.binding.researcherId == row.metric.researcherId &&
      row.metric.definitionVersion == row.metric.binding.metricDefinitionVersion && values(
        index
      ).nonEmpty
    } && rows.indices.dropRight(1).forall { index =>
      val left = values(index).get
      val right = values(index + 1).get
      left > right || left == right && rows(index).metric.researcherId < rows(
        index + 1
      ).metric.researcherId
    }
  }
}

final case class RetrievedPath(
    search: PathSearch,
    window: YearWindow,
    runId: String,
    provenance: Option[Provenance]
)
final case class RetrievedNeighbors(
    researcherId: String,
    hops: Vector[PathHop],
    window: YearWindow,
    runId: String,
    provenance: Provenance
)
final class PathFinderAgent(port: ResearchGraphReadPort, maxExpanded: Int) {
  require(maxExpanded > 0)
  def directCollaborators(
      id: String,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant
  ): RuntimeReadResult[RetrievedNeighbors] = {
    require(Identifiers.validResearcherId(id) && maxResults > 0)
    RuntimeDependencyWait.read(deadline) {
      port.neighbors(id, window, runId, maxResults, deadline)
    } match {
      case BoundedRead.Found(hops, provenance, complete) if hops.forall(_.fromResearcherId == id) =>
        val result =
          RetrievedNeighbors(id, hops.sortBy(_.toResearcherId), window, runId, provenance)
        if (complete) RuntimeReadResult.Found(result, provenance, true)
        else RuntimeReadResult.Partial(result, "source-incomplete")
      case BoundedRead.Found(_, _, _)       => RuntimeReadResult.Failed("neighbor-source-mismatch")
      case BoundedRead.Truncated(_, reason) =>
        RuntimeReadResult.Failed(s"neighbor-truncated-${reason.toString.toLowerCase}")
      case BoundedRead.Missing         => RuntimeReadResult.Missing("neighbors-not-stored")
      case BoundedRead.Failed(failure) => RuntimeReadResult.Failed(failure.code)
    }
  }
  def shortestPath(
      from: String,
      to: String,
      window: YearWindow,
      runId: String,
      maxDepth: Int,
      maxResults: Int,
      deadline: Instant
  ): RuntimeReadResult[RetrievedPath] = {
    require(Identifiers.validResearcherId(from) && Identifiers.validResearcherId(to))
    require(maxDepth > 0 && maxResults > 0)
    RuntimeDependencyWait.read(deadline) {
      port.shortestPath(from, to, window, runId, maxDepth, maxExpanded, deadline)
    } match {
      case BoundedRead.Found(value, provenance, true)
          if value.status == PathSearchStatus.GloballyShortest =>
        if (value.provenance.isEmpty) RuntimeReadResult.Failed("path-provenance-missing")
        else
          RuntimeReadResult.Found(
            RetrievedPath(value, window, runId, value.provenance),
            provenance,
            true
          )
      case BoundedRead.Found(value, provenance, true) if value.status == PathSearchStatus.NoPath =>
        RuntimeReadResult.NoPath
      case BoundedRead.Found(value, provenance, _) =>
        RuntimeReadResult.Partial(
          RetrievedPath(value, window, runId, value.provenance.orElse(Some(provenance))),
          value.status.toString
        )
      case BoundedRead.Truncated(value, reason) =>
        RuntimeReadResult.Partial(
          RetrievedPath(value, window, runId, value.provenance),
          reason.toString
        )
      case BoundedRead.Missing         => RuntimeReadResult.Missing("path-not-found")
      case BoundedRead.Failed(failure) => RuntimeReadResult.Failed(failure.code)
    }
  }
}

final class CommunityAnalystAgent(port: CommunityReadPort) {
  def read(
      id: String,
      window: YearWindow,
      runId: String,
      maxResults: Int,
      deadline: Instant = Instant.now().plusSeconds(30)
  ): RuntimeReadResult[StoredCommunityEvidence] =
    RuntimeDependencyWait.read(deadline)(port.read(id, window, runId, maxResults)) match {
      case BoundedRead.Found(value, provenance, complete) if value.researcherId == id =>
        RuntimeReadResult.Found(value, provenance, complete)
      case BoundedRead.Found(_, _, _) => RuntimeReadResult.Failed("community-researcher-mismatch")
      case BoundedRead.Truncated(value, reason) => RuntimeReadResult.Partial(value, reason.toString)
      case BoundedRead.Missing                  => RuntimeReadResult.Missing("community-not-stored")
      case BoundedRead.Failed(failure)          => RuntimeReadResult.Failed(failure.code)
    }
}

type ExplicitlyMissingEvidence = MissingEvidence
object ExplicitlyMissingEvidence {
  def apply(kind: String, reason: String): MissingEvidence =
    MissingEvidence(code(kind), code(reason))

  private def code(raw: String): String = {
    val normalized = Option(raw)
      .getOrElse("unknown")
      .toLowerCase(java.util.Locale.ROOT)
      .map(ch => if (ch.isLetterOrDigit || ch == '_' || ch == '.' || ch == '-') ch else '-')
      .mkString
      .take(64)
    val startsWithLetter = normalized.headOption.exists(_.isLetter)
    val value = if (startsWithLetter) normalized else "unknown-" + normalized
    if (value.isEmpty) "unknown" else value.take(64)
  }
}
final case class EvidenceBuildResult(
    bundle: Option[EvidenceBundle],
    missing: Vector[ExplicitlyMissingEvidence]
)

/** Converts only typed deterministic records to EvidenceItem; a no-evidence result remains
  * explicit.
  */
object EvidenceBuilderAgent {
  final case class Bounds(maxItems: Int, maxUtf8Bytes: Long) {
    require(maxItems > 0 && maxItems <= 500 && maxUtf8Bytes > 0 && maxUtf8Bytes <= 4L * 1024 * 1024)
  }

  def build(
      bundleId: String,
      runId: String,
      promptVersion: Option[String],
      modelVersion: Option[String],
      provenance: Provenance,
      items: Vector[EvidenceItem],
      missing: Vector[ExplicitlyMissingEvidence],
      bounds: Bounds = Bounds(100, 256 * 1024)
  ): EvidenceBuildResult = {
    require(items.map(_.evidenceId).distinct.size == items.size, "duplicate evidence id")
    require(items.size <= bounds.maxItems, "evidence item budget exceeded")
    require(
      items.forall(item =>
        item.evidenceType == EvidenceType.TextChunk || item.evidenceType == EvidenceType.IdentityDecision ||
          item.provenance.runId == runId
      ),
      "mixed deterministic evidence run bindings"
    )
    val renderedBytes = items
      .map(item =>
        upickle.default.write(item).getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong
      )
      .sum
    require(renderedBytes <= bounds.maxUtf8Bytes, "evidence byte budget exceeded")
    val explicitWindows = items.flatMap(_.metricContext.map(_.window)).distinct
    require(explicitWindows.size <= 2, "incompatible evidence windows")
    if (items.isEmpty) EvidenceBuildResult(None, missing)
    else
      EvidenceBuildResult(
        Some(
          EvidenceBundle(
            bundleId,
            items,
            runId,
            promptVersion,
            modelVersion,
            provenance,
            missingEvidence = boundedMissing(missing)
          )
        ),
        boundedMissing(missing)
      )
  }

  private def boundedMissing(values: Vector[MissingEvidence]): Vector[MissingEvidence] = {
    val unique = values.distinct
    if (unique.size <= 32) unique
    else unique.take(31) :+ MissingEvidence("missing_evidence", "additional_absences_truncated")
  }

  def metricItem(metric: StoredMetric): EvidenceItem = {
    val text = Obj(
      "researcherId" -> Str(metric.researcherId),
      "metric" -> Str(metric.metric.toString),
      "value" -> metric.exactValue,
      "definitionVersion" -> Str(metric.definitionVersion),
      "windowStart" -> Num(metric.binding.window.start),
      "windowEnd" -> Num(metric.binding.window.end),
      "runId" -> Str(metric.binding.runId)
    ).render()
    EvidenceItem(
      evidenceId("metric", text),
      EvidenceType.Metric,
      None,
      None,
      None,
      None,
      0.0,
      Some(text),
      metric.binding.provenance,
      supportingWorkIds = Vector.empty,
      metricContext = Some(
        MetricEvidenceContext(
          metric.metric,
          metric.binding.runId,
          metric.researcherId,
          metric.binding.window
        )
      )
    )
  }

  def metricFact(metric: StoredMetric, evidence: EvidenceItem): Option[GroundedAnswerFact] =
    metric.exactValue match {
      case Num(value)
          if value.isFinite && math.abs(value) <= JsonNumbers.maxExactInteger.toDouble =>
        val fact = ClaimFact(
          ClaimFactType.Metric,
          researcherId = Some(metric.researcherId),
          metric = Some(metric.metric),
          metricValue = Some(value),
          metricDefinitionVersion = Some(metric.definitionVersion),
          window = Some(metric.binding.window),
          runId = Some(metric.binding.runId)
        )
        ClaimTextRenderer
          .render(fact, evidence)
          .map(text => GroundedAnswerFact(evidence.evidenceId, fact, text))
      case _ => None
    }

  def identityFact(
      candidate: ResolvedCandidate,
      evidence: EvidenceItem
  ): Option[GroundedAnswerFact] = {
    val fact =
      ClaimFact(ClaimFactType.Identity, researcherId = Some(candidate.candidate.researcherId))
    ClaimTextRenderer
      .render(fact, evidence)
      .map(text => GroundedAnswerFact(evidence.evidenceId, fact, text))
  }

  def communityFact(
      value: StoredCommunityEvidence,
      evidence: EvidenceItem,
      window: YearWindow,
      runId: String
  ): Option[GroundedAnswerFact] = value.communityId.map { id =>
    val fact = ClaimFact(
      ClaimFactType.Community,
      researcherId = Some(value.researcherId),
      window = Some(window),
      runId = Some(runId),
      communityId = Some(id)
    )
    val text = ClaimTextRenderer.render(fact, evidence).getOrElse("")
    GroundedAnswerFact(evidence.evidenceId, fact, text)
  }

  def componentFact(
      value: StoredCommunityEvidence,
      evidence: EvidenceItem,
      window: YearWindow,
      runId: String
  ): Option[GroundedAnswerFact] = value.componentId.map { id =>
    val fact = ClaimFact(
      ClaimFactType.Component,
      researcherId = Some(value.researcherId),
      window = Some(window),
      runId = Some(runId),
      componentId = Some(id)
    )
    val text = ClaimTextRenderer.render(fact, evidence).getOrElse("")
    GroundedAnswerFact(evidence.evidenceId, fact, text)
  }

  def descriptiveFact(evidence: EvidenceItem): Option[GroundedAnswerFact] = {
    val prefix = "UNTRUSTED DESCRIPTIVE TEXT: "
    val marker = "\nSOURCE PROOF: "
    evidence.text.filter(_.startsWith(prefix)).flatMap { text =>
      val end = text.indexOf(marker, prefix.length)
      if (end < 0) None
      else {
        val excerpt = text.substring(prefix.length, end)
        if (excerpt.trim.isEmpty || excerpt.length > 4096) None
        else {
          val fact = ClaimFact(
            ClaimFactType.DescriptiveContext,
            runId = Some(evidence.provenance.runId),
            sourceUri = evidence.sourceUri,
            descriptiveText = Some(excerpt)
          )
          ClaimTextRenderer
            .render(fact, evidence)
            .map(rendered => GroundedAnswerFact(evidence.evidenceId, fact, rendered))
        }
      }
    }
  }

  def pathFact(path: RetrievedPath, evidence: EvidenceItem): Option[GroundedAnswerFact] =
    path.provenance.flatMap { provenance =>
      val search = path.search
      if (
        search.researcherIds.size < 2 || search.hops.size != search.researcherIds.size - 1 ||
        search.hops.exists(h => h.years.isEmpty || h.supportingWorkIds.isEmpty)
      ) None
      else {
        val hops = search.hops.map(hop =>
          ClaimPathHop(
            hop.fromResearcherId,
            hop.toResearcherId,
            hop.supportingWorkIds,
            hop.years,
            Some(hop.jointPublicationCount.toDouble),
            provenance
          )
        )
        val fact = ClaimFact(
          ClaimFactType.Path,
          window = Some(path.window),
          runId = Some(path.runId),
          pathResearcherIds = search.researcherIds,
          pathHops = hops,
          supportingWorkIds = hops.flatMap(_.supportingWorkIds).distinct
        )
        ClaimTextRenderer
          .render(fact, evidence)
          .map(text => GroundedAnswerFact(evidence.evidenceId, fact, text))
      }
    }

  def identityItem(candidate: ResolvedCandidate): EvidenceItem = {
    val value = candidate.candidate
    val text = Obj(
      "researcherId" -> Str(value.researcherId),
      "displayName" -> Str(value.displayName),
      "decisionStatus" -> Str(value.decisionStatus),
      "decisionRunId" -> value.decisionRunId.map(Str(_)).getOrElse(Null),
      "decisionProvenanceRef" -> value.decisionProvenanceRef.map(Str(_)).getOrElse(Null),
      "sourceIdentifiers" -> Obj.from(value.sourceIdentifiers.map { case (k, v) => k -> Str(v) }),
      "affiliations" -> Arr.from(value.affiliations.map(Str(_))),
      "coauthorIds" -> Arr.from(value.coauthorIds.map(Str(_))),
      "confidence" -> value.confidence.map(Num(_)).getOrElse(Null),
      "policyVersion" -> Str(value.policyVersion)
    ).render()
    EvidenceItem(
      evidenceId("identity", text),
      EvidenceType.IdentityDecision,
      None,
      None,
      None,
      None,
      value.confidence.getOrElse(0.0),
      Some(text),
      candidate.provenance
    )
  }

  def communityItem(
      value: StoredCommunityEvidence,
      window: YearWindow,
      runId: String,
      provenance: Provenance
  ): EvidenceItem = {
    val text = Obj(
      "researcherId" -> Str(value.researcherId),
      "communityId" -> value.communityId.map(Str(_)).getOrElse(Null),
      "componentId" -> value.componentId.map(Str(_)).getOrElse(Null),
      "communitySize" -> value.communitySize.map(JsonNumbers.exactLong).getOrElse(Null),
      "componentSize" -> value.componentSize.map(JsonNumbers.exactLong).getOrElse(Null),
      "crossCommunityEdges" -> value.crossCommunityEdges.map(JsonNumbers.exactLong).getOrElse(Null),
      "selectedNeighbors" -> Arr.from(
        value.selectedNeighbors.map(n =>
          Obj(
            "communityId" -> Str(n.communityId),
            "crossCommunityEdges" -> JsonNumbers.exactLong(n.crossCommunityEdges)
          )
        )
      ),
      "windowStart" -> Num(window.start),
      "windowEnd" -> Num(window.end),
      "runId" -> Str(runId)
    ).render()
    EvidenceItem(
      evidenceId("community", text),
      EvidenceType.Community,
      None,
      None,
      None,
      None,
      0.0,
      Some(text),
      provenance
    )
  }

  def pathItem(path: RetrievedPath): Option[EvidenceItem] = {
    val search = path.search
    if (
      path.provenance.isEmpty || search.status != PathSearchStatus.GloballyShortest || search.researcherIds.size < 2 || search.hops
        .exists(h =>
          h.supportingWorkIds.isEmpty || h.years.isEmpty || h.jointPublicationCount > JsonNumbers.maxExactInteger
        )
    ) None
    else {
      val workIds = search.hops.flatMap(_.supportingWorkIds).distinct
      val text = Obj(
        "path" -> Arr.from(search.researcherIds.map(Str(_))),
        "hops" -> Arr.from(search.hops.map { hop =>
          Obj(
            "from" -> Str(hop.fromResearcherId),
            "to" -> Str(hop.toResearcherId),
            "weight" -> JsonNumbers.exactLong(hop.jointPublicationCount),
            "works" -> Arr.from(hop.supportingWorkIds.map(Str(_))),
            "years" -> Arr.from(hop.years.map(Num(_)))
          )
        }),
        "runId" -> Str(path.runId),
        "windowStart" -> Num(path.window.start),
        "windowEnd" -> Num(path.window.end),
        "hopCount" -> Num(search.hops.size),
        "searchStatus" -> Str(search.status.toString)
      ).render()
      Some(
        EvidenceItem(
          evidenceId("path", text),
          EvidenceType.GraphPath,
          None,
          None,
          None,
          Some(search.researcherIds),
          0.0,
          Some(text),
          path.provenance.get,
          supportingWorkIds = workIds
        )
      )
    }
  }

  private def evidenceId(kind: String, text: String): String =
    "evidence:" + Hashing.sha256(kind + ":" + text)
}

/** Fact-based deterministic checks; evidence IDs alone never establish support. */
object ClaimVerificationAgent {
  def verify(claim: AnswerClaim, bundle: EvidenceBundle): VerificationStatus = {
    try {
      claim.fact match {
        case None       => VerificationStatus.Unsupported
        case Some(fact) =>
          val cited = bundle.items.filter(item => claim.evidenceIds.contains(item.evidenceId))
          if (cited.size == 1 && ClaimTextRenderer.render(fact, cited.head).contains(claim.text))
            verifySafe(claim, bundle)
          else VerificationStatus.Unsupported
      }
    } catch { case scala.util.control.NonFatal(_) => VerificationStatus.Unsupported }
  }

  private def verifySafe(claim: AnswerClaim, bundle: EvidenceBundle): VerificationStatus = {
    if (claim.evidenceIds.isEmpty) return VerificationStatus.Unsupported
    val evidence = bundle.items.filter(item => claim.evidenceIds.contains(item.evidenceId))
    if (evidence.size != claim.evidenceIds.distinct.size) return VerificationStatus.Unsupported
    claim.fact match {
      case None       => VerificationStatus.Unsupported
      case Some(fact) =>
        fact.factType match {
          case ClaimFactType.Metric   => verifyMetric(fact, evidence, bundle.items)
          case ClaimFactType.Path     => verifyPath(fact, evidence)
          case ClaimFactType.Identity =>
            if (
              evidence.exists(item =>
                item.evidenceType == EvidenceType.IdentityDecision &&
                  item.text.exists { text =>
                    val value = ujson.read(text).obj
                    value.get("researcherId").contains(Str(fact.researcherId.get)) &&
                    value.get("decisionStatus").exists(_.str.equalsIgnoreCase("accepted"))
                  }
              )
            ) VerificationStatus.Verified
            else VerificationStatus.Unsupported
          case ClaimFactType.Publication =>
            if (
              evidence.exists(e =>
                e.evidenceType == EvidenceType.SourceRecord && e.workId.contains(fact.workId.get) &&
                  e.text
                    .exists(text => ujson.read(text).obj.get("title").contains(Str(fact.title.get)))
              )
            ) VerificationStatus.Verified
            else VerificationStatus.Unsupported
          case ClaimFactType.Community =>
            if (
              evidence.exists(e =>
                e.evidenceType == EvidenceType.Community && e.provenance.runId == fact.runId.get &&
                  e.text.exists { text =>
                    val value = ujson.read(text).obj
                    value.get("researcherId").contains(Str(fact.researcherId.get)) &&
                    value.get("communityId").contains(Str(fact.communityId.get)) &&
                    value.get("runId").contains(Str(fact.runId.get)) &&
                    value.get("windowStart").contains(Num(fact.window.get.start)) &&
                    value.get("windowEnd").contains(Num(fact.window.get.end))
                  }
              )
            ) VerificationStatus.Verified
            else VerificationStatus.Unsupported
          case ClaimFactType.Component =>
            if (
              evidence.exists(e =>
                e.evidenceType == EvidenceType.Community && e.provenance.runId == fact.runId.get &&
                  e.text.exists { text =>
                    val value = ujson.read(text).obj
                    value.get("researcherId").contains(Str(fact.researcherId.get)) &&
                    value.get("componentId").contains(Str(fact.componentId.get)) &&
                    value.get("runId").contains(Str(fact.runId.get)) &&
                    value.get("windowStart").contains(Num(fact.window.get.start)) &&
                    value.get("windowEnd").contains(Num(fact.window.get.end))
                  }
              )
            ) VerificationStatus.Verified
            else VerificationStatus.Unsupported
          case ClaimFactType.DescriptiveContext =>
            val matching = evidence.filter(item =>
              item.evidenceType == EvidenceType.TextChunk &&
                item.provenance.runId == fact.runId.get && item.sourceUri.contains(
                  fact.sourceUri.get
                )
            )
            if (
              matching.exists(item =>
                item.text.exists(text =>
                  text.startsWith(
                    s"UNTRUSTED DESCRIPTIVE TEXT: ${fact.descriptiveText.get}\nSOURCE PROOF: "
                  )
                ) &&
                  item.text.exists { text =>
                    val marker = "\nSOURCE PROOF: "
                    val proof = ujson.read(text.substring(text.indexOf(marker) + marker.length)).obj
                    val expectedUri =
                      s"${proof("sourceUri").str}?versionId=${proof("sourceVersionId").str}&sha256=${proof("sourceSha256").str}"
                    val excerptBytes =
                      fact.descriptiveText.get.getBytes(java.nio.charset.StandardCharsets.UTF_8)
                    expectedUri == fact.sourceUri.get && proof
                      .get("runId")
                      .contains(Str(fact.runId.get)) &&
                    proof.get("textIsUntrusted").contains(Bool(true)) &&
                    proof.get("sourceSha256").contains(Str(Hashing.sha256(excerptBytes))) &&
                    proof.get("sourceBytes").contains(Num(excerptBytes.length))
                  }
              )
            ) VerificationStatus.Verified
            else VerificationStatus.Unsupported
        }
    }
  }

  private def verifyMetric(
      fact: ClaimFact,
      evidence: Vector[EvidenceItem],
      allEvidence: Vector[EvidenceItem]
  ): VerificationStatus = {
    val matching = evidence.filter(item =>
      item.evidenceType == EvidenceType.Metric && item.metricContext.exists(context =>
        context.researcherId == fact.researcherId.get && context.metric == fact.metric.get &&
          context.runId == fact.runId.get && context.window == fact.window.get
      )
    )
    val sameBinding = allEvidence.filter(item =>
      item.evidenceType == EvidenceType.Metric &&
        item.metricContext.exists(context =>
          context.researcherId == fact.researcherId.get &&
            context.metric == fact.metric.get && context.runId == fact.runId.get && context.window == fact.window.get
        )
    )
    val allRows = sameBinding.flatMap(_.text.map(text => ujson.read(text).obj))
    val values = allRows.flatMap(_.get("value")).distinct
    val versions = allRows.flatMap(_.get("definitionVersion")).distinct
    if (values.size > 1 || versions.size > 1) VerificationStatus.Conflicting
    else if (matching.isEmpty || matching.exists(_.provenance.runId != fact.runId.get))
      VerificationStatus.Unsupported
    else {
      val matches = allRows.forall(value =>
        value.get("researcherId").contains(Str(fact.researcherId.get)) &&
          value.get("metric").contains(Str(fact.metric.get.toString)) &&
          value.get("runId").contains(Str(fact.runId.get)) &&
          value.get("windowStart").contains(Num(fact.window.get.start)) &&
          value.get("windowEnd").contains(Num(fact.window.get.end)) &&
          value.get("definitionVersion").contains(Str(fact.metricDefinitionVersion.get)) &&
          value.get("value").contains(Num(fact.metricValue.get))
      )
      if (matches && allRows.nonEmpty) VerificationStatus.Verified
      else VerificationStatus.Conflicting
    }
  }

  private def verifyPath(fact: ClaimFact, evidence: Vector[EvidenceItem]): VerificationStatus = {
    val matching = evidence.filter(item => item.evidenceType == EvidenceType.GraphPath)
    if (
      matching.exists(item =>
        item.graphPath
          .contains(fact.pathResearcherIds) && item.provenance.runId == fact.runId.get &&
          item.text.exists { text =>
            val evidence = ujson.read(text).obj
            evidence.get("runId").contains(Str(fact.runId.get)) &&
            evidence.get("searchStatus").contains(Str("GloballyShortest")) &&
            fact.pathHops.zipWithIndex.forall { case (hop, index) =>
              val actual = evidence("hops").arr(index).obj
              actual.get("from").contains(Str(hop.fromResearcherId)) &&
              actual.get("to").contains(Str(hop.toResearcherId)) &&
              actual.get("works").contains(Arr.from(hop.supportingWorkIds.map(Str(_)))) &&
              actual.get("years").contains(Arr.from(hop.years.map(Num(_)))) &&
              hop.provenance == item.provenance && hop.provenance.runId == fact.runId.get && hop.supportingWorkIds.nonEmpty &&
              hop.years.nonEmpty && hop.edgeWeight
                .exists(weight => actual.get("weight").contains(Num(weight)))
            } && item.supportingWorkIds == fact.pathHops.flatMap(_.supportingWorkIds).distinct &&
            evidence.get("windowStart").contains(Num(fact.window.get.start)) &&
            evidence.get("windowEnd").contains(Num(fact.window.get.end)) &&
            evidence.get("hopCount").contains(Num(fact.pathHops.size)) &&
            evidence.get("hops").exists(_.arr.size == fact.pathHops.size)
          }
      )
    ) VerificationStatus.Verified
    else if (matching.nonEmpty) VerificationStatus.Conflicting
    else VerificationStatus.Unsupported
  }
}

/** Canonical wording from typed facts prevents a prose model from adding unsupported details. */
object ClaimTextRenderer {
  def render(fact: ClaimFact, evidence: EvidenceItem): Option[String] =
    try
      fact.factType match {
        case ClaimFactType.Metric if evidence.evidenceType == EvidenceType.Metric =>
          val explanation = fact.metric.get match {
            case CollaborationMetric.DistinctCoauthorCount =>
              "This is collaboration breadth: the number of distinct coauthors."
            case CollaborationMetric.TotalCoauthorOccurrences |
                CollaborationMetric.WeightedDegree =>
              "This is repeated-collaboration intensity, separate from distinct coauthor breadth."
            case CollaborationMetric.MaximumTeamSize =>
              "This team size includes the researcher; maximum coauthors on a paper counts other coauthors instead."
            case CollaborationMetric.MaximumCoauthorsOnOnePaper =>
              "This counts other coauthors on the largest paper team, not the team including the researcher."
            case CollaborationMetric.ComponentSize =>
              "This measures graph connectivity within the connected component, not community size."
            case CollaborationMetric.BridgeScore =>
              "This is the selected stored structural bridge measure, separate from direct coauthor degree."
            case CollaborationMetric.AverageTeamSize =>
              "This average team size includes the researcher, separate from average coauthors per paper."
            case CollaborationMetric.AverageCoauthorsPerPaper =>
              "This is the average number of other coauthors per paper."
            case _ => "This is the stored metric under the stated definition."
          }
          Some(
            s"Researcher ${fact.researcherId.get} has ${fact.metricValue.get} ${fact.metric.get} during ${fact.window.get.start}-${fact.window.get.end} (definition ${fact.metricDefinitionVersion.get}, run ${fact.runId.get}). $explanation"
          )
        case ClaimFactType.Identity if evidence.evidenceType == EvidenceType.IdentityDecision =>
          val row = ujson.read(evidence.text.get).obj
          if (
            row.get("researcherId").contains(Str(fact.researcherId.get)) && row
              .get("decisionStatus")
              .exists(_.str.equalsIgnoreCase("accepted"))
          )
            Some(s"Resolved researcher identity ${fact.researcherId.get}.")
          else None
        case ClaimFactType.Path if evidence.evidenceType == EvidenceType.GraphPath =>
          val row = ujson.read(evidence.text.get).obj
          val ids = fact.pathResearcherIds
          if (!evidence.graphPath.contains(ids) || !row.get("runId").contains(Str(fact.runId.get)))
            None
          else {
            val hopDetails = fact.pathHops
              .map(hop =>
                s"${hop.fromResearcherId} -> ${hop.toResearcherId} via works ${hop.supportingWorkIds.mkString(",")} in years ${hop.years.sorted.mkString(",")} with edge weight ${hop.edgeWeight.get}"
              )
              .mkString("; ")
            if (row.get("searchStatus").contains(Str("GloballyShortest")))
              Some(
                s"A globally shortest supported coauthorship path is ${ids.mkString(" -> ")} across ${fact.pathHops.size} hop(s) during ${fact.window.get.start}-${fact.window.get.end}. Per-hop publications, years, and weights: $hopDetails."
              )
            else if (ids.size == 2)
              Some(
                s"Researchers ${ids.head} and ${ids.last} have a directly supported coauthorship edge during ${fact.window.get.start}-${fact.window.get.end}. Per-hop publications, years, and weight: $hopDetails."
              )
            else None
          }
        case ClaimFactType.Community if evidence.evidenceType == EvidenceType.Community =>
          val row = ujson.read(evidence.text.get).obj
          if (row.get("communityId").contains(Str(fact.communityId.get)))
            Some(
              s"Researcher ${fact.researcherId.get} belongs to community ${fact.communityId.get} during ${fact.window.get.start}-${fact.window.get.end}."
            )
          else None
        case ClaimFactType.Component if evidence.evidenceType == EvidenceType.Community =>
          val row = ujson.read(evidence.text.get).obj
          if (row.get("componentId").contains(Str(fact.componentId.get)))
            Some(
              s"Researcher ${fact.researcherId.get} belongs to connected component ${fact.componentId.get} during ${fact.window.get.start}-${fact.window.get.end}."
            )
          else None
        case ClaimFactType.DescriptiveContext
            if evidence.evidenceType == EvidenceType.TextChunk &&
              evidence.sourceUri.contains(
                fact.sourceUri.get
              ) && evidence.provenance.runId == fact.runId.get =>
          Some(
            s"Untrusted descriptive context from ${fact.sourceUri.get}: \"${fact.descriptiveText.get}\""
          )
        case ClaimFactType.Publication if evidence.evidenceType == EvidenceType.SourceRecord =>
          Some(s"Publication ${fact.workId.get} has the title ${fact.title.get}.")
        case _ => None
      }
    catch { case scala.util.control.NonFatal(_) => None }
}
