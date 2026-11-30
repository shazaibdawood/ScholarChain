package edu.uic.scholarchain.storage

import java.nio.charset.StandardCharsets
import ujson.*

/** Repository-owned deterministic synthetic fixture. It has no read path to producer fixtures. */
private[storage] object SyntheticStoragePlan {
  def build(scope: AwsContractScope): PreparedStorageLoad = {
    val digest = Hashing.sha256("scholarchain-phase7-synthetic-storage-contract-v1")
    val run = RunProvenance(
      scope.runIdPrefix,
      "synthetic-only-phase7-contract-v1",
      "synthetic-policy-v1",
      Some("2020-2024"),
      Some(2020),
      Some(2024),
      digest,
      Hashing.sha256("synthetic-identity-resolution-v1"),
      Hashing.sha256("synthetic-policy-hash-v1"),
      Hashing.sha256("synthetic-code-hash-v1"),
      Hashing.sha256("synthetic-build-hash-v1")
    )
    val a = "researcher:synthetic:phase7:a"
    val b = "researcher:synthetic:phase7:b"
    val work = "work:synthetic:phase7:one"
    val vertices = Vector(
      GraphVertex(a, "Researcher", Map("displayName" -> Str("Synthetic A")), Some(run)),
      GraphVertex(b, "Researcher", Map("displayName" -> Str("Synthetic B")), Some(run)),
      GraphVertex(work, "Work", Map("title" -> Str("Synthetic Work")), Some(run))
    )
    val edge = GraphEdge(
      id = s"coauthor:${Hashing.sha256(s"$a|$b|${run.runId}")}",
      from = a,
      to = b,
      relation = GraphRelation.CoauthoredWith,
      properties = Map(
        "jointPublicationCount" -> Num(1),
        "firstCollaborationYear" -> Num(2022),
        "lastCollaborationYear" -> Num(2022),
        "windowLabel" -> Str("2020-2024"),
        "supportingWorkPointer" -> Str("synthetic-evidence:phase7:one"),
        "supportingEvidenceIds" -> Arr("synthetic-evidence:phase7:one")
      ),
      supportingWorkIds = Vector(work),
      provenance = Some(run)
    )
    val vertexCsv = NeptuneCsv.vertices(vertices, rowCap = 10, byteCap = 1024 * 1024)
    val edgeCsv = NeptuneCsv.edges(
      Vector(edge),
      vertices.map(_.elementId).toSet,
      Set(work),
      rowCap = 10,
      byteCap = 1024 * 1024
    )
    val semanticBytes = "Synthetic semantic summary for storage contract only."
      .getBytes(StandardCharsets.UTF_8)
    val textKey = VersionedObjectKey(
      S3Prefix.SemanticContext,
      "synthetic-summary",
      run.runId,
      "summary.txt"
    )
    val text = VectorTextCandidate(
      RequiredVectorIndexes.names.head,
      a,
      Hashing.sha256(semanticBytes),
      textKey,
      semanticBytes,
      "synthetic-contract",
      "researcher",
      run.windowLabel,
      run.windowStart,
      run.windowEnd,
      run
    )
    val artifactBytes = AwsHttpEncoding.jsonBody(
      Obj("schemaVersion" -> "synthetic-storage-contract.v1", "runId" -> run.runId)
    )
    val candidate = S3ArtifactCandidate(
      VersionedObjectKey(S3Prefix.Raw, "synthetic-contract", run.runId, "fixture.json"),
      artifactBytes,
      "synthetic-contract-fixture",
      1L
    )
    val ddbItems = DdbPayloadExamples.validFive(run)
    val preserved = (0 until 33).map { index =>
      (s"synthetic-destination-$index", s"synthetic-relation-$index") -> 0L
    }.toMap
    PreparedStorageLoad(
      run,
      Vector(candidate),
      vertices,
      Vector(edge),
      ddbItems,
      Vector(text),
      preserved,
      Map("synthetic_relation" -> Vector(Obj("id" -> "synthetic"))),
      Vector.empty,
      0,
      vertexCsv,
      edgeCsv
    )
  }
}
