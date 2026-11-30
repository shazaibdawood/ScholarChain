package edu.uic.scholarchain.storage

import scala.collection.mutable
import scala.util.control.NonFatal

/** Lossless deterministic partitioning for the canonical renderer's per-folder hard limits. */
private[storage] object NeptuneStorageBatchPlanner {
  final case class Limits(maxVertices: Int, maxEdges: Int, maxBatches: Int) {
    require(maxVertices > 0 && maxVertices <= NeptuneCsv.maxVertices)
    require(maxEdges > 0 && maxEdges <= NeptuneCsv.maxEdges)
    require(maxBatches > 0 && maxBatches <= 256)
  }

  def partition(
      prepared: PreparedStorageLoad,
      bucketName: String,
      limits: Limits
  ): Vector[PreparedStorageLoad] = {
    val vertices = prepared.neptuneVertices.map(v => v.elementId -> v).toMap
    require(
      vertices.size == prepared.neptuneVertices.size,
      "canonical graph has duplicate vertex IDs"
    )
    require(
      prepared.neptuneEdges.map(_.id).distinct.size == prepared.neptuneEdges.size,
      "canonical graph has duplicate edge IDs"
    )

    def closure(edge: GraphEdge): Set[String] = {
      val ids = Set(edge.from, edge.to) ++ edge.supportingWorkIds
      require(
        ids.forall(vertices.contains),
        s"edge ${edge.id} refers to an absent canonical vertex"
      )
      ids
    }
    def candidate(edges: Vector[GraphEdge], ids: Set[String]): PreparedStorageLoad = {
      val result = prepared.copy(
        neptuneVertices = ids.toVector.sorted.map(vertices),
        neptuneEdges = edges,
        neptuneVertexCsv = "",
        neptuneEdgeCsv = ""
      )
      NeptuneCsvLoadArtifacts.renderExpected(result, bucketName)
      result
    }
    def splitToFit(edges: Vector[GraphEdge], ids: Set[String]): Vector[PreparedStorageLoad] =
      try Vector(candidate(edges, ids))
      catch {
        case NonFatal(error) if edges.isEmpty && ids.size > 1 =>
          val ordered = ids.toVector.sorted
          val middle = ordered.size / 2
          splitToFit(Vector.empty, ordered.take(middle).toSet) ++
            splitToFit(Vector.empty, ordered.drop(middle).toSet)
        case NonFatal(error) if edges.size > 1 =>
          val middle = edges.size / 2
          val left = edges.take(middle)
          val right = edges.drop(middle)
          val leftIds = left.flatMap(closure).toSet
          val rightIds = right.flatMap(closure).toSet
          splitToFit(left, leftIds) ++ splitToFit(right, rightIds)
        case NonFatal(error) =>
          throw StorageFailure(
            "UnbatchableCanonicalGraphRow",
            s"one canonical graph row cannot fit existing CSV limits: ${error.getMessage}",
            false
          )
      }

    val packed = mutable.ArrayBuffer.empty[(Vector[GraphEdge], Set[String])]
    var currentEdges = Vector.empty[GraphEdge]
    var currentIds = Set.empty[String]
    prepared.neptuneEdges.foreach { edge =>
      val edgeIds = closure(edge)
      require(
        edgeIds.size <= limits.maxVertices,
        s"one edge closure exceeds the bounded vertex batch size: ${edge.id}"
      )
      val nextIds = currentIds ++ edgeIds
      if (
        currentEdges.nonEmpty &&
        (currentEdges.size >= limits.maxEdges || nextIds.size > limits.maxVertices)
      ) {
        packed += currentEdges -> currentIds
        currentEdges = Vector.empty
        currentIds = Set.empty
      }
      currentEdges :+= edge
      currentIds ++= edgeIds
    }
    if (currentEdges.nonEmpty) packed += currentEdges -> currentIds

    val edgeBatches = packed.toVector.flatMap { case (edges, ids) => splitToFit(edges, ids) }
    val covered = edgeBatches.flatMap(_.neptuneVertices.map(_.elementId)).toSet
    val isolated = prepared.neptuneVertices.filterNot(v => covered(v.elementId)).sortBy(_.elementId)
    val isolatedBatches = isolated.grouped(limits.maxVertices).toVector.flatMap { group =>
      splitToFit(Vector.empty, group.map(_.elementId).toSet)
    }
    val batches = edgeBatches ++ isolatedBatches
    require(batches.nonEmpty, "canonical graph partition unexpectedly produced no batches")
    require(batches.size <= limits.maxBatches, "canonical graph exceeds the bounded batch count")
    val edgeCoverage = batches.flatMap(_.neptuneEdges.map(_.id))
    require(
      edgeCoverage.size == prepared.neptuneEdges.size && edgeCoverage.toSet == prepared.neptuneEdges
        .map(_.id)
        .toSet,
      "canonical graph partition omitted or duplicated edges"
    )
    val vertexCoverage = batches.flatMap(_.neptuneVertices.map(_.elementId)).toSet
    require(vertexCoverage == vertices.keySet, "canonical graph partition omitted vertices")
    batches
  }
}
