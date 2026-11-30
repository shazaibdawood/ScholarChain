package edu.uic.scholarchain.entityresolution

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import upickle.default.*

/** Bounded request export and response validation for an externally curated subscription run. */
object AdjudicationLocalCli {
  private def arg(args: Array[String], name: String): Option[String] =
    args.sliding(2, 1).collectFirst { case Array(`name`, value) => value }
  private def refuse(path: Path): Unit =
    require(!Files.exists(path), s"refusing to overwrite existing output: $path")
  private def writeJsonLines(path: Path, values: Seq[String]): Unit = {
    refuse(path); Files.write(path, values.asJava, StandardCharsets.UTF_8)
  }

  def main(args: Array[String]): Unit = {
    (arg(args, "--adjudication-export"), arg(args, "--input")) match {
      case (Some(out), Some(input)) =>
        exportRequests(
          Path.of(input),
          Path.of(out),
          arg(args, "--run-id").getOrElse(edu.uic.scholarchain.core.Identifiers.run()),
          arg(args, "--max-cases").flatMap(v => scala.util.Try(v.toInt).toOption).getOrElse(3)
        )
      case (Some(out), None) if arg(args, "--pair-map").nonEmpty =>
        exportPairRequests(
          Path.of(arg(args, "--pair-map").get),
          Path.of(out),
          arg(args, "--run-id").getOrElse(edu.uic.scholarchain.core.Identifiers.run()),
          arg(args, "--max-cases").flatMap(v => scala.util.Try(v.toInt).toOption).getOrElse(3)
        )
      case _ => validateResponses(args)
    }
  }

  private def exportPairRequests(
      pairMap: Path,
      output: Path,
      runId: String,
      maxCases: Int
  ): Unit = {
    val loaded = PairSourceMap.load(pairMap, runId) match {
      case Right(v) => v; case Left(e) => throw IllegalArgumentException(e)
    }
    val policy = ResolutionPolicy()
    val selected = loaded.records
      .flatMap { record =>
        val fv = FeatureEngineering.fromContext(record.candidate, loaded.context)
        if (Adjudication.eligible(fv, policy)) Some(record.candidate.copy(features = fv.values))
        else None
      }
      .groupBy(c => (c.entityType, Normalization.pair(c.sourceRef, c.targetRef)))
      .values
      .map(_.head)
      .toVector
      .sortBy(_.candidateId)
      .take(maxCases)
    writeJsonLines(
      output,
      selected.map(c => write(Adjudication.requestFor(c, Some(loaded.context))))
    )
  }

  private def exportRequests(input: Path, output: Path, runId: String, maxCases: Int): Unit = {
    val loaded = Phase4Loader.loadArtifacts(Seq(input)) match {
      case Right(v) => v; case Left(e) => throw IllegalArgumentException(e)
    }
    val ctx = Phase4Loader.typedContext(loaded) match {
      case Right(v) => v; case Left(e) => throw IllegalArgumentException(e)
    }
    val policy = ResolutionPolicy()
    val selected = loaded.candidates
      .flatMap { c =>
        val fv = FeatureEngineering.fromContext(c, ctx)
        if (Adjudication.eligible(fv, policy)) Some(c) else None
      }
      .groupBy(c => (c.entityType, Normalization.pair(c.sourceRef, c.targetRef)))
      .values
      .map(_.head)
      .toVector
      .sortBy(_.candidateId)
      .take(maxCases)
    val requests = selected.map { c =>
      val fv = FeatureEngineering.fromContext(c, ctx)
      Adjudication.requestFor(c.copy(features = fv.values), Some(ctx))
    }
    writeJsonLines(output, requests.map(write(_)))
  }

  private def validateResponses(args: Array[String]): Unit = {
    val requestsPath = arg(args, "--requests")
      .map(x => Path.of(x))
      .getOrElse(throw IllegalArgumentException("--requests required"))
    val responsesPath = arg(args, "--responses")
      .map(x => Path.of(x))
      .getOrElse(throw IllegalArgumentException("--responses required"))
    val out = arg(args, "--provenance-out")
      .map(x => Path.of(x))
      .getOrElse(throw IllegalArgumentException("--provenance-out required"))
    val requests = Files
      .readAllLines(requestsPath, StandardCharsets.UTF_8)
      .asScala
      .filter(_.trim.nonEmpty)
      .map(json => read[AdjudicationRequest](json))
      .toVector
    val responses = Files
      .readAllLines(responsesPath, StandardCharsets.UTF_8)
      .asScala
      .filter(_.trim.nonEmpty)
      .toVector
    require(requests.size == responses.size, "request/response count mismatch")
    val promptVersion = arg(args, "--prompt-version").getOrElse("none")
    val modelVersion = arg(args, "--model-version").getOrElse("none")
    val policyVersion = arg(args, "--policy-version").getOrElse("phase5-provisional-v4")
    val maxResponseBytes = arg(args, "--max-response-bytes").map(_.toInt).getOrElse(16384)
    require(
      maxResponseBytes > 0 && maxResponseBytes <= 16384,
      "--max-response-bytes must be between 1 and 16384"
    )
    val cached = arg(args, "--cache-in").toVector
      .flatMap(p =>
        Files
          .readAllLines(Path.of(p), StandardCharsets.UTF_8)
          .asScala
          .filter(_.trim.nonEmpty)
          .map(json => read[CachedAdjudication](json))
      )
      .map(x =>
        (x.key.inputHash, x.key.promptVersion, x.key.modelVersion, x.key.policyVersion) -> x
      )
      .toMap
    val records = requests.zip(responses).map { case (request, json) =>
      val parsed = Adjudication.parseAndValidate(request, json, maxResponseBytes)
      val status = cached
        .get(
          (Adjudication.canonicalRequestHash(request), promptVersion, modelVersion, policyVersion)
        )
        .flatMap(x => Adjudication.validate(request, x.response, maxResponseBytes).toOption) match {
        case Some(_) => "cache-hit";
        case None    =>
          parsed match { case Right(_) => "valid"; case Left(error) => s"invalid:$error" }
      }
      ujson
        .Obj(
          "candidateId" -> request.candidateId,
          "requestHash" -> Adjudication.canonicalRequestHash(request),
          "status" -> status
        )
        .render()
    }
    require(
      records.forall(x =>
        x.contains("\"status\":\"valid\"") || x.contains("\"status\":\"cache-hit\"")
      ),
      "one or more adjudication responses failed validation"
    )
    writeJsonLines(out, records)
    arg(args, "--cache-out").foreach { p =>
      val entries = requests.zip(responses).flatMap { case (request, json) =>
        Adjudication
          .parseAndValidate(request, json, maxResponseBytes)
          .toOption
          .map(r =>
            write(
              CachedAdjudication(
                AdjudicationCacheKey(
                  Adjudication.canonicalRequestHash(request),
                  promptVersion,
                  modelVersion,
                  policyVersion
                ),
                r,
                "validated-local-response"
              )
            )
          )
      }
      writeJsonLines(Path.of(p), entries)
    }
  }
}
