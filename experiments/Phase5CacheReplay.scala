import edu.uic.scholarchain.entityresolution.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import upickle.default.*

/**
  * Experiment-only replay harness. It imports already validated response JSONL
  * into the public AdjudicationCache and invokes Resolver.resolve with the
  * frozen pair-source context. It performs no model or network calls.
  */
object Phase5CacheReplay:
  private def arg(args: Array[String], name: String): String =
    args.sliding(2, 1).collectFirst { case Array(`name`, value) => value }
      .getOrElse(throw IllegalArgumentException(s"missing $name"))

  def main(args: Array[String]): Unit =
    val pairMap = Path.of(arg(args, "--pair-map"))
    val requestsPath = Path.of(arg(args, "--requests"))
    val responsesPath = Path.of(arg(args, "--responses"))
    val output = Path.of(arg(args, "--output"))
    val runId = arg(args, "--run-id")
    val promptVersion = arg(args, "--prompt-version")
    val modelVersion = arg(args, "--model-version")
    val policy = ResolutionPolicy()
    require(!Files.exists(output), s"refusing to overwrite existing output: $output")
    val loaded = PairSourceMap.load(pairMap, runId) match
      case Right(value) => value
      case Left(error)  => throw IllegalArgumentException(error)
    val requests = Files.readAllLines(requestsPath, StandardCharsets.UTF_8).asScala
      .filter(_.trim.nonEmpty).map(json => read[AdjudicationRequest](json)).toVector
    val responseJson = Files.readAllLines(responsesPath, StandardCharsets.UTF_8).asScala
      .filter(_.trim.nonEmpty).toVector
    require(requests.size == responseJson.size && requests.size <= 3, "bounded request/response mismatch")
    val cache = AdjudicationCache.empty
    requests.zip(responseJson).foreach { case (request, json) =>
      val candidate = loaded.records.find(_.candidate.candidateId == request.candidateId)
        .map(_.candidate).getOrElse(throw IllegalArgumentException("foreign candidate ID"))
      val recomputed = FeatureEngineering.fromContext(candidate, loaded.context)
      val recomputedRequest = Adjudication.requestFor(candidate.copy(features = recomputed.values), Some(loaded.context))
      require(
        Adjudication.canonicalRequestHash(request) == Adjudication.canonicalRequestHash(recomputedRequest),
        s"request hash mismatch for ${request.candidateId}"
      )
      Adjudication.parseAndValidate(request, json) match
        case Left(error) => throw IllegalArgumentException(s"invalid response: $error")
        case Right(valid) =>
          cache.put(CachedAdjudication(
            AdjudicationCacheKey(Adjudication.canonicalRequestHash(request), promptVersion, modelVersion, policy.version),
            valid,
            "real-subscription-response-replay"
          ))
    }
    val batch = Resolver.resolve(
      loaded.records.map(_.candidate),
      ResolutionContext(policy = policy, runId = runId, promptVersion = promptVersion,
        modelVersion = modelVersion, cache = cache, sourceContext = Some(loaded.context))
    )
    Files.writeString(output, write(batch), StandardCharsets.UTF_8)
