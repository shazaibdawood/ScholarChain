package edu.uic.scholarchain.services

/** Trusted same-machine link destinations for independently hosted service roles. */
private[services] final class ServiceLinkBases private (
    role: String,
    jobsBaseUrl: String,
    evidenceBaseUrl: String,
    explainBaseUrl: String
) {
  def this(role: String, config: ServiceConfig) =
    this(role, config.jobsBaseUrl, config.evidenceBaseUrl, config.explainBaseUrl)

  private val jobsRequired = role == "query"
  private val evidenceRequired = role == "query" || role == "jobs"
  private val explainRequired = role == "query" || role == "jobs"

  val ready: Boolean =
    (!jobsRequired || jobsBaseUrl.nonEmpty) &&
      (!evidenceRequired || evidenceBaseUrl.nonEmpty) &&
      (!explainRequired || explainBaseUrl.nonEmpty)

  def jobs(path: String): String = append(jobsBaseUrl, path)
  def evidence(path: String): String = append(evidenceBaseUrl, path)
  def explain(path: String): String = append(explainBaseUrl, path)

  def missingLinksFor(method: String, path: String): Boolean = role match {
    case "query" =>
      method == "POST" && path == "/v1/query" ||
      method == "GET" && path.startsWith("/v1/query-results/")
    case "jobs" =>
      method == "GET" && (
        path.startsWith("/v1/query-results/") ||
          path.startsWith("/v1/jobs/") && path.endsWith("/result")
      )
    case _ => false
  }

  private def append(base: String, path: String): String =
    if (base.isEmpty) path else base + path
}

private[services] object ServiceLinkBases {
  val sameProcess: ServiceLinkBases = new ServiceLinkBases("all", "", "", "")
}
