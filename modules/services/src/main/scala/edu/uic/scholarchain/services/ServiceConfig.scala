package edu.uic.scholarchain.services

import com.typesafe.config.{Config, ConfigFactory}
import java.net.{InetAddress, InetSocketAddress, URI}
import java.nio.file.{Path, Paths}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

final case class ServiceConfig(
    bindHost: String,
    port: Int,
    requestDeadlineMillis: Int,
    maxBodyBytes: Int,
    maxHeaderBytes: Int,
    workerThreads: Int,
    workerQueueCapacity: Int,
    maxConcurrentWorkflows: Int,
    syncDeadlineMillis: Int,
    asyncJobDeadlineMillis: Int,
    dependencyDeadlineMillis: Int,
    maxReadAttempts: Int,
    breakerFailureThreshold: Int,
    breakerOpenMillis: Int,
    jobRetentionMillis: Long,
    maxResponseBytes: Int,
    dataDirectory: Path,
    mode: String,
    authMode: String,
    localPrincipalId: String,
    readinessEnabled: Boolean,
    jobsBaseUrl: String = "",
    evidenceBaseUrl: String = "",
    explainBaseUrl: String = ""
) {
  require(port >= 0 && port <= 65535)
  require(requestDeadlineMillis >= 100 && requestDeadlineMillis <= 120000)
  require(maxBodyBytes >= 1024 && maxBodyBytes <= 1024 * 1024)
  require(maxHeaderBytes >= 1024 && maxHeaderBytes <= 64 * 1024)
  require(workerThreads >= 1 && workerThreads <= 128)
  require(workerQueueCapacity >= 1 && workerQueueCapacity <= 10000)
  require(maxConcurrentWorkflows >= 1 && maxConcurrentWorkflows <= workerThreads)
  require(syncDeadlineMillis >= 100 && syncDeadlineMillis <= requestDeadlineMillis)
  require(asyncJobDeadlineMillis >= 100 && asyncJobDeadlineMillis <= 120000)
  require(dependencyDeadlineMillis >= 50 && dependencyDeadlineMillis <= requestDeadlineMillis)
  require(maxReadAttempts >= 1 && maxReadAttempts <= 2)
  require(breakerFailureThreshold >= 1 && breakerFailureThreshold <= 10)
  require(breakerOpenMillis >= 100 && breakerOpenMillis <= 60000)
  require(jobRetentionMillis >= 60000 && jobRetentionMillis <= 7L * 24 * 60 * 60 * 1000)
  require(maxResponseBytes >= 1024 && maxResponseBytes <= 4 * 1024 * 1024)
  require(authMode == "local-bearer" || authMode == "external")
  require(mode == "production" || mode == "local-fixture")
  require(mode != "local-fixture" || authMode == "local-bearer")
  require(localPrincipalId.matches("[A-Za-z0-9._:-]{1,128}"))
  require(ServiceConfig.isLoopback(bindHost), "service must bind to a loopback address")
  require(
    Vector(jobsBaseUrl, evidenceBaseUrl, explainBaseUrl).forall(ServiceConfig.isValidLinkBase)
  )
}

object ServiceConfig {
  private val Prefix = "scholarchain.service."

  /** Loads only service settings; missing values use deliberately small local defaults. */
  def load(config: Config = ConfigFactory.load()): Either[String, ServiceConfig] = try {
    val allowed = Set(
      "bindHost",
      "port",
      "requestDeadlineMillis",
      "maxBodyBytes",
      "maxHeaderBytes",
      "workerThreads",
      "workerQueueCapacity",
      "maxConcurrentWorkflows",
      "syncDeadlineMillis",
      "asyncJobDeadlineMillis",
      "dependencyDeadlineMillis",
      "maxReadAttempts",
      "breakerFailureThreshold",
      "breakerOpenMillis",
      "jobRetentionMillis",
      "maxResponseBytes",
      "dataDirectory",
      "mode",
      "authMode",
      "localPrincipalId",
      "readinessEnabled",
      "jobsBaseUrl",
      "evidenceBaseUrl",
      "explainBaseUrl"
    )
    if (config.hasPath("scholarchain.service")) {
      val unknown =
        config.getConfig("scholarchain.service").root().keySet().asScala.toSet.diff(allowed)
      if (unknown.nonEmpty) return Left("invalid service configuration")
    }
    def int(name: String, default: Int): Int = get(config, name).fold(default)(config.getInt)
    def long(name: String, default: Long): Long = get(config, name).fold(default)(config.getLong)
    def string(name: String, default: String): String =
      get(config, name).fold(default)(config.getString)
    def bool(name: String, default: Boolean): Boolean =
      get(config, name).fold(default)(config.getBoolean)
    val result = ServiceConfig(
      bindHost = string("bindHost", "127.0.0.1"),
      port = int("port", 8080),
      requestDeadlineMillis = int("requestDeadlineMillis", 15000),
      maxBodyBytes = int("maxBodyBytes", 65536),
      maxHeaderBytes = int("maxHeaderBytes", 16384),
      workerThreads = int("workerThreads", 16),
      workerQueueCapacity = int("workerQueueCapacity", 128),
      maxConcurrentWorkflows = int("maxConcurrentWorkflows", 4),
      syncDeadlineMillis = int("syncDeadlineMillis", 10000),
      asyncJobDeadlineMillis = int("asyncJobDeadlineMillis", 120000),
      dependencyDeadlineMillis = int("dependencyDeadlineMillis", 2000),
      maxReadAttempts = int("maxReadAttempts", 2),
      breakerFailureThreshold = int("breakerFailureThreshold", 3),
      breakerOpenMillis = int("breakerOpenMillis", 5000),
      jobRetentionMillis = long("jobRetentionMillis", 24L * 60 * 60 * 1000),
      maxResponseBytes = int("maxResponseBytes", 512 * 1024),
      dataDirectory = Paths.get(string("dataDirectory", "target/phase10-runtime")),
      mode = string("mode", "production"),
      authMode = string("authMode", "external"),
      localPrincipalId = string("localPrincipalId", "local-user"),
      readinessEnabled = bool("readinessEnabled", true),
      jobsBaseUrl = string("jobsBaseUrl", ""),
      evidenceBaseUrl = string("evidenceBaseUrl", ""),
      explainBaseUrl = string("explainBaseUrl", "")
    )
    Right(result)
  } catch {
    case NonFatal(_) => Left("invalid service configuration")
  }

  private def get(config: Config, name: String): Option[String] =
    Option.when(config.hasPath(Prefix + name))(Prefix + name)

  private[services] def isLoopback(host: String): Boolean = try {
    val value = Option(host).getOrElse("").trim.toLowerCase(java.util.Locale.ROOT)
    if (value == "localhost" || value == "::1" || value == "[::1]") true
    else
      value.split("\\.", -1) match {
        case parts if parts.length == 4 && parts.head == "127" =>
          parts.forall(part =>
            part.nonEmpty && part.forall(_.isDigit) && part.toIntOption
              .exists(n => n >= 0 && n <= 255)
          )
        case _ => false
      }
  } catch { case NonFatal(_) => false }

  private[services] def isValidLinkBase(value: String): Boolean =
    if (value == null || value.isEmpty) true
    else
      try {
        val uri = URI.create(value)
        uri.getScheme != null && uri.getScheme.equalsIgnoreCase("http") &&
        uri.getRawUserInfo == null && uri.getHost != null &&
        !uri.getHost.equalsIgnoreCase("localhost") && isLoopback(uri.getHost) &&
        uri.getPort >= 1 && uri.getPort <= 65535 &&
        Option(uri.getRawPath).forall(_.isEmpty) && uri.getRawQuery == null &&
        uri.getRawFragment == null
      } catch { case NonFatal(_) => false }

  private[services] def bindAddress(host: String, port: Int): InetSocketAddress = {
    val value = host.trim.toLowerCase(java.util.Locale.ROOT)
    if (value == "localhost") new InetSocketAddress(InetAddress.getLoopbackAddress, port)
    else if (value == "::1" || value == "[::1]")
      new InetSocketAddress(InetAddress.getByAddress(Array.fill[Byte](15)(0) :+ 1.toByte), port)
    else {
      val octets = value.split("\\.").map(_.toInt.toByte)
      new InetSocketAddress(InetAddress.getByAddress(octets), port)
    }
  }
}
