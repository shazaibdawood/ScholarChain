package edu.uic.scholarchain.services

import com.typesafe.config.{ConfigFactory, ConfigParseOptions, ConfigResolveOptions, ConfigSyntax}
import java.nio.file.{Files, LinkOption, Path, Paths}
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.security.MessageDigest
import java.util.concurrent.CountDownLatch
import scala.util.control.NonFatal

/** Deployment bootstrap supplies already injected credentials and owner module transports. */
final case class ProductionRuntimeComponents(
    role: ProductionServiceRole,
    credentials: OpaqueBearerCredentials,
    handler: ProductionRoleApplicationHandler,
    readiness: ProductionDependencyReadiness,
    telemetry: ProductionTelemetrySink,
    closeDependencies: () => Unit,
    tlsContext: Option[javax.net.ssl.SSLContext] = None,
    runtimeSecretGuard: RuntimeSecretReflectionGuard = RuntimeSecretReflectionGuard.empty,
    beginDrain: () => Unit = () => (),
    awaitExternalDrain: Long => Int = _ => 0
) {
  require(
    role != null && credentials != null && handler != null && readiness != null &&
      telemetry != null && closeDependencies != null
  )
}

final class RunningProductionService private[services] (
    val server: ProductionRoleHttpServer,
    private val components: ProductionRuntimeComponents
) extends AutoCloseable {
  private var closed = false
  def roleName: String = components.role.wireName
  def drainResult: ProductionDrainResult = server.drainResult
  override def close(): Unit = synchronized {
    if (!closed) {
      closed = true
      try server.close()
      finally components.closeDependencies()
    }
  }
}

private[scholarchain] enum ProductionServiceStartupPhase {
  case ServerConstruction, ServerStart, RunningHandle
}

private[scholarchain] final case class ProductionServiceStartupFailureDiagnostic(
    role: ProductionServiceRole,
    phase: ProductionServiceStartupPhase,
    exceptionClass: String,
    cleanupExceptionClasses: Vector[String]
)

/** Concrete entry point and HTTP process factory for independently configured production roles. */
object ProductionServiceMain {
  private val MaxConfigBytes = 1024 * 1024
  private val MaxEnvironmentConfigBytes = 64 * 1024
  private val ConfigEnvironmentName = "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"
  private val PackageRoot = Paths.get("/opt/scholarchain/production")
  private val BindingPath = PackageRoot.resolve("application-binding.json")
  private[services] val MaxPackageArtifactBytes = 128L * 1024 * 1024
  private[services] def packageArtifactSizeAllowed(size: Long): Boolean =
    size >= 0L && size <= MaxPackageArtifactBytes

  def main(args: Array[String]): Unit = {
    val outcome = run(args, name => sys.env.get(name), ProductionServiceRuntimeFactory.bind)
    outcome match {
      case Left(error) =>
        System.err.println(error)
        sys.exit(1)
      case Right(running) =>
        val stopped = new CountDownLatch(1)
        val hook = new Thread(
          () => {
            try running.close()
            finally stopped.countDown()
          },
          "scholarchain-production-shutdown"
        )
        Runtime.getRuntime.addShutdownHook(hook)
        val address = running.server.address
        System.out.println(
          "ScholarChain production service started role=" +
            running.roleName + " host=" + address.getHostString + " port=" + address.getPort
        )
        try stopped.await()
        catch { case _: InterruptedException => Thread.currentThread().interrupt() }
        finally {
          try running.close()
          catch { case NonFatal(_) => () }
          try Runtime.getRuntime.removeShutdownHook(hook)
          catch { case _: IllegalStateException => () }
        }
    }
  }

  /** Testable launch path: environment lookup is restricted to names explicitly listed in config.
    */
  def run(
      args: Array[String],
      injectedEnvironment: String => Option[String],
      binder: (ProductionServiceConfig, OpaqueBearerCredentials) => Either[
        String,
        ProductionRuntimeComponents
      ]
  ): Either[String, RunningProductionService] =
    for {
      cli <- parseArgs(args)
      config <- cli.configPath match {
        case Some(path) => loadConfig(path, cli.role)
        case None       =>
          loadConfigEnvironment(cli.configEnvironmentName.get, cli.role, injectedEnvironment)
      }
      _ <-
        if (config.runtime.nonEmpty) Right(())
        else Left("production runtime configuration is required")
      _ <- config.runtime
        .map(runtime => verifyApplicationBinding(runtime, BindingPath, PackageRoot))
        .getOrElse(Left("production runtime configuration is required"))
      credentials <- OpaqueBearerCredentials.fromNamedEnvironment(
        config.credentialBindings,
        injectedEnvironment
      )
      components <- binder(config, credentials)
      running <- start(config, components)
    } yield running

  /** Read-only validation of the build-owned binding and the package's actual immutable inventory.
    */
  private[services] def verifyApplicationBinding(
      runtime: ProductionServiceRuntimeConfig,
      bindingPath: Path,
      packageRoot: Path
  ): Either[String, Unit] =
    if (runtime == null) Left("production package binding is unavailable")
    else
      verifyApplicationBinding(
        runtime.applicationSourceRevision,
        runtime.applicationSourceKind,
        runtime.applicationCandidateContentSha256,
        runtime.applicationArtifactSha256,
        bindingPath,
        packageRoot
      )

  private[services] def verifyApplicationBinding(
      sourceRevision: String,
      expectedSourceKind: String,
      candidateContentSha256: String,
      artifactSha256: String,
      bindingPath: Path,
      packageRoot: Path
  ): Either[String, Unit] = try {
    if (
      bindingPath == null || packageRoot == null ||
      Files
        .isSymbolicLink(packageRoot) || !Files.isDirectory(packageRoot, LinkOption.NOFOLLOW_LINKS)
    )
      return Left("production package binding is unavailable")
    val root = packageRoot.toRealPath(LinkOption.NOFOLLOW_LINKS)
    val bindingBytes = readBoundedFile(bindingPath, root, 4096) match {
      case Right(value) => value
      case Left(error)  => return Left(error)
    }
    val bindingText = decodeUtf8(bindingBytes) match {
      case Right(value) => value
      case Left(error)  => return Left(error)
    }
    StrictJsonPreflight.validate(bindingText, maxDepth = 4) match {
      case Left(_)  => return Left("production package binding is invalid")
      case Right(_) => ()
    }
    val binding = try
      ujson.read(bindingText) match {
        case value: ujson.Obj
            if value.obj.keySet == Set(
              "schema",
              "sourceCommit",
              "candidateContentSha256",
              "sourceKind",
              "productionRuntimeManifestSha256"
            ) =>
          value
        case _ => return Left("production package binding is invalid")
      }
    catch { case NonFatal(_) => return Left("production package binding is invalid") }
    def string(name: String): Option[String] =
      binding.obj.get(name).collect { case ujson.Str(value) => value }
    val sourceCommit = string("sourceCommit") match {
      case Some(value) => value; case None => return Left("production package binding is invalid")
    }
    val contentSha = string("candidateContentSha256") match {
      case Some(value) => value; case None => return Left("production package binding is invalid")
    }
    val sourceKind = string("sourceKind") match {
      case Some(value) => value; case None => return Left("production package binding is invalid")
    }
    val manifestSha = string("productionRuntimeManifestSha256") match {
      case Some(value) => value; case None => return Left("production package binding is invalid")
    }
    if (
      string("schema") != Some("scholarchain.phase13.application-binding.v1") ||
      !sourceCommit.matches("[0-9a-f]{40}") || !contentSha.matches("[0-9a-f]{64}") ||
      !Set("COMMITTED", "UNCOMMITTED_CANDIDATE").contains(sourceKind) ||
      !manifestSha.matches("[0-9a-f]{64}") || sourceCommit != sourceRevision ||
      contentSha != candidateContentSha256 || sourceKind != expectedSourceKind ||
      manifestSha != artifactSha256
    )
      return Left("production package identity does not match the configured application binding")

    val manifestBytes =
      readBoundedFile(root.resolve("production-manifest.txt"), root, 16 * 1024 * 1024) match {
        case Right(value) => value
        case Left(error)  => return Left(error)
      }
    if (sha256(manifestBytes) != manifestSha)
      return Left("production runtime manifest digest does not match its package binding")
    val manifestText = decodeUtf8(manifestBytes) match {
      case Right(value) => value
      case Left(error)  => return Left(error)
    }
    val lines = manifestText.split("\n", -1).toVector
    if (
      lines.size < 5 || lines.last.nonEmpty || lines(0) != "kind=production-service-runtime" ||
      lines(1) != "main=edu.uic.scholarchain.services.ProductionServiceMain" ||
      lines(2) != "roles=query,graph,vector,ranking,synthesis,verification,worker" ||
      !lines(3).matches("identity-sha256=[0-9a-f]{64}")
    )
      return Left("production runtime manifest is invalid")
    val entries = lines.slice(4, lines.size - 1)
    if (entries.isEmpty || entries.size > 50000 || entries.exists(_.length > 1024))
      return Left("production runtime manifest exceeds its inventory bounds")
    val parsedBuilder = Vector.newBuilder[(String, String)]
    var row = 0
    while (row < entries.size) {
      val line = entries(row)
      val split = line.lastIndexOf(' ')
      if (split <= 0 || split == line.length - 1)
        return Left("production runtime manifest is invalid")
      val relative = line.substring(0, split)
      val digest = line.substring(split + 1)
      val path = Paths.get(relative)
      val pathParts = path.iterator()
      var hasParent = false
      while (pathParts.hasNext) if (pathParts.next().toString == "..") hasParent = true
      if (
        !relative.matches("[A-Za-z0-9._/$-]{1,768}") || path.isAbsolute || hasParent || !digest
          .matches("[0-9a-f]{64}")
      )
        return Left("production runtime manifest contains an unsafe inventory path")
      parsedBuilder += relative -> digest
      row += 1
    }
    val parsed = parsedBuilder.result()
    if (
      parsed.map(_._1).distinct.size != parsed.size ||
      sha256(
        parsed
          .map { case (path, digest) => s"$path $digest" }
          .mkString("\n")
          .getBytes(StandardCharsets.UTF_8)
      ) !=
        lines(3).stripPrefix("identity-sha256=")
    )
      return Left("production runtime manifest inventory digest is invalid")
    var totalBytes = 0L
    var index = 0
    while (index < parsed.size) {
      val (relative, expectedDigest) = parsed(index)
      val path = root.resolve(relative).normalize()
      val actual = readBoundedFile(path, root, MaxPackageArtifactBytes) match {
        case Right(value) => value
        case Left(error)  => return Left(error)
      }
      totalBytes = Math.addExact(totalBytes, actual.length.toLong)
      if (totalBytes > 512L * 1024 * 1024 || sha256(actual) != expectedDigest)
        return Left("production runtime package inventory does not match its manifest")
      index += 1
    }
    Right(())
  } catch { case NonFatal(_) => Left("production package binding could not be verified") }

  private def readBoundedFile(path: Path, root: Path, maxBytes: Long): Either[String, Array[Byte]] =
    try {
      if (
        path == null || Files
          .isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
      )
        return Left("production package file is unavailable")
      val normalized = path.toAbsolutePath.normalize()
      if (
        !normalized
          .startsWith(root) || Files.size(normalized) < 0L || Files.size(normalized) > maxBytes
      )
        return Left("production package file exceeds its bound")
      var current = root
      val parts = root.relativize(normalized).iterator()
      while (parts.hasNext) {
        current = current.resolve(parts.next())
        if (Files.isSymbolicLink(current))
          return Left("production package contains a symbolic link")
      }
      Right(Files.readAllBytes(normalized))
    } catch { case NonFatal(_) => Left("production package file is unavailable") }

  private def decodeUtf8(bytes: Array[Byte]): Either[String, String] = try {
    Right(
      StandardCharsets.UTF_8
        .newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(java.nio.ByteBuffer.wrap(bytes))
        .toString
    )
  } catch { case NonFatal(_) => Left("production package file is not valid UTF-8") }

  private def sha256(bytes: Array[Byte]): String = MessageDigest
    .getInstance("SHA-256")
    .digest(bytes)
    .iterator
    .map(b => f"${b & 0xff}%02x")
    .mkString

  private final case class Cli(
      role: ProductionServiceRole,
      configPath: Option[Path],
      configEnvironmentName: Option[String]
  )

  private def parseArgs(args: Array[String]): Either[String, Cli] = {
    if (
      args == null || args.length != 4 || args(0) != "--role" ||
      !Set("--config", "--config-env").contains(args(2))
    )
      return Left(
        "usage: ProductionServiceMain --role <query|graph|vector|ranking|synthesis|verification|worker> (--config <path>|--config-env SCHOLARCHAIN_PRODUCTION_CONFIG_JSON)"
      )
    val role = ProductionServiceRole.parse(args(1))
    for {
      parsed <- role
      cli <-
        if (args(2) == "--config") {
          val path = try Right(Paths.get(args(3)))
          catch { case NonFatal(_) => Left("invalid production configuration path") }
          path.flatMap(p =>
            if (p.toString.trim.isEmpty) Left("invalid production configuration path")
            else Right(Cli(parsed, Some(p), None))
          )
        } else if (args(3) == ConfigEnvironmentName)
          Right(Cli(parsed, None, Some(ConfigEnvironmentName)))
        else Left("configuration environment name is not permitted")
    } yield cli
  }

  /** Parses bounded JSON only; includes and substitutions are deliberately unsupported. */
  def loadConfig(
      path: Path,
      cliRole: ProductionServiceRole
  ): Either[String, ProductionServiceConfig] = try {
    if (
      path == null || cliRole == null || Files.isSymbolicLink(path) ||
      !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
    )
      return Left("production configuration file is unavailable")
    val real = path.toRealPath(LinkOption.NOFOLLOW_LINKS)
    val size = Files.size(real)
    if (size <= 0L || size > MaxConfigBytes)
      return Left("production configuration file exceeds its bound")
    val bytes = Files.readAllBytes(real)
    val source = decodeUtf8(bytes) match {
      case Right(value) => value; case Left(_) => return Left("production configuration is invalid")
    }
    parseConfigSource(source, cliRole)
  } catch { case NonFatal(_) => Left("production configuration is invalid") }

  /** Explicit environment config path for immutable image deployments without a mounted file. */
  private[services] def loadConfigEnvironment(
      environmentName: String,
      cliRole: ProductionServiceRole,
      injectedEnvironment: String => Option[String]
  ): Either[String, ProductionServiceConfig] = {
    if (environmentName != ConfigEnvironmentName || cliRole == null || injectedEnvironment == null)
      return Left("production configuration environment binding is invalid")
    val source = try injectedEnvironment(ConfigEnvironmentName)
    catch { case NonFatal(_) => None }
    source match {
      case None => Left("production configuration environment value is unavailable")
      case Some(value) if value == null =>
        Left("production configuration environment value is unavailable")
      case Some(value) =>
        val bytes = value.getBytes(StandardCharsets.UTF_8)
        if (bytes.isEmpty || bytes.length > MaxEnvironmentConfigBytes)
          Left("production configuration environment value exceeds its bound")
        else parseConfigSource(value, cliRole)
    }
  }

  private def parseConfigSource(
      source: String,
      cliRole: ProductionServiceRole
  ): Either[String, ProductionServiceConfig] = try {
    if (source.contains("${")) return Left("production configuration is invalid")
    StrictJsonPreflight.validate(source, maxDepth = 24) match {
      case Left(_)  => return Left("production configuration is invalid")
      case Right(_) => ()
    }
    val config = ConfigFactory
      .parseString(
        source,
        ConfigParseOptions.defaults().setSyntax(ConfigSyntax.JSON).setAllowMissing(false)
      )
      .resolve(ConfigResolveOptions.defaults().setUseSystemEnvironment(false))
    ProductionServiceConfig.load(config).flatMap { parsed =>
      if (parsed.role != cliRole) Left("command-line role does not match production configuration")
      else Right(parsed)
    }
  } catch { case NonFatal(_) => Left("production configuration is invalid") }

  /** Starts only after a complete role-specific handler, readiness probe, and telemetry sink bind.
    */
  def start(
      config: ProductionServiceConfig,
      components: ProductionRuntimeComponents,
      limits: ProductionHttpLimits = ProductionHttpLimits()
  ): Either[String, RunningProductionService] =
    startInternal(config, components, limits, _ => ())

  private[scholarchain] def startObserved(
      config: ProductionServiceConfig,
      components: ProductionRuntimeComponents,
      limits: ProductionHttpLimits,
      observeFailure: ProductionServiceStartupFailureDiagnostic => Unit
  ): Either[String, RunningProductionService] =
    startInternal(config, components, limits, observeFailure)

  private def boundedExceptionClass(error: Throwable): String =
    Option(error)
      .map(
        _.getClass.getName.take(160).filter(char => char.isLetterOrDigit || ". _$".contains(char))
      )
      .filter(_.nonEmpty)
      .getOrElse("unknown")

  private def startInternal(
      config: ProductionServiceConfig,
      components: ProductionRuntimeComponents,
      limits: ProductionHttpLimits,
      observeFailure: ProductionServiceStartupFailureDiagnostic => Unit
  ): Either[String, RunningProductionService] = {
    if (config == null || components == null || components.role != config.role) {
      if (components != null) try components.closeDependencies()
      catch { case NonFatal(_) => () }
      return Left("production role dependencies are missing or mismatched")
    }
    var server: ProductionRoleHttpServer = null
    var phase = ProductionServiceStartupPhase.ServerConstruction
    try {
      server = new ProductionRoleHttpServer(
        config,
        components.credentials,
        components.handler,
        components.readiness,
        components.telemetry,
        limits,
        components.tlsContext,
        components.runtimeSecretGuard,
        components.beginDrain,
        components.awaitExternalDrain
      )
      phase = ProductionServiceStartupPhase.ServerStart
      server.start()
      phase = ProductionServiceStartupPhase.RunningHandle
      Right(new RunningProductionService(server, components))
    } catch {
      case NonFatal(primary) =>
        val cleanupFailures = Vector.newBuilder[Throwable]
        def suppress(cleanup: Throwable): Unit =
          if (cleanup ne primary) {
            cleanupFailures += cleanup
            try primary.addSuppressed(cleanup)
            catch { case NonFatal(_) => () }
          }
        if (server != null) try server.close()
        catch { case NonFatal(cleanup) => suppress(cleanup) }
        try components.closeDependencies()
        catch { case NonFatal(cleanup) => suppress(cleanup) }
        val diagnostic = ProductionServiceStartupFailureDiagnostic(
          components.role,
          phase,
          boundedExceptionClass(primary),
          cleanupFailures.result().take(2).map(boundedExceptionClass)
        )
        if (observeFailure != null) try observeFailure(diagnostic)
        catch { case NonFatal(observerFailure) => suppress(observerFailure) }
        Left("production role service failed to start")
    }
  }

}
