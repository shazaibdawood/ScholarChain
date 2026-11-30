package edu.uic.scholarchain.services

import java.nio.file.{Path, Paths}
import java.util.concurrent.CountDownLatch
import scala.util.control.NonFatal

/** Independently runnable loopback Phase 10 composition. Fixture mode is opt-in and synthetic. */
object LocalServiceMain {
  private final case class Options(
      role: String,
      mode: String,
      host: String,
      port: Int,
      dataDirectory: Path,
      jobsBaseUrl: Option[String],
      evidenceBaseUrl: Option[String],
      explainBaseUrl: Option[String],
      maxDurationSeconds: Option[Long]
  )

  def main(args: Array[String]): Unit = {
    parse(args) match {
      case Left(error) =>
        System.err.println(error)
        System.err.println(usage)
        sys.exit(2)
      case Right(options) =>
        run(options) match {
          case Left(error) => System.err.println(error); sys.exit(1)
          case Right(_)    => ()
        }
    }
  }

  private def run(options: Options): Either[String, Unit] = {
    if (options.mode != "local-fixture")
      return Left(
        "service mode must be explicitly set to local-fixture; production mode is not configured"
      )
    if (!Set("all", "query", "jobs", "evidence", "graph", "explain").contains(options.role))
      return Left("unsupported service role")
    if (!ServiceConfig.isLoopback(options.host))
      return Left("service host must resolve to loopback")
    val tokenVariable = "SCHOLARCHAIN_LOCAL_BEARER_TOKEN"
    val tokenBytes =
      sys.env.get(tokenVariable).map(_.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
    if (!tokenBytes.exists(bytes => bytes >= 32 && bytes <= 4089))
      return Left(s"$tokenVariable must contain 32 to 4089 UTF-8 bytes")
    val authenticator = LocalBearerAuthenticator.fromEnvironment(
      tokenVariable,
      "local-user",
      Set("query:write", "query:read", "graph:read", "metrics:read")
    ) match {
      case Left(error)  => return Left(error)
      case Right(value) => value
    }
    val baseConfig = ServiceConfig.load() match {
      case Left(error)  => return Left(error)
      case Right(value) => value
    }
    try {
      val config = baseConfig.copy(
        bindHost = options.host,
        port = options.port,
        dataDirectory = options.dataDirectory,
        mode = options.mode,
        authMode = "local-bearer",
        jobsBaseUrl = options.jobsBaseUrl.getOrElse(baseConfig.jobsBaseUrl),
        evidenceBaseUrl = options.evidenceBaseUrl.getOrElse(baseConfig.evidenceBaseUrl),
        explainBaseUrl = options.explainBaseUrl.getOrElse(baseConfig.explainBaseUrl)
      )
      val composition = LocalFixtureComposition.create(config.dataDirectory, options.role)
      val api = new ServiceHttpApi(
        config,
        composition.workflow,
        composition.audit,
        composition.state,
        authenticator,
        Some(composition.fixture),
        composition.fixture.runId,
        Some(composition.fixture.window),
        () =>
          LocalFixtureComposition.ready(
            options.role,
            config.dataDirectory,
            composition.state,
            composition.audit
          ),
        role = options.role,
        mode = options.mode
      )
      api.start() match {
        case Left(error)   => Left(error)
        case Right(server) =>
          val stopped = new CountDownLatch(1)
          val shutdown = new Thread(
            () => {
              server.close()
              stopped.countDown()
            },
            "scholarchain-local-shutdown"
          )
          Runtime.getRuntime.addShutdownHook(shutdown)
          println(
            s"ScholarChain local fixture listening at http://${server.address.getHostString}:${server.address.getPort} role=${options.role} mode=local-fixture"
          )
          try {
            options.maxDurationSeconds match {
              case Some(seconds) => stopped.await(seconds, java.util.concurrent.TimeUnit.SECONDS)
              case None          => stopped.await()
            }
            Right(())
          } catch {
            case _: InterruptedException =>
              Thread.currentThread().interrupt()
              Right(())
          } finally {
            server.close()
            try Runtime.getRuntime.removeShutdownHook(shutdown)
            catch { case _: IllegalStateException => () }
          }
      }
    } catch {
      case NonFatal(_) => Left("local fixture composition failed to start")
    }
  }

  private def parse(args: Array[String]): Either[String, Options] =
    try parseOptions(args)
    catch { case NonFatal(_) => Left("invalid command-line configuration") }

  private def parseOptions(args: Array[String]): Either[String, Options] = {
    val supplied = scala.collection.mutable.Map.empty[String, String]
    var index = 0
    while (index < args.length) {
      val key = args(index)
      if (
        !Set(
          "--role",
          "--mode",
          "--host",
          "--port",
          "--data-dir",
          "--jobs-base-url",
          "--evidence-base-url",
          "--explain-base-url",
          "--max-duration-seconds"
        )
          .contains(key)
      )
        return Left("unknown command-line argument")
      if (index + 1 >= args.length || args(index + 1).startsWith("--"))
        return Left("missing value for command-line option")
      if (supplied.contains(key)) return Left("duplicate command-line option")
      supplied(key) = args(index + 1)
      index += 2
    }
    val role =
      supplied.get("--role").orElse(sys.env.get("SCHOLARCHAIN_SERVICE_ROLE")).getOrElse("all")
    val mode = supplied
      .get("--mode")
      .orElse(sys.env.get("SCHOLARCHAIN_SERVICE_MODE"))
      .getOrElse("unconfigured")
    val host = supplied.get("--host").getOrElse("127.0.0.1")
    val port = supplied.get("--port") match {
      case None        => 8080
      case Some(value) =>
        value.toIntOption match {
          case Some(parsed) => parsed
          case None         => return Left("port must be an integer")
        }
    }
    val dataDirectory = supplied.get("--data-dir") match {
      case Some(value) => Paths.get(value)
      case None        => Paths.get("target/phase10-runtime")
    }
    val jobsBaseUrl = supplied.get("--jobs-base-url")
    val evidenceBaseUrl = supplied.get("--evidence-base-url")
    val explainBaseUrl = supplied.get("--explain-base-url")
    val duration = supplied.get("--max-duration-seconds") match {
      case None        => None
      case Some(value) =>
        value.toLongOption match {
          case Some(seconds) if seconds > 0 && seconds <= 300 => Some(seconds)
          case _ => return Left("max duration must be between 1 and 300 seconds")
        }
    }
    if (port < 0 || port > 65535) Left("port must be between 0 and 65535")
    else
      Right(
        Options(
          role,
          mode,
          host,
          port,
          dataDirectory,
          jobsBaseUrl,
          evidenceBaseUrl,
          explainBaseUrl,
          duration
        )
      )
  }

  private val usage =
    "Usage: LocalServiceMain --mode local-fixture [--role all|query|jobs|evidence|graph|explain] [--host 127.0.0.1] [--port 8080] [--data-dir target/phase10-runtime] [--jobs-base-url URL] [--evidence-base-url URL] [--explain-base-url URL] [--max-duration-seconds N]"
}
