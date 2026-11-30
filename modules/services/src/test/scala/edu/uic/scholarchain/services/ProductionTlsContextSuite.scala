package edu.uic.scholarchain.services

import edu.uic.scholarchain.storage.RequiredVectorIndexes
import java.net.{ServerSocket, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Path}
import java.time.Duration
import java.util.concurrent.{TimeUnit, TimeoutException}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class ProductionTlsContextSuite extends munit.FunSuite {
  // Setup covers six keytool calls (6 x 20s process + 1s drain = 126s) plus 24s in-process fixture work;
  // 15s operations + 10s teardown + 5s runner margin produce the explicit 180s outer guard.
  override val munitTimeout = 180.seconds
  private val setupBudgetMillis = 150000L
  private val operationBudgetMillis = 15000L
  private val teardownBudgetMillis = 10000L
  private val keytoolCommandBudgetMillis = 20000L
  private val keytoolDrainBudgetMillis = 1000L
  private val password = "synthetic-tls-fixture-password"
  private val keytool = Path.of(
    System.getProperty("java.home"),
    "bin",
    if (System.getProperty("os.name").toLowerCase.contains("win")) "keytool.exe" else "keytool"
  )

  test(
    "non-loopback listener requires TLS; bounded explicit TLS accepts trusted SAN and rejects wrong host and CA"
  ) {
    assert(Files.isExecutable(keytool), s"required test prerequisite is unavailable: $keytool")
    val directory = Files.createTempDirectory("scholarchain-tls-fixture-")
    val setup = new TestPhaseDeadline("tls-setup", setupBudgetMillis)
    tlsProgress(setup, "setup-start")
    var teardownDeadline: TestPhaseDeadline = null
    val serverStore = directory.resolve("server.p12")
    val trustStore = directory.resolve("trust.p12")
    val otherStore = directory.resolve("other.p12")
    val untrustedStore = directory.resolve("untrusted.p12")
    try {
      keypair(serverStore, "server", "ip:127.0.0.1", setup)
      keypair(otherStore, "other", "dns:other.invalid", setup)
      val serverCert = directory.resolve("server.pem")
      val otherCert = directory.resolve("other.pem")
      keytoolRun(
        Vector(
          "-exportcert",
          "-rfc",
          "-alias",
          "server",
          "-keystore",
          serverStore.toString,
          "-storetype",
          "PKCS12",
          "-storepass:env",
          "SCHOLARCHAIN_TEST_STOREPASS",
          "-file",
          serverCert.toString
        ),
        setup,
        "export-server-certificate"
      )
      keytoolRun(
        Vector(
          "-exportcert",
          "-rfc",
          "-alias",
          "other",
          "-keystore",
          otherStore.toString,
          "-storetype",
          "PKCS12",
          "-storepass:env",
          "SCHOLARCHAIN_TEST_STOREPASS",
          "-file",
          otherCert.toString
        ),
        setup,
        "export-other-certificate"
      )
      importCertificate(serverCert, trustStore, "server", setup)
      importCertificate(otherCert, untrustedStore, "other", setup)

      val serverBytes = Files.readAllBytes(serverStore)
      val trustBytes = Files.readAllBytes(trustStore)
      val untrustedBytes = Files.readAllBytes(untrustedStore)
      val serverTls = ProductionTlsContext
        .loadPkcs12(serverBytes.clone(), password.toCharArray)
        .fold(error => fail(error), identity)
      val trustedTls = ProductionTlsContext
        .loadTrustPkcs12(trustBytes.clone(), password.toCharArray)
        .fold(error => fail(error), identity)
      val untrustedTls = ProductionTlsContext
        .loadTrustPkcs12(untrustedBytes.clone(), password.toCharArray)
        .fold(error => fail(error), identity)
      assert(ProductionTlsContext.loadPkcs12(serverStore, password.toCharArray).isRight)
      assert(ProductionTlsContext.loadTrustPkcs12(trustStore, password.toCharArray).isRight)
      assert(
        ProductionTlsContext
          .decodeInjectedPkcs12(java.util.Base64.getEncoder.encodeToString(serverBytes))
          .isRight
      )
      assert(ProductionTlsContext.decodeInjectedPkcs12("not-base64").isLeft)
      assert(ProductionTlsContext.decodeInjectedPkcs12("A" * (64 * 1024 + 1)).isLeft)
      setup.ensure("tls-contexts-loaded")
      tlsProgress(setup, "setup-complete")
      val port = freePort()
      val credentials = OpaqueBearerCredentials
        .fromInjected(
          Vector(
            ("synthetic-tls-auth-token-123456789", "test", Set("query:submit"))
          )
        )
        .fold(error => fail(error), identity)
      val cfg = config(port).copy(bindHost = "0.0.0.0", allowNonLoopback = true)
      intercept[IllegalArgumentException] {
        new ProductionRoleHttpServer(
          cfg,
          credentials,
          emptyHandler,
          new ProductionDependencyReadiness { def isReady(): Boolean = true },
          new BoundedProductionTelemetry()
        )
      }
      val server = new ProductionRoleHttpServer(
        cfg,
        credentials,
        emptyHandler,
        new ProductionDependencyReadiness { def isReady(): Boolean = true },
        new BoundedProductionTelemetry(),
        tlsContext = Some(serverTls)
      )
      val operation = new TestPhaseDeadline("tls-operations", operationBudgetMillis)
      tlsProgress(operation, "server-start")
      server.start()
      operation.ensure("server-started")
      try {
        val trusted = HttpClient
          .newBuilder()
          .sslContext(trustedTls)
          .connectTimeout(Duration.ofSeconds(3))
          .build()
        val good = trusted.send(
          request(s"https://127.0.0.1:$port/healthz", operation).GET().build(),
          HttpResponse.BodyHandlers.ofString()
        )
        assertEquals(good.statusCode(), 200)
        operation.ensure("trusted-san-accepted")
        val wrongHost = intercept[java.io.IOException] {
          trusted.send(
            request(s"https://localhost:$port/healthz", operation).GET().build(),
            HttpResponse.BodyHandlers.ofString()
          )
        }
        assert(
          !wrongHost.isInstanceOf[java.net.http.HttpTimeoutException],
          s"wrong-host TLS request timed out instead of failing hostname validation: $wrongHost"
        )
        operation.ensure("wrong-host-rejected")
        val untrusted = HttpClient
          .newBuilder()
          .sslContext(untrustedTls)
          .connectTimeout(Duration.ofSeconds(3))
          .build()
        val wrongCa = intercept[java.io.IOException] {
          untrusted.send(
            request(s"https://127.0.0.1:$port/healthz", operation).GET().build(),
            HttpResponse.BodyHandlers.ofString()
          )
        }
        assert(
          !wrongCa.isInstanceOf[java.net.http.HttpTimeoutException],
          s"untrusted-CA TLS request timed out instead of failing trust validation: $wrongCa"
        )
        operation.ensure("wrong-ca-rejected")
        tlsProgress(operation, "operations-complete")
      } finally {
        teardownDeadline = new TestPhaseDeadline("tls-teardown", teardownBudgetMillis)
        tlsProgress(teardownDeadline, "server-close-start")
        val close = new java.util.concurrent.FutureTask[Unit](() => server.close())
        val closer = new Thread(close, "tls-test-server-close")
        closer.setDaemon(true)
        closer.start()
        try close.get(teardownDeadline.remainingNanos, TimeUnit.NANOSECONDS)
        catch {
          case _: TimeoutException =>
            closer.interrupt()
            fail(
              s"TLS server close exceeded ${teardownBudgetMillis}ms; phase=${teardownDeadline.phase}"
            )
        }
        teardownDeadline.ensure("server-closed")
        tlsProgress(teardownDeadline, "server-closed")
      }
    } finally {
      if (teardownDeadline == null) {
        teardownDeadline = new TestPhaseDeadline("tls-teardown", teardownBudgetMillis)
        tlsProgress(teardownDeadline, "temp-cleanup-start")
      }
      val files = Files.list(directory)
      try files.iterator().asScala.foreach(Files.deleteIfExists(_))
      finally files.close()
      Files.deleteIfExists(directory)
      teardownDeadline.ensure("temp-cleanup-complete")
      tlsProgress(teardownDeadline, "teardown-complete")
    }
  }

  private def keypair(store: Path, alias: String, san: String, setup: TestPhaseDeadline): Unit =
    keytoolRun(
      Vector(
        "-genkeypair",
        "-noprompt",
        "-alias",
        alias,
        "-keyalg",
        "RSA",
        "-keysize",
        "2048",
        "-validity",
        "2",
        "-storetype",
        "PKCS12",
        "-keystore",
        store.toString,
        "-storepass:env",
        "SCHOLARCHAIN_TEST_STOREPASS",
        "-keypass:env",
        "SCHOLARCHAIN_TEST_STOREPASS",
        "-dname",
        "CN=ScholarChain ephemeral test",
        "-ext",
        "SAN=" + san
      ),
      setup,
      s"generate-$alias-keypair"
    )

  private def importCertificate(
      certificate: Path,
      store: Path,
      alias: String,
      setup: TestPhaseDeadline
  ): Unit = keytoolRun(
    Vector(
      "-importcert",
      "-noprompt",
      "-alias",
      alias,
      "-file",
      certificate.toString,
      "-storetype",
      "PKCS12",
      "-keystore",
      store.toString,
      "-storepass:env",
      "SCHOLARCHAIN_TEST_STOREPASS"
    ),
    setup,
    s"import-$alias-certificate"
  )

  private def keytoolRun(args: Vector[String], setup: TestPhaseDeadline, label: String): Unit = {
    setup.ensure(s"before-$label")
    tlsProgress(setup, s"$label-start")
    val builder = new ProcessBuilder((keytool.toString +: args)*)
    builder.environment().put("SCHOLARCHAIN_TEST_STOREPASS", password)
    // Container JVM flags are for the test runner; do not inject them into the short-lived keytool CLI.
    builder.environment().remove("JAVA_TOOL_OPTIONS")
    val process = builder.redirectErrorStream(true).start()
    process.getOutputStream.close()
    val capture = new ChildOutputCapture(process, maxBytes = 8192)
    var exitObserved = false
    var commandTimedOut = false
    var primaryFailure: Throwable = null
    try {
      val commandBudget = math.min(keytoolCommandBudgetMillis, setup.remainingMillis)
      assert(commandBudget > 0L, s"TLS setup budget expired before keytool stage=$label")
      exitObserved = process.waitFor(commandBudget, TimeUnit.MILLISECONDS)
      if (!exitObserved) {
        commandTimedOut = true
        process.destroy()
        if (!process.waitFor(500, TimeUnit.MILLISECONDS)) {
          process.destroyForcibly()
          exitObserved = process.waitFor(2, TimeUnit.SECONDS)
        } else exitObserved = true
      }
      val drained = capture.await(keytoolDrainBudgetMillis)
      val output = capture.snapshot
      assert(
        exitObserved,
        s"keytool process was not reaped; phase=${setup.phase}; stage=$label; ${output.diagnostic}"
      )
      assert(
        drained && output.readerFailures.isEmpty,
        s"keytool output was not fully captured; phase=${setup.phase}; stage=$label; ${output.diagnostic}"
      )
      assert(
        !commandTimedOut,
        s"keytool command exceeded ${commandBudget}ms; phase=${setup.phase}; stage=$label; ${output.diagnostic}"
      )
      assert(
        process.exitValue() == 0,
        s"keytool fixture failed with exit ${process.exitValue()}; phase=${setup.phase}; stage=$label; ${output.diagnostic}"
      )
      setup.ensure(s"after-$label")
      tlsProgress(setup, s"$label-complete")
    } catch {
      case failure: Throwable =>
        primaryFailure = failure
        throw failure
    } finally {
      val cleanupFailures = scala.collection.mutable.ArrayBuffer.empty[Throwable]
      if (process.isAlive) {
        try {
          process.destroyForcibly()
          if (!process.waitFor(2, TimeUnit.SECONDS))
            throw new AssertionError(
              s"keytool process remained alive after forced stop; stage=$label"
            )
        } catch { case cleanup: Throwable => cleanupFailures += cleanup }
      }
      try {
        if (!capture.await(keytoolDrainBudgetMillis))
          throw new AssertionError(
            s"keytool output reader did not stop; phase=${setup.phase}; stage=$label; ${capture.diagnostic}"
          )
      } catch { case cleanup: Throwable => cleanupFailures += cleanup }
      if (primaryFailure != null) cleanupFailures.foreach(primaryFailure.addSuppressed)
      else if (cleanupFailures.nonEmpty) {
        val failure = new AssertionError(s"keytool cleanup failed at stage=$label")
        cleanupFailures.foreach(failure.addSuppressed)
        throw failure
      }
    }
  }

  private def request(uri: String, phase: TestPhaseDeadline): HttpRequest.Builder = {
    phase.ensure("before-http-request")
    val timeoutMillis = math.min(4000L, phase.remainingMillis.max(1L))
    HttpRequest.newBuilder(URI.create(uri)).timeout(Duration.ofMillis(timeoutMillis))
  }

  private def tlsProgress(phase: TestPhaseDeadline, stage: String): Unit = {
    phase.ensure(stage)
    val elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - phase.startedNanos)
    println(
      s"tls-fixture-phase=${phase.phase} stage=$stage elapsedMs=$elapsed budgetMs=${TimeUnit.NANOSECONDS.toMillis(phase.deadlineNanos - phase.startedNanos)}"
    )
  }

  private def config(port: Int): ProductionServiceConfig = ProductionServiceConfig(
    ProductionServiceRole.Query,
    "127.0.0.1",
    port,
    false,
    Map.empty,
    Set.empty,
    Vector(ProductionCredentialBinding("SCHOLARCHAIN_TEST_TOKEN", "test", Set("query:submit"))),
    "us-east-2",
    Map(
      "RunLedger" -> "run-ledger",
      "EntityLinkCache" -> "entity-link-cache",
      "QuerySession" -> "query-session",
      "EvidenceBundle" -> "evidence-bundle",
      "ArtifactRegistry" -> "artifact-registry"
    ),
    RequiredVectorIndexes.names.map(name => name -> name).toMap,
    "sentence-transformers/all-MiniLM-L6-v2",
    "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "Apache-2.0",
    384,
    ProductionServiceConfig.acceptedEmbeddingSettings
  )

  private val emptyHandler = new ProductionRoleApplicationHandler {
    def handle(call: ProductionHttpCall): Either[ApiError, ProductionHttpResponse] =
      Right(ProductionHttpResponse(200, "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8)))
  }

  private def freePort(): Int = {
    val socket = new ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }
}
