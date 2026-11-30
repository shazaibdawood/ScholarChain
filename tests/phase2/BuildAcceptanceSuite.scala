import java.nio.file.Files
import java.nio.file.Path

import munit.FunSuite

/** Small, AWS-free checks for the Phase 2 repository skeleton. */
class BuildAcceptanceSuite extends FunSuite:
  private val root: Path = Path.of(".").toAbsolutePath.normalize

  test("all approved module directories and source roots exist"):
    val modules =
      Map(
        "core" -> "modules/core",
        "hadoop" -> "modules/hadoop",
        "entity-resolution" -> "modules/entity-resolution",
        "spark" -> "modules/spark",
        "storage" -> "modules/storage",
        "rag" -> "modules/rag",
        "services" -> "modules/services"
      )
    modules.foreach { (_, relative) =>
      val module = root.resolve(relative)
      assert(Files.isDirectory(module), s"missing module directory: $relative")
      assert(
        Files.isDirectory(module.resolve("src/main/scala")),
        s"missing main source root: $relative/src/main/scala"
      )
      assert(
        Files.isDirectory(module.resolve("src/test/scala")),
        s"missing test source root: $relative/src/test/scala"
      )
    }

  test("the build exposes the required, local-only Phase 2 inputs"):
    val requiredFiles =
      Seq(
        "build.sbt",
        "project/build.properties",
        "project/plugins.sbt",
        ".scalafmt.conf",
        "docs/dependency-ledger.md"
      )
    requiredFiles.foreach { relative =>
      assert(Files.isRegularFile(root.resolve(relative)), s"missing build input: $relative")
    }
    val ledger = Files.readString(root.resolve("docs/dependency-ledger.md"))
    assert(!ledger.contains("latest"), "the dependency ledger must not use floating versions")
    assert(!ledger.contains("AKIA"), "credentials must not occur in the dependency ledger")

  test("the Phase 2 build definition has no cloud endpoint requirement"):
    val build = Files.readString(root.resolve("build.sbt")).toLowerCase
    assert(!build.contains("amazonaws.com"), "the build must not require a cloud endpoint")
