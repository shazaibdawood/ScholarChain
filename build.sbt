import java.io.BufferedOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Paths, StandardCopyOption}
import java.nio.file.attribute.FileTime
import java.security.MessageDigest
import java.time.LocalDateTime
import java.util.Arrays
import java.util.TreeMap
import java.util.zip.{Deflater, ZipEntry, ZipFile, ZipOutputStream}
import scala.sys.process.Process
import scala.collection.JavaConverters._

ThisBuild / organization := "edu.uic.scholarchain"
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / fork := true
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Werror")

val runtimeProductArchiveEncoding =
  "zip-deflate-level-9-jdk-" + System.getProperty("java.runtime.version")
Global / concurrentRestrictions += Tags.limit(Tags.Test, 1)

def readLedger(path: File): Map[String, String] = {
  val rows = IO
    .read(path)
    .linesIterator
    .filter(_.trim.startsWith("| "))
    .drop(1)
    .map { line =>
      val cells = line.split("\\|", -1).drop(1).dropRight(1).map(_.trim)
      if (cells.length != 2 || cells.exists(_.isEmpty))
        sys.error("Malformed dependency-ledger row: " + line)
      cells(0) -> cells(1)
    }
    .toSeq
  val duplicates = rows.groupBy(_._1).collect { case (key, entries) if entries.size != 1 => key }
  if (duplicates.nonEmpty)
    sys.error("Duplicate dependency-ledger keys: " + duplicates.mkString(", "))
  val values = rows.toMap
  val required = Seq(
    "scala",
    "sbt",
    "sbt-scalafmt",
    "scalafmt",
    "hadoop",
    "spark",
    "config",
    "upickle",
    "munit",
    "slf4j-simple",
    "aws-sdk-signing",
    "jdk",
    "container-image",
    "container-tag",
    "container-digest",
    "production-runtime-image",
    "production-runtime-tag",
    "production-runtime-digest",
    "production-runtime-java",
    "production-runtime-python",
    "production-prlimit",
    "production-prlimit-sha256"
  )
  required.foreach(key =>
    if (!values.get(key).exists(_.nonEmpty)) sys.error("Missing ledger key: " + key)
  )
  Seq(
    "scala",
    "sbt",
    "sbt-scalafmt",
    "scalafmt",
    "hadoop",
    "spark",
    "config",
    "upickle",
    "munit",
    "slf4j-simple",
    "aws-sdk-signing",
    "production-runtime-java",
    "production-runtime-python",
    "production-prlimit"
  ).foreach { key =>
    if (!values(key).matches("[0-9]+\\.[0-9]+\\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?"))
      sys.error("Unpinned numeric ledger value: " + key)
  }
  values
}

lazy val ledger = readLedger(file("docs/dependency-ledger.md"))
ThisBuild / scalaVersion := ledger("scala")

val phase2SkeletonDirectories = Seq(
  "config",
  "datasets",
  "experiments",
  "infra",
  "load-tests",
  "modules",
  "prompts",
  "reports",
  "scripts",
  "tests",
  "modules/core/src/main/scala",
  "modules/core/src/test/scala",
  "modules/hadoop/src/main/scala",
  "modules/hadoop/src/test/scala",
  "modules/entity-resolution/src/main/scala",
  "modules/entity-resolution/src/test/scala",
  "modules/spark/src/main/scala",
  "modules/spark/src/test/scala",
  "modules/storage/src/main/scala",
  "modules/storage/src/test/scala",
  "modules/rag/src/main/scala",
  "modules/rag/src/test/scala",
  "modules/services/src/main/scala",
  "modules/services/src/test/scala",
  "tests/phase6",
  "tests/phase7",
  "tests/phase9"
)

Global / onLoad := {
  val previous = (Global / onLoad).value
  state =>
    val nextState = previous(state)
    val root = Project.extract(nextState).get(baseDirectory)
    phase2SkeletonDirectories.foreach(relative => Files.createDirectories((root / relative).toPath))
    nextState
}

lazy val commonSettings = Seq(
  scalaVersion := ledger("scala"),
  libraryDependencies ++= Seq(
    "com.lihaoyi" %% "upickle" % ledger("upickle"),
    "org.scalameta" %% "munit" % ledger("munit") % Test,
    "org.slf4j" % "slf4j-simple" % ledger("slf4j-simple") % Runtime
  ),
  Test / parallelExecution := false,
  Test / javaOptions += "-XX:ActiveProcessorCount=2",
  Compile / doc / sources := Seq.empty
)

lazy val StorageAwsContract = config("storageAwsContract").extend(Test)
lazy val storageAwsContractPropertyKeys = Seq(
  "enabled",
  "runIdPrefix",
  "maxObjects",
  "maxBytes",
  "maxRequests",
  "maxDdbItems",
  "maxVertices",
  "maxEdges",
  "maxVectors",
  "deadlineEpochMillis",
  "timeoutMillis",
  "region",
  "bucketName",
  "vectorBucketName",
  "loaderRoleArn",
  "neptuneEndpoint",
  "sealedNeptuneManifestKey",
  "credentialsFile"
).map(name => "scholarchain.phase7.aws." + name)

lazy val core = project
  .in(file("modules/core"))
  .settings(
    commonSettings,
    libraryDependencies += "com.typesafe" % "config" % ledger("config")
  )
lazy val hadoop = project
  .in(file("modules/hadoop"))
  .dependsOn(core)
  .settings(
    commonSettings,
    libraryDependencies ++= Seq(
      "org.apache.hadoop" % "hadoop-common" % ledger("hadoop") % Provided,
      "org.apache.hadoop" % "hadoop-mapreduce-client-core" % ledger("hadoop") % Provided,
      // LocalJobRunner's client-side submission and job runner classes are
      // supplied by the Hadoop distribution at runtime, but must be present
      // on the compile/test classpath for real local MapReduce execution.
      "org.apache.hadoop" % "hadoop-mapreduce-client-jobclient" % ledger("hadoop") % Provided
    )
  )
lazy val entityResolution =
  project
    .in(file("modules/entity-resolution"))
    .dependsOn(core)
    .settings(
      commonSettings,
      libraryDependencies += "com.typesafe" % "config" % ledger("config")
    )
lazy val sparkAnalytics = project
  .in(file("modules/spark"))
  .dependsOn(core)
  .settings(
    commonSettings,
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "-Xms512m",
      "-Xmx2g",
      "-Dspark.master=local[2]",
      "-Dspark.ui.enabled=false",
      "-Dspark.driver.memory=2g",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    ),
    libraryDependencies ++= Seq(
      "org.apache.spark" % "spark-core_2.13" % ledger("spark") % Provided,
      "org.apache.spark" % "spark-sql_2.13" % ledger("spark") % Provided,
      "org.apache.hadoop" % "hadoop-client-api" % ledger("hadoop") % Provided,
      "org.apache.hadoop" % "hadoop-client-runtime" % ledger("hadoop") % Provided
    )
  )
lazy val storage = project
  .in(file("modules/storage"))
  .configs(StorageAwsContract)
  .dependsOn(core)
  .settings(
    commonSettings,
    // Snapshot storage Test runtime products with the same verified, bounded
    // JAR mapping used by root Test; empty Phase 2 fixtures keep their classpath.
    Test / fullClasspath ~= snapshotStorageTestClasspath,
    inConfig(StorageAwsContract)(Defaults.testSettings),
    validateStorageAwsContract := {
      val properties = sys.props
      val missing =
        storageAwsContractPropertyKeys.filterNot(key => properties.get(key).exists(_.trim.nonEmpty))
      if (missing.nonEmpty)
        sys.error("Missing required storage AWS contract properties: " + missing.mkString(", "))
      val prefix = "scholarchain.phase7.aws."
      if (properties(prefix + "enabled") != "true")
        sys.error("Storage AWS contract tests require " + prefix + "enabled=true")
      val numericBounds = Seq(
        "maxObjects",
        "maxBytes",
        "maxRequests",
        "maxDdbItems",
        "maxVertices",
        "maxEdges",
        "maxVectors",
        "deadlineEpochMillis",
        "timeoutMillis"
      ).map { name =>
        val key = prefix + name
        val value =
          try java.lang.Long.parseLong(properties(key))
          catch { case _: NumberFormatException => sys.error(key + " must be an integer") }
        if (value <= 0L) sys.error(key + " must be positive")
        name -> value
      }.toMap
      val now = System.currentTimeMillis()
      val remainingMillis = numericBounds("deadlineEpochMillis") - now
      if (remainingMillis <= 0L)
        sys.error(prefix + "deadlineEpochMillis must be in the future")
      if (numericBounds("timeoutMillis") > remainingMillis)
        sys.error(prefix + "timeoutMillis must fit before deadlineEpochMillis")
    },
    StorageAwsContract / executeTests := (StorageAwsContract / executeTests)
      .dependsOn(validateStorageAwsContract)
      .value,
    StorageAwsContract / unmanagedSourceDirectories := Seq(
      baseDirectory.value / "src" / "awsContract" / "scala",
      baseDirectory.value / "src" / "awsContract" / "test" / "scala"
    ),
    StorageAwsContract / unmanagedResourceDirectories := Seq(
      baseDirectory.value / "src" / "awsContract" / "resources"
    ),
    libraryDependencies ++= Seq(
      // Production storage signing/identity contracts are part of the normal
      // runtime graph. The separately guarded contract-test configuration
      // remains available for its isolated test sources and gates.
      "software.amazon.awssdk" % "http-auth-aws" % ledger("aws-sdk-signing"),
      "software.amazon.awssdk" % "identity-spi" % ledger("aws-sdk-signing")
    ),
    StorageAwsContract / fork := true,
    StorageAwsContract / javaOptions ++= storageAwsContractPropertyKeys
      .map(key => "-D" + key + "=" + sys.props.getOrElse(key, "")) ++ Seq(
      "-Djdk.httpclient.disableRetryConnect=true",
      "-Djdk.httpclient.enableAllMethodRetry=false",
      "-Djdk.httpclient.redirects.retrylimit=1",
      "-Djdk.httpclient.enablepush=0"
    )
  )
lazy val rag = project.in(file("modules/rag")).dependsOn(core, storage).settings(commonSettings)
lazy val services =
  project.in(file("modules/services")).dependsOn(core, storage, rag).settings(commonSettings)
lazy val root = project
  .in(file("."))
  .dependsOn(core, hadoop, entityResolution, sparkAnalytics, storage, rag, services)
  .aggregate(core, hadoop, entityResolution, sparkAnalytics, storage, rag, services)
  .settings(
    commonSettings,
    publish / skip := true,
    Test / scalafmtOnly / aggregate := false,
    Test / testOnly / aggregate := false,
    // Cross-module adversarial tests execute LocalJobRunner directly. Keep
    // these Hadoop APIs test-scoped here while the hadoop application retains
    // cluster-supplied Provided scope above.
    libraryDependencies ++= Seq(
      "org.apache.hadoop" % "hadoop-common" % ledger("hadoop") % Test,
      "org.apache.hadoop" % "hadoop-mapreduce-client-core" % ledger("hadoop") % Test,
      "org.apache.hadoop" % "hadoop-mapreduce-client-jobclient" % ledger("hadoop") % Test
    ),
    // Snapshot only root Test runtime products as deterministic JARs; this
    // preserves classpath order and bytes while avoiding slow directory walks
    // during Spark class loading. Compile and every module Test scope stay unchanged.
    Test / fullClasspath ~= snapshotRootTestClasspath,
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "-Xms512m",
      "-Xmx2g",
      "-Dspark.master=local[2]",
      "-Dspark.ui.enabled=false",
      "-Dspark.driver.memory=2g",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    ),
    Test / unmanagedSourceDirectories := Seq(
      baseDirectory.value / "tests" / "phase2",
      baseDirectory.value / "tests" / "phase4",
      baseDirectory.value / "tests" / "phase5",
      baseDirectory.value / "tests" / "phase6",
      baseDirectory.value / "tests" / "phase7",
      baseDirectory.value / "tests" / "phase8",
      baseDirectory.value / "tests" / "phase9",
      baseDirectory.value / "tests" / "phase10",
      baseDirectory.value / "tests" / "phase11",
      baseDirectory.value / "tests" / "phase13-production"
    ),
    libraryDependencies ++= Seq(
      "org.apache.spark" % "spark-core_2.13" % ledger("spark") % Test,
      "org.apache.spark" % "spark-sql_2.13" % ledger("spark") % Test,
      "org.apache.hadoop" % "hadoop-client-api" % ledger("hadoop") % Test,
      "org.apache.hadoop" % "hadoop-client-runtime" % ledger("hadoop") % Test
    )
  )

def sha256(bytes: Array[Byte]): String =
  MessageDigest.getInstance("SHA-256").digest(bytes).map(b => "%02x".format(b & 0xff)).mkString

def runtimeProductRoot(path: java.nio.file.Path): Option[java.nio.file.Path] = {
  val normalized = path.toAbsolutePath.normalize()
  val leaf = Option(normalized.getFileName).map(_.toString).getOrElse("")
  val scalaDirectory = normalized.getParent
  val targetDirectory = Option(scalaDirectory).flatMap(p => Option(p.getParent)).orNull
  val productShape =
    (leaf == "classes" || leaf == "test-classes") && scalaDirectory != null &&
      scalaDirectory.getFileName.toString.startsWith("scala-") && targetDirectory != null &&
      targetDirectory.getFileName.toString == "target"
  if (!productShape) None
  else if (Files.isSymbolicLink(normalized))
    sys.error("Refusing symlink runtime classpath product: " + normalized)
  else if (!Files.isDirectory(normalized, LinkOption.NOFOLLOW_LINKS)) None
  else {
    var current = normalized.getRoot
    var hasSymlink = false
    val parts = normalized.iterator()
    while (parts.hasNext && !hasSymlink) {
      current = current.resolve(parts.next())
      hasSymlink = Files.isSymbolicLink(current)
    }
    if (hasSymlink) sys.error("Refusing runtime classpath product through a symlink: " + normalized)
    var root = targetDirectory.getParent
    while (root != null && !Files.isRegularFile(root.resolve("build.sbt"))) root = root.getParent
    if (root == null || !normalized.startsWith(root)) None else Some(root)
  }
}

def runtimeProductManifest(
    directory: java.nio.file.Path,
    maxFiles: Int = 10000,
    maxBytes: Long = 64L * 1024L * 1024L
): Vector[(String, Long, String)] = {
  if (Files.isSymbolicLink(directory))
    sys.error("Refusing symlink runtime classpath product: " + directory)
  val paths = scala.collection.mutable.ArrayBuffer.empty[java.nio.file.Path]
  val walked = Files.walk(directory)
  try {
    val iterator = walked.iterator()
    while (iterator.hasNext) {
      val path = iterator.next()
      if (path != directory) {
        if (Files.isSymbolicLink(path))
          sys.error("Refusing symlink in runtime classpath product: " + path)
        else if (Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) paths += path
        else if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS))
          sys.error("Refusing non-file runtime classpath entry: " + path)
      }
    }
  } finally walked.close()
  if (paths.size > maxFiles)
    sys.error("Runtime classpath product exceeds its file-count bound: " + directory)
  val sizedPaths = paths.toVector
    .sortBy(path => directory.relativize(path).toString.replace('\\', '/'))
    .map { path =>
      val size = Files.size(path)
      if (size > 32L * 1024L * 1024L)
        sys.error("Runtime classpath product contains a file larger than 32 MiB: " + path)
      (path, size)
    }
  if (sizedPaths.map(_._2).sum > maxBytes)
    sys.error("Runtime classpath product exceeds its byte-count bound: " + directory)
  sizedPaths.map { case (path, size) =>
    val name = directory.relativize(path).toString.replace('\\', '/')
    val bytes = Files.readAllBytes(path)
    if (bytes.length.toLong != size)
      sys.error("Runtime classpath product changed while hashing: " + path)
    (name, bytes.length.toLong, sha256(bytes))
  }
}

def runtimeProductTreeHash(manifest: Vector[(String, Long, String)]): String = {
  val material = manifest
    .map { case (name, size, digest) =>
      val encodedName =
        name.getBytes(StandardCharsets.UTF_8).map(b => "%02x".format(b & 0xff)).mkString
      encodedName + ":" + size + ":" + digest
    }
    .mkString("\n")
  sha256(material.getBytes(StandardCharsets.UTF_8))
}

def verifyRuntimeProductJar(
    jarFile: File,
    manifest: Vector[(String, Long, String)]
): Unit = {
  val maxFiles = 10000
  val maxFileBytes = 32L * 1024L * 1024L
  val maxInputBytes = 64L * 1024L * 1024L
  val maxArchiveBytes = 8L * 1024L * 1024L
  if (manifest.size > maxFiles)
    sys.error("Runtime JAR manifest exceeds 10,000 entries: " + jarFile)
  if (manifest.exists(_._2 < 0L) || manifest.exists(_._2 > maxFileBytes))
    sys.error("Runtime JAR manifest contains an entry outside the 32 MiB file bound: " + jarFile)
  if (manifest.map(_._2).sum > maxInputBytes)
    sys.error("Runtime JAR manifest exceeds the 64 MiB input bound: " + jarFile)
  if (Files.size(jarFile.toPath) > maxArchiveBytes)
    sys.error("Runtime JAR archive exceeds the 8 MiB output bound: " + jarFile)
  val expected = manifest.map { case (name, size, digest) => name -> (size, digest) }.toMap
  if (expected.size != manifest.size)
    sys.error("Runtime JAR manifest contains duplicate entry names: " + jarFile)
  val archive = new ZipFile(jarFile)
  try {
    val iterator = archive.entries()
    val names = scala.collection.mutable.ArrayBuffer.empty[String]
    val seen = scala.collection.mutable.HashSet.empty[String]
    while (iterator.hasMoreElements) {
      val entry = iterator.nextElement()
      if (entry.isDirectory)
        sys.error("Unexpected directory entry in runtime JAR: " + entry.getName)
      if (entry.getMethod != ZipEntry.DEFLATED)
        sys.error("Runtime JAR entry does not use the pinned compression method: " + entry.getName)
      expected.get(entry.getName) match {
        case Some((size, digest)) =>
          if (names.size >= maxFiles || names.size >= manifest.size)
            sys.error("Runtime JAR contains more entries than its source manifest: " + jarFile)
          if (!seen.add(entry.getName))
            sys.error("Runtime JAR contains a duplicate entry: " + entry.getName)
          if (entry.getSize != size)
            sys.error("Runtime JAR entry declared size differs from its source: " + entry.getName)
          val input = archive.getInputStream(entry)
          val bytes =
            try {
              val output = new java.io.ByteArrayOutputStream()
              val buffer = new Array[Byte](8192)
              var total = 0L
              var request = math.min(buffer.length.toLong, size + 1L - total).toInt
              var count = input.read(buffer, 0, request)
              while (count != -1) {
                if (count > size - total)
                  sys.error("Runtime JAR entry exceeds its source size: " + entry.getName)
                output.write(buffer, 0, count)
                total += count
                request = math.min(buffer.length.toLong, size + 1L - total).toInt
                count = input.read(buffer, 0, request)
              }
              if (total != size)
                sys.error("Runtime JAR entry is shorter than its source: " + entry.getName)
              output.toByteArray
            } finally input.close()
          if (sha256(bytes) != digest)
            sys.error("Runtime JAR entry hash differs from its source: " + entry.getName)
          names += entry.getName
        case None => sys.error("Runtime JAR contains an unknown entry: " + entry.getName)
      }
    }
    val expectedNames = manifest.map(_._1)
    if (names.toVector != expectedNames)
      sys.error("Runtime JAR entry names or ordering differ from source: " + jarFile)
  } finally archive.close()
}

def writeRuntimeClasspathManifest(path: java.nio.file.Path, bytes: Array[Byte]): Unit = {
  if (Files.isSymbolicLink(path)) sys.error("Refusing symlink runtime classpath manifest: " + path)
  if (Files.exists(path)) {
    if (!Arrays.equals(Files.readAllBytes(path), bytes))
      sys.error("Runtime classpath manifest conflicts with its content-addressed path: " + path)
  } else {
    val temporary = Files.createTempFile(path.getParent, ".runtime-manifest-", ".tmp")
    try {
      Files.write(temporary, bytes)
      try Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE)
      catch {
        case _: java.nio.file.FileAlreadyExistsException =>
          if (!Arrays.equals(Files.readAllBytes(path), bytes))
            sys.error("Concurrent runtime classpath manifest differs: " + path)
      }
    } finally Files.deleteIfExists(temporary)
  }
}

def createRuntimeProductJar(
    directory: java.nio.file.Path,
    output: File,
    manifest: Vector[(String, Long, String)]
): Unit = {
  val entries = new TreeMap[String, Array[Byte]]()
  manifest.foreach { case (name, size, digest) =>
    val bytes = Files.readAllBytes(directory.resolve(name))
    if (bytes.length.toLong != size || sha256(bytes) != digest)
      sys.error("Runtime classpath product changed while packaging: " + directory.resolve(name))
    entries.put(name, bytes)
  }
  val zip = new ZipOutputStream(Files.newOutputStream(output.toPath))
  zip.setLevel(Deflater.BEST_COMPRESSION)
  try {
    entries.forEach { (name, bytes) =>
      val entry = new ZipEntry(name)
      entry.setTimeLocal(LocalDateTime.of(2000, 1, 1, 0, 0))
      entry.setMethod(ZipEntry.DEFLATED)
      entry.setExtra(Array.emptyByteArray)
      zip.putNextEntry(entry)
      zip.write(bytes)
      zip.closeEntry()
    }
  } finally zip.close()
  verifyRuntimeProductJar(output, manifest)
}

def snapshotRootTestClasspath(classpath: Seq[Attributed[File]]): Seq[Attributed[File]] =
  synchronized {
    val candidateRoots = classpath.zipWithIndex.flatMap { case (attributed, classpathIndex) =>
      val path = attributed.data.toPath.toAbsolutePath.normalize()
      runtimeProductRoot(path).map(root => (classpathIndex, attributed, path, root))
    }
    if (candidateRoots.isEmpty)
      sys.error("No workspace runtime product directories found in root Test classpath")
    val repositoryRoots = candidateRoots.map(_._4).distinct
    if (repositoryRoots.size != 1)
      sys.error(
        "Root Test classpath spans multiple repositories: " + repositoryRoots.mkString(", ")
      )
    val repositoryRoot = repositoryRoots.head
    var remainingFiles = 10000
    var remainingBytes = 64L * 1024L * 1024L
    val manifests = candidateRoots.map { case (classpathIndex, attributed, directory, _) =>
      val manifest = runtimeProductManifest(directory, remainingFiles, remainingBytes)
      remainingFiles -= manifest.size
      remainingBytes -= manifest.map(_._2).sum
      (classpathIndex, attributed, directory, manifest)
    }
    val totalFiles = manifests.map(_._4.size).sum
    val totalBytes = manifests.flatMap(_._4).map(_._2).sum
    if (totalFiles > 10000)
      sys.error("Runtime classpath snapshot exceeds 10,000 files: " + totalFiles)
    if (totalBytes > 64L * 1024L * 1024L)
      sys.error("Runtime classpath snapshot exceeds 64 MiB: " + totalBytes)
    if (manifests.exists(_._4.exists(_._2 > 32L * 1024L * 1024L)))
      sys.error("Runtime classpath snapshot contains a file larger than 32 MiB")

    val cacheDirectory = repositoryRoot.resolve("target/phase7-build/runtime-jars")
    val cacheParents = Seq(
      repositoryRoot.resolve("target"),
      repositoryRoot.resolve("target/phase7-build"),
      cacheDirectory
    )
    if (cacheParents.exists(Files.isSymbolicLink(_)))
      sys.error("Refusing symlink runtime classpath cache path: " + cacheDirectory)
    Files.createDirectories(cacheDirectory)
    if (!Files.isDirectory(cacheDirectory, LinkOption.NOFOLLOW_LINKS))
      sys.error("Runtime classpath cache is not a directory: " + cacheDirectory)
    val replacements = manifests.map { case (classpathIndex, attributed, directory, manifest) =>
      val treeHash = runtimeProductTreeHash(manifest)
      val cacheKey = sha256(
        (treeHash + "\n" + runtimeProductArchiveEncoding).getBytes(StandardCharsets.UTF_8)
      )
      val jarPath =
        cacheDirectory.resolve("root-test-cp-" + classpathIndex + "-" + cacheKey + ".jar")
      if (Files.isSymbolicLink(jarPath)) sys.error("Refusing symlink runtime JAR cache: " + jarPath)
      if (
        Files.exists(jarPath, LinkOption.NOFOLLOW_LINKS) &&
        !Files.isRegularFile(jarPath, LinkOption.NOFOLLOW_LINKS)
      )
        sys.error("Runtime JAR cache is not a regular file: " + jarPath)
      val jarFile = jarPath.toFile
      if (!Files.exists(jarPath, LinkOption.NOFOLLOW_LINKS)) {
        val temporary = Files.createTempFile(cacheDirectory, ".runtime-jars-", ".tmp").toFile
        try {
          createRuntimeProductJar(directory, temporary, manifest)
          val after = runtimeProductManifest(directory)
          if (after != manifest)
            sys.error("Runtime classpath product changed during snapshot: " + directory)
          try Files.move(temporary.toPath, jarFile.toPath, StandardCopyOption.ATOMIC_MOVE)
          catch {
            case _: java.nio.file.FileAlreadyExistsException => ()
          }
        } finally Files.deleteIfExists(temporary.toPath)
      }
      verifyRuntimeProductJar(jarFile, manifest)
      if (runtimeProductManifest(directory) != manifest)
        sys.error("Runtime classpath product changed during snapshot verification: " + directory)
      val jarHash = sha256(Files.readAllBytes(jarFile.toPath))
      val entryRows = manifest
        .map { case (name, size, digest) =>
          "{\"path\":\"" + jsonEscape(name) + "\",\"bytes\":" + size +
            ",\"sha256\":\"" + digest + "\"}"
        }
        .mkString(",")
      val sourceManifestJson = "{\"classpathIndex\":" + classpathIndex + ",\"source\":\"" +
        jsonEscape(directory.toString) + "\",\"treeSha256\":\"" + treeHash +
        "\",\"archiveEncoding\":\"" + runtimeProductArchiveEncoding +
        "\",\"jar\":\"" + jsonEscape(jarFile.getCanonicalPath) + "\",\"jarSha256\":\"" +
        jarHash + "\",\"entries\":[" + entryRows + "]}"
      val sourceManifestBytes = sourceManifestJson.getBytes(StandardCharsets.UTF_8)
      val sourceManifestFile = cacheDirectory.resolve(
        "root-test-cp-" + classpathIndex + "-" + cacheKey + ".json"
      )
      writeRuntimeClasspathManifest(sourceManifestFile, sourceManifestBytes)
      (
        classpathIndex,
        attributed,
        directory,
        jarFile,
        manifest,
        treeHash,
        jarHash,
        sourceManifestFile,
        sha256(sourceManifestBytes)
      )
    }
    val jarBytes = replacements.map(_._4.length()).sum
    if (jarBytes > 12L * 1024L * 1024L)
      sys.error("Root Test runtime JAR snapshots exceed 12 MiB: " + jarBytes)
    val replacementsByIndex = replacements.map { case (index, _, _, jarFile, _, _, _, _, _) =>
      index -> jarFile
    }.toMap
    val rewritten = classpath.zipWithIndex.map { case (attributed, index) =>
      replacementsByIndex.get(index).fold(attributed)(jar => attributed.map(_ => jar))
    }
    val classpathRows = classpath
      .zip(rewritten)
      .zipWithIndex
      .map { case ((original, current), index) =>
        val replacement =
          if (original.data.getCanonicalPath == current.data.getCanonicalPath) ""
          else current.data.getCanonicalPath
        "{\"index\":" + index + ",\"original\":\"" + jsonEscape(original.data.getCanonicalPath) +
          "\",\"runtime\":\"" + jsonEscape(current.data.getCanonicalPath) + "\",\"replaced\":" +
          (if (replacement.nonEmpty) "true" else "false") + "}"
      }
      .mkString(",")
    val productRows = replacements
      .map {
        case (
              index,
              _,
              directory,
              jar,
              manifest,
              treeHash,
              jarHash,
              sourceManifest,
              sourceManifestHash
            ) =>
          "{\"classpathIndex\":" + index + ",\"source\":\"" + jsonEscape(
            directory.toString
          ) + "\",\"jar\":\"" +
            jsonEscape(jar.getCanonicalPath) + "\",\"treeSha256\":\"" + treeHash +
            "\",\"archiveEncoding\":\"" + runtimeProductArchiveEncoding +
            "\",\"jarSha256\":\"" + jarHash + "\",\"files\":" + manifest.size +
            ",\"bytes\":" + manifest.map(_._2).sum + ",\"sourceManifest\":\"" +
            jsonEscape(sourceManifest.toFile.getCanonicalPath) + "\",\"sourceManifestSha256\":\"" +
            sourceManifestHash + "\",\"entriesVerified\":true}"
      }
      .mkString(",")
    val mapMaterial = classpathRows + "\n" + productRows
    val mapHash = sha256(mapMaterial.getBytes(StandardCharsets.UTF_8))
    val manifestFile = cacheDirectory.resolve("root-test-classpath-" + mapHash + ".json")
    val manifestJson = "{\"classpath\":[" + classpathRows + "],\"products\":[" + productRows +
      "],\"classpathSha256\":\"" + mapHash + "\",\"verification\":\"all source and JAR entry hashes matched\"}"
    writeRuntimeClasspathManifest(manifestFile, manifestJson.getBytes(StandardCharsets.UTF_8))
    rewritten
  }

def snapshotStorageTestClasspath(classpath: Seq[Attributed[File]]): Seq[Attributed[File]] =
  if (classpath.exists(attributed => runtimeProductRoot(attributed.data.toPath).nonEmpty))
    snapshotRootTestClasspath(classpath)
  else classpath

def jsonEscape(value: String): String = value.flatMap {
  case '"'          => "\\\""
  case '\\'         => "\\\\"
  case '\b'         => "\\b"
  case '\f'         => "\\f"
  case '\n'         => "\\n"
  case '\r'         => "\\r"
  case '\t'         => "\\t"
  case c if c < ' ' => "\\u%04x".format(c.toInt)
  case c            => c.toString
}
def gitBytes(path: String): Array[Byte] = {
  val process = new ProcessBuilder("git", "cat-file", "blob", "HEAD:" + path).start()
  val bytes = process.getInputStream.readAllBytes()
  if (process.waitFor() != 0) sys.error("git cat-file failed for " + path)
  bytes
}
def changedScalaPaths(): Seq[String] = Seq(
  Seq("git", "diff", "--cached", "--name-only", "-z", "--no-renames", "--", "*.scala"),
  Seq("git", "diff", "--name-only", "-z", "--no-renames", "--", "*.scala"),
  Seq("git", "ls-files", "--others", "--exclude-standard", "-z", "--", "*.scala")
).flatMap { command =>
  val process = new ProcessBuilder(command: _*).start()
  val stdout = process.getInputStream.readAllBytes()
  val stderr = process.getErrorStream.readAllBytes()
  val exit = process.waitFor()
  if (exit != 0) {
    val detail = new String(stderr, StandardCharsets.UTF_8)
    sys.error(
      "git command failed (exit " + exit + "): " + command.mkString(" ") +
        (if (detail.nonEmpty) "\nstderr: " + detail else "")
    )
  }
  new String(stdout, StandardCharsets.UTF_8).split("\u0000", -1).filter(_.nonEmpty)
}.distinct

lazy val verifyPinnedLedger = taskKey[Unit]("Verify all build pins against the dependency ledger")
lazy val contractTest = taskKey[Unit]("Run AWS-free build contract checks")
lazy val validateStorageAwsContract =
  taskKey[Unit]("Require explicitly enabled and bounded storage AWS contract test properties")
lazy val markTestRun = taskKey[Unit]("Write evidence only after every required check succeeds")
lazy val datasetValidation = taskKey[Unit]("Validate the Phase 3 dataset manifest")
lazy val phase2PackageJobs = taskKey[Seq[File]]("Stage empty Hadoop and Spark job artifacts")
lazy val phase2DockerLocal = taskKey[Unit]("Build the local Phase 2 image")
lazy val phase4HadoopBundle =
  taskKey[File]("Build the self-contained Phase 4 Hadoop application bundle")
lazy val phase6Bundle =
  taskKey[File]("Build the deployable Phase 6 Spark application bundle")
lazy val phase13ServiceRuntime =
  taskKey[File]("Stage the local-fixture service runtime and its runtime dependencies")
lazy val phase13ProductionRuntime =
  taskKey[File]("Stage the verified production service runtime and seven selectable roles")
lazy val phase13ProductionContractRuntime =
  taskKey[File]("Stage only the fixed Phase 13 MUnit runner and suites for the production image")

verifyPinnedLedger := {
  def exact(path: File, expected: String, label: String): Unit =
    if (!IO.read(path).linesIterator.exists(_.trim == expected))
      sys.error(label + " disagrees with dependency ledger")
  exact(baseDirectory.value / "project" / "build.properties", "sbt.version=" + ledger("sbt"), "sbt")
  exact(
    baseDirectory.value / "project" / "plugins.sbt",
    "addSbtPlugin(\"org.scalameta\" % \"sbt-scalafmt\" % \"" + ledger("sbt-scalafmt") + "\")",
    "sbt-scalafmt"
  )
  exact(baseDirectory.value / ".scalafmt.conf", "version = " + ledger("scalafmt"), "scalafmt")
  val docker = IO.read(baseDirectory.value / "Dockerfile")
  val pinnedBase =
    "FROM " + ledger("container-image") + ":" + ledger("container-tag") + "@" + ledger(
      "container-digest"
    )
  if (
    !docker.linesIterator
      .exists(line => line.trim == pinnedBase || line.trim == pinnedBase + " AS jobs-base")
  ) sys.error("Docker base image disagrees with dependency ledger")
  val productionBase = ledger("production-runtime-image") + ":" + ledger("production-runtime-tag") +
    "@" + ledger("production-runtime-digest")
  if (!docker.linesIterator.exists(_.trim == "ARG LOCAL_PRODUCTION_BASE=" + productionBase))
    sys.error("Production Docker base image disagrees with dependency ledger")
  if (!docker.linesIterator.exists(_.trim == "FROM ${LOCAL_PRODUCTION_BASE} AS production-base"))
    sys.error("Production Docker target is missing its pinned CPU-capable runtime base")
  if (!ledger("production-runtime-digest").matches("sha256:[0-9a-f]{64}"))
    sys.error("Malformed pinned production runtime image digest")
  if (!ledger("production-prlimit-sha256").matches("[0-9a-f]{64}"))
    sys.error("Malformed pinned production prlimit digest")
  val productionPythonSource =
    ledger("production-runtime-image") + "@" + ledger("production-runtime-digest")
  if (
    !IO
      .read(baseDirectory.value / "docs" / "dependency-ledger.md")
      .contains("\"sourceImage\": \"" + productionPythonSource + "\"")
  )
    sys.error("Production image Python source disagrees with the CPU runtime ledger pins")
  Seq(
    "io.scholarchain.production.java-runtime" -> ledger("production-runtime-java"),
    "io.scholarchain.production.python-runtime" -> ledger("production-runtime-python"),
    "io.scholarchain.production.prlimit" -> ledger("production-prlimit"),
    "io.scholarchain.production.prlimit-sha256" -> ledger("production-prlimit-sha256")
  ).foreach { case (key, value) =>
    if (!docker.contains(key + "=\"" + value + "\""))
      sys.error("Production runtime Docker metadata disagrees with dependency ledger: " + key)
  }
  if (docker.contains("scala-3.7.4") || docker.contains("modules/"))
    sys.error("Dockerfile contains unstable COPY paths")
}

contractTest := {
  verifyPinnedLedger.value
  val build = IO.read(baseDirectory.value / "build.sbt")
  val forbidden = Seq("amazonaws" + ".com", "AWS_" + "ACCESS_KEY_ID", "AWS_" + "SECRET_ACCESS_KEY")
  if (forbidden.exists(build.contains)) sys.error("AWS endpoint or credential configuration found")
  streams.value.log.info("AWS-free build contract passed; graph, scopes, and pins are local-only.")
}

datasetValidation := {
  val exit = Process(
    Seq("python", "datasets/scripts/validate_manifest.py", "--release"),
    baseDirectory.value
  ).!
  if (exit != 0) sys.error("datasetValidation failed: validate_manifest.py exited with " + exit)
  streams.value.log.info("Dataset manifest validation passed.")
}

markTestRun := {
  verifyPinnedLedger.value
  scalafmtCheckAll.value
  (Compile / scalafmtSbtCheck).value
  (Compile / compile).value
  (Test / compile).value
  (Test / test).value
  (core / Compile / compile).value
  (core / Test / compile).value
  (core / Test / test).value
  (hadoop / Compile / compile).value
  (hadoop / Test / compile).value
  (hadoop / Test / test).value
  (entityResolution / Compile / compile).value
  (entityResolution / Test / compile).value
  (entityResolution / Test / test).value
  (sparkAnalytics / Compile / compile).value
  (sparkAnalytics / Test / compile).value
  (sparkAnalytics / Test / test).value
  (storage / Compile / compile).value
  (storage / Test / compile).value
  (storage / Test / test).value
  (rag / Compile / compile).value
  (rag / Test / compile).value
  (rag / Test / test).value
  (services / Compile / compile).value
  (services / Test / compile).value
  (services / Test / test).value
  contractTest.value
  datasetValidation.value
  if ((Test / definedTests).value.isEmpty)
    sys.error("Refusing to write marker: no acceptance tests were discovered")
  val marker = baseDirectory.value / ".claude" / ".last-test-run"
  val changedPaths = changedScalaPaths()
  val deleted = changedPaths
    .filterNot(path => Files.exists(Paths.get(path)))
    .map(path => "\"" + jsonEscape(path) + "\":\"" + sha256(gitBytes(path)) + "\"")
  val json = "{\"deleted_digests\":{" + deleted.mkString(",") + "}}"
  IO.createDirectory(marker.getParentFile)
  val temporary = Files.createTempFile(marker.getParentFile.toPath, ".last-test-run-", ".tmp")
  Files.write(temporary, json.getBytes(StandardCharsets.UTF_8))
  val sourceTimes = changedPaths
    .filter(path => Files.exists(Paths.get(path)))
    .map(path => Files.getLastModifiedTime(Paths.get(path)).toMillis)
  val timestampDeadline = System.currentTimeMillis() + 2000L
  var now = System.currentTimeMillis()
  val newestSource = sourceTimes.foldLeft(0L)(math.max)
  if (newestSource > now)
    sys.error("Refusing to write marker: a changed Scala source has a future timestamp")
  while (newestSource == now) {
    if (now >= timestampDeadline)
      sys.error("Refusing to write marker: source timestamp did not become older within 2 seconds")
    Thread.sleep(math.min(10L, timestampDeadline - now))
    now = System.currentTimeMillis()
  }
  Files.setLastModifiedTime(temporary, FileTime.fromMillis(System.currentTimeMillis()))
  try
    Files.move(
      temporary,
      marker.toPath,
      StandardCopyOption.ATOMIC_MOVE,
      StandardCopyOption.REPLACE_EXISTING
    )
  catch {
    case _: java.nio.file.AtomicMoveNotSupportedException =>
      Files.move(temporary, marker.toPath, StandardCopyOption.REPLACE_EXISTING)
  }
  streams.value.log.info("Wrote test evidence marker after all required checks: " + marker)
}

phase2PackageJobs := {
  val output = baseDirectory.value / "target" / "phase2-jobs"
  IO.createDirectory(output)
  val staged = Seq(output / "hadoop.jar", output / "spark.jar")
  IO.copyFile((hadoop / Compile / packageBin).value, staged(0), preserveLastModified = true)
  IO.copyFile((sparkAnalytics / Compile / packageBin).value, staged(1), preserveLastModified = true)
  staged
}
phase2DockerLocal := {
  phase2PackageJobs.value
  val exit = Process(Seq("docker", "build", "--tag", "scholarchain:phase2-local", ".")).!
  if (exit != 0) sys.error("dockerLocal failed: docker build exited with " + exit)
}

phase13ServiceRuntime := {
  val output = baseDirectory.value / "target" / "phase13-service"
  val classpath = (services / Runtime / fullClasspath).value.map(_.data)
  val maxEntries = 512
  val maxFiles = 50000L
  val maxBytes = 512L * 1024L * 1024L
  if (classpath.isEmpty || classpath.size > maxEntries)
    sys.error("Service runtime classpath is empty or exceeds " + maxEntries + " entries")
  val normalized = classpath.map(_.toPath.toAbsolutePath.normalize())
  normalized.foreach { path =>
    if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(path))
      sys.error("Service runtime entry is missing or a symbolic link: " + path)
    if (
      !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) && !Files.isRegularFile(
        path,
        LinkOption.NOFOLLOW_LINKS
      )
    )
      sys.error("Service runtime entry is not a regular file or directory: " + path)
  }
  val (totalFiles, totalBytes) = normalized
    .map { path =>
      if (Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
        val walked = Files.walk(path)
        try
          walked
            .iterator()
            .asScala
            .map { child =>
              if (Files.isSymbolicLink(child))
                sys.error("Symbolic link in service runtime: " + child)
              if (Files.isRegularFile(child, LinkOption.NOFOLLOW_LINKS)) 1L -> Files.size(child)
              else 0L -> 0L
            }
            .foldLeft(0L -> 0L) { case ((files, bytes), (nextFiles, nextBytes)) =>
              (files + nextFiles) -> (bytes + nextBytes)
            }
        finally walked.close()
      } else 1L -> Files.size(path)
    }
    .foldLeft(0L -> 0L) { case ((files, bytes), (nextFiles, nextBytes)) =>
      (files + nextFiles) -> (bytes + nextBytes)
    }
  if (totalFiles > maxFiles) sys.error("Service runtime exceeds file limit " + maxFiles)
  if (totalBytes > maxBytes) sys.error("Service runtime exceeds byte limit " + maxBytes)
  val root = baseDirectory.value.toPath.toAbsolutePath.normalize()
  val target = output.toPath.toAbsolutePath.normalize()
  if (!target.startsWith(root) || target == root)
    sys.error("Refusing unsafe service runtime output path: " + target)
  def rejectLinkedPath(path: java.nio.file.Path): Unit = {
    var current = path.getRoot
    val parts = path.iterator()
    while (parts.hasNext) {
      current = current.resolve(parts.next())
      if (Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
        if (Files.isSymbolicLink(current))
          sys.error("Refusing linked service runtime path: " + current)
        val resolved = current.toRealPath()
        if (resolved != current.toAbsolutePath.normalize())
          sys.error("Refusing redirected service runtime path: " + current + " -> " + resolved)
      }
    }
  }
  val realRoot = root.toRealPath()
  rejectLinkedPath(root)
  rejectLinkedPath(target)
  val targetParent = target.getParent
  if (targetParent == null || targetParent.toRealPath() != realRoot.resolve("target").normalize())
    sys.error("Service runtime staging parent is not the repository target directory")
  if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
    if (!Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS))
      sys.error("Refusing to replace non-directory service runtime output: " + target)
    val existing = Files.walk(target)
    try
      existing.iterator().asScala.foreach { path =>
        rejectLinkedPath(path)
        if (
          Files.exists(path, LinkOption.NOFOLLOW_LINKS) && !path.toRealPath().startsWith(realRoot)
        )
          sys.error("Existing service runtime content escapes repository: " + path)
      }
    finally existing.close()
  }
  val classesDir = output / "classes"
  val libDir = output / "lib"
  // The generated target subtree and every existing component are validated before replacement.
  IO.delete(output)
  IO.createDirectory(classesDir)
  IO.createDirectory(libDir)
  val entries = classpath.zipWithIndex.map { case (entry, index) =>
    if (entry.isDirectory) {
      val destination = classesDir / f"$index%04d"
      IO.copyDirectory(entry, destination, overwrite = true, preserveLastModified = false)
      val walked = Files.walk(entry.toPath)
      val sourceFiles =
        try
          walked
            .iterator()
            .asScala
            .filter(path => Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
            .toSeq
            .sortBy(_.toString)
        finally walked.close()
      val material = sourceFiles
        .map { path =>
          val relative = entry.toPath.relativize(path)
          val copied = destination.toPath.resolve(relative)
          val before = sha256(Files.readAllBytes(path))
          val after = sha256(Files.readAllBytes(copied))
          if (before != after) sys.error("Service class copy hash mismatch: " + relative)
          relative.toString + ":" + before
        }
        .mkString("\n")
      "classes/" + f"$index%04d" -> sha256(material.getBytes(StandardCharsets.UTF_8))
    } else {
      val digest = sha256(Files.readAllBytes(entry.toPath))
      val destinationName = f"$index%04d-" + digest + ".jar"
      val destination = libDir / destinationName
      IO.copyFile(entry, destination, preserveLastModified = false)
      if (sha256(Files.readAllBytes(destination.toPath)) != digest)
        sys.error("Service dependency copy hash mismatch: " + destinationName)
      "lib/" + destinationName -> digest
    }
  }
  val relativeClasspath = entries.map(_._1).mkString(":")
  IO.write(output / "classpath.txt", relativeClasspath + "\n")
  val identityMaterial = entries.map { case (path, digest) => path + " " + digest }.mkString("\n")
  val identity = sha256(identityMaterial.getBytes(StandardCharsets.UTF_8))
  IO.write(
    output / "manifest.txt",
    "kind=local-fixture-service-runtime\nidentity-sha256=" + identity +
      "\nclasspath-entries=" + entries.size + "\n" + identityMaterial + "\n"
  )
  output
}

phase13ProductionRuntime := {
  val fixtureStage = phase13ServiceRuntime.value
  val productionMain = "edu/uic/scholarchain/services/ProductionServiceMain.class"
  val classes = fixtureStage / "classes"
  val mainFiles = {
    val walked = Files.walk(classes.toPath)
    try
      walked
        .iterator()
        .asScala
        .filter(path => path.getFileName.toString == "ProductionServiceMain.class")
        .toVector
    finally walked.close()
  }
  if (mainFiles.isEmpty)
    sys.error(
      "ProductionServiceMain is absent; production runtime packaging is blocked on service-engineer"
    )
  if (
    mainFiles.size != 1 || mainFiles.head.toString
      .replace('\\', '/')
      .endsWith("/" + productionMain) == false
  )
    sys.error("ProductionServiceMain classpath location is ambiguous or invalid")
  val output = baseDirectory.value / "target" / "phase13-production"
  val root = baseDirectory.value.toPath.toAbsolutePath.normalize()
  val target = output.toPath.toAbsolutePath.normalize()
  if (!target.startsWith(root.resolve("target")) || target == root.resolve("target"))
    sys.error("Refusing unsafe production runtime output path: " + target)
  def verifyProductionPath(path: java.nio.file.Path): Unit = {
    if (!path.toAbsolutePath.normalize().startsWith(target) || path == target)
      sys.error("Refusing production runtime path outside its target: " + path)
    val realRoot = root.toRealPath()
    if (
      realRoot != root || Files.isSymbolicLink(target) ||
      (Files.exists(target, LinkOption.NOFOLLOW_LINKS) && target.toRealPath() != target)
    )
      sys.error("Refusing redirected production runtime root: " + target)
    var current = target
    val parts = target.relativize(path.toAbsolutePath.normalize()).iterator()
    while (parts.hasNext) {
      current = current.resolve(parts.next())
      if (Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
        if (Files.isSymbolicLink(current) || !current.toRealPath().startsWith(realRoot))
          sys.error("Refusing linked or redirected production runtime path: " + current)
      }
    }
  }
  if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
    if (Files.isSymbolicLink(target) || !Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS))
      sys.error("Refusing unsafe existing production runtime path: " + target)
    verifyProductionPath(target.resolve("python-runtime"))
    // Infra writes this post-stage identity receipt for Docker. Keep it outside
    // the SBT runtime manifest to avoid a self-referential package hash.
    val binding = target.resolve("application-binding.json")
    verifyProductionPath(binding)
    if (
      Files.exists(binding, LinkOption.NOFOLLOW_LINKS) &&
      (!Files.isRegularFile(binding, LinkOption.NOFOLLOW_LINKS) || Files.size(binding) > 16384L)
    )
      sys.error("Refusing invalid or oversized infra-owned application binding: " + binding)
  }
  // The CPU wheel stage is an immutable input owned by the acquisition workflow.
  // Replace only this task's generated application products and receipts.
  IO.createDirectory(output)
  val generatedNames = Seq(
    "classes",
    "lib",
    "model",
    "bin",
    "classpath.txt",
    "manifest.txt",
    "production-roles.txt",
    "production-main.txt",
    "production-manifest.txt"
  )
  // application-binding.json is intentionally not generated or deleted here.
  generatedNames.foreach { name =>
    val generated = target.resolve(name)
    verifyProductionPath(generated)
    if (Files.exists(generated, LinkOption.NOFOLLOW_LINKS)) {
      if (Files.isDirectory(generated, LinkOption.NOFOLLOW_LINKS)) {
        val walked = Files.walk(generated)
        try
          walked
            .iterator()
            .asScala
            .foreach(path =>
              if (Files.isSymbolicLink(path) || !path.toRealPath().startsWith(root))
                sys.error("Refusing linked or redirected generated production output: " + path)
            )
        finally walked.close()
      } else if (!Files.isRegularFile(generated, LinkOption.NOFOLLOW_LINKS))
        sys.error("Refusing non-file generated production output: " + generated)
      IO.delete(generated.toFile)
    }
  }
  IO.copyDirectory(fixtureStage, output, overwrite = true, preserveLastModified = false)
  val roles = Seq("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
  IO.write(output / "production-roles.txt", roles.mkString("\n") + "\n")
  IO.write(output / "production-main.txt", "edu.uic.scholarchain.services.ProductionServiceMain\n")
  val modelAssetPins = Seq(
    (
      "onnx/model.onnx",
      90405214L,
      "sha256",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
      "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
    ),
    (
      "tokenizer.json",
      466247L,
      "git",
      "cb202bfe2e3c98645018a6d12f182a434c9d3e02",
      "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"
    ),
    (
      "README.md",
      10502L,
      "git",
      "44af2e3b0fa3a0b6239e48422972bf755f28fde0",
      "dcd602d2fd35c203a247304a06fec6654a12f7941b739f9221a064fe8dc3b7f0"
    ),
    (
      "config.json",
      612L,
      "git",
      "72b987fd805cfa2b58c4c8c952b274a11bfd5a00",
      "953f9c0d463486b10a6871cc2fd59f223b2c70184f49815e7efbcab5d8908b41"
    ),
    (
      "tokenizer_config.json",
      350L,
      "git",
      "c79f2b6a0cea6f4b564fed1938984bace9d30ff0",
      "acb92769e8195aabd29b7b2137a9e6d6e25c476a4f15aa4355c233426c61576b"
    ),
    (
      "special_tokens_map.json",
      112L,
      "git",
      "e7b0375001f109a6b8873d756ad4f7bbb15fbaa5",
      "303df45a03609e4ead04bc3dc1536d0ab19b5358db685b6f3da123d05ec200e3"
    )
  )
  def canonicalLedgerLineEndings(value: String): String =
    value.replace("\r\n", "\n").replace("\r", "\n")
  if (
    canonicalLedgerLineEndings("first\nsecond") !=
      canonicalLedgerLineEndings("first\r\nsecond")
  )
    sys.error("Ledger newline normalization is inconsistent")
  val ledgerPins = canonicalLedgerLineEndings(
    IO.read(baseDirectory.value / "docs" / "dependency-ledger.md")
  )
  val pinBegin = "<!-- BEGIN SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->"
  val pinEnd = "<!-- END SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->"
  if (
    ledgerPins.split(java.util.regex.Pattern.quote(pinBegin), -1).length != 2 ||
    ledgerPins.split(java.util.regex.Pattern.quote(pinEnd), -1).length != 2
  )
    sys.error("Production runtime pin section is missing or duplicated in dependency ledger")
  val pinSection = ledgerPins.substring(ledgerPins.indexOf(pinBegin), ledgerPins.indexOf(pinEnd))
  def verifyInputPath(path: java.nio.file.Path): Unit = {
    val normalized = path.toAbsolutePath.normalize()
    if (!normalized.startsWith(root))
      sys.error("Refusing production build input outside repository: " + path)
    var current = root
    val parts = root.relativize(normalized).iterator()
    while (parts.hasNext) {
      current = current.resolve(parts.next())
      if (
        Files.exists(current, LinkOption.NOFOLLOW_LINKS) &&
        (Files.isSymbolicLink(current) || !current.toRealPath().startsWith(root))
      )
        sys.error("Refusing linked or redirected production build input: " + current)
    }
  }
  modelAssetPins.foreach { case (relative, size, digestKind, expected, actualSha256) =>
    val requiredPin = "\"path\": \"" + relative + "\",\n        \"bytes\": " + size +
      ",\n        \"digestKind\": \"" + digestKind + "\",\n        \"expectedDigest\": \"" +
      expected + "\",\n        \"sha256\": \"" + actualSha256 + "\""
    if (!pinSection.contains(requiredPin))
      sys.error("Accepted MiniLM asset pin is missing from the dependency ledger: " + relative)
  }
  val workerPinMatches =
    """"path": "scripts/phase13/local_minilm_worker\.py",\s*"sha256": "([0-9a-f]{64})"""".r
      .findAllMatchIn(pinSection)
      .toVector
  if (workerPinMatches.size != 1)
    sys.error("Production MiniLM worker pin is missing or duplicated in the dependency ledger")
  val workerPinnedSha256 = workerPinMatches.head.group(1)
  val workerSource = baseDirectory.value / "scripts" / "phase13" / "local_minilm_worker.py"
  verifyInputPath(workerSource.toPath)
  if (
    Files.isSymbolicLink(workerSource.toPath) ||
    !Files.isRegularFile(workerSource.toPath, LinkOption.NOFOLLOW_LINKS) ||
    sha256(Files.readAllBytes(workerSource.toPath)) != workerPinnedSha256
  )
    sys.error("Production MiniLM worker does not match its pinned build input")
  val modelRoot = baseDirectory.value.toPath.resolve("target").resolve("phase8-model").normalize()
  verifyInputPath(modelRoot)
  if (
    !modelRoot.startsWith(root.resolve("target")) || Files.isSymbolicLink(modelRoot) ||
    !Files
      .isDirectory(modelRoot, LinkOption.NOFOLLOW_LINKS) || !modelRoot.toRealPath().startsWith(root)
  )
    sys.error("Accepted MiniLM model asset root is absent or unsafe")
  val modelOutput = output.toPath.resolve("model")
  val workerOutput = output.toPath.resolve("bin").resolve("local_minilm_worker.py")
  verifyProductionPath(modelOutput)
  Files.createDirectories(modelOutput)
  modelAssetPins.foreach {
    case (relative, expectedBytes, digestKind, expectedDigest, expectedSha256) =>
      val relativePath = Paths.get(relative)
      if (
        relativePath.isAbsolute || relativePath
          .iterator()
          .asScala
          .exists(part => part.toString.isEmpty || part.toString == "." || part.toString == "..")
      )
        sys.error("Unsafe accepted MiniLM asset path: " + relative)
      val source = modelRoot.resolve(relativePath).normalize()
      verifyInputPath(source)
      if (
        !source.startsWith(modelRoot) || Files.isSymbolicLink(source) ||
        !Files
          .isRegularFile(source, LinkOption.NOFOLLOW_LINKS) || Files.size(source) != expectedBytes
      )
        sys.error("Accepted MiniLM model asset is missing or has an unexpected size: " + relative)
      val bytes = Files.readAllBytes(source)
      val actualSha256 = sha256(bytes)
      val gitBlobSha1 = MessageDigest
        .getInstance("SHA-1")
        .digest(
          ("blob " + expectedBytes + "\u0000").getBytes(StandardCharsets.US_ASCII) ++ bytes
        )
        .map(b => "%02x".format(b & 0xff))
        .mkString
      if (
        actualSha256 != expectedSha256 ||
        (digestKind == "sha256" && actualSha256 != expectedDigest) ||
        (digestKind == "git" && gitBlobSha1 != expectedDigest) ||
        (digestKind != "sha256" && digestKind != "git")
      )
        sys.error("Accepted MiniLM model asset hash mismatch: " + relative)
      val destination = modelOutput.resolve(relativePath)
      verifyProductionPath(destination)
      Files.createDirectories(destination.getParent)
      verifyProductionPath(destination)
      Files.copy(source, destination)
      verifyProductionPath(destination)
      if (
        Files.size(destination) != expectedBytes || sha256(
          Files.readAllBytes(destination)
        ) != expectedSha256
      )
        sys.error("Staged MiniLM model asset hash mismatch: " + relative)
  }
  verifyProductionPath(workerOutput)
  Files.createDirectories(workerOutput.getParent)
  verifyProductionPath(workerOutput)
  Files.copy(workerSource.toPath, workerOutput)
  verifyProductionPath(workerOutput)
  if (
    sha256(Files.readAllBytes(workerOutput)) !=
      workerPinnedSha256
  )
    sys.error("Staged production MiniLM worker hash mismatch")
  val runtimeFiles = {
    val appPaths = Seq("classes", "lib", "model", "bin").map(output.toPath.resolve(_)) ++ Seq(
      "classpath.txt",
      "manifest.txt",
      "production-roles.txt",
      "production-main.txt"
    ).map(output.toPath.resolve(_))
    appPaths.flatMap { path =>
      if (Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
        val walked = Files.walk(path)
        try
          walked
            .iterator()
            .asScala
            .filter(p => Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
            .toVector
        finally walked.close()
      } else if (Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) Vector(path)
      else Vector.empty
    }
  }
  if (
    runtimeFiles.size > 50000 || runtimeFiles
      .map(path => Files.size(path))
      .sum > 512L * 1024L * 1024L
  )
    sys.error("Production runtime exceeds its file or byte bound")
  val material = runtimeFiles.sortBy(_.toString).map { path =>
    val bytes = Files.readAllBytes(path)
    output.toPath.relativize(path).toString.replace('\\', '/') + " " + sha256(bytes)
  }
  IO.write(
    output / "production-manifest.txt",
    "kind=production-service-runtime\nmain=" +
      "edu.uic.scholarchain.services.ProductionServiceMain\nroles=" + roles.mkString(",") +
      "\nidentity-sha256=" + sha256(material.mkString("\n").getBytes(StandardCharsets.UTF_8)) +
      "\n" + material.mkString("\n") + "\n"
  )
  output
}

phase13ProductionContractRuntime := {
  // Keep the test mount separate from the production runtime. A fresh root Test
  // compile is required, and the production classes remain first at invocation.
  (root / Test / compile).value
  val production = phase13ProductionRuntime.value
  val rootPath = baseDirectory.value.toPath.toAbsolutePath.normalize()
  val targetRoot = rootPath.resolve("target")
  val output = targetRoot.resolve("phase13-production-contract-tests")
  val classesRoot = (root / Test / classDirectory).value.toPath.toAbsolutePath.normalize()
  val runtimeLib = production.toPath.resolve("lib")
  val runnerPrefix = "edu/uic/scholarchain/tests/phase13/ProductionImageTestRunner"
  val suitePrefixes = Vector(
    "edu/uic/scholarchain/services/ProductionHttpRagRpcBoundarySuite",
    "edu/uic/scholarchain/storage/ProductionDurableHttpWorkerIntegrationSuite"
  )
  val testDependencyClasspath =
    (root / Test / managedClasspath).value.map(_.data.toPath.toAbsolutePath.normalize())
  if (
    rootPath.toRealPath() != rootPath || Files.isSymbolicLink(targetRoot) ||
    !targetRoot.toRealPath().startsWith(rootPath)
  )
    sys.error("Refusing redirected production contract-test target root")
  if (!output.startsWith(targetRoot) || output == targetRoot)
    sys.error("Refusing unsafe production contract-test output path: " + output)
  def verifyOutput(path: java.nio.file.Path): Unit = {
    val normalized = path.toAbsolutePath.normalize()
    if (!normalized.startsWith(output) || normalized == output)
      sys.error("Refusing contract-test path outside its output: " + path)
    var current = output
    val parts = output.relativize(normalized).iterator()
    while (parts.hasNext) {
      current = current.resolve(parts.next())
      if (
        Files.exists(current, LinkOption.NOFOLLOW_LINKS) &&
        (Files.isSymbolicLink(current) || !current.toRealPath().startsWith(rootPath))
      )
        sys.error("Refusing linked or redirected contract-test output: " + current)
    }
  }
  if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) {
    if (Files.isSymbolicLink(output) || !Files.isDirectory(output, LinkOption.NOFOLLOW_LINKS))
      sys.error("Refusing unsafe existing contract-test output: " + output)
    val walk = Files.walk(output)
    try
      walk
        .iterator()
        .asScala
        .foreach(path =>
          if (Files.isSymbolicLink(path) || !path.toRealPath().startsWith(rootPath))
            sys.error("Refusing linked or redirected existing contract-test output: " + path)
        )
    finally walk.close()
    IO.delete(output.toFile)
  }
  IO.createDirectory(output.toFile)
  val classesOut = output.resolve("classes")
  val libOut = output.resolve("lib")
  Files.createDirectories(classesOut)
  Files.createDirectories(libOut)
  def className(path: java.nio.file.Path): String =
    path.toString.replace('\\', '/').stripSuffix(".class")
  def selectedClass(path: java.nio.file.Path): Boolean = {
    if (!path.getFileName.toString.endsWith(".class")) false
    else {
      val name = className(classesRoot.relativize(path))
      (name == runnerPrefix || name.startsWith(runnerPrefix + "$")) ||
      suitePrefixes.exists(prefix => name == prefix || name.startsWith(prefix + "$"))
    }
  }
  if (
    !classesRoot.startsWith(targetRoot) || Files.isSymbolicLink(classesRoot) ||
    !Files.isDirectory(classesRoot, LinkOption.NOFOLLOW_LINKS) ||
    !classesRoot.toRealPath().startsWith(rootPath)
  )
    sys.error("Fresh root Test class directory is missing or unsafe")
  val classWalk = Files.walk(classesRoot)
  val selectedClasses =
    try classWalk.iterator().asScala.filter(selectedClass).toVector.sortBy(_.toString)
    finally classWalk.close()
  val requiredPrefixes = runnerPrefix +: suitePrefixes
  requiredPrefixes.foreach(prefix =>
    if (
      !selectedClasses.exists(path => {
        val name = className(classesRoot.relativize(path))
        name == prefix || name.startsWith(prefix + "$")
      })
    ) sys.error("Fresh Test compile is missing required class prefix: " + prefix)
  )
  if (selectedClasses.size > 128)
    sys.error("Production contract-test class count exceeds 128: " + selectedClasses.size)
  selectedClasses.foreach { source =>
    if (
      Files.isSymbolicLink(source) || !Files.isRegularFile(source, LinkOption.NOFOLLOW_LINKS) ||
      !source.toRealPath().startsWith(rootPath)
    )
      sys.error("Refusing unsafe production contract-test class: " + source)
    val relative = classesRoot.relativize(source)
    val destination = classesOut.resolve(relative)
    verifyOutput(destination)
    Files.createDirectories(destination.getParent)
    Files.copy(source, destination)
    if (sha256(Files.readAllBytes(source)) != sha256(Files.readAllBytes(destination)))
      sys.error("Production contract-test class copy hash mismatch: " + relative)
  }

  // Keep only the resolved MUnit/test-interface closure absent from production.
  // Root Test's Hadoop/Spark dependencies are intentionally not copied.
  if (!Files.isDirectory(runtimeLib, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(runtimeLib))
    sys.error("Production runtime library directory is missing or unsafe")
  val runtimeLibWalk = Files.list(runtimeLib)
  val runtimeJarHashes =
    try
      runtimeLibWalk
        .iterator()
        .asScala
        .filter(_.getFileName.toString.endsWith(".jar"))
        .map(path => sha256(Files.readAllBytes(path)))
        .toSet
    finally runtimeLibWalk.close()
  val frameworkName =
    "^(munit_3|munit-diff_3)-[^/]+\\.jar$|^(junit-interface|test-interface|junit|hamcrest|hamcrest-core)-[^/]+\\.jar$"
  val candidateJars = testDependencyClasspath
    .filter(_.getFileName.toString.endsWith(".jar"))
    .filter(path => path.getFileName.toString.matches(frameworkName))
    .filter(path => !runtimeJarHashes.contains(sha256(Files.readAllBytes(path))))
    .distinct
    .sortBy(_.getFileName.toString)
  if (!candidateJars.exists(_.getFileName.toString == "munit_3-" + ledger("munit") + ".jar"))
    sys.error("Pinned MUnit framework JAR is absent from root Test dependency closure")
  if (!candidateJars.exists(_.getFileName.toString.startsWith("test-interface-")))
    sys.error("sbt test-interface JAR is absent from root Test dependency closure")
  if (candidateJars.size > 16)
    sys.error("MUnit framework dependency closure exceeds 16 JARs: " + candidateJars.size)
  val stagedJars = candidateJars.zipWithIndex.map { case (source, index) =>
    if (
      Files.isSymbolicLink(source) || !Files.isRegularFile(source, LinkOption.NOFOLLOW_LINKS) ||
      source.toRealPath() != source
    )
      sys.error("Refusing unsafe MUnit framework dependency: " + source)
    val digest = sha256(Files.readAllBytes(source))
    val destination = libOut.resolve(f"$index%04d-" + digest + ".jar")
    verifyOutput(destination)
    Files.copy(source, destination)
    if (sha256(Files.readAllBytes(destination)) != digest)
      sys.error("MUnit framework dependency copy hash mismatch: " + source.getFileName)
    (source, destination, digest, Files.size(destination))
  }

  val stagedFiles = {
    val walk = Files.walk(output)
    try
      walk
        .iterator()
        .asScala
        .filter(path => Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
        .toVector
        .sortBy(_.toString)
    finally walk.close()
  }
  val totalBytes = stagedFiles.map(Files.size(_)).sum
  if (stagedFiles.size > 128 || totalBytes > 128L * 1024L * 1024L)
    sys.error("Production contract-test runtime exceeds 128 files or 128 MiB")
  val fileRows = stagedFiles
    .map { path =>
      val relative = output.relativize(path).toString.replace('\\', '/')
      "{\"path\":\"" + jsonEscape(relative) + "\",\"bytes\":" + Files.size(path) +
        ",\"sha256\":\"" + sha256(Files.readAllBytes(path)) + "\"}"
    }
    .mkString(",")
  val manifest =
    "{\"kind\":\"phase13-production-contract-test-runtime\",\"main\":\"edu.uic.scholarchain.tests.phase13.ProductionImageTestRunner\"," +
      "\"suites\":[\"edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite\",\"edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite\"]," +
      "\"classpath\":\"classes:lib/*\",\"files\":[" + fileRows + "],\"fileCount\":" +
      stagedFiles.size + ",\"totalBytes\":" + totalBytes + ",\"frameworkJars\":[" +
      stagedJars
        .map(row =>
          "{\"name\":\"" + jsonEscape(row._1.getFileName.toString) +
            "\",\"path\":\"lib/" + row._2.getFileName.toString + "\",\"bytes\":" + row._4 +
            ",\"sha256\":\"" + row._3 + "\"}"
        )
        .mkString(",") + "]}"
  IO.write(output.resolve("manifest.json").toFile, manifest)
  output.toFile
}

phase4HadoopBundle := {
  (hadoop / Compile / compile).value
  val outputDir = baseDirectory.value / "target" / "phase4-jobs"
  IO.createDirectory(outputDir)
  val jarFile = outputDir / "hadoop-bundle.jar"
  val manifestFile = outputDir / "manifest.json"
  val entries = new TreeMap[String, Array[Byte]]()
  val origins = scala.collection.mutable.Map.empty[String, String]
  val services = scala.collection.mutable.Map.empty[String, scala.collection.mutable.Set[String]]
  def addEntry(name0: String, bytes: Array[Byte], origin: String): Unit = {
    val rawName = name0.replace('\\', '/')
    val legalNotice = rawName.matches("(?i)META-INF/(LICENSE|NOTICE)([-.].*)?")
    val name =
      if (legalNotice)
        "META-INF/licenses/" + new File(origin).getName
          .replaceAll("[^A-Za-z0-9_.-]", "_") + "/" + rawName
      else rawName
    if (
      name.nonEmpty && !name.endsWith("/") &&
      !name.substring(name.lastIndexOf('/') + 1).equalsIgnoreCase("module-info.class") &&
      !name.matches("(?i).*\\.(sf|rsa|dsa)$") &&
      !name.equalsIgnoreCase("META-INF/MANIFEST.MF")
    ) {
      if (name.startsWith("META-INF/services/")) {
        val values = services.getOrElseUpdate(name, scala.collection.mutable.Set.empty)
        new String(bytes, StandardCharsets.UTF_8)
          .split("\\r?\\n")
          .iterator
          .map(_.trim)
          .filter(_.nonEmpty)
          .foreach(values += _)
      } else {
        entries.get(name) match {
          case null =>
            entries.put(name, bytes)
            origins.update(name, origin)
          case previous if !Arrays.equals(previous, bytes) =>
            sys.error(
              "Conflicting bundle entry " + name + " from " + origins(name) + " and " + origin
            )
          case _ => ()
        }
      }
    }
  }
  def addPath(path: File): Unit = {
    if (path.isDirectory) {
      val walked = Files.walk(path.toPath)
      try
        walked.forEach { child =>
          if (Files.isRegularFile(child))
            addEntry(
              path.toPath.relativize(child).toString,
              Files.readAllBytes(child),
              path.getAbsolutePath
            )
        }
      finally walked.close()
    } else if (path.getName.endsWith(".jar")) {
      val zip = new ZipFile(path)
      try {
        val it = zip.entries()
        while (it.hasMoreElements) {
          val entry = it.nextElement()
          if (!entry.isDirectory)
            addEntry(entry.getName, zip.getInputStream(entry).readAllBytes(), path.getAbsolutePath)
        }
      } finally zip.close()
    }
  }
  (hadoop / Runtime / fullClasspath).value.map(_.data).foreach(addPath)
  services.foreach { case (name, values) =>
    val bytes = (values.toSeq.sorted.mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8)
    entries.put(name, bytes)
  }
  val output = new ZipOutputStream(new BufferedOutputStream(Files.newOutputStream(jarFile.toPath)))
  try {
    val manifest =
      "Manifest-Version: 1.0\nMain-Class: edu.uic.scholarchain.hadoop.Phase4Main\n\n"
        .getBytes(StandardCharsets.UTF_8)
    val manifestEntry = new ZipEntry("META-INF/MANIFEST.MF")
    manifestEntry.setTime(0L)
    output.putNextEntry(manifestEntry)
    output.write(manifest)
    output.closeEntry()
    entries.forEach { (name, bytes) =>
      val entry = new ZipEntry(name)
      entry.setTime(0L)
      output.putNextEntry(entry)
      output.write(bytes)
      output.closeEntry()
    }
  } finally output.close()
  val digest = sha256(Files.readAllBytes(jarFile.toPath))
  IO.write(
    manifestFile,
    "{\"artifact\":\"" + jarFile.getName + "\",\"sha256\":\"" + digest +
      "\",\"entries\":" + entries.size + "}"
  )
  jarFile
}

phase6Bundle := {
  (sparkAnalytics / Compile / compile).value
  val outputDir = baseDirectory.value / "target" / "phase6-bundle"
  IO.createDirectory(outputDir)
  val jarFile = outputDir / "spark-bundle.jar"
  val manifestFile = outputDir / "manifest.json"
  val entries = new TreeMap[String, Array[Byte]]()
  val origins = scala.collection.mutable.Map.empty[String, String]
  val services = scala.collection.mutable.Map.empty[String, scala.collection.mutable.Set[String]]
  def provided(name: String): Boolean = {
    val lower = name.toLowerCase
    lower.contains("spark-") || lower.startsWith("spark_") ||
    lower.contains("hadoop-") || lower.startsWith("hadoop_") ||
    lower.startsWith("scala-compiler") || lower.startsWith("scala3-compiler")
  }
  def addEntry(name0: String, bytes: Array[Byte], origin: String): Unit = {
    val rawName = name0.replace('\\', '/')
    val legalNotice = rawName.matches("(?i)META-INF/(LICENSE|NOTICE)([-.].*)?")
    val name =
      if (legalNotice)
        "META-INF/licenses/" + new File(origin).getName
          .replaceAll("[^A-Za-z0-9_.-]", "_") + "/" + rawName
      else rawName
    if (
      name.nonEmpty && !name.endsWith("/") &&
      !name.substring(name.lastIndexOf('/') + 1).equalsIgnoreCase("module-info.class") &&
      !name.matches("(?i).*\\.(sf|rsa|dsa)$") &&
      !name.equalsIgnoreCase("META-INF/MANIFEST.MF")
    ) {
      if (name.startsWith("META-INF/services/")) {
        val values = services.getOrElseUpdate(name, scala.collection.mutable.Set.empty)
        new String(bytes, StandardCharsets.UTF_8)
          .split("\\r?\\n")
          .iterator
          .map(_.trim)
          .filter(_.nonEmpty)
          .foreach(values += _)
      } else {
        entries.get(name) match {
          case null => entries.put(name, bytes); origins.update(name, origin)
          case previous if !Arrays.equals(previous, bytes) =>
            sys.error(
              "Conflicting Phase 6 bundle entry " + name + " from " + origins(
                name
              ) + " and " + origin
            )
          case _ => ()
        }
      }
    }
  }
  def addPath(path: File): Unit = {
    if (path.isDirectory) {
      val walked = Files.walk(path.toPath)
      try
        walked.forEach { child =>
          if (Files.isRegularFile(child))
            addEntry(
              path.toPath.relativize(child).toString,
              Files.readAllBytes(child),
              path.getAbsolutePath
            )
        }
      finally walked.close()
    } else if (path.getName.endsWith(".jar") && !provided(path.getName)) {
      val zip = new ZipFile(path)
      try {
        val it = zip.entries()
        while (it.hasMoreElements) {
          val entry = it.nextElement()
          if (!entry.isDirectory)
            addEntry(entry.getName, zip.getInputStream(entry).readAllBytes(), path.getAbsolutePath)
        }
      } finally zip.close()
    }
  }
  (sparkAnalytics / Runtime / fullClasspath).value.map(_.data).foreach(addPath)
  services.foreach { case (name, values) =>
    entries.put(name, (values.toSeq.sorted.mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8))
  }
  val output = new ZipOutputStream(new BufferedOutputStream(Files.newOutputStream(jarFile.toPath)))
  try {
    val manifest =
      "Manifest-Version: 1.0\nMain-Class: edu.uic.scholarchain.spark.Phase6Main\n\n".getBytes(
        StandardCharsets.UTF_8
      )
    val manifestEntry = new ZipEntry("META-INF/MANIFEST.MF")
    manifestEntry.setTime(0L); output.putNextEntry(manifestEntry); output.write(manifest);
    output.closeEntry()
    entries.forEach { (name, bytes) =>
      val entry = new ZipEntry(name); entry.setTime(0L); output.putNextEntry(entry);
      output.write(bytes); output.closeEntry()
    }
  } finally output.close()
  val digest = sha256(Files.readAllBytes(jarFile.toPath))
  IO.write(
    manifestFile,
    "{\"artifact\":\"" + jarFile.getName + "\",\"sha256\":\"" + digest + "\",\"entries\":" + entries.size + "}"
  )
  jarFile
}

addCommandAlias("fmt", ";scalafmtAll;Compile/scalafmtSbt")
addCommandAlias("check", ";markTestRun")
addCommandAlias("packageJobs", ";phase2PackageJobs")
addCommandAlias("phase4Bundle", ";phase4HadoopBundle")
addCommandAlias("dockerLocal", ";phase2DockerLocal")
