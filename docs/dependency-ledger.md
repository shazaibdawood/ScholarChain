# ScholarChain dependency ledger (Phase 2)

The first table is the single machine-readable authority for all pinned build values. Keys are unique; version-only edits transfer to `dependency-updater` after this initial repair.

| key | value |
|---|---|
| scala | 3.7.4 |
| sbt | 1.11.7 |
| sbt-scalafmt | 2.5.5 |
| scalafmt | 3.11.5 |
| hadoop | 3.4.2 |
| spark | 3.5.7 |
| upickle | 4.1.0 |
| config | 1.4.3 |
| munit | 1.1.1 |
| slf4j-simple | 2.0.17 |
| aws-sdk-signing | 2.55.16 |
| jdk | 17.0.20.1+1 |
| container-image | eclipse-temurin |
| container-tag | 17.0.20.1_1-jre-jammy |
| container-digest | sha256:b3054a20e1a851574cdb1692dd0db5310c647e62214a2a7abecbec1b9e3ae8f1 |
| production-runtime-image | scholarchain-phase6-normal-check |
| production-runtime-tag | t12-20261020 |
| production-runtime-digest | sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf |
| production-runtime-java | 17.0.20+8 |
| production-runtime-python | 3.12.3 |
| production-prlimit | 2.39.3 |
| production-prlimit-sha256 | 17064f67e650d6152a6902b013aab496b54c87587c8eea6f5023aafee6154069 |

<!-- BEGIN SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->
```json
{
  "schema": "scholarchain.phase13.production-runtime-pins.v1",
  "targetPlatform": "linux/amd64",
  "python": {
    "implementation": "CPython",
    "version": "3.12.3",
    "sourceImage": "scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf"
  },
  "runtimeLimits": {
    "maximumWheelhouseBytes": 134217728,
    "maximumArtifactBytes": 134217728,
    "maximumExpandedRuntimeBytes": 536870912,
    "maximumRuntimeFiles": 50000,
    "maximumMetadataBytes": 4194304,
    "maximumDownloadSeconds": 300
  },
  "directPackages": [
    {
      "name": "numpy",
      "version": "2.4.1"
    },
    {
      "name": "onnxruntime",
      "version": "1.24.2"
    },
    {
      "name": "tokenizers",
      "version": "0.22.2"
    }
  ],
  "pinnedWheelClosure": [
    {
      "name": "annotated-doc",
      "version": "0.0.4"
    },
    {
      "name": "anyio",
      "version": "4.12.1"
    },
    {
      "name": "certifi",
      "version": "2026.1.4"
    },
    {
      "name": "click",
      "version": "8.3.1"
    },
    {
      "name": "filelock",
      "version": "3.24.3"
    },
    {
      "name": "flatbuffers",
      "version": "25.12.19"
    },
    {
      "name": "fsspec",
      "version": "2026.2.0"
    },
    {
      "name": "h11",
      "version": "0.16.0"
    },
    {
      "name": "hf-xet",
      "version": "1.3.1"
    },
    {
      "name": "httpcore",
      "version": "1.0.9"
    },
    {
      "name": "httpx",
      "version": "0.28.1"
    },
    {
      "name": "huggingface-hub",
      "version": "1.5.0"
    },
    {
      "name": "idna",
      "version": "3.11"
    },
    {
      "name": "markdown-it-py",
      "version": "4.0.0"
    },
    {
      "name": "mdurl",
      "version": "0.1.2"
    },
    {
      "name": "mpmath",
      "version": "1.3.0"
    },
    {
      "name": "numpy",
      "version": "2.4.1"
    },
    {
      "name": "onnxruntime",
      "version": "1.24.2"
    },
    {
      "name": "packaging",
      "version": "24.2"
    },
    {
      "name": "protobuf",
      "version": "6.33.5"
    },
    {
      "name": "pygments",
      "version": "2.19.2"
    },
    {
      "name": "pyyaml",
      "version": "6.0.3"
    },
    {
      "name": "rich",
      "version": "14.3.3"
    },
    {
      "name": "shellingham",
      "version": "1.5.4"
    },
    {
      "name": "sympy",
      "version": "1.14.0"
    },
    {
      "name": "tokenizers",
      "version": "0.22.2"
    },
    {
      "name": "tqdm",
      "version": "4.67.3"
    },
    {
      "name": "typer",
      "version": "0.24.1"
    },
    {
      "name": "typing-extensions",
      "version": "4.15.0"
    }
  ],
  "closureCounts": {
    "total": 29,
    "direct": 3,
    "additionalMetadataObservations": 26
  },
  "acceptedMiniLm": {
    "modelId": "sentence-transformers/all-MiniLM-L6-v2",
    "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "artifactSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "dimension": 384,
    "licenseId": "Apache-2.0",
    "settingsHash": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e",
    "assets": [
      {
        "path": "onnx/model.onnx",
        "bytes": 90405214,
        "digestKind": "sha256",
        "expectedDigest": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
        "sha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
      },
      {
        "path": "tokenizer.json",
        "bytes": 466247,
        "digestKind": "git",
        "expectedDigest": "cb202bfe2e3c98645018a6d12f182a434c9d3e02",
        "sha256": "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"
      },
      {
        "path": "README.md",
        "bytes": 10502,
        "digestKind": "git",
        "expectedDigest": "44af2e3b0fa3a0b6239e48422972bf755f28fde0",
        "sha256": "dcd602d2fd35c203a247304a06fec6654a12f7941b739f9221a064fe8dc3b7f0"
      },
      {
        "path": "config.json",
        "bytes": 612,
        "digestKind": "git",
        "expectedDigest": "72b987fd805cfa2b58c4c8c952b274a11bfd5a00",
        "sha256": "953f9c0d463486b10a6871cc2fd59f223b2c70184f49815e7efbcab5d8908b41"
      },
      {
        "path": "tokenizer_config.json",
        "bytes": 350,
        "digestKind": "git",
        "expectedDigest": "c79f2b6a0cea6f4b564fed1938984bace9d30ff0",
        "sha256": "acb92769e8195aabd29b7b2137a9e6d6e25c476a4f15aa4355c233426c61576b"
      },
      {
        "path": "special_tokens_map.json",
        "bytes": 112,
        "digestKind": "git",
        "expectedDigest": "e7b0375001f109a6b8873d756ad4f7bbb15fbaa5",
        "sha256": "303df45a03609e4ead04bc3dc1536d0ab19b5358db685b6f3da123d05ec200e3"
      }
    ]
  },
  "pythonWorker": {
    "path": "scripts/phase13/local_minilm_worker.py",
    "sha256": "2c4bb8a4d32e8195f3d7d4cb023724ded34fc676cd6f334bc7a5250b53849007"
  }
}
```
<!-- END SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->

Official sources: Scala [Maven Central](https://repo.maven.apache.org/maven2/org/scala-lang/scala3-compiler_3/3.7.4/scala3-compiler_3-3.7.4.pom), sbt [launcher](https://repo.maven.apache.org/maven2/org/scala-sbt/sbt-launch/1.11.7/sbt-launch-1.11.7.jar), sbt-scalafmt [plugin](https://repo.maven.apache.org/maven2/org/scalameta/sbt-scalafmt_2.12_1.0/2.5.5/sbt-scalafmt_2.12_1.0-2.5.5.pom), Hadoop [Maven Central](https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-common/3.4.2/hadoop-common-3.4.2.pom), Spark [Maven Central](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql_2.13/3.5.7/spark-sql_2.13-3.5.7.pom), uPickle [Maven Central](https://repo.maven.apache.org/maven2/com/lihaoyi/upickle_3/4.1.0/upickle_3-4.1.0.pom), MUnit [Maven Central](https://repo.maven.apache.org/maven2/org/scalameta/munit_3/1.1.1/munit_3-1.1.1.pom), SLF4J [Maven Central](https://repo.maven.apache.org/maven2/org/slf4j/slf4j-simple/2.0.17/slf4j-simple-2.0.17.pom), the JDK [archive](https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.20.1%2B1/OpenJDK17U-jdk_x64_windows_hotspot_17.0.20.1_1.zip), and the container [Docker Hub API](https://hub.docker.com/v2/repositories/library/eclipse-temurin/tags/17.0.20.1_1-jre-jammy). Availability evidence is [docs/agent-runs/phase-02/official-availability.json](agent-runs/phase-02/official-availability.json); JDK archive and SHA-256 verification are [docs/agent-runs/phase-02/provisioning.json](agent-runs/phase-02/provisioning.json). The container digest was verified through the official Docker Hub API.

The storage module's normal runtime graph includes the signing-only AWS SDK v2 `http-auth-aws` and `identity-spi` artifacts, both pinned at 2.55.16 using their [http-auth-aws POM](https://repo.maven.apache.org/maven2/software/amazon/awssdk/http-auth-aws/2.55.16/http-auth-aws-2.55.16.pom) and [identity-spi POM](https://repo.maven.apache.org/maven2/software/amazon/awssdk/identity-spi/2.55.16/identity-spi-2.55.16.pom). The opt-in `storageAwsContract` configuration remains separately guarded and inherits these module dependencies; no AWS service client or credential provider is part of the default build.

The local production CPU candidate uses the exact cached `scholarchain-phase6-normal-check:t12-20261020` image digest above so it can supply CPython 3.12.3 and `prlimit` 2.39.3. Its Java runtime is explicitly 17.0.20+8, verified at image build time; this is distinct from the host build JDK 17.0.20.1+1 and is not represented as the same patch. The image build installs the already hash-verified wheel extraction at CPython's system `platlib` path so isolated `python -I` imports see the accepted packages. This is a local candidate image only; the cached build image is retained as its larger base and no registry operation is part of packaging.

Config 1.4.3 source: [Lightbend release v1.4.3](https://github.com/lightbend/config/releases/tag/v1.4.3) and [official documentation](https://github.com/lightbend/config); Maven POM verification was unavailable because network access was denied.

Scala 3 remains the application language. Spark uses Java/DataFrame-facing `_2.13` artifacts in Provided scope, avoiding Scala extension APIs; empty sources do not prove future interoperability. Hadoop and Spark runtime APIs are Provided. MUnit is Test-only and slf4j-simple is Runtime-only. uPickle is the sole JSON library.

## Gates and packaging

`fmt` runs Scala and sbt formatting. `check` invokes `markTestRun`; its `.value` dependencies may execute concurrently, so all must succeed before marker creation and textual order is not guaranteed. The required gates are ledger/pin validation; Scala and sbt formatting checks; root and all seven module Compile compilation, Test compilation and Test execution; the AWS-free contract gate; acceptance-test discovery; then atomic marker creation. A marker is never refreshed when any preceding gate fails. `packageJobs` stages empty Hadoop and Spark jars at generated `target/phase2-jobs/{hadoop,spark}.jar`. `dockerLocal` invokes Docker only after staging and is not part of `check`.

## Reproducible build inputs

Required tools are Git, Python 3 for the accepted stop hook, the pinned JDK, and the pinned sbt launcher. The host invocation uses the exact raw-launcher structure `java <all -D JVM properties> -jar sbt-launch-1.11.7.jar <tasks>`: all `-D` properties precede `-jar`, and tasks follow the jar; no `-batch` option is used. `JAVA_HOME` is set to the provisioned JDK, `COURSIER_CACHE` to the task cache, and process-local sbt properties configure global, boot, Ivy, repository and logging directories. This ledger records the required invocation structure; it does not claim that build gates have passed. Docker is optional.

The build may observe `JAVA_HOME` (JDK selection), `PATH` (Git/Java/Python/sbt lookup), `COURSIER_CACHE` (dependency cache), `JAVA_TOOL_OPTIONS` and `JDK_JAVA_OPTIONS` (JVM options), `SBT_OPTS` and `JAVA_OPTS` (launcher/JVM options), and Docker's local daemon/configuration when `dockerLocal` is called. These variables affect tooling only and have no application environment inputs. No custom application environment variables, AWS credentials, cloud endpoints, secrets or deployment procedures are read by the build.

On every sbt load, the build idempotently recreates only the approved empty Phase 2 skeleton directories (top-level ownership roots and each module's `src/main/scala` and `src/test/scala`) beneath sbt's resolved `baseDirectory`. This preserves fresh-checkout reproducibility without adding placeholders or files under module ownership paths.
