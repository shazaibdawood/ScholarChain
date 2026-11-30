package edu.uic.scholarchain.storage

import munit.FunSuite
import ujson.*

final class PublishedStorageLoaderRequestSuite extends FunSuite {
  private def requestJson(): Obj = {
    val now = System.currentTimeMillis()
    val run = Obj(
      "runId" -> "synthetic-loader-test",
      "sourceSnapshot" -> "synthetic-test-only",
      "policyVersion" -> "synthetic-policy-test",
      "windowLabel" -> Null,
      "windowStart" -> Null,
      "windowEnd" -> Null,
      "sourceHash" -> "a" * 64,
      "identityResolutionHash" -> "b" * 64,
      "policyHash" -> "c" * 64,
      "codeHash" -> "d" * 64,
      "buildHash" -> "e" * 64
    )
    val proofPath = "manifests/run.json"
    val proofUri =
      "s3://loader-test-bucket/published/run_id=synthetic-loader-test/manifests/run.json"
    val proofHash = "f" * 64
    val proofRef = Obj(
      "uri" -> proofUri,
      "versionId" -> "synthetic-proof-version",
      "sha256" -> proofHash,
      "bytes" -> 4
    )
    val fixtureSha = "1" * 64
    val tableNames =
      Obj.from(DdbTable.values.map(t => t.name -> Str(s"synthetic-loader-${t.name}")))
    Obj(
      "schemaVersion" -> "scholarchain.published-storage-loader.v1",
      "mode" -> "publish",
      "accountId" -> "123456789012",
      "callerRoleArn" -> "arn:aws:iam::123456789012:role/private-storage-loader",
      "region" -> "us-east-2",
      "bucketName" -> "loader-test-bucket",
      "publishedRun" -> Obj(
        "prefix" -> "published/run_id=synthetic-loader-test/",
        "fixture" -> Obj(
          "key" -> "published/run_id=synthetic-loader-test/fixture.json",
          "versionId" -> "synthetic-fixture-version",
          "sha256" -> fixtureSha,
          "bytes" -> 10,
          "run" -> run,
          "sources" -> Arr(proofRef)
        ),
        "fixtureSha256" -> fixtureSha,
        "expectedRun" -> run,
        "expectedProof" -> Obj(
          "evidenceRun" -> "synthetic-evidence-run",
          "runId" -> "synthetic-loader-test",
          "bindingFileSha256" -> ("2" * 64),
          "relationInventorySha256" -> ("3" * 64),
          "artifactInventorySha256" -> ("4" * 64),
          "storageAuditSha256" -> ("5" * 64),
          "files" -> Arr(Obj("path" -> proofPath, "bytes" -> 4, "sha256" -> proofHash))
        ),
        "proofObjectsByPath" -> Obj(proofPath -> proofRef),
        "maxFixtureBytes" -> 1024,
        "maxProofObjectBytes" -> 1024,
        "maxTotalReadBytes" -> 2048,
        "maxS3Reads" -> 2,
        "startupDeadlineMillis" -> 60000
      ),
      "physicalTables" -> tableNames,
      "physicalTableArns" -> Obj.from(DdbTable.values.map { table =>
        table.name -> Str(
          s"arn:aws:dynamodb:us-east-2:123456789012:table/${tableNames(table.name).str}"
        )
      }),
      "neptuneEndpoint" -> "https://private.cluster-1.us-east-2.neptune.amazonaws.com:8182",
      "loaderRoleArn" -> "arn:aws:iam::123456789012:role/private-neptune-loader",
      "bounds" -> Obj(
        "maxTotalBytes" -> 1024 * 1024,
        "maxRequests" -> 700,
        "maxDdbItems" -> 10,
        "maxVertices" -> 100,
        "maxEdges" -> 100,
        "maxBatches" -> 4,
        "maxTotalVertices" -> 1000,
        "maxTotalEdges" -> 1000,
        "maxStatusReads" -> 5,
        "maxGraphReadbackRows" -> 101,
        "deadlineEpochMillis" -> JsonNumbers.exactLong(now + 3600000),
        "timeoutMillis" -> 1000,
        "requiredRetainUntilEpochMillis" -> JsonNumbers.exactLong(
          now + 3600000 + NeptuneCsvLoadArtifacts.retentionSafetyMarginMillis
        )
      ),
      "publishedArtifacts" -> Null
    )
  }

  test("accepts a closed synthetic-only publish-stage binding") {
    val parsed = PublishedStorageLoaderMain.parse(requestJson())
    assertEquals(parsed.publishedRun.expectedRun.runId, "synthetic-loader-test")
    assertEquals(parsed.physicalTables.size, DdbTable.values.size)
    assertEquals(parsed.physicalTableArns.size, DdbTable.values.size)
    assertEquals(parsed.region, "us-east-2")
    assertEquals(parsed.mode, "publish")
  }

  test("rejects unrecognized credential and endpoint configuration") {
    val withCredentialFile = requestJson()
    withCredentialFile("credentialsFile") = "C:/not-allowed.json"
    intercept[IllegalArgumentException](PublishedStorageLoaderMain.parse(withCredentialFile))

    val withEndpointOverride = requestJson()
    withEndpointOverride("proxyUrl") = "https://example.invalid"
    intercept[IllegalArgumentException](PublishedStorageLoaderMain.parse(withEndpointOverride))
  }

  test("rejects insufficient request budget before any client construction") {
    val value = requestJson()
    value("bounds")("maxRequests") = 5
    intercept[IllegalArgumentException](PublishedStorageLoaderMain.parse(value))
  }

  test("requires exact prior publish receipt for sealed-load mode") {
    val value = requestJson()
    value("mode") = "execute"
    intercept[IllegalArgumentException](PublishedStorageLoaderMain.parse(value))
  }
}
