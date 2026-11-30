"""Bounded task-role exact-version request fetch tests; every AWS call is faked."""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.phase14 import exact_artifact_request as fetch
from scripts.phase14 import private_linux


def _document(count=512):
    now = int(__import__("time").time() * 1000)
    run = {"runId": "run-1", "sourceSnapshot": "synthetic-test-only", "policyVersion": "policy-v1",
        "windowLabel": None, "windowStart": None, "windowEnd": None, "sourceHash": "1" * 64,
        "identityResolutionHash": "2" * 64, "policyHash": "3" * 64, "codeHash": "4" * 64,
        "buildHash": "5" * 64}
    refs = {}
    files = []
    sources = []
    for index in range(count):
        path = f"source/{index:04d}.json"
        ref = {"uri": f"s3://data-bucket/campaign/run-1/{path}", "versionId": f"v-{index:04d}",
               "sha256": f"{index + 1:064x}", "bytes": 1}
        refs[path] = ref
        files.append({"path": path, "sha256": ref["sha256"], "bytes": ref["bytes"]})
        sources.append(ref)
    value = {"schemaVersion": "scholarchain.published-storage-loader.v1", "mode": "publish",
        "accountId": "001531385091", "callerRoleArn": "arn:aws:iam::001531385091:role/private-storage-loader",
        "region": "us-east-2", "bucketName": "data-bucket",
        "publishedRun": {"prefix": "campaign/run-1/",
            "fixture": {"key": "campaign/run-1/fixture.json", "versionId": "fixture-v1", "sha256": "a" * 64,
                        "bytes": 1, "run": run, "sources": sources},
            "fixtureSha256": "a" * 64, "expectedRun": run,
            "expectedProof": {"evidenceRun": "evidence-run-1", "runId": "run-1",
                "bindingFileSha256": "6" * 64, "relationInventorySha256": "7" * 64,
                "artifactInventorySha256": "8" * 64, "storageAuditSha256": "9" * 64, "files": files},
            "proofObjectsByPath": refs, "maxFixtureBytes": 1024, "maxProofObjectBytes": 1024,
            "maxTotalReadBytes": 2048, "maxS3Reads": count + 1, "startupDeadlineMillis": 60000},
        "physicalTables": {"RunLedger": "synthetic-run-ledger", "ResearcherMetricCache": "synthetic-researcher-metric-cache"},
        "physicalTableArns": {
            "RunLedger": "arn:aws:dynamodb:us-east-2:001531385091:table/synthetic-run-ledger",
            "ResearcherMetricCache": "arn:aws:dynamodb:us-east-2:001531385091:table/synthetic-researcher-metric-cache"},
        "neptuneEndpoint": "https://private.cluster-1.us-east-2.neptune.amazonaws.com:8182",
        "loaderRoleArn": "arn:aws:iam::001531385091:role/private-neptune-loader",
        "bounds": {"maxTotalBytes": 256 * 1024 * 1024, "maxRequests": max(700, count + 100),
            "maxDdbItems": 10, "maxVertices": 100, "maxEdges": 100, "maxBatches": 4,
            "maxTotalVertices": 400, "maxTotalEdges": 800, "maxStatusReads": 5,
            "maxGraphReadbackRows": 101, "deadlineEpochMillis": now + 3600000,
            "timeoutMillis": 60000, "requiredRetainUntilEpochMillis": now + 3660000},
        "publishedArtifacts": None}
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class FakeCli:
    def __init__(self, body, *, version="request-v1", reported_size=None, exit_code=0):
        self.body = body; self.version = version; self.reported_size = reported_size; self.exit_code = exit_code
        self.calls = []

    def __call__(self, argv, *, env, stdin, stdout, stderr, timeout, check):
        self.calls.append((list(argv), dict(env), timeout, stdin, stdout, stderr, check))
        target = Path(argv[-1])
        target.write_bytes(self.body)
        size = len(self.body) if self.reported_size is None else self.reported_size
        result = {"VersionId": self.version, "ContentLength": size,
                  "ContentRange": f"bytes 0-{max(size - 1, 0)}/{size}"}
        return subprocess.CompletedProcess(argv, self.exit_code,
            json.dumps(result, separators=(",", ":")).encode(), b"")


class ExactArtifactRequestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"; self.repo.mkdir()
        self.output = self.root / "private"; self.output.mkdir()
        if os.name != "nt": self.output.chmod(0o700)
        self.cli = self.root / ("aws.exe" if os.name == "nt" else "aws")
        self.cli.write_bytes(b"synthetic pinned aws cli identity; never executed")
        if os.name != "nt": self.cli.chmod(0o700)
        self.cli_sha = hashlib.sha256(self.cli.read_bytes()).hexdigest()
        self.inherited = {"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "/v2/credentials/synthetic-role",
            "ECS_CONTAINER_METADATA_URI_V4": "http://169.254.170.2/v4/synthetic-task"}
        self.aws_env = private_linux.sanitized_ecs_environment(self.inherited,
            expected_region="us-east-2", aws_cli_path=str(self.cli), aws_cli_sha256=self.cli_sha)
        self.identity = {"status": "VERIFIED", "account": "001531385091", "region": "us-east-2",
                         "taskArn": "arn:aws:ecs:us-east-2:001531385091:task/cluster/task"}

    def tearDown(self): self.temp.cleanup()

    def binding(self, body):
        return {"bucket": "control-bucket", "key": "requests/run-1/binding.json", "versionId": "request-v1",
            "sha256": hashlib.sha256(body).hexdigest(), "byteLength": len(body)}

    def fetch(self, binding, runner, **overrides):
        kwargs = {"binding": binding, "expected_request_bucket": "control-bucket",
            "expected_request_prefix": "requests/run-1/", "expected_artifact_bucket": "data-bucket",
            "expected_artifact_prefix": "campaign/run-1/", "expected_account": "001531385091",
            "task_identity": self.identity, "inherited_env": self.inherited, "aws_env": self.aws_env,
            "aws_cli_path": str(self.cli), "aws_cli_sha256": self.cli_sha,
            "output_dir": self.output, "git_root": self.repo, "runner": runner}
        kwargs.update(overrides)
        return fetch.materialize_exact_request(**kwargs)

    def test_512_exact_references_materialize_once_through_pinned_task_role_cli(self):
        body = _document(512); runner = FakeCli(body); binding = self.binding(body)
        result = self.fetch(binding, runner)
        target = Path(result["path"])
        self.assertEqual(result, {"status": "MATERIALIZED_EXACT_REQUEST", "path": str(target),
            "versionId": "request-v1", "bytes": len(body), "sha256": binding["sha256"]})
        self.assertEqual(target.read_bytes(), body)
        self.assertEqual(target.stat().st_size, binding["byteLength"])
        if os.name != "nt": self.assertEqual(target.stat().st_mode & 0o777, 0o600)
        self.assertEqual(len(runner.calls), 1)
        argv, env, timeout, stdin, stdout, stderr, check = runner.calls[0]
        self.assertEqual(argv[1:9], ["s3api", "get-object", "--bucket", "control-bucket",
            "--expected-bucket-owner", "001531385091", "--key", "requests/run-1/binding.json"])
        self.assertIn("--version-id", argv); self.assertIn("request-v1", argv)
        self.assertIn("--range", argv); self.assertIn(f"bytes=0-{len(body)-1}", argv)
        self.assertEqual(env, self.aws_env); self.assertEqual(timeout, 15.0)
        self.assertEqual((stdin, stdout, stderr, check), (subprocess.DEVNULL, subprocess.PIPE, subprocess.PIPE, False))
        self.assertEqual(set(env), set(private_linux.sanitized_ecs_environment(self.inherited,
            expected_region="us-east-2", aws_cli_path=str(self.cli), aws_cli_sha256=self.cli_sha).keys()))
        self.assertNotIn("AWS_ENDPOINT_URL", env)

    def test_wrong_version_wrong_hash_and_size_mismatch_refuse_without_final_file(self):
        body = _document(2)
        for runner, binding in ((FakeCli(body, version="other-v2"), self.binding(body)),
                                (FakeCli(body), dict(self.binding(body), sha256="b" * 64)),
                                (FakeCli(body), dict(self.binding(body), byteLength=len(body)-1))):
            with self.subTest(version=runner.version, sha=binding["sha256"], size=binding["byteLength"]):
                with self.assertRaises(fetch.RequestRefused): self.fetch(binding, runner)
                self.assertFalse((self.output / fetch.FIXED_FILENAME).exists())

    def test_bad_task_identity_scope_endpoint_override_and_output_collision_fail_before_get(self):
        body = _document(1); binding = self.binding(body)
        cases = [
            ({"task_identity": dict(self.identity, status="UNVERIFIED")}, "identity"),
            ({"expected_request_prefix": "requests/other/"}, "prefix"),
            ({"expected_request_bucket": "other-bucket"}, "bucket"),
            ({"aws_env": dict(self.aws_env, AWS_ENDPOINT_URL="https://example.invalid")}, "endpoint"),
        ]
        for overrides, label in cases:
            runner = FakeCli(body)
            with self.subTest(case=label), self.assertRaises(fetch.RequestRefused): self.fetch(binding, runner, **overrides)
            self.assertEqual(runner.calls, [])
        runner = FakeCli(body)
        self.fetch(binding, runner)
        calls = len(runner.calls)
        with self.assertRaisesRegex(fetch.RequestRefused, "request_output_already_exists"):
            self.fetch(binding, runner)
        self.assertEqual(len(runner.calls), calls)

    def test_duplicate_keys_bad_json_reference_overflow_and_path_escape_refuse(self):
        body = b'{"bucket":"a","bucket":"b"}'
        document = json.loads(_document(1))
        cases = [body]
        too_many = json.loads(_document(3))
        too_many["publishedRun"]["proofObjectsByPath"] = {
            f"p/{i}": {} for i in range(fetch.MAX_PROOF_OBJECTS + 1)
        }
        cases.append(json.dumps(too_many).encode())
        invalid_uri = json.loads(_document(1)); invalid_uri["publishedRun"]["proofObjectsByPath"]["source/0000.json"]["uri"] = "s3://other-bucket/other/file"
        cases.append(json.dumps(invalid_uri).encode())
        escaped_key_binding = dict(self.binding(_document(1)), key="requests/run-1/../escape.json")
        for raw in cases:
            runner = FakeCli(raw); binding = self.binding(raw)
            with self.subTest(size=len(raw)), self.assertRaises(fetch.RequestRefused): self.fetch(binding, runner)
            self.assertFalse((self.output / fetch.FIXED_FILENAME).exists())
        runner = FakeCli(_document(1))
        with self.assertRaises(fetch.RequestRefused): self.fetch(escaped_key_binding, runner)
        self.assertEqual(runner.calls, [])

    def test_outer_loader_schema_and_cross_contract_bindings_fail_closed(self):
        mutations = [
            lambda d: d.update(schemaVersion="unexpected"),
            lambda d: d.update(extraCredentialSource="not-accepted"),
            lambda d: d.update(region="us-east-1"),
            lambda d: d.update(accountId="999999999999"),
            lambda d: d.update(callerRoleArn="arn:aws:iam::999999999999:role/foreign"),
            lambda d: d.update(neptuneEndpoint="https://example.invalid:8182"),
            lambda d: d["publishedRun"].update(prefix="campaign/other/"),
            lambda d: d["publishedRun"]["expectedProof"].update(runId="other-run"),
            lambda d: d["publishedRun"]["fixture"].update(run=dict(d["publishedRun"]["expectedRun"], runId="other-run")),
            lambda d: d["bounds"].update(maxTotalBytes=256 * 1024 * 1024 + 1),
            lambda d: d["bounds"].update(maxRequests=200_001),
            lambda d: d["physicalTables"].update(RunLedger="synthetic-researcher-metric-cache"),
            lambda d: d["physicalTableArns"].update(RunLedger="arn:aws:dynamodb:us-east-1:001531385091:table/synthetic-run-ledger"),
            lambda d: d["physicalTableArns"].pop("ResearcherMetricCache"),
            lambda d: d.update(outputBucket="other-bucket"),
        ]
        original = json.loads(_document(2))
        for mutate in mutations:
            stale = self.output / fetch.FIXED_FILENAME
            if stale.exists(): stale.unlink()
            document = json.loads(json.dumps(original))
            mutate(document)
            raw = json.dumps(document, sort_keys=True, separators=(",", ":")).encode()
            runner = FakeCli(raw)
            with self.subTest(mutation=mutate), self.assertRaises(fetch.RequestRefused):
                self.fetch(self.binding(raw), runner)
            self.assertFalse((self.output / fetch.FIXED_FILENAME).exists())

    def test_execute_mode_accepts_multiple_exact_batches_and_physical_table_arns(self):
        document = json.loads(_document(1))
        document["mode"] = "execute"
        document["publishedArtifacts"] = []
        for index in range(2):
            digest = f"{index + 10:064x}"
            document["publishedArtifacts"].append({
                "vertices": {"uri": f"s3://data-bucket/graph/neptune-load/run_id=run-1/content={digest}/vertices.csv",
                    "versionId": f"vertices-v{index+1}", "sha256": f"{index + 20:064x}", "bytes": 10},
                "edges": {"uri": f"s3://data-bucket/graph/neptune-load/run_id=run-1/content={digest}/edges.csv",
                    "versionId": f"edges-v{index+1}", "sha256": f"{index + 30:064x}", "bytes": 11},
                "applicationManifest": {"uri": f"s3://data-bucket/graph/neptune-load-manifests/run_id=run-1/{digest}.json",
                    "versionId": f"manifest-v{index+1}", "sha256": f"{index + 40:064x}", "bytes": 12}})
        raw = json.dumps(document, sort_keys=True, separators=(",", ":")).encode()
        runner = FakeCli(raw)
        result = self.fetch(self.binding(raw), runner)
        self.assertEqual(result["status"], "MATERIALIZED_EXACT_REQUEST")
        self.assertEqual(len(runner.calls), 1)
        materialized = json.loads((self.output / fetch.FIXED_FILENAME).read_bytes())
        self.assertEqual(materialized["publishedArtifacts"], document["publishedArtifacts"])
        self.assertEqual(materialized["physicalTableArns"], document["physicalTableArns"])

    def test_execute_mode_rejects_conflicting_duplicate_or_foreign_batch_bindings(self):
        document = json.loads(_document(1))
        document["mode"] = "execute"
        digest = "a" * 64
        batch = {
            "vertices": {"uri": f"s3://data-bucket/graph/neptune-load/run_id=run-1/content={digest}/vertices.csv",
                "versionId": "vertices-v1", "sha256": "b" * 64, "bytes": 10},
            "edges": {"uri": f"s3://data-bucket/graph/neptune-load/run_id=run-1/content={digest}/edges.csv",
                "versionId": "edges-v1", "sha256": "c" * 64, "bytes": 11},
            "applicationManifest": {"uri": f"s3://data-bucket/graph/neptune-load-manifests/run_id=run-1/{digest}.json",
                "versionId": "manifest-v1", "sha256": "d" * 64, "bytes": 12}}
        document["publishedArtifacts"] = [batch]
        bad_cases = []
        duplicate = json.loads(json.dumps(document)); duplicate["publishedArtifacts"].append(json.loads(json.dumps(batch)))
        bad_cases.append(duplicate)
        foreign = json.loads(json.dumps(document)); foreign["publishedArtifacts"][0]["vertices"]["uri"] = foreign["publishedArtifacts"][0]["vertices"]["uri"].replace("data-bucket", "other-bucket")
        bad_cases.append(foreign)
        wrong_version = json.loads(json.dumps(document)); wrong_version["publishedArtifacts"][0]["edges"]["versionId"] = "null"
        bad_cases.append(wrong_version)
        wrong_hash = json.loads(json.dumps(document)); wrong_hash["publishedArtifacts"][0]["vertices"]["sha256"] = "not-a-digest"
        bad_cases.append(wrong_hash)
        too_many = json.loads(json.dumps(document)); too_many["bounds"]["maxBatches"] = 1; too_many["publishedArtifacts"] *= 2
        bad_cases.append(too_many)
        for bad in bad_cases:
            stale = self.output / fetch.FIXED_FILENAME
            if stale.exists(): stale.unlink()
            raw = json.dumps(bad, sort_keys=True, separators=(",", ":")).encode()
            runner = FakeCli(raw)
            with self.subTest(size=len(raw)), self.assertRaises(fetch.RequestRefused):
                self.fetch(self.binding(raw), runner)
            self.assertFalse(stale.exists())

    def test_request_object_bucket_must_match_its_reviewed_binding(self):
        body = _document(1); binding = self.binding(body); runner = FakeCli(body)
        with self.assertRaises(fetch.RequestRefused):
            self.fetch(binding, runner, expected_request_bucket="data-bucket")
        self.assertEqual(runner.calls, [])
        self.assertFalse((self.output / fetch.FIXED_FILENAME).exists())

    def test_output_bucket_mismatch_and_over_one_mib_request_refuse(self):
        body = _document(1)
        runner = FakeCli(body)
        with self.assertRaises(fetch.RequestRefused):
            self.fetch(self.binding(body), runner, expected_artifact_bucket="other-output-bucket")
        self.assertEqual(len(runner.calls), 1)
        self.assertFalse((self.output / fetch.FIXED_FILENAME).exists())
        oversized = b" " * (fetch.MAX_REQUEST_BYTES + 1)
        runner = FakeCli(oversized)
        with self.assertRaises(fetch.RequestRefused):
            self.fetch(self.binding(oversized), runner)
        self.assertEqual(runner.calls, [])
        self.assertFalse((self.output / fetch.FIXED_FILENAME).exists())


if __name__ == "__main__": unittest.main()
