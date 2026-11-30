"""Offline fake-runner tests for bounded Phase 6 output/log readback.
All AWS command responses and object bytes are synthetic in-memory fixtures; no AWS is contacted.
The accepted publication, complete receipt and freeze ledger are opened read-only and hash-bound.
"""
from __future__ import annotations
import hashlib
import importlib.util
import json
import sys
sys.dont_write_bytecode = True
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

READBACK = Path(r"C:\Users\shaza\AppData\Local\Temp\s6-emr-scoped-readback-20261113\readback_exported_evidence.py")
CONTROLS_DIR = Path(r"C:\Users\shaza\AppData\Local\Temp\scholarchain-emr-launch-plan-20261113\source\scripts\phase6\emr\ohio-candidate-20261112")
PUBLICATION = Path(r"C:\s6p4\phase6-publication.json")
COMPLETE_RECEIPT = Path(r"C:\s6p4\publication\complete-publication-receipt.json")
LEDGER = Path(r"C:\Users\shaza\AppData\Local\ScholarChainReviewer-Phase6-20261112\freeze-readonly-verification-20261113\09-ledger-page-01.stdout.json")
sys.path.insert(0, str(CONTROLS_DIR))
spec = importlib.util.spec_from_file_location("readback_exported_evidence", READBACK)
readback = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(readback)

EXPECTED_SOURCE_SHA = "fa345a912b980f24c7f6abeccbf68062209afd8a9a33dbcc2c09f50c95544ffb"
EXPECTED_LEDGER_SHA = "cdae1be7b31ddecf371b8cee51b46ca0abb433f5ae9c9eb7e35fe22061cd51e7"
CLUSTER_ID = "j-SYNTHETIC123"
CLUSTER = {"Id": CLUSTER_ID, "Tags": [{"Key": "RunId", "Value": readback.RUN_ID},
           {"Key": "Purpose", "Value": "scholarchain-phase6-validation"}],
           "Status": {"State": "TERMINATED"}}


def sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def file_sha(path: Path) -> str:
    return sha_bytes(path.read_bytes())


def completed(value: dict):
    return SimpleNamespace(stdout=json.dumps(value), stderr="", returncode=0)


def key_version(key: str, version: str, size: int, latest: bool = True) -> dict:
    return {"Key": key, "VersionId": version, "Size": size, "IsLatest": latest}


class FakeAWS:
    def __init__(self, extras=None, *, payloads=None, response_version_overrides=None,
                 delete_markers=None, cluster=None, versioning="Enabled", truncated=None):
        self.extras = extras if extras is not None else []
        self.payloads = payloads or {}
        self.response_version_overrides = response_version_overrides or {}
        self.delete_markers = delete_markers or []
        self.cluster = cluster or CLUSTER
        self.versioning = versioning
        self.truncated = truncated
        self.calls: list[list[str]] = []
        ledger = json.loads(LEDGER.read_text(encoding="utf-8"))
        self.base = [dict(row) for row in ledger["Versions"]]

    def __call__(self, argv, **kwargs):
        self.calls.append(list(argv))
        if argv[:3] == ["aws", "emr", "describe-cluster"]:
            return completed({"Cluster": self.cluster})
        if argv[:3] == ["aws", "s3api", "get-bucket-versioning"]:
            return completed({"Status": self.versioning})
        if argv[:3] == ["aws", "s3api", "list-object-versions"]:
            rows = self.base + [dict(item) for item in self.extras]
            if self.truncated is not None:
                if self.truncated == "repeat-marker":
                    return completed({"Versions": rows, "DeleteMarkers": [], "IsTruncated": True,
                                      "NextKeyMarker": readback.RUN_PREFIX + "repeat", "NextVersionIdMarker": "v1"})
                if self.truncated == "missing-marker":
                    return completed({"Versions": rows, "DeleteMarkers": [], "IsTruncated": True})
            return completed({"Versions": rows, "DeleteMarkers": [dict(x) for x in self.delete_markers], "IsTruncated": False})
        if argv[:3] == ["aws", "s3api", "list-multipart-uploads"]:
            return completed({"Uploads": []})
        if argv[:3] == ["aws", "s3api", "get-object"]:
            def flag(name):
                return argv[argv.index(name) + 1]
            key, version = flag("--key"), flag("--version-id")
            destination = Path(argv[argv.index("--expected-bucket-owner") + 2])
            payload = self.payloads[(key, version)]
            destination.write_bytes(payload)
            reported_version = self.response_version_overrides.get((key, version), version)
            return completed({"VersionId": reported_version})
        raise AssertionError(f"unexpected fake AWS command: {argv}")


class ScopedReadbackTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.assertEqual(file_sha(READBACK), EXPECTED_SOURCE_SHA)
        self.assertEqual(file_sha(LEDGER), EXPECTED_LEDGER_SHA)
        self.assertEqual(file_sha(PUBLICATION), readback.ACCEPTED_PUBLICATION_SHA256)
        self.assertEqual(file_sha(COMPLETE_RECEIPT), readback.ACCEPTED_RECEIPT_SHA256)

    def path(self, suffix):
        return readback.RUN_PREFIX + suffix

    def reuse(self, fake: FakeAWS, output_root=None, allow_partial=False):
        output_root = output_root or self.root / "readback"
        receipt_path = self.root / "readback-receipt.json"
        with patch.object(readback.pub, "verify_executor_identity", return_value=None) as identity:
            result = readback.readback_new_outputs(
                "scholarchain-readiness", CLUSTER_ID, output_root, receipt_path,
                PUBLICATION, readback.ACCEPTED_PUBLICATION_SHA256,
                COMPLETE_RECEIPT, readback.ACCEPTED_RECEIPT_SHA256,
                LEDGER, EXPECTED_LEDGER_SHA, allow_partial_failure_evidence=allow_partial, runner=fake)
        identity.assert_called_once_with("scholarchain-readiness", "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole")
        return result, receipt_path, output_root

    def test_actual_accepted_reuse_proofs_and_synthetic_new_output_and_logs(self):
        output_key = self.path("output/evidence/p6s25-ohio-1112/load-manifests.json")
        parquet_key = self.path("output/evidence/p6s25-ohio-1112/edges/part-00000-7f3a.snappy.parquet")
        log_key = self.path("logs/p6s25-ohio-1112/yarn/application.log")
        manifest_key = readback.MANIFEST_KEY
        output_version, parquet_version, log_version = "synthetic-output-v1", "synthetic-parquet-v1", "synthetic-log-v1"
        payloads = {(output_key, output_version): b'{"synthetic":true}\n',
                    (parquet_key, parquet_version): b"PAR1synthetic parquet bytes",
                    (log_key, log_version): b"synthetic log bytes\n"}
        output_bytes = payloads[(output_key, output_version)]
        parquet_bytes = payloads[(parquet_key, parquet_version)]
        manifest = {"mode": "pretermination-hdfs-evidence-export", "account": readback.ACCOUNT,
                    "region": readback.REGION, "bucket": readback.BUCKET, "runId": readback.RUN_ID,
                    "destinationPrefix": f"s3://{readback.BUCKET}/{readback.EXPORT_PREFIX.rstrip('/')}",
                    "files": [{"key": output_key, "versionId": output_version, "bytes": len(output_bytes),
                               "sha256": sha_bytes(output_bytes), "relativePath": "load-manifests.json"},
                              {"key": parquet_key, "versionId": parquet_version, "bytes": len(parquet_bytes),
                               "sha256": sha_bytes(parquet_bytes), "relativePath": "edges/part-00000-7f3a.snappy.parquet"}],
                    "totalBytes": len(output_bytes) + len(parquet_bytes), "limits": {"maxFiles": readback.MAX_FILES,
                                                                    "maxBytes": readback.MAX_BYTES},
                    "missingSources": ["synthetic bootstrap failure log"],
                    "completeEvidenceClosure": False}
        manifest_bytes = json.dumps(manifest, separators=(",", ":")).encode("utf-8")
        manifest_version = "synthetic-manifest-v1"
        payloads[(manifest_key, manifest_version)] = manifest_bytes
        fake = FakeAWS(extras=[key_version(output_key, output_version, len(output_bytes)),
                               key_version(parquet_key, parquet_version, len(parquet_bytes)),
                               key_version(log_key, log_version, len(payloads[(log_key, log_version)])),
                               key_version(manifest_key, manifest_version, len(manifest_bytes))], payloads=payloads)
        result, receipt_path, output_root = self.reuse(fake)
        self.assertEqual(result["status"], "PASS_MANIFEST_BOUND_READBACK")
        self.assertTrue(result["transportComplete"])
        self.assertFalse(result["evidenceClosure"])
        self.assertEqual(result["applicationEvidenceComplete"], "PENDING_SEMANTIC_CHECK")
        self.assertFalse(result["exportManifest"]["completeEvidenceClosure"])
        self.assertEqual(result["exportManifest"]["missingSources"], ["synthetic bootstrap failure log"])
        self.assertEqual(result["objectCount"], 4)
        self.assertEqual(result["canonicalExportRoot"], str(output_root / "export"))
        self.assertEqual(result["reusedPublicationObjects"], 48)
        self.assertEqual(result["reusedFreezeVersions"], 51)
        self.assertEqual(result["totalBytes"], sum(len(x) for x in payloads.values()))
        saved = json.loads(receipt_path.read_text(encoding="utf-8"))
        self.assertEqual(saved, result)
        get_calls = [c for c in fake.calls if c[:3] == ["aws", "s3api", "get-object"]]
        self.assertEqual(len(get_calls), 5)  # Manifest is fetched once for validation and once for retained receipt bytes.
        downloaded = {(c[c.index("--key") + 1], c[c.index("--version-id") + 1]) for c in get_calls}
        self.assertEqual(downloaded, set(payloads))
        manifest_gets = [c for c in get_calls if c[c.index("--key") + 1] == manifest_key]
        self.assertEqual(len(manifest_gets), 2)
        for item in result["objects"]:
            actual = (output_root / Path(*item["relativePath"].split("/"))).read_bytes()
            self.assertEqual(item["sha256"], sha_bytes(actual))
            if item["key"] in (output_key, parquet_key):
                self.assertEqual(item["readbackStatus"], "PASS_MANIFEST_BOUND")
                self.assertTrue(item["preboundHashMatched"])
            elif item["key"] == manifest_key:
                self.assertEqual(item["readbackStatus"], "PASS_EXPORT_MANIFEST_READBACK")
                self.assertFalse(item["preboundHashMatched"])
            else:
                self.assertEqual(item["readbackStatus"], "PASS_UNBOUND_SERVICE_LOG")
                self.assertFalse(item["preboundHashMatched"])
        # Fixture-only layout check: downstream validators can use the canonical root/name without a Spark run.
        canonical_root = Path(result["canonicalExportRoot"])
        self.assertEqual((canonical_root / "load-manifests.json").read_bytes(), output_bytes)
        canonical_parquet = canonical_root / "edges" / "part-00000-7f3a.snappy.parquet"
        self.assertEqual(canonical_parquet.read_bytes(), parquet_bytes)
        self.assertEqual(canonical_parquet.name, "part-00000-7f3a.snappy.parquet")
        # Readback-only reuse mode fetches just new output/log versions; no old runtime/input/incident GETs.
        self.assertEqual(downloaded, set(payloads))

    def test_missing_manifest_requires_opt_in_and_log_only_capture_is_partial(self):
        key, version, payload = self.path("logs/p6s25-ohio-1112/bootstrap/failure.log"), "synthetic-failure-log", b"synthetic bootstrap failure\n"
        fake = FakeAWS(extras=[key_version(key, version, len(payload))], payloads={(key, version): payload})
        with self.assertRaisesRegex(readback.ReadbackError, "manifest is missing; partial failure capture requires explicit opt-in"):
            self.reuse(fake)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))

        fake = FakeAWS(extras=[key_version(key, version, len(payload))], payloads={(key, version): payload})
        result, receipt_path, output_root = self.reuse(fake, allow_partial=True)
        self.assertEqual(result["status"], "PARTIAL_MISSING_EXPORT_MANIFEST")
        self.assertFalse(result["transportComplete"])
        self.assertFalse(result["evidenceClosure"])
        self.assertEqual(result["applicationEvidenceComplete"], "PENDING_SEMANTIC_CHECK")
        self.assertEqual(result["objects"][0]["readbackStatus"], "PARTIAL_MISSING_EXPORT_MANIFEST")
        got = [c for c in fake.calls if c[:3] == ["aws", "s3api", "get-object"]]
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0][got[0].index("--key") + 1], key)
        self.assertEqual((output_root / result["objects"][0]["relativePath"]).read_bytes(), payload)
        self.assertEqual(json.loads(receipt_path.read_text())["status"], "PARTIAL_MISSING_EXPORT_MANIFEST")

    def test_malformed_present_manifest_fails_closed_even_with_partial_opt_in(self):
        key, version, payload = readback.MANIFEST_KEY, "synthetic-malformed-manifest", b"{not json"
        fake = FakeAWS(extras=[key_version(key, version, len(payload))], payloads={(key, version): payload})
        with self.assertRaises((json.JSONDecodeError, readback.ReadbackError)):
            self.reuse(fake, allow_partial=True)
        self.assertFalse((self.root / "readback-receipt.json").exists())

    def test_unbound_output_with_valid_manifest_is_explicit_partial(self):
        bound_key = self.path("output/evidence/p6s25-ohio-1112/results/bound.json")
        unbound_key = self.path("output/evidence/p6s25-ohio-1112/diagnostics/extra.json")
        log_key = self.path("logs/p6s25-ohio-1112/yarn/app.log")
        manifest_key = readback.MANIFEST_KEY
        bound_version, unbound_version, log_version, manifest_version = "bound-v1", "unbound-v1", "log-v1", "manifest-v1"
        payloads = {(bound_key, bound_version): b"bound bytes", (unbound_key, unbound_version): b"unbound bytes",
                    (log_key, log_version): b"log bytes"}
        bound_bytes = payloads[(bound_key, bound_version)]
        manifest = {"mode": "pretermination-hdfs-evidence-export", "account": readback.ACCOUNT,
                    "region": readback.REGION, "bucket": readback.BUCKET, "runId": readback.RUN_ID,
                    "destinationPrefix": f"s3://{readback.BUCKET}/{readback.EXPORT_PREFIX.rstrip('/')}",
                    "files": [{"key": bound_key, "versionId": bound_version, "bytes": len(bound_bytes),
                               "sha256": sha_bytes(bound_bytes), "relativePath": "results/bound.json"}],
                    "totalBytes": len(bound_bytes), "limits": {"maxFiles": readback.MAX_FILES, "maxBytes": readback.MAX_BYTES},
                    "missingSources": [], "completeEvidenceClosure": False}
        manifest_bytes = json.dumps(manifest, separators=(",", ":")).encode()
        payloads[(manifest_key, manifest_version)] = manifest_bytes
        extras = [key_version(k, v, len(payloads[(k, v)])) for k, v in payloads if k != manifest_key]
        extras.append(key_version(manifest_key, manifest_version, len(manifest_bytes)))
        fake = FakeAWS(extras=extras, payloads=payloads)
        result, _, output_root = self.reuse(fake)
        self.assertEqual(result["status"], "PARTIAL_UNBOUND_OUTPUT")
        self.assertFalse(result["transportComplete"])
        self.assertFalse(result["evidenceClosure"])
        self.assertEqual(result["applicationEvidenceComplete"], "PENDING_SEMANTIC_CHECK")
        self.assertEqual(result["unboundOutputObjects"], [unbound_key])
        rows = {x["key"]: x for x in result["objects"]}
        self.assertEqual(rows[bound_key]["readbackStatus"], "PASS_MANIFEST_BOUND")
        self.assertEqual(rows[unbound_key]["readbackStatus"], "PARTIAL_UNBOUND_OUTPUT")
        self.assertEqual(rows[log_key]["readbackStatus"], "PASS_UNBOUND_SERVICE_LOG")
        self.assertEqual((output_root / rows[unbound_key]["relativePath"]).read_bytes(), payloads[(unbound_key, unbound_version)])

    def test_wrong_proof_hashes_reject_before_any_fake_aws_call(self):
        fake = FakeAWS()
        with patch.object(readback.pub, "verify_executor_identity", side_effect=AssertionError("must fail before identity")):
            with self.assertRaisesRegex(readback.ReadbackError, "accepted immutable evidence"):
                readback.readback_new_outputs("scholarchain-readiness", CLUSTER_ID, self.root / "out", self.root / "receipt.json",
                    PUBLICATION, "0" * 64, COMPLETE_RECEIPT, readback.ACCEPTED_RECEIPT_SHA256,
                    LEDGER, EXPECTED_LEDGER_SHA, runner=fake)
        self.assertEqual(fake.calls, [])

    def test_latest_version_change_rejects_without_download(self):
        fake = FakeAWS()
        fake.base[0]["IsLatest"] = not fake.base[0]["IsLatest"]
        with self.assertRaisesRegex(readback.ReadbackError, "immutable 51-version/48-key freeze ledger"):
            self.reuse(fake, allow_partial=True)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))

    def test_delete_marker_rejects_without_download(self):
        fake = FakeAWS(delete_markers=[{"Key": self.path("output/old"), "VersionId": "synthetic-marker"}])
        with self.assertRaisesRegex(readback.ReadbackError, "delete marker"):
            self.reuse(fake, allow_partial=True)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))

    def test_new_runtime_input_or_incident_key_is_rejected(self):
        key = self.path("runtime/unexpected-runtime.zip")
        fake = FakeAWS(extras=[key_version(key, "v-new-runtime", 3)])
        with self.assertRaisesRegex(readback.ReadbackError, "outside output/ or logs"):
            self.reuse(fake)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))


    def test_fake_wrong_principal_is_rejected_before_any_command(self):
        fake = FakeAWS()
        with patch.object(readback.pub, "verify_executor_identity", side_effect=readback.ReadbackError("fake principal mismatch")):
            with self.assertRaisesRegex(readback.ReadbackError, "principal mismatch"):
                readback.readback_new_outputs("scholarchain-readiness", CLUSTER_ID, self.root / "principal-out", self.root / "principal-receipt.json",
                    PUBLICATION, readback.ACCEPTED_PUBLICATION_SHA256,
                    COMPLETE_RECEIPT, readback.ACCEPTED_RECEIPT_SHA256,
                    LEDGER, EXPECTED_LEDGER_SHA, runner=fake)
        self.assertEqual(fake.calls, [])
    def test_wrong_fake_cluster_terminal_state_blocks_readback(self):
        cluster = {**CLUSTER, "Status": {"State": "RUNNING"}}
        fake = FakeAWS(cluster=cluster)
        with self.assertRaisesRegex(readback.ReadbackError, "terminal EMR cluster"):
            self.reuse(fake)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-bucket-versioning"] for c in fake.calls))

    def test_wrong_reported_version_or_size_never_emits_success_receipt(self):
        key, version, payload = self.path("output/evidence/bad.json"), "synthetic-bad-v1", b"right bytes"
        fake = FakeAWS(extras=[key_version(key, version, len(payload))], payloads={(key, version): payload},
                       response_version_overrides={(key, version): "different-version"})
        receipt = self.root / "bad-receipt.json"
        with self.assertRaisesRegex(readback.ReadbackError, "exact output/log version or size"):
            self.reuse(fake, allow_partial=True)
        self.assertFalse(receipt.exists())

    def test_output_and_log_caps_and_truncated_listing_fail_before_get(self):
        # Five bounded 450-MiB output versions exceed 2 GiB while staying within the whole-run 3-GiB bound.
        output_extras = [key_version(self.path(f"output/evidence/item-{i}"), f"v{i}", 450 * 1024 * 1024) for i in range(5)]
        fake = FakeAWS(extras=output_extras)
        with self.assertRaisesRegex(readback.ReadbackError, "output evidence exceeds 2 GiB"):
            self.reuse(fake, allow_partial=True)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))

        log_key = self.path("logs/large.log")
        fake = FakeAWS(extras=[key_version(log_key, "v-log", readback.MAX_LOG_OBJECT_BYTES + 1)])
        with self.assertRaisesRegex(readback.ReadbackError, "new logs exceed"):
            self.reuse(fake, allow_partial=True)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))

        fake = FakeAWS(truncated="missing-marker")
        with self.assertRaisesRegex(readback.ReadbackError, "pagination markers are missing"):
            self.reuse(fake)
        self.assertFalse(any(c[:3] == ["aws", "s3api", "get-object"] for c in fake.calls))


if __name__ == "__main__":
    unittest.main(verbosity=2)





