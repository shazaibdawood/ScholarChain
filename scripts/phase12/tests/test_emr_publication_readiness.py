from __future__ import annotations

import hashlib
import importlib.util
import json
import tempfile
import time
import unittest
from pathlib import Path

PHASE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("emr_publication_readiness", PHASE / "emr_publication_readiness.py")
readiness = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(readiness)


class ReadinessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.bucket = "scholarchain-test-bucket"
        self.account = "123456789012"
        self.objects = []
        self.runtime_uri = f"s3://{self.bucket}/runs/run-1/runtime/spark.tgz"
        self.tls_uri = f"s3://{self.bucket}/runs/run-1/runtime/emr-tls.zip"
        self._add("bootstrap", "bootstrap.sh", b"bootstrap")
        self.sealed_bytes = json.dumps({"artifacts": [
            {"path": "runtime/spark.tgz", "uri": self.runtime_uri, "sha256": hashlib.sha256(b"spark").hexdigest(), "bytes": 5},
            {"path": "runtime/emr-tls.zip", "uri": self.tls_uri, "sha256": hashlib.sha256(b"tls").hexdigest(), "bytes": 3},
        ], "runtimeClosureManifestSha256": "0" * 64}, sort_keys=True, separators=(",", ":")).encode()
        self.closure_bytes = b""
        self._add("application-bundle", "app.zip", b"app")
        self._add("config", "config.json", b"config")
        self._add("runtime-artifact", "spark.tgz", b"spark", source="runtime/spark.tgz", uri=self.runtime_uri)
        self._add("runtime-artifact", "emr-tls.zip", b"tls", source="runtime/emr-tls.zip", uri=self.tls_uri)
        self.closure_bytes = json.dumps({"artifacts": [
            {"path": "runtime/spark.tgz", "uri": self.runtime_uri, "sha256": hashlib.sha256(b"spark").hexdigest(), "bytes": 5},
            {"path": "runtime/emr-tls.zip", "uri": self.tls_uri, "sha256": hashlib.sha256(b"tls").hexdigest(), "bytes": 3},
        ]}, sort_keys=True, separators=(",", ":")).encode()
        closure_hash = hashlib.sha256(self.closure_bytes).hexdigest()
        sealed_doc = json.loads(self.sealed_bytes)
        sealed_doc["runtimeClosureManifestSha256"] = closure_hash
        self.sealed_bytes = json.dumps(sealed_doc, sort_keys=True, separators=(",", ":")).encode()
        self._add("runtime-closure-manifest", "closure.json", self.closure_bytes)
        self._add("sealed-deployment-manifest", "sealed.json", self.sealed_bytes)
        for row in self.objects:
            local = self.root / row["localPath"]
            local.parent.mkdir(parents=True, exist_ok=True)
            local.write_bytes(self._body_for(row))
        publication = {"account": self.account, "profile": "synthetic", "region": "us-east-2",
                       "bucket": self.bucket, "runId": "run-1", "objects": self.objects}
        self.publication_path = self.root / "publication.json"
        self.publication_path.write_text(json.dumps(publication, sort_keys=True, separators=(",", ":")), encoding="utf-8")
        publication_raw = self.publication_path.read_bytes()
        self.publication_sha = hashlib.sha256(publication_raw).hexdigest()
        total = sum(row["bytes"] for row in self.objects)
        receipt = {"status": "PASS", "publicationSha256": self.publication_sha, "objects": len(self.objects), "totalBytes": total,
                   "roles": sorted({row["role"] for row in self.objects})}
        self.receipt_path = self.root / "readback.json"
        self.receipt_path.write_text(json.dumps(receipt, sort_keys=True, separators=(",", ":")), encoding="utf-8")
        self.receipt_sha = hashlib.sha256(self.receipt_path.read_bytes()).hexdigest()
        self.expected = {"account": self.account, "expected_bucket_owner": self.account, "region": "us-east-2", "bucket": self.bucket, "runId": "run-1"}

    def tearDown(self):
        self.tmp.cleanup()

    def _body_for(self, row):
        if row["role"] == "bootstrap": return b"bootstrap"
        if row["role"] == "application-bundle": return b"app"
        if row["role"] == "config": return b"config"
        if row["role"] == "runtime-artifact": return b"tls" if row["uri"] == self.tls_uri else b"spark"
        if row["role"] == "runtime-closure-manifest": return self.closure_bytes
        if row["role"] == "sealed-deployment-manifest": return self.sealed_bytes
        return b""

    def _add(self, role, local, body, source=None, uri=None):
        uri = uri or f"s3://{self.bucket}/runs/run-1/{role}/{local}"
        self.objects.append({"localPath": local, "sourcePath": source, "role": role, "uri": uri,
                             "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body), "versionId": "v-" + local})

    def descriptor(self):
        return readiness.load_descriptor(publication_path=self.publication_path, publication_sha256=self.publication_sha,
            verification_receipt_path=self.receipt_path, verification_receipt_sha256=self.receipt_sha,
            expected=self.expected, tls_uri=self.tls_uri)

    def test_builds_five_primary_records_and_exact_runtime_closure(self):
        descriptor = self.descriptor()
        self.assertEqual(4, len(descriptor["primaryRecords"]))
        self.assertEqual(self.tls_uri, descriptor["tlsRecord"]["uri"])
        self.assertEqual(2, len(descriptor["runtimeClosure"]))
        self.assertEqual(6, len({x["uri"] for x in descriptor["primaryRecords"] + [descriptor["tlsRecord"]] + descriptor["runtimeClosure"]}))

    def test_current_head_calls_fixed_bounded_recipe_and_matches_versions(self):
        descriptor = self.descriptor()
        seen = []
        def executor(*, argv, deadline):
            seen.append((argv, deadline))
            self.assertEqual(["aws", "s3api", "head-object"], argv[:3])
            self.assertIn("--expected-bucket-owner", argv)
            self.assertIn("--region", argv)
            target = argv[argv.index("--key") + 1]
            record = next(row for row in descriptor["primaryRecords"] + [descriptor["tlsRecord"]] + descriptor["runtimeClosure"] if row["uri"].endswith("/" + target))
            return {"VersionId": record["versionId"], "ContentLength": record["bytes"], "_evidence": {"sha256": "a" * 64}}
        result = readiness.produce_current_head_receipt(descriptor, executor=executor, deadline=time.monotonic() + 30)
        self.assertEqual("CURRENT_HEAD_MATCHED", result["status"])
        self.assertEqual(6, result["calls"])
        self.assertIn("unversioned", result["scope"])
        self.assertEqual(6, len(seen))

    def test_mismatched_current_version_fails(self):
        descriptor = self.descriptor()
        def executor(*, argv, deadline):
            target = argv[argv.index("--key") + 1]
            return {"VersionId": "wrong-version", "ContentLength": 9, "_evidence": {"sha256": "b" * 64}}
        with self.assertRaisesRegex(readiness.ReadinessError, "current S3 object version differs"):
            readiness.produce_current_head_receipt(descriptor, executor=executor, deadline=time.monotonic() + 20)

    def test_missing_version_or_size_fails_closed(self):
        descriptor = self.descriptor()
        def executor(*, argv, deadline):
            return {"ContentLength": 3, "_evidence": {"sha256": "b" * 64}}
        with self.assertRaisesRegex(readiness.ReadinessError, "current S3 object version differs"):
            readiness.produce_current_head_receipt(descriptor, executor=executor, deadline=time.monotonic() + 20)

    def test_stale_readback_receipt_hash_or_publication_hash_rejected(self):
        with self.assertRaisesRegex(readiness.ReadinessError, "publication file hash mismatch"):
            readiness.load_descriptor(publication_path=self.publication_path, publication_sha256="0" * 64,
                verification_receipt_path=self.receipt_path, verification_receipt_sha256=self.receipt_sha,
                expected=self.expected, tls_uri=self.tls_uri)

    def test_wrong_tls_uri_and_versionless_publication_rejected(self):
        with self.assertRaisesRegex(readiness.ReadinessError, "TLS certificate"):
            readiness.load_descriptor(publication_path=self.publication_path, publication_sha256=self.publication_sha,
                verification_receipt_path=self.receipt_path, verification_receipt_sha256=self.receipt_sha,
                expected=self.expected, tls_uri=f"s3://{self.bucket}/runs/run-1/missing.pem")
        publication = json.loads(self.publication_path.read_text())
        publication["objects"][0]["versionId"] = "null"
        self.publication_path.write_text(json.dumps(publication, sort_keys=True, separators=(",", ":")), encoding="utf-8")
        with self.assertRaisesRegex(readiness.ReadinessError, "publication file hash mismatch"):
            self.descriptor()

    def test_unbounded_deadline_and_extra_aws_parameters_rejected(self):
        descriptor = self.descriptor()
        with self.assertRaisesRegex(readiness.ReadinessError, "within 120 seconds"):
            readiness.produce_current_head_receipt(descriptor, executor=lambda **_: {}, deadline=time.monotonic() + 121)
        with self.assertRaisesRegex(readiness._INTEGRATION.SmokeFailure, "parameter keys mismatch"):
            readiness._INTEGRATION.aws_read_command("HeadObject", {"bucket": self.bucket, "key": "a", "expectedBucketOwner": self.account, "region": "us-east-2", "versionId": "invented"})


if __name__ == "__main__":
    unittest.main()
