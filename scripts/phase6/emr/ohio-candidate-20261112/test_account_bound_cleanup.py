"""Offline-only tests for account_bound_cleanup; no AWS CLI is invoked."""
from __future__ import annotations

import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("account_bound_cleanup", HERE / "account_bound_cleanup.py")
assert SPEC and SPEC.loader
CMD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CMD)


class CleanupGateTests(unittest.TestCase):
    def test_default_plan_makes_no_aws_calls(self):
        with patch.object(CMD.subprocess, "run", side_effect=AssertionError("unexpected AWS call")), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(CMD.main(["--cluster-id", "j-ABC123", "--bucket", "generated-bucket-123"]), 0)

    def test_matching_account_with_wrong_cluster_tags_rejects_without_bucket_scan(self):
        calls = []
        def runner(argv, **kwargs):
            calls.append(argv)
            if "sts" in argv:
                return type("R", (), {"returncode": 0, "stdout": '{"Account":"001531385091"}', "stderr": ""})()
            return type("R", (), {"returncode": 0, "stdout": json.dumps({"Cluster": {"Id": "j-ABC123", "Tags": [{"Key": "RunId", "Value": "wrong"}, {"Key": "Purpose", "Value": CMD.PURPOSE}]}}), "stderr": ""})()
        with self.assertRaisesRegex(CMD.GateError, "RunId/Purpose"):
            CMD.verify_cluster_scope("j-ABC123", runner)
        self.assertEqual(len(calls), 2)
        self.assertFalse(any("s3api" in call or "list-buckets" in call for call in calls))

    def test_exact_bucket_reads_bind_expected_owner(self):
        calls = []
        def runner(argv, **kwargs):
            calls.append(argv)
            if "get-bucket-tagging" in argv:
                return type("R", (), {"returncode": 0, "stdout": json.dumps({"TagSet": [{"Key": "RunId", "Value": CMD.RUN_ID}, {"Key": "Purpose", "Value": CMD.PURPOSE}]}), "stderr": ""})()
            return type("R", (), {"returncode": 0, "stdout": '{"LocationConstraint":"us-east-2"}', "stderr": ""})()
        CMD.verify_bucket_scope("generated-bucket-123", runner)
        self.assertEqual(len(calls), 2)
        self.assertFalse(any("list-buckets" in call for call in calls))
        self.assertTrue(all(["--expected-bucket-owner", CMD.ACCOUNT] == call[call.index("--expected-bucket-owner"):call.index("--expected-bucket-owner") + 2] for call in calls))

    def make_evidence(self, root):
        names = sorted(CMD.REQUIRED_EVIDENCE)
        records = []
        for name in names:
            (root / name).write_text("{}", encoding="utf-8")
        (root / "part-000.parquet").write_bytes(b"parquet bytes")
        for name in names + ["part-000.parquet"]:
            content = (root / name).read_bytes()
            records.append({"path": name, "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()})
        doc = {"mode": "offline-evidence-closure", "evidenceCollected": True,
               "clusterTerminated": True, "clusterState": "TERMINATED", "clusterId": "j-ABC123",
               "bucket": "generated-bucket-123", "runPrefix": "runs/p6s25-ohio-1112",
               "runRoot": str(root), "preservesOriginalHdfsManifest": True, "files": records}
        return doc

    def test_closure_rehashes_every_record_and_physical_referents(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            doc = self.make_evidence(root)
            (root / "output-manifest.json").write_text('{"files":["part-000.parquet"]}', encoding="utf-8")
            row = next(x for x in doc["files"] if x["path"] == "output-manifest.json")
            row.update(bytes=(root / "output-manifest.json").stat().st_size,
                       sha256=hashlib.sha256((root / "output-manifest.json").read_bytes()).hexdigest())
            closure = root / "closure.json"
            closure.write_text(json.dumps(doc), encoding="utf-8")
            sha = hashlib.sha256(closure.read_bytes()).hexdigest()
            with self.assertRaisesRegex(CMD.GateError, "identity/scope"):
                CMD.verify_evidence(closure, sha, bucket="other-bucket-123", prefix=doc["runPrefix"], cluster_id=doc["clusterId"])
            with self.assertRaisesRegex(CMD.GateError, "hash mismatch"):
                CMD.verify_evidence(closure, "0" * 64, bucket=doc["bucket"], prefix=doc["runPrefix"], cluster_id=doc["clusterId"])
            self.assertEqual(
                CMD.verify_evidence(closure, sha, bucket=doc["bucket"],
                                    prefix=doc["runPrefix"], cluster_id=doc["clusterId"]),
                doc,
            )
            (root / "part-000.parquet").write_bytes(b"corrupted")
            closure.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaisesRegex(CMD.GateError, "hash/size mismatch"):
                CMD.verify_evidence(closure, hashlib.sha256(closure.read_bytes()).hexdigest(), bucket=doc["bucket"], prefix=doc["runPrefix"], cluster_id=doc["clusterId"])

    def test_closure_rejects_physical_referent_with_matching_basename_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            doc = self.make_evidence(root)
            (root / "output-manifest.json").write_text('{"files":["other/part-000.parquet"]}', encoding="utf-8")
            row = next(x for x in doc["files"] if x["path"] == "output-manifest.json")
            row.update(bytes=(root / "output-manifest.json").stat().st_size,
                       sha256=hashlib.sha256((root / "output-manifest.json").read_bytes()).hexdigest())
            closure = root / "closure.json"
            closure.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaisesRegex(CMD.GateError, "physical referent missing"):
                CMD.verify_evidence(closure, hashlib.sha256(closure.read_bytes()).hexdigest(),
                                    bucket=doc["bucket"], prefix=doc["runPrefix"], cluster_id=doc["clusterId"])

    def test_closure_rejects_duplicate_and_unsafe_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            doc = self.make_evidence(root)
            doc["files"].append(dict(doc["files"][0]))
            closure = root / "closure.json"
            closure.write_text(json.dumps(doc), encoding="utf-8")
            verify = lambda: CMD.verify_evidence(closure, hashlib.sha256(closure.read_bytes()).hexdigest(), bucket=doc["bucket"], prefix=doc["runPrefix"], cluster_id=doc["clusterId"])
            with self.assertRaisesRegex(CMD.GateError, "duplicate evidence file path"):
                verify()
            doc["files"].pop()
            doc["files"][0]["path"] = "../" + doc["files"][0]["path"]
            closure.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaisesRegex(CMD.GateError, "unsafe evidence path"):
                verify()

    def test_version_batch_rejects_outside_prefix_and_unlisted_version(self):
        inv = {"Name": "generated-bucket-123", "Prefix": "runs/" + CMD.RUN_ID + "/",
               "Versions": [{"Key": "runs/" + CMD.RUN_ID + "/output/x", "VersionId": "v1"}],
               "DeleteMarkers": []}
        base = {"bucket": inv["Name"], "prefix": inv["Prefix"], "evidenceClosureSha256": "e" * 64,
                "freezePolicySha256": "f" * 64, "objects": [{"Key": inv["Versions"][0]["Key"], "VersionId": "v1"}]}
        self.assertEqual(len(CMD.validate_version_delete_batch(inv, base, bucket=inv["Name"], evidence_sha256="e" * 64, freeze_policy_sha256="f" * 64)["Objects"]), 1)
        outside = {**base, "objects": [{"Key": "runs/another-run/output/x", "VersionId": "v1"}]}
        with self.assertRaisesRegex(CMD.GateError, "out-of-prefix"):
            CMD.validate_version_delete_batch(inv, outside, bucket=inv["Name"], evidence_sha256="e" * 64, freeze_policy_sha256="f" * 64)
        unlisted = {**base, "objects": [{"Key": inv["Versions"][0]["Key"], "VersionId": "v2"}]}
        with self.assertRaisesRegex(CMD.GateError, "not present"):
            CMD.validate_version_delete_batch(inv, unlisted, bucket=inv["Name"], evidence_sha256="e" * 64, freeze_policy_sha256="f" * 64)

    def test_multipart_selection_requires_listed_upload_under_exact_prefix(self):
        prefix = "runs/" + CMD.RUN_ID + "/"
        inv = {"Bucket": "generated-bucket-123", "Prefix": prefix,
               "Uploads": [{"Key": prefix + "output/x", "UploadId": "u1"}]}
        batch = {"bucket": inv["Bucket"], "prefix": prefix, "evidenceClosureSha256": "e" * 64,
                 "freezePolicySha256": "f" * 64, "key": prefix + "output/x", "uploadId": "u1"}
        self.assertEqual(CMD.validate_multipart_abort(inv, batch, bucket=inv["Bucket"], evidence_sha256="e" * 64, freeze_policy_sha256="f" * 64), (prefix + "output/x", "u1"))
        batch["key"] = "runs/other/output/x"
        with self.assertRaisesRegex(CMD.GateError, "outside prefix"):
            CMD.validate_multipart_abort(inv, batch, bucket=inv["Bucket"], evidence_sha256="e" * 64, freeze_policy_sha256="f" * 64)

    def test_terminating_is_not_terminal(self):
        calls = []
        states = iter(["TERMINATING", "TERMINATED"])
        def runner(argv, **kwargs):
            calls.append(argv)
            if "describe-cluster" in argv:
                return type("R", (), {"returncode": 0, "stdout": json.dumps({"Cluster": {"Status": {"State": next(states)}}}), "stderr": ""})()
            return type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})()
        sleeps = []
        now = [1.0]
        def sleep(seconds):
            sleeps.append(seconds)
            now[0] += seconds
        result = CMD.cancel_and_wait("j-ABC123", runner=runner, clock=lambda: now[0],
                                     sleeper=sleep, timeout_seconds=60)
        self.assertEqual(result["observedState"], "TERMINATED")
        self.assertEqual(result["outcome"], "terminal")
        self.assertEqual(len([x for x in calls if "describe-cluster" in x]), 2)
        self.assertTrue(sleeps)

    def test_cancellation_failure_is_reported_and_wait_is_not_faked(self):
        def runner(argv, **kwargs):
            return type("R", (), {"returncode": 7, "stdout": "", "stderr": "denied"})()
        with self.assertRaises(CMD.GateError) as caught:
            CMD.cancel_and_wait("j-ABC123", runner=runner)
        record = json.loads(str(caught.exception))
        self.assertEqual(record["terminationRequest"], "failed")
        self.assertEqual(record["terminationReturnCode"], 7)
        self.assertIn("denied", record["terminationStderr"])

    def test_all_aws_calls_pin_account_context_arguments(self):
        argv = CMD.aws_argv("sts", "get-caller-identity")
        self.assertEqual(argv[:7], ["aws", "--profile", "scholarchain-readiness", "--region", "us-east-2", "--no-cli-pager", "sts"])

    def test_plan_has_prefix_scoped_future_commands_and_no_broad_inventory(self):
        with patch("sys.stdout", new_callable=io.StringIO) as out:
            CMD.main(["--cluster-id", "j-ABC123", "--bucket", "generated-bucket-123"])
        plan = json.loads(out.getvalue())
        cmds = plan["cleanup"]["readOnlyCommands"]
        self.assertTrue(any("list-object-versions" in c and "runs/" + CMD.RUN_ID + "/" in c for c in cmds))
        self.assertTrue(any("list-multipart-uploads" in c and "runs/" + CMD.RUN_ID + "/" in c for c in cmds))
        self.assertFalse(any("list-buckets" in c for c in cmds))
        self.assertEqual(plan["cleanup"]["actualDeletion"].split(":", 1)[0], "blocked")
        terraform = plan["terraform"]
        self.assertIn("-destroy", terraform["planningCommand"])
        self.assertEqual(terraform["applyCommand"][2], "apply")
        self.assertNotIn("-destroy", terraform["applyCommand"])


if __name__ == "__main__":
    unittest.main()
