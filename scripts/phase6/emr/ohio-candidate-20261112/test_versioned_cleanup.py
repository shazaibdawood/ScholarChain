import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import publication_controls as pub
import versioned_cleanup as cleanup


class VersionedCleanupTests(unittest.TestCase):
    def setUp(self):
        self.inventory = {
            "account": cleanup.ACCOUNT, "region": cleanup.REGION,
            "bucket": cleanup.BUCKET, "prefix": cleanup.PREFIX,
            "versions": [{"key": cleanup.PREFIX + "runtime/a", "versionId": "v1", "deleteMarker": False}],
            "uploads": [{"key": cleanup.PREFIX + "logs/b", "uploadId": "u1"}],
        }
        self.frozen = "f" * 64
        self.thaw = "t" * 64
        self.evidence = "e" * 64
        self.selection = {
            "account": cleanup.ACCOUNT, "region": cleanup.REGION,
            "bucket": cleanup.BUCKET, "prefix": cleanup.PREFIX,
            "inventorySha256": "i" * 64, "evidenceClosureSha256": self.evidence,
            "frozenPolicySha256": self.frozen, "thawPolicySha256": self.thaw,
            "objects": [{"key": cleanup.PREFIX + "runtime/a", "versionId": "v1"}],
            "uploads": [{"key": cleanup.PREFIX + "logs/b", "uploadId": "u1"}],
        }

    def test_selection_must_cover_exact_inventory(self):
        selected_hash = cleanup.sha256(cleanup.canon(self.selection))
        cleanup.validate_inventory_and_selection(self.inventory, "i" * 64, self.selection,
            selected_hash, evidence_sha=self.evidence, frozen_sha=self.frozen, thaw_sha=self.thaw)
        self.selection["objects"] = []
        with self.assertRaises(cleanup.CleanupError):
            cleanup.validate_inventory_and_selection(self.inventory, "i" * 64, self.selection,
                cleanup.sha256(cleanup.canon(self.selection)), evidence_sha=self.evidence,
                frozen_sha=self.frozen, thaw_sha=self.thaw)

    def test_rejects_wrong_binding_or_out_of_scope_inventory(self):
        wrong = dict(self.inventory)
        wrong["versions"] = [{"key": "runs/other/input/x", "versionId": "v2"}]
        with self.assertRaises(cleanup.CleanupError):
            cleanup.validate_inventory_and_selection(wrong, "i" * 64, self.selection,
                cleanup.sha256(cleanup.canon(self.selection)), evidence_sha=self.evidence,
                frozen_sha=self.frozen, thaw_sha=self.thaw)

    def test_thaw_policy_only_exempts_exact_operator_without_allows(self):
        data = {"principals": {
            "writerArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
            "freezeOperatorArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
            "executionArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
            "emrRuntimeArn": "arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2",
        }}
        policy = pub.thaw_policy(data)
        pub.validate_thaw_policy(policy, data)
        policy["Statement"].append({"Effect": "Allow", "Principal": "*", "Action": "s3:*", "Resource": "*"})
        with self.assertRaises(pub.GateError):
            pub.validate_thaw_policy(policy, data)

    def test_cleanup_requires_every_run_prefix_version_read_back(self):
        inv = {"versions": [{"key": "runs/p6s25-ohio-1112/runtime/a", "versionId": "v1", "deleteMarker": False}], "uploads": []}
        receipt = {"objects": [{"key": "runs/p6s25-ohio-1112/runtime/a", "versionId": "v1"}]}
        cleanup.validate_readback_inventory(inv, receipt)
        receipt["objects"] = []
        with self.assertRaises(cleanup.CleanupError):
            cleanup.validate_readback_inventory(inv, receipt)

    def test_remote_receipt_requires_exact_manifest_object_set(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            manifest_doc = {
                "mode": "pretermination-hdfs-evidence-export", "account": cleanup.ACCOUNT,
                "region": cleanup.REGION, "bucket": cleanup.BUCKET, "runId": cleanup.RUN_ID,
                "destinationPrefix": cleanup.PREFIX + "output/evidence/",
                "files": [{"key": cleanup.PREFIX + "output/evidence/a.parquet", "versionId": "ev1", "bytes": 4, "sha256": "a" * 64}],
            }
            receipt = {
                "status": "PASS_FULL_BYTE_VERSION_READBACK", "account": cleanup.ACCOUNT,
                "region": cleanup.REGION, "bucket": cleanup.BUCKET, "runId": cleanup.RUN_ID,
                "exportManifest": manifest_doc,
                "manifestReadback": {"readbackStatus": "PASS", "sha256": "b" * 64, "readbackSha256": "b" * 64, "bytes": 2, "readbackBytes": 2},
                "objects": [{"key": cleanup.PREFIX + "output/evidence/a.parquet", "versionId": "ev1", "bytes": 4, "sha256": "a" * 64, "readbackBytes": 4, "readbackSha256": "a" * 64, "readbackStatus": "PASS"}],
            }
            manifest_doc_path, receipt_path = root / "closure.json", root / "remote.json"
            # Existing evidence verifier is mocked; this test exercises only receipt binding.
            receipt_raw = json.dumps(receipt).encode()
            receipt_path.write_bytes(receipt_raw)
            from unittest.mock import patch
            with patch("account_bound_cleanup.verify_evidence", return_value={"ok": True}), \
                 patch.object(cleanup, "verify_identity", return_value={"Account": cleanup.ACCOUNT}), \
                 patch.object(cleanup, "parse", side_effect=[{"Cluster": {"Id": "j-a", "Tags": [{"Key": "RunId", "Value": cleanup.RUN_ID}, {"Key": "Purpose", "Value": cleanup.PURPOSE}], "Status": {"State": "TERMINATED"}}}, {"TagSet": [{"Key": "RunId", "Value": cleanup.RUN_ID}, {"Key": "Purpose", "Value": cleanup.PURPOSE}]}, {"LocationConstraint": cleanup.REGION}]), \
                 patch.object(cleanup, "aws", return_value=type("R", (), {"stdout": "{}"})()):
                manifest_doc_path.write_text(json.dumps(manifest_doc), encoding="utf-8")
                receipt["objects"] = []
                receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
                bad_hash = hashlib.sha256(receipt_path.read_bytes()).hexdigest()
                with self.assertRaises(cleanup.CleanupError):
                    cleanup.verify_run_scope("j-a", cleanup.PROFILE, manifest_doc_path, "e" * 64,
                                             receipt_path, bad_hash)


if __name__ == "__main__":
    unittest.main()
