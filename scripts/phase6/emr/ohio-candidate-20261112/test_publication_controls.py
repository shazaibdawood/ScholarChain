import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import publication_controls as controls


class PublicationControlsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        (self.root / "object.bin").write_bytes(b"bounded-fixture")
        digest = hashlib.sha256(b"bounded-fixture").hexdigest()
        self.data = {
            "account": controls.ACCOUNT,
            "region": controls.REGION,
            "bucket": controls.BUCKET,
            "runId": controls.RUN_ID,
            "profile": "scholarchain-readiness",
            "principals": {
                "writerArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
                "freezeOperatorArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
                "executionArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
                "emrRuntimeArn": "arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2",
            },
            "objects": [{"localPath": "object.bin", "key": controls.RUNTIME + "object.bin", "role": "runtime-artifact", "sha256": digest, "bytes": len(b"bounded-fixture")}],
        }

    def tearDown(self):
        self.temp.cleanup()

    def test_exact_scope_local_hash_and_policy(self):
        parsed, raw = controls.canonical_manifest(Path(self._manifest()))
        controls.verify_local_files(parsed, self.root)
        self.assertEqual(len(raw) > 0, True)
        policy = controls.freeze_policy(parsed)
        controls.validate_freeze_policy(policy, parsed)
        self.assertFalse(any(item["Effect"] == "Allow" for item in policy["Statement"]))

    def test_rejects_out_of_prefix_and_duplicate_key(self):
        self.data["objects"][0]["key"] = "runs/other/input/object.bin"
        with self.assertRaises(controls.GateError):
            controls.canonical_manifest(Path(self._manifest()))
        self.data["objects"][0]["key"] = controls.RUNTIME + "object.bin"
        self.data["objects"].append(dict(self.data["objects"][0], localPath="other.bin"))
        with self.assertRaises(controls.GateError):
            controls.canonical_manifest(Path(self._manifest()))

    def test_rejects_duplicate_singleton_publication_role(self):
        self.data["objects"][0]["role"] = "bootstrap"
        self.data["objects"].append(dict(self.data["objects"][0], localPath="other.bin",
                                         key=controls.RUNTIME + "other.bin"))
        with self.assertRaisesRegex(controls.GateError, "duplicate singleton publication role: bootstrap"):
            controls.canonical_manifest(Path(self._manifest()))

    def test_allows_repeated_multivalue_roles(self):
        self.data["objects"].append(dict(self.data["objects"][0], localPath="other.bin",
                                         key=controls.RUNTIME + "other.bin"))
        controls.canonical_manifest(Path(self._manifest()))

    def test_rejects_wrong_role_and_overbroad_policy(self):
        self.data["principals"]["emrRuntimeArn"] = "arn:aws:iam::999999999999:role/other"
        with self.assertRaises(controls.GateError):
            controls.canonical_manifest(Path(self._manifest()))
        self.data["principals"]["emrRuntimeArn"] = "arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2"
        policy = controls.freeze_policy(self.data)
        policy["Statement"].append({"Effect": "Allow", "Principal": "*", "Action": "s3:*", "Resource": "*"})
        with self.assertRaises(controls.GateError):
            controls.validate_freeze_policy(policy, self.data)

    def test_rejects_lifecycle_that_can_expire_frozen_prefix(self):
        with self.assertRaises(controls.GateError):
            controls.check_lifecycle({"Rules": [{"ID": "bad", "Status": "Enabled", "Filter": {"Prefix": "runs/"}, "Expiration": {"Days": 1}}]}, [controls.RUNTIME, controls.INPUT])

    def _manifest(self):
        path = self.root / "manifest.json"
        path.write_text(json.dumps(self.data), encoding="utf-8")
        return path


if __name__ == "__main__":
    unittest.main()
