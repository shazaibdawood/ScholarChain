"""Adversarial canonical publication manifest role cardinality regressions."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
PRODUCTION = ROOT / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112" / "publication_controls.py"
SPEC = importlib.util.spec_from_file_location("phase6_publication_controls", PRODUCTION)
assert SPEC is not None and SPEC.loader is not None
CONTROLS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CONTROLS)
SINGULAR_ROLES = ("sealed-deployment-manifest", "bootstrap", "application-bundle", "config")


class PublicationRoleCardinalityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        (self.root / "object.bin").write_bytes(b"synthetic publication fixture")
        self.data = {
            "account": CONTROLS.ACCOUNT, "region": CONTROLS.REGION,
            "bucket": CONTROLS.BUCKET, "runId": CONTROLS.RUN_ID,
            "profile": "scholarchain-readiness",
            "principals": {
                "writerArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
                "freezeOperatorArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
                "executionArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
                "emrRuntimeArn": "arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2",
            },
            "objects": [self._object("runtime-artifact", "object.bin")],
        }

    def tearDown(self):
        self.temp.cleanup()

    def test_valid_manifest_and_legitimate_repeat_roles_are_accepted(self):
        for role in ("input-file", "runtime-artifact"):
            self.data["objects"].append(self._object(role, f"repeat-{role}.bin"))
            (self.root / f"repeat-{role}.bin").write_bytes(b"same synthetic bytes")
            repeated = self.data["objects"][-1]
            repeated["sha256"] = hashlib.sha256((self.root / repeated["localPath"]).read_bytes()).hexdigest()
            repeated["bytes"] = (self.root / repeated["localPath"]).stat().st_size
        self.assertEqual(CONTROLS.canonical_manifest(self._manifest())[0]["objects"], self.data["objects"])

    def test_each_singular_role_rejects_duplicate_objects_with_other_fields_valid(self):
        for role in SINGULAR_ROLES:
            with self.subTest(role=role):
                self.data["objects"] = [self._object(role, f"{role}-one.bin"), self._object(role, f"{role}-two.bin")]
                for item in self.data["objects"]:
                    (self.root / item["localPath"]).write_bytes(b"valid synthetic bytes")
                with self.assertRaises(CONTROLS.GateError):
                    CONTROLS.canonical_manifest(self._manifest())

    def _object(self, role: str, local: str) -> dict:
        payload = b"synthetic publication fixture" if local == "object.bin" else b"valid synthetic bytes"
        return {"localPath": local, "key": f"{CONTROLS.RUNTIME}{local}", "role": role,
                "sha256": hashlib.sha256(payload).hexdigest(), "bytes": len(payload)}

    def _manifest(self) -> Path:
        path = self.root / "manifest.json"
        path.write_text(json.dumps(self.data), encoding="utf-8")
        return path


if __name__ == "__main__":
    unittest.main()
