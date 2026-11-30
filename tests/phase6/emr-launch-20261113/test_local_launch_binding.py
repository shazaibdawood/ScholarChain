"""Offline binding checks using the accepted publication/readback files as read-only inputs.
No AWS calls are made. Negative inputs are passed through a controlled environment.
"""
from __future__ import annotations
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import sys
sys.dont_write_bytecode = True
from pathlib import Path
import unittest
from unittest.mock import patch

PUBLICATION = Path(r"C:\s6p4\phase6-publication.json")
RECEIPT = Path(r"C:\s6p4\publication\complete-publication-receipt.json")
SOURCE = Path(r"C:\Users\shaza\AppData\Local\Temp\scholarchain-emr-launch-plan-20261113\source\scripts\phase6\emr\ohio-candidate-20261112\validate_local_launch_binding.py")
spec = importlib.util.spec_from_file_location("validate_local_launch_binding", SOURCE)
binding = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(binding)


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def accepted_env() -> dict[str, str]:
    publication = json.loads(PUBLICATION.read_text(encoding="utf-8"))
    roles = {item["role"]: item for item in publication["objects"]}
    return {
        "SCHOLARCHAIN_PUBLICATION_PATH": str(PUBLICATION),
        "SCHOLARCHAIN_PUBLICATION_RECEIPT_PATH": str(RECEIPT),
        "SCHOLARCHAIN_PUBLICATION_HASH": sha(PUBLICATION),
        "SCHOLARCHAIN_PUBLICATION_RECEIPT_SHA256": sha(RECEIPT),
        "SCHOLARCHAIN_PUBLICATION_ACCOUNT": binding.ACCOUNT,
        "SCHOLARCHAIN_PUBLICATION_PROFILE": binding.PROFILE,
        "SCHOLARCHAIN_PUBLICATION_REGION": binding.REGION,
        "SCHOLARCHAIN_PUBLICATION_BUCKET": binding.BUCKET,
        "SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER": binding.ACCOUNT,
        "SCHOLARCHAIN_PUBLICATION_RUNID": binding.RUN_ID,
        "SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_URI": roles["sealed-deployment-manifest"]["uri"],
        "SCHOLARCHAIN_PUBLICATION_RUNTIME_BOOTSTRAP_URI": roles["bootstrap"]["uri"],
        "SCHOLARCHAIN_PUBLICATION_BUNDLE_URI": roles["application-bundle"]["uri"],
        "SCHOLARCHAIN_PUBLICATION_CONFIG_URI": roles["config"]["uri"],
        "SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_SHA256": roles["sealed-deployment-manifest"]["sha256"],
        "SCHOLARCHAIN_PUBLICATION_BUNDLE_SHA256": roles["application-bundle"]["sha256"],
    }


class LocalLaunchBindingTests(unittest.TestCase):
    def run_binding(self, env):
        output = io.StringIO()
        with patch.dict(os.environ, env, clear=True), contextlib.redirect_stdout(output):
            result = binding.main()
        return result, output.getvalue()

    def test_accepted_publication_and_readback_receipt_pass_offline(self):
        self.assertTrue(PUBLICATION.is_file())
        self.assertTrue(RECEIPT.is_file())
        result, output = self.run_binding(accepted_env())
        self.assertEqual(result, 0)
        report = json.loads(output)
        self.assertEqual(report["status"], "PASS_LOCAL_BINDING_ONLY")
        self.assertEqual(report["objects"], 48)
        self.assertEqual(report["readbackBytes"], 652636170)
        self.assertEqual(report["versionIdsChecked"], {k: list(v) for k, v in binding.EXPECTED_VERSIONS.items()})

    def test_wrong_publication_hash_fails_before_any_cloud_boundary(self):
        env = accepted_env()
        env["SCHOLARCHAIN_PUBLICATION_HASH"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "publication bytes changed"):
            self.run_binding(env)

    def test_wrong_receipt_hash_fails_closed(self):
        env = accepted_env()
        env["SCHOLARCHAIN_PUBLICATION_RECEIPT_SHA256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "receipt bytes changed"):
            self.run_binding(env)

    def test_wrong_terraform_runtime_binding_fails_closed(self):
        env = accepted_env()
        env["SCHOLARCHAIN_PUBLICATION_BUNDLE_SHA256"] = "f" * 64
        with self.assertRaisesRegex(ValueError, "application bundle SHA-256"):
            self.run_binding(env)

    def test_all_expected_sealed_version_hash_pairs_match_accepted_publication(self):
        publication = json.loads(PUBLICATION.read_text(encoding="utf-8"))
        roles = {item["role"]: item for item in publication["objects"]}
        for role, (version, digest) in binding.EXPECTED_VERSIONS.items():
            with self.subTest(role=role):
                self.assertEqual((roles[role]["versionId"], roles[role]["sha256"]), (version, digest))


if __name__ == "__main__":
    unittest.main(verbosity=2)

