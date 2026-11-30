"""Adversarial regression for exact manifest-to-closure physical paths.

The byte payload is synthetic and is not genuine Parquet or Spark evidence.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
PRODUCTION = ROOT / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112" / "account_bound_cleanup.py"
SPEC = importlib.util.spec_from_file_location("phase6_account_bound_cleanup", PRODUCTION)
assert SPEC is not None and SPEC.loader is not None
CLEANUP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CLEANUP)


class CleanupReferentPathTests(unittest.TestCase):
    def test_matching_full_path_is_accepted_with_rehashed_complete_closure(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.assertTrue(self._verify(root, "physical/part-000.parquet"))

    def test_same_basename_under_different_root_is_rejected_as_missing_referent(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "different-root").mkdir()
            with self.assertRaisesRegex(CLEANUP.GateError, "manifest physical referent missing from closure"):
                self._verify(root, "nested/part-000.parquet")

    def _verify(self, root: Path, reference: str) -> dict:
        for name in CLEANUP.REQUIRED_EVIDENCE:
            (root / name).write_text("{}", encoding="utf-8")
        output = root / "output-manifest.json"
        output.write_text(json.dumps({"files": [reference]}), encoding="utf-8")
        physical = root / "physical" / "part-000.parquet"
        physical.parent.mkdir(exist_ok=True)
        physical.write_bytes(b"synthetic parquet placeholder bytes")
        rows = []
        for name in sorted(CLEANUP.REQUIRED_EVIDENCE):
            path = root / name
            payload = path.read_bytes()
            rows.append({"path": name, "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()})
        payload = physical.read_bytes()
        rows.append({"path": "physical/part-000.parquet", "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()})
        closure_doc = {
            "mode": "offline-evidence-closure", "evidenceCollected": True,
            "clusterTerminated": True, "clusterState": "TERMINATED",
            "clusterId": "j-ABC123", "bucket": "synthetic-bucket-123",
            "runPrefix": "runs/p6s25-ohio-1112", "runRoot": str(root),
            "preservesOriginalHdfsManifest": True, "files": rows,
        }
        closure = root / "closure.json"
        closure.write_text(json.dumps(closure_doc), encoding="utf-8")
        return CLEANUP.verify_evidence(
            closure, hashlib.sha256(closure.read_bytes()).hexdigest(),
            bucket="synthetic-bucket-123", prefix=closure_doc["runPrefix"], cluster_id="j-ABC123",
        )


if __name__ == "__main__":
    unittest.main()
