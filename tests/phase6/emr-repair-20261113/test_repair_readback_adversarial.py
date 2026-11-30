"""Additional fail-closed checks for repair readback inventory classification.

All cloud-shaped responses in this file are synthetic and remain in-process.
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[3]
EMR = ROOT / "scripts/phase6/emr/ohio-candidate-20261112"
sys.path.insert(0, str(EMR))
PRIOR_RECEIPT = Path(r"C:\s6emr1\readback-receipt.json")
PRIOR_RECEIPT_SHA256 = "78917503d5cee535a121c65bf12893913f7909d541bb78d50c8f49a8b728026f"


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


READBACK = load("repair_readback_adversarial", EMR / "readback_exported_evidence.py")
FAILURE = load("repair_readback_prior_failure", EMR / "failure_evidence.py")


class ReadbackInventoryAdversarialTests(unittest.TestCase):
    def test_unknown_repair_key_is_rejected_before_any_object_readback(self):
        if not PRIOR_RECEIPT.is_file():
            self.skipTest("approved immutable prior partial receipt is unavailable")
        prior = json.loads(PRIOR_RECEIPT.read_text(encoding="utf-8"))
        # Validate the real approved receipt and use only its exact 30 key/version/size tuples.
        prior_receipt, prior_tuples, _ = FAILURE._readback_logs(
            PRIOR_RECEIPT, PRIOR_RECEIPT_SHA256, prior["clusterId"])
        self.assertEqual(len(prior_tuples), 30)

        accepted_versions, live = {}, []
        for i in range(48):
            key, version, size = f"runs/{READBACK.RUN_ID}/runtime/base-{i}", f"base-v-{i}", i + 1
            accepted_versions[(key, version)] = {"bytes": size, "isLatest": True}
            live.append({"Key": key, "VersionId": version, "Size": size, "IsLatest": True})
        for i in range(3):
            key, version, size = f"runs/{READBACK.RUN_ID}/runtime/base-{i}", f"base-old-{i}", i + 10
            accepted_versions[(key, version)] = {"bytes": size, "isLatest": False}
            live.append({"Key": key, "VersionId": version, "Size": size, "IsLatest": False})
        live.extend({"Key": row["key"], "VersionId": row["versionId"],
                     "Size": row["bytes"], "IsLatest": True} for row in prior_receipt["objects"])
        approved_repair = {"key": f"runs/{READBACK.RUN_ID}/repairs/bootstrap-approved.sh",
                           "bytes": 12, "uri": "synthetic://repair",
                           "sha256": "1" * 64}
        approved_version = "synthetic-repair-version"
        live.append({"Key": approved_repair["key"], "VersionId": approved_version,
                     "Size": approved_repair["bytes"], "IsLatest": True})
        live.append({"Key": f"runs/{READBACK.RUN_ID}/repairs/bootstrap-unknown.sh",
                     "VersionId": "synthetic-unknown-version", "Size": 8, "IsLatest": True})
        cluster_id = "j-SYNTHETICCURRENT123"
        aws_calls = []

        def fake_aws(profile, *args, runner=subprocess.run):
            aws_calls.append(tuple(args))
            if args[:2] == ("emr", "describe-cluster"):
                return subprocess.CompletedProcess([], 0, json.dumps({"Cluster": {
                    "Id": cluster_id,
                    "Tags": [{"Key": "RunId", "Value": READBACK.RUN_ID},
                             {"Key": "Purpose", "Value": "scholarchain-phase6-validation"}],
                    "Status": {"State": "TERMINATED_WITH_ERRORS"}}}), "")
            if args[:2] == ("s3api", "get-bucket-versioning"):
                return subprocess.CompletedProcess([], 0, '{"Status":"Enabled"}', "")
            self.fail(f"unknown repair key must fail before any object GET: {args}")

        # This mirrors the validated repair-extension shape while remaining wholly synthetic.
        repair = {"object": approved_repair, "versionId": approved_version,
                  "proposalSha256": "2" * 64, "bindingSha256": "3" * 64}
        with tempfile.TemporaryDirectory(prefix="repair-readback-adversarial-") as temp, \
             patch.object(READBACK.pub, "verify_executor_identity"), \
             patch.object(READBACK, "validate_reused_proofs", return_value=({}, {}, {"versions": accepted_versions})), \
             patch.object(READBACK, "list_all_versions", return_value=(live, [])), \
             patch.object(READBACK, "aws", side_effect=fake_aws), \
             patch.object(READBACK.launch_binding, "load_repair_extension", return_value=repair):
            root = Path(temp)
            with self.assertRaisesRegex(READBACK.ReadbackError, "unknown bootstrap repair key or VersionId"):
                READBACK.readback_new_outputs(
                    "scholarchain-readiness", cluster_id, root / "out", root / "receipt.json",
                    root / "publication.json", READBACK.ACCEPTED_PUBLICATION_SHA256,
                    root / "complete-receipt.json", READBACK.ACCEPTED_RECEIPT_SHA256,
                    root / "ledger.json", READBACK.ACCEPTED_LEDGER_SHA256, True,
                    bootstrap_repair_proposal=root / "proposal.json", bootstrap_repair_proposal_sha="a" * 64,
                    bootstrap_repair_binding=root / "binding.json", bootstrap_repair_binding_sha="b" * 64,
                    repair_source_commit="c" * 40, prior_failed_readback=PRIOR_RECEIPT,
                    prior_failed_readback_sha=PRIOR_RECEIPT_SHA256)
        self.assertFalse(any(call[:2] == ("s3api", "get-object") for call in aws_calls))


if __name__ == "__main__":
    unittest.main(verbosity=2)
