"""Adversarial checks for duplicate approved CLI binding options."""
from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
COLLECTOR_PATH = (
    ROOT / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112"
    / "failure_evidence.py"
)
spec = importlib.util.spec_from_file_location("phase6_failure_evidence_adversarial", COLLECTOR_PATH)
assert spec is not None and spec.loader is not None
collector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(collector)

APPROVED = {
    "--profile": "scholarchain-readiness",
    "--region": "us-east-2",
    "--output": "json",
}
OPERATION = ("emr", "describe-cluster")


class CaptureBindingOptionsAdversarialTests(unittest.TestCase):
    def capture(self, argv: list[str]) -> None:
        wrapper = {
            "argv": argv,
            "stage": "synthetic-adversarial-capture",
            "exitCode": 0,
            "stdoutBase64": base64.b64encode(b'{"Cluster":{}}').decode("ascii"),
            "stderrBase64": base64.b64encode(b"").decode("ascii"),
        }
        with tempfile.TemporaryDirectory(prefix="phase11-capture-binding-") as temp:
            root = Path(temp)
            raw = json.dumps(wrapper, sort_keys=True).encode("utf-8")
            (root / "capture.json").write_bytes(raw)
            # Recompute the envelope binding for every mutated argv case.
            record = {"path": "capture.json", "sha256": hashlib.sha256(raw).hexdigest()}
            return collector._capture(root, record, "synthetic capture", OPERATION)

    def test_single_exact_binding_for_each_option_is_accepted(self):
        argv = ["aws", *OPERATION]
        for flag, value in APPROVED.items():
            argv.extend((flag, value))
        argv.append("--no-paginate")
        wrapper, body, stderr = self.capture(argv)
        self.assertEqual(wrapper["argv"], argv)
        self.assertEqual(body, {"Cluster": {}})
        self.assertEqual(stderr, "")

    def test_conflicting_repeated_binding_options_are_rejected(self):
        for flag, approved in APPROVED.items():
            for form in ("separate", "joined"):
                with self.subTest(flag=flag, conflict_form=form):
                    argv = [
                        "aws",
                        *OPERATION,
                        "--profile",
                        APPROVED["--profile"],
                        "--region",
                        APPROVED["--region"],
                        "--output",
                        APPROVED["--output"],
                        "--no-paginate",
                    ]
                    if form == "separate":
                        argv.extend((flag, "conflict-value"))
                    else:
                        argv.append(f"{flag}=conflict-value")
                    with self.assertRaises(collector.FailureEvidenceError):
                        self.capture(argv)


if __name__ == "__main__":
    unittest.main(verbosity=2)
