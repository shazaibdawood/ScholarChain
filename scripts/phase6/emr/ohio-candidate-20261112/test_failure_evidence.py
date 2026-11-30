"""Focused offline checks for the immutable historical bootstrap-failure bundle."""
from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import hashlib
import base64

import launch_supervisor
from failure_evidence import FailureEvidenceError, _capture, validate_bootstrap_failure_bundle


FIXTURE = Path(r"C:\Users\shaza\AppData\Local\Temp\s6repair1\actual-failure-fixture-v2")


class ActualFailureEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.document = json.loads((FIXTURE / "bundle.json").read_text(encoding="utf-8"))

    def validate(self, document=None):
        bundle = copy.deepcopy(document if document is not None else self.document)
        return validate_bootstrap_failure_bundle(
            bundle, evidence_root=FIXTURE, expected_cluster_id=bundle["clusterId"],
            expected_inventory_sha256=bundle["boundInventory"]["sha256"],
            expected_selection_sha256=bundle["exactSelection"]["sha256"],
            partial_receipt_path=FIXTURE / bundle["partialReadbackReceipt"]["path"],
            partial_receipt_sha256=bundle["partialReadbackReceipt"]["sha256"])

    def test_actual_v2_partial_bundle_validates_without_success_or_cleanup_claims(self):
        result = self.validate()
        self.assertEqual(result["status"], "PARTIAL_FAILURE_EVIDENCE_VALIDATED_ONLY")
        self.assertEqual(result["clusterTerminalState"], "TERMINATED_WITH_ERRORS")
        self.assertEqual(result["sourceReadbackStatus"], "PARTIAL_MISSING_EXPORT_MANIFEST")
        self.assertEqual(result["sourceApplicationEvidenceComplete"], "PENDING_SEMANTIC_CHECK")
        self.assertFalse(result["applicationEvidenceComplete"])
        self.assertFalse(result["transportComplete"])
        self.assertFalse(result["evidenceClosure"])
        self.assertEqual(result["preservedLogCount"], 30)
        self.assertEqual(result["selectedLogVersionCount"], 30)
        self.assertFalse(result["cleanupAuthority"])
        self.assertFalse(result["multipartUploadsInspected"])
        self.assertFalse(result["multipartAbortAuthority"])
        self.assertFalse(result["chargesOffConfirmed"])
        self.assertEqual(len(result["resourceProof"]["terminatedInstances"]), 2)
        self.assertEqual(len(result["resourceProof"]["volumeNotFoundIds"]), 4)
        self.assertEqual(len(result["resourceProof"]["networkInterfaceNotFoundIds"]), 2)

    def test_success_or_cleanup_relabel_is_rejected(self):
        bundle = copy.deepcopy(self.document)
        bundle["status"] = "SUCCESS"
        with self.assertRaisesRegex(FailureEvidenceError, "partial bootstrap-failure"):
            self.validate(bundle)
        bundle = copy.deepcopy(self.document)
        bundle["cleanupAuthority"] = True
        with self.assertRaisesRegex(FailureEvidenceError, "no cleanup authority"):
            self.validate(bundle)

    def test_changed_inventory_or_selection_hash_is_rejected(self):
        bundle = copy.deepcopy(self.document)
        bundle["boundInventory"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(FailureEvidenceError, "bound S3 inventory bytes|approved hashes"):
            self.validate(bundle)
        bundle = copy.deepcopy(self.document)
        bundle["exactSelection"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(FailureEvidenceError, "exact S3 selection bytes|approved hashes"):
            self.validate(bundle)

    def test_terminal_response_and_partial_receipt_are_byte_bound(self):
        bundle = copy.deepcopy(self.document)
        bundle["rawTerminalCluster"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(FailureEvidenceError, "identity proof|SHA-256"):
            self.validate(bundle)
        with self.assertRaisesRegex(FailureEvidenceError, "receipt SHA-256"):
            validate_bootstrap_failure_bundle(
                self.document, evidence_root=FIXTURE, expected_cluster_id=self.document["clusterId"],
                expected_inventory_sha256=self.document["boundInventory"]["sha256"],
                expected_selection_sha256=self.document["exactSelection"]["sha256"],
                partial_receipt_path=FIXTURE / self.document["partialReadbackReceipt"]["path"],
                partial_receipt_sha256="0" * 64)

    def test_evidence_reservation_is_exclusive_before_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            launch_supervisor.reserve_stage_evidence(root)
            sentinel = root / "launch-progress.json"
            sentinel.write_text("reserved", encoding="utf-8")
            with self.assertRaises(launch_supervisor.GateError):
                launch_supervisor.reserve_stage_evidence(root)
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "reserved")

    def test_independent_exit_recorder_persists_exit_after_main_processing_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            launch_supervisor.reserve_stage_evidence(root)
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(.15); raise SystemExit(17)"])
            recorder = launch_supervisor.start_child_exit_recorder(child, root)
            time.sleep(.03)
            self.assertIsNone(child.poll(), "simulated main processing failure occurs before child exit")
            recorder.join(timeout=3)
            self.assertFalse(recorder.is_alive())
            payload = json.loads((root / "terraform-child-exit.json").read_text(encoding="utf-8"))
            self.assertEqual(payload["status"], "COMPLETE")
            self.assertEqual(payload["exitCode"], 17)

    def test_capture_rejects_ambiguous_profile_region_and_output_bindings(self):
        base = ["aws", "emr", "describe-cluster", "--cluster-id", "j-0123456789abcdef0",
                "--profile", "scholarchain-readiness", "--region", "us-east-2",
                "--output", "json", "--no-paginate"]
        mutations = (
            ("--profile", "other"),
            ("--region", "us-west-2"),
            ("--output", "text"),
            ("--profile=other",),
            ("--region=us-west-2",),
            ("--output=text",),
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for extra in mutations:
                with self.subTest(extra=extra):
                    argv = base + list(extra)
                    raw = json.dumps({"argv": argv, "stage": "test", "exitCode": 0,
                                      "stdoutBase64": base64.b64encode(b"{}").decode(),
                                      "stderrBase64": ""}).encode()
                    (root / "capture.json").write_bytes(raw)
                    ref = {"path": "capture.json", "sha256": hashlib.sha256(raw).hexdigest()}
                    with self.assertRaisesRegex(FailureEvidenceError, "does not bind"):
                        _capture(root, ref, "test capture", ("emr", "describe-cluster"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
