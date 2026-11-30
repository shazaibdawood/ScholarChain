"""Offline adversarial tests for repaired-bootstrap publication controls.

Every AWS-shaped response here comes from a synthetic in-process mock. The
tests never initialize an AWS client, invoke an AWS executable, or contact a
cloud endpoint.
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[3]
EMR = ROOT / "scripts/phase6/emr/ohio-candidate-20261112"
SPEC = importlib.util.spec_from_file_location("repair_publication_adversarial",
    EMR / "bootstrap_repair_publication.py")
assert SPEC and SPEC.loader
PUBLICATION = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PUBLICATION)


def copy_static_tree(destination: Path) -> None:
    """Copy only approved static inputs into a private tamper-test directory."""
    for rel in (
        "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json",
        "docs/agent-runs/phase-06/emr-repair-20261113/encryption-recipe.json",
        "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-before.json",
        "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-after.json",
        "scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh",
    ):
        target = destination / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / rel, target)


class RepairPublicationStaticAdversarialTests(unittest.TestCase):
    def test_unmodified_approved_static_inputs_pass_the_offline_gate(self):
        inputs = PUBLICATION.load_static_inputs(ROOT)
        self.assertEqual(inputs["sourceSha256"], PUBLICATION.OBJECT_SHA256)
        self.assertEqual(inputs["object"]["role"], "bootstrap-repair")

    def test_carriage_returns_are_rejected_even_when_digest_and_length_are_supplied(self):
        raw = b"#!/usr/bin/env bash\r\nexit 0\r\n"
        with self.assertRaisesRegex(PUBLICATION.GateError, "LF-only"):
            PUBLICATION.validate_bootstrap_bytes(raw, PUBLICATION.sha256_bytes(raw), len(raw))

    def test_semantically_same_but_noncanonical_policy_bytes_are_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            copy_static_tree(root)
            before = root / "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-before.json"
            before.write_bytes(b" " + before.read_bytes())
            with self.assertRaises(PUBLICATION.GateError):
                PUBLICATION.load_static_inputs(root)

    def test_policy_relaxation_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            copy_static_tree(root)
            after = root / "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-after.json"
            policy = json.loads(after.read_text(encoding="utf-8"))
            policy["Statement"].append({"Effect": "Allow", "Principal": "*",
                                        "Action": "s3:PutObject", "Resource": "*"})
            after.write_text(json.dumps(policy), encoding="utf-8")
            with self.assertRaises(PUBLICATION.GateError):
                PUBLICATION.load_static_inputs(root)


class SyntheticPublicationAws:
    """Synthetic fake for the helper's aws_call boundary."""
    def __init__(self, *, mode: str, source_bytes: bytes):
        self.mode = mode
        self.source_bytes = source_bytes
        self.calls: list[tuple[str, ...]] = []

    def __call__(self, executable, env, *argv, timeout=120, deadline=None):
        self.calls.append(tuple(argv))
        operation = tuple(argv[:2])
        if operation == ("s3api", "put-object"):
            if self.mode == "appeared-before-conditional-put":
                return PUBLICATION.subprocess.CompletedProcess(argv, 412, "", "PreconditionFailed: object appeared")
            return PUBLICATION.subprocess.CompletedProcess(argv, 0,
                json.dumps({"VersionId": "synthetic-put-version", "ETag": "synthetic-etag"}), "")
        if operation == ("s3api", "get-object"):
            Path(argv[-1]).write_bytes(self.source_bytes)
            return PUBLICATION.subprocess.CompletedProcess(argv, 0,
                json.dumps({"VersionId": "synthetic-different-version"}), "")
        raise AssertionError(f"synthetic mock received unexpected AWS operation: {operation}")


class RepairPublicationOneShotAdversarialTests(unittest.TestCase):
    def setUp(self):
        proposal_path = ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json"
        proposal = json.loads(proposal_path.read_text(encoding="utf-8"))
        source_path = ROOT / proposal["object"]["localPath"]
        # This tests transaction handling independently of the static-input
        # gate. The positive static-input test above owns verification of that
        # separate boundary.
        self.inputs = {"proposal": proposal, "proposalSha256": PUBLICATION.PROPOSAL_SHA256,
                       "object": proposal["object"], "sourcePath": source_path,
                       "sourceBytes": source_path.read_bytes(), "sourceSha256": PUBLICATION.OBJECT_SHA256,
                       "beforePolicy": {}, "beforePolicyBytes": b"", "afterPolicy": {}, "afterPolicyBytes": b""}
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.ledger = self.root / "ledger.json"
        self.ledger.write_text("{}", encoding="utf-8")
        self.paths = {"tool_aws": self.root / "synthetic-aws.exe", "baseLedger": self.ledger}
        self.args = type("Args", (), {"source_root": str(ROOT),
                                      "workroot": str(self.root / "external-workroot")})()
        self.source = {"sourceCommit": "a" * 40, "sourceTree": "b" * 40,
                       "commitManifestSha256": "c" * 64, "completeSourceBindingSha256": "d" * 64}

    def run_synthetic(self, fake):
        def synthetic_reservation(path, _source_root):
            path.mkdir(parents=True, exist_ok=False)
            names = ("receipt.json", "put-response.json", "policy-put-response.json",
                     "policy-readback.json", "readback.bin", "freeze-policy.json",
                     "final-binding.json")
            result = {}
            for name in names:
                target = path / name
                target.open("xb").close()
                result[name] = target
            return result

        with patch.object(PUBLICATION, "prechecks", return_value={"synthetic": True}), \
             patch.object(PUBLICATION, "reserve_workroot", side_effect=synthetic_reservation), \
             patch.object(PUBLICATION, "aws_call", side_effect=fake):
            return PUBLICATION.execute_transaction(self.args, self.inputs, {}, self.paths, self.source)

    def test_dynamic_version_id_mismatch_stops_after_one_put_without_policy_or_retry(self):
        fake = SyntheticPublicationAws(mode="version-mismatch", source_bytes=self.inputs["sourceBytes"])
        with self.assertRaisesRegex(PUBLICATION.GateError, "full-byte readback mismatch"):
            self.run_synthetic(fake)
        self.assertEqual(sum(call[:2] == ("s3api", "put-object") for call in fake.calls), 1)
        self.assertEqual(sum(call[:2] == ("s3api", "put-bucket-policy") for call in fake.calls), 0)
        self.assertEqual(sum(call[:2] == ("s3api", "get-object") for call in fake.calls), 1)

    def test_conditional_put_collision_is_not_retried(self):
        fake = SyntheticPublicationAws(mode="appeared-before-conditional-put", source_bytes=self.inputs["sourceBytes"])
        with self.assertRaisesRegex(PUBLICATION.GateError, "one conditional PUT failed/ambiguous; no retry"):
            self.run_synthetic(fake)
        self.assertEqual(sum(call[:2] == ("s3api", "put-object") for call in fake.calls), 1)
        self.assertFalse(any(call[:2] == ("s3api", "put-bucket-policy") for call in fake.calls))


if __name__ == "__main__":
    unittest.main(verbosity=2)
