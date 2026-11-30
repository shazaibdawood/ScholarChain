"""Synthetic end-to-end contract test between repair producer and consumer.

The producer's AWS boundary is an in-process synthetic fake. The consumer is
the real local launch-binding validator. No AWS client, CLI, or endpoint is
used. Accepted base-publication files are read-only inputs.
"""
from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[3]
EMR = ROOT / "scripts/phase6/emr/ohio-candidate-20261112"


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


PRODUCER = load("repair_contract_producer", EMR / "bootstrap_repair_publication.py")
CONSUMER = load("repair_contract_consumer", EMR / "validate_local_launch_binding.py")
BASE_PUBLICATION = Path(r"C:\s6p4\phase6-publication.json")
BASE_RECEIPT = Path(r"C:\s6p4\publication\complete-publication-receipt.json")


def file_sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class SyntheticRepairAws:
    """Synthetic AWS call results for the publisher's one-shot state machine."""
    def __init__(self, source_bytes: bytes, after_policy: dict):
        self.source_bytes = source_bytes
        self.after_policy = after_policy
        self.calls: list[tuple[str, ...]] = []

    def aws_call(self, _exe, _env, *argv, timeout=120, deadline=None):
        call = tuple(argv)
        self.calls.append(call)
        if call[:2] == ("s3api", "put-object"):
            return PRODUCER.subprocess.CompletedProcess([], 0,
                json.dumps({"VersionId": "synthetic-repair-version-v1", "ETag": "synthetic-etag"}), "")
        if call[:2] == ("s3api", "get-object"):
            Path(call[-1]).write_bytes(self.source_bytes)
            return PRODUCER.subprocess.CompletedProcess([], 0,
                json.dumps({"VersionId": "synthetic-repair-version-v1"}), "")
        if call[:2] == ("s3api", "put-bucket-policy"):
            return PRODUCER.subprocess.CompletedProcess([], 0, "{}", "")
        raise AssertionError(f"synthetic publisher received unexpected AWS call: {call}")

    def aws_json(self, _exe, _env, *argv, deadline=None):
        call = tuple(argv)
        self.calls.append(call)
        if call[:2] == ("s3api", "get-bucket-policy"):
            return {"Policy": json.dumps(self.after_policy)}
        raise AssertionError(f"synthetic publisher received unexpected AWS JSON read: {call}")


class RepairProducerConsumerContractTests(unittest.TestCase):
    def setUp(self):
        if not BASE_PUBLICATION.is_file() or not BASE_RECEIPT.is_file():
            self.skipTest("accepted base publication artifacts are unavailable in this repair workspace")
        self.temp = tempfile.TemporaryDirectory(prefix="repair-producer-consumer-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.inputs = PRODUCER.load_static_inputs(ROOT)
        self.base_pub_doc = json.loads(BASE_PUBLICATION.read_text(encoding="utf-8"))
        self.base_roles = {row["role"]: row for row in self.base_pub_doc["objects"]}
        self.ledger = self.root / "ledger.json"
        self.ledger.write_text("{}", encoding="utf-8")
        self.paths = {"tool_aws": self.root / "synthetic-aws.exe", "baseLedger": self.ledger}
        self.workroot = self.root / "publisher-workroot"
        self.source = {"sourceCommit": "a" * 40, "sourceTree": "b" * 40,
                       "commitManifestSha256": "c" * 64,
                       "completeSourceBindingSha256": "d" * 64}
        self.fake_aws = SyntheticRepairAws(self.inputs["sourceBytes"], self.inputs["afterPolicy"])
        self.args = type("Args", (), {"source_root": str(ROOT), "workroot": str(self.workroot)})()

    def produce_from_real_function(self) -> dict:
        def synthetic_prechecks(inputs, paths, env, policy_path, ledger):
            policy_path.write_bytes(inputs["afterPolicyBytes"])
            return {"fixture": "synthetic-prechecks"}

        with patch.object(PRODUCER, "prechecks", side_effect=synthetic_prechecks), \
             patch.object(PRODUCER, "aws_call", side_effect=self.fake_aws.aws_call), \
             patch.object(PRODUCER, "aws_json", side_effect=self.fake_aws.aws_json):
            final = PRODUCER.execute_transaction(self.args, self.inputs, {}, self.paths, self.source)
        binding_path = self.workroot / "final-binding.json"
        self.assertTrue(binding_path.is_file())
        self.assertEqual(json.loads(binding_path.read_text(encoding="utf-8")), final)
        self.assertEqual(final["object"]["versionId"], "synthetic-repair-version-v1")
        self.assertEqual(final["readback"]["localPath"], str(self.workroot / "readback.bin"))
        return final

    def consumer_env(self, binding_path: Path) -> dict[str, str]:
        proposal_path = ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json"
        return {
            "SCHOLARCHAIN_PUBLICATION_PATH": str(BASE_PUBLICATION),
            "SCHOLARCHAIN_PUBLICATION_RECEIPT_PATH": str(BASE_RECEIPT),
            "SCHOLARCHAIN_PUBLICATION_HASH": file_sha(BASE_PUBLICATION),
            "SCHOLARCHAIN_PUBLICATION_RECEIPT_SHA256": file_sha(BASE_RECEIPT),
            "SCHOLARCHAIN_PUBLICATION_ACCOUNT": CONSUMER.ACCOUNT,
            "SCHOLARCHAIN_PUBLICATION_PROFILE": CONSUMER.PROFILE,
            "SCHOLARCHAIN_PUBLICATION_REGION": CONSUMER.REGION,
            "SCHOLARCHAIN_PUBLICATION_BUCKET": CONSUMER.BUCKET,
            "SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER": CONSUMER.ACCOUNT,
            "SCHOLARCHAIN_PUBLICATION_RUNID": CONSUMER.RUN_ID,
            "SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_URI": self.base_roles["sealed-deployment-manifest"]["uri"],
            "SCHOLARCHAIN_PUBLICATION_RUNTIME_BOOTSTRAP_URI": json.loads((ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json").read_text(encoding="utf-8"))["object"]["uri"],
            "SCHOLARCHAIN_PUBLICATION_BUNDLE_URI": self.base_roles["application-bundle"]["uri"],
            "SCHOLARCHAIN_PUBLICATION_CONFIG_URI": self.base_roles["config"]["uri"],
            "SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_SHA256": self.base_roles["sealed-deployment-manifest"]["sha256"],
            "SCHOLARCHAIN_PUBLICATION_BUNDLE_SHA256": self.base_roles["application-bundle"]["sha256"],
            "SCHOLARCHAIN_BOOTSTRAP_REPAIR_PROPOSAL_PATH": str(proposal_path),
            "SCHOLARCHAIN_BOOTSTRAP_REPAIR_PROPOSAL_SHA256": PRODUCER.PROPOSAL_SHA256,
            "SCHOLARCHAIN_BOOTSTRAP_REPAIR_BINDING_PATH": str(binding_path),
            "SCHOLARCHAIN_BOOTSTRAP_REPAIR_BINDING_SHA256": file_sha(binding_path),
            "SCHOLARCHAIN_BOOTSTRAP_REPAIR_SOURCE_COMMIT": self.source["sourceCommit"],
        }

    def run_consumer(self, binding_path: Path):
        output = io.StringIO()
        with patch.dict(os.environ, self.consumer_env(binding_path), clear=True), \
             contextlib.redirect_stdout(output):
            code = CONSUMER.main()
        return code, json.loads(output.getvalue())

    def test_real_producer_binding_is_accepted_and_version_or_readback_mutation_rejected(self):
        self.produce_from_real_function()
        binding_path = self.workroot / "final-binding.json"

        code, report = self.run_consumer(binding_path)
        self.assertEqual(code, 0)
        self.assertEqual(report["status"], "PASS_LOCAL_BINDING_ONLY")
        self.assertEqual(report["bootstrapRepair"]["versionId"], "synthetic-repair-version-v1")

        bad_binding = self.root / "wrong-version-binding.json"
        bad_doc = json.loads(binding_path.read_text(encoding="utf-8"))
        bad_doc["object"]["versionId"] = "synthetic-repair-version-mutated"
        bad_binding.write_text(json.dumps(bad_doc, sort_keys=True), encoding="utf-8")
        with self.assertRaises(ValueError):
            self.run_consumer(bad_binding)

        readback_path = self.workroot / "readback.bin"
        original = readback_path.read_bytes()
        readback_path.write_bytes(b"X" * len(original))
        try:
            with self.assertRaises(ValueError):
                self.run_consumer(binding_path)
        finally:
            readback_path.write_bytes(original)


if __name__ == "__main__":
    unittest.main(verbosity=2)
