"""Adversarial tests for the local synthetic Phase 14 readiness fixture."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


ROOT = Path(__file__).resolve().parents[2]
VERIFIER = ROOT / "scripts" / "phase14" / "readiness.py"
SPEC = importlib.util.spec_from_file_location("phase14_readiness", VERIFIER)
readiness = importlib.util.module_from_spec(SPEC) if SPEC and SPEC.loader else None
if readiness is not None:
    SPEC.loader.exec_module(readiness)


ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
SHA = "a" * 64


def fixture():
    role_expected = {r: {"image_digest": "sha256:" + SHA, "task_revision": 3} for r in ROLES}
    expected = {
        "source_sha": "b" * 40, "account": "123456789012", "region": "us-east-2",
        "environment": "local", "plan_sha256": SHA, "roles": role_expected,
        "reviewed_destroy_addresses": [], "reviewed_replacement_addresses": [],
        "max_stabilization_seconds": 120,
    }
    observed = {
        "source_sha": expected["source_sha"], "source_clean": True,
        "account": expected["account"], "region": expected["region"],
        "environment": expected["environment"], "plan_sha256": SHA,
        "roles": {r: {**copy.deepcopy(role_expected[r]), "healthy": True, "ready": True} for r in ROLES},
        "destroy_addresses": [], "replacement_addresses": [], "stabilization_seconds": 10,
        "stabilization_timed_out": False, "critical_alarms": [], "alarm_collection_complete": True,
        "smoke_query_pass": True, "smoke_evidence_pass": True,
        "primary_exit_code": 0, "evidence_exit_code": 0, "evidence_collected": True,
    }
    signoff = {"kind": "SYNTHETIC_NOT_HUMAN_APPROVAL", "status": "FIXTURE_APPROVED",
               **{k: expected[k] for k in ("source_sha", "account", "region", "environment", "plan_sha256")}}
    return {"kind": "SCHOLARCHAIN_PHASE14_SYNTHETIC_REHEARSAL", "expected": expected,
            "observed": observed, "signoff": signoff}


@unittest.skipUnless(readiness is not None, "infra-owned scripts/phase14/readiness.py not yet available")
class ReadinessContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="_phase14-readiness-", dir=Path(__file__).parent)
        self.root = Path(self.temp.name)
        self.path = self.root / "fixture.json"

    def tearDown(self):
        self.temp.cleanup()

    def run_fixture(self, value):
        self.path.write_text(json.dumps(value, separators=(",", ":")), encoding="utf-8")
        return subprocess.run([sys.executable, str(VERIFIER), "--fixture", str(self.path)],
                              capture_output=True, text=True, check=False, timeout=10)

    def test_success_is_explicitly_offline_pending_and_creates_no_files(self):
        result = self.run_fixture(fixture())
        self.assertEqual(result.returncode, 0)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["classification"], "OFFLINE_SYNTHETIC_REHEARSAL_ONLY")
        self.assertIs(payload["deployExecuted"], False)
        self.assertIs(payload["executionAuthorized"], False)
        self.assertEqual(payload["liveGates"], "PENDING")
        self.assertEqual(list(self.root.iterdir()), [self.path])

    def test_each_source_plan_identity_signoff_role_and_safety_failure(self):
        mutations = [
            lambda x: x["observed"].update(source_clean=False),
            lambda x: x["observed"].update(source_sha="c" * 40),
            lambda x: x["observed"].update(plan_sha256="d" * 64),
            lambda x: x["expected"].pop("plan_sha256"),
            lambda x: x["observed"].pop("plan_sha256"),
            lambda x: x["observed"].update(account="000000000000"),
            lambda x: x["observed"].update(region="us-west-2"),
            lambda x: x["observed"].update(environment="persistent"),
            lambda x: x["signoff"].update(status="NOT_APPROVED"),
            lambda x: x["signoff"].update(plan_sha256="e" * 64),
            lambda x: x["signoff"].pop("account"),
            lambda x: x["observed"].update(destroy_addresses=["module.x"]),
            lambda x: x["observed"].update(replacement_addresses=["module.x"]),
            lambda x: x["observed"].update(stabilization_timed_out=True),
            lambda x: x["observed"].update(stabilization_seconds=121),
            lambda x: x["observed"].update(critical_alarms=["alarm"]),
            lambda x: x["observed"].update(alarm_collection_complete=False),
            lambda x: x["observed"].update(smoke_query_pass=False),
            lambda x: x["observed"].update(smoke_evidence_pass=False),
        ]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                value = fixture(); mutate(value)
                self.assertNotEqual(self.run_fixture(value).returncode, 0)
        for role in ROLES:
            for field, bad_value in (("image_digest", "sha256:" + "f" * 64), ("task_revision", 4),
                                     ("healthy", False), ("ready", False)):
                with self.subTest(role=role, field=field):
                    value = fixture(); value["observed"]["roles"][role][field] = bad_value
                    self.assertNotEqual(self.run_fixture(value).returncode, 0)

    def test_strict_types_boundaries_and_address_review(self):
        mutations = [
            lambda x: x["expected"].update(max_stabilization_seconds=True),
            lambda x: x["observed"].update(stabilization_seconds=True),
            lambda x: x["observed"]["roles"]["query"].update(task_revision=True),
            lambda x: x["observed"]["roles"].pop("worker"),
            lambda x: x["expected"].update(reviewed_destroy_addresses=["module.x", "module.x"]),
            lambda x: x["observed"].update(destroy_addresses=["module.x", "module.x"]),
            lambda x: x["expected"].update(reviewed_replacement_addresses=["x" * 257]),
            lambda x: x["observed"].update(critical_alarms=["alarm"] * 65),
            lambda x: x["expected"]["roles"]["query"].update(task_revision=2**63),
            lambda x: x["expected"].update(max_stabilization_seconds=601),
        ]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                value = fixture(); mutate(value)
                self.assertNotEqual(self.run_fixture(value).returncode, 0)

        value = fixture()
        value["expected"]["reviewed_destroy_addresses"] = ["module.old"]
        value["expected"]["reviewed_replacement_addresses"] = ["module.new"]
        value["observed"]["destroy_addresses"] = ["module.old"]
        value["observed"]["replacement_addresses"] = ["module.new"]
        self.assertEqual(self.run_fixture(value).returncode, 0)
        for field, unexpected in (("destroy_addresses", ["module.other"]),
                                  ("replacement_addresses", ["module.other"])):
            bad = copy.deepcopy(value); bad["observed"][field] = unexpected
            with self.subTest(unexpected=field):
                self.assertNotEqual(self.run_fixture(bad).returncode, 0)

    def test_exit_precedence_is_preserved_when_evidence_collection_fails(self):
        value = fixture(); value["observed"].update(primary_exit_code=7, evidence_exit_code=9,
                                                       evidence_collected=False)
        result = self.run_fixture(value)
        self.assertEqual(result.returncode, 7)
        self.assertEqual(json.loads(result.stdout)["primary_exit_code"], 7)
        value = fixture(); value["observed"].update(evidence_exit_code=9, evidence_collected=False)
        result = self.run_fixture(value)
        self.assertEqual(result.returncode, 9)
        self.assertEqual(json.loads(result.stdout)["evidence_exit_code"], 9)

    def test_malformed_unknown_real_kind_and_diagnostics_are_bounded(self):
        for raw in (b'{"x":1,"x":2}', b'{"x":NaN}', b"\xff", b"{" + b" " * 65536 + b"}"):
            self.path.write_bytes(raw)
            self.assertNotEqual(subprocess.run([sys.executable, str(VERIFIER), "--fixture", str(self.path)],
                                               capture_output=True).returncode, 0)
        value = fixture(); value["kind"] = "REAL_DEPLOYMENT"
        result = self.run_fixture(value)
        self.assertNotEqual(result.returncode, 0)
        value = fixture(); value["unexpected_secret_like_arbitrary_text"] = "DO_NOT_ECHO_" + "z" * 5000
        result = self.run_fixture(value)
        self.assertNotIn("DO_NOT_ECHO", result.stdout + result.stderr)
        self.assertLessEqual(len(result.stdout) + len(result.stderr), 4096)

    def test_no_execution_capability_or_ambient_environment_dependency(self):
        source = VERIFIER.read_text(encoding="utf-8")
        tree = __import__("ast").parse(source)
        ast = __import__("ast")
        imported = {alias.name.split(".")[0] for node in ast.walk(tree)
                    if isinstance(node, (ast.Import, ast.ImportFrom)) for alias in node.names}
        self.assertFalse(imported & {"subprocess", "socket", "urllib", "requests", "boto3", "os"})
        with mock.patch.dict(os.environ, {"AWS_PROFILE": "must-not-be-read", "AWS_REGION": "invalid"}):
            result = self.run_fixture(fixture())
        self.assertEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main()
