"""Offline tests for the Ohio account-bound watchdog wrapper."""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("bound_watchdog", Path(__file__).with_name("bound_watchdog.py"))
assert SPEC and SPEC.loader
WD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(WD)


CLUSTER = "j-Abc123"
BUCKET = "scholarchain-candidate-123"


class FakeAws:
    def __init__(self, *, account="001531385091", cluster_tags=None, states=None, terminate_code=0):
        self.account = account
        self.cluster_tags = cluster_tags or [
            {"Key": "RunId", "Value": WD.ACCOUNT_BOUND.RUN_ID},
            {"Key": "Purpose", "Value": WD.ACCOUNT_BOUND.PURPOSE},
        ]
        self.states = list(states or ["RUNNING"])
        self.terminate_code = terminate_code
        self.calls = []

    def __call__(self, argv, **kwargs):
        self.calls.append(list(argv))
        if argv[-3:] == ["sts", "get-caller-identity", "--output", "json"] or "get-caller-identity" in argv:
            return WD.subprocess.CompletedProcess(argv, 0, json.dumps({"Account": self.account}), "")
        if "describe-cluster" in argv:
            state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
            return WD.subprocess.CompletedProcess(argv, 0, json.dumps({"Cluster": {
                "Id": CLUSTER, "Tags": self.cluster_tags, "Status": {"State": state}}}), "")
        if "terminate-clusters" in argv:
            return WD.subprocess.CompletedProcess(argv, self.terminate_code, "", "terminate denied" if self.terminate_code else "")
        raise AssertionError(f"unexpected AWS argv: {argv}")


class BoundWatchdogTests(unittest.TestCase):
    def invoke(self, tmp, aws, *, epoch="100", max_minutes="1", clock=None, sleeper=None):
        manifest = Path(tmp) / "failure.json"
        args = ["--cluster-id", CLUSTER, "--attempt-start-epoch", epoch,
                "--max-runtime-minutes", max_minutes, "--manifest-path", str(manifest),
                "--execute", "--human-approved"]
        env = patch.dict(os.environ, {"SCHOLARCHAIN_HUMAN_APPROVED": "YES"})
        with env, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = WD.main(args, runner=aws, clock=clock or (lambda: 1000), sleeper=sleeper or (lambda _: None))
        return code, json.loads(manifest.read_text(encoding="utf-8"))

    def test_default_offline_plan_uses_zero_aws_calls(self):
        aws = lambda *a, **k: (_ for _ in ()).throw(AssertionError("AWS call in default mode"))
        with contextlib.redirect_stdout(io.StringIO()):
            code = WD.main(["--cluster-id", CLUSTER, "--attempt-start-epoch", "100", "--max-runtime-minutes", "1"], runner=aws)
        self.assertEqual(code, 0)

    def test_wrong_account_preflight_writes_manifest_before_any_termination(self):
        aws = FakeAws(account="999999999999")
        with tempfile.TemporaryDirectory() as tmp:
            code, manifest = self.invoke(tmp, aws)
        self.assertEqual(code, 2)
        self.assertEqual(manifest["scopePreflight"], "failed")
        self.assertFalse(any("terminate-clusters" in c for c in aws.calls))
        self.assertEqual(len(aws.calls), 1)

    def test_expired_first_attempt_deadline_terminates_immediately_and_pins_argv(self):
        aws = FakeAws(states=["RUNNING", "TERMINATED"])
        with tempfile.TemporaryDirectory() as tmp:
            code, manifest = self.invoke(tmp, aws, epoch="100", clock=lambda: 1000)
        self.assertEqual(code, 0)
        operations = [next((x for x in ("get-caller-identity", "describe-cluster", "terminate-clusters") if x in c), "unknown") for c in aws.calls]
        self.assertEqual(operations, ["get-caller-identity", "describe-cluster", "terminate-clusters", "describe-cluster"])
        self.assertTrue(all(c[:6] == ["aws", "--profile", "scholarchain-readiness", "--region", "us-east-2", "--no-cli-pager"] for c in aws.calls))
        self.assertEqual(manifest["terminationTail"]["observedState"], "TERMINATED")
        self.assertEqual(manifest["attemptStartEpoch"], 100.0)

    def test_failed_termination_is_recorded_and_no_terminal_claim_is_made(self):
        aws = FakeAws(states=["RUNNING"], terminate_code=5)
        with tempfile.TemporaryDirectory() as tmp:
            code, manifest = self.invoke(tmp, aws, epoch="100", clock=lambda: 1000)
        self.assertEqual(code, 125)
        self.assertEqual(manifest["termination"]["status"], "failed")
        self.assertEqual(manifest["termination"]["returnCode"], 5)
        self.assertEqual(manifest["termination"]["stderr"], "terminate denied")
        self.assertNotEqual(manifest["terminationTail"]["status"], "terminal")

    def test_terminating_is_nonterminal_and_not_reterminated(self):
        aws = FakeAws(states=["RUNNING", "TERMINATING", "TERMINATING", "TERMINATING", "TERMINATING", "TERMINATED"])
        now = [100.0]
        def clock(): return now[0]
        def sleep(seconds): now[0] += seconds
        with tempfile.TemporaryDirectory() as tmp:
            code, manifest = self.invoke(tmp, aws, epoch="100", clock=clock, sleeper=sleep)
        self.assertEqual(code, 0)
        self.assertIn("TERMINATING", manifest["observedAwsStates"])
        self.assertEqual(manifest["termination"]["status"], "already-terminating-no-new-request")
        self.assertEqual(len([c for c in aws.calls if "terminate-clusters" in c]), 0)
        self.assertEqual(manifest["terminationTail"]["status"], "terminal")
        self.assertEqual(manifest["observedState"], "TERMINATED")
        self.assertNotIn("WAITING_FOR_TERMINATION", manifest["observedAwsStates"])


if __name__ == "__main__":
    unittest.main()
