"""Offline tests for account-bound watchdog termination and terminal observation."""
from __future__ import annotations
import importlib.util
import json
import sys
sys.dont_write_bytecode = True
from pathlib import Path
import unittest
from types import SimpleNamespace

SOURCE_DIR = Path(r"C:\Users\shaza\AppData\Local\Temp\scholarchain-emr-launch-plan-20261113\source\scripts\phase6\emr\ohio-candidate-20261112")
SOURCE = SOURCE_DIR / "bound_watchdog.py"
EXPECTED_SHA = "c767c4d15d9eac7d271ced36a4dff562ce4a2555c835f0daa922370ddb0f6836"
spec = importlib.util.spec_from_file_location("bound_watchdog_final", SOURCE)
watchdog = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(watchdog)


def result(state, code=0):
    return SimpleNamespace(returncode=code,
        stdout=json.dumps({"Cluster": {"Status": {"State": state}}}), stderr="")


class FakeClock:
    def __init__(self):
        self.now = 0.0
    def __call__(self):
        return self.now
    def sleep(self, seconds):
        self.now += seconds


class BoundWatchdogFocusedTests(unittest.TestCase):
    def test_source_hash_is_the_final_bound_watchdog(self):
        import hashlib
        self.assertEqual(hashlib.sha256(SOURCE.read_bytes()).hexdigest(), EXPECTED_SHA)

    def test_terminal_state_is_observed_without_an_extra_mutation(self):
        clock = FakeClock()
        observed_commands = []
        states = iter(["TERMINATING", "TERMINATED"])
        def runner(argv, **kwargs):
            observed_commands.append(argv)
            return result(next(states))
        report = watchdog.wait_for_terminal("j-SYNTHETIC123", runner, clock=clock,
                                           sleeper=clock.sleep, timeout_seconds=60)
        self.assertEqual(report["status"], "terminal")
        self.assertEqual(report["observedState"], "TERMINATED")
        self.assertEqual(report["pollCount"], 2)
        self.assertTrue(all(command[command.index("emr"):command.index("emr") + 2] == ["emr", "describe-cluster"] for command in observed_commands))
        self.assertFalse(any("terminate-clusters" in command for command in observed_commands))

    def test_terminal_with_errors_is_not_reported_as_successful_terminal(self):
        clock = FakeClock()
        report = watchdog.wait_for_terminal("j-SYNTHETIC123", lambda *_a, **_k: result("TERMINATED_WITH_ERRORS"),
                                           clock=clock, sleeper=clock.sleep, timeout_seconds=60)
        self.assertEqual(report["status"], "terminal-with-errors")
        self.assertEqual(report["observedState"], "TERMINATED_WITH_ERRORS")

    def test_missing_terminal_observation_times_out_as_unconfirmed(self):
        clock = FakeClock()
        report = watchdog.wait_for_terminal("j-SYNTHETIC123", lambda *_a, **_k: result("TERMINATING"),
                                           clock=clock, sleeper=clock.sleep, timeout_seconds=20)
        self.assertEqual(report["status"], "pending")
        self.assertTrue(report["tailExpired"])
        self.assertEqual(report["observedState"], "TERMINATING")

    def test_wrong_cluster_termination_and_duplicate_mutation_are_refused(self):
        seen = []
        def delegate(argv, **kwargs):
            seen.append(argv)
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        scoped = watchdog.ScopedRunner("j-SYNTHETIC123", delegate)
        with self.assertRaisesRegex(watchdog.ACCOUNT_BOUND.GateError, "cluster mismatch"):
            scoped(["aws", "emr", "terminate-clusters", "--cluster-ids", "j-OTHER"], check=False)
        scoped.observed_states.append("RUNNING")
        scoped(["aws", "emr", "terminate-clusters", "--cluster-ids", "j-SYNTHETIC123"], check=False)
        self.assertTrue(scoped.termination_requested)
        with self.assertRaisesRegex(watchdog.ACCOUNT_BOUND.GateError, "duplicate automatic termination"):
            scoped(["aws", "emr", "terminate-clusters", "--cluster-ids", "j-SYNTHETIC123"], check=False)
        self.assertEqual(len(seen), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)

