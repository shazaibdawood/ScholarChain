"""Adversarial tests for bounded synthetic Phase 15 harness behavior.

All writes are confined to temporary directories. These tests do not execute
experiments or contact external systems.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "phase15_harness_under_test", ROOT / "load-tests/phase15/harness.py"
)
H = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(H)

BASE = {
    "schema": "phase15-scripted-v1", "designation": "SYNTHETIC TEST DATA",
    "requests": 12, "concurrency": 2, "operationDelayMs": 30,
    "outcomes": ["success"], "operationTimeoutMs": 1000,
    "runTimeoutMs": 3000, "maxFailures": 12, "maxOutputBytes": 200000,
    "warmupCount": 0,
}


class HarnessCancellationAndRetention(unittest.TestCase):
    def run_in_temp(self, config, directory):
        # The implementation intentionally confines output below H.OUT.
        original_out = H.OUT
        output = Path(directory) / "fixed-output"
        H.OUT = output
        try:
            return H.run_sync(config, output)
        finally:
            H.OUT = original_out

    def test_run_timeout_retains_completed_rows_and_accounts_for_unstarted(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = {**BASE, "requests": 20, "concurrency": 1,
                   "operationDelayMs": 20, "runTimeoutMs": 75}
            try:
                result, raw_path = self.run_in_temp(cfg, directory)
            except (asyncio.TimeoutError, TimeoutError):
                self.fail("run timeout discarded the entire attempt instead of returning partial evidence")
            saved = json.loads(Path(raw_path).read_text(encoding="utf-8"))
            self.assertGreater(sum(r["status"] == "success" for r in saved["samples"]), 0)
            self.assertGreater(sum(r["status"] in {"cancelled", "not-started"}
                                   for r in saved["samples"]), 0)
            self.assertLess(sum(r["attempts"] > 0 for r in saved["samples"]), cfg["requests"])
            self.assertTrue(saved["partial"])
            self.assertTrue(saved["uncertainOutcome"])
            self.assertEqual(saved, result)
            self.assertEqual(len(saved["samples"]), cfg["requests"])
            self.assertEqual(sum(r["status"] == "not-started" for r in saved["samples"]),
                             cfg["requests"] - sum(r["attempts"] > 0 for r in saved["samples"]))
            self.assertEqual(saved["stopReason"], "runTimeout")

    def test_external_cancellation_preserves_failed_attempt_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            # Use a short-lived child because asyncio.run waits for cancelled
            # tasks at shutdown; the harness bug must not hang this test suite.
            script = f'''import asyncio, importlib.util, pathlib
spec=importlib.util.spec_from_file_location("h", {str(ROOT / "load-tests/phase15/harness.py")!r})
h=importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)
h.OUT=pathlib.Path({str(Path(directory) / "fixed-output")!r})
async def cancel():
    task=asyncio.create_task(h.run({BASE!r}, h.OUT))
    await asyncio.sleep(.005)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
asyncio.run(cancel())
'''
            timed_out = False
            try:
                subprocess.run([sys.executable, "-B", "-c", script],
                               capture_output=True, timeout=1, check=False)
            except subprocess.TimeoutExpired:
                timed_out = True
            files = list((Path(directory) / "fixed-output").glob("run-*-attempt-*.json"))
            self.assertEqual(len(files), 1, "cancelled attempt evidence was not retained")
            raw = json.loads(files[0].read_text(encoding="utf-8"))
            self.assertFalse(timed_out, "external cancellation left harness task hanging")
            self.assertTrue(raw["partial"])
            self.assertTrue(raw["uncertainOutcome"])
            self.assertEqual(raw["stopReason"], "cancelled")
            self.assertEqual(len(raw["samples"]), BASE["requests"])

    def test_max_failures_stops_admission_and_persisted_bytes_match_return(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = {**BASE, "requests": 12, "concurrency": 1,
                   "operationDelayMs": 1, "outcomes": ["error"],
                   "maxFailures": 1}
            result, raw_path = self.run_in_temp(cfg, directory)
            saved_bytes = Path(raw_path).read_bytes()
            saved = json.loads(saved_bytes)
            self.assertLess(sum(r["attempts"] > 0 for r in saved["samples"]), cfg["requests"])
            self.assertEqual(sum(r["attempts"] for r in saved["samples"]), 1)
            self.assertEqual(sum(r["status"] == "not-started" for r in saved["samples"]),
                             cfg["requests"] - 1)
            self.assertEqual(saved.get("stopReason"), "maxFailures")
            self.assertEqual(len(saved["samples"]), cfg["requests"])
            self.assertEqual(saved, result)
            self.assertEqual(saved_bytes, (json.dumps(result, sort_keys=True,
                separators=(",", ":")) + "\n").encode())

    def test_output_limit_retains_bounded_failure_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = {**BASE, "requests": 200, "concurrency": 4,
                   "operationDelayMs": 0, "outcomes": ["error"],
                   "maxFailures": 0, "maxOutputBytes": 1024}
            with self.assertRaises(H.HarnessError):
                self.run_in_temp(cfg, directory)
            output = Path(directory) / "fixed-output"
            self.assertFalse(output.exists(), "preflight must refuse before mkdir or operation")


class HarnessPathAndProvenance(unittest.TestCase):
    def run_in_temp(self, config, directory):
        original_out = H.OUT
        output = Path(directory) / "fixed-output"
        H.OUT = output
        try:
            return H.run_sync(config, output)
        finally:
            H.OUT = original_out

    def test_symlinked_output_ancestor_is_rejected_before_resolution(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            real = root / "real"
            real.mkdir()
            alias = root / "alias"
            try:
                alias.symlink_to(real, target_is_directory=True)
            except (OSError, NotImplementedError) as exc:
                self.skipTest(f"OS symlink creation unavailable: {type(exc).__name__}")
            H.OUT = alias / "fixed-output"
            with self.assertRaises(H.HarnessError):
                H.run_sync(BASE, H.OUT)
            self.assertEqual(list(real.iterdir()), [])

    def test_distinct_runs_have_distinct_attempts_and_actual_peak_is_bounded(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = {**BASE, "requests": 10, "concurrency": 3, "operationDelayMs": 5}
            first, path1 = self.run_in_temp(cfg, directory)
            second, path2 = self.run_in_temp(cfg, directory)
            self.assertNotEqual(first["runId"], second["runId"])
            self.assertNotEqual(first["attemptId"], second["attemptId"])
            self.assertNotEqual(path1, path2)
            self.assertLessEqual(first["peakConcurrency"], cfg["concurrency"])
            self.assertGreater(first["peakConcurrency"], 1)
            self.assertEqual(len(first["sourceSha256"]), 64)
            self.assertTrue(first["configSha256"])


if __name__ == "__main__":
    unittest.main()
