"""Focused offline contract tests. All inputs and outcomes are synthetic fixtures."""
import asyncio
import hashlib
import importlib.util
import json
import os
import stat
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("phase15_harness", Path(__file__).with_name("harness.py"))
H = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(H)
BASE = {"schema":"phase15-scripted-v1","designation":"SYNTHETIC TEST DATA","requests":8,"concurrency":2,"operationDelayMs":25,"outcomes":["success","error"],"operationTimeoutMs":200,"runTimeoutMs":3000,"maxFailures":8,"maxOutputBytes":200000,"warmupCount":1}

class HarnessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(self.tmp.cleanup)
        self.old_out = H.OUT
        H.OUT = Path(self.tmp.name) / "test-output"
        self.addCleanup(setattr, H, "OUT", self.old_out)

    def test_cap_overlap_provenance_and_saved_bytes(self):
        raw, path = H.run_sync(BASE)
        saved = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(raw, saved)
        self.assertEqual(raw["peakConcurrency"], 2)
        self.assertEqual(len(raw["samples"]), 8)
        self.assertTrue(any(s["startMonotonicNs"] < max(x["endMonotonicNs"] for x in raw["samples"] if x is not s) for s in raw["samples"]))
        self.assertEqual(raw["schema"], "phase15-harness-raw-v2")
        self.assertEqual(raw["sourceKind"], "UNCOMMITTED_TOOLING")
        self.assertEqual(raw["sourceSha256"], hashlib.sha256(Path(H.__file__).read_bytes()).hexdigest())
        self.assertEqual(raw["configSha256"], hashlib.sha256(H._canonical(BASE)).hexdigest())
        self.assertEqual(raw["inputSha256"], hashlib.sha256(H._canonical(BASE["outcomes"])).hexdigest())
        self.assertEqual(raw["retries"], 0)
        self.assertEqual(raw["clock"]["synchronized"], False)
        self.assertTrue(all(s["status"] in {"success","error"} for s in raw["samples"]))
        with self.assertRaises(FileExistsError):
            os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)

    def test_normal_warmup_and_measurement_complete(self):
        cfg = {**BASE,"requests":4,"concurrency":2,"warmupCount":1,"outcomes":["success"]}
        raw, _ = H.run_sync(cfg)
        self.assertEqual(len(raw["samples"]), 4)
        self.assertEqual(sum(row["warmup"] for row in raw["samples"]), 1)
        self.assertTrue(all(row["status"] == "success" for row in raw["samples"]))
        self.assertFalse(raw["partial"])

    def test_positive_failure_budget_stops_at_cap(self):
        cfg = {**BASE,"requests":20,"concurrency":1,"operationDelayMs":1,"outcomes":["error"],"maxFailures":1,"warmupCount":0}
        raw, _ = H.run_sync(cfg)
        self.assertEqual(raw["stopReason"], "maxFailures")
        self.assertEqual(sum(row["attempts"] for row in raw["samples"]), 1)
        self.assertEqual(len(raw["samples"]), cfg["requests"])

    def test_global_timeout_applies_when_no_failure_precedes_deadline(self):
        cfg = {**BASE,"requests":4,"concurrency":2,"operationDelayMs":250,"operationTimeoutMs":1000,"runTimeoutMs":80,"outcomes":["error"],"maxFailures":1,"warmupCount":0}
        started = H.time.monotonic()
        raw, _ = H.run_sync(cfg)
        elapsed = H.time.monotonic() - started
        self.assertLess(elapsed, .5)
        self.assertEqual(raw["stopReason"], "runTimeout")
        self.assertTrue(any(row["status"] == "cancelled" and row["attempts"] == 1 and row["uncertainOutcome"] for row in raw["samples"]))

    def test_global_deadline_wins_during_failure_drain_and_preserves_failures(self):
        async def exercise():
            cfg = {**BASE,"requests":8,"concurrency":2,"operationDelayMs":250,"operationTimeoutMs":1000,"runTimeoutMs":80,"outcomes":["error"],"maxFailures":1,"warmupCount":0}
            original_sleep = asyncio.sleep
            delay_calls = 0

            async def staged_sleep(delay, *args, **kwargs):
                nonlocal delay_calls
                if delay == .25:
                    delay_calls += 1
                    delay = .01 if delay_calls == 1 else .25
                return await original_sleep(delay, *args, **kwargs)

            started = H.time.monotonic()
            with mock.patch.object(asyncio, "sleep", staged_sleep):
                raw, path = await H.run(cfg)
            elapsed = H.time.monotonic() - started
            self.assertLess(elapsed, .5)
            self.assertEqual(raw["stopReason"], "runTimeout")
            self.assertTrue(raw["partial"])
            self.assertEqual(len(raw["samples"]), cfg["requests"])
            self.assertTrue(any(row["status"] == "error" for row in raw["samples"]))
            self.assertTrue(any(row["status"] == "cancelled" and row["attempts"] == 1 and row["uncertainOutcome"] for row in raw["samples"]))
            self.assertEqual(json.loads(path.read_text()), raw)
            self.assertEqual(path.read_bytes(), H._canonical(raw) + b"\n")
        asyncio.run(exercise())

    def test_per_operation_timeout_receipt(self):
        cfg = {**BASE,"operationDelayMs":50,"operationTimeoutMs":1,"outcomes":["success"]}
        raw, path = H.run_sync(cfg)
        self.assertTrue(all(row["status"] == "timeout" for row in raw["samples"]))
        self.assertTrue(raw["uncertainOutcome"])
        self.assertEqual(json.loads(path.read_text())["samples"], raw["samples"])

    def test_failure_threshold_stops_admission_and_marks_unstarted(self):
        cfg = {**BASE,"requests":30,"concurrency":2,"operationDelayMs":1,"outcomes":["error"],"maxFailures":0}
        raw, path = H.run_sync(cfg)
        self.assertEqual(raw["stopReason"], "maxFailures")
        self.assertTrue(raw["partial"])
        self.assertEqual(len(raw["samples"]), 30)
        self.assertTrue(any(s["status"] == "not-started" for s in raw["samples"]))
        self.assertLessEqual(sum(s["attempts"] > 0 for s in raw["samples"]), 2)
        self.assertEqual(json.loads(path.read_text()), raw)

    def test_run_timeout_retains_finished_and_cancelled_rows(self):
        cfg = {**BASE,"requests":12,"concurrency":2,"operationDelayMs":35,"operationTimeoutMs":500,"runTimeoutMs":55,"outcomes":["success"]}
        raw, path = H.run_sync(cfg)
        statuses = [s["status"] for s in raw["samples"]]
        self.assertEqual(raw["stopReason"], "runTimeout")
        self.assertIn("success", statuses)
        self.assertIn("cancelled", statuses)
        self.assertEqual(len(statuses), cfg["requests"])
        self.assertEqual(json.loads(path.read_text()), raw)

    def test_external_cancellation_saves_then_reraises(self):
        async def exercise():
            task = asyncio.create_task(H.run({**BASE,"requests":20,"operationDelayMs":80}))
            await asyncio.sleep(.03)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        asyncio.run(exercise())
        files = list(H.OUT.glob("run-*.json"))
        self.assertEqual(len(files), 1)
        raw = json.loads(files[0].read_text())
        self.assertEqual(raw["stopReason"], "cancelled")
        self.assertTrue(raw["partial"])
        self.assertEqual(len(raw["samples"]), 20)

    def test_config_is_snapshotted_before_first_await(self):
        async def exercise():
            cfg = {**BASE,"requests":4,"concurrency":1,"operationDelayMs":50,"outcomes":["success"]}
            task = asyncio.create_task(H.run(cfg))
            await asyncio.sleep(.01)
            cfg["outcomes"][:] = ["error"]
            cfg["operationDelayMs"] = 0
            raw, _ = await task
            self.assertEqual(raw["config"]["outcomes"], ["success"])
            self.assertEqual(raw["config"]["operationDelayMs"], 50)
            self.assertEqual(raw["configSha256"], hashlib.sha256(H._canonical({**BASE,"requests":4,"concurrency":1,"operationDelayMs":50,"outcomes":["success"]})).hexdigest())
            self.assertTrue(all(row["status"] == "success" for row in raw["samples"]))
        asyncio.run(exercise())

    def test_warmup_failure_stops_waiters_and_drains_active(self):
        async def exercise():
            cfg = {**BASE,"requests":8,"concurrency":1,"operationDelayMs":100,"operationTimeoutMs":500,"runTimeoutMs":10000,"maxFailures":0,"warmupCount":2,"outcomes":["error"]}
            started = H.time.monotonic()
            raw, _ = await H.run(cfg)
            elapsed = H.time.monotonic() - started
            self.assertEqual(raw["stopReason"], "maxFailures")
            self.assertLess(elapsed, 2)
            self.assertLessEqual(sum(row["attempts"] for row in raw["samples"]), 1)
            self.assertEqual(len(raw["samples"]), cfg["requests"])
            self.assertGreaterEqual(sum(row["status"] == "not-started" for row in raw["samples"]), 1)
            for row in raw["samples"]:
                if row["status"] == "not-started":
                    self.assertEqual(row["attempts"], 0)
                    self.assertEqual(row["durationMs"], 0)
                    self.assertEqual(row["startMonotonicNs"], row["endMonotonicNs"])
                    self.assertFalse(row["uncertainOutcome"])
                elif row["status"] == "cancelled":
                    self.assertEqual(row["attempts"], 1)
        asyncio.run(exercise())

    def test_preflight_schema_budget_and_output_boundary(self):
        for bad in ({**BASE,"requests":201},{**BASE,"outcomes":["x"]},{**BASE,"maxOutputBytes":1024}):
            with self.assertRaises(H.HarnessError): H.run_sync(bad)
        outside = Path(self.tmp.name) / "elsewhere"
        with self.assertRaises(H.HarnessError): H.run_sync(BASE, outside)
        self.assertFalse(outside.exists())

    def test_rejects_original_symlink_ancestor_before_resolve(self):
        link = H.OUT.parent / "link"
        target = H.OUT.parent / "real"
        target.mkdir(parents=True)
        try:
            link.symlink_to(target, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest("directory symlink creation unavailable on this host")
        original = H.OUT
        H.OUT = link / "test-output"
        try:
            with self.assertRaises(H.HarnessError): H.run_sync(BASE)
        finally:
            H.OUT = original
        self.assertFalse((target / "test-output").exists())

    def test_rejects_mocked_windows_reparse_ancestor_above_allowed_root(self):
        ancestor = H.OUT.parent.parent
        original = Path.lstat
        def lstat(path):
            if Path(path) == ancestor:
                return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400)
            return original(path)
        with mock.patch.object(Path, "lstat", lstat):
            with self.assertRaises(H.HarnessError):
                H._safe_output(H.OUT)

    def test_bounds_types_and_lengths(self):
        with self.assertRaises(H.HarnessError): H._check_config({**BASE,"requests":True})
        with self.assertRaises(H.HarnessError): H._check_config({**BASE,"outcomes":["success"] * 201})
        with self.assertRaises(H.HarnessError): H._check_config({**BASE,"warmupCount":8})

if __name__ == "__main__":
    unittest.main()
