"""Synthetic integration checks for Phase15 harness, reducer, and plot."""
import asyncio
import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


H = _load("phase15_integration_harness", ROOT / "load-tests" / "phase15" / "harness.py")
P = _load("phase15_integration_reducer", ROOT / "experiments" / "phase15" / "phase15.py")
PLOT = _load("phase15_integration_plot", ROOT / "experiments" / "phase15" / "plot.py")


def config(**overrides):
    value = {
        "schema": "phase15-scripted-v1",
        "designation": "SYNTHETIC TEST DATA",
        "requests": 8,
        "concurrency": 2,
        "operationDelayMs": 5,
        "outcomes": ["success"],
        "operationTimeoutMs": 100,
        "runTimeoutMs": 2000,
        "maxFailures": 8,
        "maxOutputBytes": 200000,
        "warmupCount": 1,
    }
    value.update(overrides)
    H._check_config(value)
    return value


class HarnessReducerIntegration(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(self.temp.cleanup)
        self.previous_out = H.OUT
        H.OUT = Path(self.temp.name) / "harness-output"
        self.addCleanup(setattr, H, "OUT", self.previous_out)

    def execute_and_reduce(self, cfg):
        raw, path = H.run_sync(cfg)
        encoded = path.read_bytes()
        digest = hashlib.sha256(encoded).hexdigest()
        result = P.reduce_raw(path, expected_sha256=digest)
        return raw, path, encoded, digest, result

    def assert_plot_reproducible(self, raw_path, digest):
        first = Path(self.temp.name) / "derived-a"
        second = Path(self.temp.name) / "derived-b"
        receipt_a = PLOT.render(raw_path, first, expected_sha256=digest)
        receipt_b = PLOT.render(raw_path, second, expected_sha256=digest)
        self.assertEqual((first / "table.json").read_bytes(), (second / "table.json").read_bytes())
        self.assertEqual((first / "latency.svg").read_bytes(), (second / "latency.svg").read_bytes())
        self.assertEqual(receipt_a, receipt_b)
        self.assertEqual(receipt_a["rawSha256"], digest)
        self.assertEqual(receipt_a["tableSha256"], hashlib.sha256((first / "table.json").read_bytes()).hexdigest())
        self.assertEqual(receipt_a["plotSha256"], hashlib.sha256((first / "latency.svg").read_bytes()).hexdigest())
        self.assertIn(b"SYNTHETIC TEST DATA", (first / "latency.svg").read_bytes())

    def test_successful_attempt_is_immutable_bound_and_reproducible(self):
        raw, path, encoded, digest, reduced = self.execute_and_reduce(config())
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), digest)
        self.assertEqual(path.read_bytes(), encoded)
        self.assertEqual(reduced["rawSha256"], digest)
        self.assertEqual(reduced["successCount"], 7)
        self.assertEqual(reduced["warmupExcludedCount"], 1)
        self.assertEqual(reduced["errorRate"], 0)
        self.assertEqual(reduced["attemptCount"], 7)
        measured_ms = [row["durationMs"] for row in raw["samples"] if row["status"] == "success" and not row["warmup"]]
        self.assertEqual(reduced["p50SuccessfulMs"], P.quantile(measured_ms, 0.5))
        self.assertEqual(reduced["p95SuccessfulMs"], P.quantile(measured_ms, 0.95))
        self.assertEqual(reduced["p99SuccessfulMs"], P.quantile(measured_ms, 0.99))
        self.assertLessEqual(reduced["p50SuccessfulMs"], reduced["p95SuccessfulMs"])
        self.assertLessEqual(reduced["p95SuccessfulMs"], reduced["p99SuccessfulMs"])
        self.assertLessEqual(raw["peakConcurrency"], 2)
        self.assertGreater(raw["endMonotonicNs"], raw["measureStartMonotonicNs"])
        self.assert_plot_reproducible(path, digest)
        with self.assertRaises(P.ContractError):
            PLOT.render(path, Path(self.temp.name) / "derived-a", expected_sha256=digest)
        self.assertEqual(path.read_bytes(), encoded)

    def test_run_timeout_partial_attempt_reduces_all_rows(self):
        raw, path, encoded, digest, reduced = self.execute_and_reduce(
            config(concurrency=1, operationDelayMs=25, operationTimeoutMs=1000, runTimeoutMs=65, warmupCount=0)
        )
        rows = raw["samples"]
        statuses = [row["status"] for row in rows]
        self.assertEqual(len(rows), 8)
        self.assertEqual(raw["stopReason"], "runTimeout")
        self.assertTrue(raw["partial"])
        self.assertIn("success", statuses)
        self.assertIn("cancelled", statuses)
        self.assertIn("not-started", statuses)
        self.assertTrue(raw["uncertainOutcome"])
        self.assertEqual(reduced["rawSha256"], digest)
        self.assertEqual(reduced["requestedCount"], 8)
        self.assertEqual(reduced["logicalAttemptedCount"], sum(row["attempts"] > 0 and not row["warmup"] for row in rows))
        self.assertEqual(reduced["errorRate"], (reduced["cancelledCount"] + reduced["timeoutCount"] + reduced["errorCount"]) / reduced["logicalAttemptedCount"])
        self.assertEqual(path.read_bytes(), encoded)
        self.assert_plot_reproducible(path, digest)

    def test_max_failure_during_incomplete_warmup_retains_zero_measured_population(self):
        raw, path, encoded, digest, reduced = self.execute_and_reduce(
            config(concurrency=1, outcomes=["error"], maxFailures=0, warmupCount=2)
        )
        self.assertEqual(raw["stopReason"], "maxFailures")
        self.assertTrue(raw["partial"])
        self.assertEqual(sum(row["attempts"] for row in raw["samples"]), 1)
        self.assertEqual(sum(row["status"] == "error" for row in raw["samples"]), 1)
        self.assertEqual(sum(row["status"] == "not-started" for row in raw["samples"]), 7)
        self.assertEqual(reduced["rawSha256"], digest)
        self.assertEqual(reduced["attemptCount"], 0)
        self.assertEqual(reduced["logicalAttemptedCount"], 0)
        self.assertIsNone(reduced["errorRate"])
        self.assertIsNone(reduced["p50SuccessfulMs"])
        self.assertEqual(path.read_bytes(), encoded)
        self.assert_plot_reproducible(path, digest)

    def test_external_cancellation_preserves_attempt_and_reduces_receipt(self):
        async def run_cancelled():
            task = asyncio.create_task(H.run(config(concurrency=2, operationDelayMs=80, warmupCount=0)))
            await asyncio.sleep(0.01)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        asyncio.run(run_cancelled())
        receipts = list(H.OUT.glob("run-*.json"))
        self.assertEqual(len(receipts), 1)
        path = receipts[0]
        encoded = path.read_bytes()
        raw = json.loads(encoded)
        digest = hashlib.sha256(encoded).hexdigest()
        reduced = P.reduce_raw(path, expected_sha256=digest)
        self.assertEqual(raw["stopReason"], "cancelled")
        self.assertTrue(raw["partial"])
        self.assertTrue(raw["uncertainOutcome"])
        self.assertEqual(len(raw["samples"]), 8)
        self.assertEqual(reduced["requestedCount"], 8)
        self.assertEqual(reduced["notStartedCount"] + reduced["logicalAttemptedCount"], 8)
        self.assertEqual(reduced["rawSha256"], digest)
        self.assert_plot_reproducible(path, digest)
        self.assertEqual(path.read_bytes(), encoded)

    def test_bounded_concurrency_grid_has_real_overlap_only_in_local_fixture(self):
        for level in (1, 2, 4, 8):
            with self.subTest(concurrency=level):
                raw, path, encoded, digest, reduced = self.execute_and_reduce(
                    config(requests=16, concurrency=level, warmupCount=0)
                )
                self.assertEqual(len(raw["samples"]), 16)
                self.assertEqual(reduced["requestedCount"], 16)
                self.assertEqual(reduced["logicalAttemptedCount"], 16)
                self.assertLessEqual(raw["peakConcurrency"], level)
                if level > 1:
                    intervals = [(r["startMonotonicNs"], r["endMonotonicNs"]) for r in raw["samples"] if r["attempts"]]
                    self.assertTrue(any(a_start < b_end and b_start < a_end
                                        for i, (a_start, a_end) in enumerate(intervals)
                                        for b_start, b_end in intervals[i + 1:]))
                self.assertEqual(reduced["rawSha256"], digest)
                self.assertEqual(path.read_bytes(), encoded)


if __name__ == "__main__":
    unittest.main()
