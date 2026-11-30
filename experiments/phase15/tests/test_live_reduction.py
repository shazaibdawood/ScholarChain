from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from experiments.phase15 import phase15
from experiments.phase15.plot import render


class LiveReductionTests(unittest.TestCase):
    def _raw(self, designation="OFFLINE_MOCKED_LIVE_PATH"):
        return {
            "schema": "scholarchain.phase15-live-raw.v1",
            "designation": "OFFLINE_MOCKED_LIVE_PATH" if designation == "OFFLINE_MOCKED_LIVE_PATH" else "LIVE DATA",
            "executionDesignation": "OFFLINE_MOCKED_LIVE_PATH" if designation == "OFFLINE_MOCKED_LIVE_PATH" else "LIVE_OPERATION",
            "runId": "run-test", "attemptId": "attempt-test", "experimentId": "phase15-D",
            "requestSha256": "a" * 64, "source": {"commit": "b" * 40, "tree": "c" * 40, "clean": True},
            "dataset": {"manifestSha256": "d" * 64}, "startedAtUtc": "2026-11-24T00:00:00Z",
            "endedAtUtc": "2026-11-24T00:00:05Z", "monotonicDurationSeconds": 5.0, "status": "PASS_MEASUREMENTS",
            "httpSamples": [
                {"logicalId": "graph-only:1:1:warmup:0", "mode": "graph-only", "atUtc": "2026-11-24T00:00:01Z",
                 "outcome": "success", "logicalSuccess": True, "warmup": True, "latencySeconds": 0.02,
                 "physicalAttempts": 1, "completedWithinWindow": False},
                {"logicalId": "graph-only:1:1:measure:0", "mode": "graph-only", "atUtc": "2026-11-24T00:00:02Z",
                 "outcome": "success", "logicalSuccess": True, "warmup": False, "latencySeconds": 0.04,
                 "physicalAttempts": 1, "completedWithinWindow": True},
                {"logicalId": "graph-only:1:1:measure:1", "mode": "graph-only", "atUtc": "2026-11-24T00:00:03Z",
                 "outcome": "success", "logicalSuccess": True, "warmup": False, "latencySeconds": 0.1,
                 "physicalAttempts": 1, "completedWithinWindow": False},
                {"logicalId": "graph-only:1:1:measure:2", "mode": "graph-only", "atUtc": "2026-11-24T00:00:04Z",
                 "outcome": "definitive_http_error", "logicalSuccess": False, "warmup": False, "latencySeconds": 0.01,
                 "physicalAttempts": 1, "completedWithinWindow": True},
            ],
            "result": {"cells": [{"mode": "graph-only", "concurrency": 1, "repetition": 1,
                "measurementTiming": {"admissionWindowSeconds": 2.0}}]},
        }

    def test_live_http_reduction_preserves_window_censoring_and_designation_in_plot(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); raw_path = root / "live.json"
            raw_bytes = json.dumps(self._raw(), sort_keys=True, separators=(",", ":")).encode()
            raw_path.write_bytes(raw_bytes)
            digest = hashlib.sha256(raw_bytes).hexdigest()
            reduced = phase15.reduce_raw(raw_path, expected_sha256=digest)
            self.assertEqual(reduced["label"], "OFFLINE_MOCKED_LIVE_PATH")
            self.assertEqual(reduced["successCount"], 1)
            self.assertEqual(reduced["failureCount"], 1)
            self.assertEqual(reduced["warmupExcludedCount"], 1)
            self.assertEqual(reduced["lateSuccessCensoredCount"], 1)
            self.assertEqual(reduced["physicalAttemptCount"], 3)
            self.assertEqual(reduced["p50SuccessfulMs"], 40.0)
            self.assertEqual(reduced["throughputSuccessPerSecond"], 0.5)
            out = root / "plot"
            render(raw_path, out, expected_sha256=digest)
            table = json.loads((out / "table.json").read_text(encoding="utf-8"))
            svg = (out / "latency.svg").read_text(encoding="utf-8")
            self.assertEqual(table["reduction"]["label"], "OFFLINE_MOCKED_LIVE_PATH")
            self.assertIn("OFFLINE_MOCKED_LIVE_PATH", svg)
            self.assertIn("Async logical-query completion latency (ms)", svg)
            self.assertNotIn("SYNTHETIC TEST DATA", svg)

    def test_declared_live_label_is_not_an_independent_verification_claim_and_bad_hash_refuses(self):
        with tempfile.TemporaryDirectory() as temp:
            raw_path = Path(temp) / "live.json"
            raw_path.write_text(json.dumps(self._raw("LIVE_OPERATION")), encoding="utf-8")
            reduced = phase15.reduce_raw(raw_path)
            self.assertEqual(reduced["label"], "DECLARED_LIVE_NOT_INDEPENDENTLY_VERIFIED")
            with self.assertRaises(phase15.ContractError):
                phase15.reduce_raw(raw_path, expected_sha256="0" * 64)


if __name__ == "__main__":
    unittest.main()
