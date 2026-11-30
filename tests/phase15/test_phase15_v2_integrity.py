"""Cross-module v2 raw/reducer contracts using synthetic temporary fixtures."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "phase15_reducer_integrity", ROOT / "experiments/phase15/phase15.py")
P = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(P)
PLOT_SPEC = importlib.util.spec_from_file_location(
    "phase15_plot_integrity", ROOT / "experiments/phase15/plot.py")
PLOT = importlib.util.module_from_spec(PLOT_SPEC)
PLOT_SPEC.loader.exec_module(PLOT)
BASELINE = "6addf125cceada8a12565105b7ef22ce6ebb698e"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False).encode()


def fixture():
    config = {"schema": "phase15-scripted-v1", "designation": "SYNTHETIC TEST DATA",
              "requests": 3, "concurrency": 1, "operationDelayMs": 1,
              "outcomes": ["success"], "operationTimeoutMs": 20,
              "runTimeoutMs": 100, "maxFailures": 3,
              "maxOutputBytes": 8192, "warmupCount": 1}
    start = 1_000_000_000
    samples = []
    for i, (status, attempts) in enumerate((("success", 1), ("success", 1), ("error", 1))):
        a = start + i * 1_000_000
        samples.append({"sampleId": str(i), "logicalId": str(i),
                        "atUtc": f"2026-01-01T00:00:0{i}Z",
                        "startMonotonicNs": a, "endMonotonicNs": a + 1_000_000,
                        "durationMs": 1.0, "status": status, "attempts": attempts,
                        "warmup": i == 0, "uncertainOutcome": False})
    return {"schema": "phase15-harness-raw-v2", "designation": "SYNTHETIC TEST DATA",
            "runId": "00000000-0000-4000-8000-000000000001",
            "attemptId": "00000000-0000-4000-8000-000000000002",
            "sourceSha256": "a" * 64, "sourceBaselineCommit": BASELINE,
            "sourceKind": "UNCOMMITTED_TOOLING",
            "configSha256": hashlib.sha256(canonical(config)).hexdigest(),
            "inputSha256": hashlib.sha256(canonical(config["outcomes"])).hexdigest(),
            "config": config, "startedUtc": "2026-01-01T00:00:00Z",
            "endedUtc": "2026-01-01T00:00:04Z", "startMonotonicNs": start,
            "measureStartMonotonicNs": start + 1_000_000,
            "endMonotonicNs": start + 4_000_000,
            "clock": {"scope": "LOCAL_SINGLE_HOST", "synchronized": False,
                      "uncertaintyNs": 1}, "samples": samples,
            "peakConcurrency": 1, "partial": False, "uncertainOutcome": False,
            "retries": 0, "stopReason": "completed"}


class V2IntegrityContracts(unittest.TestCase):
    def reduce_obj(self, obj, expected=None):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "raw.json"
            path.write_bytes(json.dumps(obj, allow_nan=False).encode())
            return P.reduce_raw(path, expected)

    def test_v2_baseline_binding_and_uuid_shape(self):
        raw = fixture()
        self.assertEqual(self.reduce_obj(raw)["sourceBaselineCommit"], BASELINE)
        wrong = fixture(); wrong["sourceBaselineCommit"] = "f" * 40
        with self.assertRaises(P.ContractError): self.reduce_obj(wrong)

    def test_run_id_must_be_uuid(self):
        malformed = fixture(); malformed["runId"] = "run-1"
        with self.assertRaises(P.ContractError): self.reduce_obj(malformed)

    def test_warmup_ids_match_configured_prefix(self):
        wrong_warmup = fixture()
        wrong_warmup["samples"][0]["warmup"] = False
        wrong_warmup["samples"][1]["warmup"] = True
        with self.assertRaises(P.ContractError): self.reduce_obj(wrong_warmup)

    def test_measured_samples_are_inside_declared_interval(self):
        outside = fixture()
        outside["measureStartMonotonicNs"] = outside["samples"][2]["endMonotonicNs"]
        with self.assertRaises(P.ContractError): self.reduce_obj(outside)

    def test_hash_binding_warmup_exclusion_and_output_reproducibility(self):
        raw = fixture()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); path = root / "raw.json"
            data = json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()
            path.write_bytes(data)
            digest = hashlib.sha256(data).hexdigest()
            summary = P.reduce_raw(path, digest)
            self.assertEqual(summary["warmupExcludedCount"], 1)
            self.assertEqual(summary["measuredDenominator"], 2)
            with self.assertRaises(P.ContractError): P.reduce_raw(path, "0" * 64)
            out1, out2 = root / "one", root / "two"
            out1.mkdir(); out2.mkdir()
            PLOT.render(path, out1)
            PLOT.render(path, out2)
            self.assertEqual((out1 / "table.json").read_bytes(), (out2 / "table.json").read_bytes())
            self.assertEqual((out1 / "latency.svg").read_bytes(), (out2 / "latency.svg").read_bytes())
            raw["samples"][1]["durationMs"] = 2.0
            path.write_text(json.dumps(raw), encoding="utf-8")
            with self.assertRaises(P.ContractError): P.reduce_raw(path, digest)

    def test_capacity_requires_provisioned_and_running_movement(self):
        rows = [
            {"atUtc": "2026-01-01T00:00:00Z", "requested": 1, "desired": 1, "provisioned": 2, "running": 2},
            {"atUtc": "2026-01-01T00:00:01Z", "requested": 5, "desired": 5, "provisioned": 2, "running": 2},
            {"atUtc": "2026-01-01T00:00:02Z", "requested": 5, "desired": 5, "provisioned": 4, "running": 1},
        ]
        events = P.capacity_events(rows)
        self.assertFalse(events[0]["scaleOutObserved"])
        self.assertFalse(events[1]["scaleOutObserved"])
        self.assertFalse(events[1]["scaleInObserved"])

    def test_backlog_requires_trailing_two_zeros_and_reset_is_gap(self):
        rows = [{"atUtc": f"2026-01-01T00:00:0{i}Z", "backlog": b, "active": a}
                for i, (b, a) in enumerate(((0, 0), (0, 0), (2, 1)))]
        self.assertFalse(P.validate_backlog_drain(rows))
        deltas = P.counter_deltas([{"atUtc": "2026-01-01T00:00:00Z", "n": 9},
                                   {"atUtc": "2026-01-01T00:00:01Z", "n": 2}], "n")
        self.assertIsNone(deltas[0]["delta"])
        self.assertTrue(deltas[0]["reset"])


if __name__ == "__main__":
    unittest.main()
