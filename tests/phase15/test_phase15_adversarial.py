"""Cross-boundary adversarial contracts for Phase 15 offline tooling.

All inputs here are synthetic temporary files. Nothing in this suite runs an
experiment or contacts an external service.
"""
from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "phase15_under_test", ROOT / "experiments/phase15/phase15.py"
)
P = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(P)
MANIFEST = ROOT / "experiments/phase15/manifests/phase15-A-baseline.json"


def manifest_copy():
    obj, _ = P.strict_json(MANIFEST, P.MAX_MANIFEST)
    return copy.deepcopy(obj)


def sample(sample_id="s1", at="2026-01-01T00:00:00Z", duration=5,
           status="success", attempts=1):
    return {"sampleId": sample_id, "atUtc": at, "durationMs": duration,
            "status": status, "attempts": attempts}


def raw(samples, **extra):
    return {"designation": "synthetic-test-data", "measuredIntervalSeconds": 1,
            "samples": samples, **extra}


class ManifestAdversarialContracts(unittest.TestCase):
    def test_pending_proposal_and_exact_identity_are_required(self):
        obj = manifest_copy()
        P.validate_manifest(obj, "phase15-A-baseline")
        with self.assertRaises(P.ContractError):
            P.validate_manifest(obj, "phase15-B-burst")
        obj["source"]["commit"] = "a" * 40
        with self.assertRaises(P.ContractError):
            P.validate_manifest(obj)

    def test_bool_float_nan_and_nested_unknown_keys_do_not_pass_limits(self):
        mutations = (
            lambda x: x["limits"].__setitem__("maxRequests", True),
            lambda x: x["limits"].__setitem__("wallSeconds", 1.5),
            lambda x: x["limits"].__setitem__("maxOutputBytes", float("nan")),
            lambda x: x["parameters"].__setitem__("unreviewed", {"surprise": True}),
        )
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                obj = manifest_copy()
                mutate(obj)
                with self.assertRaises(P.ContractError):
                    P.validate_manifest(obj)

    def test_cloud_and_fake_approval_never_enable_run(self):
        obj = manifest_copy()
        obj["classification"] = "CLOUD"
        obj["region"] = "us-east-1"
        with self.assertRaises(P.ContractError):
            P.validate_manifest(obj)
        # Even malformed/fake approval is not an execution authorization.
        for args, kwargs in (((), {}), ((obj,), {}), ((), {"approval": "APPROVED"})):
            with self.subTest(args=args, kwargs=kwargs):
                with self.assertRaises(P.ContractError):
                    P.refuse_substantive(*args, **kwargs)
        proc = subprocess.run([sys.executable, "-B", str(ROOT / "experiments/phase15/phase15.py"), "run"],
                              capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 2)

    def test_unknown_cli_mode_and_symlink_manifest_refuse(self):
        proc = subprocess.run([sys.executable, "-B", str(ROOT / "experiments/phase15/phase15.py"), "not-a-mode"],
                              capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 2)
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "target.json"
            target.write_text(json.dumps(manifest_copy()), encoding="utf-8")
            link = Path(directory) / "link.json"
            try:
                link.symlink_to(target)
            except (OSError, NotImplementedError):
                self.skipTest("symlink creation unavailable on this platform")
            with self.assertRaises(P.ContractError):
                P.strict_json(link, P.MAX_MANIFEST)


class ReducerAdversarialContracts(unittest.TestCase):
    def write_and_reduce(self, obj, directory):
        path = Path(directory) / "raw.json"
        path.write_text(json.dumps(obj, allow_nan=False), encoding="utf-8")
        return path, P.reduce_raw(path)

    def test_interpolated_success_quantiles_and_logical_throughput(self):
        with tempfile.TemporaryDirectory() as directory:
            _, result = self.write_and_reduce(raw([
                sample("a", "2026-01-01T00:00:00Z", 0, "success", 3),
                sample("b", "2026-01-01T00:00:01Z", 10, "success", 1),
                sample("c", "2026-01-01T00:00:02Z", 100, "timeout", 4),
            ], measuredIntervalSeconds=2), directory)
        self.assertEqual(result["p50SuccessfulMs"], 5)
        self.assertEqual(result["p95SuccessfulMs"], 9.5)
        self.assertEqual(result["failedOrTimedOutCount"], 1)
        self.assertEqual(result["throughputLogicalSuccessPerSecond"], 1)
        self.assertEqual(result["label"], "SYNTHETIC TEST DATA")

    def test_duplicate_ids_and_out_of_order_timestamps_refuse(self):
        cases = ([sample(), sample()], [sample("a", "2026-01-01T00:00:01Z"),
                                       sample("b", "2026-01-01T00:00:00Z")])
        for rows in cases:
            with self.subTest(rows=rows), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "raw.json"
                path.write_text(json.dumps(raw(rows)), encoding="utf-8")
                with self.assertRaises(P.ContractError):
                    P.reduce_raw(path)

    def test_bad_timestamp_units_status_attempts_and_nonfinite_values_refuse(self):
        bad_rows = (
            sample(at="2026-01-01 00:00:00"),  # not RFC3339 UTC
            sample(duration=-1),
            sample(duration=float("nan")),
            sample(status="unknown"),
            sample(attempts=True),
            {"sampleId": "missing", "atUtc": "2026-01-01T00:00:00Z", "status": "success"},
        )
        for row in bad_rows:
            with self.subTest(row=row), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "raw.json"
                path.write_text(json.dumps(raw([row], measuredIntervalSeconds=1)), encoding="utf-8")
                with self.assertRaises(P.ContractError):
                    P.reduce_raw(path)

    def test_missing_interval_and_unlabeled_observations_refuse(self):
        cases = [raw([sample()], measuredIntervalSeconds=0),
                 {"designation": "observed", "measuredIntervalSeconds": 1, "samples": [sample()]}]
        for obj in cases:
            with self.subTest(obj=obj), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "raw.json"
                path.write_text(json.dumps(obj), encoding="utf-8")
                with self.assertRaises(P.ContractError):
                    P.reduce_raw(path)

    def test_nonregular_or_oversized_raw_input_refuses(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "raw.json"
            path.write_text("{}", encoding="utf-8")
            with self.assertRaises(P.ContractError):
                P.strict_json(Path(directory), P.MAX_RAW)
            with path.open("wb") as stream:
                stream.write(b" " * (P.MAX_RAW + 1))
            with self.assertRaises(P.ContractError):
                P.strict_json(path, P.MAX_RAW)

    def test_cli_never_overwrites_existing_reduction_output(self):
        with tempfile.TemporaryDirectory() as directory:
            raw_path = Path(directory) / "raw.json"
            output = Path(directory) / "summary.json"
            raw_path.write_text(json.dumps(raw([sample()])), encoding="utf-8")
            output.write_text("preserve-me", encoding="utf-8")
            proc = subprocess.run([sys.executable, "-B", str(ROOT / "experiments/phase15/phase15.py"),
                                  "reduce", str(raw_path), str(output)], capture_output=True, text=True, check=False)
            self.assertEqual(proc.returncode, 2)
            self.assertEqual(output.read_text(encoding="utf-8"), "preserve-me")


if __name__ == "__main__":
    unittest.main()
