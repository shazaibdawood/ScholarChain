import hashlib
import json
import stat
import tempfile
import unittest
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import patch

from experiments.phase15 import observations as obs


SOURCE = "a" * 64
CONFIG = "b" * 64


def sample(metric="input_records", value=3, unit="count", seq=0, at="2026-11-21T12:00:00Z", missing=None):
    return {"atUtc": at, "metric": metric, "unit": unit, "value": value,
            "missingReason": missing, "source": "synthetic-fixture", "resource": "fixture-1", "sequence": seq}


def document(input_hash, samples=None, required=None):
    return {"designation": "SYNTHETIC TEST DATA", "source_sha256": SOURCE,
            "input_sha256": input_hash, "config_sha256": CONFIG,
            "required_metrics": required or ["input_records", "released_capacity"],
            "samples": samples or [sample()]}


class ObservationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "collector-output"
        # Tests patch the fixed constant so outputs remain inside a disposable fixture.
        self.patch = patch.object(obs, "OUTPUT_ROOT", self.root)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def write_doc(self, rows=None, required=None, input_hash="c" * 64):
        path = Path(self.temp.name) / "fixture.json"
        path.write_text(json.dumps(document(input_hash, rows, required), separators=(",", ":")))
        return path, hashlib.sha256(path.read_bytes()).hexdigest()

    def test_wrong_external_raw_hash_refused(self):
        path = Path(self.temp.name) / "x"
        path.write_text("{}")
        with self.assertRaises(obs.ObservationError):
            obs.import_normalized(path, expected_sha256="0" * 64, source_sha256=SOURCE, input_artifact_sha256="c"*64, config_sha256=CONFIG)

    def test_unknown_metric_unit_nonfinite_bool_and_fractional_counter_refused(self):
        base = sample()
        for row in [dict(base, metric="invented"), dict(base, unit="seconds"), dict(base, value=float("inf")), dict(base, value=True), dict(base, value=1.5)]:
            with self.subTest(row=row), self.assertRaises(obs.ObservationError):
                obs.validate_document(document("c" * 64, [row]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)

    def test_null_requires_finite_reason_and_unknown_keys_rejected(self):
        row = sample(value=None)
        with self.assertRaises(obs.ObservationError):
            obs.validate_document(document("c" * 64, [row]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)
        row["missingReason"] = "not_exported"
        obs.validate_document(document("c" * 64, [row]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)
        row["payload"] = "secret-like arbitrary data"
        with self.assertRaises(obs.ObservationError):
            obs.validate_document(document("c" * 64, [row]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)

    def test_duplicate_and_out_of_order_samples_rejected(self):
        row = sample()
        for rows in ([row, dict(row)], [row, sample(seq=1, at="2026-11-20T12:00:00Z")]):
            with self.assertRaises(obs.ObservationError):
                obs.validate_document(document("c" * 64, rows), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)

    def test_malformed_types_large_numbers_and_series_sequence_reset_refused(self):
        for req in ([[]], ["input_records", []]):
            with self.assertRaises(obs.ObservationError):
                obs.validate_document(document("c" * 64, [sample()], req), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)
        for value in (10**10000, float("inf")):
            with self.assertRaises(obs.ObservationError):
                obs.validate_document(document("c" * 64, [sample(value=value)]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)
        rows = [sample(seq=8), sample(seq=2, at="2026-11-21T12:00:01Z")]
        with self.assertRaises(obs.ObservationError):
            obs.validate_document(document("c" * 64, rows), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)

    def test_shuffle_bytes_requires_byte_unit_and_task_metrics_are_explicit(self):
        good = sample(metric="shuffle_bytes", value=4096, unit="bytes")
        obs.validate_document(document("c" * 64, [good], ["map_tasks", "spark_tasks"]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)
        with self.assertRaises(obs.ObservationError):
            obs.validate_document(document("c" * 64, [dict(good, unit="count")]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)

    def test_bounded_strict_json_duplicate_keys_and_reparse_ancestor(self):
        path = Path(self.temp.name) / "fixture.json"
        path.write_bytes(b'{"a":1,"a":2}')
        from experiments.phase15.phase15 import ContractError, strict_json
        with self.assertRaises(ContractError):
            strict_json(path, 1024)
        with patch.object(obs, "OUTPUT_ROOT", Path(self.temp.name) / "root"):
            real_lstat = Path.lstat
            def flagged(p):
                info = real_lstat(p)
                return SimpleNamespace(st_mode=info.st_mode, st_file_attributes=0x400) if p == Path(self.temp.name) else info
            with patch.object(Path, "lstat", flagged), self.assertRaises(obs.ObservationError):
                obs._safe_dir(Path(self.temp.name) / "root" / "child")

    def test_oversized_input_rejected_before_read(self):
        path, _ = self.write_doc()
        class Oversized:
            st_mode = stat.S_IFREG | 0o600
            st_size = obs.MAX_INPUT_BYTES + 1
            st_file_attributes = 0
        real_lstat = Path.lstat
        def fake_lstat(p):
            return Oversized() if p == path else real_lstat(p)
        with patch("experiments.phase15.phase15.Path.lstat", fake_lstat), patch.object(Path, "open", side_effect=AssertionError("read attempted after oversized stat")):
            with self.assertRaises(obs.ObservationError):
                obs.import_normalized(path, expected_sha256="0" * 64, source_sha256=SOURCE, input_artifact_sha256="c" * 64, config_sha256=CONFIG)

    def test_absent_required_metric_is_reported_not_zero_filled(self):
        result = obs.validate_document(document("c" * 64, [sample()], ["released_capacity"]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)
        self.assertEqual(result["missingRequiredMetrics"], ["released_capacity"])

    def test_requested_capacity_does_not_infer_observed_or_released(self):
        result = obs.validate_document(document("c" * 64, [sample("requested_capacity", 4)], ["provisioned_capacity", "running_capacity", "released_capacity"]), source_sha256=SOURCE, input_sha256="c" * 64, config_sha256=CONFIG)
        self.assertEqual(result["missingRequiredMetrics"], ["provisioned_capacity", "released_capacity", "running_capacity"])

    def test_substantive_unknown_and_cloud_modes_always_refused(self):
        for mode in ("cloud", "experiment", "unknown"):
            with self.assertRaises(obs.ObservationError):
                obs.import_normalized("unused", expected_sha256="0"*64, source_sha256=SOURCE, input_artifact_sha256="c"*64, config_sha256=CONFIG, mode=mode)
        with self.assertRaises(obs.ObservationError):
            obs.run_experiment()

    def test_input_bytes_immutable_and_unique_nonoverwriting_run_attempts(self):
        path, raw_hash = self.write_doc(required=["input_records", "released_capacity"])
        before = path.read_bytes()
        receipts = [obs.import_normalized(path, expected_sha256=raw_hash, source_sha256=SOURCE,
                    input_artifact_sha256="c" * 64, config_sha256=CONFIG) for _ in range(2)]
        self.assertEqual(path.read_bytes(), before)
        self.assertNotEqual(receipts[0]["runId"], receipts[1]["runId"])
        self.assertNotEqual(receipts[0]["attemptId"], receipts[1]["attemptId"])
        for receipt in receipts:
            d = self.root / receipt["runId"] / receipt["attemptId"]
            self.assertEqual((d / "source.raw.json").read_bytes(), before)
            self.assertEqual(hashlib.sha256((d / "source.raw.json").read_bytes()).hexdigest(), receipt["copiedRawSha256"])
            self.assertTrue((d / "receipt.json").is_file())
            self.assertEqual(receipt["missingRequiredMetrics"], ["released_capacity"])
        with self.assertRaises(obs.ObservationError):
            obs.import_normalized(path, expected_sha256=raw_hash, source_sha256=SOURCE,
                                  input_artifact_sha256="d" * 64, config_sha256=CONFIG)

    def test_reparse_and_path_escape_refused(self):
        with patch.object(obs, "OUTPUT_ROOT", Path(self.temp.name) / "root"):
            with self.assertRaises(obs.ObservationError):
                obs._safe_dir(Path(self.temp.name) / "outside" / "child")
            root = Path(self.temp.name) / "root"
            root.mkdir()
            link = root / "link"
            real_lstat = Path.lstat
            fake_lstat = lambda p: SimpleNamespace(st_mode=stat.S_IFLNK) if p.name == "link" else real_lstat(p)
            with patch.object(Path, "is_symlink", lambda p: p.name == "link"), patch.object(Path, "lstat", fake_lstat), self.assertRaises(obs.ObservationError):
                obs._safe_dir(link)


if __name__ == "__main__":
    unittest.main()
