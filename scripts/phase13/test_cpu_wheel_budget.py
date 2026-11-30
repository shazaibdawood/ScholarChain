"""Cumulative CPU wheel budget and offline reuse regressions (no network)."""
from __future__ import annotations

import runpy
from pathlib import Path
import tempfile
import unittest
from unittest import mock


STAGER = runpy.run_path(str(Path(__file__).with_name("stage-local-cpu-runtime.py")))


class CumulativeWheelBudgetTests(unittest.TestCase):
    def test_over_budget_retained_attempts_refuse_before_opener_or_http(self):
        with tempfile.TemporaryDirectory() as tmp:
            production = Path(tmp) / "phase13-production"
            production.mkdir()
            for name in ("python-runtime", ".cpu-runtime-stage-a", ".cpu-runtime-stage-b"):
                wheels = production / name / "wheels"
                wheels.mkdir(parents=True)
                (wheels / "retained.whl").write_bytes(b"x" * 34)
            opener_factory = mock.Mock(side_effect=AssertionError("network opener must not be constructed"))
            metadata_counter = mock.Mock(side_effect=AssertionError("no PyPI metadata request is allowed"))
            with mock.patch.dict(STAGER):
                STAGER["_opener"] = opener_factory
                STAGER["_select_release_file"] = metadata_counter
                with self.assertRaisesRegex(STAGER["AcquisitionError"], "refused before request"):
                    STAGER["_acquire_new_stage"]({}, {"runtimeLimits": {"maximumWheelhouseBytes": 100}},
                                                  "0" * 64, [], production)
            opener_factory.assert_not_called()
            metadata_counter.assert_not_called()
            baseline = production / STAGER["BASELINE_RECEIPT"]
            self.assertTrue(baseline.is_file())

    def test_validated_existing_stage_is_reused_offline_without_mutating_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stage = root / "python-runtime"
            stage.mkdir()
            wheel = stage / "wheels"
            wheel.mkdir()
            (wheel / "accepted.whl").write_bytes(b"pinned")
            before = (wheel / "accepted.whl").read_bytes()
            inspect = mock.Mock(return_value={"status": "READY", "manifestSha256": "a" * 64})
            opener_factory = mock.Mock(side_effect=AssertionError("offline reuse must not construct a network opener"))
            metadata_counter = mock.Mock(side_effect=AssertionError("offline reuse must not request PyPI metadata"))
            with mock.patch.dict(STAGER):
                STAGER["_opener"] = opener_factory
                STAGER["_select_release_file"] = metadata_counter
                result = STAGER["_reuse_validated_stage"](stage, inspect, root, 100)
            self.assertEqual(result, stage / "manifest.json")
            inspect.assert_called_once_with(stage)
            opener_factory.assert_not_called()
            metadata_counter.assert_not_called()
            self.assertEqual((wheel / "accepted.whl").read_bytes(), before)
            self.assertTrue((root / STAGER["BASELINE_RECEIPT"]).is_file())

    def test_existing_budget_baseline_cannot_be_reset_by_losing_retained_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            production = Path(tmp) / "phase13-production"
            wheel = production / "python-runtime" / "wheels" / "retained.whl"
            wheel.parent.mkdir(parents=True)
            wheel.write_bytes(b"x" * 25)
            STAGER["_read_budget_state"](production, 100)
            wheel.unlink()
            with self.assertRaisesRegex(STAGER["AcquisitionError"], "fell below immutable baseline"):
                STAGER["_read_budget_state"](production, 100)


if __name__ == "__main__":
    unittest.main(verbosity=2)
