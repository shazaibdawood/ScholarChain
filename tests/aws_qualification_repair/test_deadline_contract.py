"""Whole-operation deadline tests using the public local qualification entries."""
from pathlib import Path
import sys
import tempfile
import unittest
import os
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.phase13 import runtime


class WholeOperationDeadlineTests(unittest.TestCase):
    def _args(self, output):
        return type("Args", (), {"candidate_manifest": None, "output": str(output), "production": False})()

    def test_check_does_not_start_sbt_after_preflight_consumes_budget(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
            out = Path(temp) / "check"
            original_run = runtime.common.run
            calls = []

            def preflight_run(*args, **kwargs):
                calls.append((args, kwargs))
                return original_run(*args, **kwargs)

            ticks = iter([0.0, 3500.0, 3500.0])
            with mock.patch.object(runtime, "_source", return_value={"sourceCommit": "a" * 40}), \
                 mock.patch.object(runtime, "_output", return_value=out), \
                 mock.patch.object(runtime, "_configuration_json_files", return_value=[]), \
                 mock.patch.object(runtime, "_sbt") as sbt, \
                 mock.patch.object(runtime.common, "run", side_effect=preflight_run), \
                 mock.patch.object(runtime.time, "monotonic", side_effect=lambda: next(ticks)):
                with self.assertRaises(Exception):
                    runtime.check(self._args(out))
            sbt.assert_not_called()
            self.assertEqual(len(calls), 0)

    def test_check_passes_bounded_child_timeout_after_preflight(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
            out = Path(temp) / "check"
            original_run = runtime.common.run
            observed = []
            sbt_timeouts = []

            def preflight_run(*args, **kwargs):
                observed.append(kwargs.get("timeout"))
                return {"ok": True}

            ticks = iter([0.0])
            with mock.patch.object(runtime, "_source", return_value={"sourceCommit": "a" * 40}), \
                 mock.patch.object(runtime, "_output", return_value=out), \
                 mock.patch.object(runtime, "_configuration_json_files", return_value=[]), \
                 mock.patch.object(runtime, "_sbt", side_effect=lambda *a, **k: sbt_timeouts.append(k.get("timeout"))), \
                 mock.patch.object(runtime.common, "run", side_effect=preflight_run), \
                 mock.patch.dict(os.environ, {"PHASE13_TERRAFORM": "terraform", "PHASE13_TF_PROVIDER_CACHE": "cache", "PHASE13_TF_WORKSPACE": str(out / "tf")}), \
                 mock.patch.object(runtime.time, "monotonic", side_effect=lambda: next(ticks, 3300.0)):
                runtime.check(self._args(out))
            self.assertTrue(observed)
            self.assertTrue(all(timeout <= 180 for timeout in observed))
            self.assertEqual(sbt_timeouts, [3600])

    def test_package_child_receives_remaining_global_budget(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
            out = Path(temp) / "package"
            observed = []
            ticks = iter([100.0, 3400.0, 3400.0])
            class StopAfterChild(Exception):
                pass
            def record_child(*args, **kwargs):
                observed.append(kwargs.get("timeout"))
                raise StopAfterChild()
            with mock.patch.object(runtime, "_output", return_value=out), \
                 mock.patch.object(runtime, "_source", return_value={"sourceCommit": "a" * 40}), \
                 mock.patch.object(runtime.shutil, "which", return_value="sbt"), \
                 mock.patch.object(runtime.common, "run", side_effect=record_child), \
                 mock.patch.object(runtime.time, "monotonic", side_effect=lambda: next(ticks)):
                with self.assertRaises(StopAfterChild):
                    runtime.package(self._args(out))
            self.assertEqual(len(observed), 1)
            self.assertLess(observed[0], 900)


if __name__ == "__main__":
    unittest.main(verbosity=2)
