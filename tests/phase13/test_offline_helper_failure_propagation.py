"""Regression tests for the Phase 12 offline helper's bounded child wrapper.

All inputs and child processes are synthetic and local. Terraform, AWS, Docker,
and credentials are not used.
"""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts" / "phase12" / "offline-checks.py"
sys.path.insert(0, str(ROOT))
from scripts.phase13 import common


def load_helper():
    spec = importlib.util.spec_from_file_location("phase12_offline_checks_test", HELPER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class OfflineHelperFailurePropagationTests(unittest.TestCase):
    def test_first_child_failure_status_survives_finally_and_stops_later_gates(self):
        helper = load_helper()
        cases = ((7, 7, "synthetic child exit"), (126, 126, "synthetic child exit"),
                 (127, 127, "synthetic child exit"), (255, 255, "synthetic child exit"),
                 (4, None, "synthetic child timeout"), (5, 0, "synthetic output exceeded bound"))
        for failure_code, raw_status, message in cases:
            with self.subTest(failure_code=failure_code), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                checkout = base / "checkout"
                checkout.mkdir()
                terraform = base / "terraform.exe"
                bash = base / "bash.exe"
                terraform.touch()
                bash.touch()
                cache = base / "cache"
                cache.mkdir()
                workspace = base / "workspace"
                tfroot = base / "copied-root"
                logs = base / "copied-logs"
                source = checkout / "source.tf"
                source.write_text("# synthetic fixture\n", encoding="utf-8")
                lock = checkout / ".terraform.lock.hcl"
                lock.write_text("# synthetic lock fixture\n", encoding="utf-8")
                (cache / lock.name).write_bytes(lock.read_bytes())
                source_inputs = [source, lock]
                calls = []

                def run_child(argv, out_dir, name, **kwargs):
                    calls.append(name)
                    if raw_status is None:
                        subprocess.run([sys.executable, "-c", "pass"], check=True,
                                       timeout=5, capture_output=True)
                    elif raw_status == 0:
                        subprocess.run(
                            [sys.executable, "-c", "raise SystemExit(0)"],
                            check=True, timeout=5, capture_output=True,
                        )
                    else:
                        with self.assertRaises(subprocess.CalledProcessError) as child:
                            subprocess.run(
                                [sys.executable, "-c", f"raise SystemExit({raw_status})"],
                                check=True, timeout=5, capture_output=True,
                            )
                    raise common.Failure(
                        message, failure_code,
                        raw_exit_status=(None if raw_status is None else
                                         0 if failure_code == 5 else child.exception.returncode),
                    )

                args = [
                    "--terraform", str(terraform), "--bash", str(bash),
                    "--provider-cache", str(cache), "--workspace", str(workspace),
                ]
                with mock.patch.object(helper, "safe_tree", return_value=cache), \
                     mock.patch.object(helper, "inputs", return_value=source_inputs), \
                     mock.patch.object(helper, "validate_static"), \
                     mock.patch.object(helper, "ROOT", checkout), \
                     mock.patch.object(helper, "TF_SOURCE", base), \
                     mock.patch.object(helper, "TEST_SOURCE", base), \
                     mock.patch.object(helper, "SCRIPT_SOURCE", base), \
                     mock.patch.object(common, "run", side_effect=run_child) as bounded_run, \
                     mock.patch("sys.argv", [str(HELPER), *args]):
                    with self.assertRaises(SystemExit) as caught:
                        helper.main()

                self.assertEqual(caught.exception.code, failure_code)
                self.assertEqual(calls, ["fmt"])
                self.assertEqual(bounded_run.call_count, 1)
                receipt = json.loads((workspace / "receipt.json").read_text(encoding="utf-8"))
                self.assertEqual(receipt["status"], "FAIL")
                self.assertFalse(receipt["commandSequenceComplete"])
                self.assertEqual(receipt["commands"][0]["exitCode"], raw_status)
                self.assertEqual(receipt["commands"][0]["timedOut"], failure_code == 4)
                self.assertEqual(receipt["commands"][0]["outputOverflow"], failure_code == 5)
                self.assertEqual(receipt["expectedCommands"][0], "fmt")


if __name__ == "__main__":
    unittest.main(verbosity=2)
