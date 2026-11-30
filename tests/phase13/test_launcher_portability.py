"""Portable launcher regressions using only local refusal/help paths."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


class LauncherPortabilityTests(unittest.TestCase):
    def test_local_sbt_absolute_script_reports_missing_docker_without_import_error(self):
        # Invoke by absolute path from outside the checkout, with no Docker in
        # PATH. This exercises Python's real script-entry import behavior.
        with tempfile.TemporaryDirectory() as outside:
            env = {"PATH": outside, "PYTHONNOUSERSITE": "1"}
            proc = subprocess.run(
                [sys.executable, "-B", str(ROOT / "scripts/phase13/local-sbt.py"), "check"],
                cwd=outside, env=env, capture_output=True, text=True, timeout=15, check=False,
            )
        self.assertEqual(proc.returncode, 3, proc.stderr)
        self.assertIn("local Docker verification failed", proc.stderr)
        self.assertNotIn("ModuleNotFoundError", proc.stderr)

    def test_bash_help_works_from_external_cwd_without_dirname_or_bash_on_path(self):
        # Git Bash is launched by absolute path. Only the explicitly allowed
        # Python executable is exposed in PATH, so script-relative path setup
        # must not depend on an external dirname utility.
        bash = os.environ.get("PHASE13_BASH")
        if not bash or not Path(bash).is_file():
            self.skipTest("PHASE13_BASH must name the installed Git Bash executable")
        with tempfile.TemporaryDirectory() as outside:
            env = {"PATH": str(Path(sys.executable).resolve().parent), "PYTHON": "python",
                   "SYSTEMROOT": os.environ.get("SYSTEMROOT", "C:\\Windows"),
                   "TEMP": os.environ.get("TEMP", outside),
                   "TMP": os.environ.get("TMP", outside)}
            script = ROOT / "scripts/check.sh"
            proc = subprocess.run(
                [bash, script.as_posix(), "--help"], cwd=outside, env=env,
                capture_output=True, text=True, timeout=15, check=False,
            )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("usage:", proc.stdout.lower())


if __name__ == "__main__":
    unittest.main(verbosity=2)
