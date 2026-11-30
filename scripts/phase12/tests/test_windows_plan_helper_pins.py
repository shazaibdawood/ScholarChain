"""Exercise the native plan adapter's maintained helper hashes on a synthetic clean checkout."""
from __future__ import annotations

import hashlib
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("dashboard_candidate_windows_plan", HERE / "windows-plan.py")
windows_plan = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(windows_plan)
GIT = Path(r"C:\Program Files\Git\cmd\git.exe")
EXPECTED_GIT_SHA = "7b7971dd13f0c3a284e538601f2f9770b3a87dfaccb5fb52d68141c67ed22364"
PHASE_FILES = ("approval.py", "receipts.py", "bounded-command.py", "plan.sh", "windows-runtime-context.py", "common.sh")


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class WindowsPlanHelperPins(unittest.TestCase):
    @unittest.skipUnless(os.name == "nt", "native Windows adapter contract")
    def test_final_approval_and_runner_pins_match_exact_source_and_fail_on_changed_helper(self):
        self.assertEqual(EXPECTED_GIT_SHA, digest(GIT))
        with tempfile.TemporaryDirectory(prefix="dashboard-plan-pin-") as temp:
            root = Path(temp)
            phase = root / "scripts" / "phase12"
            phase.mkdir(parents=True)
            tfroot = root / "infra" / "terraform" / "phase12-local-20261118"
            tfroot.mkdir(parents=True)
            for name in PHASE_FILES:
                shutil.copy2(HERE / name, phase / name)
            shutil.copy2(Path(r"C:\s6lc261114\infra\terraform\phase12-local-20261118\.terraform.lock.hcl"),
                         tfroot / ".terraform.lock.hcl")

            def git(*args: str):
                return subprocess.run([str(GIT), "-c", "user.name=Local test", "-c", "user.email=test@example.invalid",
                                      "-C", str(root), *args], capture_output=True, text=True, timeout=20, check=False)

            self.assertEqual(0, git("init", "--quiet").returncode)
            self.assertEqual(0, git("add", "scripts", "infra").returncode)
            self.assertEqual(0, git("commit", "--quiet", "-m", "synthetic pinned helper checkout").returncode)
            source = git("rev-parse", "--verify", "HEAD").stdout.strip()
            tree = git("rev-parse", "--verify", "HEAD^{tree}").stdout.strip()
            _, _, named = windows_plan._bound_source(root, source, tree)
            self.assertEqual(windows_plan.EXPECTED["approval.py"], digest(named["approval.py"]))
            self.assertEqual(windows_plan.EXPECTED["bounded-command.py"], digest(named["bounded-command.py"]))

            approval = phase / "approval.py"
            approval.write_bytes(approval.read_bytes() + b"\n# synthetic drift\n")
            self.assertEqual(0, git("add", "scripts/phase12/approval.py").returncode)
            self.assertEqual(0, git("commit", "--quiet", "-m", "synthetic wrong helper revision").returncode)
            source = git("rev-parse", "--verify", "HEAD").stdout.strip()
            tree = git("rev-parse", "--verify", "HEAD^{tree}").stdout.strip()
            with self.assertRaises(windows_plan.Refused):
                windows_plan._bound_source(root, source, tree)


if __name__ == "__main__":
    unittest.main()
