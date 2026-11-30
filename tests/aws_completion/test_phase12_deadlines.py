"""Adversarial local tests for Phase 12 command deadlines and evidence."""
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts" / "phase12" / "bounded-command.py"
DEPLOY = ROOT / "scripts" / "phase12" / "deploy.sh"


class Phase12DeadlineTests(unittest.TestCase):
    def invoke(self, directory, *command, timeout="2"):
        return subprocess.run(
            [sys.executable, str(HELPER), "--timeout", str(timeout),
             "--stdout", str(directory / "stdout"), "--stderr", str(directory / "stderr"),
             "--", *command], capture_output=True, text=True, timeout=8,
        )

    def test_invalid_or_missing_limit_refuses_before_creating_evidence(self):
        for limit in ("0", "-1", "nan", "inf", "901"):
            with self.subTest(limit=limit), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                result = self.invoke(root, sys.executable, "-c", "raise SystemExit(0)", timeout=limit)
                self.assertEqual(result.returncode, 2)
                self.assertFalse((root / "stdout").exists())
                self.assertFalse((root / "stderr").exists())
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            result = subprocess.run([sys.executable, str(HELPER), "--stdout", str(root / "o"),
                                     "--stderr", str(root / "e"), "--", sys.executable],
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(list(root.iterdir()), [])

    @unittest.skipUnless(os.name == "posix", "command execution is unsupported on Windows")
    def test_fractional_positive_limit_is_valid(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            result = self.invoke(root, sys.executable, "-c", "print('fractional')", timeout="1.5")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((root / "stdout").read_text(encoding="utf-8"), "fractional\n")

    @unittest.skipUnless(os.name == "posix", "evidence creation is unsupported on Windows")
    def test_second_evidence_path_failure_never_starts_child_and_preserves_partial_file(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "stderr").mkdir()
            marker = root / "child-started"
            code = "from pathlib import Path; Path(%r).write_text('started')" % str(marker)
            result = self.invoke(root, sys.executable, "-c", code)
            self.assertEqual(result.returncode, 125)
            self.assertFalse(marker.exists(), "child started despite evidence setup failure")
            # The first file may have been opened before creation of the second failed.
            if (root / "stdout").exists():
                self.assertEqual((root / "stdout").read_bytes(), b"")

    @unittest.skipUnless(os.name == "posix", "evidence creation is unsupported on Windows")
    def test_existing_file_and_same_path_are_rejected_without_overwrite(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "stdout").write_text("preserve", encoding="utf-8")
            result = self.invoke(root, sys.executable, "-c", "print('bad')")
            self.assertEqual(result.returncode, 125)
            self.assertEqual((root / "stdout").read_text(encoding="utf-8"), "preserve")
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            result = subprocess.run([sys.executable, str(HELPER), "--timeout", "1",
                                     "--stdout", str(root / "same"), "--stderr", str(root / "same"),
                                     "--", sys.executable], capture_output=True, text=True)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(list(root.iterdir()), [])

    def test_symlinked_parent_does_not_escape_evidence_root(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            outside = root / "outside"
            outside.mkdir()
            link = root / "link"
            try:
                link.symlink_to(outside, target_is_directory=True)
            except (OSError, NotImplementedError) as exc:
                self.skipTest(f"directory symlinks unavailable: {exc}")
            result = subprocess.run([sys.executable, str(HELPER), "--timeout", "1",
                                     "--stdout", str(link / "out"), "--stderr", str(root / "err"),
                                     "--", sys.executable, "-c", "print('x')"],
                                    capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(list(outside.iterdir()), [])
            self.assertFalse((root / "err").exists())

    @unittest.skipUnless(os.name == "posix", "command execution is unsupported on Windows")
    def test_failure_and_timeout_preserve_error_precedence(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            failed = self.invoke(root, sys.executable, "-c", "import sys; print('x'); sys.exit(23)")
            self.assertEqual(failed.returncode, 23)
            (root / "stdout").unlink()
            (root / "stderr").unlink()
            timed = self.invoke(root, sys.executable, "-c", "import time; time.sleep(3)", timeout="0.1")
            self.assertEqual(timed.returncode, 124)
            self.assertIn("deadline expired", timed.stderr)
            self.assertTrue((root / "stdout").exists())
            self.assertTrue((root / "stderr").exists())

    def test_deploy_has_per_command_and_overall_deadline_wiring(self):
        source = DEPLOY.read_text(encoding="utf-8")
        self.assertIn("PHASE12_APPLY_TIMEOUT_SECONDS", source)
        self.assertIn("PHASE12_STABILIZATION_TIMEOUT_SECONDS", source)
        self.assertIn('deadline="$(python3 -c', source)
        self.assertIn('bounded_local final-deadline-check', source)
        self.assertIn('read_limit=15', source)
        self.assertIn('"$bounded" --timeout "$apply_limit"', source)
        self.assertIn('"$bounded" --timeout "$read_limit"', source)

    @unittest.skipUnless(os.name == "posix", "shared deadline behavior requires POSIX command execution")
    def test_slow_final_verifier_cannot_succeed_after_shared_deadline(self):
        import time
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            deadline = str(time.monotonic() + 0.25)
            first = self.invoke(root, sys.executable, "-c", "import time;time.sleep(.15)", timeout="1")
            self.assertEqual(first.returncode, 0, first.stderr)
            final = subprocess.run(
                [sys.executable, str(HELPER), "--timeout", "1", "--deadline", deadline,
                 "--stdout", str(root / "final-out"), "--stderr", str(root / "final-err"), "--",
                 sys.executable, "-c", "import time;time.sleep(.3)"],
                capture_output=True, text=True, timeout=5)
            self.assertEqual(final.returncode, 124)
            self.assertIn("deadline expired", final.stderr)

    @unittest.skipUnless(os.name == "posix", "descendant containment probe requires POSIX process signals")
    def test_timeout_contains_descendant_process(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            marker = root / "descendant-wrote"
            pidfile = root / "descendant.pid"
            child = ("import os,time,pathlib; pathlib.Path(os.environ['PIDFILE']).write_text(str(os.getpid())); "
                     "time.sleep(1.0); pathlib.Path(os.environ['MARKER']).write_text('escaped')")
            parent = ("import os,subprocess,sys,time; subprocess.Popen([sys.executable,'-c',os.environ['CHILD']]); "
                      "time.sleep(5)")
            env = dict(os.environ, CHILD=child, PIDFILE=str(pidfile), MARKER=str(marker))
            started = time.monotonic()
            result = subprocess.run([sys.executable, str(HELPER), "--timeout", "0.2",
                                     "--stdout", str(root / "out"), "--stderr", str(root / "err"),
                                     "--", sys.executable, "-c", parent], env=env,
                                    capture_output=True, text=True, timeout=5)
            try:
                self.assertEqual(result.returncode, 124)
                self.assertLess(time.monotonic() - started, 2.0)
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline and not marker.exists():
                    time.sleep(0.05)
                self.assertFalse(marker.exists(), "timed-out command left a descendant running")
            finally:
                if pidfile.exists():
                    pid = int(pidfile.read_text(encoding="utf-8"))
                    try:
                        os.kill(pid, 9)
                    except ProcessLookupError:
                        pass

    @unittest.skipUnless(os.name == "nt", "Windows fail-closed contract")
    def test_windows_refuses_before_creating_evidence_or_starting_child(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            marker = root / "child-started"
            code = "from pathlib import Path; Path(%r).write_text('started')" % str(marker)
            result = self.invoke(root, sys.executable, "-c", code)
            self.assertEqual(result.returncode, 125)
            self.assertIn("unsupported on this platform", result.stderr)
            self.assertFalse(marker.exists())
            self.assertEqual(list(root.iterdir()), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
