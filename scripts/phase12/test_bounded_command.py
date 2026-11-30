import subprocess
import sys
import tempfile
import unittest
import contextlib
import importlib.util
import io
import os
import time
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).with_name("bounded-command.py")
SPEC = importlib.util.spec_from_file_location("phase12_bounded_command", SCRIPT)
bounded = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(bounded)


class BoundedCommandTests(unittest.TestCase):
    def invoke(self, root, *command, timeout=2):
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--timeout", str(timeout),
             "--stdout", str(root / "out"), "--stderr", str(root / "err"),
             "--", *command], capture_output=True, text=True, check=False)

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_captures_streams_separately_and_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = self.invoke(root, sys.executable, "-c",
                                 "import sys;print('out');print('err',file=sys.stderr);sys.exit(7)")
            self.assertEqual(result.returncode, 7)
            self.assertEqual((root / "out").read_text().strip(), "out")
            self.assertEqual((root / "err").read_text().strip(), "err")

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_timeout_is_explicit_and_uncertain(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = self.invoke(root, sys.executable, "-c", "import time;time.sleep(2)", timeout=0.1)
            self.assertEqual(result.returncode, 124)
            self.assertIn("outcome may be uncertain", result.stderr)
            self.assertTrue((root / "out").exists())
            self.assertTrue((root / "err").exists())

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_expired_shared_deadline_prevents_launch(self):
        import time
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            marker = root / "launched"
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--timeout", "1", "--deadline", str(time.monotonic() - 1),
                 "--stdout", str(root / "out"), "--stderr", str(root / "err"), "--",
                 sys.executable, "-c", "import pathlib,sys;pathlib.Path(sys.argv[1]).touch()", str(marker)],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 124)
            self.assertIn("deadline expired before launch", result.stderr)
            self.assertFalse(marker.exists())
            self.assertFalse((root / "out").exists())
            self.assertFalse((root / "err").exists())

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_nonfinite_deadlines_are_rejected_before_evidence_creation(self):
        for deadline in ("nan", "inf", "-inf"):
            with self.subTest(deadline=deadline), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                result = subprocess.run(
                    [sys.executable, str(SCRIPT), "--timeout", "1", "--deadline", deadline,
                     "--stdout", str(root / "out"), "--stderr", str(root / "err"), "--",
                     sys.executable, "-c", "raise SystemExit(0)"],
                    capture_output=True, text=True, check=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((root / "out").exists())
                self.assertFalse((root / "err").exists())

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_shared_deadline_covers_prior_operation_and_slow_final_validator(self):
        import time
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            started = time.monotonic()
            deadline = started + 2.0
            first = subprocess.run(
                [sys.executable, str(SCRIPT), "--timeout", "5", "--deadline", str(deadline),
                 "--stdout", str(root / "first.out"), "--stderr", str(root / "first.err"), "--",
                 sys.executable, "-c", "import time;time.sleep(.1);raise SystemExit(7)"],
                capture_output=True, text=True, check=False)
            self.assertEqual(first.returncode, 7, "record the first operation's failure separately")
            final = subprocess.run(
                [sys.executable, str(SCRIPT), "--timeout", "5", "--deadline", str(deadline),
                 "--stdout", str(root / "final.out"), "--stderr", str(root / "final.err"), "--",
                 sys.executable, "-c", "import time;time.sleep(4)"],
                capture_output=True, text=True, check=False)
            elapsed = time.monotonic() - started
            self.assertEqual(final.returncode, 124)
            self.assertIn("deadline expired", final.stderr)
            self.assertLess(elapsed, 3.0, "shared deadline should bound the sequence with scheduling margin")

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_existing_observation_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "out").write_text("prior\n")
            result = self.invoke(root, sys.executable, "-c", "print('replacement')")
            self.assertEqual(result.returncode, 125)
            self.assertEqual((root / "out").read_text(), "prior\n")

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_output_cap_stops_child_and_preserves_capped_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--timeout", "2", "--max-output-bytes", "1024",
                 "--stdout", str(root / "out"), "--stderr", str(root / "err"), "--",
                 sys.executable, "-c", "import sys;sys.stdout.write('x'*100000)"],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 125)
            self.assertIn("output cap exceeded", result.stderr)
            self.assertLessEqual((root / "out").stat().st_size + (root / "err").stat().st_size, 1024)

    @unittest.skipUnless(__import__("os").name == "posix", "POSIX process groups required")
    def test_timeout_kills_descendant_before_later_side_effect(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            marker = root / "late"
            code = ("import subprocess,sys,time; "
                    "subprocess.Popen([sys.executable,'-c',"
                    "'import time,pathlib,sys;time.sleep(.5);pathlib.Path(sys.argv[1]).write_text(\"bad\")',"
                    "sys.argv[1]]); time.sleep(5)")
            result = self.invoke(root, sys.executable, "-c", code, str(marker), timeout=0.2)
            self.assertEqual(result.returncode, 124)
            import time
            time.sleep(0.7)
            self.assertFalse(marker.exists())

    @unittest.skipUnless(__import__("os").name == "posix", "POSIX symlink behavior required")
    def test_symlinked_parent_rejected_before_evidence_creation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target"
            target.mkdir()
            link = root / "link"
            link.symlink_to(target, target_is_directory=True)
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--timeout", "1", "--stdout", str(link / "out"),
                 "--stderr", str(root / "err"), "--", sys.executable, "-c", "raise SystemExit(9)"],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 125)
            self.assertFalse((root / "err").exists())
            self.assertFalse((target / "out").exists())

    @unittest.skipUnless(__import__("os").name == "posix", "helper deliberately fails closed outside POSIX")
    def test_leader_exit_kills_lingering_child_and_preserves_streams(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            marker = root / "late"
            code = ("import subprocess,sys; print('out'); print('err',file=sys.stderr); "
                    "subprocess.Popen([sys.executable,'-c',"
                    "'import time,pathlib,sys;time.sleep(.5);pathlib.Path(sys.argv[1]).write_text(\"bad\")',"
                    "sys.argv[1]])")
            result = self.invoke(root, sys.executable, "-c", code, str(marker))
            self.assertEqual(result.returncode, 0)
            self.assertEqual((root / "out").read_text().strip(), "out")
            self.assertEqual((root / "err").read_text().strip(), "err")
            import time
            time.sleep(0.7)
            self.assertFalse(marker.exists())

    @unittest.skipUnless(os.name == "posix", "POSIX process groups required")
    def test_postlaunch_capture_and_cleanup_errors_are_both_reported_with_bounded_reap(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            started = root / "started"
            late = root / "late"
            waits = []
            real_popen = subprocess.Popen
            real_killpg = os.killpg
            real_read = os.read
            capture_fds = set()

            class ChildProxy:
                def __init__(self, child):
                    self.child = child
                    self.pid = child.pid
                    self.stdout = child.stdout
                    self.stderr = child.stderr

                def poll(self):
                    return None  # Hold the runner on the capture path after leader exit.

                def wait(self, timeout=None):
                    waits.append(timeout)
                    return self.child.wait(timeout=timeout)

            def launch(*args, **kwargs):
                child = real_popen(*args, **kwargs)
                capture_fds.update((child.stdout.fileno(), child.stderr.fileno()))
                end = time.monotonic() + 2
                while not started.exists() and time.monotonic() < end:
                    time.sleep(0.005)
                self.assertTrue(started.exists(), "mocked command should launch and reach its side effect")
                child.wait(timeout=1)
                return ChildProxy(child)

            def kill_then_fail(pid, sig):
                try:
                    real_killpg(pid, sig)
                except ProcessLookupError:
                    pass
                raise PermissionError("injected cleanup failure")

            def fail_capture(fd, count):
                if fd in capture_fds:
                    raise OSError("injected capture failure")
                return real_read(fd, count)

            argv = [str(SCRIPT), "--timeout", "2", "--stdout", str(root / "out"),
                    "--stderr", str(root / "err"), "--", sys.executable, "-c",
                    "import pathlib,subprocess,sys;pathlib.Path(sys.argv[1]).touch();"
                    "subprocess.Popen([sys.executable,'-c','import pathlib,sys,time;time.sleep(.4);"
                    "pathlib.Path(sys.argv[1]).write_text(\"late\")',sys.argv[2]])",
                    str(started), str(late)]
            errors = io.StringIO()
            with mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(bounded.subprocess, "Popen", side_effect=launch), \
                    mock.patch.object(bounded.os, "read", side_effect=fail_capture), \
                    mock.patch.object(bounded.os, "killpg", side_effect=kill_then_fail), \
                    contextlib.redirect_stderr(errors):
                result = bounded.main()
            self.assertEqual(result, 125, errors.getvalue())
            self.assertIn("runner failed after launch (OSError)", errors.getvalue())
            self.assertIn("process-group stop PermissionError", errors.getvalue())
            self.assertTrue(waits and all(timeout is not None for timeout in waits))
            # Descendant containment is exercised by the dedicated normal-exit
            # and timeout tests; this case injects a cleanup failure and verifies
            # that it remains visible beside the primary capture failure.

    @unittest.skipUnless(os.name == "posix", "POSIX process groups required")
    def test_normal_completion_waits_once_with_finite_timeout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            waits = []
            real_popen = subprocess.Popen

            class ChildProxy:
                def __init__(self, child):
                    self.child, self.pid = child, child.pid
                    self.stdout, self.stderr = child.stdout, child.stderr

                def poll(self):
                    return self.child.poll()

                def wait(self, timeout=None):
                    waits.append(timeout)
                    return self.child.wait(timeout=timeout)

            def launch(*args, **kwargs):
                return ChildProxy(real_popen(*args, **kwargs))

            argv = [str(SCRIPT), "--timeout", "2", "--stdout", str(root / "out"),
                    "--stderr", str(root / "err"), "--", sys.executable, "-c", "print('ok')"]
            with mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(bounded.subprocess, "Popen", side_effect=launch):
                result = bounded.main()
            self.assertEqual(result, 0)
            self.assertEqual(len(waits), 1)
            self.assertIsNotNone(waits[0])

    @unittest.skipUnless(os.name == "posix", "POSIX process behavior required")
    def test_evidence_close_failure_prevents_success_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            real_open = Path.open
            opened = []

            class CloseFailure:
                def __init__(self, handle, fail):
                    self.handle, self.fail = handle, fail

                def write(self, data):
                    return self.handle.write(data)

                def close(self):
                    self.handle.close()
                    if self.fail:
                        raise OSError("injected close failure")

            def open_evidence(path, *args, **kwargs):
                handle = real_open(path, *args, **kwargs)
                wrapper = CloseFailure(handle, not opened)
                opened.append(wrapper)
                return wrapper

            argv = [str(SCRIPT), "--timeout", "2", "--stdout", str(root / "out"),
                    "--stderr", str(root / "err"), "--", sys.executable, "-c", "print('complete')"]
            errors = io.StringIO()
            with mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(bounded.Path, "open", autospec=True, side_effect=open_evidence), \
                    contextlib.redirect_stderr(errors):
                result = bounded.main()
            self.assertEqual(result, 125, errors.getvalue())
            self.assertIn("evidence finalization failed after command exit 0", errors.getvalue())
            self.assertTrue(all(wrapper.handle.closed for wrapper in opened))

    @unittest.skipUnless(os.name == "posix", "POSIX signal behavior required")
    def test_sigterm_stops_owned_process_group_and_keeps_uncertain_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            marker, late = root / "started", root / "late"
            command = ("import pathlib,subprocess,sys,time;pathlib.Path(sys.argv[1]).touch();"
                       "subprocess.Popen([sys.executable,'-c','import pathlib,sys,time;time.sleep(.5);"
                       "pathlib.Path(sys.argv[1]).write_text(\"late\")',sys.argv[2]]);time.sleep(5)")
            runner = subprocess.Popen(
                [sys.executable, str(SCRIPT), "--timeout", "2", "--stdout", str(root / "out"),
                 "--stderr", str(root / "err"), "--", sys.executable, "-c", command, str(marker), str(late)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            end = time.monotonic() + 1
            while not marker.exists() and time.monotonic() < end:
                time.sleep(0.01)
            self.assertTrue(marker.exists())
            runner.send_signal(__import__("signal").SIGTERM)
            _, stderr = runner.communicate(timeout=2)
            self.assertEqual(runner.returncode, 125, stderr)
            self.assertIn("command interrupted after launch", stderr)
            time.sleep(0.6)
            self.assertFalse(late.exists())


if __name__ == "__main__":
    unittest.main()
