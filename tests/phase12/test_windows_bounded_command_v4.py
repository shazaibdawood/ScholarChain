"""Synthetic native-Windows process/environment regression for the V4 adapter."""
import json
import importlib.util
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


HERE = Path(__file__).resolve().parents[2]
BOUNDED = HERE / "scripts" / "phase12" / "bounded-command.py"
PYTHON = Path(r"C:\Program Files\Python314\python.exe")


@unittest.skipUnless(os.name == "nt", "native Windows Job Object contract")
class WindowsBoundedCommandV4(unittest.TestCase):
    def run_bounded(self, root, name, timeout, command, cap=65536):
        out, err = root / (name + ".out"), root / (name + ".err")
        result = subprocess.run([str(PYTHON), str(BOUNDED), "--timeout", str(timeout),
                                 "--max-output-bytes", str(cap), "--stdout", str(out),
                                 "--stderr", str(err), "--", *command],
                                capture_output=True, text=True, timeout=timeout + 15, check=False)
        return result, out, err

    def test_clean_env_uses_pinned_windows_profile_home_and_tool_paths(self):
        with tempfile.TemporaryDirectory(prefix="sc-v4-win-env-") as temp:
            root = Path(temp)
            code = ("import json,os; print(json.dumps({k:os.environ.get(k) for k in "
                    "('HOME','USERPROFILE','HOMEDRIVE','HOMEPATH','APPDATA','LOCALAPPDATA','SystemRoot','PATH')}))")
            result, out, _ = self.run_bounded(root, "env", 10,
                ["env", "-i", "PATH=/ignored/msys/path", "HOME=/ignored/home", str(PYTHON), "-c", code])
            self.assertEqual(0, result.returncode, result.stderr)
            observed = json.loads(out.read_text(encoding="utf-8"))
            expected_profile = os.environ.get("USERPROFILE")
            self.assertTrue(expected_profile, "native Windows profile must be inherited from the host context")
            self.assertEqual(expected_profile, observed["USERPROFILE"])
            self.assertEqual(expected_profile, observed["HOME"])
            self.assertNotEqual(r"/ignored/home", observed["HOME"])
            self.assertTrue(observed["HOMEDRIVE"] and observed["HOMEPATH"])
            self.assertIn(r"C:\Program Files\Python314", observed["PATH"])
            self.assertIn(r"C:\Users\shaza\Tools\Terraform\1.17.0", observed["PATH"])

    def test_timeout_terminates_synthetic_descendant_in_same_windows_job(self):
        with tempfile.TemporaryDirectory(prefix="sc-v4-win-tree-") as temp:
            root = Path(temp)
            child = root / "spawn.py"
            child.write_text("import subprocess,sys,time\np=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'])\nprint(p.pid,flush=True)\ntime.sleep(60)\n", encoding="utf-8")
            result, out, _ = self.run_bounded(root, "timeout", 3, [str(PYTHON), str(child)])
            self.assertEqual(124, result.returncode, result.stderr)
            pid = int(out.read_text(encoding="utf-8").strip())
            import ctypes
            kernel = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
            kernel.OpenProcess.restype = ctypes.c_void_p
            handle = kernel.OpenProcess(0x1000, 0, pid)
            if handle:
                kernel.CloseHandle(handle)
            self.assertFalse(handle, "descendant process survived Job Object termination")

    def test_unapproved_native_executable_is_denied_before_child_boundary(self):
        with tempfile.TemporaryDirectory(prefix="sc-v4-win-deny-") as temp:
            root = Path(temp)
            result, out, err = self.run_bounded(root, "deny", 5, ["cmd.exe", "/c", "exit 0"])
            self.assertEqual(125, result.returncode)
            self.assertIn("allowlist", result.stderr)
            self.assertFalse(out.exists())
            self.assertFalse(err.exists())

    def test_aggregate_output_cap_terminates_bounded_job(self):
        with tempfile.TemporaryDirectory(prefix="sc-v4-win-cap-") as temp:
            root = Path(temp)
            result, out, _ = self.run_bounded(root, "cap", 10,
                [str(PYTHON), "-c", "print('x'*50000)"], cap=1024)
            self.assertEqual(125, result.returncode, result.stderr)
            self.assertLessEqual(out.stat().st_size, 1024)

    def test_runtime_context_binding_mismatch_stops_before_child_launch(self):
        with tempfile.TemporaryDirectory(prefix="sc-v4-win-helper-") as temp:
            root = Path(temp)
            scripts = root / "scripts" / "phase12"
            scripts.mkdir(parents=True)
            (scripts / "bounded-command.py").write_bytes(BOUNDED.read_bytes())
            (scripts / "windows-plan.py").write_bytes((HERE / "scripts" / "phase12" / "windows-plan.py").read_bytes())
            altered = (HERE / "scripts" / "phase12" / "windows-runtime-context.py").read_bytes() + b"\n"
            (scripts / "windows-runtime-context.py").write_bytes(altered)
            out, err = root / "mismatch.out", root / "mismatch.err"
            result = subprocess.run([str(PYTHON), str(scripts / "bounded-command.py"), "--timeout", "5",
                                     "--stdout", str(out), "--stderr", str(err), "--", str(PYTHON), "-c", "raise SystemExit(0)"],
                                    capture_output=True, text=True, timeout=15, check=False)
            self.assertEqual(125, result.returncode)
            self.assertIn("pinned Windows runtime context changed", result.stderr)
            self.assertFalse(out.exists())
            self.assertFalse(err.exists())

    def test_job_assignment_failure_terminates_and_reaps_unassigned_suspended_child(self):
        import ctypes
        import time
        from contextlib import redirect_stderr
        from io import StringIO

        spec = importlib.util.spec_from_file_location("phase12_bounded_command_v5_test", BOUNDED)
        bounded = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(bounded)

        class ApiFunction:
            def __init__(self, result):
                self.result = result
                self.argtypes = None
                self.restype = None
                self.calls = 0
            def __call__(self, *args):
                self.calls += 1
                return self.result(*args) if callable(self.result) else self.result

        class FakeKernel:
            def __init__(self):
                self.CreateJobObjectW = ApiFunction(123)
                self.SetInformationJobObject = ApiFunction(1)
                self.AssignProcessToJobObject = ApiFunction(0)
                self.TerminateJobObject = ApiFunction(1)
                self.TerminateProcess = ApiFunction(1)
                self.WaitForSingleObject = ApiFunction(0)
                self.CloseHandle = ApiFunction(1)

        with tempfile.TemporaryDirectory(prefix="sc-v5-assign-fail-") as temp:
            root = Path(temp)
            marker = root / "resumed.marker"
            stdout_path, stderr_path = root / "child.out", root / "child.err"
            child_rows = []
            child_flags = []
            original_popen = subprocess.Popen

            def retain_child(*args, **kwargs):
                child_flags.append(kwargs.get("creationflags", 0))
                child = original_popen(*args, **kwargs)
                child_rows.append(child)
                return child

            kernel = FakeKernel()
            stderr = StringIO()
            command = [str(PYTHON), "-c", f"import time; time.sleep(60); from pathlib import Path; Path({str(marker)!r}).write_text('resumed')"]
            with mock.patch.object(ctypes, "WinDLL", return_value=kernel), \
                    mock.patch.object(subprocess, "Popen", side_effect=retain_child), \
                    redirect_stderr(stderr):
                result = bounded._native_windows_run(command, stdout_path, stderr_path,
                    time.monotonic() + 10, 4096)

            self.assertEqual(125, result, stderr.getvalue())
            self.assertEqual(1, kernel.AssignProcessToJobObject.calls)
            self.assertEqual(0, kernel.TerminateJobObject.calls,
                             "job termination cannot prove cleanup of an unassigned child")
            self.assertEqual(1, len(child_rows))
            child = child_rows[0]
            self.assertIsNotNone(child.returncode, "unassigned suspended child was not reaped")
            self.assertIsNotNone(child.poll(), "unassigned suspended child remains live")
            self.assertTrue(child.stdout.closed)
            self.assertTrue(child.stderr.closed)
            self.assertFalse(marker.exists(), "suspended child was resumed before failure cleanup")
            self.assertTrue(stdout_path.is_file())
            self.assertTrue(stderr_path.is_file())
            self.assertEqual(b"", stdout_path.read_bytes())
            self.assertEqual(b"", stderr_path.read_bytes())
            self.assertEqual(1, len(child_flags))
            self.assertTrue(child_flags[0] & 0x00000004,
                            f"child must be created suspended (CREATE_SUSPENDED); got flags={child_flags[0]:#x}")

    def test_resume_failure_terminates_job_and_closes_child_pipes(self):
        import ctypes
        import time
        from contextlib import redirect_stderr
        from io import StringIO

        spec = importlib.util.spec_from_file_location("phase12_bounded_command_v6_resume_test", BOUNDED)
        bounded = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(bounded)

        class ApiFunction:
            def __init__(self, result):
                self.result = result
                self.argtypes = None
                self.restype = None
                self.calls = 0
            def __call__(self, *args):
                self.calls += 1
                return self.result(*args) if callable(self.result) else self.result

        child_rows = []
        child_flags = []
        original_popen = subprocess.Popen

        def retain_child(*args, **kwargs):
            child_flags.append(kwargs.get("creationflags", 0))
            child = original_popen(*args, **kwargs)
            child_rows.append(child)
            return child

        def terminate_owned_child(*_args):
            if child_rows and child_rows[0].poll() is None:
                child_rows[0].kill()
                child_rows[0].wait(timeout=5)
            return 1

        class FakeKernel:
            def __init__(self):
                self.CreateJobObjectW = ApiFunction(123)
                self.SetInformationJobObject = ApiFunction(1)
                self.AssignProcessToJobObject = ApiFunction(1)
                self.TerminateJobObject = ApiFunction(terminate_owned_child)
                self.TerminateProcess = ApiFunction(1)
                self.WaitForSingleObject = ApiFunction(0)
                self.CloseHandle = ApiFunction(1)

        kernel = FakeKernel()
        ntdll = type("FakeNtDll", (), {"NtResumeProcess": ApiFunction(-1)})()
        stderr = StringIO()
        with tempfile.TemporaryDirectory(prefix="sc-v6-resume-fail-") as temp:
            root = Path(temp)
            marker = root / "resumed.marker"
            stdout_path, stderr_path = root / "child.out", root / "child.err"
            command = [str(PYTHON), "-c", f"import time; time.sleep(60); from pathlib import Path; Path({str(marker)!r}).write_text('resumed')"]

            def fake_windll(name, **_kwargs):
                return kernel if name == "kernel32" else ntdll

            with mock.patch.object(ctypes, "WinDLL", side_effect=fake_windll), \
                    mock.patch.object(subprocess, "Popen", side_effect=retain_child), \
                    redirect_stderr(stderr):
                result = bounded._native_windows_run(command, stdout_path, stderr_path,
                    time.monotonic() + 10, 4096)

            self.assertEqual(125, result, stderr.getvalue())
            self.assertEqual(1, kernel.AssignProcessToJobObject.calls)
            self.assertEqual(1, ntdll.NtResumeProcess.calls)
            self.assertGreaterEqual(kernel.TerminateJobObject.calls, 1)
            self.assertEqual(1, len(child_rows))
            child = child_rows[0]
            self.assertEqual(1, len(child_flags))
            self.assertTrue(child_flags[0] & 0x00000004,
                            f"child must be created suspended; got flags={child_flags[0]:#x}")
            self.assertIsNotNone(child.returncode, "job child was not reaped after resume failure")
            self.assertIsNotNone(child.poll(), "job child remains live after resume failure")
            self.assertTrue(child.stdout.closed)
            self.assertTrue(child.stderr.closed)
            self.assertFalse(marker.exists(), "child marker shows resume after injected resume failure")
            self.assertTrue(stdout_path.is_file())
            self.assertTrue(stderr_path.is_file())
            self.assertEqual(b"", stdout_path.read_bytes())
            self.assertEqual(b"", stderr_path.read_bytes())

    def test_resume_failure_reports_uncertain_when_job_termination_fails_but_reaps_owned_child(self):
        import ctypes
        import time
        from contextlib import redirect_stderr
        from io import StringIO

        spec = importlib.util.spec_from_file_location("phase12_bounded_command_v7_job_failure_test", BOUNDED)
        bounded = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(bounded)

        class ApiFunction:
            def __init__(self, result):
                self.result = result
                self.argtypes = None
                self.restype = None
                self.calls = 0
            def __call__(self, *args):
                self.calls += 1
                return self.result(*args) if callable(self.result) else self.result

        child_rows = []
        child_flags = []
        original_popen = subprocess.Popen

        def retain_child(*args, **kwargs):
            child_flags.append(kwargs.get("creationflags", 0))
            child = original_popen(*args, **kwargs)
            child_rows.append(child)
            return child

        class FakeKernel:
            def __init__(self):
                self.CreateJobObjectW = ApiFunction(123)
                self.SetInformationJobObject = ApiFunction(1)
                self.AssignProcessToJobObject = ApiFunction(1)
                self.TerminateJobObject = ApiFunction(0)
                self.TerminateProcess = ApiFunction(1)
                self.WaitForSingleObject = ApiFunction(0)
                self.CloseHandle = ApiFunction(1)

        kernel = FakeKernel()
        ntdll = type("FakeNtDll", (), {"NtResumeProcess": ApiFunction(-1)})()
        stderr = StringIO()
        with tempfile.TemporaryDirectory(prefix="sc-v7-job-fail-") as temp:
            root = Path(temp)
            marker = root / "resumed.marker"
            stdout_path, stderr_path = root / "child.out", root / "child.err"
            command = [str(PYTHON), "-c", f"import time; time.sleep(60); from pathlib import Path; Path({str(marker)!r}).write_text('resumed')"]

            def fake_windll(name, **_kwargs):
                return kernel if name == "kernel32" else ntdll

            started = time.monotonic()
            with mock.patch.object(ctypes, "WinDLL", side_effect=fake_windll), \
                    mock.patch.object(subprocess, "Popen", side_effect=retain_child), \
                    redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                bounded._native_windows_run(command, stdout_path, stderr_path,
                    time.monotonic() + 10, 4096)
            elapsed = time.monotonic() - started

            self.assertEqual(125, raised.exception.code)
            self.assertIn("cleanup UNCERTAIN", stderr.getvalue())
            self.assertIn("job termination failed", stderr.getvalue())
            self.assertEqual(1, kernel.AssignProcessToJobObject.calls)
            self.assertEqual(1, kernel.TerminateJobObject.calls)
            self.assertEqual(1, kernel.CloseHandle.calls)
            self.assertLess(elapsed, 5.0, f"cleanup exceeded its local bound: {elapsed:.3f}s")
            self.assertEqual(1, len(child_rows))
            child = child_rows[0]
            self.assertEqual(1, len(child_flags))
            self.assertTrue(child_flags[0] & 0x00000004,
                            f"child must be created suspended; got flags={child_flags[0]:#x}")
            self.assertIsNotNone(child.returncode, "direct owned-process fallback did not reap child")
            self.assertIsNotNone(child.poll(), "owned synthetic child remains live")
            self.assertTrue(child.stdout.closed)
            self.assertTrue(child.stderr.closed)
            self.assertFalse(marker.exists(), "child marker shows it ran despite resume failure")
            self.assertTrue(stdout_path.is_file())
            self.assertTrue(stderr_path.is_file())
            self.assertEqual(b"", stdout_path.read_bytes())
            self.assertEqual(b"", stderr_path.read_bytes())


if __name__ == "__main__":
    unittest.main()
