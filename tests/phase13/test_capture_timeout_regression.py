"""Regression for preserving already-flushed output when a child times out.

The child and marker are synthetic; this test uses no network or cloud commands.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.phase13 import common


class TimeoutOutputRetentionTests(unittest.TestCase):
    def test_timeout_retains_both_flushed_streams_and_reaps_child(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as tmp:
            root = Path(tmp)
            marker = root / "child-ready.json"
            out = root / "logs"
            child = textwrap.dedent("""\
                import json, os, pathlib, sys, time
                sys.stdout.buffer.write(b'stdout-flushed-before-timeout\\n')
                sys.stdout.flush()
                sys.stderr.buffer.write(b'stderr-flushed-before-timeout\\n')
                sys.stderr.flush()
                pathlib.Path(sys.argv[1]).write_text(json.dumps({'pid': os.getpid(), 'ready': True}), encoding='utf-8')
                time.sleep(30)
            """)
            with self.assertRaises(common.Failure) as caught:
                common.run([sys.executable, "-B", "-c", child, str(marker)], out, "partial", timeout=3)

            self.assertEqual(caught.exception.code, 4)
            self.assertTrue(marker.is_file(), "child must signal readiness only after both streams are flushed")
            child_pid = json.loads(marker.read_text(encoding="utf-8"))["pid"]
            self.assertEqual((out / "partial.stdout.log").read_bytes(), b"stdout-flushed-before-timeout\n")
            self.assertEqual((out / "partial.stderr.log").read_bytes(), b"stderr-flushed-before-timeout\n")
            self.assert_child_reaped(child_pid)

    def assert_child_reaped(self, pid):
        if os.name == "nt":
            import ctypes
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
            kernel32.OpenProcess.restype = ctypes.c_void_p
            kernel32.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_ulong]
            kernel32.WaitForSingleObject.restype = ctypes.c_ulong
            kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
            handle = kernel32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
            if not handle:
                self.assertEqual(ctypes.get_last_error(), 87, "process query failed for a reason other than an absent PID")
                return
            try:
                self.assertEqual(kernel32.WaitForSingleObject(handle, 0), 0,
                                 "timed-out child process handle is not signaled")
            finally:
                kernel32.CloseHandle(handle)
        else:
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)


if __name__ == "__main__":
    unittest.main()



