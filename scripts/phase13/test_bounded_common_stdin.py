"""Small bounded stdin path used only by the local image worker smoke."""
from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import time
import unittest

from scripts.phase13 import common


class BoundedChildStdinTests(unittest.TestCase):
    def test_child_receives_bounded_bytes_and_receipt_omits_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            result = common.run([sys.executable, "-c", "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read())"],
                                out, "stdin-child", timeout=10, input_data=b"synthetic bounded request")
            self.assertEqual((out / "stdin-child.stdout.log").read_bytes(), b"synthetic bounded request")
            self.assertEqual(result["exitCode"], 0)
            self.assertNotIn("input", result)

    def test_oversized_or_nonbyte_stdin_is_rejected_before_child_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            with self.assertRaises(common.Failure):
                common.run([sys.executable, "-c", "pass"], out, "too-large", input_data=b"x" * (64 * 1024 + 1))
            with self.assertRaises(common.Failure):
                common.run([sys.executable, "-c", "pass"], out, "not-bytes", input_data="text")

    def test_deadline_still_applies_after_child_closes_both_output_streams(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            code = "import os,time; os.close(1); os.close(2); time.sleep(5)"
            started = time.monotonic()
            with self.assertRaises(common.Failure) as caught:
                common.run([sys.executable, "-c", code], out, "closed-streams-hang", timeout=0.25)
            self.assertEqual(caught.exception.code, 4)
            self.assertLess(time.monotonic() - started, 4)

    def test_nonreading_stdin_child_is_terminated_at_deadline(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            code = "import os,time; os.close(1); os.close(2); time.sleep(5)"
            started = time.monotonic()
            with self.assertRaises(common.Failure) as caught:
                common.run([sys.executable, "-c", code], out, "stdin-blocked-child", timeout=0.25,
                           input_data=b"x" * (64 * 1024))
            self.assertEqual(caught.exception.code, 4)
            self.assertLess(time.monotonic() - started, 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
