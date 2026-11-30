"""Regression coverage for preserving bounded child exit statuses.

All children are short local Python fixtures with synthetic output. No cloud,
Docker, credentials, or application workload is involved.
"""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent / "_local-fixtures"
sys.path.insert(0, str(ROOT))

from scripts.phase13 import common


class ChildExitStatusRegressionTests(unittest.TestCase):
    def setUp(self):
        FIXTURES.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=FIXTURES)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_failure_retains_exact_child_status_and_bounded_logs(self):
        marker = "synthetic child fixture"
        for status in (7, 126, 127, 255):
            with self.subTest(status=status):
                out = self.root / f"logs-{status}"
                child = f"import sys; print({marker!r}); print({marker!r}, file=sys.stderr); raise SystemExit({status})"
                with self.assertRaises(common.Failure) as caught:
                    common.run([sys.executable, "-c", child], out, "child", timeout=5)
                self.assertEqual(caught.exception.code, status)
                stdout = (out / "child.stdout.log").read_text(encoding="utf-8")
                stderr = (out / "child.stderr.log").read_text(encoding="utf-8")
                self.assertIn(marker, stdout)
                self.assertIn(marker, stderr)
                self.assertLessEqual((out / "child.stdout.log").stat().st_size, common.MAX_LOG)
                self.assertLessEqual((out / "child.stderr.log").stat().st_size, common.MAX_LOG)

    def test_cli_wrapper_propagates_each_child_status(self):
        for status in (7, 126, 127, 255):
            with self.subTest(status=status):
                out = self.root / f"cli-{status}"
                wrapper = (
                    "import sys\n"
                    "from scripts.phase13 import common\n"
                    "try:\n"
                    f"    common.run([sys.executable, '-c', 'print(\\\"synthetic child fixture\\\"); raise SystemExit({status})'], "
                    "sys.argv[1], 'child', timeout=5)\n"
                    "except common.Failure as exc:\n"
                    "    raise SystemExit(exc.code)\n"
                )
                result = subprocess.run(
                    [sys.executable, "-B", "-c", wrapper, str(out)], cwd=ROOT,
                    capture_output=True, timeout=10, check=False,
                )
                self.assertEqual(result.returncode, status, result.stderr.decode(errors="replace"))
                self.assertIn("synthetic child fixture", (out / "child.stdout.log").read_text(encoding="utf-8"))
                self.assertTrue((out / "child.stderr.log").is_file())


if __name__ == "__main__":
    unittest.main(verbosity=2)
