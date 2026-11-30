"""Adversarial tests for credential-shaped child output and argument receipts.

Every value here is synthetic. The child reads its synthetic fixture from a
temporary file; credential-shaped bytes are never supplied in process argv.
"""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent / "_local-fixtures"
sys.path.insert(0, str(ROOT))

from scripts.phase13 import common


class ChildOutputWithholdingTests(unittest.TestCase):
    def setUp(self):
        FIXTURES.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=FIXTURES)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def run_output_child(self, status, output_dir):
        fixture_value = "SYNTHETIC_AWS_SECRET_ACCESS_KEY=synthetic-fixture-only-7f31"
        fixture = self.root / f"fixture-{status}.txt"
        fixture.write_text(fixture_value + "\n", encoding="utf-8")
        child = (
            "from pathlib import Path; import sys; "
            "value=Path(sys.argv[1]).read_text(encoding='utf-8').strip(); "
            "print('synthetic-safe-marker'); print(value); "
            "print('synthetic-safe-marker', file=sys.stderr); "
            "print(value, file=sys.stderr); "
            f"raise SystemExit({status})"
        )
        return fixture_value, fixture, [sys.executable, "-c", child, str(fixture)], output_dir

    def assert_fixture_withheld(self, output_dir, fixture_value, streams=("stdout", "stderr")):
        for stream in streams:
            name = f"child.{stream}.log"
            content = (output_dir / name).read_text(encoding="utf-8")
            self.assertIn("[WITHHELD: known credential-shaped child output]", content)
            self.assertNotIn("synthetic-safe-marker", content)
            self.assertNotIn(fixture_value, content)

    def test_zero_status_sensitive_output_is_withheld_and_reports_persistence_failure(self):
        out = self.root / "zero-logs"
        value, _, argv, out = self.run_output_child(0, out)
        with self.assertRaises(common.Failure) as caught:
            common.run(argv, out, "child", timeout=5)
        self.assertEqual(caught.exception.code, 5)
        self.assertEqual(getattr(caught.exception, "raw_exit_status", None), 0)
        self.assert_fixture_withheld(out, value)

    def test_nonzero_status_survives_sensitive_output_withholding_and_cleanup(self):
        out = self.root / "seven-logs"
        value, fixture, argv, out = self.run_output_child(7, out)
        with self.assertRaises(common.Failure) as caught:
            common.run(argv, out, "child", timeout=5)
        self.assertEqual(caught.exception.code, 7)
        self.assertEqual(caught.exception.raw_exit_status, 7)
        self.assert_fixture_withheld(out, value)
        self.assertTrue(fixture.exists())

    def test_public_output_and_receipt_stream_hashes_remain_exact(self):
        out = self.root / "public-logs"
        public_stdout = b"synthetic public stdout\n"
        public_stderr = b"synthetic public stderr\n"
        child = (
            "import sys; sys.stdout.buffer.write(" + repr(public_stdout) + "); "
            "sys.stderr.buffer.write(" + repr(public_stderr) + ")"
        )
        result = common.run([sys.executable, "-c", child], out, "child", timeout=5)
        self.assertEqual((out / "child.stdout.log").read_bytes(), public_stdout)
        self.assertEqual((out / "child.stderr.log").read_bytes(), public_stderr)
        self.assertEqual(result["stdout"]["bytes"], len(public_stdout))
        self.assertEqual(result["stdout"]["sha256"], hashlib.sha256(public_stdout).hexdigest())
        self.assertFalse(result["stdout"]["withheld"])
        self.assertEqual(result["stderr"]["bytes"], len(public_stderr))
        self.assertEqual(result["stderr"]["sha256"], hashlib.sha256(public_stderr).hexdigest())
        self.assertFalse(result["stderr"]["withheld"])

    def test_public_munit_title_is_not_mistaken_for_a_bearer_credential(self):
        title = "bearer authentication is injected, caller scoped, and fail closed"
        out = self.root / "public-title-logs"
        fixture = self.root / "public-title.txt"
        fixture.write_text(title + "\n", encoding="utf-8")
        child = (
            "from pathlib import Path; import sys; "
            "sys.stdout.buffer.write((Path(sys.argv[1]).read_text(encoding='utf-8').strip() + '\\n').encode('utf-8'))"
        )
        result = common.run([sys.executable, "-c", child, str(fixture)], out, "child", timeout=5)
        expected = (title + "\n").encode("utf-8")
        self.assertEqual((out / "child.stdout.log").read_bytes(), expected)
        self.assertEqual(result["stdout"]["sha256"], hashlib.sha256(expected).hexdigest())
        self.assertFalse(result["stdout"]["withheld"])

    def test_title_as_benign_python_argument_launches_and_receipt_redacts_it(self):
        title = "bearer authentication is injected, caller scoped, and fail closed"
        out = self.root / "public-title-argv-logs"
        child = "import sys; print(sys.argv[1])"
        argv = [sys.executable, "-c", child, title]
        result = common.run(argv, out, "child", timeout=5)
        self.assertEqual((out / "child.stdout.log").read_text(encoding="utf-8"), title + "\n")
        self.assertNotIn(title, json.dumps(result, sort_keys=True))
        self.assertEqual(result["argumentCount"], len(argv))
        self.assertEqual(
            result["argvSha256"],
            hashlib.sha256(json.dumps(argv, separators=(",", ":")).encode()).hexdigest(),
        )

    def test_bare_bearer_token_output_is_withheld(self):
        synthetic = "Bearer synthetic-fixture-only-7f31"
        fixture = self.root / "bare-bearer-fixture.txt"
        fixture.write_text(synthetic + "\n", encoding="utf-8")
        child = (
            "from pathlib import Path; import sys; "
            "print(Path(sys.argv[1]).read_text(encoding='utf-8').strip())"
        )
        out = self.root / "bare-bearer-logs"
        with self.assertRaises(common.Failure) as caught:
            common.run([sys.executable, "-c", child, str(fixture)], out, "child", timeout=5)
        self.assertEqual(caught.exception.code, 5)
        self.assertEqual(caught.exception.raw_exit_status, 0)
        self.assert_fixture_withheld(out, synthetic, streams=("stdout",))
        self.assertEqual((out / "child.stderr.log").read_bytes(), b"")

    def test_synthetic_authorization_bearer_output_is_withheld(self):
        synthetic = "Authorization: Bearer synthetic-fixture-only-7f31"
        fixture = self.root / "authorization-bearer-fixture.txt"
        fixture.write_text(synthetic + "\n", encoding="utf-8")
        child = (
            "from pathlib import Path; import sys; "
            "print(Path(sys.argv[1]).read_text(encoding='utf-8').strip())"
        )
        out = self.root / "authorization-bearer-logs"
        with self.assertRaises(common.Failure) as caught:
            common.run([sys.executable, "-c", child, str(fixture)], out, "child", timeout=5)
        self.assertEqual(caught.exception.code, 5)
        self.assertEqual(caught.exception.raw_exit_status, 0)
        self.assert_fixture_withheld(out, synthetic, streams=("stdout",))
        self.assertEqual((out / "child.stderr.log").read_bytes(), b"")

    def test_sensitive_argv_is_refused_before_spawn_and_receipts_hide_values(self):
        out = self.root / "argv-logs"
        with mock.patch.object(
            common.subprocess, "Popen", side_effect=AssertionError("Popen must not be called")
        ) as popen:
            with self.assertRaises(common.Failure):
                common.run([sys.executable, "--token", "SYNTHETIC_ARG_SECRET_VALUE"], out, "blocked")
            popen.assert_not_called()

        with mock.patch.object(
            common.subprocess, "Popen", side_effect=AssertionError("Popen must not be called")
        ) as popen:
            with self.assertRaises(common.Failure):
                common.run([sys.executable, "-c", "pass", "Bearer synthetic-token-7f31"], out, "bare-blocked")
            popen.assert_not_called()

        opaque = "synthetic-opaque-positional-value"
        result = common.run([sys.executable, "-c", "pass", opaque], out, "benign", timeout=5)
        argv = [sys.executable, "-c", "pass", opaque]
        receipt = json.dumps(result, sort_keys=True)
        self.assertNotIn(opaque, receipt)
        self.assertEqual(result["argumentCount"], len(argv))
        self.assertEqual(
            result["argvSha256"],
            hashlib.sha256(json.dumps(argv, separators=(",", ":")).encode()).hexdigest(),
        )
        self.assertEqual(result["safeArgv"][0], Path(argv[0]).name)
        self.assertTrue(all(value not in result["safeArgv"] for value in argv[1:]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
