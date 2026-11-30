"""Offline safety regressions for Phase 12 policy input selection."""

from __future__ import annotations

import hashlib
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest import mock


REPO = Path(__file__).resolve().parents[2]
RUNNER = REPO / "scripts" / "phase12" / "offline-checks.py"
SPEC = importlib.util.spec_from_file_location("phase12_offline_policy", RUNNER)
offline = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(offline)


class OfflinePolicyInputTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="offline-policy-inputs-")
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        self.tests = self.base / "source" / "tests" / "phase12"
        self.tests.mkdir(parents=True)
        self.policy = self.base / "source" / "tests" / "aws_integration" / offline.POLICY_TEST_DIR
        self.test_file = self.policy / offline.POLICY_TEST_NAME
        self.fixture = self.policy / "fixtures" / offline.POLICY_FIXTURE_NAME

    def write_pair(self):
        self.test_file.parent.mkdir(parents=True, exist_ok=True)
        self.fixture.parent.mkdir(parents=True, exist_ok=True)
        self.test_file.write_text('mock_provider "aws" {}\n', encoding="utf-8")
        self.fixture.write_text('{"verification":true}\n', encoding="utf-8")

    def selected(self):
        with mock.patch.object(offline, "TEST_SOURCE", self.tests):
            return offline.policy_test_inputs()

    def test_absent_policy_sibling_is_optional(self):
        self.assertIsNone(self.selected())

    def test_exact_pair_is_selected_and_both_hashes_are_bound_as_inputs(self):
        self.write_pair()
        with mock.patch.object(offline, "TEST_SOURCE", self.tests):
            self.assertEqual(offline.policy_test_inputs(), (self.test_file, self.fixture))
            # Verify the selected files' content digests are independently observable.
            hashes = {path.name: offline.sha(path) for path in offline.policy_test_inputs()}
        self.assertEqual(hashes[offline.POLICY_TEST_NAME], hashlib.sha256(self.test_file.read_bytes()).hexdigest())
        self.assertEqual(hashes[offline.POLICY_FIXTURE_NAME], hashlib.sha256(self.fixture.read_bytes()).hexdigest())

    def test_missing_member_fails_closed(self):
        for missing in ("test", "fixture"):
            with self.subTest(missing=missing):
                if self.policy.exists():
                    import shutil
                    shutil.rmtree(self.policy)
                self.write_pair()
                (self.test_file if missing == "test" else self.fixture).unlink()
                with self.assertRaises(SystemExit):
                    self.selected()

    def test_oversized_fixture_fails_closed(self):
        self.write_pair()
        self.fixture.write_bytes(b"x" * (offline.POLICY_FIXTURE_LIMIT + 1))
        with self.assertRaises(SystemExit):
            self.selected()

    def test_symlink_input_fails_closed_when_supported(self):
        self.write_pair()
        target = self.base / "outside.json"
        target.write_text("{}", encoding="utf-8")
        self.fixture.unlink()
        try:
            self.fixture.symlink_to(target)
        except (NotImplementedError, OSError) as exc:
            self.skipTest(f"symlink creation unsupported: {exc}")
        with self.assertRaises(SystemExit):
            self.selected()

    def test_nonregular_input_fails_closed(self):
        self.test_file.parent.mkdir(parents=True, exist_ok=True)
        self.fixture.parent.mkdir(parents=True, exist_ok=True)
        self.test_file.mkdir()
        self.fixture.write_text("{}", encoding="utf-8")
        with self.assertRaises(SystemExit):
            self.selected()


if __name__ == "__main__":
    unittest.main()
