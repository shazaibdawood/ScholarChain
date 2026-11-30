"""Adversarial tests for local-only Phase 13 fixture reproduction.

All filesystem payloads used here are tiny synthetic test data. They do not
represent accepted Phase 13 inputs or prove that the real bundle can be built.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from pathlib import Path, PurePosixPath
import tempfile
import unittest
from unittest import mock

from scripts.phase13 import common, reproduction_fixtures as fixtures


class ReproductionFixtureTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).parent / "_local-fixtures")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_relative_rejects_traversal_and_nonportable_paths(self):
        """Drive and colon forms must be rejected on every host platform."""
        values = (
            "../escape", "a/../../escape", "/absolute", "\\rooted",
            "folder\\child", "C:/escape", "C:escape", "//server/share", "a:b",
        )
        for value in values:
            with self.subTest(value=value), self.assertRaises(common.Failure):
                fixtures._relative(value, "synthetic test path")

    def test_relative_accepts_portable_bundle_paths(self):
        for value in ("safe/file.json", "a-b/part_1.txt"):
            with self.subTest(value=value):
                self.assertEqual(fixtures._relative(value, "synthetic test path"), PurePosixPath(value))

    def test_public_cli_rejects_missing_or_unknown_arguments(self):
        cases = (
            [], ["--retained-root", "only-root"], ["--output", "only-output"],
            ["--retained-root", "r", "--output", "o", "--unknown"],
        )
        for argv in cases:
            with self.subTest(argv=argv), self.assertRaises(SystemExit) as caught:
                fixtures.main(argv)
            self.assertEqual(caught.exception.code, 2)

    def test_candidate_source_identity_preserves_future_candidate_and_content_binding(self):
        """Synthetic metadata only; candidate HEAD may postdate fixture acceptance."""
        candidate = self.root / "synthetic-candidate.json"
        candidate.write_text("{}", encoding="utf-8")
        identity = {
            "sourceCommit": "f" * 40,
            "candidateContentSha256": "2" * 64,
        }
        with mock.patch.object(common, "source_info", return_value=identity.copy()):
            result = fixtures._source_identity(candidate)
        self.assertEqual(result, identity)
        self.assertNotEqual(result["sourceCommit"], "1dffad321f2aa1203db198e044fcec7488bd2270")

    def test_candidate_source_identity_propagates_common_failure(self):
        candidate = self.root / "synthetic-candidate.json"
        candidate.write_text("{}", encoding="utf-8")
        failure = common.Failure("synthetic source binding failure", 7)
        with mock.patch.object(common, "source_info", side_effect=failure):
            with self.assertRaises(common.Failure) as caught:
                fixtures._source_identity(candidate)
        self.assertIs(caught.exception, failure)

    def test_candidate_source_identity_retains_content_binding(self):
        """Mock metadata only; commit and candidate content IDs remain distinct."""
        candidate = self.root / "synthetic-candidate.json"
        candidate.write_text("{}", encoding="utf-8")
        identity = {
            "sourceCommit": "1dffad321f2aa1203db198e044fcec7488bd2270",
            "candidateContentSha256": "2" * 64,
        }
        with mock.patch.object(common, "source_info", return_value=identity.copy()):
            result = fixtures._source_identity(candidate)
        self.assertEqual(result, identity)
        self.assertNotEqual(result["sourceCommit"], result["candidateContentSha256"])

    def test_wrong_synthetic_retained_bytes_fail_accepted_size_and_hash(self):
        payload = self.root / "synthetic-input.bin"
        payload.write_bytes(b"wrong synthetic bytes")
        with mock.patch.object(common, "_safe_path", side_effect=lambda path, **_: Path(path)):
            with self.assertRaises(common.Failure):
                fixtures._read_bounded(
                    payload, len(b"accepted synthetic bytes"),
                    fixtures._digest(b"accepted synthetic bytes"),
                    label="synthetic retained input",
                )

    def test_synthetic_prepared_destination_cannot_be_overwritten(self):
        """Exclusive creation preserves existing synthetic data."""
        target = self.root / "synthetic-output.bin"
        target.write_bytes(b"preserve synthetic original")
        with self.assertRaises(FileExistsError):
            with target.open("xb") as stream:
                stream.write(b"replacement")
        self.assertEqual(target.read_bytes(), b"preserve synthetic original")

    @staticmethod
    def _git_text_row(head, accepted, rule):
        import hashlib

        canonical = head.replace(b"\r\n", b"\n")
        blob_data = head if rule == "identity" else canonical
        blob = hashlib.sha1(b"blob " + str(len(blob_data)).encode() + b"\0" + blob_data).hexdigest()
        return {
            "canonicalBytes": len(canonical),
            "canonicalSha256": fixtures._digest(canonical),
            "headBytes": len(blob_data),
            "headSha256": fixtures._digest(blob_data),
            "baseGitBlobSha1": blob,
            "bytes": len(accepted),
            "sha256": fixtures._digest(accepted),
            "reproductionRule": rule,
        }

    def test_identity_rule_accepts_exact_raw_bytes_with_matching_git_blob(self):
        raw = b"synthetic\r\ntext\r\n"
        row = self._git_text_row(raw, raw, "identity")
        self.assertEqual(fixtures._prepare_git_text(raw, row), raw)

    def test_lf_head_normalizes_to_exact_accepted_crlf_bytes(self):
        head = b"synthetic\ntext\n"
        accepted = b"synthetic\r\ntext\r\n"
        row = self._git_text_row(head, accepted, "git-lf-to-accepted-crlf")
        self.assertEqual(fixtures._prepare_git_text(head, row), accepted)

    def test_lf_to_crlf_rule_also_accepts_raw_bytes_only_when_all_pins_match(self):
        head = b"synthetic\ntext\n"
        accepted = b"synthetic\r\ntext\r\n"
        row = self._git_text_row(head, accepted, "git-lf-to-accepted-crlf")
        self.assertEqual(fixtures._prepare_git_text(accepted, row), accepted)

    def test_git_text_binding_rejects_wrong_canonical_raw_head_and_blob_pins(self):
        head = b"synthetic\ntext\n"
        accepted = b"synthetic\r\ntext\r\n"
        good = self._git_text_row(head, accepted, "git-lf-to-accepted-crlf")
        mutations = (
            ("canonical", {"canonicalSha256": "0" * 64}),
            ("raw", {"sha256": "0" * 64}),
            ("head", {"headSha256": "0" * 64}),
            ("blob", {"baseGitBlobSha1": "0" * 40}),
        )
        for label, change in mutations:
            with self.subTest(pin=label):
                row = {**good, **change}
                with self.assertRaises(common.Failure):
                    fixtures._prepare_git_text(head, row)

    def test_identity_rule_rejects_mismatched_raw_and_blob_pins(self):
        raw = b"synthetic\r\ntext\r\n"
        good = self._git_text_row(raw, raw, "identity")
        for key, value in (("sha256", "0" * 64), ("baseGitBlobSha1", "0" * 40)):
            with self.subTest(pin=key):
                with self.assertRaises(common.Failure):
                    fixtures._prepare_git_text(raw, {**good, key: value})

    @staticmethod
    def _synthetic_acquired_inventory():
        spec = {
            "runId": "synthetic-run-17",
            "files": [
                {"path": "z/result.json", "bytes": 23, "sha256": "b" * 64},
                {"path": "a/input.json", "bytes": 11, "sha256": "a" * 64},
            ],
        }
        parsed = {
            "bindingFileSha256": "c" * 64,
            "runs": [
                {
                    "run": "acquired-connected",
                    "runId": "synthetic-run-17",
                    "files": [
                        {
                            **deepcopy(spec["files"][0]),
                            "absolutePath": "/synthetic/archive/z/result.json",
                            "actualSha": "b" * 64,
                            "matches": True,
                        },
                        {
                            **deepcopy(spec["files"][1]),
                            "absolutePath": "/synthetic/archive/a/input.json",
                            "actualSha": "a" * 64,
                            "matches": True,
                        },
                    ],
                },
                {"run": "other-synthetic-run", "runId": "synthetic-run-16", "files": []},
            ],
        }
        return parsed, spec

    def test_acquired_inventory_selects_matching_run_and_projects_archived_rows(self):
        parsed, spec = self._synthetic_acquired_inventory()
        before = deepcopy(parsed)
        result = fixtures._acquired_inventory_rows(parsed, spec)
        self.assertEqual(result, sorted(spec["files"], key=lambda row: row["path"]))
        self.assertEqual(parsed, before)
        self.assertTrue(all(set(row) == {"path", "bytes", "sha256"} for row in result))

    def test_acquired_inventory_rejects_duplicate_selected_run_and_duplicate_paths(self):
        parsed, spec = self._synthetic_acquired_inventory()
        parsed["runs"].append(deepcopy(parsed["runs"][0]))
        with self.assertRaises(common.Failure):
            fixtures._acquired_inventory_rows(parsed, spec)

        parsed, spec = self._synthetic_acquired_inventory()
        parsed["runs"][0]["files"].append(deepcopy(parsed["runs"][0]["files"][0]))
        with self.assertRaises(common.Failure):
            fixtures._acquired_inventory_rows(parsed, spec)

    def test_acquired_inventory_rejects_missing_or_wrong_run_identity(self):
        parsed, spec = self._synthetic_acquired_inventory()
        parsed["runs"] = [row for row in parsed["runs"] if row["run"] != "acquired-connected"]
        with self.assertRaises(common.Failure):
            fixtures._acquired_inventory_rows(parsed, spec)

        parsed, spec = self._synthetic_acquired_inventory()
        parsed["runs"][0]["runId"] = "wrong-synthetic-run-id"
        with self.assertRaises(common.Failure):
            fixtures._acquired_inventory_rows(parsed, spec)

    def test_acquired_inventory_rejects_refused_row_and_spec_checksum_mismatch(self):
        parsed, spec = self._synthetic_acquired_inventory()
        parsed["runs"][0]["files"][0]["matches"] = False
        with self.assertRaises(common.Failure):
            fixtures._acquired_inventory_rows(parsed, spec)

        parsed, spec = self._synthetic_acquired_inventory()
        spec["files"][0]["sha256"] = "0" * 64
        with self.assertRaises(common.Failure):
            fixtures._acquired_inventory_rows(parsed, spec)


if __name__ == "__main__":
    unittest.main()
