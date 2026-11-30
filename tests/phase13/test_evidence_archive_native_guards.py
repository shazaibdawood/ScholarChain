"""Production archive path guards against real temporary filesystem links.

The only mocked boundary is candidate identity; common._safe_path and
evidence._ancestors remain the original production implementations.
"""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from scripts.phase13 import common, evidence


IDENTITY = {"sourceCommit": "a" * 40, "candidateContentSha256": "b" * 64}


class NativeArchiveGuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="phase13-native-archive-")
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        checkout = common.ROOT.resolve()
        self.assertNotIn(checkout, self.base.parents, "archive fixture must be outside the source checkout")
        self.assertNotIn(self.base, checkout.parents, "source checkout must be outside the archive fixture")
        self.source = self.base / "selected-evidence"
        self.source.mkdir()
        self.manifest = self.base / "archive-input.json"
        self.output = self.base / "archive-output"
        self.identity_patch = mock.patch.object(
            evidence, "_identity", return_value=(IDENTITY, "synthetic-candidate")
        )
        self.identity_patch.start()
        self.addCleanup(self.identity_patch.stop)

    def _write_manifest(self, relative_path="record.txt", data=b"synthetic archived record\n",
                        *, write_target=True):
        selected = self.source / relative_path
        selected.parent.mkdir(parents=True, exist_ok=True)
        if write_target:
            selected.write_bytes(data)
        row = {
            "path": relative_path,
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "kind": "synthetic-test-record",
        }
        self.manifest.write_text(json.dumps({
            "kind": "PHASE13_EVIDENCE_ARCHIVE",
            **IDENTITY,
            "files": [row],
            "missingOrDeferred": ["external collection not performed"],
        }), encoding="utf-8")
        return selected, data

    def _archive(self, output=None, source=None):
        args = type("ArchiveArgs", (), {
            "source": str(source or self.source),
            "manifest": str(self.manifest),
            "output": str(output or self.output),
            "candidate_manifest": None,
        })()
        evidence.archive(args)

    def _link_or_skip(self, link, target, *, directory=False):
        try:
            link.symlink_to(target, target_is_directory=directory)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"native symlink creation unavailable: {type(exc).__name__}")

    def test_original_archive_guards_reject_symlink_file_and_source_ancestor(self):
        outside = self.base / "outside-record.txt"
        outside.write_bytes(b"synthetic outside canary\n")
        linked = self.source / "linked-record.txt"
        self._link_or_skip(linked, outside)
        self._write_manifest("linked-record.txt", outside.read_bytes(), write_target=False)
        with self.assertRaises(common.Failure):
            self._archive()
        self.assertFalse(self.output.exists())
        self.assertEqual(outside.read_bytes(), b"synthetic outside canary\n")

        alias = self.base / "source-alias"
        self._link_or_skip(alias, self.source, directory=True)
        self.output = self.base / "source-ancestor-output"
        with self.assertRaises(common.Failure):
            self._archive(source=alias)
        self.assertFalse(self.output.exists())
        self.assertEqual(outside.read_bytes(), b"synthetic outside canary\n")

    def test_original_archive_guards_reject_symlink_output_ancestor(self):
        self._write_manifest()
        outside = self.base / "outside-output-parent"
        outside.mkdir()
        link = self.base / "output-parent-link"
        self._link_or_skip(link, outside, directory=True)
        output = link / "archive-output"
        with self.assertRaises(common.Failure):
            self._archive(output=output)
        self.assertFalse((outside / "archive-output").exists())

    def test_original_archive_guard_rejects_nested_output_and_preserves_existing_output(self):
        self._write_manifest()
        nested = self.source / "nested-output"
        with self.assertRaises(common.Failure):
            self._archive(output=nested)
        self.assertFalse(nested.exists())

        existing = self.base / "existing-output"
        existing.mkdir()
        marker = existing / "preserve.txt"
        marker.write_text("synthetic marker", encoding="utf-8")
        with self.assertRaises(common.Failure):
            self._archive(output=existing)
        self.assertEqual(marker.read_text(encoding="utf-8"), "synthetic marker")


if __name__ == "__main__":
    unittest.main(verbosity=2)
