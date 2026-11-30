"""Adversarial type checks for staged input manifest counts."""
from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path


REPOSITORY = Path(__file__).resolve().parents[2]
STAGER_PATH = REPOSITORY / "scripts/phase6/emr/stage_artifacts.py"


class StagingCountTypesAdversarialTests(unittest.TestCase):
    def make_fixture(self, root: Path):
        source_root = root / "source"
        source_root.mkdir()
        contents = {"one.jsonl": b"0", "empty.jsonl": b""}
        files = []
        for name, data in contents.items():
            source = source_root / name
            source.write_bytes(data)
            files.append(
                {
                    "path": name,
                    "bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "rows": 1 if data else 0,
                }
            )
        manifest_path = root / "input-manifest.json"
        manifest_path.write_text(json.dumps({"files": files}), encoding="utf-8")
        return source_root, manifest_path, files

    def test_accepts_exact_non_boolean_zero_and_one_counts(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location("stage_artifacts", STAGER_PATH)
        self.assertIsNotNone(spec)
        self.assertIsNotNone(spec.loader)
        stager = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stager)

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source_root, manifest_path, _ = self.make_fixture(root)
            result = stager.verify_input_manifest(
                manifest_path, source_root, max_bytes=1, max_records=1
            )

        self.assertEqual(result["totalBytes"], 1)
        self.assertEqual(result["totalRecords"], 1)
        self.assertEqual(
            [(item["bytes"], item["rows"]) for item in result["files"]],
            [(1, 1), (0, 0)],
        )

    def test_rejects_boolean_counts_without_creating_stage_artifacts(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location("stage_artifacts", STAGER_PATH)
        self.assertIsNotNone(spec)
        self.assertIsNotNone(spec.loader)
        stager = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(stager)

        cases = (
            ("bytes", "one.jsonl", True, 1),
            ("bytes", "empty.jsonl", False, 0),
            ("rows", "one.jsonl", True, 1),
            ("rows", "empty.jsonl", False, 0),
        )
        for field, path, boolean_value, paired_integer in cases:
            with self.subTest(field=field, path=path, value=boolean_value):
                with tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    source_root, manifest_path, files = self.make_fixture(root)
                    target = next(item for item in files if item["path"] == path)
                    target[field] = boolean_value
                    manifest_path.write_text(
                        json.dumps({"files": files}), encoding="utf-8"
                    )

                    with self.assertRaisesRegex(
                        SystemExit, "invalid input manifest record"
                    ):
                        stager.verify_input_manifest(
                            manifest_path, source_root, max_bytes=1, max_records=1
                        )

                    self.assertEqual(boolean_value, bool(paired_integer))
                    self.assertFalse((root / "stage").exists())
                    self.assertFalse((root / "bundle").exists())
                    self.assertFalse((root / "config").exists())
                    self.assertFalse((root / "deployment-manifest.json").exists())
                    self.assertFalse((root / "plan.json").exists())


if __name__ == "__main__":
    unittest.main()
