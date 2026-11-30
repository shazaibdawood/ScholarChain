"""Adversarial coverage for the real Phase 5 review CSV helpers.

Run with Python's unittest and a locally cached Node executable available as
``node`` on PATH. No browser or spreadsheet application is involved.
"""

import json
import shutil
import subprocess
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
HELPERS = (
    ROOT / "datasets/phase5/review_ui_helpers.js",
    ROOT / "datasets/phase5/supplement-20261101/review_ui_helpers.js",
)
NODE = shutil.which("node")

HEADER = [
    "pair_id", "split", "category", "left_id", "right_id",
    "annotation_status", "human_choice", "human_rationale",
    "reviewer_identity", "reviewed_at",
]


def call_helper(helper, operation, rows):
    if NODE is None:
        raise RuntimeError("cached local Node executable 'node' is unavailable on PATH")
    program = r'''
const helper = require(process.argv[1]);
const input = JSON.parse(process.argv[2]);
try {
  if (process.argv[3] === "json") {
    process.stdout.write(JSON.stringify(JSON.parse(JSON.stringify(input))));
  } else {
    const csv = helper.encodeCSV(input);
    process.stdout.write(JSON.stringify({csv, rows: helper.parseCSV(csv)}));
  }
} catch (error) {
  process.stderr.write(String(error && error.message || error));
  process.exitCode = 3;
}
'''
    return subprocess.run(
        [NODE, "-e", program, str(helper), json.dumps(rows, ensure_ascii=False), operation],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=10,
        check=False,
    )


class ReviewCsvFormulaAdversarialTest(unittest.TestCase):
    def test_ordinary_csv_roundtrip_preserves_literal_cells_and_json_annotations(self):
        row = [
            "pair:2026-11-17:0001", "validation", "author-name", "left-001",
            "right-001", "reviewed", "same entity",
            'comma, quote " and line\nbreak; Unicode: Δ 李', "Reviewer One", "2026-11-17",
        ]
        original = [HEADER.copy(), row.copy()]
        for helper in HELPERS:
            with self.subTest(helper=helper.relative_to(ROOT).as_posix()):
                before = json.loads(json.dumps(original, ensure_ascii=False))
                result = call_helper(helper, "csv", original)
                self.assertEqual(result.returncode, 0, result.stderr)
                parsed = json.loads(result.stdout)["rows"]
                self.assertEqual(parsed, original)
                self.assertEqual(original, before)

                json_result = call_helper(helper, "json", original)
                self.assertEqual(json_result.returncode, 0, json_result.stderr)
                self.assertEqual(json.loads(json_result.stdout), original)
                self.assertEqual(original, before)

    def test_formula_leading_csv_annotations_fail_closed_and_json_stays_literal(self):
        dangerous = [
            "=1+1", "+SUM(A1:A2)", "-1+2", "@SUM(A1:A2)",
            " =1+1", "\t=1+1", "\r=1+1", "\n=1+1", "\x00=1+1",
            "\x01+1", "\x1f-1", "\x7f@SUM(A1:A2)",
        ]
        for helper in HELPERS:
            for value in dangerous:
                with self.subTest(helper=helper.relative_to(ROOT).as_posix(), value=repr(value)):
                    rows = [HEADER.copy(), [
                        "pair:2026-11-17:0001", "validation", "author-name",
                        "left-001", "right-001", "in progress", "", value,
                        "Reviewer One", "",
                    ]]
                    before = json.loads(json.dumps(rows, ensure_ascii=False))
                    result = call_helper(helper, "csv", rows)
                    self.assertNotEqual(result.returncode, 0, "dangerous CSV field was accepted")
                    message = result.stderr.lower()
                    self.assertTrue("csv" in message or "json" in message, result.stderr)
                    self.assertEqual(rows, before, "CSV rejection mutated annotation rows")

                    json_result = call_helper(helper, "json", rows)
                    self.assertEqual(json_result.returncode, 0, json_result.stderr)
                    self.assertEqual(json.loads(json_result.stdout), before)
                    self.assertEqual(rows, before)


if __name__ == "__main__":
    unittest.main()
