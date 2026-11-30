"""Additional synthetic adversarial checks for stable Phase 16 interfaces.

No fixture in this module represents a human judgment or experiment result.
"""
import contextlib
import csv
import hashlib
import importlib.util
import io
import json
import math
import sys
import tempfile
import unittest
from pathlib import Path

from experiments.phase16 import scorers


ROOT = Path(__file__).resolve().parents[2]
PACKET_TOOL_PATH = ROOT / "reports/experiments/phase16/human-packet/packet_tool.py"
SPEC = importlib.util.spec_from_file_location("phase16_packet_tool", PACKET_TOOL_PATH)
packet_tool = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(packet_tool)


class RetrievalAdversarial(unittest.TestCase):
    def test_graded_dcg_uses_exponential_gain_and_actual_ideal_at_k(self):
        q = {"id": "graded", "candidates": ["a", "b", "c"],
             "relevance": {"a": 1, "b": 3, "c": 0},
             "relevance_mode": "graded", "ranked": ["a", "b"]}
        got = scorers.score_retrieval([q], 2)["per_query"]["graded"]
        dcg = 1 + 7 / math.log2(3)
        idcg = 7 + 1 / math.log2(3)
        self.assertAlmostEqual(got["ndcg"], dcg / idcg)
        self.assertAlmostEqual(got["ndcg"], (1 / 7 + 1 / math.log2(3)) / (1 + 1 / (7 * math.log2(3))))

    def test_binary_conversion_and_duplicate_or_invalid_rank_are_unknown(self):
        q = {"id": "q", "candidates": ["a", "b"], "relevance": {"a": 1, "b": 0},
             "relevance_mode": "binary", "ranked": ["missing", "a"]}
        got = scorers.score_retrieval([q], 2)["per_query"]["q"]
        self.assertIsNone(got["precision_at_k"])
        self.assertIsNone(got["recall_at_k"])
        self.assertIsNone(got["ndcg"])
        for grades in ({"a": 2, "b": 0}, {"a": 0.5, "b": 0}):
            with self.subTest(grades=grades), self.assertRaises(ValueError):
                scorers.score_retrieval([{**q, "ranked": [], "relevance": grades}], 2)

    def test_pair_requires_all_explicit_equal_bindings_and_same_query_ids(self):
        bindings = dict(source="s", policy="p", dataset="d", model="m", label="l")
        leftq = {"id": "q1", "candidates": ["a"], "relevance": {"a": 1}, "ranked": ["a"]}
        left = scorers.score_retrieval([leftq], 1, bindings)
        for changed in (
            scorers.score_retrieval([{**leftq, "id": "q2"}], 1, bindings),
            scorers.score_retrieval([leftq], 1, {**bindings, "model": "other"}),
            scorers.score_retrieval([leftq], 1, {k: v for k, v in bindings.items() if k != "label"}),
        ):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                scorers.paired_retrieval(left, changed)

    def test_partial_universe_empty_and_known_no_relevant_are_distinct_unknowns(self):
        qs = [
            {"id": "empty", "candidates": [], "relevance": {}, "ranked": []},
            {"id": "partial", "candidates": ["a", "b"], "relevance": {"a": 0}, "ranked": []},
            {"id": "none", "candidates": ["a"], "relevance": {"a": 0}, "ranked": ["a"]},
        ]
        got = scorers.score_retrieval(qs, 1)
        self.assertTrue(got["per_query"]["empty"]["judgments_complete"])
        self.assertIsNone(got["per_query"]["empty"]["recall_at_k"])
        self.assertIsNone(got["per_query"]["partial"]["recall_at_k"])
        self.assertTrue(got["per_query"]["none"]["judgments_complete"])
        self.assertIsNone(got["per_query"]["none"]["recall_at_k"])
        self.assertIsNone(got["per_query"]["none"]["mrr"])


class EntityResolutionAdversarial(unittest.TestCase):
    def test_mixed_path_confusion_unresolved_and_missing_label_are_counted(self):
        rows = [
            {"id": "tp", "path": "x", "category": "c", "label": "match", "prediction": "match"},
            {"id": "fp", "path": "x", "category": "c", "label": "nonmatch", "prediction": "match"},
            {"id": "fn", "path": "x", "category": "c", "label": "match", "prediction": "nonmatch"},
            {"id": "tn", "path": "x", "category": "c", "label": "nonmatch", "prediction": "nonmatch"},
            {"id": "u", "path": "x", "category": "c", "label": "match", "prediction": "unresolved"},
            {"id": "missing-label", "path": "y", "category": "d", "prediction": "match"},
        ]
        result = scorers.score_entity_resolution(rows, [r["id"] for r in rows])
        self.assertEqual((result["tp"], result["fp"], result["fn"], result["tn"]), (1, 1, 1, 1))
        self.assertEqual(result["explicit_unresolved"], 1)
        self.assertEqual(result["missing_labels"], 1)
        self.assertEqual(result["by_path"]["y"]["eligible"], 1)
        self.assertEqual(result["categories"]["d"]["missing_label"], 1)

    def test_zero_denominator_f1_is_undefined_and_duplicate_ids_fail(self):
        empty = scorers.score_entity_resolution([], [])
        self.assertIsNone(empty["f1"])
        self.assertIsNone(empty["precision"])
        with self.assertRaises(ValueError):
            scorers.score_entity_resolution([{"id": "x", "label": "match", "prediction": "match"},
                                             {"id": "x", "label": "match", "prediction": "match"}])


class StatisticsAdversarial(unittest.TestCase):
    def test_seed_repeatability_and_undefined_single_independent_unit(self):
        a = scorers.summarize([1.0, 4.0, 9.0], ["a", "b", "c"], seed=17, draws=100)
        b = scorers.summarize([1.0, 4.0, 9.0], ["a", "b", "c"], seed=17, draws=100)
        self.assertEqual(a, b)
        one = scorers.summarize([2.0], ["only"], seed=17, draws=100)
        self.assertIsNone(one["ci95"])

    def test_extreme_integer_and_draw_arguments_fail_closed(self):
        for value in (10**10000, math.nan, math.inf):
            with self.subTest(value_type=type(value).__name__), self.assertRaises(ValueError):
                scorers.summarize([1.0, value], ["a", "b"], draws=20)


class PacketImportAdversarial(unittest.TestCase):
    FIELDS = packet_tool.CSV_FIELDS

    def _files(self, root, cases, rows):
        packet = root / "packet.json"
        raw = packet_tool.canonical({"packet_version": packet_tool.VERSION,
                                     "case_count": len(cases), "cases": [{"case_id": c} for c in cases]})
        packet.write_bytes(raw)
        ratings = root / "ratings.csv"
        with ratings.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=self.FIELDS)
            writer.writeheader(); writer.writerows(rows)
        return packet, ratings, packet_tool.sha(raw)

    def _blank(self, digest, case):
        return dict(packet_sha256=digest, case_id=case, rater_id="", rating="", rationale="",
                    evidence_reference="", rated_at="")

    def test_direct_validator_accepts_omitted_optional_pin_but_rejects_wrong_supplied_pin(self):
        with tempfile.TemporaryDirectory(dir=ROOT / "tests/phase16") as td:
            root = Path(td)
            packet, ratings, digest = self._files(root, ["c1"], [self._blank("x", "c1")])
            # This intentionally asserts row-level hash binding: optional artifact pinning does not waive it.
            with self.assertRaises(ValueError):
                packet_tool.validate(packet, ratings)
            rows = [self._blank(digest, "c1")]
            self._files(root, ["c1"], rows)
            self.assertEqual(packet_tool.validate(packet, ratings)["status"], "PENDING")
            with self.assertRaisesRegex(ValueError, "frozen v1 packet hash"):
                packet_tool.validate(packet, ratings, "0" * 64)

    def test_blank_template_duplicate_case_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=ROOT / "tests/phase16") as td:
            root = Path(td)
            # A duplicate blank case row must fail closed just like a duplicate judgment.
            provisional = root / "packet.json"
            raw = packet_tool.canonical({"packet_version": packet_tool.VERSION, "case_count": 2,
                                         "cases": [{"case_id": "a"}, {"case_id": "b"}]})
            provisional.write_bytes(raw)
            digest = packet_tool.sha(raw)
            ratings = root / "ratings.csv"
            with ratings.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=self.FIELDS); writer.writeheader()
                writer.writerow(self._blank(digest, "a")); writer.writerow(self._blank(digest, "a"))
            with self.assertRaises(ValueError):
                packet_tool.validate(provisional, ratings)

    def test_blank_template_omitted_case_is_explicitly_reported(self):
        with tempfile.TemporaryDirectory(dir=ROOT / "tests/phase16") as td:
            root = Path(td)
            raw = packet_tool.canonical({"packet_version": packet_tool.VERSION, "case_count": 2,
                                         "cases": [{"case_id": "a"}, {"case_id": "b"}]})
            packet = root / "packet.json"; packet.write_bytes(raw)
            ratings = root / "ratings.csv"
            with ratings.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=self.FIELDS); writer.writeheader()
                writer.writerow(self._blank(packet_tool.sha(raw), "a"))
            result = packet_tool.validate(packet, ratings)
            self.assertIn("b", result.get("missing_cases", result.get("missing_cases_by_rater", {})),
                          "blank import omits packet case b without reporting it")

    def test_cli_enforces_pinned_packet_hash_before_creating_output(self):
        with tempfile.TemporaryDirectory(dir=ROOT / "tests/phase16") as td:
            root = Path(td)
            packet, ratings, _ = self._files(root, ["c"], [])
            output = root / "should-not-exist"
            argv = ["packet_tool.py", "validate", "--packet", str(packet), "--ratings", str(ratings),
                    "--output", str(output)]
            old_argv = sys.argv
            try:
                sys.argv = argv
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as raised:
                    packet_tool.main()
            finally:
                sys.argv = old_argv
            self.assertEqual(raised.exception.code, 2)
            self.assertFalse(output.exists())

    def test_actual_export_ratings_are_all_blank_and_packet_validates_pending(self):
        base = ROOT / "reports/experiments/phase16/human-packet/packet-v1/rater"
        packet, ratings = base / "packet.json", base / "blank-ratings.csv"
        with ratings.open(newline="", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 62)
        self.assertTrue(all(not any(r[k].strip() for k in ("rater_id", "rating", "rationale",
                                                            "evidence_reference", "rated_at")) for r in rows))
        self.assertEqual(packet_tool.validate(packet, ratings)["status"], "PENDING")


if __name__ == "__main__":
    unittest.main()
