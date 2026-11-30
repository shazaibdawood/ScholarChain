import hashlib
import tempfile
import unittest
from pathlib import Path

from scorers import (paired_retrieval, score_entity_resolution, score_graph,
                     score_answer_separation, score_performance, score_retrieval, summarize,
                     validate_artifact_provenance, validate_factory_events,
                     validate_human_export, validate_metric_contract, verify_receipt, write_immutable)


class ScorerTests(unittest.TestCase):
    def test_er_unresolved_and_positive_capture(self):
        result = score_entity_resolution([
            {"id": "a", "label": "match", "prediction": "match", "path": "blocking"},
            {"id": "b", "label": "match", "prediction": "unresolved"},
            {"id": "c", "label": "nonmatch", "prediction": "match", "category": "x"},
            {"id": "d", "label": "match", "prediction": "nonmatch"},
            {"id": "e", "label": "nonmatch", "prediction": "nonmatch"}],
            ["a", "b", "c", "d", "e", "f"])
        self.assertEqual((result["tp"], result["fp"], result["fn"], result["tn"]), (1, 1, 1, 1))
        self.assertEqual(result["explicit_unresolved"], 1)
        self.assertEqual(result["missing_predictions"], 1)
        self.assertEqual(result["selective_recall"], .5)
        self.assertAlmostEqual(result["positive_capture_recall"], 1 / 3)
        self.assertEqual(result["coverage"], 4 / 6)
        self.assertEqual(result["by_path"]["(unknown)"]["gold_positive"], 2)
        self.assertEqual(result["by_path"]["(unknown)"]["explicit_unresolved"], 1)
        self.assertEqual(result["by_path"]["(missing record)"]["n"], 1)
        self.assertIn("explicit_unresolved", result["by_path"]["(unknown)"])
        with self.assertRaises(ValueError):
            score_entity_resolution([], ["same", "same"])

    def test_retrieval_unknowns_duplicates_empty_and_paired(self):
        q = [{"id": "q", "candidates": ["a", "b", "c"], "relevance": {"a": 2, "b": 0}, "ranked": ["x", "a", "a", "c"]},
             {"id": "empty", "candidates": [], "relevance": {}, "ranked": []}]
        binding = {"source": "synthetic", "policy": "synthetic-v1", "dataset": "fixture", "model": "none", "label": "fixture-v1"}
        result = score_retrieval(q, 4, binding)
        self.assertEqual(result["per_query"]["q"]["invalid_references"], 2)
        self.assertEqual(result["per_query"]["q"]["unknown_unjudged"], 1)
        self.assertEqual(result["per_query"]["empty"]["recall_at_k"], None)
        self.assertIsNone(result["per_query"]["q"]["recall_at_k"])
        self.assertIsNone(paired_retrieval(result, result)["mrr"]["mean_delta"])

    def test_graph_references_and_publication_support(self):
        r = score_graph([{"id": "a"}, {"id": "b"}],
                        [{"source": "a", "target": "b", "publication": "p", "relation": "coauthor"},
                         {"source": "a", "target": "z", "publication": "p", "relation": "coauthor"}],
                        [{"id": "p", "authors": ["a", "b"]}])
        self.assertEqual((r["orphan_edges"], r["unsupported_coauthor_edges"]), (1, 1))

    def test_retrieval_graded_dcg_and_unknown_rank_are_explicit(self):
        q = {"id": "q", "candidates": ["a", "b", "c"], "relevance": {"a": 0, "b": 3, "c": 1},
             "relevance_mode": "graded", "ranked": ["a", "b"]}
        got = score_retrieval([q], 2)["per_query"]["q"]
        self.assertEqual(got["mrr"], .5)
        self.assertEqual(got["judged_count"], 3)
        self.assertAlmostEqual(got["ndcg"], (7 / 1.5849625007) / (7 + 1 / 1.5849625007))
        partial = {**q, "relevance": {"b": 1}, "relevance_mode": "binary", "ranked": ["c", "b"]}
        scored = score_retrieval([partial], 2)["per_query"]["q"]
        self.assertIsNone(scored["mrr"])
        self.assertIsNone(scored["precision_at_k"])
        self.assertIsNone(scored["recall_at_k"])

    def test_pairing_requires_complete_explicit_bindings(self):
        q = {"id": "q", "candidates": ["a"], "relevance": {"a": 1}, "ranked": ["a"]}
        with self.assertRaises(ValueError): paired_retrieval(score_retrieval([q], 1), score_retrieval([q], 1))
        binding = {"source": "synthetic", "policy": "p1", "dataset": "d1", "model": "none", "label": "l1"}
        a = score_retrieval([q], 1, binding)
        pair = paired_retrieval(a, a)
        self.assertEqual(pair["mrr"]["paired_n"], 1)
        self.assertEqual(pair["mrr"]["excluded_missing"], 0)

    def test_graph_counts_missing_publication_support_and_rejects_self_loop(self):
        result = score_graph([{"id": "a"}, {"id": "b"}],
            [{"source": "a", "target": "b", "publication": "missing", "relation": "coauthor"}], [])
        self.assertEqual(result["unsupported_coauthor_edges"], 1)
        with self.assertRaises(ValueError):
            score_graph([{"id": "a"}], [{"source": "a", "target": "a", "publication": "p", "relation": "coauthor"}], [{"id": "p", "authors": ["a"]}])
        reverse = score_graph([{"id": "a"}, {"id": "b"}],
            [{"source": "a", "target": "b", "publication": "p", "relation": "coauthor"},
             {"source": "b", "target": "a", "publication": "p", "relation": "coauthor"}],
            [{"id": "p", "authors": ["a", "b"]}])
        self.assertEqual(reverse["duplicate_edges"], 1)

    def test_events_deduplicate_and_report_coverage(self):
        evidence = {"source_path": "runs/x.json", "record_id": "rec1", "sha256": "a" * 64}
        r = validate_factory_events([{"event_id": "1", "event": "start", "evidence": evidence},
                                     {"event_id": "1", "event": "start", "evidence": evidence}], ["start", "finish"])
        self.assertEqual(r["unique_events"], 1)
        self.assertEqual(r["missing_required"], ["finish"])
        self.assertIsNone(r["evidenced"])
        self.assertIsNone(r["coverage"])
        self.assertEqual(r["unknown_count"], 1)
        verified = validate_factory_events(
            [{"event_id": "1", "event": "start", "evidence": evidence}], ["start"],
            {("runs/x.json", "rec1"): "a" * 64})
        self.assertEqual((verified["evidenced"], verified["coverage"]), (1, 1))
        mismatch = validate_factory_events(
            [{"event_id": "1", "event": "start", "evidence": evidence}], ["start"],
            {("runs/x.json", "rec1"): "b" * 64})
        self.assertEqual((mismatch["evidenced"], mismatch["unknown_count"]), (0, 1))
        for path in ("C:/private/a.json", "runs/history/a.json", "../outside.json"):
            with self.assertRaises(ValueError):
                validate_factory_events([{"event_id": "x", "event": "start",
                                         "evidence": {**evidence, "source_path": path}}], ["start"])

    def test_statistics_are_seeded_and_underidentified_is_null(self):
        self.assertEqual(summarize([1, 2, 3], ["a", "b", "c"]), summarize([1, 2, 3], ["a", "b", "c"]))
        self.assertIsNone(summarize([1], ["a"])["ci95"])
        with self.assertRaises(ValueError): summarize([1, 2], ["same", "same"])

    def test_receipts_bind_hash_and_immutable_output_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d); src = root / "raw.json"; src.write_bytes(b"accepted")
            receipt = {"sources": [{"path": "raw.json", "sha256": hashlib.sha256(b"accepted").hexdigest(),
                                     "policy": "p1", "label_binding": "labels-v1"}]}
            self.assertTrue(verify_receipt(receipt, root)["verified"])
            src.write_bytes(b"changed")
            with self.assertRaises(ValueError): verify_receipt(receipt, root)
            out = root / "out.json"
            provenance = {"synthetic": True, "receipt_hash": "a" * 64, "source_hashes": {"input": "a" * 64},
                          "raw_hashes": {"input": "a" * 64}, "scorer_hash": "b" * 64,
                          "config_hash": "c" * 64, "run_id": "synthetic-run",
                          "reducer_version": "v1", "table_or_plot": "table"}
            write_immutable(out, b"{}", provenance)
            companion = out.with_name(out.name + ".provenance.json")
            saved = __import__("json").loads(companion.read_text(encoding="utf-8"))
            self.assertEqual(saved["payload_sha256"], hashlib.sha256(b"{}").hexdigest())
            self.assertEqual(saved["provenance"], provenance)
            with self.assertRaises(FileExistsError): write_immutable(out, b"{}", provenance)
            (root / "other.provenance.json").write_text("{}", encoding="utf-8")
            with self.assertRaises(FileExistsError): write_immutable(root / "other", b"{}", provenance)

    def test_human_export_not_approval(self):
        doc = {"source": "x", "rubric_version": "r1", "labeler_id": "human1", "labels": [{"id": "1", "value": "same", "rationale": "reviewed"}], "timestamp": "t"}
        self.assertFalse(validate_human_export(doc)["approved"])
        with self.assertRaises(ValueError): validate_human_export({**doc, "signature": "made-up"})

    def test_answer_axes_and_provenance_are_independent(self):
        r = score_answer_separation([{"machine_validity": "valid", "claim_support": "unsupported", "human_rating": "unacceptable", "scripted": True}, {}])
        self.assertEqual(r["machine_validity"], {"unknown": 1, "valid": 1})
        self.assertEqual(r["claim_support"], {"unknown": 1, "unsupported": 1})
        self.assertEqual(r["human_rating"]["unknown"], 1)
        self.assertEqual(r["denominators"], {"machine_validity": 1, "claim_support": 1, "human_rating": 1,
                                               "human_usefulness": 0, "human_clarity": 0})
        self.assertEqual(r["unevaluated"]["human_rating"], 1)
        self.assertEqual(r["missing"]["human_rating"], 1)
        rated = score_answer_separation([{"human_rating": "acceptable", "human_usefulness": 4,
                                          "human_clarity": 2}])
        self.assertEqual(rated["human_usefulness"], {4: 1})
        self.assertEqual(rated["human_clarity"], {2: 1})
        with self.assertRaises(ValueError): score_answer_separation([{"human_usefulness": True}])
        meta = {"receipt_hash": "a" * 64, "source_hashes": {"input": "a" * 64},
                "raw_hashes": {"input": "a" * 64}, "scorer_hash": "b" * 64,
                "config_hash": "c" * 64, "run_id": "synthetic-run", "synthetic": True,
                "reducer_version": "v1", "table_or_plot": "plot"}
        self.assertEqual(validate_artifact_provenance(meta)["synthetic_label"], "SYNTHETIC TEST DATA")

    def test_pair_requires_same_universe_and_graph_weight_contract(self):
        binding = {"source": "synthetic", "policy": "v1", "dataset": "fixture", "model": "none", "label": "v1"}
        a = score_retrieval([{"id": "q", "candidates": ["a"], "relevance": {"a": 1}, "ranked": ["a"]}], 1, binding)
        b = score_retrieval([{"id": "q", "candidates": ["b"], "relevance": {"b": 1}, "ranked": ["b"]}], 1, binding)
        with self.assertRaises(ValueError): paired_retrieval(a, b)
        with self.assertRaises(ValueError): score_graph([], [{"source": "x", "target": "y", "publication": "p", "weight": 1}], [])

    def test_performance_and_metric_contract(self):
        r = score_performance([{"attempt_id": "warm", "warmup": True, "success": True, "latency_ms": 1},
                               {"attempt_id": "a", "success": True, "latency_ms": 10},
                               {"attempt_id": "b", "success": False, "retry": True}], 2)
        self.assertEqual((r["attempts"], r["warmups_excluded"], r["errors"]), (2, 1, 1))
        self.assertEqual(r["latency_success_ms"]["p95"], 10)
        unknown = score_performance([{"attempt_id": "ok", "success": True, "latency_ms": 1},
                                     {"attempt_id": "unknown"},
                                     {"attempt_id": "bad", "success": "yes"}], 2)
        self.assertEqual((unknown["attempts"], unknown["evaluated_outcomes"], unknown["unknown_outcomes"]), (3, 1, 2))
        self.assertEqual(unknown["success_rate"], 1)
        self.assertEqual(validate_metric_contract({"name": "recall", "population": "queries-v1", "unit": "fraction",
            "definition": "hits/relevant", "bindings": {"raw": "sha"}, "status": "synthetic"})["status"], "synthetic test only")

    def test_huge_integer_is_not_a_finite_float(self):
        from scorers import _finite_number
        self.assertFalse(_finite_number(10 ** 10000))

    def test_finite_input_arithmetic_overflow_fails_closed_and_is_reproducible(self):
        import math
        for values in ([1e308, 1e308], [1e308, -1e308]):
            with self.subTest(values=values):
                try:
                    first = summarize(values, [str(i) for i in range(len(values))], draws=16)
                    second = summarize(values, [str(i) for i in range(len(values))], draws=16)
                except ValueError:
                    continue
                self.assertEqual(first, second)
                self.assertTrue(math.isfinite(first["mean"]))
                self.assertTrue(all(math.isfinite(x) for x in first["ci95"]))
        large = summarize([1e308, 1e308], ["a", "b"], draws=4)
        self.assertEqual(large["mean"], 1e308)
        self.assertTrue(all(math.isfinite(x) for x in large["ci95"]))
        with self.assertRaises(ValueError):
            score_performance([{"attempt_id": "a", "success": True, "latency_ms": 1}], 5e-324)
        ordinary = summarize([1, 2, 3], ["a", "b", "c"], draws=100)
        self.assertEqual(ordinary["mean"], 2)
        self.assertEqual(ordinary["ci95"], summarize([1, 2, 3], ["a", "b", "c"], draws=100)["ci95"])


if __name__ == "__main__": unittest.main()
