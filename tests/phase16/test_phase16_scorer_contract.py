"""Independent synthetic contract tests for Phase 16 evaluation helpers.

Failures are intentional evidence of unmet contracts; these tests do not run
datasets, services, cloud operations, or human-label workflows.
"""
import hashlib
import json
import math
import tempfile
import unittest
from pathlib import Path

from experiments.phase16 import scorers


class RetrievalContract(unittest.TestCase):
    BINDINGS = {"source": "synthetic-source", "policy": "policy-v1",
                "dataset": "synthetic-dataset", "model": "model-v1", "label": "labels-v1"}

    def query(self, ranked, relevance=None):
        return {"id": "q", "candidates": ["a", "b", "c"],
                "relevance": {"b": 1} if relevance is None else relevance, "ranked": ranked}

    def test_strict_mrr_is_unknown_when_an_unjudged_item_precedes_relevant(self):
        got = scorers.score_retrieval([self.query(["a", "b"])], 2)["per_query"]["q"]
        self.assertIsNone(got["mrr"])
        self.assertIsNone(got["precision_at_k"])
        self.assertIsNone(got["recall_at_k"])
        self.assertIsNone(got["ndcg"])
        self.assertEqual(got["unknown_unjudged"], 1)

    def test_fully_judged_relevant_at_actual_rank_two_has_mrr_half(self):
        got = scorers.score_retrieval([self.query(["a", "b"], {"a": 0, "b": 1, "c": 0})], 2)["per_query"]["q"]
        self.assertEqual(got["mrr"], 0.5)
        self.assertEqual(got["relevant"], 1)

    def test_no_relevant_documents_has_undefined_mrr_and_recall(self):
        got = scorers.score_retrieval([self.query(["a"], {"a": 0, "b": 0, "c": 0})], 2)["per_query"]["q"]
        self.assertIsNone(got["mrr"])
        self.assertIsNone(got["recall_at_k"])

    def test_missing_judgments_are_not_a_known_zero_relevance_universe(self):
        known_zero = scorers.score_retrieval([self.query([], {"a": 0, "b": 0, "c": 0})], 1)["per_query"]["q"]
        unknown = scorers.score_retrieval([self.query([], {})], 1)["per_query"]["q"]
        self.assertEqual(known_zero["relevant"], 0)
        self.assertEqual(unknown["relevant"], 0)
        self.assertEqual(known_zero["relevance"], {"a": 0, "b": 0, "c": 0})
        self.assertEqual(unknown["relevance"], {})
        self.assertIsNone(known_zero["recall_at_k"])
        self.assertIsNone(unknown["recall_at_k"])

    def test_bool_nonfinite_grades_and_invalid_k_rejected(self):
        for grade in (True, float("nan"), float("inf")):
            with self.subTest(grade=grade), self.assertRaises(ValueError):
                scorers.score_retrieval([self.query([], {"b": grade})], 1)
        for k in (True, 1.5, 0, -1):
            with self.subTest(k=k), self.assertRaises(ValueError):
                scorers.score_retrieval([self.query([])], k)

    def test_invalid_duplicate_ids_never_improve_score_by_disappearing(self):
        q = self.query(["unknown", "b", "b"])
        valid_rank_two = self.query(["a", "b"], {"a": 0, "b": 1, "c": 0})
        baseline = scorers.score_retrieval([valid_rank_two], 3)["per_query"]["q"]["mrr"]
        try:
            got = scorers.score_retrieval([q], 3)["per_query"]["q"]
        except ValueError:
            return
        self.assertIsNone(got["mrr"])
        self.assertIsNotNone(baseline)
        self.assertGreaterEqual(got["invalid_references"], 1)

    def test_pairing_requires_same_candidate_and_judgment_contract(self):
        q1 = {"id": "q", "candidates": ["a", "b"], "relevance": {"a": 1, "b": 0}, "ranked": ["a"]}
        q2 = {"id": "q", "candidates": ["a", "b"], "relevance": {"a": 1, "b": 0}, "ranked": ["b"]}
        left = scorers.score_retrieval([q1], 1, bindings=self.BINDINGS)
        mismatches = (
            scorers.score_retrieval([{**q2, "candidates": ["a", "b", "c"]}], 1, bindings=self.BINDINGS),
            scorers.score_retrieval([{**q2, "relevance": {"a": 0, "b": 1}}], 1, bindings=self.BINDINGS),
        )
        for right in mismatches:
            with self.assertRaises(ValueError):
                scorers.paired_retrieval(left, right)
        paired = scorers.paired_retrieval(
            left, scorers.score_retrieval([q2], 1, bindings=dict(self.BINDINGS)))
        self.assertIn("mrr", paired)
        self.assertEqual(paired["mrr"]["mean_delta"], -1)
        for key in self.BINDINGS:
            other = dict(self.BINDINGS, **{key: "mismatch"})
            with self.subTest(binding=key), self.assertRaises(ValueError):
                scorers.paired_retrieval(left, scorers.score_retrieval([q2], 1, bindings=other))


class EntityResolutionContract(unittest.TestCase):
    def test_unresolved_and_absent_eligible_prediction_are_distinct(self):
        result = scorers.score_entity_resolution(
            [{"id": "a", "label": "match", "prediction": "unresolved"}], ["a", "b"])
        self.assertEqual(result["explicit_unresolved"], 1)
        self.assertEqual(result["missing_predictions"], 1)
        self.assertEqual(result["missing_labels"], 1)
        self.assertEqual(result["eligible"], 2)
        self.assertEqual(result["coverage"], 0.)
        self.assertIsNone(result["f1"])

    def test_path_denominators_include_fn_unresolved_fp_and_tn(self):
        result = scorers.score_entity_resolution([
            {"id": "tp", "label": "match", "prediction": "match", "path": "p"},
            {"id": "fn", "label": "match", "prediction": "nonmatch", "path": "p"},
            {"id": "u", "label": "match", "prediction": "unresolved", "path": "p"},
            {"id": "fp", "label": "nonmatch", "prediction": "match", "path": "p"},
            {"id": "tn", "label": "nonmatch", "prediction": "nonmatch", "path": "p"},
            {"id": "all-unresolved", "label": "match", "prediction": "unresolved", "path": "q"},
        ])
        path = result["by_path"]["p"]
        self.assertEqual((path["n"], path["tp"], path["fp"], path["fn"], path["tn"],
                          path["uncertain"], path["gold_positive"]), (5, 1, 1, 1, 1, 1, 3))
        self.assertEqual(path["precision"], 0.5)
        self.assertEqual(path["selective_recall"], 0.5)
        self.assertEqual(path["f1"], 0.5)
        self.assertAlmostEqual(path["positive_capture_recall"], 1 / 3)
        self.assertEqual(path["coverage"], 4 / 5)
        self.assertEqual(path["unresolved_rate"], 1 / 5)
        self.assertIn("q", result["by_path"])
        self.assertEqual(result["by_path"]["q"]["n"], 1)

    def test_duplicate_eligible_ids_rejected_instead_of_collapsing_denominator(self):
        with self.assertRaises(ValueError):
            scorers.score_entity_resolution([], ["same", "same"])


class ProvenanceAndPersistenceContract(unittest.TestCase):
    def test_receipt_requires_sources_and_verifies_frozen_hash(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with self.assertRaises(ValueError):
                scorers.verify_receipt({}, root)
            src = root / "source.json"
            src.write_bytes(b"frozen")
            good = {"sources": [{"path": "source.json", "sha256": hashlib.sha256(b"frozen").hexdigest(),
                                  "policy": "p", "label_binding": "l"}]}
            self.assertTrue(scorers.verify_receipt(good, root)["verified"])
            src.write_bytes(b"changed")
            with self.assertRaises(ValueError):
                scorers.verify_receipt(good, root)

    def test_human_export_is_unsigned_and_does_not_claim_approval(self):
        doc = {"source": "s", "rubric_version": "r1", "labeler_id": "human",
               "labels": [], "timestamp": "2026-01-01T00:00:00Z"}
        self.assertFalse(scorers.validate_human_export(doc)["approved"])
        for field, value in (("signature", "signed"), ("generated_by_model", True)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                scorers.validate_human_export({**doc, field: value})

    def test_immutable_write_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "table.json"
            digest = "0" * 64
            provenance = {"synthetic": True, "receipt_hash": digest,
                          "source_hashes": {"source": digest}, "raw_hashes": {"raw": digest},
                          "scorer_hash": digest, "config_hash": digest, "run_id": "synthetic-run",
                          "reducer_version": "v1", "table_or_plot": "table"}
            scorers.write_immutable(out, b"one", provenance)
            with self.assertRaises(FileExistsError):
                scorers.write_immutable(out, b"two", provenance)
            self.assertEqual(out.read_bytes(), b"one")

    def test_immutable_write_rejects_missing_provenance_fields(self):
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                scorers.write_immutable(Path(td) / "table.json", b"one",
                                        {"synthetic": True, "receipt_hash": "0" * 64})


class EventAndStatisticsContract(unittest.TestCase):
    def test_bootstrap_is_invariant_to_input_order_for_same_unit_value_mapping(self):
        a = scorers.summarize([1., 3., 8.], ["a", "b", "c"], seed=11, draws=500)
        b = scorers.summarize([8., 1., 3.], ["c", "a", "b"], seed=11, draws=500)
        self.assertEqual(a, b)

    def test_conflicting_duplicate_factory_event_ids_rejected(self):
        events = [{"event_id": "e", "event": "review", "evidence": "hash1"},
                  {"event_id": "e", "event": "commit", "evidence": "hash2"}]
        with self.assertRaises(ValueError):
            scorers.validate_factory_events(events, ["review", "commit"])

    def test_citation_must_bind_content_hash_and_private_history_is_refused(self):
        with self.assertRaises(ValueError):
            scorers.validate_factory_events([{"event_id": "e", "event": "review", "evidence": "yes"}], ["review"])
        with self.assertRaises(ValueError):
            scorers.validate_factory_events([{"event_id": "e", "event": "review",
                                              "evidence": {"content_sha256": "0" * 64,
                                                           "private_history": "conversation"}}], ["review"])

    def test_bootstrap_refuses_duplicate_units_mismatched_lengths_and_nonfinite_values(self):
        with self.assertRaises(ValueError):
            scorers.summarize([1., 3., 100.], ["same", "same", "other"], draws=100)
        with self.assertRaises(ValueError):
            scorers.summarize([1., 2.], ["a"], draws=100)
        for values in ([1., math.nan], [1., math.inf]):
            with self.subTest(values=values), self.assertRaises(ValueError):
                scorers.summarize(values, ["a", "b"], draws=100)

    def test_graph_rejects_nonfinite_weights(self):
        nodes = [{"id": "a"}, {"id": "b"}]
        pubs = [{"id": "p", "authors": ["a", "b"]}]
        with self.assertRaises(ValueError):
            scorers.score_graph(nodes, [{"source": "a", "target": "b", "publication": "p",
                                        "relation": "coauthor", "weight": math.nan}], pubs)

    def test_numeric_overflow_is_rejected_or_never_emitted(self):
        try:
            summary = scorers.summarize([1e308, 1e308], ["a", "b"], draws=20)
        except ValueError:
            summary = None
        if summary is not None:
            self.assertTrue(math.isfinite(summary["mean"]))
            self.assertTrue(all(math.isfinite(bound) for bound in summary["ci95"]))
        with self.assertRaises(ValueError):
            scorers.score_performance(
                [{"outcome": "success", "latency_seconds": 1.0}], window_seconds=5e-324)


if __name__ == "__main__":
    unittest.main()
