import unittest

from scorers import score_entity_resolution, validate_metric_contract


class ContractAddendumTests(unittest.TestCase):
    def test_unlabeled_binary_prediction_has_prediction_coverage_only(self):
        result = score_entity_resolution([
            {"id": "unknown", "label": None, "prediction": "match", "path": "p", "category": "c"}
        ])
        self.assertEqual(result["prediction_coverage"], 1)
        self.assertEqual(result["label_evaluable_coverage"], 0)
        self.assertEqual(result["label_evaluable_decision_count"], 0)
        self.assertEqual((result["tp"], result["fp"], result["fn"], result["tn"]), (0, 0, 0, 0))
        self.assertEqual(result["by_path"]["p"]["binary_prediction_coverage"], 1)
        self.assertEqual(result["by_path"]["p"]["label_evaluable_coverage"], 0)
        self.assertEqual(result["by_category"]["c"]["binary_prediction_count"], 1)

    def test_only_unjudged_binary_rows_remain_in_group_denominators(self):
        result = score_entity_resolution([
            {"id": "a", "label": None, "prediction": "match", "path": "unjudged", "category": "unjudged"},
            {"id": "b", "label": None, "prediction": "nonmatch", "path": "unjudged", "category": "unjudged"},
            {"id": "c", "label": None, "prediction": None, "path": "no-decision", "category": "no-decision"},
            {"id": "d", "label": None, "path": "missing-prediction", "category": "missing-prediction"},
        ])
        group = result["by_path"]["unjudged"]
        self.assertEqual(group["eligible"], 2)
        self.assertEqual(group["binary_prediction_count"], 2)
        self.assertEqual(group["label_evaluable_decision_count"], 0)
        self.assertEqual(group["coverage"], 0)
        self.assertEqual(group["binary_prediction_coverage"], 1)
        self.assertEqual(result["prediction_coverage"], .5)
        self.assertEqual(result["missing_predictions"], 2)

    def test_metric_status_vocabulary_and_explicit_legacy_normalization(self):
        base = {"name": "latency", "population": "requests", "unit": "ms",
                "definition": "p95", "bindings": {"raw": "sha"}}
        for status in ("measured", "reused", "synthetic test only", "pending", "unsupported"):
            result = validate_metric_contract({**base, "status": status})
            self.assertEqual(result["raw_status"], status)
            self.assertEqual(result["normalized_status"], status)
        for raw, normalized in (("observed", "measured"), ("synthetic", "synthetic test only"),
                                ("unknown", "unsupported")):
            result = validate_metric_contract({**base, "status": raw})
            self.assertEqual(result["raw_status"], raw)
            self.assertEqual(result["normalized_status"], normalized)
        for status in ("measured-ish", "approved", "", None):
            with self.assertRaises(ValueError):
                validate_metric_contract({**base, "status": status})


if __name__ == "__main__":
    unittest.main()
