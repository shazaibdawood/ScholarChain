"""Adversarial contracts for the source-bound Phase 16 population reducer.

The selected scorer is test-only configurable so a corrected successor can be
exercised without weakening these assertions. All CLI output stays temporary.
"""
import csv
import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SCORER = ROOT / "reports/experiments/phase16/newentitypopulation-v5/entity_population_v5.py"
SCORER = Path(os.environ.get("PHASE16_POPULATION_SCORER", str(DEFAULT_SCORER))).resolve()
SPEC = importlib.util.spec_from_file_location("phase16_entity_population_scorer", SCORER)
scorer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(scorer)


def pair(pid, category="researcher"):
    return {"pair_id": pid, "category": category}


def prediction(pid, decision):
    return {"pairId": pid, "decisionRecord": {"decision": decision}}


EXCLUSION = {"excluded_pair_id": "excluded", "qualification_rule": "predeclared exact ID"}


class EntityPopulationAdversarial(unittest.TestCase):
    def test_binary_decisions_exclude_uncertainty_and_unknown_truth_stays_unknown(self):
        packet = [prediction("a", "Accepted"), prediction("b", "Rejected"),
                  prediction("c", "Conflict"), prediction("excluded", "Accepted")]
        rows, summary = scorer.account(
            packet, [pair("a"), pair("b"), pair("c"), pair("excluded")], EXCLUSION,
            [{"pair_id": "a", "annotation_status": "reviewed", "human_choice": "same"}],
        )
        by_id = {row["pair_id"]: row for row in rows}
        self.assertTrue(by_id["a"]["binary_prediction"])
        self.assertTrue(by_id["b"]["binary_prediction"])
        self.assertFalse(by_id["c"]["binary_prediction"], "Conflict is uncertainty, not binary")
        self.assertFalse(by_id["c"]["human_label_known"])
        self.assertEqual(by_id["c"]["human_truth"], "unknown")
        self.assertFalse(by_id["excluded"]["qualified"])
        self.assertEqual(summary["prediction_coverage"]["researcher"]["numerator"], 2)
        self.assertEqual(summary["prediction_coverage"]["researcher"]["denominator"], 3)
        self.assertEqual(summary["label_evaluable_binary_coverage"]["researcher"]["numerator"], 1)
        self.assertEqual(summary["label_evaluable_binary_coverage"]["researcher"]["denominator"], 3)

    def test_rejects_foreign_human_label_ids(self):
        with self.assertRaises(ValueError):
            scorer.account([prediction("a", "Accepted")], [pair("a")], EXCLUSION,
                           [{"pair_id": "foreign", "annotation_status": "reviewed",
                             "human_choice": "same"}])
        with self.assertRaises(ValueError):
            scorer.account([prediction("a", "Accepted")], [pair("a")], EXCLUSION,
                           [{"pair_id": "a"}, {"pair_id": "a"}])

    def test_conflict_unresolved_and_abstain_are_all_uncertain(self):
        decisions = ("Conflict", "Unresolved", "Abstain")
        rows, _ = scorer.account(
            [prediction(str(i), decision) for i, decision in enumerate(decisions)]
            + [prediction("excluded", "Conflict")],
            [pair(str(i)) for i in range(len(decisions))] + [pair("excluded", "work")],
            EXCLUSION, [],
        )
        self.assertTrue(all(not row["binary_prediction"] for row in rows))

    def test_rejects_missing_and_foreign_prediction_population_ids(self):
        with self.assertRaises(ValueError):
            scorer.account([], [pair("a")], EXCLUSION, [])
        with self.assertRaises(ValueError):
            scorer.account([prediction("foreign", "Accepted")], [pair("a")], EXCLUSION, [])

    def test_unreviewed_known_prediction_counts_only_for_prediction_coverage(self):
        rows, summary = scorer.account(
            [prediction("a", "Accepted"), prediction("excluded", "Conflict")],
            [pair("a"), pair("excluded", "work")], EXCLUSION, [],
        )
        self.assertEqual(rows[0]["human_truth"], "unknown")
        self.assertEqual(summary["prediction_coverage"]["researcher"]["numerator"], 1)
        self.assertEqual(summary["label_evaluable_binary_coverage"]["researcher"]["numerator"], 0)

    def test_actual_frozen_population_and_cli_is_immutable(self):
        bindings_path = ROOT / "docs/agent-runs/phase-16/local-20261121/entity-population-input-bindings.json"
        bindings = json.loads(bindings_path.read_text(encoding="utf-8"))
        for entry in bindings["paths"]:
            raw = (ROOT / entry["path"]).read_bytes()
            self.assertEqual(len(raw), entry["bytes"], entry["path"])
            self.assertEqual(hashlib.sha256(raw).hexdigest(), entry["sha256"], entry["path"])

        with tempfile.TemporaryDirectory(prefix="phase16-population-test-") as td:
            output = Path(td) / "outputs"
            command = [sys.executable, str(SCORER), "--root", str(ROOT), "--output", str(output)]
            first = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=False)
            self.assertEqual(first.returncode, 0, first.stderr)
            names = ("input-freeze.json", "population-summary.json", "prediction-population.csv",
                     "provenance.json")
            self.assertEqual({p.name for p in output.iterdir()}, set(names))
            saved = {name: (output / name).read_bytes() for name in names}
            summary = json.loads(saved["population-summary.json"])
            rows = list(csv.DictReader(saved["prediction-population.csv"].decode("utf-8").splitlines()))
            self.assertEqual((summary["raw_prediction_count"], summary["qualified_count"],
                              summary["excluded_count"]), (360, 359, 1))
            self.assertEqual(summary["by_category"]["work"]["qualified"], 120)
            self.assertEqual(summary["by_category"]["researcher"]["qualified"], 239)
            self.assertEqual(summary["by_category"]["work"]["human_reviewed"], 120)
            self.assertEqual(summary["by_category"]["researcher"]["human_reviewed"], 120)
            self.assertEqual(summary["by_category"]["researcher"]["human_unreviewed"], 119)
            qualified_research = [r for r in rows if r["category"] == "researcher" and r["qualified"] == "True"]
            self.assertEqual(sum(r["decision"].lower() == "accepted" for r in qualified_research), 74)
            self.assertEqual(sum(r["decision"].lower() == "accepted" for r in rows
                                 if r["category"] == "researcher"), 75)
            self.assertEqual(sum(r["decision"].lower() == "conflict" for r in rows), 263)

            # A sentinel distinguishes refusal from a deterministic rewrite.
            sentinel = b"preserve-existing-output-bytes\n"
            (output / "population-summary.json").write_bytes(sentinel)
            saved["population-summary.json"] = sentinel
            second = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=False)
            self.assertEqual({name: (output / name).read_bytes() for name in names}, saved)
            self.assertNotEqual(second.returncode, 0, "repeat invocation must refuse existing output")


if __name__ == "__main__":
    unittest.main()
