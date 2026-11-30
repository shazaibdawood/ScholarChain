"""Independent adversarial checks for the 2026-11-01 Phase 5 supplement.

The synthetic metric cases below are deliberately separate from acquired
source rows and historical human labels. They check contracts, not outcomes.
"""
from __future__ import annotations

import csv
import hashlib
import importlib.util
import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "datasets/phase5/supplement-20261101"
OLD = ROOT / "reports/experiments/phase5-human-evaluation-01"
PIPELINE = ROOT / "experiments/phase5-supplement-20261101/evaluate_supplement.py"


def load_pipeline():
    spec = importlib.util.spec_from_file_location("phase5_supplement_eval", PIPELINE)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def synthetic_row(pair_id: str, truth: str, prediction: str, path: str = "probabilistic"):
    return {
        "pair_id": pair_id,
        "category": "work",
        "truth": truth,
        "prediction": {
            "prediction": prediction,
            "confidence": 0.77,
            "reason_codes": [f"path:{path}"],
            "features": {"fixture_only": True},
        },
    }


class FrozenDatasetContract(unittest.TestCase):
    def test_manifest_hashes_and_blank_human_gold(self):
        manifest = json.loads((DATA / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["packet_sha256"], sha(DATA / "pairs.jsonl"))
        self.assertEqual(manifest["csv_sha256"], sha(DATA / "annotation.csv"))
        self.assertFalse(manifest["labels_present"])
        for relative, expected in manifest["source_sha256"].items():
            source = ROOT / (Path("datasets/phase5") / Path(relative) if relative.startswith("sources/")
                             else Path(relative))
            self.assertTrue(source.is_file(), f"missing frozen source input: {relative}")
            self.assertEqual(sha(source), expected, f"source hash mismatch: {relative}")
        with (DATA / "annotation.csv").open(encoding="utf-8-sig", newline="") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), manifest["records"])
        self.assertTrue(all(not r[k].strip() for r in rows for k in
                            ("annotation_status", "human_choice", "human_rationale",
                             "reviewer_identity", "reviewed_at")))

    def test_packet_source_map_identity_and_no_outcome_leakage(self):
        pairs = [json.loads(x) for x in (DATA / "pairs.jsonl").read_text(encoding="utf-8").splitlines()]
        mapping = [json.loads(x) for x in (DATA / "pair-source-map.jsonl").read_text(encoding="utf-8").splitlines()]
        manifest = json.loads((DATA / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual([r["pair_id"] for r in pairs], [r["pair_id"] for r in mapping])
        counts = Counter(r["category"] for r in pairs)
        self.assertGreaterEqual(len(pairs), 24)
        self.assertLessEqual(len(pairs), 32)
        self.assertEqual(counts, Counter({"work": manifest["work_records"],
                                          "researcher": manifest["researcher_records"]}))
        prohibited = {"human_choice", "human_rationale", "reviewer_identity", "reviewed_at",
                      "prediction", "decision", "confidence", "reason_codes", "truth"}
        for pair, m in zip(pairs, mapping):
            self.assertEqual((pair["left_id"], pair["right_id"]),
                             (m["left"]["typed_source_id"], m["right"]["typed_source_id"]))
            self.assertTrue(m["human_fields_excluded"])
            self.assertFalse(prohibited.intersection(m))
            self.assertTrue(m["source_files"])
            self.assertEqual(pair["source_files"], m["source_files"])
            for source in m["source_files"]:
                self.assertTrue((ROOT / "datasets/phase5" / source).is_file(),
                                f"missing source provenance file: {source}")
            for human_field in ("human_choice", "human_rationale"):
                self.assertEqual(pair[human_field], "")

    def test_hash_binding_and_no_reuse_of_old_reviewed_pairs(self):
        manifest = json.loads((DATA / "manifest.json").read_text(encoding="utf-8"))
        qualification_path = DATA / "qualification.json"
        split_path = DATA / "split-manifest.json"
        source_map_path = DATA / "pair-source-map.jsonl"
        self.assertEqual(manifest["qualification_sha256"], sha(qualification_path))
        self.assertEqual(manifest["split_manifest_sha256"], sha(split_path))
        self.assertEqual(manifest["pair_source_map_sha256"], sha(source_map_path))

        packet = [json.loads(line) for line in (DATA / "pairs.jsonl").read_text(encoding="utf-8").splitlines()]
        old_packet_path = ROOT / "datasets/phase5/review/pairs.jsonl"
        old_packet = [json.loads(line) for line in old_packet_path.read_text(encoding="utf-8").splitlines()]
        old_receipt_path = ROOT / "docs/agent-runs/phase-05/human-evaluation-01/inputs/phase5-human-review.csv"
        with old_receipt_path.open(encoding="utf-8-sig", newline="") as f:
            old_reviewed = {r["pair_id"] for r in csv.DictReader(f) if r.get("annotation_status") == "reviewed"}
        packet_ids = {r["pair_id"] for r in packet}
        old_packet_ids = {r["pair_id"] for r in old_packet}
        self.assertFalse(packet_ids & old_packet_ids, "supplement reuses a pair already in the old packet")
        self.assertFalse(packet_ids & old_reviewed, "supplement reuses a pair with an old human review")

        overlap = manifest["old_packet_overlap"]
        self.assertEqual(overlap["pair_id_count"], len(packet_ids & old_packet_ids))
        self.assertEqual(overlap["reviewed_human_label_count"], len(packet_ids & old_reviewed))
        diagnostic = json.loads((DATA / "work-overlap-diagnostic.json").read_text(encoding="utf-8"))
        # The diagnostic concerns the eligible shared-DOI stratum, not selected rows.
        self.assertEqual(set(diagnostic["old_packet_overlap"]), set(diagnostic["old_reviewed_labels_overlap"]))
        self.assertEqual(diagnostic["fresh_shared_doi_work_pairs_available"], 0)
        old_gold = json.loads((OLD / "reviewed-joined-ledger.json").read_text(encoding="utf-8"))
        old_author_ids = {token for row in old_gold if row["category"] == "researcher"
                          for field in ("left_id", "right_id")
                          for token in re.findall(r"A[0-9]+", row.get(field, ""))}
        new_author_ids = {str(e["author_id"]).rsplit("/", 1)[-1]
                          for row in packet if row["category"] == "researcher"
                          for e in (row.get("left_evidence") or {}, row.get("right_evidence") or {})
                          if e.get("author_id")}
        self.assertEqual(diagnostic["old_gold_record_and_entity_overlap"]["researcher_openalex_author_ids"],
                         {"new_unique": len(new_author_ids),
                          "old_reviewed_intersection": sorted(old_author_ids & new_author_ids)})
        self.assertFalse(old_author_ids & new_author_ids)

        old_work_ids = set()
        for row in old_gold:
            if row["category"] != "researcher":
                continue
            for field in ("left_id", "right_id"):
                value = row.get(field, "")
                if "@" in value and "openalex-author:" in value:
                    old_work_ids.add(value.split("@", 1)[1].split("#", 1)[0])
                elif "crossref-author:" in value:
                    old_work_ids.add("crossref-doi:" + value.split("crossref-author:", 1)[1].split("#", 1)[0])
        new_work_ids = {str(e["source_record_id"])
                        for row in packet if row["category"] == "researcher"
                        for e in (row.get("left_evidence") or {}, row.get("right_evidence") or {})
                        if e.get("source_record_id")}
        self.assertEqual(diagnostic["old_gold_record_and_entity_overlap"]["researcher_source_record_contexts"],
                         {"new_unique": len(new_work_ids),
                          "old_reviewed_intersection": sorted(old_work_ids & new_work_ids)})
        self.assertIn("not representative and not unseen holdout", manifest["classification"])

    def test_researcher_entity_reuse_is_disclosed_and_capped(self):
        pairs = [json.loads(line) for line in (DATA / "pairs.jsonl").read_text(encoding="utf-8").splitlines()]
        manifest = json.loads((DATA / "manifest.json").read_text(encoding="utf-8"))
        researcher = [r for r in pairs if r["category"] == "researcher"]
        self.assertEqual(len(researcher), 16)
        self.assertEqual(manifest["anchor_use_max"], 2)
        self.assertIn("max two uses per publication, OpenAlex author entity", manifest["selection"]["researcher"])
        # Typed source references are retained so repeated contexts can be audited;
        # they must not be silently presented as independent author entities.
        for row in researcher:
            self.assertIn("~", row["pair_id"])
            self.assertTrue(row["left_id"] and row["right_id"])

    def test_review_ui_is_blinded_and_imports_are_hash_and_join_bound(self):
        page = (DATA / "review.html").read_text(encoding="utf-8")
        for forbidden in ("internal_source_id", "internal_target_id", "candidate_id",
                          "reason_codes", "confidence", "policy_version", "run_id", "truth"):
            self.assertNotIn(forbidden, page)
        self.assertIn("packet_hash!==packet", page)
        self.assertIn("decodeImport(reader.result,f.name,packetHash,expectedPairs)", page)
        self.assertIn("packet_hash:packetHash", page)
        self.assertIn("pair metadata mismatch", page)
        self.assertIn("annotation_status", page)

    def test_node_review_import_export_harness(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("Node.js is unavailable")
        result = subprocess.run([node, str(ROOT / "datasets/phase5/test_review_ui.cjs")],
                                cwd=ROOT, text=True, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PASS csv-rfc-roundtrip", result.stdout)

    def test_supplement_review_ui_synthetic_import_export_harness(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("Node.js is unavailable")
        result = subprocess.run([node, str(DATA / "test_review_ui_synthetic.cjs")],
                                cwd=ROOT, text=True, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PASS synthetic CSV/JSON round trip, packet hash, full-schema/metadata validation",
                      result.stdout)

    def test_old_evidence_preserves_199_terminal_conflicts_and_original_csv(self):
        ledger = json.loads((OLD / "reviewed-joined-ledger.json").read_text(encoding="utf-8"))
        conflicts = [r for r in ledger if r["prediction"].lower() == "conflict"]
        self.assertEqual(len(ledger), 240)
        self.assertEqual(len(conflicts), 199)
        self.assertTrue(all(r["left_id"] and r["right_id"] and r["internal_source_id"]
                            and r["internal_target_id"] and r["candidate_id"] for r in conflicts))
        copied = ROOT / "docs/agent-runs/phase-05/human-evaluation-01/inputs/phase5-human-review.csv"
        self.assertEqual(sha(copied), "355c104da49642475e12072d047b11862b5cbcdd4190e08ec4ba1faef5dcac8f")


class SyntheticEvaluationAdversarial(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.evaluation = load_pipeline()

    def test_join_rejects_duplicate_foreign_and_missing_reviewed_predictions(self):
        ev = self.evaluation
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            packet_rows = [{"pair_id": "p1", "category": "work", "left_id": "l", "right_id": "r",
                            "split": "supplement_diagnostic"}]
            decision_rows = [{"pair_id": "p1", "prediction": "Conflict"}]
            receipt_header = ev.RECEIPT_COLUMNS
            packet = base / "packet.jsonl"
            decisions = base / "decisions.json"
            receipt = base / "receipt.csv"

            def write(rows, dec, choice="same"):
                packet.write_text("\n".join(json.dumps(x) for x in rows) + "\n", encoding="utf-8")
                decisions.write_text(json.dumps(dec), encoding="utf-8")
                with receipt.open("w", encoding="utf-8", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=receipt_header)
                    w.writeheader()
                    w.writerow(dict(pair_id="p1", split="supplement_diagnostic", category="work",
                                    left_id="l", right_id="r", annotation_status="reviewed",
                                    human_choice=choice, human_rationale="fixture rationale",
                                    reviewer_identity="synthetic fixture", reviewed_at="2026-11-01"))

            write(packet_rows, decision_rows)
            self.assertEqual(ev.validate_receipt(packet, decisions, receipt, set())[1]["reviewedRows"], 1)
            write(packet_rows * 2, decision_rows)
            with self.assertRaisesRegex(ValueError, "duplicate pair IDs"):
                ev.validate_receipt(packet, decisions, receipt, set())
            write(packet_rows, decision_rows * 2)
            with self.assertRaisesRegex(ValueError, "duplicate pair IDs"):
                ev.validate_receipt(packet, decisions, receipt, set())
            write(packet_rows, [{"pair_id": "stranger", "prediction": "accepted"}])
            with self.assertRaisesRegex(ValueError, "absent from packet"):
                ev.validate_receipt(packet, decisions, receipt, set())
            write(packet_rows, [])
            with self.assertRaisesRegex(ValueError, "lacks frozen prediction"):
                ev.validate_receipt(packet, decisions, receipt, set())

    def test_reviewed_at_requires_a_valid_export_date(self):
        ev = self.evaluation
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            packet, decisions, receipt = (base / "packet.jsonl", base / "decisions.json", base / "receipt.csv")
            packet.write_text(json.dumps({"pair_id": "p1", "category": "work", "left_id": "l",
                                          "right_id": "r", "split": "supplement_diagnostic"}) + "\n",
                               encoding="utf-8")
            decisions.write_text(json.dumps([{"pair_id": "p1", "prediction": "Accepted"}]), encoding="utf-8")
            with receipt.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=ev.RECEIPT_COLUMNS)
                w.writeheader()
                w.writerow(dict(pair_id="p1", split="supplement_diagnostic", category="work",
                                left_id="l", right_id="r", annotation_status="reviewed",
                                human_choice="same", human_rationale="synthetic fixture",
                                reviewer_identity="synthetic reviewer", reviewed_at="2026-invalid-date"))
            with self.assertRaisesRegex(ValueError, "date|reviewed_at"):
                ev.validate_receipt(packet, decisions, receipt, set())

    def test_cli_requires_and_enforces_freeze_bindings(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            packet = base / "packet.jsonl"
            decisions = base / "decisions.json"
            qualification = base / "qualification.json"
            split = base / "split.json"
            policy = base / "policy.json"
            receipt = base / "receipt.csv"
            freeze = base / "freeze.json"
            output = base / "output.json"
            packet.write_text(json.dumps({"pair_id": "fixture-pair", "category": "work",
                                          "left_id": "left", "right_id": "right",
                                          "split": "supplement_diagnostic"}) + "\n", encoding="utf-8")
            decisions.write_text(json.dumps([{"pair_id": "fixture-pair", "prediction": "Accepted"}]),
                                 encoding="utf-8")
            packet_hash = sha(packet)
            qualification.write_text(json.dumps({"pairs_sha256": packet_hash, "eligible_pairs": 1,
                                                  "excluded_pairs": 0}), encoding="utf-8")
            split.write_text(json.dumps({"pairs_sha256": packet_hash, "records": 1,
                                          "split": "supplement_diagnostic"}), encoding="utf-8")
            policy.write_text(json.dumps({"policy_version": "synthetic-only"}), encoding="utf-8")
            with receipt.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=self.evaluation.RECEIPT_COLUMNS)
                w.writeheader()
                w.writerow(dict(pair_id="fixture-pair", split="supplement_diagnostic", category="work",
                                left_id="left", right_id="right", annotation_status="", human_choice="",
                                human_rationale="", reviewer_identity="", reviewed_at=""))
            artifacts = {"packet": packet, "decisions": decisions, "qualification": qualification,
                         "split_manifest": split, "policy": policy}
            freeze.write_text(json.dumps({"schemaVersion": "phase5-supplement-freeze-v1",
                                          "sha256": {k: sha(v) for k, v in artifacts.items()}}),
                              encoding="utf-8")
            common = [sys.executable, str(PIPELINE), "--packet", str(packet), "--decisions", str(decisions),
                      "--receipt", str(receipt), "--qualification", str(qualification),
                      "--split-manifest", str(split), "--policy", str(policy)]

            missing = subprocess.run(common + ["--output", str(base / "missing-freeze.json")],
                                     cwd=ROOT, text=True, capture_output=True, check=False)
            self.assertNotEqual(missing.returncode, 0)
            self.assertIn("requires --freeze", missing.stderr)

            valid = subprocess.run(common + ["--freeze", str(freeze), "--output", str(output)],
                                   cwd=ROOT, text=True, capture_output=True, check=False)
            self.assertEqual(valid.returncode, 0, valid.stdout + valid.stderr)
            result = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(result["evidenceClass"], "RECEIPT_VALIDATION_ONLY_NO_HUMAN_METRICS")
            self.assertEqual(result["accounting"]["reviewedRows"], 0)
            self.assertEqual(result["freezeSha256"], {k: sha(v) for k, v in artifacts.items()})

            policy.write_text(json.dumps({"policy_version": "tampered-synthetic-only"}), encoding="utf-8")
            tampered = subprocess.run(common + ["--freeze", str(freeze), "--output", str(base / "tampered.json")],
                                       cwd=ROOT, text=True, capture_output=True, check=False)
            self.assertNotEqual(tampered.returncode, 0)
            self.assertIn("frozen policy SHA-256 mismatch", tampered.stderr)

    def test_synthetic_outcome_accounting_covers_both_truths_and_uncertainty(self):
        ev = self.evaluation
        rows = [
            synthetic_row("same-accepted", "same", "Accepted"),
            synthetic_row("same-rejected", "same", "Rejected"),
            synthetic_row("same-conflict", "same", "Conflict", "conflict"),
            synthetic_row("same-unresolved", "same", "Unresolved", "unresolved"),
            synthetic_row("same-abstain", "same", "Abstain", "abstain"),
            synthetic_row("different-accepted", "different", "Accepted"),
            synthetic_row("different-rejected", "different", "Rejected"),
            synthetic_row("different-conflict", "different", "Conflict", "conflict"),
            synthetic_row("different-unresolved", "different", "Unresolved", "unresolved"),
            synthetic_row("different-abstain", "different", "Abstain", "abstain"),
            synthetic_row("insufficient-abstain", "insufficient", "Abstain", "abstain"),
        ]
        result = ev.metric(rows)
        self.assertEqual((result["tp"], result["fp"], result["decidedFn"], result["tn"]), (1, 1, 1, 1))
        self.assertEqual(result["positiveCaptureDenominator"], 5)
        self.assertEqual(result["positiveCaptureRecall"], 0.2)
        self.assertEqual(result["missedPositiveInUncertainty"], 3)
        self.assertEqual(result["humanInsufficient"], 1)
        # Uncertain outcomes on human-negative rows need their own explicit count.
        self.assertEqual(result.get("humanDifferentInUncertainty"), 3)
        self.assertEqual(result["selectiveF1"], 0.5,
                         "selective F1 must use selective recall, not capture over all positives")

    def test_packet_decision_wire_shape_is_accepted(self):
        packet_decision = {
            "pairId": "wire-pair", "candidateId": "fixture-candidate",
            "sourceId": "left", "targetId": "right",
            "decisionRecord": {
                "decision": "Accepted", "confidence": 0.99,
                "reasonCodes": ["path:exact-identifier"], "features": {},
            },
        }
        self.assertEqual(self.evaluation.outcome(packet_decision), "accepted")

    def test_flat_decision_record_contract_is_joinable(self):
        # The evaluator README documents either decisionRecord or a flat decision
        # record. This checks the full receipt-join normalization path, not only
        # outcome() on an unnormalized object.
        normalized = self.evaluation.normalize_decision({"pair_id": "flat", "decision": "Accepted"})
        self.assertEqual(normalized["prediction"], "Accepted")

    def test_nested_packet_decision_receipt_join_keeps_provenance(self):
        ev = self.evaluation
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            packet = base / "packet.jsonl"
            decisions = base / "decisions.json"
            receipt = base / "receipt.csv"
            packet.write_text(json.dumps({"pair_id": "nested-pair", "category": "researcher",
                                          "left_id": "left", "right_id": "right",
                                          "split": "supplement_diagnostic"}) + "\n", encoding="utf-8")
            decisions.write_text(json.dumps([{
                "pairId": "nested-pair", "candidateId": "candidate-7", "sourceId": "source-8",
                "targetId": "target-9", "decisionRecord": {
                    "decision": "Accepted", "confidence": 0.91,
                    "reasonCodes": ["path:probabilistic"],
                    "features": {"policy_score": 0.91}, "runId": "run-10",
                    "provenance": {"resolver": "synthetic", "modelVersion": "fixture"},
                },
            }]), encoding="utf-8")
            with receipt.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=ev.RECEIPT_COLUMNS)
                w.writeheader()
                w.writerow(dict(pair_id="nested-pair", split="supplement_diagnostic", category="researcher",
                                left_id="left", right_id="right", annotation_status="reviewed",
                                human_choice="different", human_rationale="fixture only",
                                reviewer_identity="synthetic reviewer", reviewed_at="2026-11-01"))
            rows, accounting = ev.validate_receipt(packet, decisions, receipt, set())
            self.assertEqual(accounting["reviewedRows"], 1)
            self.assertEqual(rows[0]["prediction"]["prediction"], "Accepted")
            summary = ev.summarize(rows)
            example = summary["examples"]["falsePositives"][0]
            self.assertEqual(example["candidateId"], "candidate-7")
            self.assertEqual(example["sourceId"], "source-8")
            self.assertEqual(example["targetId"], "target-9")
            self.assertEqual(example["runId"], "run-10")
            self.assertEqual(example["provenance"], {"resolver": "synthetic", "modelVersion": "fixture"})

    def test_undefined_metrics_are_null_with_reason_when_no_positive_humans(self):
        result = self.evaluation.metric([
            synthetic_row("neg-reject", "different", "Rejected"),
            synthetic_row("insufficient", "insufficient", "Conflict", "conflict"),
        ])
        self.assertIsNone(result["positiveCaptureRecall"])
        self.assertEqual(result["undefinedReasons"]["positiveCaptureRecall"], "no-human-same-labels")
        self.assertIsNone(result["selectivePrecision"])

    def test_sensitivity_replay_preserves_all_terminal_decisions(self):
        ev = self.evaluation
        rows = [
            synthetic_row("terminal-accept", "same", "Accepted", "exact-identifier"),
            synthetic_row("terminal-conflict", "different", "Conflict", "conflict"),
            synthetic_row("terminal-abstain", "same", "Abstain", "abstain"),
            synthetic_row("terminal-unresolved", "different", "Unresolved", "unresolved"),
        ]
        result = ev.summarize(rows)["sensitivity"]
        grid = result["grid"]
        self.assertEqual(len(grid), 5)
        baseline = ev.metric(rows)
        for point in grid:
            replayed = point["byCategory"]["work"]
            for field in ("outcomes", "tp", "fp", "decidedFn", "tn", "reviewedDenominator"):
                self.assertEqual(replayed[field], baseline[field],
                                 f"terminal fixture changed {field} at {point['acceptedThreshold']}")

    def test_sensitivity_replays_only_real_nonterminal_probabilistic_scores(self):
        ev = self.evaluation
        rows = [
            synthetic_row("score-high", "same", "Accepted"),
            synthetic_row("score-middle", "different", "Unresolved"),
            synthetic_row("score-low", "same", "Rejected"),
            synthetic_row("missing-score", "same", "Unresolved"),
            synthetic_row("missing-context", "same", "Accepted"),
            synthetic_row("ineligible", "different", "Rejected"),
            synthetic_row("terminal-abstain", "different", "Abstain", "abstain"),
            synthetic_row("terminal-conflict", "same", "Conflict", "conflict"),
            synthetic_row("terminal-exact", "different", "Rejected", "exact-identifier"),
        ]
        scored = {"score-high": 0.96, "score-middle": 0.75, "score-low": 0.20}
        for row in rows:
            feature = row["prediction"]["features"]
            if row["pair_id"] in scored:
                feature["policy_score"] = scored[row["pair_id"]]
            elif row["pair_id"] == "missing-context":
                feature.update(policy_score=0.99, source_context_missing=1)
            elif row["pair_id"] == "ineligible":
                feature.update(policy_score=0.99, eligibility_flag=0)
            elif row["pair_id"] == "missing-score":
                feature["source_context_missing"] = 1

        result = ev.summarize(rows)["sensitivity"]
        self.assertEqual(result["eligibleProbabilisticRows"], 3)
        self.assertEqual(result["status"], "computed-fixed-grid")
        self.assertEqual(len(result["grid"]), 5)
        frozen_ids = {"missing-score", "missing-context", "ineligible", "terminal-abstain",
                      "terminal-conflict", "terminal-exact"}
        frozen = {row["pair_id"]: ev.outcome(row["prediction"]) for row in rows if row["pair_id"] in frozen_ids}
        for point in result["grid"]:
            self.assertEqual(point["baseline"], point["acceptedThreshold"] == 0.90 and point["rejectedThreshold"] == 0.30)
            counts = point["byCategory"]["work"]["outcomes"]
            self.assertEqual(point["byCategory"]["work"]["reviewedDenominator"], len(rows))
            self.assertEqual(counts["conflict"], 1)
            self.assertEqual(counts["abstention"], 1)
            self.assertEqual(counts["accepted"], 3 if point["acceptedThreshold"] < 0.75 else 2)
            self.assertEqual(counts["rejected"], 3)
            self.assertEqual(counts["unresolved"], 1 if point["acceptedThreshold"] < 0.75 else 2)
        self.assertEqual(frozen["terminal-conflict"], "conflict")
        self.assertEqual(frozen["terminal-abstain"], "abstention")

    def test_selective_f1_and_undefined_zero_denominators(self):
        result = self.evaluation.metric([
            synthetic_row("tp", "same", "Accepted"),
            synthetic_row("fp", "different", "Accepted"),
            synthetic_row("fn", "same", "Rejected"),
            synthetic_row("tn", "different", "Rejected"),
        ])
        self.assertEqual(result["selectivePrecision"], 0.5)
        self.assertEqual(result["selectiveRecallAmongDecidedPositives"], 0.5)
        self.assertEqual(result["selectiveF1"], 0.5)
        zero_precision_and_recall = self.evaluation.metric([
            synthetic_row("different-accepted-only", "different", "Accepted"),
            synthetic_row("same-rejected-only", "same", "Rejected"),
        ])
        self.assertEqual(zero_precision_and_recall["tp"], 0)
        self.assertEqual(zero_precision_and_recall["fp"], 1)
        self.assertEqual(zero_precision_and_recall["decidedFn"], 1)
        self.assertEqual(zero_precision_and_recall["selectivePrecision"], 0)
        self.assertEqual(zero_precision_and_recall["selectiveRecallAmongDecidedPositives"], 0)
        self.assertEqual(zero_precision_and_recall["selectiveF1"], 0)
        empty_positive = self.evaluation.metric([synthetic_row("neg", "different", "Rejected")])
        self.assertIsNone(empty_positive["positiveCaptureRecall"])
        self.assertIsNone(empty_positive["selectivePrecision"])
        self.assertIsNone(empty_positive["selectiveRecallAmongDecidedPositives"])
        self.assertIsNone(empty_positive["selectiveF1"])
        self.assertEqual(empty_positive["undefinedReasons"]["positiveCaptureRecall"], "no-human-same-labels")
        self.assertEqual(empty_positive["undefinedReasons"]["selectiveF1"], "precision-or-recall-undefined")


if __name__ == "__main__":
    unittest.main(verbosity=2)
