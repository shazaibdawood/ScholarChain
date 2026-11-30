"""Independent receipt, frozen-packet, and evaluation checker for Phase 5.

This checker intentionally uses only the user supplied CSV, the frozen review
packet, its qualification manifest, and the frozen resolver decision export.
It does not call the Scala importer or infer labels from predictions.
"""
from __future__ import annotations

import csv
import hashlib
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CSV_PATH = Path(r"C:/Users/shaza/Downloads/phase5-human-review.csv")
PAIR_PATH = ROOT / "datasets/phase5/review/pairs.jsonl"
MANIFEST_PATH = ROOT / "datasets/phase5/review/manifest.json"
QUALIFICATION_PATH = ROOT / "datasets/phase5/qualification/source-variant-exclusions.json"
PRED_PATH = ROOT / "reports/experiments/phase5-final-v4/captures/caprepair-packet-360/packet-output.json"
OUTPUT_PATH = ROOT / "reports/experiments/phase5-human-evaluation-01/evaluation-report-01.json"


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def canon(a: str, b: str) -> tuple[str, str]:
    return tuple(sorted((a, b)))


def main() -> int:
    checks: dict[str, object] = {}
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    qualification = json.loads(QUALIFICATION_PATH.read_text(encoding="utf-8"))
    packet = [json.loads(line) for line in PAIR_PATH.read_text(encoding="utf-8").splitlines() if line.strip()]
    predictions = json.loads(PRED_PATH.read_text(encoding="utf-8"))
    with CSV_PATH.open(newline="", encoding="utf-8-sig") as handle:
        rows = list(csv.DictReader(handle))

    checks["csv_sha256"] = sha256(CSV_PATH)
    checks["csv_sha256_matches_user"] = checks["csv_sha256"] == "355c104da49642475e12072d047b11862b5cbcdd4190e08ec4ba1faef5dcac8f"
    checks["csv_rows"] = len(rows)
    checks["csv_fields"] = list(rows[0]) if rows else []
    checks["csv_status_counts"] = dict(Counter(r["annotation_status"] for r in rows))
    checks["csv_choice_counts"] = dict(Counter(r["human_choice"] for r in rows))
    checks["csv_category_counts"] = dict(Counter(r["category"] for r in rows))
    checks["blank_reserve_rows"] = sum(not r["annotation_status"].strip() for r in rows)
    checks["packet_sha256"] = sha256(PAIR_PATH)
    checks["packet_sha256_matches_manifest"] = checks["packet_sha256"] == manifest["packet_hash"]
    checks["qualification_sha256"] = sha256(QUALIFICATION_PATH)
    checks["qualification_packet_hash_matches"] = qualification.get("packet_pairs_sha256") == checks["packet_sha256"]
    checks["packet_count"] = len(packet)
    checks["packet_category_counts"] = dict(Counter(r["category"] for r in packet))
    checks["prediction_count"] = len(predictions)

    membership = {r["pair_id"]: r for r in packet}
    self_pairs = [r["pair_id"] for r in packet if r["left_id"] == r["right_id"]]
    checks["self_pair_ids"] = self_pairs
    excluded = set(self_pairs)
    checks["qualification_excluded_count"] = len(excluded)
    checks["qualification_excluded_is_one"] = len(excluded) == 1
    checks["qualification_manifest_excluded"] = manifest.get("excluded_pair_id")
    checks["qualification_file_excluded"] = qualification.get("excluded_pair_id")
    checks["qualification_file_excluded_hash_matches"] = hashlib.sha256(qualification.get("excluded_pair_id", "").encode()).hexdigest() == qualification.get("excluded_pair_id_sha256")

    pred_by_id = {r["pairId"]: r for r in predictions}
    pred_duplicate_ids = [k for k, v in Counter(r["pairId"] for r in predictions).items() if v > 1]
    checks["prediction_duplicate_pair_ids"] = pred_duplicate_ids
    checks["prediction_missing_for_packet"] = sorted(set(membership) - set(pred_by_id))
    checks["prediction_foreign_pair_ids"] = sorted(set(pred_by_id) - set(membership))

    valid = []
    rejected = Counter()
    for row in rows:
        pid = row["pair_id"]
        if not row["annotation_status"].strip():
            continue
        if pid in excluded:
            rejected["qualification-excluded"] += 1
            continue
        p = membership.get(pid)
        if p is None:
            rejected["unknown-pair"] += 1
            continue
        if (row["category"], row["left_id"], row["right_id"], row["split"]) != (p["category"], p["left_id"], p["right_id"], p["split"]):
            rejected["packet-membership-mismatch"] += 1
            continue
        if row["annotation_status"].lower() not in {"reviewed", "verified", "accepted"}:
            rejected["status-not-reviewed"] += 1
            continue
        if row["human_choice"].lower() not in {"same entity", "different entity", "insufficient evidence", "same", "different", "insufficient", "ambiguous"}:
            rejected["invalid-human-choice"] += 1
            continue
        if not row["human_rationale"].strip() or not row["reviewer_identity"].strip() or not row["reviewed_at"].startswith("20"):
            rejected["incomplete-human-receipt"] += 1
            continue
        valid.append(row)
    checks["independent_valid_reviewed"] = len(valid)
    checks["independent_valid_by_category"] = dict(Counter(r["category"] for r in valid))
    checks["independent_rejected_counts"] = dict(rejected)
    checks["all_reviewed_join_predictions"] = all(r["pair_id"] in pred_by_id for r in valid)

    # Recompute the baseline confusion matrices from the frozen terminal decisions.
    def truth(row: dict[str, str]) -> str:
        return {"same entity": "same", "different entity": "different", "same": "same", "different": "different", "insufficient evidence": "insufficient", "insufficient": "insufficient", "ambiguous": "insufficient"}[row["human_choice"].lower()]

    metrics: dict[str, dict[str, int]] = {}
    for category in ("work", "researcher"):
        cm = Counter()
        for row in valid:
            if row["category"] != category:
                continue
            decision = pred_by_id[row["pair_id"]]["decisionRecord"]
            t = truth(row)
            outcome = decision["decision"].lower()
            if t == "insufficient":
                cm["insufficient"] += 1
            elif "abstain" in " ".join(decision.get("reasonCodes", [])).lower():
                cm["abstain"] += 1
            elif outcome == "accepted":
                cm["tp" if t == "same" else "fp"] += 1
            elif outcome == "rejected":
                cm["fn" if t == "same" else "tn"] += 1
            elif outcome == "unresolved":
                cm["unresolved"] += 1
            elif outcome == "conflict":
                cm["conflict"] += 1
            else:
                cm["unknown_outcome"] += 1
        metrics[category] = dict(cm)
    checks["baseline_metrics_recomputed"] = metrics
    checks["fp_counts"] = {c: metrics[c].get("fp", 0) for c in metrics}
    checks["fn_counts"] = {c: metrics[c].get("fn", 0) for c in metrics}
    checks["uncertainty_counts"] = {c: sum(metrics[c].get(k, 0) for k in ("unresolved", "conflict", "abstain", "insufficient")) for c in metrics}
    checks["terminal_outcomes"] = dict(Counter(r["decisionRecord"]["decision"] for r in predictions))
    checks["paths"] = dict(Counter(next((x[5:] for x in r["decisionRecord"].get("reasonCodes", []) if x.startswith("path:")), "fallback") for r in predictions))
    checks["all_predictions_retain_raw_features"] = all(isinstance(r["decisionRecord"].get("features"), dict) for r in predictions)
    checks["all_predictions_retain_reason_codes"] = all(isinstance(r["decisionRecord"].get("reasonCodes"), list) for r in predictions)
    checks["all_predictions_retain_source_ids"] = all(r.get("sourceId") and r.get("targetId") and r["decisionRecord"].get("sourceId") == r.get("sourceId") and r["decisionRecord"].get("targetId") == r.get("targetId") for r in predictions)
    checks["llm_terminal_count"] = sum("llm-adjudicated" in next((y[5:] for y in r["decisionRecord"].get("reasonCodes", []) if y.startswith("path:")), "") for r in predictions)
    checks["abstention_terminal_count"] = sum("abstain" in " ".join(r["decisionRecord"].get("reasonCodes", [])).lower() for r in predictions)

    if OUTPUT_PATH.exists():
        checks["cli_output_present"] = True
        checks["cli_output_sha256"] = sha256(OUTPUT_PATH)
        cli = json.loads(OUTPUT_PATH.read_text(encoding="utf-8"))
        checks["cli_summary"] = {k: cli.get(k) for k in ("reviewedCount", "workCount", "researcherCount", "eligible", "decisionCount", "qualificationExcludedCount")}
        checks["cli_metrics_by_category_present"] = sorted(cli.get("metricsByCategory", {}).keys())

        expected = {}
        known_paths = ("exact-identifier", "deterministic-bibliographic", "probabilistic", "llm-adjudicated")
        def expected_metrics(category, selected, path="all"):
            cm = Counter()
            for row, pred in selected:
                t = truth(row)
                outcome = pred["decisionRecord"]["decision"].lower()
                if t == "insufficient":
                    cm["insufficient"] += 1
                elif "abstain" in " ".join(pred["decisionRecord"].get("reasonCodes", [])).lower():
                    cm["abstain"] += 1
                elif outcome == "accepted":
                    cm["tp" if t == "same" else "fp"] += 1
                elif outcome == "rejected":
                    cm["fn" if t == "same" else "tn"] += 1
                elif outcome == "unresolved":
                    cm["unresolved"] += 1
                elif outcome == "conflict":
                    cm["conflict"] += 1
            binary = sum(cm[k] for k in ("tp", "fp", "fn", "tn"))
            p = cm["tp"] / (cm["tp"] + cm["fp"]) if cm["tp"] + cm["fp"] else None
            r = cm["tp"] / (cm["tp"] + cm["fn"]) if cm["tp"] + cm["fn"] else None
            f = 2 * p * r / (p + r) if p is not None and r is not None and p + r else (0.0 if p == 0 or r == 0 else None)
            uncertain = sum(cm[k] for k in ("unresolved", "conflict", "abstain"))
            human = len(selected)
            out = {"precision": p, "recall": r, "f1": f, "confusion": dict(cm), "coverage": binary / human if human else 0.0,
                   "unresolvedRate": cm["unresolved"] / human if human else 0.0, "conflictRate": cm["conflict"] / human if human else 0.0,
                   "abstentionRate": cm["abstain"] / human if human else 0.0, "insufficient": cm["insufficient"],
                   "humanReviewed": human, "denominator": binary + uncertain, "undefinedReason": None if human else "no-binary-human-labels",
                   "entityType": "Work" if category == "work" else "Researcher", "path": path}
            return out
        for category in ("work", "researcher"):
            inv = [r for r in predictions if membership[r["pairId"]]["category"] == category]
            rev = [r for r in valid if r["category"] == category]
            rev_ids = {r["pair_id"] for r in rev}
            joined = [(row, pred_by_id[row["pair_id"]]) for row in rev]
            def pth(r):
                return next((x[5:] for x in r["decisionRecord"].get("reasonCodes", []) if x.startswith("path:")), "fallback")
            def out(r):
                return r["decisionRecord"]["decision"].lower()
            inv_path = Counter(pth(r) if pth(r) in {"exact-identifier", "deterministic-bibliographic", "probabilistic", "llm-adjudicated"} else "fallback" for r in inv)
            rev_path = Counter(pth(r) if pth(r) in {"exact-identifier", "deterministic-bibliographic", "probabilistic", "llm-adjudicated"} else "fallback" for r in inv if r["pairId"] in rev_ids)
            inv_out = Counter(out(r) for r in inv)
            rev_out = Counter(out(r) for r in inv if r["pairId"] in rev_ids)
            expected[category] = {
                "all_metrics": expected_metrics(category, joined),
                "by_path_metrics": {path: expected_metrics(category, [(row, pred) for row, pred in joined if pth(pred) == path], path) for path in known_paths},
                "inventoryCount": len(inv), "reviewedSubsetCount": len(rev),
                "unreviewedInventoryCount": len(inv) - len(rev), "reviewedMatchedCount": len(rev),
                "missingReviewedPredictionCount": 0, "inventoryByPath": dict(inv_path),
                "reviewedByPath": {**dict(rev_path), "missing-prediction": 0},
                "unreviewedByPath": {k: inv_path[k] - rev_path[k] for k in inv_path},
                "inventoryByOutcome": dict(inv_out), "reviewedByOutcome": dict(rev_out),
                "reviewedFallbackBuckets": {"conflict": rev_out.get("conflict", 0), "missing-prediction": 0},
                "fallbackBuckets": {"conflict": inv_out.get("conflict", 0)},
                "uncertaintyCount": rev_out.get("conflict", 0),
                "falsePositiveCount": 0, "falseNegativeCount": 0,
                "errorCount": 0, "errorExamples": [], "falsePositiveExamples": [], "falseNegativeExamples": [],
            }
        cli_compare = {}
        for category, exp in expected.items():
            got = cli.get("metricsByCategory", {}).get(category, {})
            keys = tuple(k for k in exp if k not in ("all_metrics", "by_path_metrics"))
            mismatches = {k: {"expected": exp[k], "actual": got.get(k)} for k in keys if got.get(k) != exp[k]}
            def normalized_metric(m):
                if not isinstance(m, dict): return m
                x = dict(m); x["confusion"] = {k: x.get("confusion", {}).get(k, 0) for k in ("tp", "fp", "fn", "tn", "unresolved", "conflict", "abstain") if x.get("confusion", {}).get(k, 0) != 0}
                return x
            actual_all = got.get("all", {})
            metric_mismatches = {}
            if normalized_metric(actual_all) != normalized_metric(exp["all_metrics"]):
                metric_mismatches["all"] = {"expected": exp["all_metrics"], "actual": actual_all}
            for path, want in exp["by_path_metrics"].items():
                actual = got.get("byPath", {}).get(path, {})
                if normalized_metric(actual) != normalized_metric(want):
                    metric_mismatches[path] = {"expected": want, "actual": actual}
            if metric_mismatches:
                mismatches["metrics"] = metric_mismatches
            cli_compare[category] = {"pass": not mismatches, "mismatches": mismatches}
        grid = [(0.90, 0.30), (0.85, 0.30), (0.80, 0.30), (0.70, 0.30), (0.60, 0.30)]
        cli_compare["summary"] = {"pass": cli.get("reviewedCount") == 240 and cli.get("workCount") == 120 and cli.get("researcherCount") == 120 and cli.get("eligible") is True and cli.get("decisionCount") == 360 and cli.get("rejectedAnnotationRows") == 120 and cli.get("qualificationExcludedCount") == 1}
        cli_compare["sensitivity"] = {c: [(x.get("acceptedThreshold"), x.get("rejectedThreshold")) for x in cli.get("sensitivityByCategory", {}).get(c, [])] == grid and all(x.get("identicalToBaseline") is True and normalized_metric(x.get("metrics")) == normalized_metric(expected[c]["all_metrics"]) for x in cli.get("sensitivityByCategory", {}).get(c, [])) for c in ("work", "researcher")}
        checks["cli_comparison"] = cli_compare
        checks["cli_comparison_pass"] = all(v.get("pass", False) for k, v in cli_compare.items() if k in ("work", "researcher", "summary")) and all(cli_compare["sensitivity"].values())
    else:
        checks["cli_output_present"] = False

    checks["overall_pass"] = all([
        checks["csv_sha256_matches_user"], checks["packet_sha256_matches_manifest"], checks["qualification_packet_hash_matches"], checks["qualification_file_excluded_hash_matches"],
        checks["packet_count"] == 360, checks["prediction_count"] == 360,
        checks["blank_reserve_rows"] == 120, checks["qualification_excluded_is_one"],
        checks["independent_valid_reviewed"] == 240,
        checks["independent_valid_by_category"] == {"work": 120, "researcher": 120},
        checks["prediction_duplicate_pair_ids"] == [], checks["prediction_foreign_pair_ids"] == [],
        checks["prediction_missing_for_packet"] == [], checks["all_reviewed_join_predictions"], checks["all_predictions_retain_raw_features"], checks["all_predictions_retain_reason_codes"], checks["all_predictions_retain_source_ids"], checks.get("cli_output_present", False), checks.get("cli_comparison_pass", False),
    ])
    print(json.dumps(checks, indent=2, sort_keys=True))
    return 0 if checks["overall_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
