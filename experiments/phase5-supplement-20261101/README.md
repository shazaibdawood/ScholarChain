# Phase 5 supplemental evaluator (prepared 2026-11-01)

This folder contains a deterministic Python evaluator. It reads frozen packet records, frozen resolver decisions, and a human receipt. It never invokes the resolver, recalculates production decisions, or calls an LLM.

## Modes

Historical continuity diagnostic (old annotations are reused only as explicitly labeled development evidence):

```powershell
python experiments/phase5-supplement-20261101/evaluate_supplement.py `
  --diagnostic-ledger reports/experiments/phase5-human-evaluation-01/reviewed-joined-ledger.json `
  --output reports/experiments/phase5-supplement-20261101/diagnostic-summary-20261101.json
```

Contract-only fixture demonstration, using only synthetic IDs and synthetic annotations:

```powershell
python experiments/phase5-supplement-20261101/evaluate_supplement.py `
  --packet experiments/phase5-supplement-20261101/fixtures/synthetic/pairs.jsonl `
  --decisions experiments/phase5-supplement-20261101/fixtures/synthetic/decisions.json `
  --receipt experiments/phase5-supplement-20261101/fixtures/synthetic/receipt.csv `
  --synthetic-fixture `
  --output reports/experiments/phase5-supplement-20261101/synthetic-contract-check.json
```

The separate `blank-receipt.csv` fixture demonstrates validation-only accounting. Both synthetic outputs are marked as fixtures and must never be represented as human evaluation evidence.

Frozen actual packet and resolver output (before human labels):

```powershell
python experiments/phase5-supplement-20261101/evaluate_supplement.py `
  --packet datasets/phase5/supplement-20261101/pairs.jsonl `
  --decisions reports/experiments/phase5-supplement-20261101/frozen-decisions.json `
  --receipt experiments/phase5-supplement-20261101/blank-receipt-20261102.csv `
  --qualification datasets/phase5/supplement-20261101/qualification.json `
  --split-manifest datasets/phase5/supplement-20261101/split-manifest.json `
  --policy reports/experiments/phase5-supplement-20261101/frozen-policy.json `
  --freeze reports/experiments/phase5-supplement-20261101/freeze.json `
  --output reports/experiments/phase5-supplement-20261101/blank-receipt-validation-20261102.json
```

This actual blank-receipt validation is complete and reports 24 joined rows, 0 reviewed rows, and no metrics. For a future completed human export, run the same command with `--receipt reports/experiments/phase5-supplement-20261101/human-receipt.csv` and a new output such as `--output reports/experiments/phase5-supplement-20261101/evaluation-human-<date>.json`. The frozen inputs and freeze manifest must remain identical; never write labels into the prediction-generation path. The freeze schema is `{"schemaVersion":"phase5-supplement-freeze-v1","sha256":{"packet":"<64 lowercase hex>","decisions":"<64 lowercase hex>","qualification":"<64 lowercase hex>","split_manifest":"<64 lowercase hex>","policy":"<64 lowercase hex>"}}`. `freeze.json` contains exactly these five artifact hashes and was created before human labels. The policy artifact records the canonical unchanged `Resolution.scala` hash, `phase5-provisional-v4`, `phase5-features-v3`, thresholds 0.90/0.30, and supplementary source/map/selection/runtime provenance hashes.

Current preparation inventory: 24 pairs (8 Work, 16 Researcher); actual outcomes are 6 Rejected, 10 Unresolved, and 8 Conflict. Resolver paths are 14 probabilistic, 2 unresolved-missing-evidence, and 8 conflict; no deterministic or LLM-adjudicated paths occurred. Work includes 8 newly selected nonexact lexical-confusability pairs; 22 shared-DOI Work candidates were in the prior reviewed set and were not repeated. Researcher source publication-context overlap is 6 of 18 contexts; canonical author-ID and ORCID overlap with prior reviewed rows is 0/0. These are diagnostic strata, not unseen or representative validation. No gold labels or human metrics exist yet.

## Validation and joins

The input receipt must use the ten columns exported by the existing human review process: `pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at`. Choices are restricted to the importer schema (`same`/`same entity`, `different`/`different entity`, and `insufficient`/`insufficient evidence`/`ambiguous`). Reviewed rows need rationale, reviewer identity, and a valid ISO calendar date (`YYYY-MM-DD`) or ISO-8601 date-time. Entirely blank receipt rows remain unreviewed; partially filled or unsupported rows fail closed. The qualification and split files must both bind the packet hash and agree with packet row count/split; declared exclusions must identify actual packet IDs. Qualification exclusions are excluded. The join key is the exact frozen `pair_id`; duplicate packet IDs, duplicate decision IDs, duplicate receipt IDs, foreign decision/receipt IDs, packet membership mismatch, and missing predictions for reviewed rows stop the run. It consumes actual packet resolver output whose decision is in `decisionRecord` or a flat `decision`/`prediction` record; it does not approximate predictions.

## Report semantics

Reports retain the full number of reviewed human rows by category and path. They include accepted/rejected/conflict/unresolved/abstention outcome counts, decision coverage, TP/FP/decided-FN/TN, human-uncertain outcomes, and uncertainty split by both human truth and system outcome. Uncertain outcomes never become TN or FN. A decided FN is a human-same pair that the resolver rejected. Human-same pairs ending in conflict, unresolved, or abstention remain missed positives for **positive capture recall** (`TP / every reviewed human-same pair`) and are separately reported as positive uncertainty. Accepted-match precision uses accepted outcomes with binary human labels. Selective precision/recall/F1 use decided binary rows only. Undefined values are JSON `null` and carry a reason.

Every observed FP, decided FN, and positive-uncertainty example is included with pair ID, outcome path, reason codes, feature values, candidate/source/target IDs and resolver provenance when supplied. There is no ten-example cap; an empty error list means none were observed, not that the metric was omitted.

The original sensitivity grid (0.90/0.30, 0.85/0.30, 0.80/0.30, 0.70/0.30, 0.60/0.30) replays only rows with a real probabilistic path and numeric policy score, while eligibility, missing-context, abstention, conflict and terminal path outcomes remain fixed. It is descriptive and never chooses a threshold. If no eligible scored probabilistic row exists, the grid is reported as not applicable.

## Current provenance boundary

`reports/experiments/phase5-supplement-20261101/diagnostic-summary-20261101-v3.json` is a separate diagnostic derived from the prior 240-row joined ledger. The prior labels and predictions are development diagnostic evidence for this continuation and are not unseen validation. The report records the input ledger SHA-256 and lineage. The existing Phase 5 reports and preserved human CSV/packet/prediction/qualification artifacts were read as provenance inputs and were not changed.
