# Human-label evaluation importer

`GoldEvaluationCli` consumes the frozen packet `pairs.jsonl`, a human annotation CSV, and the resolver's `PacketDecision` JSON array (JSONL is also accepted). Each decision has `pairId`, `candidateId`, mapped core `sourceId`/`targetId`, and `decisionRecord`. Human labels retain original packet pair IDs until membership validation completes, then join to the mapped core IDs.

The actual UI export columns are `pair_id,split,category,recommended_final,left_id,right_id,source_basis,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at,left_evidence_json,right_evidence_json`. Label and packet versions are supplied as immutable CLI metadata; they are not added to the CSV.

Run it locally with:

```text
sbt "entityResolution/runMain edu.uic.scholarchain.entityresolution.GoldEvaluationCli --packet datasets/phase5/review/pairs.jsonl --annotations datasets/phase5/review/annotation.csv --decisions frozen-decisions.jsonl --packet-version gold-v1 --manifest-hash 1766c83502182471ec677aa99148c295e5b6b441760d832f84a283cc5d9805a7 --output evaluation-summary.json"
```

Rows are accepted only when they belong to the frozen packet, carry a reviewed/verified/accepted `annotation_status`, explicit human choice, rationale, reviewer, and ISO-like review date. The importer hashes the packet bytes and compares that digest with the supplied immutable metadata. The command fails its final gate until at least 200 reviewed rows cover both Work and Researcher categories. It never infers labels from decisions.

Use `Evaluation.sensitivity` with a predeclared grid such as `Vector(0.50, 0.60, 0.70, 0.80, 0.90)` for reporting only. The grid changes score-based terminal outcomes while preserving exact identifier, deterministic bibliographic, conflict, and LLM-adjudicated decisions; it must not select a final policy from holdout labels. `Evaluation.errorRows` reports observed errors, up to ten after counting the actual available errors.
