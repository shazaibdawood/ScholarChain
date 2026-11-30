# Phase 5 entity resolution

The final candidate policy is `phase5-provisional-v4` and feature definitions are `phase5-features-v3`. They supersede the executed v1/v2 draft runs; no human gold labels or tuning results were read or used. Thresholds remain fixed provisional values and are not calibrated. `Phase5Resolver.resolve` consumes immutable Phase 4 `MatchCandidate` records and emits accepted, rejected, unresolved, conflict, and human-review streams. Pair keys are unordered and exact/reversed repeated observations are counted without inflating decisions.

Adjudication reason codes are closed and source supported: `name_match`, `coauthor_overlap`, `affiliation_overlap`, `identifier_agreement`, `bibliographic_agreement`, `name_disagreement`, `bibliographic_disagreement`, and `insufficient_evidence`. Accept/reject responses must include the original `sourceId` and `targetId`, cite fields belonging to both endpoints, and satisfy the computed predicate: name match `nameSimilarity >= .8`, name disagreement `<= .2`, coauthor or affiliation overlap `> 0`, identifier agreement requires a positive typed identifier feature, bibliographic agreement requires `titleSimilarity >= .8` and `yearAgreement > 0`, and bibliographic disagreement requires title similarity `<= .2` or year distance `> 1`. `insufficient_evidence` is abstention-only. Unsupported or uncited claims fail closed.

The loader accepts explicit Phase 4 graph-export paths, including gzip partitions. It retains every source-context line, enforces byte and record bounds before retaining additional records, and fails visibly on malformed match-candidate rows. The `maxFiles` budget is shared across roots and enforced while directory walks are consumed; the first excess eligible file stops discovery immediately. Its `file-bound-exceeded` count therefore reports the first observed excess, not a total for files that were deliberately not enumerated. Source provenance is carried from the candidate and variant records into decisions.

`PairSourceMap.load(path, runId)` imports the bounded `pair-source-map.jsonl` packet used by Phase 5 experiments. It preserves each original `pair_id` for label joins, derives only stable typed references from supplied DOI/ORCID/OpenAlex/source evidence, retains the source records in a typed context, and rejects rows containing human labels, status, or decision fields. It never treats a packet identifier as an identity claim.

Source provenance retains a supplied `retrieved_at` value verbatim. When the source omits it, the importer records the deterministic ISO-8601 epoch sentinel `1970-01-01T00:00:00Z` required by the core provenance contract and marks derivation as `phase5-packet-import:missing-retrieved-at`; it never substitutes wall-clock time.

Thresholds are provisional until human labels are versioned. No calibration or quality claim is made by this module. Human labels are represented by `HumanLabel`; `Evaluation.split` keeps entity groups disjoint and `Evaluation.metrics` reports undefined metrics as absent values with a reason.

Feature missingness is explicit: absent affiliations, years, titles, citation context, or coauthor evidence are omitted from the feature vector and cannot be treated as agreement. Work identifiers (DOI, arXiv, OpenAlex and repository URLs) are typed as work evidence; ORCID/OpenAlex-author identifiers are typed as researcher evidence. A shared publication identifier never establishes researcher identity. Source reliability scales probabilistic evidence and cannot prove a match. Hard conflicts remain conflicts even when an adjudicator responds accept.

Phase 4 metadata may optionally carry a source-provided `citationNeighborhood` vector. Citation overlap is used only when both works supply nonempty neighborhoods; absent neighborhoods remain missing evidence and are never synthesized.

Adjudication is an optional bounded interface. Responses must use original candidate IDs, valid decisions/confidence, and cited request evidence. Cache keys include input, prompt, model, and policy versions. Unavailable, invalid, abstaining, and exhausted requests preserve unresolved outcomes. The validator accepts an optional `maxBytes` cap, never above the 16 KiB wire ceiling; the CLI exposes the same setting through `--max-response-bytes` for fresh responses, cache hits, and cache output.

The local CLI takes explicit `--input` and `--output` paths, generates a valid `run-<UUID>` when omitted, and refuses to overwrite an existing output. Source evidence and decision traces remain in the emitted streams and human queue.

## Evaluation report contract

`Evaluation.reportTyped` is the category-safe entry point. The caller first uses
`Evaluation.typedJoin(packetDecisions, packet)`, which joins by frozen `pairId` and
copies the packet's typed `entityType`. Packet display IDs (`leftId`/`rightId`) and
internal `MatchDecision.sourceId`/`targetId` are retained separately; they are never
compared or inferred from incidental string prefixes.

`EvaluationReport` (`schemaVersion = evaluation-report-v2`) distinguishes the full prediction inventory from the reviewed
subset. `inventoryCount`, `reviewedSubsetCount`, `unreviewedInventoryCount`, and the
`inventoryByPath`, `reviewedByPath`, and `unreviewedByPath` maps reconcile each path
and the `fallback` bucket. Typed duplicate unordered decision IDs are counted once;
conflicting outcomes fail closed. `EvaluationError` records pair ID, both internal
decision IDs, truth, prediction, reason codes, and computed features. FP and FN totals
are separate, each retaining up to ten traceable examples; insufficient labels,
unresolved outcomes, conflicts, and abstentions remain uncertainty and are excluded
from FP/FN.

Sensitivity uses explicit `(acceptedThreshold, rejectedThreshold)` pairs through
`sensitivityGrid`. The frozen production baseline is `(0.90, 0.30)` and must appear
in every exported grid. `SensitivityPoint.identicalToBaseline` compares complete
outcome sequences and counts. Conflicts, exact and deterministic-bibliographic paths,
LLM paths, source-missing/eligibility failures, and abstentions remain terminal under
the grid; non-terminal probabilistic rows use `policy_score` and the explicit pair.
Blocked gold exports keep metrics empty while still serializing inventory, policy
metadata, and the declared sensitivity grid.

Inventory accounting is conserved as follows: `sum(inventoryByPath) = inventoryCount`,
`reviewedMatchedCount + unreviewedInventoryCount = inventoryCount` for matched reviewed
predictions, and `reviewedMatchedCount + missingReviewedPredictionCount = reviewed
canonical labels`. `fallbackBuckets` is only the subpartition of `inventoryByPath.fallback`
for unknown or unattributed paths. Known-path unresolved, conflict, and abstention rows
remain in their production path and are also available in `inventoryByOutcome`;
`reviewedFallbackBuckets` uses the same fallback classifier for matched reviewed rows and
adds the distinct `missing-prediction` count. Contradictory typed predictions fail closed
before a report is produced; resolver `Conflict` outcomes are valid uncertainty rows and
are not contradictory-input counts.

Metric denominators are explicit: `humanReviewed` and `reviewedSubsetCount` count
canonical reviewed labels, including insufficient judgments and labels with no prediction;
`all.denominator = humanReviewed - insufficient = tp + fp + fn + tn + unresolved +
conflict + abstain`. A recognized `byPath` denominator contains only binary labels with a
prediction in that path; missing predictions are represented in the all-scope
`missing-prediction` accounting. The reconciliation identities are
`sum(reviewedByPath) = reviewedSubsetCount` and
`sum(unreviewedByPath) = unreviewedInventoryCount`; the fallback review map includes its
fallback subpartition plus `missingReviewedPredictionCount` as a distinct key.
`inventoryByOutcome` and `reviewedByOutcome` are raw `MatchOutcome` counts and sum to
`inventoryCount` and `reviewedMatchedCount`; abstention is additionally classified by
reason and metric rate, so it must not be added to path counts. Precision and recall are
conditional on decided binary rows: `precision = tp / (tp + fp)` and
`recall = tp / (tp + fn)`; unresolved, conflicts, abstentions, and insufficient labels
remain outside those conditional numerators.
