# Phase 16 metric contract addendum

This addendum clarifies the Phase16 scorer contracts. It does not change or
replace the frozen [README](README.md) bytes or any accepted metric output.

## Entity-resolution coverage

`prediction_coverage` is the count of rows with a binary `match` or `nonmatch`
prediction divided by eligible rows. It is independent of whether a gold label
is present. `binary_prediction_count` is also returned at the global,
`by_path`, and `by_category` levels; each group reports
`binary_prediction_coverage` against that group's eligible rows.

`label_evaluable_decision_count` counts binary predictions whose row also has
a known `match` or `nonmatch` gold label. `label_evaluable_coverage` divides
that count by eligible rows. The legacy `coverage` key retains this value and
returns `coverage_definition` with the explicit definition
`label-evaluable binary decisions / eligible rows`. These label-evaluable
counts and rates are also present globally and in each path/category group.
Rows with absent labels remain unknown truth: they do not contribute TP, FP,
FN, or TN. Rows without a binary prediction do not count as decided.

## Human export label scope

The accepted `same`, `different`, and `insufficient` human labels are entity
resolution identity judgments only. Despite the frozen README's inherited
wording referring to an entity/answer, that word does not define a human answer
claim support, usefulness, clarity, or relevance rubric. This addendum
supersedes that wording. Those answer and retrieval judgments require their
own explicit policy and genuinely human supplied labels. No ratings or labels
are created by this clarification.

## Benchmark evidence status

The primary `validate_metric_contract` statuses are `measured`, `reused`,
`synthetic test only`, `pending`, and `unsupported`. Legacy `observed`,
`synthetic`, and `unknown` inputs are accepted as explicit aliases for
`measured`, `synthetic test only`, and `unsupported`, respectively. The
validator returns both `raw_status` and `normalized_status` (and retains
`status` as the normalized value), so alias normalization is visible. Other
status values are rejected. This vocabulary records evidence classification;
it does not make a metric measured or validate the underlying evidence.
