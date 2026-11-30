# Phase 4 repair-01 independent fixtures

These fixtures are synthetic and immutable by convention. They target the three
repair findings without changing the original `tests/phase4/fixtures` corpus.

`generate.py` writes independent source inputs, candidate BlockEntity permutations,
and an expectation manifest. The candidate permutations contain the same multiset
in different orders; the validator compares complete records, including IDs,
features, contextual references, provenance, and multiplicity.

The oversized team inputs use 12 and 20 authors with a configured warning
threshold of 4. Expected pair counts are 66 and 190. The expected contract is
complete pair emission with bounded/streaming production, so no pair is marked as
excluded merely because the warning threshold was crossed.

## Repair fixture history

The original V1 candidate permutations are preserved as the first decoder-failure
fixture. V2 added explicit optional and schema fields but still failed runtime
decoding; V3 corrected work-author mention IDs but exposed that top-level
`BlockEntity.mentions` also needed correction. V4 is the final valid candidate
fixture and recursively sanitizes both mention collections and their provenance.

The original source payloads and failed permutations are frozen. The generator
preserves those historical inputs; V4 is produced by the explicit V4 upgrade
path and is the fixture used by the final actual Hadoop run. The validator's
`pipeline` mode reads the graph-export output and summary counters, while its
`candidates` mode compares all output rows across three runs, then checks the
candidate and structured conflict-report contracts.
