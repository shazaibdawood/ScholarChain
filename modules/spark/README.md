# Phase 6 Spark analytics

`Phase6Main` is the native integration entry point. It reads Hadoop graph-export gzip JSONL relations from `nativeGraphRoot` and the ordinary Phase 5 `CliResolutionOutput` JSON from `resolutionPath`; it does not require precomputed canonical Parquet and never reads gold labels.

## Reproduction

Create a JSON configuration like this (paths may be local or Hadoop-compatible paths):

```json
{
  "nativeGraphRoot": "docs/agent-runs/phase-04/local-output/acquired/run=run-c241111a-9085-4764-a348-bbf951506d2f/snapshot=bounded-371e65562601f337/graph-export/schema_version=1",
  "resolutionPath": "target/phase6-entity-resolution/source-decisions.json",
  "outputRoot": "target/phase6-native-run",
  "policyPath": "modules/entity-resolution/src/main/resources/phase5-policy.conf",
  "codeRoot": "modules/spark/src/main/scala",
  "buildPath": "build.sbt",
  "startYear": 2000,
  "endYear": 2024,
  "runId": "run-01234567-89ab-4cde-8fab-0123456789ab",
  "sourceSnapshot": "bounded-371e65562601f337",
  "policyVersion": "phase5-provisional-v4",
  "missingYearPolicy": "exclude-temporal-retain-lineage",
  "partitions": 32,
  "maxComponentIterations": 100,
  "maxCommunityIterations": 20,
  "maxKCoreIterations": 100,
  "maxPathHops": 8,
  "maxFrontierRows": 1000000,
  "maxEvidencePerEdge": 32,
  "checkpointDir": "target/phase6-native-run/checkpoint",
  "windows": [
    {"label": "early", "startYear": 2000, "endYear": 2010},
    {"label": "late", "startYear": 2011, "endYear": 2024}
  ],
  "selectedQueries": [
    {"source": "researcher:scholarchain:phase6:<64-hex-id>", "target": "researcher:scholarchain:phase6:<64-hex-id>"}
  ]
}
```

`runId` must be a fresh UUID-v4 in the `run-xxxxxxxx-xxxx-4xxx-[89ab]xxx-xxxxxxxxxxxx` form. `policyPath`, `codeRoot`, and `buildPath` identify the real artifacts whose SHA-256 hashes are recorded in `manifests/run.json`; omit explicit hash overrides unless they are actual hashes. `checkpointDir` is optional but must be task-local and unique for the run. Windows are inclusive, each label must be nonblank with `startYear <= endYear`, and labels must be unique even when year ranges overlap.

The numeric bounds must satisfy: `partitions > 0`, `maxComponentIterations > 0`, `maxCommunityIterations > 0`, `maxKCoreIterations > 0`, `maxPathHops >= 0`, `maxFrontierRows > 0`, and `maxEvidencePerEdge > 0`. Selected queries use canonical researcher IDs emitted in the `researchers`/`nodes` outputs; native mention IDs are source observations, not query IDs. The runner emits `MissingSource`, `MissingTarget`, `SelfQuery`, `Found`, `Disconnected`, or `SearchLimitExhausted` path statuses.

Run the deployable class with the project’s pinned Spark runtime:

```text
Phase6Main --config phase6.json
```

The runner reads `author-paper`, `author-mention`, `pair-candidate`, `profile`, `work`, `topic`, `institution`, and `metadata` relations as either Hadoop gzip or plain JSONL `part-*` files. `work`, `author-paper`, and `pair-candidate` are required; optional profile/topic/institution/metadata relations become typed empty relations when absent. Accepted Phase 5 researcher/work decisions are the only identity links used; rejected, unresolved, and conflict decisions remain observation status and never merge identities. With zero accepted links, native mention/work identities receive stable `researcher:scholarchain:phase6:<sha256>` / `work:scholarchain:phase6:<sha256>` fallback IDs. Canonical authorships are unique by `(work_id, researcher_id)` while every source observation and position remains in `authorship-observations`; every Phase 5 decision remains in `resolution-decisions`.

The `researchers` relation includes `researcher_id`, `label`, `native_identity`, `is_profile_only`, `status`, `decision_run_id`, `decision_policy_version`, and `decision_provenance_ref`. It includes observed author mentions and profile-only identities, including identities with no authorship rows. Accepted decisions retain decision metadata; identities without a decision are explicitly marked `unlinked-fallback`.

## Relations and semantics

The output root contains partitioned Parquet relations for researcher/work/topic/institution/venue nodes, `nodes`, `authorships`, `authorship-observations`, `resolution-decisions`, canonical `pair-candidates`, `edges`, complete `edge-evidence`, `metrics`, `maximum-team-evidence`, `components`, `communities`, `community-edges`, `participation`, exact all-vertex `coreness`, `temporal-community-overlap`, `temporal-component-overlap`, `temporal-metric-deltas`, bounded-query `paths`, grounded `semantic-summaries`, `source-validation`, and downstream `load-manifests`. `manifests/run.json` records real run/source/policy/window references, source/resolution/policy/code/build SHA-256 hashes, counts, schemas, locations, and convergence flags using safe JSON encoding.

Windows are inclusive. Missing-year works stay in native/work/authorship lineage but are excluded from temporal metrics. The researcher denominator is the fixed observed population, including isolates and profile-only researchers. `P_r`, `C_r`, `T_r`, `A_r`, and `W_r` are emitted per window alongside their descriptive names; participation, cross-community, distinct-neighbor-community, and maximum-team bridges retain window identity. Maximum-team ties are a separate complete relation. Edge evidence has one row per canonical pair/work and aggregate edges point to that relation rather than to an arbitrary first work. `maxEvidencePerEdge` is retained as a compatibility/configuration field; exported edge evidence is complete and is not truncated by that legacy hint.

Components, strict-improvement independent-set label propagation, and exact k-core use DataFrame joins/aggregations and checkpointed iterative state. Community rounds use unweighted neighbor votes, retain the current label when the winning vote is tied, and build a deterministic maximal independent set from all strictly improving vertices by repeatedly selecting local minima and removing their neighbors. The finite agreement potential increases on every accepted round; convergence is declared only when no improving vertex remains. Community `schedule_passes` records outer label-propagation rounds, not the internal distributed MIS passes. A defensive scheduler failure preserves the actual outer iteration count and reports `schedule-invalid`; configured-bound exhaustion reports `exhausted-invalid`. Both statuses fail closed. The `seed` field is an output tag, not a source of randomness and does not affect scheduling. If the configured community bound is exhausted first, the partition is marked invalid and the complete community-derived closure fails closed: community edges, participation/bridge measures, summaries, and temporal community comparisons are not published. With `checkpointDir`, iterative state uses reliable checkpoints and is the supported bounded-state configuration; without it, the local-checkpoint fallback is best effort and does not guarantee immediate persistent-RDD registry cleanup on Spark 3.5.7. Components, communities, and coreness explicitly report truthful convergence and iteration metadata per window. The selected BFS checks the configured frontier bound before advancing and reports `SearchLimitExhausted`; it never silently limits a frontier. Path rows include researcher and work evidence arrays bounded by the configured hop depth. There is no driver graph collection, `toLocalIterator`, or unbounded `collect_list` in production code.

Load manifests contain destination-specific relation mappings with source locations, row counts, schemas, run/source/policy references, and provenance; they are preparation artifacts only. Final relation frames are persisted once, counted once for manifest/load metadata, and reused for Parquet output. `manifests/run.json` additionally records algorithm bounds and method choices, checkpoint strategy/path, requested/effective shuffle partitions, observed DataFrame partitions per relation, and a whitelisted Spark/Hadoop/Java/runtime snapshot; it does not dump the full Spark configuration or secrets. Neptune, DynamoDB, S3 Vectors, and S3 adapters/loaders remain owned by the storage module. Embeddings and semantic retrieval are not implemented here; semantic summaries are deterministic, source-grounded pointers for downstream consumers.

The focused validation evidence predates the current community scheduler and metadata contract; it must be rerun by the build/test owner. No current pass claim is made here, and source/test evidence is not a native end-to-end execution proof.
