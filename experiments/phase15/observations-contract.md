# Normalized observations contract (v1)

`observations.py` imports one already-normalized JSON file, verifies its complete byte SHA-256 and the declared source/configuration SHA-256 bindings, validates closed fields/types/units and copies the untouched original bytes into a unique run/attempt directory. The matching JSON Schema is `observations.schema.json`; Python validation additionally enforces cross-field rules (unit-to-metric mapping, integer counters, percent bounds, missing-value reason, per-series order and unique identity). There are no external dependencies, URLs, callbacks, SDKs, credentials, exporter polling, or arbitrary payload fields.

**This implementation accepts only `SYNTHETIC TEST DATA`.** It is a contract fixture importer, not a live collector or a substantive experiment runner. Unknown modes and all substantive modes fail closed. The normalized structure does not assert that any current exporter emits it. Future module/infra owners must review an adapter against the actual export format, retain its original raw artifact and full raw-file hash, and bind source commit, input snapshot and configuration before any separately authorized live collection. Import begins its UTC/monotonic interval at function entry after the mode refusal; the interval includes bounded input inspection, validation, and durable copies up to the pre-receipt-write endpoint. Receipt write/fsync time is excluded to avoid a self-referential duration; filesystem latency is therefore not a hard wall-clock bound.

## Input and provenance

Input keys are exactly `designation`, `source_sha256`, `input_sha256`, `config_sha256`, `required_metrics`, and `samples`. Hashes are lowercase SHA-256 hex. `input_sha256` binds the actual input artifact (for example, a frozen dataset snapshot); it is distinct from `expected_sha256`, which the API uses to verify the complete normalized JSON file bytes. This avoids an impossible self-referential file hash. Each sample has exactly the schema fields. `source` and `resource` are safe bounded labels, never deployed IDs. Samples are ordered by timestamp then sequence within each metric/source/resource series; duplicate series sequence identities are rejected. Null is missing only with a finite `missingReason`; absent required metrics are listed as missing, never zero-filled. Requested, desired, provisioned, running and released capacity are distinct metrics; no series is inferred from another.

Metrics and units are finite: record/task/counter metrics use bounded integer `count`; `shuffle_bytes` is integer `bytes`; duration/drain use nonnegative `seconds`; dependency latency uses nonnegative `milliseconds`; CPU/memory use `percent` in 0..100. Task-specific counts include `map_tasks`, `reduce_tasks`, `spark_tasks`, and ECS requested/desired/provisioned/running task metrics. Capacity metrics are distinct and share the explicitly declared unit `count` only as a schema carrier: each future adapter must bind a concrete common basis (for example, EMR weighted units) across requested, desired, provisioned, running, and released values. No released series may be derived from desired capacity. Counter decreases are retained as source values; reducers must mark reset boundaries and never interpret a reset as throughput. No metric represents cost or billing. Graph/vector/model quality labels are not part of this collector. E retrieval quality requires a separately frozen query/corpus/model set and human labels; no labels are invented here. Production HTTP latency sums/buckets do not establish exact dependency p95/p99.

The default output is the fixed `experiments/phase15/tests/collector-output` path. The input is never modified. Output creates exclusive UUID run and attempt directories, writes original bytes and a receipt without overwrite, and retains partial output if a filesystem write fails. Input is stat-checked and read with a 1 MiB + 1 bounded limit (also rejecting duplicate JSON keys); the document has at most 1000 samples and each numeric sample is bounded to signed 64-bit range. Output total is bounded to 2 MiB. Original lexical ancestors are checked for hidden/credential/state/cache components, symlinks and Windows reparse flags before root containment or directory creation. The receipt records fixture designation, complete input/copy hash, source/config/importer hashes, UUIDs, missing required metrics, timestamps and `LOCAL_SINGLE_HOST_UNSYNCHRONIZED_CLOCK`. This importer makes no synchronized-clock, monotonic collection interval, cost, capacity, or cloud observation claim. A crash may leave a partial directory; it must be preserved and classified, not deleted or retried over.

## API and verification

```python
from experiments.phase15.observations import import_normalized
receipt = import_normalized(path, expected_sha256=normalized_file_sha256,
                            source_sha256=source_commit_sha256,
                            input_artifact_sha256=frozen_input_artifact_sha256,
                            config_sha256=config_sha256,
                            mode="synthetic-test")
```

The caller must supply the expected full-file hash and explicit source/config hashes. `run_experiment` always refuses. Run only synthetic unit fixtures with:

```text
python -m unittest experiments.phase15.tests.test_observations -v
```

The curated telemetry map at `docs/agent-runs/phase-15/local-20261121/telemetry-and-automation-map.md` identifies authenticated `GET /metrics` output in `modules/services/src/main/scala/edu/uic/scholarchain/services/ProductionRoleHttpServer.scala` lines 555–638 (route resolution lines 810–814). It includes counters, latency sums/buckets and optional queue gauges; it does not provide exact dependency quantiles or the missing EMR/ECS/Neptune/DynamoDB/vector/embedding-worker observations. No endpoint, raw export, cloud interface, or credential was accessed. A future adapter and its tests require their actual owner and separate review. This file provides no Phase 15 A–F execution path and does not alter LOCAL cloud refusal.
