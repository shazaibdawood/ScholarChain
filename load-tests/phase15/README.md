# Phase 15 offline scripted harness

`harness.py` is a deterministic-shape, offline-only request scheduler for testing collector and reducer contracts. It does not make HTTP calls, accept URLs/callbacks, invoke executables, access credentials, or generate observed cloud metrics. Every output is labeled `SYNTHETIC TEST DATA`; this is a harness test fixture, not an experiment run.

Run its focused tests with the repository's Python 3:

```powershell
python -m unittest load-tests/phase15/test_harness.py
```

Tests replace `harness.OUT` with a temporary directory inside the owned `load-tests/phase15` tree. Normal output defaults to the fixed `load-tests/phase15/test-output` subtree. An alternate `output_dir` is accepted only below the current `OUT` root (tests patch that root). Every lexical ancestor through the drive/root is checked for symlinks and reparse attributes before resolution. Existing filenames are never overwritten. Config is validated and copied through canonical JSON before tasks are created; later caller mutation cannot change execution or provenance hashes. Failed and cancelled runs retain one bounded JSON receipt; do not delete or edit receipts as a cleanup step.

The strict `phase15-scripted-v1` config fields are `designation`, `requests` (1–200), `concurrency` (1–50), `operationDelayMs` (0–5000), `outcomes` (1–200 values, each `success` or `error`), `operationTimeoutMs` (1–10000), `runTimeoutMs` (1–30000), `maxFailures` (0–200), `maxOutputBytes` (1 KiB–2 MB), and `warmupCount` (0–99 and less than requests). `maxOutputBytes` must conservatively reserve at least 4096 + 1024 × requests bytes before any operation starts. No retries occur. The failure budget stops admission after the first unexpected failure for `maxFailures=0`, or at `max(1, maxFailures)` for positive values. Already admitted work may finish, with overshoot bounded by concurrency minus one; the global run deadline continues during drain and cancels active work at expiry. If that deadline wins during failure drain, the receipt's final `stopReason` is `runTimeout`; earlier error rows remain preserved as failure-budget evidence, alongside cancelled rows marked as uncertain outcomes.

Raw records use `phase15-harness-raw-v2`. They bind the canonical checked config and outcomes hashes, this source hash, baseline source commit `6addf125cceada8a12565105b7ef22ce6ebb698e`, and `sourceKind=UNCOMMITTED_TOOLING`. Each planned operation has a row, including `not-started` and `cancelled`. Cancellation before admission is `not-started`, zero attempts and duration, equal monotonic endpoints, and known outcome; cancellation after admission is `cancelled`, one attempt, and uncertain outcome. MaxFailures cancels queued/warmup waiters and lets admitted work drain only until the global run deadline. Warmups finish before measured operations are admitted. Times include RFC3339 UTC plus local monotonic nanoseconds; the clock declaration explicitly makes no synchronization claim. The scripted delay/status values are fixture inputs, never measurements of infrastructure capacity, billing, latency, or service quality.

The output reservation is `4096 + 1024 × requests` bytes. It conservatively covers fixed v2 metadata, the bounded config (at most 200 short outcomes), and at most 200 fixed-field sample rows with bounded values and UUIDs. `_save` refuses to emit a completed receipt if this invariant is exceeded; it never drops observations or retries/deletes an output. An OS write failure can leave a partial file, retained as-is and not a completed receipt. The reservation cannot guarantee persistence when the filesystem itself fails.

The parent orchestrator runs async tests on the normal host with a timeout. Restricted workers use synchronous source/AST checks only because their asyncio/socket environment can hang; that limitation is not a harness test result.

When the warmup gate never opens, there was no measurement phase. The receipt uses a zero-length interval at run end; reduction reports null throughput and error rate, null latency quantiles, `measurementStarted: false`, and `measurementAbsentReason: aborted_before_measurement`. Not-started warmup rows are bookkeeping, not evidence that warmup completed.

Substantive experiments remain gated on a committed manifest and separate actual human authorization. This harness cannot provide that approval and cannot invoke AWS or any other network service.
