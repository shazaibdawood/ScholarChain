# Phase 14/15 approved operations

`operations.py` provides the opt-in command line and Python boundary for bounded Phase 14/15 operations. The `live` CLI mode uses the real AWS CLI and HTTPS transports after it validates the local request, detached approval, expected approval SHA-256, current clean source commit/tree, UTC window, exact closed recipes and resource bindings, cost ceiling/ledger, output path, and finite budgets. It does not provide a bypass flag. Existing local qualification guards remain separate.

## CLI

```text
python scripts/phase14/operations.py {smoke|collect|export|deployment-result|rollback} \
  --mode live --request REQUEST.json --approval APPROVAL.json \
  --approval-sha256 EXPECTED_APPROVAL_SHA256 --output NEW_EVIDENCE_DIRECTORY
```

The approval hash is supplied independently of the approval document. A rejected gate returns before the adapter is constructed. A real session is labelled `LIVE_OPERATION`; an injected Python test adapter is labelled `OFFLINE_MOCKED_LIVE_PATH`. Mock injection is not a CLI option. An HTTP response retains its status, including non-2xx statuses; the query smoke operation itself requires successful status codes and matching job, query, evidence, and provenance bindings.

## Python API

```python
session = open_session(request_path, approval_path, expected_approval_sha256,
                       output_path, adapter_factory=None,
                       source_reader=None, clock=None, wall_clock=None)
session.verify_identity()
session.verify_deployment()     # full seven-role release bindings
session.require_semantic_chunk_ingestion(model_sha256, embedding_settings_sha256)
session.require_isolated_queue_redrive()
session.collect_service_metrics(roles=None)
session.aws(service, operation, parameters, recipe_index=approved_index)
session.next_page_parameters(response, recipe_index=approved_index)
session.http(method, path, payload=None, idempotency_key=None)
session.collect()
session.smoke()
session.deployment_result()
session.export(named_artifacts)
session.rollback()
session.read_counter_report(step_id=..., head_recipe_index=..., get_recipe_index=..., job_run_index=...)
session.read_spark_event_log(step_id=..., manifest_head_recipe_index=...,
                             manifest_get_recipe_index=..., event_head_recipe_index=...,
                             event_get_recipe_index=..., job_run_index=...)
session.close(primary_error=None)
```

`aws` accepts only catalogued operations and exact request recipes. Dynamic EMR step IDs, Step Functions execution ARNs, ECS task ARNs, and pagination tokens are accepted only after the same session receives them from the corresponding approved response. `collect` runs only readonly telemetry recipes. Mutations require a specific action, exact recipe, identity verification, and full deployment verification. HTTP is fixed to the request's HTTPS origin and path templates, uses the named environment variable only for its bearer credential, verifies TLS, does not follow redirects or retry POSTs, and requires a unique run-bound idempotency key. Query HTTP uses the existing supervised transport's whole-operation deadline and bounded read; on platforms where that POSIX supervisor is unavailable, the operation fails closed.

For caller-managed pagination, `next_page_parameters(response, recipe_index)` returns a copied approved parameter map with the same-session response cursor in its exact input field, or `None` when the response is terminal. It raises `aws_page_cap` when another page is outside the recipe or session budget. Pass the returned map to `aws(..., recipe_index=recipe_index)`; the token is single-use and validated against that recipe. Native output cursors are stored only in a transient in-memory sideband and are never serialized into responses or evidence.

The `phase15-C` experiment marker also gates every SQS `SendMessage`. `require_semantic_chunk_ingestion(model_sha256, embedding_settings_sha256)` requires the complete verified seven-role ECS snapshot and the cached Worker runtime config: exact semantic-ingestion enablement, parsed MiniLM binding, source and run identity, accepted model artifact/settings pins, and the storage semantic model ID derived from those source identities. The accepted artifact pin is `6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452`; the accepted settings pin is `1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e`. The result is a capability check only; it does not invoke inference or grant any service-side permission.

Every phase15-C enqueue also requires its exact request-approved queue URL to equal the queue in that verified Worker runtime. Every phase15-F enqueue or DLQ receive calls `require_isolated_queue_redrive()` first. That gate checks the Worker source/run/queue binding and uses only the two approved exact `GetQueueAttributes` recipes to verify the isolated FIFO queue, its DLQ, native redrive `maxReceiveCount=3`, and the verified Worker runtime's positive `visibilityTimeoutSeconds` (returned as `workerQueueVisibilitySeconds`); it refuses an unapproved additional redrive target on the DLQ. `ReceiveMessage` is state-affecting and requires its exact approved DLQ URL. These checks do not create queues, alter policies, purge, delete, or assert that a queue name proves an empty historical backlog.

`collect_service_metrics(roles=None)` is the bounded native `/metrics` path for the roles declared by canonical JSON in `deployment.resources.serviceMetricsRoles`. It refreshes ECS service/task facts, checks the exact service-discovery ARN, image/config/task definition and private ENI address, then fetches only `https://<role>.scholarchain.internal:8080/metrics` with hostname TLS verification and DNS constrained to those verified task addresses. The result includes fresh desired/running/pending counts and verified top-level `physicalTables` aliases when present in each role's production config. A supervised one-request process enforces an overall wall-clock cap; the bearer token is passed only through its environment. Optional `serviceMetricsCaFile` plus `serviceMetricsCaSha256` must pin a bounded public certificate-only trust file; its verified bytes are passed to the worker and checked again before TLS trust loading. There is no TLS bypass. Metrics are emitted as per-task labeled counter/gauge samples; compare matching task and label series across snapshots. Latency sum/count deltas are interval means, not p95. Missing, reset, unbound, or truncated metrics remain unknown/incomplete, and this path does not infer semantic completion from SQS counts or publish custom CloudWatch metrics. `scholarchain_mixed_queue_poison_total` is the existing mixed-queue poison receipt counter only; it does not measure semantic-only poison or genuine content quality. DynamoDB `ReadThrottleEvents`/`WriteThrottleEvents` queries are limited to the request-bound `dynamodbMetricsTable`, which must match a table observed in the verified production `physicalTables` map before CloudWatch is queried.

The default real AWS CLI adapter requires an explicitly named access key, secret key, and session token environment mapping (`identity.awsCredentialEnvironmentNames`). It uses inert AWS config/credentials paths, does not pass the profile to the CLI, and excludes ambient profile, home, proxy, endpoint, web-identity, and credential-provider settings. The profile remains approval context only. Future credentials must be deliberately provisioned into those named environment variables; this local qualification never reads or invokes any credential source.

All call, page, byte, duration, concurrency, polling, row and timeout limits are finite and shared across the session. AWS CLI output is first captured in a temporary owned staging directory, then redacted before publication; retained files include hashes of the original response and redacted bytes, not the original output. Evidence output is immutable and read back against its manifest. Cost inputs and interruption outcome are recorded. Interrupted or uncertain operations do not trigger automatic rollback or cleanup. Rollback without a bound previous revision reports `ROLLBACK_UNAVAILABLE` and preserves resources.

## Hadoop/YARN counters

`normalize_hadoop_counters(report, run_id=..., job_id=..., step_id=..., source_revision=...)` accepts the existing Phase 4 `summary.json` shape (`schemaVersion`, `nativeBinding`, nine named `jobs`, and native `counters`) only when the run, native binding, source revision, selected job ID and completed step match. It preserves each named job's application counters separately and returns explicit `UNKNOWN` entries when absent. These per-job `INPUT_RECORDS` and `PAIR_EMITTED` values are not distinct source rows/entities, raw vector chunks or final output counts; no cross-job sum is reported as a distinct-record count.

The reader reuses the current Phase 4 writer; it does not require an additional producer. Repeated execution is bound by exactly three `experiment.plan.jobRuns` rows. Each row binds a distinct run, execution and output prefix; Hadoop and Spark config URIs/SHA-256 values; Hadoop config byte count; Spark native-binding URI/SHA-256; one Hadoop and one Spark single-call submit recipe; and the shared application source/candidate/input-manifest plus approved snapshot. The request's deployment resources must pin `hadoopBundleUri`/`hadoopBundleSha256` and `sparkBundleUri`/`sparkBundleSha256`.

The Hadoop step is checked against the supported EMR native entry point: its `HadoopJarStep` has the approved Hadoop bundle URI, `MainClass=edu.uic.scholarchain.hadoop.Phase4Main`, and exactly `[hadoopConfigUri, hadoopConfigSha256, decimal hadoopConfigBytes]`. The Spark step is checked against the native submit form: `command-runner.jar` runs `spark-submit`, localizes the approved config and binding URIs with `--files`, places Spark `--conf` options before `--class`, names `edu.uic.scholarchain.spark.Phase6Main` and the approved Spark bundle URI, then passes exactly `--config <localized-name> --execution-binding <localized-name>` to the application. Unsupported or extra arguments fail before adapter construction.

These are approved declarations for future artifacts. This reader does not fetch or verify the uploaded bundle, config, or binding bytes before submission; their exact content/version and upload/readback evidence must be supplied by the approved staging process. It does verify post-run evidence: Phase 4's native `output` must equal the row's expected `s3://bucket/prefix/run=.../snapshot=...`, and Spark relation locations in the native manifest must lie below that row's exact output root, while both native manifests must match the row's config/source/input/run/execution pins. One exact cluster-scoped `DescribeStep` recipe has a six-call limit. Each returned step is tied to the row's exact submit recipe within the same session. With `job_run_index`, the Hadoop reader reads only the row's summary key by exact S3 version and bounded byte range; the summary's bindings and nine successful job records must match that row.

## Spark event log

`read_spark_event_log(..., job_run_index=...)` reads the existing `manifests/native-execution.json` below that row's Spark output prefix, verifies its `applicationId` and native execution binding, then reads only `<row.eventLogPrefix>/<applicationId>` by exact S3 version and a range capped to HeadObject size. The approved Spark recipe binds that row's exact config/output/event-log URIs with event logging enabled and compression/rolling disabled. The parser accepts uncompressed newline-delimited Spark events and checks `SparkListenerApplicationStart` and `SparkListenerApplicationEnd`; truncated logs produce `UNKNOWN` measurements. Both artifacts reuse existing application outputs, with no new producer.

Telemetry projections retain CloudWatch result IDs, timestamps, status, resource/source and native receipt hash. Missing/noncomplete values remain `UNKNOWN`; service/resource counters are included only when actually observed. `collect_logs` accepts only an exact approved log group/stream, bounded time interval and page size; it uses `GetLogEvents` rather than scan/query APIs. Native pagination cursors remain transient in memory for the next bounded request and are omitted from published evidence. DLQ message bodies are never published; the response includes a SHA-256 body digest, while receipt handles are redacted. S3 Vectors is the current authored vector backend: only exact approved `GetIndex` metadata reads are supported here. No OpenSearch index or deployed vector resource is inferred, and there is no vector scan or model inference operation.
