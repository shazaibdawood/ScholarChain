# Phase 10 local REST guide

This guide describes the current local Phase 10 REST composition in source. It is design and reproduction guidance; it does not report test outcomes, deployment, acceptance, or answer quality. See the [OpenAPI 3.1 contract](phase10-openapi.json) and [fixture-supported request](phase10-examples/publication-rank-request.json). The bounded local start/client/stop commands and validation wrapper are documented under [Run and verification](#run-and-verification).

## Local fixture and composition

`LocalServiceMain` starts only when `--mode local-fixture` is explicitly supplied. Its fixture is synthetic and protocol scripted: the only accepted query is `Rank researchers by publication count from 1840 to 1850.` The local source has synthetic Ada and Babbage fixture identities, publication counts 4 and 3, the 1840–1850 window, Accepted decisions in the fixture namespace, and valid synthetic provenance/run IDs. It does not establish real identity quality, real corpus coverage, or genuine language-model quality. Other natural-language requests take the fixture's audited unsupported/abstention path.

The service binds only a loopback host. The standalone entry point requires `SCHOLARCHAIN_LOCAL_BEARER_TOKEN` containing 32–4089 safe ASCII characters; use a disposable local test credential. The launcher passes the inherited token into the Docker container environment. Its value is not written to source, exported receipts, or logs, but Docker retains the environment in the stopped container configuration until that container is removed. The start/client scripts perform an initial UTF-8 byte-length check, and the service entry point then applies the safe-token validation. Set the variable in the invoking process through a secure local mechanism; do not put its value in command arguments, source, logs, or receipts. The local principal receives `query:write`, `query:read`, `graph:read`, and `metrics:read`. A valid token is not a production identity system, and the local mode is not for remote exposure.

```mermaid
flowchart LR
  Client --> HTTP[Loopback HTTP and role filter]
  HTTP --> Auth[Bearer auth and scopes]
  HTTP --> App[Query, job, evidence, graph, explain services]
  App --> State[Append-only local state port]
  App --> Workflow[Phase 9 grounded workflow]
  Workflow --> Reads[Typed fixture read ports]
  Workflow --> Audit[Local audit append and exact readback]
  App --> Projection[Caller-scoped, redacted response]
```

`modules/core` owns typed query intent and shared records; `modules/storage` owns read/state ports and local journals; `modules/rag` owns planning, retrieval, evidence, synthesis, verification, and audit workflow; `modules/services` owns HTTP, authentication, dependency guards, and response composition. Separate service roles limit enabled HTTP routes: `all`, `query`, `jobs`, `evidence`, `graph`, or `explain`. `/healthz` and `/readyz` are present for each role. Readiness checks audit write access plus reserved state write capacity for `all`/`query`, including bounded workflow executor capacity and conservative storage audit headroom without writing; `jobs`/`evidence`/`explain` need the state directory and lock-file access used for coordinated reads, which requires a write-capable local filesystem; `graph` can be ready without local state files. In split mode, `query` also requires jobs, evidence, and explain base URLs; `jobs` requires evidence and explain base URLs. Missing required peers make readiness and protected query/result paths return 503; job-status reads remain available. These readiness snapshots are not reservations: capacity or dependencies can change before a request, and actual effects must still be checked and can fail closed. These checks do not establish deployment readiness. The query role includes query results; jobs includes jobs and query results. A role does not make disabled routes accessible.

## Query request

`POST /v1/query` requires JSON fields `question`, `constraints`, `analysis`, `retrieval`, and `output`; `mode` is optional and defaults to `synchronous`. `mode` accepts `synchronous` or `asynchronous`. See the exact request-only example. The fixture-compatible natural-language wording and the typed year window intentionally agree.

- `constraints`: `yearFrom` and `yearTo` are optional but must be supplied together; valid years are 0–3000 and the end cannot precede the start. `topics`, `institutions`, and `venues` are optional arrays of up to 16 nonblank strings, each up to 256 characters. Omitted filters remain distinct from explicit empty arrays.
- `analysis`: `rankingMetric` is optional or null; when present it must be a supported enum. The four booleans `includeTeamSize`, `includeBridgeMetrics`, `includeCommunities`, and `includePaths` are required. Team-size output requires a team-size ranking metric; bridge output requires `BRIDGE_SCORE`; incompatible requests return 422.
- `retrieval`: required `graphLimit` and `vectorLimit` are 1–100; `maxPathDepth` is 1–32. They are caller ceilings and a runtime can apply a lower limit. Optional `mode` accepts `graph-only`, `s3-vectors-only`, or `fused`. Omitting it preserves the existing runtime-selected behavior. This is a requested backend selection, not evidence of network access or successful backend contact. Required graph operations conflict with `s3-vectors-only`; a required SemanticContext operation conflicts with `graph-only`; `fused` requires both graph and SemanticContext operations. A requested mode that conflicts with required operations follows the audited clarification/abstention path. Optional `retrievalMode` in a synchronous result echoes only an explicit request. Optional `actualRetrievalStages` appears only for an explicit mode when recorded backend stage outcomes exist; it projects only recorded outcomes for `SemanticContextAgent`, `CollaborationMetricsAgent`, `PathFinderAgent`, and `CommunityAnalystAgent` (not every workflow stage), with stage, status (`Succeeded`, `Failed`, `Skipped`, or `Partial`), and nullable `detailCode`. These stage records describe application workflow outcomes, not network-level proof of backend access. The extension is currently an uncommitted candidate: commit/package and runtime probes remain required; no published API release or deployment is implied.
- `output`: required booleans `includeEvidence`, `includeScores`, and `includeUncertainty`. `includeScores` must be false; true returns `422 UNSUPPORTED_OUTPUT`. Evidence response projections omit a generic `score`: identity confidence, vector distance, and defaulted zero values are not comparable measurements. Actual business graph metric values and `metricContext` remain available where returned, and stored audit records are unchanged. Source provenance is represented by the actual source record ID and URI/text/path/chunk fields when present, not a fabricated raw-source object. `includeUncertainty` controls uncertainty fields in returned claims.

Unknown fields, duplicate JSON keys, malformed JSON/UTF-8, excess JSON nesting, invalid types, and invalid values are rejected. The query contract accepts no executable database expressions. The RAG constraint merger compares planner output against caller-supplied intent; a conflict produces an audited clarification or abstention rather than silently replacing the explicit constraints. Do not infer successful language understanding from the deterministic fixture protocol.

Query submission requires exactly one `Idempotency-Key`, matching `[A-Za-z0-9._:-]{1,128}`. A replay with the same caller, operation, key, and normalized request returns the existing result/job state; the same key with a different request returns 409. Reuse the key only for the same logical submission. Requests also require one `Content-Length` and `application/json` (optional UTF-8 charset); chunked transfer encoding is rejected. Body and header limits are configurable.

## Routes

Every `/v1/*` route is bearer-authenticated and caller-scoped. Query creation requires `query:write`; reads require `query:read`; graph routes require `graph:read`; metrics requires `metrics:read`. Health and readiness routes are public. Duplicate `Authorization` headers are rejected. Errors have `error`, `message`, `traceId`, and `retryable` (which may be omitted by response-size fallback), plus optional `resource`. That resource appears only when the request maps to a known accepted caller-owned job, such as a post-reservation failure, timeout, uncertain outcome, or matching replay; it contains the canonical `queryId`, `jobId`, and bounded `statusUrl`. Pre-reservation failures, invalid input, authorization failures, and idempotency digest conflicts omit it. Use the included status URL to inspect the existing job after a sync timeout; this does not submit or execute the workflow again. Do not copy credentials into `X-Request-Id` or `X-Trace-Id`. Before echoing request identifiers, the service checks bounded presented `Authorization` values (including duplicates), full and post-scheme `Proxy-Authorization` values, `Cookie` values/components, and a match against the configured local bearer token. The token comparison uses bounded constant-time byte windows; the configured token is never exposed. Token matches are rejected even when the request has no Authorization header or targets a public route. Exact short credential-component matches or credential components of 32 or more characters cause a generic 400; response headers/body and logs use generated safe IDs and omit rejected values. Unrelated valid identifiers are preserved. The header byte cap is enforced before parsing, so oversized requests retain the existing 431 behavior. A common safe response projection applies to JSON responses, including graph node/neighbor provenance, query answer/claim provenance, and explain query-plan views: it recursively redacts exact normalized credential-like metadata keys and strips user info, query, and fragment components from URL-like fields. JSON-looking object/array strings are also parsed and sanitized recursively, including nested encoded JSON. All strings beginning with a quote are budgeted before parsing, under the same 32 KiB per-layer, 64 KiB cumulative nested parsing, and depth-16 limits. Malformed or oversized quoted JSON candidates fail closed to a marker; valid clean quoted prose remains byte-identical if unchanged by sanitization. Evidence text inspection is capped at 4 MiB. Malformed or over-budget JSON-looking strings fail closed to a marker, while clean JSON-looking strings retain their original raw formatting. Producer-aware evidence text views may render JSON metrics or `UNTRUSTED DESCRIPTIVE TEXT: <excerpt>\nSOURCE PROOF: <JSON>`; embedded excerpt/proof JSON is sanitized, ordinary prose and business `token usage` values are retained, and inline HTTP(S)/S3 URI credentials, queries, and fragments are removed. Projection changes only response views: IDs and receipt references remain intact, and stored immutable audit bytes are unchanged. Prometheus metrics retain fixed labels.

| Method and path | Role | Purpose and response behavior |
|---|---|---|
| `GET /healthz`, `GET /readyz` | all | Public liveness and role-specific dependency readiness. Readiness can return 503. |
| `GET /metrics` | all roles | Prometheus exposition; scope `metrics:read`; fixed metric names without caller/query labels. |
| `POST /v1/query` | all, query | Submit sync query (200) or async query (202); requires idempotency key. |
| `GET /v1/jobs/{jobId}` | all, jobs | Caller-scoped durable job state (`QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `UNCERTAIN`). |
| `GET /v1/jobs/{jobId}/result` | all, jobs | Caller-scoped result for a completed job; 409 until success. |
| `GET /v1/query-results/{queryId}` | all, query, jobs | Caller-scoped completed query result; 409 until success. |
| `GET /v1/queries/{queryId}/evidence` | all, evidence | Caller-scoped evidence bundle for a completed query. |
| `GET /v1/evidence/{evidenceId}` | all, evidence | Caller-scoped single evidence record. |
| `GET /v1/explain/{queryId}` | all, explain | Caller-scoped stored explanation. It exposes workflow/audit metadata, not hidden chain-of-thought. Unavailable model attempt/retry counters remain null. |
| `GET /v1/graph/nodes/{nodeId}` | all, graph | Verify a node against the complete bounded node source for a year window; incomplete sources fail closed. |
| `GET /v1/graph/nodes/{nodeId}/neighbors` | all, graph | Bounded graph neighbor page. `yearFrom`/`yearTo` may use the fixture default together or be supplied together; `limit` 1–100 (default 25); `direction=both`, `depth=1`, and `edgeTypes=COAUTHORED_WITH` are the only supported traversal constraints. |

Graph pages contain `complete`, `sourceComplete`, `pageHasMore`, optional `limitReason`, and `nextCursor`; neighbors are ordered lexicographically by canonical target ID. A signed cursor expires after 300 seconds and is bound to caller, node, run, window, limit, direction, depth, and edge type. The key is process-local; restart invalidates outstanding cursors. Source fetches are capped at 100 rows, independently of the requested page size. Unsupported traversal options return 422. This interface is bounded paging, not a general graph query API.

## Job state, deadlines, and resilience

The local state port is an append-only journal (default caps: 10,000 events, 64 MiB total, 1 MiB per event) using a stable file lock and no-replace publication for complete events. Transitions compare expected state; a new `QUEUED` record reserves capacity for the next two state events, and `RUNNING` retains capacity for one terminal event. If those future-event credits are unavailable, admission fails before work can claim a durable success. The valid lifecycle is `QUEUED` → `RUNNING` → `SUCCEEDED` or `FAILED`, with `UNCERTAIN` for deadlines where completion cannot be proven. `deadlineAt` limits work; `expiresAt` is retention metadata. Current storage retains entries indefinitely until the data directory is explicitly retired, and capacity does not reclaim expired records. There is no automatic restart relaunch. An asynchronous deadline watchdog marks overdue jobs without polling the job API. If it cannot prove whether a side effect completed, the job remains `UNCERTAIN`; it is not silently replayed. A timeout may mean work ran but its verified durable result was not observed. When the response includes a `resource`, use its `statusUrl` to inspect that already accepted job; polling does not submit or execute it again. If no resource is present, the request was not associated with a known accepted job, and resubmission requires the same idempotency key and logical request. An immutable evidence identity collision fails the workflow before it can publish a successful terminal state. Terminal workflow failure is reported as 502 with `FAILED`; an uncertain outcome is reported as 504 with `UNCERTAIN`. The job-status endpoint itself returns HTTP 200 with the durable state.

Bounded work queues reject excess work with 429. The shared dependency guard serves graph, audit, and state calls with configurable deadlines, at most two attempts (one retry), retry only for eligible transient failures, and per-dependency circuit breakers with one half-open probe. Model calls in the fixture protocol do not automatically retry. Timed-out underlying dependency tasks can continue occupying their bounded worker until they exit; late completion does not retroactively change the request response. The service distinguishes a request for which no HTTP status was observed (`scholarchain_api_no_response_total`; request log `status=unavailable`) from a request that received an unavailable/dependency error. `scholarchain_api_status_total{code=...}` counts only actual HTTP status codes.

Application deadlines are expressed in milliseconds. The pinned JDK HTTP server timer properties are configured in whole seconds (rounded up from the millisecond deadline), and its timer checks every 100 ms. This transport-level bound is therefore coarser than application deadlines; do not assume millisecond client-disconnect timing. Shutdown stops accepting HTTP work, interrupts worker pools, and waits within a two-second bound. The launcher can bound process lifetime with `-MaxDurationSeconds` (1–300); the host wrapper also bounds its SBT wait and timeout grace. Use `stop-local-service.ps1` for the managed container rather than stopping an unrelated process by port.

## Configuration reference

Service settings use `scholarchain.service.*`; unknown keys fail config loading. Defaults and accepted bounds:

| Setting | Default | Bounds / behavior |
|---|---:|---|
| `bindHost`, `port` | `127.0.0.1`, `8080` | Loopback host only; port 0–65535 (0 chooses ephemeral port). |
| `requestDeadlineMillis` | 15000 | 100–120000 ms. |
| `maxBodyBytes`, `maxHeaderBytes`, `maxResponseBytes` | 65536, 16384, 524288 | 1 KiB–1 MiB; 1 KiB–64 KiB; 1 KiB–4 MiB. |
| `workerThreads`, `workerQueueCapacity`, `maxConcurrentWorkflows` | 16, 128, 4 | 1–128; 1–10000; 1–workerThreads. |
| `syncDeadlineMillis`, `asyncJobDeadlineMillis` | 10000, 120000 | 100–request deadline; 100–120000 ms. |
| `dependencyDeadlineMillis`, `maxReadAttempts` | 2000, 2 | 50–request deadline; 1–2 attempts. |
| `breakerFailureThreshold`, `breakerOpenMillis` | 3, 5000 | 1–10 failures; 100–60000 ms. |
| `jobRetentionMillis` | 86400000 | 60000–604800000 ms; metadata only, does not currently delete records. |
| `dataDirectory` | `target/phase10-runtime` | Local service data path; the start script scopes it to `target/phase10-runtime/<DataLabel>/data`. DataLabel defaults to the session Label and can be shared by split-role processes. |
| `jobsBaseUrl`, `evidenceBaseUrl`, `explainBaseUrl` | empty (relative paths) | Optional literal HTTP loopback origins with explicit ports: `127.0.0.1` or `[::1]`; no path, trailing slash, user info, query, or fragment. Query role requires all three; jobs role requires evidence and explain. |
| `mode`, `authMode`, `localPrincipalId`, `readinessEnabled` | `production`, `external`, `local-user`, `true` | Fixture entry point requires explicit `local-fixture` and local bearer auth; production mode is not configured by this local composition. |

`SCHOLARCHAIN_LOCAL_BEARER_TOKEN` is required for `LocalServiceMain`; supply it through the process environment and never include its value in arguments, source, logs, or receipts. This profile has no TLS, remote bind, production auth integration, or cloud state adapter.

## Run and verification

Use a fresh lowercase session label for each runtime. `-Label` identifies the container, logs, and receipts; optional `-DataLabel` selects durable data at `target/phase10-runtime/<DataLabel>/data` and defaults to the session label. For split query/jobs/evidence/explain services that share local state, use the same `-DataLabel` and process-scoped bearer token, with a distinct `-Label` and port for each process. `-Role all` remains the simplest bundled end-to-end query/job/evidence/explain lifecycle on one base URL. Split services use `-JobsBaseUrl`, `-EvidenceBaseUrl`, and `-ExplainBaseUrl` to resolve cross-role links; values must be literal `http://127.0.0.1:<port>` or `http://[::1]:<port>` origins with an explicit port and no path, trailing slash, user info, query, or fragment. Relative API paths are requested from the owning service base URL. Start the evidence process first as a standalone network anchor, then join explain, jobs, and query to its network with `-NetworkLabel`; each process still uses its own `-Label` and `-Port` with the client. Stop query, jobs, and explain before stopping the evidence anchor. The service configuration default is port 8080, while this wrapper defaults to 18080 and accepts 1024–65535. Before start, set the required token in the current PowerShell process through a secure local mechanism. The start script checks the pinned checkout and empty Git index, requires a new session directory, and runs the service in a detached Docker container on `--network none`; the client uses `docker exec` to access `127.0.0.1` inside that container. There is no port publishing or host Java requirement. The script pins the local JDK and container image and records the token as environment-injected without saving its value.


Split-role example: all four processes use one data label and the same bearer token, but each has its own session label and port. The evidence process starts on an isolated Docker network; the other roles share its loopback namespace through `-NetworkLabel`.

```powershell
$dataLabel = 'demo-shared'
.\scripts\phase10-build\start-local-service.ps1 -Label demo-evidence -DataLabel $dataLabel -Mode local-fixture -Role evidence -Port 18083 -MaxDurationSeconds 300
.\scripts\phase10-build\start-local-service.ps1 -Label demo-explain -DataLabel $dataLabel -Mode local-fixture -Role explain -Port 18084 -MaxDurationSeconds 300 -NetworkLabel demo-evidence
.\scripts\phase10-build\start-local-service.ps1 -Label demo-jobs -DataLabel $dataLabel -Mode local-fixture -Role jobs -Port 18082 -MaxDurationSeconds 300 -NetworkLabel demo-evidence -EvidenceBaseUrl http://127.0.0.1:18083 -ExplainBaseUrl http://127.0.0.1:18084
.\scripts\phase10-build\start-local-service.ps1 -Label demo-query -DataLabel $dataLabel -Mode local-fixture -Role query -Port 18081 -MaxDurationSeconds 300 -NetworkLabel demo-evidence -JobsBaseUrl http://127.0.0.1:18082 -EvidenceBaseUrl http://127.0.0.1:18083 -ExplainBaseUrl http://127.0.0.1:18084
.\scripts\phase10-build\stop-local-service.ps1 -Label demo-query
.\scripts\phase10-build\stop-local-service.ps1 -Label demo-jobs
.\scripts\phase10-build\stop-local-service.ps1 -Label demo-explain
.\scripts\phase10-build\stop-local-service.ps1 -Label demo-evidence
```

Use the bundled single-process example below when testing cross-route links.

```powershell
.\scripts\phase10-build\start-local-service.ps1 -Label demo-p10 -Mode local-fixture -Role all -Port 18080 -MaxDurationSeconds 300
.\scripts\phase10-build\invoke-local-service-client.ps1 -Label demo-p10 -Operation health
.\scripts\phase10-build\invoke-local-service-client.ps1 -Label demo-p10 -Operation query -IdempotencyKey demo-p10-query
.\scripts\phase10-build\invoke-local-service-client.ps1 -Label demo-p10 -Operation async -IdempotencyKey demo-p10-async
$jobId = Read-Host 'Enter the job UUID returned by the async response'
.\scripts\phase10-build\invoke-local-service-client.ps1 -Label demo-p10 -Operation job -ResourceId $jobId -WaitSeconds 60
$queryId = Read-Host 'Enter the query ID returned by the async response'
.\scripts\phase10-build\invoke-local-service-client.ps1 -Label demo-p10 -Operation result -ResourceId $queryId
.\scripts\phase10-build\invoke-local-service-client.ps1 -Label demo-p10 -Operation evidence -ResourceId $queryId
.\scripts\phase10-build\invoke-local-service-client.ps1 -Label demo-p10 -Operation explain -ResourceId $queryId
.\scripts\phase10-build\stop-local-service.ps1 -Label demo-p10
```

The client supports `health`, `ready`, `metrics`, `query`, `async`, `job`, `result`, `evidence`, `explain`, `unauthorized`, and `unsupported`; it waits for the pinned JDK extraction-completion marker, written only after `java --describe-module jdk.compiler` succeeds, and HTTP readiness within the same `WaitSeconds` budget (default 60), passing the remaining whole seconds to the HTTP client. For positive `WaitSeconds`, startup and HTTP readiness use the shared budget. At `WaitSeconds=0`, startup makes one marker probe bounded to five seconds and does not retry startup or pending-operation polling; this is not a zero-latency guarantee, because an individual HTTP request can still use its 25-second deadline. Its per-operation receipt records nonsecret `bootstrapWaitMilliseconds` and `remainingHttpWaitSeconds`; bounded preflight diagnostics are written to the session’s `jdk-bootstrap-probe.stdout.log` and `.stderr.log`. The client bounds response bodies to 512 KiB, redacts the token in displayed output, and writes per-operation receipts under `target/phase10-runtime/<Label>/`. In split mode, start a client for each service with that service’s `-Label` and `-Port`; its relative paths use that service origin, while link resolution uses the configured peer base URLs. The `Read-Host` prompts above take the job UUID and query ID from the async response. `evidence` also accepts a canonical evidence ID. The client polls job/result-read operations for at most `WaitSeconds` (default 60) when they are still pending; the service watchdog does not poll. Start accepts labels of 1–32 lowercase letters, digits, and hyphens, roles above, ports 1024–65535 (default 18080), and process duration 1–300 seconds (default 120). Stop asks Docker to stop the exact labeled container within a bounded wait; it verifies the process stopped but does not remove the container or runtime data. A stopped label/session is not reusable. The service also has its own graceful shutdown path; no successful run/response evidence is implied by command examples.

After stopping all processes that use the token, clear it from the current shell and never reuse it:

```powershell
Remove-Item Env:SCHOLARCHAIN_LOCAL_BEARER_TOKEN -ErrorAction SilentlyContinue
```

If you also want to remove the token retained in a stopped container’s Docker configuration, remove only that exact owned container after verifying its ID, stopped state, and Phase 10 labels against its start record. For a session label such as `demo-p10`:

```powershell
$label = 'demo-p10'
$record = Get-Content -Raw "target/phase10-runtime/$label/start.json" | ConvertFrom-Json
if ($record.label -ne $label -or $record.containerName -ne "p10-local-$label") { throw 'Start record does not match the requested session.' }
$format = '{{.Id}}|{{.State.Status}}|{{index .Config.Labels "com.scholarchain.phase"}}|{{index .Config.Labels "com.scholarchain.session"}}|{{index .Config.Labels "com.scholarchain.managed-by"}}|{{index .Config.Labels "com.scholarchain.source-head"}}'
$actual = (& docker inspect --format $format $record.containerId).Trim()
$expected = "$($record.containerId)|exited|phase10-local|$label|phase10-start-script|$($record.sourceHead)"
if ($actual -cne $expected) { throw 'Container ID, stopped state, or ownership labels do not match; refusing removal.' }
docker rm $record.containerId
```

This check prints only the container ID, state, and ownership labels; it does not inspect or display environment values. Removing the container does not remove host runtime state, receipts, or audit data. Do not use broad container pruning or volume-removal commands for this cleanup.

The pinned offline validation wrapper is `scripts/phase10-build/run-local-check.ps1`; it requires a new lowercase run label and records immutable receipts. Available task names include `core/test`, `storage/test`, `rag/test`, `services/test`, the focused `Phase10ApiAdversarialSuite`, `root/Test/definedTests`, `storage/StorageAwsContract/compile`, and `check`. Example check syntax (choose an unused label):

```powershell
.\scripts\phase10-build\run-local-check.ps1 -Task 'services/test' -Label fresh-services-docs
```

This guide does not assert a test count or test result. Use the run-specific raw receipts and orchestrator handoff for validation, review, and human decisions. Phase 10 does not discharge the deferred Phase 6 EMR/instructor sequence, Phase 7 live AWS checks, or Phase 8 live ingestion/evaluation and cleanup gates. It grants no authority for cloud calls, credential changes, provisioning, upload, or Phase 11.

## Implementation references

