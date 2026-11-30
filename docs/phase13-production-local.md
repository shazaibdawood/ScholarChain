# Phase 13 production-capable local reproduction

This guide describes the uncommitted Phase 13 production continuation on top of the accepted local reproduction profile. It is a reproduction procedure and an implementation map; it is not a production-readiness declaration. The older [Phase 13 local reproduction guide](phase13-local.md) remains authoritative for the accepted fixture profile, its candidate manifest, retained 245-file input bundle, and nine command interfaces. The production run's human-facing [HANDOFF](agent-runs/phase-13/production-local-20261120/HANDOFF.md) and [requirements coverage](agent-runs/phase-13/production-local-20261120/requirement-coverage.md) summarize authorized scope and evidence. The older accepted packet remains immutable.

## Status and identity

This continuation is based on accepted partial packet/base commit `1050a728c7b01035e41e304c59098c6cd4aa29f4` on `codex/phase07-local`; the production continuation is uncommitted. The accepted commit, candidate overlay content hash, runtime artifact fingerprint, and any generated image are separate identities. Use the orchestrator-supplied candidate manifest and isolated source materialization for candidate runs; do not stage or commit to make the source appear clean. This guide describes contracts and procedures, not current acceptance. The production run's [HANDOFF](agent-runs/phase-13/production-local-20261120/HANDOFF.md), once assembled, is authoritative for final status, results, and image identities. The historical wheel-budget deviation remains as recorded, without an exception approval or acknowledgement; see the immutable budget evidence in the run directory. No full Phase 13 completion or current approval is claimed here.

Historical validation snapshots are tied to their source identities. At focused-25/source-15, service tests reported 44/48 passing; four parser-fixture tests failed in that snapshot, and the fixture was subsequently repaired but not verified in that result. A later source-15 storage run reported 145/145 passing. These snapshots do not substitute for the final candidate-bound results in the run handoff.

Other local receipts are also candidate-bound. Candidate 19 (`1050a728c7b01035e41e304c59098c6cd4aa29f4`, uncommitted content SHA-256 `3ba47b2dd652adb144731ff625e3bdf5f968f8d14b0cbf6857b56ad99b013223`) recorded a bounded LOCAL pipeline PASS: from the fixed 10-file fixture input and four-source manifest, Hadoop produced 96 local output files totaling 47,907,521 bytes, and the Spark suite reported 27 JUnit tests passed. This used fixed synthetic/local fixtures; it is not the eleven-job EMR validation, production ingestion, or AWS evidence. The candidate-19 archive-guard check ran in the pinned Linux container and passed three methods/five cases with zero skipped; it did not change Windows host permissions. See `pipeline-01-summary.json`, `pipeline-01-result.json`, and `archive-native-02-result.json` in the production run directory.

Historical snapshot: at the service/storage owners' authored revision, before the isolated rerun, these changes had not yet been compiled or verified. They add an outbound RPC global 64-slot deadline watchdog, propagate exact remaining request deadlines, use per-peer circuit breakers, and disable POST retries. These controls are intended to bound stalled request bodies as well as connection and response handling; this snapshot is not evidence of a completed end-to-end test. Later verification belongs in the production run handoff.

The accepted MiniLM binding is `sentence-transformers/all-MiniLM-L6-v2`, revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`, model SHA-256 `6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452`, 384 dimensions, and settings hash `1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e`. An actual bounded Windows CPU inference produced a finite normalized 384-value embedding and matched the accepted asset and settings pins. That receipt verifies embedding inference only; it does not verify the Java adapter, Linux package, vector service, generation, or answer quality.

## Local runtime inputs

Use only already-retained, hash-verified inputs and pinned local tools. The production candidate expects:

- The pinned local Docker image `scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf` and its local Linux/amd64 Docker engine. The production image uses the cached, digest-pinned `LOCAL_PRODUCTION_BASE` in `Dockerfile`; package refuses an absent or mismatched base and does not pull it.
- The existing six model assets under the accepted `target/phase8-model` asset root. Verify their sizes/digests through `scripts/phase13/local_minilm_worker.py`; do not download or substitute model assets.
- The staged runtime tree at `target/phase13-production/python-runtime` must be copied as a tree, preserving every top-level entry, including the empty `bin/` and `include/` directories. A files-only copy omits required structure and can make packaging refuse an otherwise valid staged runtime. Preserve the existing stage and its manifest; this is not a request to reacquire files or reset the historical download budget.
- CPython 3.12.3 Linux/amd64 and the complete hash-pinned CPU wheel closure from the dependency ledger. The recorded stage contains 29 wheels (52,123,518 compressed bytes; 171,901,620 expanded bytes); its manifest SHA-256 is `d57d4e94379afc230b3fc8b1a66f755056624a2984ff3d9302bddf58a5854c13` and its requirements lock SHA-256 is `2c5f4ead863147493eb98de3be20a38a6c9aca91205b73a77984491d32683b8b`. The human-approved acquisition was limited to the exact contract and 128 MiB (134,217,728 bytes) aggregate. The immutable deviation record documents three retained 29-wheel copies totaling 156,370,554 bytes, 22,152,826 bytes over that cap. The final copy alone is 52,123,518 bytes. The two failed-attempt copies remain preserved; no exception approval or acknowledgement is recorded. This historical deviation is unchanged by subsequent validation. The recorded repair adds a cumulative retained-byte guard for future attempts and offline reuse of a valid stage; its READY/reuse result and 16 script tests do not erase the deviation or authorize more downloads. See `resource-budget-deviation-01.json` and `resource-budget-repair-01.json` in the production run evidence.
- The recorded build tool pins are sbt 1.11.7, Scala 3.7.4, scalafmt 3.11.5, and build JDK 17.0.20.1+1; the production runtime JDK is 17.0.20+8. Docker is 29.6.2 with the pinned local Linux/amd64 image above. The production package runner invokes the allowlisted `phase4HadoopBundle`, `phase6Bundle`, and `phase13ProductionContractRuntime` tasks. The contract-runtime task depends on `phase13ProductionRuntime` and `root / Test / compile`, while staging only the fixed contract-test suites and runner separately from the image. Use the package runner instead of repeating the expensive runtime task directly. These pins describe prerequisites, not a build result. For the full check, use the pinned JDK/build cache and offline Terraform provider prerequisites in the [fixture-profile guide](phase13-local.md).
### Rebind the retained CPU runtime in a new isolated checkout

A clean source checkout cannot reuse the retained wheel stage by changing its ledger in place: the acquired manifest authenticates the original ledger bytes, including CRLF representation, and the older worker hash. The offline helper verifies the original stage against its exact old ledger, checks that the current ledger differs only in the worker source hash, copies the retained stage, and changes only the derived `manifest.json` source-section binding. It performs no downloads or package installation. The current checkout's `docs/dependency-ledger.md` remains authoritative. The old snapshot is read-only provenance used only to authenticate the already-retained stage; the derived manifest is validated against the current ledger and worker. This metadata-only copy does not grant acquisition approval or clear the recorded historical wheel-budget overage; retain the old stage and failed attempts.

Supply these two **external retained inputs** explicitly to the new isolated checkout:

- Original source stage: `C:\s6lc261114\target\phase13-production\python-runtime`; its original `manifest.json` SHA-256 is `d57d4e94379afc230b3fc8b1a66f755056624a2984ff3d9302bddf58a5854c13`. The stage contains the 29-wheel closure and must remain byte-intact.
- Exact old ledger snapshot: source provenance is `C:\s6lc261114-p13prod-bindings-20261120\verified-source60-owned-payloads\docs\dependency-ledger.md`; raw file SHA-256 `9d947dc9745c3294bd88a9b56fe23c26261eb6ede1a2b481b90657ba3796cbc9`; exact CRLF section SHA-256 `727026bd1eff1cca631d32fdb493168dc3639ef4b87bf6d82eb4a2708f203a32`. For portable checkouts, use the Git-safe wrapper `docs/agent-runs/phase-13/production-local-20261120/prerequisites/cpu-runtime-prior-ledger-bytes.json`, which stores `rawBytesBase64`, `bytes`, and `sha256`. Do not use its raw `.txt` WIP sibling: Git line-ending conversion can change the bytes. LF-normalizing or recreating this file changes its provenance and will fail validation. If the exact retained stage or Git-safe wrapper is unavailable, ask the orchestrator to provide it; do not reconstruct from the current ledger or download replacements.

For a portable invocation, set `$Checkout` to the new isolated source checkout. Decode the Git-safe JSON wrapper to a **new external raw file** and verify its exact bytes and hash before using it. Use a new absolute path outside the checkout, under an existing ordinary directory with no symlink or junction parents; the command checks this and opens the output exclusively so it cannot overwrite an existing file:

```powershell
$Checkout = '<absolute isolated checkout path>'
$Payload = Join-Path $Checkout 'docs/agent-runs/phase-13/production-local-20261120/prerequisites/cpu-runtime-prior-ledger-bytes.json'
$OldLedger = '<new absolute external path>\dependency-ledger-prior.md'
python -c "import base64,hashlib,json,pathlib,sys; d=json.loads(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8')); b=base64.b64decode(d['rawBytesBase64'],validate=True); assert len(b)==d['bytes']==12058 and hashlib.sha256(b).hexdigest()==d['sha256']=='9d947dc9745c3294bd88a9b56fe23c26261eb6ede1a2b481b90657ba3796cbc9'; p=pathlib.Path(sys.argv[2]); r=pathlib.Path(sys.argv[3]).resolve(); assert p.is_absolute() and p.parent.is_dir() and not p.resolve().is_relative_to(r) and not p.exists() and not p.is_symlink(); assert all(not q.is_symlink() and not getattr(q,'is_junction',lambda:False)() for q in (p.parent,*p.parent.parents) if q.exists()); f=p.open('xb'); n=f.write(b); f.flush(); f.close(); q=p.read_bytes(); assert n==12058 and len(q)==12058 and hashlib.sha256(q).hexdigest()==d['sha256']; print('verified exact prior ledger bytes')" $Payload $OldLedger $Checkout
```

Then set the retained stage path to the externally retained source stage and use a new derived stage/receipt path:

```powershell
$OldStage = '<absolute path to verified retained original stage>'
$DerivedStage = Join-Path $Checkout 'target/phase13-production/python-runtime'
$Receipt = '<new absolute external path>\cpu-runtime-rebind.json'
python -B (Join-Path $Checkout 'scripts/phase13/stage-local-cpu-runtime.py') `
  --rebind-verified-stage $OldStage `
  --old-ledger-snapshot $OldLedger `
  --derived-stage $DerivedStage `
  --derived-receipt $Receipt
```

All four path arguments are mandatory. The derived stage must be the new checkout's canonical target path; the old inputs and receipt must be outside that checkout, and both output paths must be new. The recorded source-62 rebind invocation exited 0 against the original manifest above. The original runtime pin section binds worker SHA-256 `fbd505d2fe9e131d35034e0bda2c884ac3b3ad31ab9af7bf85144d4a65279c62`; the current worker is `2c4bb8a4d32e8195f3d7d4cb023724ded34fc676cd6f334bc7a5250b53849007`. Only `pythonWorker.sha256` differs between those CPU runtime pin sections. A bounded direct Linux Python/ONNX Runtime worker invocation using this current worker reported `status=OK` and 384 dimensions, with the prior image used solely as the pinned Linux runtime/model prerequisite. That is not a new package, Scala adapter, production image, full-check, or end-to-end pass. See the exact source-bound records in the production run directory.



Set only the paths needed for the selected command. Outputs must be new absolute paths outside the checkout. For a candidate, the complete manifest is supplied by the orchestrator and must bind the source base and every overlay. Keep each command's logs, runtime staging, and image evidence outside the source identity inputs.

```powershell
$env:PHASE13_SBT_MODE = 'cached-docker'
$env:PHASE13_CANDIDATE_MANIFEST = '<orchestrator-supplied-complete-candidate-manifest.json>'
$Runner = '<checkout>/scripts/phase13/runner.py'
$PackageOut = '<new-absolute-external-package-output>'
```

The nine top-level scripts in `scripts/` are dispatchers into this same runner: `check.sh`, `package.sh`, `plan.sh`, `deploy.sh`, `smoke-test.sh`, `run-bounded-pipeline.sh`, `run-experiment.sh`, `archive-evidence.sh`, and `cleanup.sh`. On Windows Bash, use forward-slash script paths, for example `C:/.../scripts/check.sh`, and set `PYTHON=python` for the wrapper. On Bash hosts, use `python3 -B` when invoking the runner directly. The scripts resolve the checkout from their own path. The fixture-profile interfaces and constraints remain in [phase13-local.md](phase13-local.md).

Serialize SBT-backed authoritative commands when they share the pinned `scholarchain-p6-cache-source25-1021` volume. Concurrent runs can contend on SBT boot and Ivy locks and reach bounded timeouts; wait for the active command instead of deleting locks or weakening guards. The production run [HANDOFF](agent-runs/phase-13/production-local-20261120/HANDOFF.md) remains authoritative for final run status and results.

## Production build and package

The explicit production package command is:

```powershell
python -B $Runner package --production --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --output $PackageOut
```

This requests the bounded local production-role candidate path. It checks the staged CPython runtime and hash manifest, invokes the package task sequence described above, verifies the compiled main/factory and seven-role manifest, checks the cached digest-bound base and existing local Buildx builder, then builds with `--network=none` and `--pull=false`. It records a source/candidate/runtime-bound local image manifest. It does not push the image, launch services, contact AWS, or authorize a deployment. Missing prerequisites or classes are a refusal, not a successful package.

The separate default command, `package` without `--production`, continues to build the existing local fixture profile. Its synthetic responses and local fixture image are not evidence for the production runtime.

The default `smoke-test` command without `--production` remains the model-free fixture smoke. The `--production` smoke path uses the packaged production image and mounts the exact test-only classes/framework libraries read-only into a container created from that image ID, with production classes first on the classpath. Its contract suites start the real `ProductionServiceRuntimeFactory`/`ProductionServiceMain.start` HTTP servers against loopback synthetic protocol fixtures and scripted model/data. This exercises packaged role composition; the seven roles’ positive factory/Main.start composition and six actual HTTP tests are reported separately from entrypoint probes. The same `scripts/smoke-test.sh --production` command also runs a bounded positive packaged-default `ProductionServiceMain` verification-role smoke using strict runtime config, loopback binding, network isolation, and a synthetic scoped bearer injected through a named environment variable. It supplies no real AWS credentials and makes no AWS authentication or provider calls. This exercises fixed package-role binding, named secret mapping, default-main selection, health/readiness, and shutdown. This documents the implemented procedure, not an executed result; candidate-bound execution results belong in the production run handoff. The existing default-entrypoint negative configuration probes remain distinct. No local smoke is a live AWS/provider query, quality evaluation, proof of cloud readiness, or proof of production acceptance; other-role cloud bootstrap remains unverified.

## Production service shape

The candidate defines seven separately selectable service roles. The configured production Java runtime is 17.0.20+8 and `prlimit` is 2.39.3 (SHA-256 `17064f67e650d6152a6902b013aab496b54c87587c8eea6f5023aafee6154069`); the build JDK 17.0.20.1+1 is distinct. The intended request path is:

```mermaid
flowchart LR
  Client[Client with scoped bearer] --> Query[Query HTTP role]
  Query --> Worker[Worker HTTP role]
  Query --> Read[Graph, vector, ranking roles]
  Read --> Stores[(Neptune, S3 Vectors, DynamoDB, S3)]
  Worker --> Queue[SQS delivery]
  Worker --> State[(Fenced DynamoDB state and audit)]
  Worker --> Flow[Step Functions dispatch]
  Flow --> Bedrock[Bedrock provider boundary]
  Query --> TLS[Explicit TLS and peer trust]
  Worker --> TLS
```

| Role | Intended responsibility | Durable boundary |
|---|---|---|
| `query` | HTTP authentication, query/job submission, readback, evidence and explanation endpoints | Delegates job writes to the worker's durable coordinator; reads use configured storage services |
| `graph` | Bounded graph metrics and path retrieval | Neptune and published Phase 6 run binding |
| `vector` | Semantic lookup and accepted MiniLM query embedding | S3 Vectors plus the pinned local CPU worker contract |
| `ranking` | Deterministic result ranking | Existing RAG algorithm and configured evidence sources |
| `synthesis` | Answer synthesis through the configured provider boundary | Bedrock adapter is present in code; live provider access is not part of local verification |
| `verification` | Evidence and claim verification | Evidence bundle and provenance policy |
| `worker` | Durable asynchronous work delivery and completion | SQS, fenced DynamoDB state/audit, and Step Functions dispatch |

The entry point is `edu.uic.scholarchain.services.ProductionServiceMain`. Select exactly one configuration source with either `--role <query|graph|vector|ranking|synthesis|verification|worker> --config <path>` or `--role <role> --config-env SCHOLARCHAIN_PRODUCTION_CONFIG_JSON`. The environment option reads strict JSON from that one explicitly named environment variable (bounded to 64 KiB); it is exclusive with `--config`. The file option accepts a bounded strict JSON file (up to 1 MiB). Both reject includes, substitutions, and ambient system-environment resolution.

`ProductionServiceRuntimeConfig` requires an exact runtime key set, including `applicationSourceRevision` (40 lowercase hex), `applicationSourceKind`, `applicationCandidateContentSha256` (64 lowercase hex), and `applicationArtifactSha256` (64 lowercase hex). These are distinct identity bindings: accepted source revision and candidate content identify source inputs; `applicationArtifactSha256` identifies the production runtime manifest/inventory. The separate canonical runtime binding fingerprint is calculated from validated nonsecret configuration; rotating credential environment-name references are excluded. Do not conflate that fingerprint, source/candidate hashes, and package artifact digest.

Planner and synthesis model IDs remain explicitly configured inputs. The production factory's read-only `FoundationModelAvailabilityPort` checks each required exact ID (planner and synthesis) against Bedrock foundation-model metadata under one shared deadline of at most four seconds. IDs must match the supported lowercase published foundation-model identifier pattern and be at most 140 characters. Only `Available` for the exact configured ID allows the model availability readiness check to pass; unsupported metadata references, profiles, ARNs, unknown IDs, authorization failures, and unavailable/not-ready states stay not-ready. There is no alias substitution or default model selection. This metadata readiness check does not change the configured generic Converse allowed-model policy. Availability metadata is not proof of `InvokeModel`/Converse permission, successful generation, model quality, or answer quality. It makes no paid Converse call as a health check. Users must supply approved, supported, configured model IDs; this documentation makes no provider/model selection decision.

The metadata operation is `bedrock:GetFoundationModelAvailability`. The unchanged Phase 12 permissions do not authorize this new action: any future IAM addition requires a separate real-plan and permission review. No AWS/API calls or credential access occurred in this local continuation. Secret material remains injected by reference/name only and is never read into configuration evidence.

HTTP API authentication uses configured scoped-bearer bindings. Secret values enter only through explicitly named environment variables, never literal config. AWS service authentication is separate: `credentialMode` selects explicit session-credential environment names or `ecs-task-role`, which uses an explicitly named environment variable containing the ECS credentials relative URI (for example, `/v2/credentials/<id>`). No default credential chain is selected.

TLS supports either legacy absolute file references (`serverKeyStore` and `peerTrustStore`) with named password environment variables, or injected in-memory PKCS12: named environment references point to base64 PKCS12 bytes, and separate named password references supply their passwords. Each side uses one source form, not both. The injected form is bounded and decoded in memory; secret values and store bytes do not belong in config evidence or logs. HTTPS peer targets require explicit peer trust. Terraform `runtime.tf` injects `SCHOLARCHAIN_PRODUCTION_CONFIG_JSON` as the nonsecret per-role config and maps only each role's `secret_arns` entries into that ECS task's secret environment; `variables.tf` requires keys shaped `role/SCHOLARCHAIN_ENV_NAME` and Secrets Manager ARNs as values. Never put secret values in `production_config_json_by_role`.

Each of the seven roles is explicitly selected and its factory dependencies are role-specific; a role with missing dependencies must fail instead of falling back to fixture composition. Routes expose `/metrics` with `metrics:read` and public graph reads with `graph:read`. Worker configuration requires queue and Step Functions state-machine ARN plus definition hash. The Phase 12 Step Functions verified gate remains false; this source/configuration does not change or satisfy that gate. Configuration and source inspection establish these contracts only; they do not show that any production role starts or passes an end-to-end request.

## Telemetry and resource-bound inspection

For a candidate-bound `--production` image smoke, inspect the authenticated `/metrics` response using a principal with `metrics:read`, and bind it to the exact candidate and image ID in the run handoff. HTTP latency uses finite cumulative buckets of 10, 50, 100, 500, 1,000, 5,000 milliseconds and `+Inf`, with sum and count. HTTP request/status/byte/retry counters, evidence bytes, typed verification outcomes, answer dispositions/abstentions, worker outcomes, storage operation/outcome/latency/byte/throttle/conditional-event counters, and only the observed queue attributes (visible, in-flight, delayed) are bounded operational signals. If output exceeds `maxBodyBytes`, it is cut on complete-line boundaries and ends with `# metrics_output_truncated 1`; a truncated scrape is not a complete snapshot.

The `scholarchain_llm_requests_total{stage,model_id,outcome}` family counts admitted provider-port invocations at planner, synthesis, or other stages, with model labels drawn from a configured allowlist of at most 32 IDs or `unknown`. Related latency, retry, and usage counters describe observed adapter data. Missing usage (`None`) and present-but-unknown usage (`Some(None,None)`) are not measured zero tokens; partial input/output usage fields must not be imputed. Admission scheduling limits do not prove exactly-once physical SDK calls or paid provider requests. Metrics must not expose request bodies, secrets, caller identities, query text, or trace IDs as labels.

Telemetry observers are trusted bounded, nonblocking callbacks. Expected nonfatal error and interruption handling does not make arbitrary blocking callbacks or fatal JVM errors harmless. Inspect callback implementations and their accounting path within the candidate; counters alone do not prove absence of hidden work or exact external call counts.

The production image resource probe must verify a finite 2 GiB cgroup memory-controller limit and the pinned `prlimit` CPU-time and process-count bounds, rather than inferring enforcement from configuration alone. On the inspected Linux runtime, cgroup pseudo-files reported a stat size of zero; read their contents instead of treating that file size as the limit. The guard is source-defined, but the new image inference/resource probe result must come from its candidate-bound receipt. Existing MiniLM inference evidence is bounded Windows-host evidence only; a failed Linux/source32 attempt is not Linux image inference success. These instrumentation/resource contracts do not establish completed mandatory feature/full/image checks, live performance, CloudWatch observability, or genuine generation quality. The handoff is authoritative for current verification status.

## Internal role RPC deadline contract

A 45-second model-stage budget previously allowed outgoing work to outlive the receiving role HTTP endpoint's default 15-second request budget; the service owner reported this mismatch as `INVALID_RPC_DEADLINE`. The current production factory source sets `ProductionServiceRuntimeFactory.internalRagRpcBounds` to a 10-second maximum outgoing RAG role RPC deadline. Each call still uses the earliest of its caller/model-stage deadline, the job deadline, and `now + 10 seconds`. The 10-second cap is below the default 15-second role HTTP budget, leaving time for the receiving request to finish its bounded handling.

This is an outgoing per-RPC cap. Long model-stage budgets do not authorize longer role HTTP requests. The receiving HTTP deadline and authentication checks are unchanged; do not relax them to accommodate a caller. The current Java HTTP client policy disables automatic method retries, and role RPC POSTs must not be automatically retried because a timed-out request may already have been accepted. These source-level settings describe the contract; they are not evidence that the latest source compiled or that a live RPC succeeded.

## Local boundaries and deferred gates

Production source code is candidate implementation, not proof that all seven roles start or interoperate beyond the bounded contract suites. The local-only validation boundary is: use loopback protocol fixtures; do not contact AWS endpoints, resolve credentials, invoke Bedrock, upload artifacts, or create cloud resources. Do not set real credential variables for a local run. Keep default fixture smoke results distinct from `--production` image-bound service-contract results, the existing negative default-entrypoint probes, and the implemented positive verification-role default-main image smoke. The positive smoke is a bounded local startup/health/readiness/shutdown procedure using a synthetic bearer injected through a named environment variable; it uses no real AWS credentials, AWS authentication, or provider calls. Its implementation does not establish that it has run. None of these local procedures is a live query or quality evaluation. Image-contract and entrypoint probe execution results belong in the candidate-bound run handoff. Do not infer production readiness or other-role cloud bootstrap from a refusal probe, fixture contract suite, package manifest, or image identity alone.

The package and check interfaces accept candidate identity. The old `plan`, `deploy`, and `cleanup` guards remain in force: a local plan is a refusal or explicitly synthetic fixture, deploy is blocked, and cleanup listing is symbolic with deletion disabled. Real Terraform planning/backend access, AWS identity/IAM and state/cost review, service deployment and readiness, CloudWatch/performance/cost evidence, uploads, EMR jobs, and destructive cleanup remain deferred. Phase 14 is not authorized. A configuration file, image, test report, or readiness field cannot waive these gates.

## Human inspection checklist

For a future bounded local review, bind the inspected results to the exact candidate manifest and generated image/runtime digests, then inspect:

1. Candidate source base, overlay hashes, runtime-stage manifest, model asset pins, production image ID and labels; distinguish fresh evidence from reused accepted-fixture evidence.
2. Strict configuration parsing, explicit role and TLS settings, injected credential-name mapping, bearer scope enforcement, and redaction. Confirm no literal secret values appear in any output.
3. Query submission and durable job/result/evidence readback; replay identity and duplicate submission behavior; malformed input and failed worker delivery handling.
4. Worker fencing, lease/deadline behavior, SQS visibility/acknowledgement, audit provenance, Step Functions request binding, and Bedrock adapter request/response mapping using local protocol fixtures only.
5. Query-to-worker HTTPS trust and server TLS setup, all inter-role bindings, readiness semantics, and each role's process exit behavior. Configuration validation alone does not show service startup.
6. Refusal receipts for missing runtime, unsupported role/config, non-loopback fixture endpoint, and forbidden cloud/credential operation; inspect raw logs and verify no mutation escaped the phase-owned output/runtime/image paths.
7. The candidate-bound results and image identity in the production run [HANDOFF](agent-runs/phase-13/production-local-20261120/HANDOFF.md), when assembled, along with independent review evidence. The old accepted packet is immutable; the current production continuation's final status belongs to the orchestrator.

No human acceptance, review verdict, deployment approval, or project persistence authorization is implied by this checklist.
