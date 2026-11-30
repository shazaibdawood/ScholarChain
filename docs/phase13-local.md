# Phase 13 local reproduction

This guide documents local-only interfaces in `scripts/phase13/runner.py` and the observed bounded local results. The [Phase 13 handoff](agent-runs/phase-13/local-20261120/HANDOFF.md) records exact run identities, receipts, and limitations; the [coverage record](agent-runs/phase-13/local-20261120/requirement-coverage.md), reports, and receipts are assembled there. The original [command ownership and evidence plan](agent-runs/phase-13/local-20261119/requirement-command-owner-matrix.md) remains linked as the initial plan. These local results do not establish production readiness, full professor Phase 13 completion, or human acceptance.

## Source and outputs

Phase 13 candidate preparation used source commit `1dffad321f2aa1203db198e044fcec7488bd2270` (parent `d68194b694961cc2d278c928c822d9d0236a789d`, branch `codex/phase07-local`). No Phase 13 source commit was created. The supplied external candidate manifest binds the accepted isolated clone and raw candidate overlays, including newly owned source, tests, collectors, configuration, data and hook inputs. It distinguishes committed source identity from candidate content SHA-256. A committed, clean checkout instead uses the runner's ordinary `source_info(COMMITTED)` path; it does not need a candidate exception. Never stage or commit to make this candidate appear clean.

The runner resolves the checkout from its own path. Invoke it from any current directory with Python 3 (`python` on Windows; Python 3.14 was observed on the current host). Every `--output` must be a new absolute path outside the checkout; don't reuse retained evidence. Keep logs and generated artifacts separate from source identity. The candidate manifest and external output roots are supplied by the orchestrator; don't fabricate or rebuild a manifest from normalized file contents.

## Accepted fixture bundle preparation

The cold Phase 13 reproduction requires exact retained producer inputs. A completed bounded availability check verified all 245 known prerequisite files totaling 1,712,092 bytes; 235 acquired-output files match the accepted existing inventory. The retained root currently recorded for these public research fixtures is `C:/Users/shaza/GitHub/UIC/CS 441/ScholarChain`. This identifies an already-retained local root, not permission to search history/session data or to fetch or regenerate fixtures. On another machine, obtain the exact hash-bound files from an approved local artifact bundle or retained fixture root. Missing files block the run.

The source-controlled preparation interface is available. For a new candidate, freeze its source identity first, then run:

```powershell
python -B <checkout>/scripts/phase13/prepare-fixtures.py --candidate-manifest <external-complete-candidate.json> --retained-root '<approved-existing-retained-fixture-checkout-root>' --output <new-external-fixture-bundle>
$env:PHASE13_FIXTURE_BUNDLE = '<new-external-fixture-bundle>'
```

Use the supplied complete candidate manifest; do not rebuild it. The prepared bundle must bind the actual source commit, candidate content hash, fixed specification SHA-256, and raw hashes for all 245 files. The fixed specification is `tests/phase13/fixtures/accepted-reproduction-inputs.json`, with per-file maximum 2 MiB, aggregate maximum 8 MiB, and maximum 300 files. The candidate remains bound separately from generated bundle artifacts. Preparation makes an external copy only; it does not change source or original evidence.

The accepted dataset, source25 run ID, policy/model/provenance metadata and rows remain unchanged: no generation, resampling, relabeling, row edits or new cloud calls. The normalized acquired fixture is supplied as its accepted 418,577-byte raw CRLF form, SHA-256 `878c7ec20524d0d2a3aa619bf904c1507a8f72151f7352da900fee6c5fa8cfa8`; its 418,576-byte canonical LF form has SHA-256 `b3a5ce9edee45f27d072e1c9c54cc4ccd5fcd1d6ea8aa4696a131ade91b0461c`. The difference is one newline byte. Three historical metadata inputs already have the accepted raw identity. This resolves the mismatch in the external prepared copy without changing the accepted pin.

Set the internal acquired-output binding to `/phase13-fixtures/acquired-output` inside the reproduction container. This prevents fallback to the embedded Windows host path; a caller-supplied host variable must not redirect loading to undocumented files. The package, pipeline and smoke commands do not require this accepted producer-output root. The verified reproduction path is cached Docker; the host-sbt fixture overlay is unsupported/unverified. If the bundle is missing or mismatched, fail closed rather than falling back to implicit paths. Do not install arbitrary versions or retrieve AWS credentials to resolve missing prerequisites.

The corrected assessment explains cold11's 15 failures: omitted native Phase 6 fixtures and source decisions, missing acquired producer root, and the normalized fixture's one-byte line-ending mismatch. Assertions and accepted pins remain active. Final fixture preparation succeeded for the uncommitted candidate, and final15 completed the full check using phase-owned build outputs. The exact candidate content binding and run receipts are in the Phase 13 handoff; these results do not imply a source commit or human acceptance.

## Prerequisites and environment

Pinned local prerequisites observed for this setup:

- Docker Desktop must already be running with the current local context (`npipe` on Windows or a local Unix socket). `DOCKER_HOST` and `DOCKER_CONTEXT` overrides are refused. Do not switch context or pull images automatically.
- Existing Docker image `scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf` and volume `scholarchain-p6-cache-source25-1021` must be present. The JRE in the pinned container is 17.0.20+8.
- Git Bash: `C:/Program Files/Git/usr/bin/bash.exe`; Terraform 1.17.0: `C:/Users/shaza/Tools/Terraform/1.17.0/terraform.exe`.
- The credential-free AWS provider 6.73.0 cache and reviewed lockfile must already exist. Use a new absent workspace outside the checkout; Terraform validation uses the cache and does not init or download.
- The existing JDK archive is `C:/Users/shaza/GitHub/UIC/CS 441/ScholarChain/target/phase6-runtime/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz`, SHA-256 `3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e`. This build JDK 17.0.20.1+1 is distinct from the container JRE. sbt 1.11.7 and scalafmt 3.11.5 are supplied by the pinned offline environment.

On another machine, prepare only these pinned public dependencies/cache/image outside any credentialed AWS or backend context. Verify exact versions, archive digest, provider cache/lock and image digest before running. Do not install arbitrary versions, pull on demand, create AWS profiles or retrieve credentials. `PHASE13_DOCKER_CACHE` is obsolete and unused; do not set it.

Example PowerShell setup (replace the placeholders with actual absolute external paths supplied for this run; the Terraform workspace and each command output directory must be new and absent):

```powershell
$env:PHASE13_SBT_MODE = 'cached-docker'
$env:PHASE13_JDK_ARCHIVE = 'C:/Users/shaza/GitHub/UIC/CS 441/ScholarChain/target/phase6-runtime/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz'
$env:PHASE13_BASH = 'C:/Program Files/Git/usr/bin/bash.exe'
$env:PHASE13_TERRAFORM = 'C:/Users/shaza/Tools/Terraform/1.17.0/terraform.exe'
$env:PHASE13_TF_PROVIDER_CACHE = 'C:/s6lc261114-phase12-cache-20261119'
$env:PHASE13_TF_WORKSPACE = '<new-absent-workspace-outside-checkout>'
$env:PHASE13_CANDIDATE_MANIFEST = '<external-complete-candidate-manifest.json>'
$env:PYTHON = 'python'
$Runner = '<checkout>/scripts/phase13/runner.py'
$Out = '<new-absolute-output-directory-outside-checkout>'
```

Python may be invoked as `python -B`; `PYTHON=python` is needed by the Bash wrapper on Windows hosts without a `python3` alias. Set only needed `PHASE13_*` paths: `PHASE13_SBT_MODE`, `PHASE13_JDK_ARCHIVE`, `PHASE13_BASH`, `PHASE13_TERRAFORM`, `PHASE13_TF_PROVIDER_CACHE`, `PHASE13_TF_WORKSPACE`, `PHASE13_CANDIDATE_MANIFEST`, and command-specific output/image/endpoint/manifest/source/archive paths. `SCHOLARCHAIN_LOCAL_BEARER_TOKEN` is only for local fixture authorization; let smoke create an ephemeral token where supported. Never put token or credential values in command arguments, logs, source, manifests or archives. No AWS credential setup or cloud call is part of this workflow.

## Commands and expected contract

Use `$Runner`, `$PHASE13_CANDIDATE_MANIFEST`, and a different new `$Out` for each command. Equivalent Bash invocation is `python3 -B <checkout>/scripts/phase13/runner.py ...`. The table describes interfaces; observed Phase 13 candidate outcomes are summarized below and bound by receipts in the [handoff](agent-runs/phase-13/local-20261120/HANDOFF.md). A future run must use its own candidate identity and fresh output paths.

| Interface | Invocation | Meaning and expected outcome |
|---|---|---|
| Check | `python -B $Runner check --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --output $Out` | Full offline agent/JSON/shell checks, Phase 12 offline Terraform checks, Phase 13 Python suite, and `sbt check`. Requires pinned prerequisites. For candidate15, final15 passed; Scala reported 496 tests in 47 JUnit reports with zero failures, errors, or skips; Phase 13 Python reported 73 passed and one native Windows symlink skip; Phase 12 Python reported 29 passed and one platform skip, with 14 provider-mocked Terraform tests passed. See the handoff receipts. |
| Package | `python -B $Runner package --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --output $Out` | Builds the Hadoop/Spark bundles and a local fixture image tagged and labeled with source/candidate identity. No image push or seven production-role images. |
| Plan refusal | `python -B $Runner plan` | Unconditional `LOCAL_ONLY` refusal, exit **20**, and no cloud invocation. |
| Synthetic plan | `python -B $Runner plan --synthetic-plan <synthetic-plan.json> --source-sha 1dffad321f2aa1203db198e044fcec7488bd2270 --account 123456789012 --region us-east-2 --output $Out` | Parses only an explicit `SYNTHETIC_PHASE13_PLAN` fixture whose source/account/region identities match. Ohio is explicit in `us-east-2`; receipt says synthetic, not AWS or a saved Terraform plan. |
| Deploy guard | `python -B $Runner deploy` | Dirty candidate refuses with exit **2** at the clean-source check. On a clean committed source, execution still refuses `LOCAL_ONLY` with exit **20**. No `--check-source` exception permits deployment; check-source is only an identity check and must be run in a clean checkout. |
| Smoke | `python -B $Runner smoke-test --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --image <built-local-fixture-image> --output $Out` | Exercises local scripted responses for health/readiness, bounded researcher query for 1840–1850, cited claim evidence, replay/idempotency and expected error. Responses are model-free fixture data; this does not measure generation quality. Ephemeral local container uses no network, 1 CPU, 1 GiB RAM and 128 PIDs; its bearer token is environment-injected and not logged. |
| Pipeline | `python -B $Runner run-bounded-pipeline --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --output $Out` | Two independent accepted local synthetic-fixture runs: Hadoop LocalJobRunner and existing Spark `Phase6AlgorithmsSuite`. Requires `PHASE13_SBT_MODE=cached-docker`. This is not the earlier eleven-job production pipeline or EMR; Hadoop output is bounded to 10,000 files/512 MiB, Spark uses local[2], 2 CPUs/5 GiB, and tasks have bounded 1200-second deadlines. |
| Experiment fixture | `python -B <checkout>/experiments/phase13/materialize_manifest.py --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --output <new-external-fixture.json>` then `python -B $Runner run-experiment --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --manifest <fixture.json> --output $Out` | Materializer creates an explicitly unapproved (`humanApproved=false`), model-free local fixture manifest. Collector is limited to 1 CPU, 64 MiB address space, at most 30 seconds, 64 KiB output and at most 10 items; managed container has no network. Not a scientific experiment or human/model evaluation. |
| Archive | `python -B $Runner archive-evidence --candidate-manifest $env:PHASE13_CANDIDATE_MANIFEST --source <evidence-dir> --manifest <explicit-allowlist.json> --output $Out` | Copies explicitly allowlisted files only. It checks path components, symlinks/reparse points, recursive traversal, overwrite, banned credential/state/cache locations and secret patterns. No upload, CloudWatch export or release metadata is provided by this local path. |
| Cleanup list | `python -B $Runner cleanup --list` | Prints nine finite symbolic future targets (seven named ECS services, SQS jobs queue and DLQ), unresolved IDs, and `deletion:false`; no account inspection. Cleanup without list always refuses `LOCAL_ONLY`, exit **20**. No local-delete implementation exists. |

### Bounded execution and local packaging source contract

These are limits and safeguards in the current source. Candidate15 completed the full check under the bounded cached-Docker runner. Its fixed `check` task has a 2,400-second deadline; each other allowlisted sbt task has a 1,200-second deadline. The subprocess runner caps captured stdout and stderr at 8 MiB per stream. Timeout or child failure preserves the originating failure code through owned-container cleanup, and mutating operations are not retried. Review the actual receipt and raw logs linked from the handoff for observed behavior.

The cached sbt container mounts the source-controlled Log4j2 properties and supplies fixed SLF4J Simple properties through the public `JAVA_TOOL_OPTIONS` environment variable, inherited by forked JVMs. The accepted runtime actually selects SLF4J Simple 2.0.17 ahead of Log4j2, so both backends are configured: `org.slf4j.simpleLogger.defaultLogLevel=info`, `org.slf4j.simpleLogger.log.org.apache.spark=warn`, `org.slf4j.simpleLogger.log.org.apache.hadoop=warn`, and `org.slf4j.simpleLogger.log.org.sparkproject.jetty=warn`. The Log4j2 configuration also keeps root/application logging at INFO and Spark, Hadoop, and vendor Spark packages at WARN. WARN and ERROR remain available. The candidate15 dual-backend level probe passed; its receipt and output are recorded in the handoff. The earlier candidate09 capture-limit failure is historical and was superseded by final15, not a full-check result. The current 2,400-second `check` and 1,200-second other-task deadlines and 8 MiB per-stream capture cap remain in force.

Packaging writes an empty Docker CLI `config.json` (`auths` only) into its new external output directory. It verifies the selected local Docker endpoint and existing default Buildx builder, checks that a deterministic local base alias resolves to the pinned base image ID before and after building, and invokes Buildx without pulling or pushing. Candidate15 packaging passed and produced Hadoop/Spark bundles plus a local fixture image; the handoff binds their exact identities. This image is for local fixtures and does not establish a runnable production service or deployment image. Seven production-role images remain blocked by missing application entrypoints and integration.

`plan` fixture output, command refusal codes, and successful local fixture runs are different evidence classes. Inspect each command's receipt, raw stdout/stderr hashes, exact generated artifact IDs and paths for actual outcomes. A refusal proves only that guard's local contract. It is not plan, IAM, account, application or deployment evidence.

### Future selected-environment planning and review

The future `scripts/plan.sh` interface is `--environment local|course|persistent`; this names a requested environment and does not authorize cloud access. The current Phase 13 runner still refuses all real planning unconditionally (exit 20), regardless of environment variables. No real Terraform plan, backend access, account inspection, or plan approval is implemented or evidenced here. Synthetic plan fixtures remain explicitly synthetic.

Any separately authorized future real-plan review must bind the full source SHA and clean-source status, selected environment, reviewed tfvars, provider lock, and backend receipt. It must preserve the binary saved plan with raw byte size and SHA-256 alongside a saved-JSON summary; identify the actual AWS account ID and Ohio region (`us-east-2`) from separately authorized evidence; and enumerate create, change, destroy, and replacement counts plus the concrete IAM and stateful-resource action lists. Human approval must be an explicit signature bound to that exact plan, source, account, and region. A plan review never triggers automatic apply. Reuse the existing Phase 12 receipt verifier and approved deployment path; do not create a second approval mechanism. The Phase 12 readiness checklist remains a separate, unsigned prerequisite record.

Cleanup currently lists nine finite symbolic targets with unresolved concrete identifiers. A future cleanup review must first list its finite exact target set and obtain separate human confirmation bound to those exact targets. Retain required state, logs, reports, and data, including retained S3, DynamoDB, Neptune, KMS, S3 Vectors, and ECR resources. EMR `prevent_destroy` requires its own separate gate. Deletion remains disabled, and no local-delete implementation exists.

The shared Phase 12 offline helper repair is also part of the reproduction record: `scripts/phase12/offline-checks.py` is the shared bounded runner (8 MiB output cap); its `-verbose` Terraform argument was removed while preserving all assertions. The current wrapper's nine help calls from an external working directory passed with `PYTHON=python`. The local experiment fixture reported three observations, sum 12, mean 4; this is fixture output, not a final candidate result or scientific evaluation. For exact commands and receipts, consult the run handoff; this guide deliberately does not freeze mutable candidate hashes or execution results.

## Failure handling and deferred gates

Commands print greppable `STEP` markers, use explicit failure codes, bound subprocess time and captured output, and retain logs/receipts in the requested external output directory. They do not retry mutations. On failure, preserve the first failing code and evidence; cleanup only phase-owned container IDs created by that command. Never stop or remove shared Docker containers, images, volumes, caches, prior evidence, state or retained logs. Local rollback is limited to stopping the command's own disposable container while preserving receipts.

All cloud execution is disabled independently of environment variables. Terraform real plan/init/backend access, AWS identity/account/IAM/state/cost review, deployment/spending, uploads and cloud cleanup remain deferred. Production service startup/adapters/authentication, distributed evidence and idempotency, seven runnable production roles, genuine generation and human quality evaluation remain gaps. Earlier successful eleven-job EMR validation and instructor sequencing, Phase 7 live AWS, Phase 8 live ingestion/evaluation/required scale or a genuine instructor exception, and actual performance/cost obligations are still pending. No human Phase 13 acceptance is recorded. Phase 14 and destructive cleanup are outside this guide.

The Phase 12 reproduction constraints and unsigned gates are recorded in [the Phase 12 handoff](agent-runs/phase-12/local-20261118/HANDOFF.md), [safe reproduction record](agent-runs/phase-12/local-20261118/safe-reproduction-final.md), and [real-plan readiness checklist](agent-runs/phase-12/local-20261118/deferred-real-plan-readiness-checklist.md). The Phase 13 command ownership and evidence plan is [here](agent-runs/phase-13/local-20261119/requirement-command-owner-matrix.md).
