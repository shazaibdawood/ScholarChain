# Phase 12 operator scripts (LOCAL candidate)

Cleanup, rollback, smoke, and bounded-pipeline operations retain the unconditional `require_cloud_authorization` refusal. The plan and deploy CLI paths require separate, exact human approval files and independently supplied SHA-256 values; environment variables alone do not authorize them. These interfaces do not establish current account readiness or grant cloud execution authority. `--help`, `--offline-check`, and cleanup `--list` are local-only.

The plan route requires an existing local state file and human-attested backend/state receipt with its exact path and opaque SHA-256, the `default` workspace, a nonsecret explicit tfvars file, provider lock, Terraform configuration and binary, AWS CLI binary, approved account/region/principal/profile, source commit/tree, exact output path, expiry, runtime/cost bounds, and plan-only approval. For Terraform's implicit local backend, the human receipt and approval may use the exact `ABSENT_IMPLICIT_LOCAL` sentinel only when backend metadata is absent from both the approved `TF_DATA_DIR` and checkout. If metadata is present, the route checks its approved opaque hash and parses bounded metadata JSON to require backend type `local` with a path matching the approved state path; explicit backend stanzas are refused. Any backend stanza or metadata appearance invalidates the absent sentinel. No backend is initialized automatically. The route plans against the approved local state with `-refresh=false` and exports JSON from the saved plan. Saved plans and JSON exports are capped at 50 MiB. Apply needs a different approval bound to the saved plan, receipt, saved-plan JSON, action-review digest, deployment manifest, and evidence directory. It re-exports JSON from the plan and checks its hash before STS or apply. The action review must enumerate every resource action and attest IAM, network, encryption, and stateful-action review. Both routes share a monotonic deadline, sanitize child environments, preserve capped stdout/stderr, and stop on failed or uncertain operations. These receipts do not establish AWS permissions or billing headroom.

## Capability and application boundary

`deploy.sh` contains saved-plan apply and seven-role ECS verification. `rollback.sh` targets only the seven role task-definition ARNs in a prior full manifest and verifies Git-SHA images plus image digests; it never rolls Terraform state backward. `smoke-test.sh` first describes every deployed role and verifies the current manifest revision/image, then probes only unauthenticated `/healthz` and `/readyz` with strict response/time limits. The existing service health contract reports `status=alive` and `status=ready`; fixture/unconfigured modes are not production readiness. These endpoints do not authenticate, and no query-generation quality claim follows from them. No credentials or secrets are fetched by the smoke script.

`run-bounded-pipeline.sh` is a legacy Phase 12 wrapper and remains behind the Phase 12 hard refusal. Its unreachable candidate envelope uses a deterministic Standard Step Functions execution ARN, rejects conflicting input for a reused name, and requires a separate worker receipt before claiming completion. The accepted Phase 14 live operations interface is separate: `scripts/phase14/operations.py` supports approved bounded smoke, collection, export, deployment-result, and rollback operations, including authenticated query-to-job-to-result/evidence/provenance checks. That interface does not release the Phase 12 wrapper's guard or prove that its specific Step Functions worker-receipt adapter exists. Local fixtures are not live cloud results.

## Cleanup scope and safety

`cleanup.sh --list` prints the finite intended ephemeral addresses: seven ECS services and the jobs queue plus DLQ (`aws_sqs_queue.dlq`). The default invocation prints that list and exits with an error. `--execute` also prints the inventory first, then meets the unconditional local-only refusal. The unreachable algorithm accepts only literal service/queue targets, requires quiescence and retained-resource preservation evidence plus separate exact plan approval, inspects the JSON plan against an allowlist, and applies only a saved plan. EMR is excluded because of deletion protection. All S3 buckets, objects and versions, DynamoDB, Neptune, KMS, S3 Vectors, ECR, Terraform state, logs, artifacts and evidence remain retained. Never run general `terraform destroy`.

The cleanup authoring path needs a second person to inspect generated plan JSON and issue a signoff binding its exact digest and fresh inventory. That signoff is not created by this repository. Cleanup remains prohibited by this local candidate guard regardless.

## Local validation

### Bounded local subprocess helper

`bounded-command.py` writes immutable stdout/stderr files, starts each command in a new POSIX session, and uses one monotonic deadline for launch, wait, and the final process-tree check. On timeout it kills the owned process group and returns 124 while preserving partial output; command exit status is passed through separately. It rejects symlinked output path components before creating either evidence file. Windows is unsupported and fails closed because this helper does not implement Windows Job Object containment. Detached descendants that leave the owned process group are outside its contract. Killing a local process tree cannot undo a remote operation already accepted by a service; a timeout therefore reports that mutation outcome may be uncertain.

### Reproducible offline check harness

`offline-checks.py` has no implicit/default run. `--help` is informational; a check run requires absolute paths for Terraform, Bash, an existing provider-only `TF_DATA_DIR` cache, and an absent workspace outside the checkout. The workspace must have an existing parent; after all preflight checks pass, the harness creates that new directory and preserves it. The cache must be outside the checkout and include the byte-identical reviewed `.terraform.lock.hcl`; do not point it at a user's normal Terraform data directory. It must contain no state or backend metadata. The harness does not run `terraform init`, download providers, contact AWS, discover credentials, invoke a cloud command, or remove any path.

Example (replace all paths with the reviewed local installations/cache and a new workspace name):

```text
python scripts/phase12/offline-checks.py --terraform <absolute-terraform.exe> --bash <absolute-bash.exe> --provider-cache <absolute-existing-provider-cache> --workspace <absolute-new-outside-checkout-directory>
```

It copies top-level Terraform `.tf` files (including the reviewed default AWS region/tag provider configuration), the reviewed lockfile, and Terraform `.tftest.hcl` files into its newly created workspace. Static checks permit exactly that default non-credential AWS provider block in the root; test files must use AWS mocks and `command = plan`, with no real provider blocks. It runs `terraform fmt -check`, `terraform validate`, `bash -n` for Phase 12 shell scripts, Python `unittest` discovery for `tests/phase12/test_*.py` with bytecode disabled, and `terraform test`. Other checks reject backend/provisioner/connection/external data blocks, non-`aws_partition` data sources, unexpected providers and module blocks. Python tests execute against the read-only checkout paths they already reference. Explicit Terraform documentation/environment examples, script dependencies, tests, and the accepted model-binding record are SHA-256 bound before execution and checked again when checks finish; scratch/runtime/cache/store trees are excluded.

Each command has distinct preserved stdout/stderr logs and the workspace receives `receipt.json`, including command arguments, source hashes, and the explicit offline boundary. Failures exit nonzero and leave workspace/logs intact. The harness itself was authored but not run as part of its authoring work; callers must retain and review its receipt. These are local static and mocked checks, never an account plan or evidence of AWS readiness.

`validate-local.sh` requires an explicit existing workspace outside the checkout. The parent harness must provision it without backend configuration, copy the reviewed Terraform `*.tf` files byte-for-byte, and provide the provider schemas and lockfile. It refuses backend metadata and state files; it does not initialize, plan, run tests, download providers, or inspect cloud accounts. It runs Bash syntax checks, `terraform fmt -check`, and `terraform validate` with an empty isolated home/AWS configuration and no inherited credentials or credential-process environment. `terraform validate` checks static configuration/provider schemas; it does not prove production provider behavior or a real account plan.

The workspace layout for the parent harness is intentionally explicit:

```text
<isolated-workspace>/
  *.tf                       # exact reviewed Terraform source copies
  .terraform.lock.hcl        # reviewed lockfile
  .terraform/providers/      # already present, supported provider schemas
```

It must not contain `.terraform/terraform.tfstate`, any `*.tfstate` file, a backend, credentials, or symlinks in copied Terraform source. Parent harness provisioning is a separate operation; this script never performs `init` or cleanup of caller paths.

## Safe information commands

```bash
bash scripts/phase12/plan.sh --help
bash scripts/phase12/deploy.sh --offline-check
bash scripts/phase12/rollback.sh --help
bash scripts/phase12/smoke-test.sh --help
bash scripts/phase12/run-bounded-pipeline.sh --help
bash scripts/phase12/cleanup.sh --list
bash scripts/phase12/validate-local.sh --offline-check
```

These commands are documented only; they were not run in this authoring task. This README does not claim the missing app adapter, production authentication, model/provider readiness, completion evidence, real-account plan, or AWS readiness is solved. Real-account planning and AWS execution/spending remain deferred. Full professor Phase 12 plan signoff and earlier EMR/cloud/model/instructor obligations remain pending. The existing $20 limit is not a guaranteed hard billing cap.

## EMR-only zero-task prerequisite route (candidate)

A saved plan may use `scholarchain.phase12.emr-only-prerequisite-stage.v1` as its deployment descriptor when the intent is to create the bounded Hadoop/Spark producer cluster while all seven ECS services remain at desired count zero. `approval.py` verifies descriptor source/account/region plus exact saved-plan binary and JSON digests before apply authorization; `runtime_activation_gate.py` keeps the normal no-task and positive-activation outcomes unchanged. The `deploy.sh` branch skips only the application image manifest and ECS rollout for this descriptor, projects the actual post-apply state, then uses bounded `DescribeCluster` calls against the projected cluster ID and reports only EMR `WAITING` readiness. It does not claim Phase 6 job or application readiness.

The descriptor has exactly these keys: `schema`, `source_sha`, `account`, `region`, `plan_sha256`, `plan_json_sha256`, `desired_role_counts`, `emr_action_inventory`, `emr_bindings_sha256`, `stop_watchdog_path`, and `stop_watchdog_sha256`. The exact watchdog path is `scripts/phase6/emr/ohio-candidate-20261112/bound_watchdog.py`; its SHA-256 is checked against the exact helper file before route acceptance and remains under the plan source/tree binding. `desired_role_counts` must map all seven service names to integer zero. `emr_action_inventory` is the sorted exact list of all non-no-op address/action pairs in the saved plan and must include creates for the exact EMR cluster and managed-scaling policy. The only permitted shared updates are to `aws_kms_key.data` and `aws_cloudwatch_dashboard.main`; every other action is refused. `emr_bindings_sha256` is the lowercase SHA-256 of canonical compact sorted-key JSON (`json.dumps(..., sort_keys=True, separators=(",", ":"))`) containing the cluster planned-value fields `release_label`, `applications`, `service_role`, `ec2_attributes`, `master_instance_fleet`, `core_instance_fleet`, `security_configuration`, `ebs_root_volume_size`, `bootstrap_action`, `configurations_json`, `log_uri`, plus `security_configuration_json` from the planned `aws_emr_security_configuration.main[0].values.configuration` and `managed_scaling_policy` from the planned `aws_emr_managed_scaling_policy.main[0].values`. The campaign managed-scaling plan must use `InstanceFleetUnits` with minimum capacity one and maximum total, on-demand, and core capacity exactly two units. The primary master fleet is excluded from the managed-scaling ComputeLimits, so this bounds the campaign to one primary plus at most two core/task units; it does not assert a three-node cap. The verifier accepts computed EMR role, security-configuration, instance-profile, and security-group identifiers as unknown at plan time because the exact source configuration already binds their Terraform references and the approved saved plan binds the actions; state projection and exact cluster-ID readiness checks happen after apply. It checks the fixed EMR release, Hadoop/Spark apps, bounded on-demand `m5.xlarge` fleets, gp3 data volumes, bootstrap artifact/config URIs, TLS certificate S3 binding, EBS/TLS encryption flags, termination protection, and all-zero ECS desired counts. It rejects operator resources, secret-version creation, NAT/EIP resources, unrelated mutations, and every destroy/replace action.

The EMR descriptor permits an apply runtime limit of at most 1,800 seconds total. `max_stabilization_seconds` is reserved from that same deadline before Terraform apply, so apply plus the bounded `WAITING` observation cannot exceed the approved total; the bound is not a provisioning-time guarantee. Publication readiness is separate: `emr_publication_readiness.py` accepts only a full-byte publication-verification receipt, derives the five launch-critical URI/VersionId/hash records and exact sealed runtime-artifact closure, then issues fixed current-key `HeadObject` reads only through the existing bounded collection executor. A current-head match is an instantaneous observation of unversioned S3 keys, not runtime readiness or an immutable future fetch; overwrites after the probe remain possible, and this source candidate has no live receipt.

Integration invocation after the source carriers are composed into a clean reviewed checkout and a human approves the exact saved-plan descriptor/approval artifacts:

```bash
AWS_PROFILE=<approved-profile> AWS_REGION=<approved-region> \
PHASE12_TF_DATA_DIR=<approved-preinitialized-tf-data-dir> \
PHASE12_PLAN_FILE=<exact-saved-plan> PHASE12_PLAN_RECEIPT=<plan-receipt> \
PHASE12_DEPLOY_SIGNOFF=<plan-signoff> PHASE12_TFVARS_FILE=<approved-tfvars> \
PHASE12_BACKEND_RECEIPT=<known-state-receipt> \
PHASE12_DEPLOYMENT_MANIFEST=<emr-only-descriptor> \
PHASE12_APPLY_APPROVAL=<human-exact-saved-plan-approval> \
PHASE12_APPLY_APPROVAL_SHA256=<independently-confirmed-approval-sha256> \
PHASE12_PLAN_JSON=<saved-plan-json> PHASE12_PLAN_REVIEW=<reviewed-action-inventory> \
PHASE12_DEPLOY_EVIDENCE_DIR=<new-evidence-directory> \
bash scripts/phase12/deploy.sh
```

The application route is source-only in this candidate; no approval, account call, apply, cluster readiness, or Phase 6 job execution is represented here. EMR bootstrap inputs currently bind object URIs and a runtime manifest digest. The exact request must supply accepted immutable/freeze-verified publication evidence and stop/watchdog ownership before any apply or job submission; this branch does not invent S3 version IDs or execute the later job/stop workflow. The typed EMR stage uses an 1,800-second total apply-and-stabilization deadline; this finite bound does not guarantee AWS startup or completion. If the approved deadline expires, the saved-plan apply is not retried and the result remains uncertain for human reconciliation.


## Post-apply state projection capacity successor

This separate successor carries a finite projector ceiling of 512 managed-resource rows, with an 8 MiB input-file cap and 256 KiB output cap. The current EMR-only exact plan inventory is expected to reach 259 addresses before later operator/runtime additions; 512 accommodates those resources plus bounded headroom for planned additions while retaining the existing row-count hard stop. The larger input/output byte caps are fixed limits sized for this bounded inventory; the projector emits the same allowlisted address/type/identifier metadata and does not add secret values, configuration values, or new identifier types. More than 512 rows remains incomplete/refused before apply; input or output byte overflow remains an incomplete minimal receipt.

`deploy.sh`, `runtime_poststate.py`, and `state-metadata.py` must be composed together at the same 512-row bound. The tests cover 259 and 512 rows, refusal at 513, both byte-cap paths, bounded output, and secret omission. This is a source-only candidate, not a real state read or live plan.

