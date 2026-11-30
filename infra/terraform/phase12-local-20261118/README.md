# Phase 12 Ohio infrastructure candidate

This is a local Terraform source candidate for `us-east-2` (Ohio). It requires
Terraform `1.17.0` and pins `hashicorp/aws` `6.73.0`; `.terraform.lock.hcl`
records the provider registry package checksums. It has no backend block. The
provider is not configured with credentials, and no identity lookup is part of
this source review. Public support references and provenance are collected in
[`../../../docs/agent-runs/phase-12/local-20261118/support-references.json`](../../../docs/agent-runs/phase-12/local-20261118/support-references.json)
and `additional-support-references.json`.

## State and account boundary

Future remote state is a design only: a dedicated private S3 bucket, versioning,
server-side encryption, public access blocks, separate environment/account
prefixes, and native S3 locking with Terraform 1.17 `use_lockfile = true`.
The state principal needs narrowly scoped `GetObject`/`PutObject` on its state
key and `GetObject`/`PutObject`/`DeleteObject` on that key's `.tflock` object;
bucket listing and bootstrap administration are separate scopes. New designs do
not use the deprecated DynamoDB lock table. Bucket bootstrap, administrative
permissions, backups, migration, retained-resource reconciliation, exact state
addresses, and human review are separate future gates. No backend configuration,
remote initialization, state migration, billing resource, or account operation
is included here. Historical resources and state must not be imported, replaced,
renamed, or destroyed by assumption.

The example variable files are nonsecret illustrations, not deployment
authorization or a deploy recipe. They use synthetic account `123456789012`;
the selected Git SHA is the Phase 11 baseline and must be replaced by a future
accepted source revision. All optional infrastructure and runtime services are
off, desired task count is zero, deletion protection is on, and `secret_arns`
contains no values. Bootstrap and certificate ARNs/URIs are empty. Real-account
planning, authentication, backend use, spending, deployment, and cloud execution
remain deferred. The existing $20 limit and controls are not guaranteed hard
billing caps; see the dated [cost estimate](../../../docs/agent-runs/phase-12/local-20261118/cost-estimate.md).

## Implemented source configuration

The VPC spans two Ohio AZs with public egress subnets and private app/data
subnets; every subnet explicitly disables automatic public IP assignment.
Optional per-AZ NAT and interface endpoints default off. S3 and DynamoDB gateway
endpoints are present. Security groups use role references and narrowly selected
ports; there is no public database endpoint or general public ingress. Data
buckets, tables, graph/vector data, encryption key, and Neptune resources have
deletion safeguards. Seven versioned KMS-encrypted private S3 buckets represent
raw, curated, graph, semantic context, reports, logs, and artifacts. Lifecycle
expiration is limited to disposable intermediate objects; accepted source and
provenance retention remains governed by the publication contract.

The five DynamoDB tables and composite key schemas are documented in
[`data-contract.md`](data-contract.md). TTL applies only to disposable
`QuerySession` rows. All tables use on-demand billing, PITR, KMS encryption,
service deletion protection, and Terraform `prevent_destroy`.

The encrypted S3 Vectors bucket defines exactly five indexes:
`researcher-profile-v1`, `collaboration-community-v1`, `paper-abstract-v1`,
`collaboration-path-v1`, and `topic-institution-summary-v1`. Each is float32,
384 dimensional, and cosine distance. The accepted model identity and version
hash are bound in `main.tf` and resource tags; the ten source/provenance metadata
fields are non-filterable. No model download or inference was performed for
this configuration. The source-level contract is not proof of live provider,
regional, or account support.

EMR is optional and defaults off. Its bounded source configuration uses a
fixed fleet of one on-demand `m5.xlarge` primary and one on-demand `m5.xlarge`
core; there is no managed scaling or Spot capacity. Enabling EMR requires
private interface endpoints, including regional STS PrivateLink for the
retained bootstrap's `GetCallerIdentity` check. Its endpoint policy filters
that role to `sts:GetCallerIdentity` only. This removes the cluster's dependency
on public STS access and the prior managed-scaling metrics path. With interface
endpoints alone the source creates six endpoints; with EMR enabled it creates
seven, including STS. The contract and official support snapshot are in
[`network-contract.md`](network-contract.md). The cluster uses
encrypted EBS, TLS, and explicit bootstrap/runtime inputs. Official EMR support
documentation lists
`m5.xlarge` for EMR 7.0.0 and later; actual Ohio availability is unverified and
no account query or cluster run occurred. The Phase 6 Ohio price assumption
records a $0.048/hour EMR surcharge before EC2, EBS, and other costs. Historical
bootstrap account guards and encryption/cleanup lessons remain applicable; see
[`platform-contract.md`](platform-contract.md) and the linked Phase 6 source
records. This configuration does not establish artifact publication or IAM
authorization.

Neptune is optional and defaults off. When selected it is private, encrypted,
IAM-authenticated, backed up, and protected at both cluster and instance level;
persistent environments require deletion protection. Runtime desired count is
zero and enabled ECS services fail closed while no production executable and
cloud adapter exist. The source defines ECR, Fargate task/service shapes,
separate task roles, private discovery, secret ARN references, workflow and
queue resources, and bounded observability. These Terraform definitions do not
make the deployed application production-ready.

With runtime disabled, `runtime_image_digest` may be omitted and task definitions
retain the immutable Git-SHA tag. When an OCI `sha256:` digest is supplied, all
seven task definitions pin the same digest across their independent role
repositories; a digest is required before requesting runtime services. The Git-SHA
tag remains source traceability and does not establish artifact equality across
repositories. Terraform validates digest syntax only. A future release procedure
must verify the approved manifest digest exists in every role repository before
registering task definitions; this local configuration performs no registry lookup.

Neptune's accepted load manifest binds exactly `vertices.csv` and `edges.csv`
under `graph/neptune-load/run_id=<runId>/content=<sha256>/`; the application
manifest is separate under `graph/neptune-load-manifests/run_id=<runId>/`.
`sealed_graph_source_prefixes` must be supplied as the concrete accepted source
prefixes, for example `graph/neptune-load/run_id=<runId>/content=<sha256>/` for
the `vertices.csv` and `edges.csv` object set, before enabling
`seal_graph_source_prefix`; it defaults to an empty list and Terraform does
not derive or approve publication inputs. The unconditional bucket-policy deny
contains each exact prefix resource. The caller role can pre-read the separate
manifest and verify bucket policy/versioning/lifecycle and per-version retention;
the RDS loader reads only the approved CSV prefix objects. Exact COMPLIANCE
retention and receipt validation remain publication gates. The vector task also
needs read-only S3 access to `semantic-context/text/*`, because the accepted
retriever reads ordinary immutable S3 text after vector search.

## Application compatibility and readiness

The accepted service currently supports only `LocalServiceMain --mode
local-fixture`, loopback binding, and local links. The Docker image has no
production service entrypoint. No accepted production graph/vector cloud
adapter, authenticated ingress, generation provider, worker/idempotency
adapter, or durable audit interface is available. Consequently, seven runtime
roles and task definitions in Terraform are not evidence of seven runnable
services; ECS desired count remains zero and its activation guard remains in
place. Do not invent an entrypoint or claim that the fixture is a cloud adapter.
The detailed current compatibility findings are in
[`runtime-contract.md`](runtime-contract.md) and
[`newworkflow-contract.md`](newworkflow-contract.md).

Optional OpenSearch is omitted because no implemented, evaluated hot or hybrid
search tier justifies it. CloudWatch configuration provides bounded retained
logs, selected AWS service alarms, and a dashboard. API, LLM, vector-client,
and application error metrics require instrumentation and are not represented
as emitted metrics. IAM policy source can be inspected locally, but effective
account IAM simulation and authorization remain unverified.

## Safe local handling and future gates

Operational command mappings live in [`scripts/phase12/README.md`](../../../../scripts/phase12/README.md).
Those scripts are guarded for this local-only work order. The parent harness
reproduction and exact offline checks are recorded in the Phase 12 run handoff;
this README does not claim that formatting, validation, mocked scenarios, or
security scans passed. Provider-mocked/synthetic plan counts, if reported by
that harness, are not actual account changes or a real plan.

Before any real-account plan, separately authorize readiness checks and review
the exact account, retained-resource mapping, state bootstrap/migration,
IAM/resource effects, provider support, network egress, cost envelope, and
stateful changes. Expensive or continuing resources include Neptune, EMR,
NAT, interface endpoints, retained S3/vector/database data, KMS, logs, and
backups. The public usage estimates in the linked cost report omit or qualify
several of these costs and do not imply credit coverage or a spending cap.
Course cleanup must first quiesce producers and reconcile uncertain workflow
outcomes, then list exact ephemeral resources; it must retain approved data,
state, snapshots, artifacts, and keys. No cleanup command overrides Terraform
or service deletion safeguards.
