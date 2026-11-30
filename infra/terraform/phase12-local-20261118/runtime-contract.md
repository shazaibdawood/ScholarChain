# Phase 12 runtime and IAM contract

Status: local Terraform source contract. No provider initialization, AWS operation,
production application readiness, or deployment authorization is established here.

## Runtime boundary and application readiness

Terraform describes seven separately named ECS/Fargate services and their independent
task roles. Every service has desired count zero, private subnets, no public IP, an
immutable full Git-SHA image tag and, when supplied, the same OCI manifest digest
on all seven role task definitions, scan-on-push ECR, 512 CPU units, 1024 MiB, UID
10001, and a read-only root filesystem. An image command is omitted unless an
operator supplies an explicit role command. Container port 8080 and `/healthz` and
`/readyz` are fixture contracts only; no ECS health check asserts that the absent
production readiness endpoint exists. Private Cloud Map names are
`<service>.scholarchain.internal`.

`enable_runtime_services=true` fails an ECS service lifecycle precondition. The
current Docker image has no service entrypoint, and the only service launcher is a
loopback-only local fixture. Production authentication, non-loopback binding,
generation provider, graph/vector composition, durable workflow/idempotency,
evidence and audit adapters are missing. Enabling a variable cannot supply those
interfaces. There is no invented service binary or audit table. Local fixture
authentication and readiness must not be treated as production contracts.

The common task security group permits private peer traffic on 8080. This provides
service discovery connectivity but cannot enforce role-to-role ingress boundaries:
all tasks share that group. Separate task IAM roles preserve AWS authorization
separation; finer network segmentation requires an application/network design
before activation. No public listener or network startup is configured.

## Role and action/resource matrix

| Principal / role | Trust | Allowed scope | Notes |
|---|---|---|---|
| ECS execution | `ecs-tasks.amazonaws.com`, SourceAccount and ECS source ARN constrained to account | ECR authorization token (`Resource: *`, required by ECR); pull actions on the seven repository ARNs; log stream/event actions on the seven log stream ARNs; KMS decrypt on the configured data key; Secrets Manager GetSecretValue only when explicit secret ARNs are provided | Secret values are never Terraform inputs. Secret ARNs are checked for account and region. |
| Query task | ECS tasks, constrained source account/ARN | DynamoDB GetItem/Query on QuerySession and EvidenceBundle; S3 read/version read under semantic-context and reports prefixes; KMS decrypt | No audit persistence permission because no accepted audit adapter/table exists. |
| Graph task | ECS tasks, constrained source account/ARN | Optional `neptune-db:ReadDataViaQuery` on the Neptune **data-plane** cluster resource ID ARN with `/*` | Created only when Neptune is enabled. No writes or Neptune control-plane actions. Query-language condition omitted because its provider/service support was not verified. |
| Vector task | ECS tasks, constrained source account/ARN | S3 Vectors QueryVectors/GetVectors on each of the five exact index ARNs; when `runtime_text_object_arns` is nonempty, GetObjectVersion on those exact reports-bucket text objects and KMS decrypt under the reports-bucket S3 encryption context | Ordinary S3 text readback is required by `S3VectorSemanticRetriever` before text is accepted. The new published-run binding defaults empty. |
| Ranking, synthesis, verification tasks | ECS tasks, constrained source account/ARN | No AWS data actions | No implemented production dependencies were established for these roles. |
| Worker task | ECS tasks, constrained source account/ARN | SQS receive/delete/change-visibility/get-attributes on the jobs queue; DynamoDB GetItem/PutItem/Query on RunLedger, QuerySession, EvidenceBundle and ArtifactRegistry | This models accepted contracts but does not establish a production worker executable or distributed idempotency implementation. |
| Workflow role (existing `task["workflow"]` reference) | Step Functions, constrained account and state-machine ARN | SQS SendMessage on the jobs queue | Separate from the seven ECS task roles. Retained to satisfy the independently owned workflow configuration. |
| Neptune S3 loader role | `rds.amazonaws.com`, SourceAccount constrained | List graph bucket constrained to `graph/neptune-load/` and supplied concrete prefixes; GetObject/GetObjectVersion only on supplied `graph/neptune-load/run_id=<runId>/content=<sha256>/*` CSV objects; KMS decrypt on the configured key | Attached to the Neptune cluster through `iam_roles` in data configuration. Empty approved-prefix input omits object grants. The run manifest is not read by this CSV loader. |
| Neptune loader caller | ECS tasks, constrained source account/ARN | StartLoaderJob/GetLoaderJobStatus/GetLoaderJobsStatus on the data-plane cluster ARN; PassRole only to the exact loader role with `iam:PassedToService=rds.amazonaws.com`; GetBucketPolicy/GetLifecycleConfiguration/GetBucketVersioning on graph bucket; ListBucket and GetObjectVersion for run manifests; GetObject/GetObjectVersion/GetObjectRetention on supplied CSV prefixes; KMS decrypt | The caller pre-verifies the separate `graph/neptune-load-manifests/run_id=<runId>/<hash>.json` manifest and source policy/versioning/lifecycle/retention. It is distinct from the RDS CSV loader. AWS execution and effective permission remain unverified. |
| Vector ingestion writer | ECS tasks, constrained source account/ARN | PutVectors/GetVectors on the five index ARNs; ArtifactRegistry GetItem/PutItem; retained legacy semantic-context/artifact prefix object permissions; when `runtime_text_object_arns` is nonempty, GetObject/GetObjectVersion/PutObject on that same exact reports-bucket object set and conditional KMS decrypt/data-key generation | Separate from the runtime vector reader. No runtime task definition is assigned this role. Future publication requires matching exact textS3Uri, textVersionId, hash and bytes in input/index metadata before upload; this Terraform scope does not establish that binding or authorize historical migration. |
| Optional deployment role | Explicit same-account IAM user/role ARN only; disabled when empty | ECR push on seven repository ARNs; ECS UpdateService/DescribeServices on the seven service ARNs; DescribeTasks on this cluster's task ARN pattern and constrained by `ecs:cluster`; ListTasks on `*` constrained by `ecs:cluster` and requested region; DescribeTaskDefinition on `*` constrained by requested region; RegisterTaskDefinition on `*`; PassRole only on exact execution and seven task-role ARNs with `iam:PassedToService=ecs-tasks.amazonaws.com` | The supplied official ECS authorization reference lists no resource-level support for ListTasks or DescribeTaskDefinition; ListTasks is cluster-conditioned and works for Fargate without a container-instance ARN. DescribeTaskDefinition is region-conditioned. RegisterTaskDefinition likewise requires wildcard resource scope. These are read permissions used for release revision verification. No IAM administration or infrastructure creation. |

The optional deployment policy's `ecs:DescribeTasks` statement uses the task ARN pattern
`arn:<partition>:ecs:<region>:<account>:task/<cluster-name>/*` with an exact
`ecs:cluster` condition for the configured cluster. `ecs:ListTasks` requires
`Resource: *` because the authorization reference provides no task resource type for
that action; the exact cluster condition limits enumeration and `aws:RequestedRegion`
limits the region. `ecs:DescribeTaskDefinition` also requires `Resource: *` and is
region-conditioned. These three reads support release revision verification only.
No live IAM policy or effective permissions were queried.

The Neptune data-plane ARN uses `cluster_resource_id`, not the control-plane cluster
ARN: `arn:<partition>:neptune-db:<region>:<account>:<cluster-resource-id>/*`.
The configured reader action is read-only. Provider schema compilation was not
performed under this work order, so availability of `cluster_resource_id` in the
pinned provider schema remains a validation item. No speculative
SupportedQueryLanguage condition was added.

Resource arrays are separated by AWS resource kind; policies do not mix S3, DynamoDB,
SQS, KMS, or vector ARNs in one statement. Empty secret lists omit the secret policy
statement entirely. ECR authorization and task-definition registration are the two
documented unavoidable `Resource: *` cases here; ECR authorization is a global API,
and task-definition registration does not support resource-level scoping. PassRole is
restricted to explicit roles and target service.

## Deployment inputs and remaining gates

The source revision is `var.git_sha`, validated as a 40-character lowercase
hexadecimal revision by the root input contract. The default-off configuration may
omit `var.runtime_image_digest` and retains the Git-SHA tag reference. When an
exact `sha256:` plus 64 lowercase hexadecimal OCI manifest digest is supplied, all
seven role images use that identical digest reference across their independent
repositories. This binds their task definitions to identical image manifest content
while preserving the Git-SHA tag as source traceability. A digest is required before
requesting runtime services. Terraform validates digest syntax only: it does not
query ECR or prove that each repository contains that manifest. A future release
procedure must verify that the approved candidate digest is present in each role
repository before task registration. No digest is guessed or defaulted. The optional deployment
principal defaults to empty and creates no deployment role. Any configured value
must be a concrete same-account IAM user or role ARN; wildcard principals are
rejected. Deployment scripts must independently bind pushes and task updates to the
same reviewed Git revision and verify the deployed revision before reporting success.

Before any real plan or activation, the owning service/build/storage/RAG roles must
provide and verify a production entrypoint, non-loopback bind and port contract,
authenticated identity/secrets contract, genuine generation provider/readiness,
production graph/vector adapters, distributed workflow/idempotency behavior, and
durable evidence/audit behavior. The storage contract has no audit table; no table
has been invented. Confirm the pinned AWS provider's Neptune cluster resource
attribute and official Neptune loader IAM actions. Then complete the separately
authorized account readiness, state reconciliation, real non-destructive plan,
IAM/cost/stateful-change review, human plan signoff, and deployment authorization.

No AWS account was queried, no provider was initialized, and no plan or runtime task
was executed for this work.
