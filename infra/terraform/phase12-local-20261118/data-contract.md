# Phase 12 data contract

Status: local Terraform source contract only. No provider initialization, account lookup,
plan, AWS operation, or production readiness is asserted by this document.

## Lake zones and accepted publication

The lake has seven separately named buckets: `raw`, `curated`, `graph`,
`semantic-context`, `reports`, `logs`, and `artifacts`. The `lake_prefix_contract`
output maps each zone to its exact bucket and the prefixes in `local.lake_prefixes`.
Accepted source snapshots and manifests remain versioned; lifecycle expiration applies
only to `intermediate/` in non-graph zones. The graph bucket has Object Lock enabled,
versioning, `force_destroy = false`, and Terraform `prevent_destroy`. No default
retention is imposed on all graph objects. The optional source seal denies every
principal `PutObject`, `DeleteObject`, and `DeleteObjectVersion` on each concrete
approved CSV prefix ARN
`<graph-bucket-arn>/graph/neptune-load/run_id=<runId>/content=<sha256>/*`.
Prefixes come from `sealed_graph_source_prefixes`, are constrained to that exact
shape, and must identify already accepted publication content; Terraform does not
discover or invent prefixes. The application manifest is stored separately at
`graph/neptune-load-manifests/run_id=<runId>/<hash>.json`. When sealing is enabled,
both a nonempty prefix list and SHA-256 `accepted_publication_receipt` are required.
The receipt digest is only a gate, not proof of verification or seal application.
The graph bucket has Object Lock enabled and no enabled lifecycle rule. Exact
per-version COMPLIANCE retention and receipt verification remain future publication
prerequisites; Terraform does not mutate retention or perform an AWS operation.

All lake buckets use KMS encryption, versioning, public access blocks, HTTPS-only
bucket policies, and deletion protection. Only intermediate products expire. The
KMS key policy grants account-root administration and CloudWatch Logs use constrained
to this account, region, and the constructed `/scholarchain/<environment>/*` log
group ARN context. Key rotation is enabled and key deletion has a 30-day window;
Terraform prevents routine key destruction.

## Semantic vectors

The five fixed indexes are `researcher-profile-v1`,
`collaboration-community-v1`, `paper-abstract-v1`, `collaboration-path-v1`, and
`topic-institution-summary-v1`. Each is float32, 384 dimensions, cosine distance,
and protected with `prevent_destroy`. The dimension and distance match the accepted
local semantic model receipt. `semantic_model_version` is the receipt-bound SHA-256
`f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712`; the full
identity and settings inputs are retained in Terraform locals and resource tags.
The receipt derives from accepted local artifacts and records that no new inference
or model download occurred. Production embedding-provider wiring remains unavailable.

Only the ten source-reference and provenance fields `textS3Uri`, `textVersionId`,
`textHash`, `textBytes`, `sourceSnapshot`, `policyVersion`,
`identityResolutionHash`, `sourceHash`, `policyHash`, and `codeHash` are
non-filterable. Application filter fields (researcher, window, source, topic,
institution, community, and document type) remain filterable; additional metadata
remains filterable by default. Text itself lives in versioned ordinary S3 and is
referenced by URI, version, hash, and byte count. Index ARNs are exposed by
`vector_index_arns`.

## DynamoDB

Exactly five required tables are defined, on-demand, KMS-encrypted, and PITR-enabled:

| Logical table | Partition key | Sort key | TTL |
| --- | --- | --- | --- |
| RunLedger | `run_id` | `record_type#record_id` | none |
| EntityLinkCache | `source_id` | `policy_version#target_id` | none |
| QuerySession | `session_id` | `event_time#event_id` | `expires_at` only |
| EvidenceBundle | `bundle_id` | `version#evidence_id` | none |
| ArtifactRegistry | `artifact_id` | `version#run_id` | none |

No optional metric cache, audit table, or invented index is created. Both
`logical_table_names` and `logical_table_arns` map logical names to environment-
prefixed resources. TTL is configured only on disposable QuerySession records.
Deletion protection is required by precondition for every environment, and
`prevent_destroy` blocks Terraform replacement/deletion through this configuration.

## Neptune

Neptune is disabled by default. When enabled, it uses the private data subnets,
private endpoint setting, encrypted storage, IAM database authentication, seven-day
backups, a cluster parameter group on the `neptune1.4` family, and an instance
parameter group on that family. Instance class is an explicit bounded operator
choice; cluster version is pinned in source. The loader role is attached through
`aws_iam_role.neptune_s3_loader`. Its CSV reads are limited to concrete accepted
prefixes; an empty list omits object-read grants. The caller separately reads the
run-scoped application manifest, checks bucket policy, lifecycle and versioning,
and verifies CSV object retention before submitting a load. Persistent environments require deletion protection and
the cluster has `prevent_destroy`. Final snapshots use the Git revision in their
identifier. No public database endpoint is configured.

Neptune engine availability, instance-class availability, account permissions,
existing-resource reconciliation, and provider/API compatibility require a separately
authorized real readiness and plan gate. No account state is inferred here. Existing
KMS/SCP restrictions remain unverified and must not be bypassed.

## Stateful changes and cleanup

Bucket, key, vector bucket/index, DynamoDB table, and Neptune cluster resources have
Terraform `prevent_destroy`; durable database resources also have service-side
deletion protection. S3 versioning and graph Object Lock retain historical data.
Terraform state must be backed up and reviewed before any future migration. Resource
renames, imports, replacement, retention changes, and destruction require a separate
human-reviewed reconciliation plan. Course cleanup must enumerate ephemeral compute
and queues separately from retained source, graph, semantic, report, and state data;
it must not disable these guards or imply that deleting a stack is safe.

The required nonsecret project account context and Ohio region are inputs only. This
contract does not establish current account identity, resource existence, KMS/SCP
permissions, prices, budget enforcement, or coverage by credits.
