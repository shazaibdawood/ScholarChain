# Local integration refinement contract

This addendum records source-level bounds added during the November 21 local
integration repair. It is not a Terraform evaluation, AWS authorization result,
or activation approval.

## ECS shutdown grace

The container definition uses a 30-second stop grace, matching the Fargate
default. The production HTTP server currently defaults to a 5-second drain
(`ProductionRoleHttpServer`); the remaining grace must cover dependency and
worker closure and process overhead. The application drain is not exposed as a
Terraform production setting today, so Terraform cannot validate a future
override. If that budget becomes configurable, activation must reject values
whose drain plus bounded closure cannot fit the 30-second grace. The separate
custom 120-second test drain is not evidence that it fits this production
grace. Closure duration and graceful completion remain runtime qualification
items.

## Published S3 object reads and KMS

Nonempty `published_object_arns_by_role` entries retain exact object-scoped
`s3:GetObjectVersion` grants. Their paired `kms:Decrypt` grant names only the
Terraform data key and is constrained by `kms:ViaService` to regional S3,
`kms:CallerAccount` to the configured account, and the S3 encryption context to
the reports bucket ARN. The reports-bucket context is required by the authored
S3 Bucket Key setting. Empty role lists preserve the explicit S3 deny and do
not add a decrypt grant. Configuration bucket names and object ARNs must bind
to the actual reports bucket and its configured immutable prefixes.

Positive source shape: an exact reports bucket object ARN below a role's
configured published/evidence prefix, with the reports bucket ARN as encryption
context and the exact data-key ARN. Negative source shapes: another bucket,
another key, wildcard object ARN, unconfigured prefix, different KMS context,
or `kms:Decrypt` without the regional S3/account conditions. No old-object key
identity is inferred. Historical objects encrypted under another key remain
unreadable by this proposed grant until their exact key contract is established.
The policy does not add `kms:GenerateDataKey`, broaden the key policy, or grant a
DynamoDB KMS action. Whether the SCP permits key creation and whether the
existing EMR path is permitted remain human/account questions.

## Model and workflow bindings

When runtime activation is requested, configured planner, synthesis, and
allowed model IDs must each map to an exact ARN in the existing regional
foundation-model approval set. Defaults remain empty and inactive; no model ID
is selected here. The mapping assumes the application config's model IDs name
foundation models directly. Inference profile or other model resource forms
remain unsupported unless their exact ARN contract is separately supplied.

Worker execution permissions use the `job-*` execution namespace. A configured
workflow ARN requires the matching `job-` prefix input; an empty ARN requires
an empty prefix. The Terraform-managed state-machine equality check remains in
force.

## Future published vector text binding

`runtime_text_object_arns` defaults to an empty list. A nonempty list accepts
only unique exact S3 object ARNs whose keys match
`semantic-context/text/run_id=<id>/content=<64 lowercase hex>/chunk=<id>[.<ext>]`;
wildcards, traversal, prefix ARNs and other key shapes fail variable validation.
The vector runtime receives `s3:GetObjectVersion` on that exact list. The
separate ingestion writer receives `s3:GetObject`, `s3:GetObjectVersion` and
`s3:PutObject` on the same objects. Both conditional S3 KMS grants use only the
configured data key and require regional S3, the configured caller account and
the reports bucket encryption context. The writer's precondition also binds
the vector production config's `publishedRun.bucket` to the reports bucket.

The publication choice follows the existing source contract:
`PublishedProductionStorageFactory` requires `config.evidenceBucket` to equal
`publishedRun.bucket` and creates `VersionedAuthoritativeTextStore` with that
bucket. Therefore a future campaign's published run, evidence and authoritative
text objects share the reports bucket; text keys remain under
`semantic-context/text/`. The existing ingestion source factory can receive an
arbitrary bucket. Before upload, the future input/index metadata must bind
`textS3Uri`, `textVersionId`, content hash and byte count to each exact reports
bucket object and the reviewed run/source. The supplied Terraform interface
does not encode an undocumented run/source schema, so a nonempty ARN map is
eligible only after the orchestrator reviews that matching metadata. It does
not grant broad `reports/*` access, rewrite historical data, alter the vector
model, or migrate the separate legacy semantic-context bucket.

The old writer grants to the legacy semantic-context and artifact prefixes and
its existing KMS statement remain unchanged. Those permissions are preserved
legacy scope and do not establish the future reports-bucket publication
binding. The new exact reports-bucket object permissions and constrained KMS
statement are omitted while the list is empty. Runtime activation remains
unconditionally blocked and desired service count remains zero.

Static contract examples (not Terraform evaluation):

| Input / condition | Expected source contract |
|---|---|
| Empty `runtime_text_object_arns` | No new reports-bucket object or conditional KMS statements |
| Exact unique reports bucket key with `run_id`, 64-hex content and chunk path; vector config bucket equals reports | Eligible for exact writer Get/GetVersion/Put and runtime GetVersion; matching run/source metadata still requires review |
| Wildcard, prefix-only ARN, `..`, wrong bucket or other key layout | Fails input shape or reports-bucket policy precondition |
| Exact list but vector publishedRun bucket differs | Fails closed |
| Unknown/historical object key identity or encryption key | No inference, read grant or migration is authorized |

SCP permission to use the key, effective IAM/key policy, and actual published
object/version metadata remain unresolved human/account gates. No cloud or
Terraform provider operation was performed.

## Static examples (not Terraform evaluation)

| Case | Expected source contract |
|---|---|
| Empty model approvals and empty production configs | Valid inactive defaults; no runtime activation |
| Runtime activation with empty model allowlist | Fails closed |
| Configured model ID without its exact regional foundation-model ARN | Fails closed |
| Exact configured model ID and corresponding approved ARN | Passes this binding only; does not prove model availability or invocation |
| Published object ARN in the actual reports bucket and configured prefix | Eligible for object-version read plus constrained data-key decrypt |
| Published object ARN in a different bucket, with wildcard, or outside prefixes | Fails closed |
| Worker state machine configured with empty or non-`job-` namespace | Fails closed |
| Default production HTTP drain of 5 seconds | Leaves at most 25 seconds for closure and overhead; successful fit is unproven |
| Separate test drain of 120 seconds | Does not fit the 30-second ECS stop grace |
