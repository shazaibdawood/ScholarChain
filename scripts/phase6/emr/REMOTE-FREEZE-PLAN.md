# Phase 6 remote publication freeze plan

Status: planning-only. This document defines the future cloud control; it does
not install a bucket policy, change IAM, upload objects, or prove an AWS freeze.
The current default-off Terraform module and local publication gate remain
unchanged.

## AWS contract references

- [Enforce conditional writes in Amazon S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html)
- [PutBucketPolicy API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketPolicy.html)
- [Amazon S3 bucket policy examples](https://docs.aws.amazon.com/AmazonS3/latest/userguide/example-bucket-policies.html)

## Concrete bindings required before execution

These values are intentionally placeholders until the foundation and Source25
publication are approved:

```text
AWS_ACCOUNT_ID=<12-digit approved account id>
AWS_REGION=us-east-1
AWS_PROFILE=<approved profile name>
RUN_BUCKET=<Terraform-generated run bucket>
RUN_ID=<approved run id>
RUNTIME_PREFIX=runs/<RUN_ID>/runtime/
INPUT_PREFIX=runs/<RUN_ID>/input/
BOOTSTRAP_KEY=<RUNTIME_PREFIX>bootstrap.sh
SEALED_MANIFEST_KEY=<RUNTIME_PREFIX>sealed-deployment-manifest.json
FREEZE_POLICY_HASH=<SHA-256 of exact installed policy JSON>
PUBLICATION_WRITER_PRINCIPAL_ARN=<approved short-lived writer role ARN>
FREEZE_OPERATOR_PRINCIPAL_ARN=<approved freeze operator role ARN>
EMR_RUNTIME_PRINCIPAL_ARN=<approved EMR EC2 instance-role ARN>
EXECUTION_PRINCIPAL_ARN=<approved Terraform/deployment execution role ARN>
```

The account ID, bucket, and every principal ARN must be concrete before the
freeze is authorized. No name-based or wildcard principal is acceptable.

## Required ordering

The sequence is chronological; local resealing does not require a gratuitous
additional approval, and cleanup requires no extra approval when already inside
the exact approved execution scope.

1. Foundation-only Terraform uses `enable_cluster = false`. It creates the
   bucket, network, IAM roles/profile, and security groups but no EMR cluster.
2. After the generated bucket is known, locally reseal the Source25 runtime,
   selected input closure, bootstrap, config, code/build/source/resolver/policy
   manifests, and exact publication JSON. Record local path, URI, SHA-256, and
   byte count for every object.
3. Enable S3 versioning before immutable publication. Record the exact
   versioning response and reject `Suspended` or `Disabled` state.
4. The approved publication writer uploads each object with an argument-array
   `aws s3api put-object` call using `--if-none-match '*'` and
   `--checksum-algorithm SHA256`. The writer has no delete, overwrite, bucket
   policy, bucket versioning, IAM, or KMS-policy authority.
5. Read back every object as complete raw bytes and verify the declared SHA-256
   and size. Record the returned S3 `VersionId` for each object. A missing,
   null, or unexpected version ID for that exact bucket/key fails closed;
   VersionId values are not required to be globally unique across different
   keys.
6. Install the exact freeze policy using the separately approved freeze
   operator. The policy document is hashed before installation and read back
   after installation; the readback hash must equal `FREEZE_POLICY_HASH`.
7. Read the existing lifecycle configuration and fail closed unless it is
   proven unable to expire, delete, transition, or otherwise remove any frozen
   runtime, input, bootstrap, code, or config object/version. An explicit
   object-delete deny does not stop S3 Lifecycle from expiring a frozen prefix.
8. Verify effective bucket versioning, policy statements, principal bindings,
   object versions, complete-byte hashes, lifecycle behavior, and exact
   runtime/input prefix coverage. Only then may the cluster plan and execution
   gate be authorized.
9. The existing local Terraform publication gate still runs immediately before
   `aws_emr_cluster`; the future version-aware verifier/bootstrap changes are
   prerequisites before treating version IDs as execution evidence.
10. After terminal-state evidence closure, cleanup may delete only the exact
   approved run prefix when cleanup was included in the approved execution
   scope. The freeze policy must be explicitly handled by that approved
   cleanup procedure; no unscoped thaw or broad bucket deletion is permitted.

## Freeze policy scope

The future bucket policy must deny ordinary mutation of all immutable prefixes
and their versions:

- `RUNTIME_PREFIX*`
- `INPUT_PREFIX*`
- the bootstrap object and sealed deployment manifest
- runtime bundle, config, resolver, policy, source, build, code-manifest, and
  code-file objects selected by the sealed publication

The deny statements must cover, at minimum:

```text
s3:PutObject
s3:DeleteObject
s3:DeleteObjectVersion
s3:AbortMultipartUpload
s3:PutObjectAcl
s3:PutObjectTagging
s3:DeleteBucketPolicy
s3:PutBucketPolicy
s3:PutBucketVersioning
s3:PutLifecycleConfiguration
```

The object mutation actions are denied on the immutable object ARNs and
versioned objects with `Principal: "*"`, so the deny covers every principal.
There is no wildcard `Allow` for object access or mutation. Bucket-policy,
bucket-versioning, lifecycle, and bucket-policy-deletion changes are denied to
the execution, writer, and EMR principals. The freeze operator may install the
policy but must not receive an exception that allows ordinary object mutation
after installation. Output and log prefixes remain separately scoped for the
running EMR role and are not treated as immutable publication inputs.

Any policy-administration exception must use an explicit approved ARN
condition for the freeze operator (or another separately approved
policy-administration ARN), and must be limited to policy administration. It
must not create an object-write, object-delete, version-delete, or lifecycle
exception. The policy must contain no wildcard `Allow`.

The baseline selected by this plan is prefix freeze: all ordinary principals
are denied object mutation on the frozen prefixes, and the effective bucket
policy, versioning state, and lifecycle configuration are read back and
checked. A stronger version-pinned read mode is optional; it is not an
additional architecture gate for this baseline.

The final policy must contain explicit principal conditions for the approved
writer, freeze operator, EMR runtime role, and execution role. It must not use
`Principal = "*"` as an allow, wildcard account IDs, or an unbounded exception
for the execution principal.

## Effective-policy checks

The future freeze checker must perform all of these checks before cluster
authorization, using argument arrays and bounded subprocess timeouts:

1. `get-bucket-versioning` reports enabled versioning for `RUN_BUCKET`.
2. `get-bucket-policy` parses valid JSON and its exact SHA-256 equals the
   approved freeze-policy hash.
3. The policy has `Principal: "*"` explicit denies for every listed object
   mutation action and every immutable prefix, with no execution/writer/EMR
   exception and no wildcard `Allow`.
4. The policy denies execution-principal changes to bucket policy, versioning,
   lifecycle configuration, and bucket-policy deletion.
5. The publication manifest contains every required object exactly once,
   including its version ID, URI, SHA-256, size, role, and local path.
6. `get-object` readback of every recorded object returns the complete declared
   bytes and hash. In the optional version-pinned mode, use
   `aws s3api get-object --bucket BUCKET --key KEY --version-id ID`; there is
   no AWS CLI `s3api get-object-version` command. ETags and metadata are not
   evidence.
7. VersionId values are opaque identifiers bound to one object. They need not
   be globally unique across different keys. Require the exact
   `(bucket, key, VersionId)` binding from the manifest and reject missing,
   swapped, wrong-bucket, or wrong-key bindings; never invent or enforce
   global uniqueness of the raw VersionId.
8. `get-bucket-lifecycle-configuration` is read back and proves that no active
   expiration, noncurrent-version expiration, transition, or abort rule can
   remove or expire any frozen runtime, input, bootstrap, code, or config
   object/version. Unknown or insufficiently scoped lifecycle behavior fails
   closed.
9. The account ID equals the expected bucket owner and every returned object
   belongs to the expected bucket/key.
10. A mock-only test injects fake versioning, policy, lifecycle, and object
   readers and
   rejects missing version IDs, wrong policy hashes, missing deny actions,
   wrong principals, incomplete prefixes, wrong bytes, and policy exceptions.

No real AWS call is part of this repository preparation. These checks remain a
future implementation and deployment-owner execution prerequisite.

## Future code prerequisites

The current `verify_publication.py`, `bootstrap.sh`, and EMR bootstrap action
use unversioned S3 URIs/commands. They do not yet prove version-pinned reads.
These are future implementation prerequisites only if the optional stronger
version-pinned read mode is selected; they are not an additional architecture
gate for the baseline prefix-freeze mode. Before using version IDs as a cluster
control, a future approved code change must:

- extend the publication schema with exact per-object `versionId` values;
- make the verifier request each recorded version and verify the returned
  version identity as well as complete bytes;
- change bootstrap readback to an explicit bucket/key/version-id argument
  array, subject to the verified AWS CLI contract;
- preserve the existing hash/size/closure checks and add tests for stale,
  missing, swapped, and deleted versions;
- add mock-only policy/versioning/readback tests without AWS credentials.

Do not assume that an `s3://` URI query parameter is accepted by EMR bootstrap
actions. The future implementation must use the documented AWS CLI/API
version-id argument contract (`get-object --version-id ID`) and record the
exact argv. The baseline freeze still requires exact prefix scope,
all-principal ordinary mutation denies, policy/versioning readback, and the
lifecycle check above.

## Privileged bypass limitation

This freeze reduces ordinary overwrite, delete, and policy-mutation paths. It
cannot defeat an account root user, an administrator able to alter IAM or the
bucket policy, a compromised freeze operator, or other arbitrarily privileged
AWS actor. The execution record must state that limitation and must not claim
cryptographic or administrative immutability beyond the verified policy,
version, principal, and readback evidence.
