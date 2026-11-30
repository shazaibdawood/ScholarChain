# Ohio Phase 6 operations proposal

Status: local, non-executed preparation. Every cloud command below is a future
command template. No publication, policy change, Terraform plan/apply, EMR job,
or cleanup was run in this preparation.

## Fixed bindings and approval envelope

- Account `001531385091`; region `us-east-2`; AZ `us-east-2a`.
- Bucket `scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001`.
- Run `p6s25-ohio-1112`.
- Prefixes: `runs/p6s25-ohio-1112/runtime/`, `input/`, `output/`, and `logs/`.
- EMR service role `arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-service`.
- EC2 role `arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2`.
- The approved profile identity from prior readiness evidence is the shared administrator role `arn:aws:iam::001531385091:role/managed/AccountFullAccessRole`. The foundation creates no separate publication or freeze role. The proposal therefore binds writer, freeze-policy operator, and Terraform execution to this same exact role and discloses the administrator bypass. It does not claim least privilege for that human credential.
- The EC2 role's existing scoped policy grants runtime/input object reads, output/log writes, scoped listing, and `s3:GetBucketVersioning`. No further project IAM policy addition is proposed by this package.
- One potential account-shared IAM side effect remains: readiness evidence found no `AWSServiceRoleForEMRCleanup`; EMR may create the AWS-managed service-linked role `arn:aws:iam::001531385091:role/aws-service-role/elasticmapreduce.amazonaws.com/AWSServiceRoleForEMRCleanup` on first cluster creation. Do not treat it as a foundation resource or delete it during run cleanup. Record its actual presence/absence after the attempt and retain it if created.
- Current dated cost evidence remains the November 12 estimate of about $1.27 for the modeled attempt/retention/transfer quantities; the separately proposed $5 envelope is not an enforced billing cap. The human-reported $20 monthly limit and three early controls remain untouched. No credit is deducted.

## Local inputs and the exact object allowlist

The current build provenance is
`C:/Users/shaza/AppData/Local/Temp/s6-next-proposal-20261112/build/build-provenance.json`.
It verifies these five material artifact bytes against the local checkout:

| Local path | Role | Bytes | SHA-256 |
|---|---|---:|---|
| `docs/agent-runs/phase-06/source25-20261021/bundle/source25-bundle.jar` | `application-bundle` | 9,938,589 | `05f683b7c60abb1d4a65355b659afd3a9a763186b53eb871fd7b7ba354562595` |
| `target/phase6-source25-build/source-hash-inventory-after.json` | `build-manifest` | 27,003 | `04109bdec5e5f50452a5771bc56458c83a89e0c3df45b163765d557ca7b03602` |
| `target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz` | `runtime-artifact` | 216,881,427 | `825b578c63e7feb57a31f78232d9e23a7663e4d2fd31de60b6fd6bc3cc5c728b` |
| `target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip` | `runtime-artifact` | 231,989,229 | `42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27` |
| `target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz` | `runtime-artifact` | 193,252,603 | `3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e` |

The dataset owner supplied `C:/Users/shaza/AppData/Local/Temp/s6-next-proposal-20261112/dataset/input-bindings.json`: it binds 23 existing acquired graph objects totaling 34,976 bytes and 257 rows, plus a 289,563-byte source-resolution decisions file and a 384-byte entity-resolution policy. This is the exact local input selection; no source data were regenerated. The experiment proposal at `experiments/phase6/ohio-candidate-20261112/eleven-job-run-proposal.json` defines eleven job contracts and the pinned acquired config basis, but is a proposal only and does not provide a final cloud-bound config/sealed runtime manifest.

The clean-source candidate remains uncommitted: the build report binds a tested
115-file snapshot plus two post-normal test-only checker postimages into a
152-entry accepted closure. The exact experiment config, current input
selection, source/resolution/policy/code manifests, local paths and hashes must
come from the experiment owner before the final allowlist is assembled. Do not
use historical Virginia URIs or historical config hashes as Ohio bindings.

`publication_controls.py` requires each wave manifest to list each exact
repository-relative local path, key, role, SHA-256, and byte count, plus concrete
account/region/bucket/run/profile and principal ARNs. It rejects duplicate
keys/paths, keys outside the two immutable prefixes, hash/size drift, paths
outside the repository, wrong account/region/bucket/profile, and objects over
512 MiB or a total over 2 GiB. Final closure must include every role enforced
by `verify_publication.py`; the final verifier also checks exact input/code
closure and sealed-manifest/runtime-closure correspondence.

## Ordered future execution scopes

The stages are dependent. One exact publication scope can cover the approved
object allowlist, all create-only/readback waves, final reseal, and effective
freeze without asking for a new gate solely when returned VersionIds become
available. One bounded run scope can cover the signed cluster plan, one run,
evidence export, watchdog termination, and exact versioned prefix cleanup when
those details are all specified in that approval. The exact cluster plan and
later exact destroy plan still require their own review/signature. This
document grants none of these scopes.

1. **Clean source and local reseal.** Preserve the current checkout/index and
   uncommitted work. Satisfy the build provenance requirements and obtain the
   accepted experiment-owned config/input manifest. Record the future source
   commit before generating the cluster plan. Rebind Ohio bucket/run URIs,
   manifests, and runtime operational package locally. No builds or application
   source edits are part of this infra proposal.
2. **Preliminary immutable objects.** Build a wave manifest with the exact
   approved material object list, save it outside source control, and inspect
   its offline plan:

   ```powershell
   python scripts/phase6/emr/ohio-candidate-20261112/publication_controls.py `
     --manifest <wave-1-allowlist.json> --root <ScholarChain-root> `
     --policy-output <freeze-policy.json>
   ```

   After the complete object allowlist, policy, principal bindings, duration,
   and cost envelope are reviewed together, the future upload entry point is:

   ```powershell
   $env:SCHOLARCHAIN_HUMAN_APPROVED = 'YES'
   python scripts/phase6/emr/ohio-candidate-20261112/publication_controls.py `
     --manifest <wave-1-allowlist.json> --root <ScholarChain-root> `
     --receipt <external-evidence>/wave-1-readback.json --publish `
     --execute --human-approved
   ```

   It uses `s3api put-object --if-none-match '*' --checksum-algorithm SHA256`
   with expected owner, captures each returned `VersionId`, then gets that
   exact version as complete bytes and compares SHA-256 and size before
   recording the receipt. It does not overwrite, delete, or use ETags as byte
   evidence. Receipts are incremental. A failed object stops the wave.
3. **Version-bound staging and final seal.** Combine actual wave receipts into
   the publication JSON inputs; verify local/readback hashes. Build the
   version-bound HDFS stage manifest using
   `build_hdfs_stage_manifest.py` with the accepted Ohio input selection,
   runtime manifest, prior publication receipt, code root, `s3://<actual
   bucket>/runs/p6s25-ohio-1112/input`, account `001531385091`, region
   `us-east-2`, and run ID `p6s25-ohio-1112`. Publish/read back the stage
   manifest and four operational objects in the next create-only wave. Rebind
   `phase6OperationalPackage` in the final deployment manifest to the exact
   stage-manifest/tool/exporter/wrapper URI, VersionId, and SHA-256. Publish
   and read back the final sealed manifest, then assemble the complete final
   publication manifest and its exact file SHA-256. This ordering avoids
   inventing VersionIds or circular self-hashes.
4. **Full publication closure and freeze.** Verify every final publication
   byte/version and the full manifest closure with:

   ```powershell
   $env:SCHOLARCHAIN_HUMAN_APPROVED = 'YES'
   python scripts/phase6/emr/ohio-candidate-20261112/publication_controls.py `
     --manifest <final-publication.json> --root <ScholarChain-root> `
   --verify-publication --approved-publication-sha256 <exact-sha256> `
     --receipt <complete-readback-receipt.json> --receipt-sha256 <approved-receipt-sha256> `
     --execute --human-approved
   ```

   The same helper generates a deny-only policy for every principal over
   runtime/input `PutObject`, object/version deletion, multipart abort, ACL,
   tagging, and bucket deletion/mutation. Its only bucket-policy/versioning/
   lifecycle/policy-delete exception is the exact shared administrator role,
   required to install and later replace the policy; it has no object-mutation
   exception and no wildcard Allow. This exception permits privileged policy
   replacement and is not cryptographic immutability. Install only the exact
   generated policy when covered by the publication authorization, then run
   `--verify-freeze --approved-policy-sha256 <hash> --receipt
   <complete-readback-receipt.json> --receipt-sha256 <approved-receipt-sha256>
   --execute --human-approved`. Effective readback checks enabled versioning, exact
   canonical policy bytes/hash, exact policy statements, and lifecycle rules
   that could affect either frozen prefix. Unknown lifecycle behavior fails
   closed. The exact later thaw/restore policy may be part of the run/export/
   cleanup authorization only when its hashes and purpose are explicitly
   included; no implied thaw authority follows from freeze setup.
5. **One bounded EMR/YARN run.** Use the Ohio Terraform root only after the
   final publication is approved and a future live plan is generated from the
   clean committed source and actual state. Review/hash the exact saved plan
   and JSON view, confirm only the intended EMR cluster creation, and obtain
   explicit approval before applying that saved plan. Bind `enable_cluster`,
   publication path/hash, account/profile/region/bucket/owner, runtime
   manifest/bundle/config URIs and hashes, and exact named manifest roles.
   Candidate Terraform sets EMR 7.14.0 with Hadoop only, one m5.xlarge primary,
   one m5.xlarge core, 30 GiB root and 32 GiB gp3 each, no Spot/scaling/retries,
   and HDFS replication one. Bootstrap installs and hashes the custom
   Spark 3.5.7/Scala 2.13/Hadoop 3.4.2/JDK 17 package. After first-wave exact
   object VersionIds are returned, create the HDFS stage closure locally from
   the frozen plan and publication manifest, then publish/read-back that
   closure and bind its exact VersionId/hash as runtime package role
   `stageManifest`:

   ```powershell
   python scripts/phase6/emr/ohio-candidate-20261112/build_ohio_hdfs_stage_manifest.py `
     --staging-plan experiments/phase6/ohio-candidate-20261112/staging-plan.json `
     --publication-manifest <first-wave-versioned-publication.json> `
     --output <external-evidence>/phase6-stage-manifest.json
   ```

   The new manifest builder enforces the authoritative 23-object input-binding
   selection, exact local bytes, publication hashes/VersionIds, the Ohio run
   prefix and `stage_hdfs_bundle.py` schema/size/path bounds. Publish the
   additive `submit_yarn_ohio_source25_with_evidence.sh` bytes under the
   existing bootstrap package role `submitWrapper`; bootstrap installs it at
   the Terraform step's existing entrypoint without changing the historical
   bootstrap/helper bytes. That wrapper stages all listed S3 versions to
   HDFS, localizes the four exact HDFS inputs via `--files` aliases and
   `runtime/code-root.zip#code` via `--archives`, uses the already version/hash
   checked local bundle/config, launches `Phase6Main`, captures Spark/YARN
   logs, and calls `export_hdfs_evidence.py` before returning status. No raw S3
   paths enter custom Spark localization. This remains a candidate until the
   generated stage manifest, publication readback, package bindings, and live
   EMR plan are reviewed and sealed.

   Start the attempt epoch before the first billable action and never reset it.
   The approved scope is one attempt, a 60-minute deadline from that epoch, no
   workload retry, and a separate 15-minute uncertain termination-price tail.
   Once an exact account/RunId/Purpose-tagged cluster ID is returned, start
   `bound_watchdog.py --cluster-id <exact-id> --attempt-start-epoch <epoch>
   --max-runtime-minutes 60 --manifest-path <external-evidence>/watchdog.json
   --execute --human-approved`. If Terraform has not returned the ID by the
   deadline, stop the launcher, make only the prior handoff's bounded
   candidate-name/creation-window lookup, and terminate only one uniquely
   verified tagged ID. If discovery is ambiguous or absent, stop and report an
   unconfirmed residual; no retry. Actual EMR/YARN runtime compatibility is
   unknown until this real run.
6. **Evidence closure and cleanup.** Before termination/cluster disappearance,
   the wrapper's exporter reads bounded HDFS output, physical Parquet files,
   checkpoint, input/run/output manifests, Spark event log, submit/YARN stdout
   and stderr; uploads to the exact versioned run evidence prefix and records
   missing sources, sizes, hashes, and VersionIds. After the exact cluster is
   terminal, retrieve all listed exact object versions and the export manifest
   with:

   ```powershell
   $env:SCHOLARCHAIN_HUMAN_APPROVED = 'YES'
   python scripts/phase6/emr/ohio-candidate-20261112/readback_exported_evidence.py `
     --cluster-id <exact-terminal-cluster-id> `
     --publication-manifest <final-publication.json> `
     --publication-sha256 <approved-final-publication-sha256> `
     --output-root <external-evidence>/remote-readback `
     --receipt <external-evidence>/remote-readback-receipt.json `
     --execute --human-approved
   ```

   This helper obtains the exact export-manifest VersionId, validates the
   Ohio account/run/prefix and limits, full-GETs every final-publication object
   version and every object version under the exact run prefix, and verifies
   prebound hashes for published/exported objects. It records actual hashes
   and explicit unreferenced object rows for additional run data such as
   service logs. The complete inventory must be read back before cleanup.
   `collect_evidence.py` only closes
   supplied local files; it does not retrieve them. Full local closure and
   independent output validation must complete before cleanup. The implemented
   `readback_exported_evidence.py` retrieves each exact object VersionId under
   the run prefix (including unreferenced run objects), hashes full GET bytes,
   checks the final publication closure and exporter manifest, and emits the
   receipt required by cleanup. It is local-tested only; the command above has
   not been executed against AWS. Its bounds are 10,000 export-manifest files /
   2 GiB export closure and 20,000 run-prefix versions / 3 GiB inventory.
   Missing/unreadable versions, delete markers, multipart uploads, or excess
   inventory fail closed. Full local closure and independent output
   validation must complete before cleanup. New
   `versioned_cleanup.py --inventory-only` captures every exact-prefix
   version/delete-marker/multipart upload after checking terminal cluster,
   bucket, versioning, freeze policy, lifecycle, local evidence closure and
   remote full-byte readback receipt from `readback_exported_evidence.py`. A reviewed selection must cover every
   and only version/upload in that inventory. Execution installs an exact
   generated thaw policy, deletes exact versions in <=1000-object batches,
   aborts only exact listed uploads, verifies the prefix is empty, and
   restores/read-backs the original freeze even on failure. The readback
   helper is implemented and produces that exact VersionId/hash/size receipt;
   actual remote receipt, full local closure, independent output validation,
   terminal cluster and reviewed exact cleanup inventory/selection remain
   future evidence gates. Terraform destroy remains a separate exact saved
   plan and is never called by this helper.

## Actual blockers

- No clean application-source commit exists for the final clean-source
  provenance gate.
- The experiment proposal binds the eleven job contracts and the dataset
  artifact fixes 23 existing input objects plus resolution/policy files, but
  there is no final Ohio execution config, sealed deployment/runtime manifest,
  or complete publication object closure yet. The current build provenance
  reconciles five material artifacts, but two validation-only file differences
  remain explicitly accepted post-normal overrides rather than matches to
  historical expected hashes.
- This package adds create-only publication/readback, receipt-wave assembly,
  effective freeze and inventory-bound versioned-cleanup machinery. It does
  **not** generate the final sealed runtime/deployment manifest or complete
  final publication manifest; these require the final Ohio config and actual
  VersionIds. No final seal currently exists.
- The new readback helper is locally tested only. It has no actual manifest,
  VersionIds, remote objects, or terminal cluster to inspect. The later run
  must produce the exact remote receipt and complete local closure; any
  missing source must remain explicit and cannot be turned into success.
- No live Terraform cluster plan, exact saved-plan hash, or separate human
  approval exists. No AWS plan command was run here.
- No actual object VersionIds, freeze/lifecycle readbacks, cluster ID, YARN
  application IDs, runtime compatibility, output metrics, or termination/
  cleanup residuals exist.
- Versioned prefix deletion has gated, exact-ID machinery but remains blocked
  until a future live full-byte readback receipt and cleanup inventory exist,
  with exact human approval and terminal-cluster evidence.
  Final Terraform destroy requires a separately reviewed signed saved plan.

The S3 mutation policy and helper code require independent review before any
future use. This proposal does not request Phase 7 acceptance.
