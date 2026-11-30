# Phase 6 custom-runtime EMR package

This directory is planning-only. The scripts do not contact AWS by default.
Terraform creates the new bounded VPC/subnet/bucket resources only after
explicit human approval; account/profile availability, AZ capacity, and final
Source25 acquired artifact publication remain unconfirmed.
The public-subnet cluster uses distinct primary and core/task EMR-managed
security groups; no service-access group or public SSH rule is configured.

Runtime closure:

- Source25 acquired plan: one `m5.xlarge` primary and one `m5.xlarge` core
  node in `us-east-1`, bounded to 60 minutes from the first billable resource.
- Spark 3.5.7 built for Scala 2.13 with YARN support. The selected runtime
  archives are 216,881,427 bytes (Spark), 231,989,229 bytes (YARN ZIP), and
  193,252,603 bytes (JDK archive); their exact SHA-256 values remain bound by
  the sealed Source25 manifest. Verified unchanged local runtime pins are Spark
  `825b578c63e7feb57a31f78232d9e23a7663e4d2fd31de60b6fd6bc3cc5c728b`, YARN
  `42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27`, and
  JDK `3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e`.
- A separate deterministic root-level ZIP contains exactly 159 YARN jars; the
  node-installation archive remains a Spark-home tarball.
- Hadoop 3.4.2 strategy explicitly hash-bound.
- JDK 17.0.20.1+1, checked by exact release substring and archive hash.
- Spark 3.5.7 Java 17 module options, including
  `-Djdk.reflect.useDirectMethodHandle=false`.
- No managed Scala 2.12 Spark jars in the custom runtime classpath.
- No unapproved `s3a://` connector is introduced.

Current foundation-first sequence:

1. Run the module with `enable_cluster = false`. The foundation phase creates
   only the run bucket, network, IAM roles/profile, and security groups; it
   cannot create an EMR cluster and does not require sealed artifact URIs.
2. After the generated bucket is known, locally reseal the Source25 runtime,
   input selections, and exact publication JSON with the concrete bucket/run
   URIs. This is local preparation, not a new cloud approval request.
3. Under the actual approved execution scope, publish the exact objects with
   create-only semantics, perform full-byte readback, and freeze the approved
   bucket/prefix and IAM boundary. Terraform does not upload artifacts.
4. Set `enable_cluster = true` only with the exact publication JSON/hash and
   account/profile/region/bucket/owner bindings. The module's `terraform_data`
   gate revalidates every object and manifest closure immediately before the
   EMR resource; a failed gate prevents cluster creation.
5. `bootstrap.sh` independently verifies the runtime manifest and downloaded
   artifacts on the node, then `submit_yarn_smoke.py` records the bounded YARN
   command/evidence contract.
6. `collect_evidence.py` and, when already included in the approved execution
   scope, `cancel_cleanup.ps1` retain evidence and operate only on the exact
   terminal cluster and run prefix. No gratuitous extra cleanup approval is
   implied when cleanup is already in that scope.

The bounded two-node profile is intentionally sized for one `m5.xlarge` core
node: one driver/AM core and two one-core executors, each with 2 GiB heap and
512 MiB overhead. Terraform sets YARN capacity to 4 vcores and 12 GiB per
node, and HDFS replication to `1`; this is a bounded-dev profile with no HA
claim. Docker-only loopback Spark variables are not part of the EMR submit
environment.

The approved cancellation sequence is intentionally separate:

```powershell
./cancel_cleanup.ps1 -Region us-east-1 -ClusterId j-EXAMPLE -Bucket RUN_BUCKET -RunPrefix runs/RUN_ID -ExecuteCloud -HumanApproved
# after terminal confirmation and evidence closure:
./cancel_cleanup.ps1 -Region us-east-1 -ClusterId j-EXAMPLE -Bucket RUN_BUCKET -RunPrefix runs/RUN_ID -ExpectedBucket RUN_BUCKET -ExpectedRunPrefix runs/RUN_ID -EvidenceManifest evidence.json -EvidenceSha256 EVIDENCE_SHA256 -Cleanup -ExecuteCloud -HumanApproved
```

The cleanup invocation does not re-request termination. It verifies the EMR
terminal state, evidence-closure metadata/hash, and exact ownership scope
before deleting only `s3://RUN_BUCKET/runs/RUN_ID/`.

The approved staging shape is S3 input prefix -> primary HDFS staging -> HDFS
resolution, policy, source code directory, build, output, checkpoint,
event-log, and root-level YARN-jar archive paths. The local config is
distributed with `--files` and referenced as `--config phase6-config.json`; no
`s3a://` path is accepted by the plan or bootstrap wrapper. Evidence collection
must retain the original HDFS input manifest plus the physical Parquet,
run-manifest, output, and Spark event-log files and their SHA-256 hashes.

Raw per-file SHA-256 values and the sealed input manifest attest upload
integrity only. The staging directory hash is a separate local attestation;
it is not interchangeable with `Phase6IO.sha256Path`, whose observed HDFS
hash includes qualified HDFS paths. The EMR config leaves optional source,
resolution, policy, code, and build hash fields unavailable so `Phase6Main`
computes and records the observed HDFS values in the run manifest. The custom
runtime explicitly uses `/etc/hadoop/conf` for EMR Hadoop configuration.

The frozen Source25 local bundle is `target/phase6-source25-build/source25-bundle.jar`,
9,938,589 bytes, SHA-256
`05f683b7c60abb1d4a65355b659afd3a9a763186b53eb871fd7b7ba354562595`.
The 115-file Source25 build inventory is
`target/phase6-source25-build/source-hash-inventory-after.json`, SHA-256
`04109bdec5e5f50452a5771bc56458c83a89e0c3df45b163765d557ca7b03602`.
The raw six-file code-root attestation is
`5bf64bdccb048f6aa15603051111111eb2825afcc3309b537f9d6d814e28e07a` and the
Source25 HDFS config is
`target/phase6-source25-emr/phase6-config-hdfs.json`, SHA-256
`8482a65e9e7050088136e500b2f1bf58c243cff9bb0b4516ecdb88872fa61f3d`.
The frozen local export reports normal `218/218 PASS`; current integration and
review status is maintained by
`docs/agent-runs/phase-06/source25-20261021/HANDOFF.md`. Publication and
EMR/YARN execution remain unperformed.
The container runtime proof at
`target/phase6-source25-build/runtime-visible-materialized-r1/manifest.json`
copied and hash-verified 158 visible jars and the class-load proof at
`target/phase6-source25-build/runtime-classload-materialized-r1/manifest.json`
loaded `org.apache.spark.sql.Dataset`. The archive remains the verified
159-jar binding; the first synthetic launch's pre-Spark Coursier visibility
failure is preserved and is not EMR evidence.

The `$5` value is a human approval cap, not an AWS billing guard. AWS pricing
must be confirmed before approval using the official EC2, EMR, EBS, VPC public
IPv4, S3, and Pricing Calculator pages. The local runtime probe is not EMR/YARN
execution evidence, and no stale application hash may be sealed before the
Source25 acquired manifest is regenerated and approved.
