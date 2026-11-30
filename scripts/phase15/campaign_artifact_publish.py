#!/usr/bin/env python3
"""Prepare or execute one exact six-object Phase 15 artifact publication.

This target-bound helper never changes bucket policy, versioning, lifecycle,
objects, or infrastructure except for its six explicitly approved PutObject
operations. Runtime callers must bind a reviewed scope and one-attempt
coordinator decision by SHA-256. Offline `prepare` is the default.
"""
from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import tempfile
import time
import sys
import subprocess
from typing import Any, Callable

OWNER_ROOT = Path(__file__).resolve().parents[2]
ACCOUNT = "001531385091"
REGION = "us-east-2"
PROFILE = "scholarchain-readiness"
ROLE_PREFIX = "arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/"
FREEZE_OPERATOR_ARN = "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole"
SAFE_STATE_PATH = Path(r"C:/sc12c1/p14-20261124-01/known-state-apply-attempt02/apply-evidence/post-state-metadata.json")
SAFE_STATE_SHA256 = "35051146f3a9fe50898fe60d5a3cadde1f71734f3e837e903bf25265faae383b"
COMPATIBLE_SELECTION_MANIFEST_PATH = Path(r"C:/s6lc261114/target/coordinator-compatible-corpus-20261126-01/ready/manifest-final.json")
COMPATIBLE_SELECTION_MANIFEST_SHA256 = "8e9ee41950950ed4762b63e33d02a37b6b1f7d56abfe5a630a7011e0bf188a11"
SOURCE_PREFIX_RECEIPT_PATH = Path(r"C:/s6lc261114/docs/agent-runs/aws-qualification-repair-20261122/real-input-evidence/selection80k/materialized-receipt.json")
SOURCE_PREFIX_RECEIPT_SHA256 = "ae206bcbb920bb99a6ec4f07014ee6b54e2ff7912b4bf7cd02ca240e39336f7c"
QUALIFICATION_PATH = Path(r"C:/s6lc261114/target/runtime-activation-successor-20261124-02/next-preflight/native-app-qualified-8ed-20261125-01/QUALIFICATION-CLOSURE.actual.json")
QUALIFICATION_SHA256 = "5ff063b1faaa16500109f844e90a22cbf3b6317b26d521a9e03e6999845d7ee8"
PRODUCTION_MANIFEST_SHA256 = "a7e93b040b42f474d51c58968f3dea02d8f0e5d889eee82739054bcff6cbef14"
S3_KMS_ARN = "arn:aws:kms:us-east-2:001531385091:key/3fb9464e-8360-4e47-b642-78b40cd9bb7d"
SDK_POINTER_PATH = Path(r"C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/PUBLISHER-SDK-RESOLVER-SOURCE-POINTER.actual.json")
SDK_POINTER_SHA256 = "11eba276af60e532cc22db89e0d559671ec1d0dad8de067d09cb9a2bdf0df822"
ISOLATED_DEPS_ROOT = Path(r"C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/smoke-after-login-resume-proposal/deps")
DEPS_MANIFEST_PATH = Path(r"C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/smoke-after-login-resume-proposal/deps-manifest.json")
DEPS_MANIFEST_SHA256 = "d7bec1e3dcd0a20e179ef4765bdff72c7bc6d3141bbe62f99f1f340be38aeeea"
CRT_IMPORT_PATH = Path(r"C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/smoke-after-login-resume-proposal/CRT-IMPORT-PROOF.actual.json")
CRT_IMPORT_SHA256 = "b37eed2c80968fc7c104037cbbfa129ed8cc0c7cc1c2eb8166ccb003a7f64a49"
CAPTURE_HELPER_PATH = Path(r"C:/sc12c1/p14-20261124-01/operator-source/scripts/phase12/windows-plan.py")
CAPTURE_HELPER_SHA256 = "87f8786ebda1eeef23b6b07003151990cebe5f60443aab8aac44326e97098425"
PYTHON_PATH = Path(r"C:/Program Files/Python314/python.exe")
PYTHON_SHA256 = "03168c01b7b7491423350e82c26fee71f35b43694d1319d3c668bda6903a0c38"
BOUNDED_RUNNER_PATH = Path(r"C:/scop-stage0-20261126-02/source/scripts/phase12/bounded-command.py")
BOUNDED_RUNNER_SHA256 = "8042f00a18be6851c7148a5ecdf7bc78d711e7ec8952e49dc730496b94b5d6bb"
WINDOWS_CONTEXT_PATH = Path(r"C:/scop-stage0-20261126-02/source/scripts/phase12/windows-runtime-context.py")
WINDOWS_CONTEXT_SHA256 = "e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19"
SDK_MODULE_PINS = {
    "boto3": (Path(r"C:/Users/shaza/AppData/Roaming/Python/Python314/site-packages/boto3/__init__.py"), "c7458b40347d5e6001868c2b4d13b0cb35d0219bb74ad66a92dadcffe951196a"),
    "boto3.session": (Path(r"C:/Users/shaza/AppData/Roaming/Python/Python314/site-packages/boto3/session.py"), "c113623eabf46a1438af30940513cdd54b94ede6d7b6894743d5f7e1d18b9a78"),
    "botocore": (Path(r"C:/Users/shaza/AppData/Roaming/Python/Python314/site-packages/botocore/__init__.py"), "dcf6e50706b3e14366d69d1157dc0f0acd3dbf2cbf40e801c462e3af9ebf6edf"),
    "botocore.session": (Path(r"C:/Users/shaza/AppData/Roaming/Python/Python314/site-packages/botocore/session.py"), "1da939f2ac5ee705775c5e5601177d97174f5ce0755ed695015118cb64c61d6c"),
    "botocore.credentials": (Path(r"C:/Users/shaza/AppData/Roaming/Python/Python314/site-packages/botocore/credentials.py"), "38f95561c553c7e76d9da6d23d30a779dcfb0403a254cb98562e92e12cc0b0e8"),
    "botocore.tokens": (Path(r"C:/Users/shaza/AppData/Roaming/Python/Python314/site-packages/botocore/tokens.py"), "b266ecde0a900fd5907999bd9bc0027988b918ec5e7ea7317b57df6bdb43db65"),
}
TOTAL_BYTES_LIMIT = 125_000_000
OBJECT_BYTES_LIMIT = 55_000_000
MAX_API_CALLS = 25
MAX_SEAL_READ_CALLS = 3
MAX_ELAPSED_SECONDS = 600
READBACK_SENTINEL_BYTES_PER_GET = 1
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
SSE_MUTATION_ACTIONS = [
    "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion",
    "s3:AbortMultipartUpload", "s3:PutObjectAcl", "s3:PutObjectTagging",
]
BUCKET_GUARD_ACTIONS = ["s3:PutBucketPolicy", "s3:DeleteBucketPolicy", "s3:PutBucketVersioning",
                        "s3:PutLifecycleConfiguration", "s3:DeleteBucket"]
TRANSPORT_DENY_SID = "DenyInsecureTransport"

# Exact local source files; corpus hashes are pinned here and in the compatible
# selection manifest. The two bundles are independently
# rehashed against the accepted qualification closure on every invocation.
SOURCES: tuple[dict[str, Any], ...] = (
    {"bucketClass": "raw", "role": "selection-10k-xml", "path": r"C:/s6lc261114/target/coordinator-compatible-corpus-20261126-01/ready/10000/selected.xml", "bytes": 5_332_585, "sha256": "6af2bb73dbea22a1fb38ac9739fe4e925120af0cb5a4f6230ad207d1ca5d6e93"},
    {"bucketClass": "raw", "role": "selection-10k-projection", "path": r"C:/s6lc261114/target/coordinator-compatible-corpus-20261126-01/ready/10000/projection.json", "bytes": 9_945_305, "sha256": "7825699207570d614d1a43b256c04f746ca4cba222c512ff8c20b9060ff65397"},
    {"bucketClass": "raw", "role": "selection-50k-xml", "path": r"C:/s6lc261114/target/coordinator-compatible-corpus-20261126-01/ready/50000/selected.xml", "bytes": 26_604_549, "sha256": "c700fda8923826794214a9cc82d30016ac789312b15442074f7dc22f6ccb4908"},
    {"bucketClass": "raw", "role": "selection-50k-projection", "path": r"C:/s6lc261114/target/coordinator-compatible-corpus-20261126-01/ready/50000/projection.json", "bytes": 49_620_330, "sha256": "ec66874a7eb9bbfec891b5b54ebd5800b165592e54c84967818934abad440b1d"},
    {"bucketClass": "artifacts", "role": "phase6-hadoop-bundle", "path": r"C:/scnq-20261125-04/source/target/phase4-jobs/hadoop-bundle.jar", "bytes": 10_565_932, "sha256": "9a99fc3d124248af85a2075981be2f7ba62cdde8365e2b53439aa820162c045e"},
    {"bucketClass": "artifacts", "role": "phase6-spark-bundle", "path": r"C:/scnq-20261125-04/source/target/phase6-bundle/spark-bundle.jar", "bytes": 10_252_089, "sha256": "f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf"},
)
RUNTIME_PARENT_MANIFEST_PATH = Path(r"C:/s6lc261114/target/runtime-first-publication-data-owner-20261126-01/FIRST-BATCH-MANIFEST.prepared.json")
RUNTIME_PARENT_MANIFEST_SHA256 = "6ee30174cfc12bab70a2a3bcba44fb1bcf9d0fc77377ab293cefdee38ca3f976"
RUNTIME_NINE_INVENTORY_PATH = Path(r"C:/s6lc261114/target/runtime-artifact-publisher-owner-20261126-01/RUNTIME-NINE-INVENTORY.derived.json")
RUNTIME_NINE_INVENTORY_SHA256 = "8e28ceb6f79ecf6d2244b65c0e9e482fc18e701b9185f18ae6e7fe369189d354"
RUNTIME_CORPUS_RECEIPT_SHA256 = "be01d767b819ea33324a18a9792264d5465a76f43e4e742a86b4e035345fb8c1"
RUNTIME_BATCH_SCOPE_SCHEMA = "scholarchain.phase15-runtime-publication.v1"
RUNTIME_BATCH_RECEIPT_SCHEMA = "scholarchain.phase15-runtime-publication-receipt.v1"
RUNTIME_BATCH_KIND = "first-runtime-nine"
PRECLUSTER_FIXED_BATCH_KIND = "precluster-bootstrap-code-root"
PRECLUSTER_BOOTSTRAP_PATH = Path(r"C:/s6lc261114/target/runtime-remaining-publication-owner-20261126-01/inputs/bootstrap_publication_complete.sh")
PRECLUSTER_BOOTSTRAP_SHA256 = "2e38d6aa36543fbd3372e26bae76342cbacf83bd7f8877a0c737031b3b77d97f"
PRECLUSTER_BOOTSTRAP_BYTES = 15207
PRECLUSTER_BOOTSTRAP_SOURCE_COMMIT = "a2f310f4eba1568293d5ede64631bcc6968611d0"
PRECLUSTER_BOOTSTRAP_SOURCE_PATH = "scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh"
PRECLUSTER_BOOTSTRAP_BINDING_PATH = Path(r"C:/s6lc261114/target/runtime-remaining-publication-owner-20261126-01/inputs/bootstrap-source-binding.actual.json")
PRECLUSTER_BOOTSTRAP_BINDING_SHA256 = "9bbd2658924da8eaf259c0810195b24dc67738d4141b9a3bacf750e9cae96dd7"
PRECLUSTER_CODE_ROOT_PATH = Path(r"C:/s6lc261114/target/qualified-runtime-source-archive-owner-20261126-01/runtime-code-root.qualified-8edcd46.zip")
PRECLUSTER_CODE_ROOT_SHA256 = "fd369b68ae0073e1250d0a484e0d5f8c4127b026483b243e0e9651f669b4066d"
PRECLUSTER_CODE_ROOT_BYTES = 25938
PRECLUSTER_CODE_ROOT_MANIFEST_PATH = Path(r"C:/s6lc261114/target/qualified-runtime-source-archive-owner-20261126-01/ARCHIVE-MANIFEST.json")
PRECLUSTER_CODE_ROOT_MANIFEST_SHA256 = "bb069a192d083036ba70a5127e1cfc06ac1c41f2b527270ab3164c83aa2dea91"
PRECLUSTER_CODE_ROOT_SOURCE_COMMIT = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
PRECLUSTER_CODE_ROOT_SOURCE_TREE = "1da647ddd15a66a4d96e5214c57ff6818ed49735"
PRECLUSTER_FIXED_ROLES = ("emr-bootstrap-script", "qualified-runtime-code-root-zip")
RUNTIME_OPS_TOOLS_BATCH_KIND = "runtime-ops-tools"
RUNTIME_OPS_TOOLS_SOURCE_COMMIT = "436762078ef8a5576e00450a67001bdd36cfbfe7"
RUNTIME_OPS_PREFIX_BINDING_PATH = Path(r"C:/s6lc261114/target/phase15-runtime-operational-planning-20261126-01/PLANNED-OPERATIONAL-PREFIX.actual.json")
RUNTIME_OPS_PREFIX_BINDING_SHA256 = "2950da94ecd2a3f4dc86564db3b8b0d877aec846e1595e91771bce8be7c0400c"
RUNTIME_NINE_RECEIPT_PATH = Path(r"C:/sc-runtime-pub-20261126-01/source/target/runtime-nine-publication-execution-20261126-01/approved-attempt02/PUBLISH-RECEIPT.actual.json")
RUNTIME_NINE_RECEIPT_SHA256 = "d25f5ecd14b31f1dc4e3624dcf524784970ca95c44d5c3299fd73a5bf2506865"
PRECLUSTER_RECEIPT_PATH = Path(r"C:/sc-precluster-pub-20261126-01/source/target/precluster-publication-execution-20261126-01/approved-attempt01/PUBLISH-RECEIPT.actual.json")
PRECLUSTER_RECEIPT_SHA256 = "371535d22f437b2a58b0eb807b1b07de17c41d34f5d55c6c33878ef3685110fc"
RUNTIME_OPS_TOOLS = (
    {"role": "stageTool", "repoPath": "scripts/phase6/emr/ohio-candidate-20261112/stage_hdfs_bundle.py",
     "localPath": Path(r"C:/s6lc261114/target/runtime-metadata-publisher-owner-20261126-01/inputs/phase6-ops-v02/stage_hdfs_bundle.py"),
     "bindingPath": Path(r"C:/s6lc261114/target/runtime-metadata-publisher-owner-20261126-01/inputs/phase6-ops-v02/stageTool.source-binding.json"),
     "bindingSha256": "b727e4205c868584e71a6d2f4f282acfd93c2cb3bdb310a7a4081c31922e3b5c",
     "sha256": "016ccb89a0b25d610af96683a8e60adca5c6bfa65aa651690c4383ba880ec64d", "bytes": 8184},
    {"role": "evidenceExporter", "repoPath": "scripts/phase6/emr/ohio-candidate-20261112/export_hdfs_evidence.py",
     "localPath": Path(r"C:/s6lc261114/target/runtime-metadata-publisher-owner-20261126-01/inputs/phase6-ops-v02/export_hdfs_evidence.py"),
     "bindingPath": Path(r"C:/s6lc261114/target/runtime-metadata-publisher-owner-20261126-01/inputs/phase6-ops-v02/evidenceExporter.source-binding.json"),
     "bindingSha256": "c8de847764e66edc5cdd102ac17ecd55c97f336a74ac55c762af2603949632f9",
     "sha256": "e2f1eb8a3af820c85ddc1bf95da7451cea9e8450cdef79b026aad91a23669ee2", "bytes": 11478},
    {"role": "submitWrapper", "repoPath": "scripts/phase6/emr/ohio-candidate-20261112/submit_yarn_smoke_with_evidence.sh",
     "localPath": Path(r"C:/s6lc261114/target/runtime-metadata-publisher-owner-20261126-01/inputs/phase6-ops-v02/submit_yarn_smoke_with_evidence.sh"),
     "bindingPath": Path(r"C:/s6lc261114/target/runtime-metadata-publisher-owner-20261126-01/inputs/phase6-ops-v02/submitWrapper.source-binding.json"),
     "bindingSha256": "f3977eda23ced4045ded7c4445370abe2aef21e531429f759f339454207e40ed",
     "sha256": "b9288b37d60b1ef3a7359b969f35dc1d5866e40f7af18237a5fa96612bf466a4", "bytes": 5112},
)
PHASE6_METADATA_BATCH_KIND = "phase6-metadata-json"
PHASE6_METADATA_SCHEMA = "scholarchain.phase15-phase6-metadata-inventory.v1"
PHASE6_METADATA_OWNER_ROOT = Path(r"C:/s6lc261114/target/runtime-preplan-static-metadata-owner-20261126-01")
PHASE6_METADATA_INVENTORY_ROOT = PHASE6_METADATA_OWNER_ROOT / "publication-inventories"
PHASE6_METADATA_OBJECT_ROOT = PHASE6_METADATA_OWNER_ROOT / "materialized"
PHASE6_METADATA_PROFILES: dict[str, tuple[str, ...]] = {
    "phase4-dblp-sidecar": ("dblpSidecar",),
    "phase6-preplan-inputs": ("inputManifest", "policyFile", "buildFile", "hadoopConfig", "sparkConfigTemplate", "executionBindingTemplate", "phase6StagePlan"),
    "phase6-stage-manifest": ("stageManifest",),
    "phase6-native-stage-manifest": ("nativeStageManifest",),
    "phase6-bootstrap-script": ("bootstrapScript",),
    "phase6-runtime-manifest": ("runtimeManifest",),
    "phase6-node-tools": ("phase4Helper", "phase6Helper", "pairSelector"),
    "phase5-resolver-artifact": ("resolverArtifact",),
    "phase4-native-binding": ("phase4NativeBinding",),
    "phase4-execution-request": ("phase4ExecutionRequest",),
    "phase6-execution-request": ("phase6ExecutionRequest",),
}
PHASE6_RUN_SCOPED_PROFILES = {"phase6-preplan-inputs", "phase4-dblp-sidecar", "phase4-native-binding",
                              "phase6-native-stage-manifest",
                              "phase4-execution-request", "phase6-execution-request"}
PHASE6_POSTAPPLY_PROFILES = {"phase4-execution-request", "phase6-execution-request"}
PHASE4_HELPER_PATH = Path(r"C:/s6lc261114/scripts/phase6/emr/phase4_stage_and_submit.py")
PHASE4_HELPER_SHA256 = "3aab9b066f8e5308c1ecdb5626778af10aeb3eb96746539d13045fa389b26ccb"
PHASE6_HELPER_PATH = Path(r"C:/s6lc261114/scripts/phase6/emr/phase6_stage_submit_export.py")
PHASE6_HELPER_SHA256 = "f178bedc493f344a6a40f90d8a7ad34fac99feac06457ca4aeb2269669a6f42e"
PHASE6_REQUEST_SCHEMA = "scholarchain.phase6-stage-submit-export.v10"
PHASE6_REQUEST_SCHEMA_PATH = Path(r"C:/s6lc261114/target/phase6-stage-submit-operational-route-owner-20261126-01/snapshot-v8-final-v10/PHASE6-REQUEST-SCHEMA.v10.json")
PHASE6_REQUEST_SCHEMA_SHA256 = "fc10fb2bbf5de42895d0d77a01a78b2842d6eb8e79188d9fbd254657d4047d85"
PHASE6_SELECTOR_REPO_PATH = "scripts/phase6/emr/phase6_pair_selector.py"
PHASE6_SELECTOR_PATH = Path(r"C:/s6lc261114/scripts/phase6/emr/phase6_pair_selector.py")
PHASE6_SELECTOR_SHA256 = "8cac24e0790e5506c316e564f6e3faf6783b4d2d4115a535ecc44a9eeb4cc0f2"
PHASE6_BOOTSTRAP_SCRIPT_SHA256 = "1b024412e98527091e25ece52940633ac522f2a9d7c3de9ce3ed2a2baa0388ba"
PHASE6_BOOTSTRAP_SCRIPT_BYTES = 18_055
PHASE6_CORPUS_PUBLICATION_RECEIPT_PATH = Path(r"C:/sc-corpus-compatible-pub-20261126-01/source/target/corpus-compatible-publication-execution-20261126-01/attempt01/publication-receipt.json")
PHASE6_CORPUS_PUBLICATION_RECEIPT_SHA256 = "be01d767b819ea33324a18a9792264d5465a76f43e4e742a86b4e035345fb8c1"
PHASE6_CORPUS_SPARK_BUNDLE_SHA256 = "f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf"
PHASE6_CORPUS_SPARK_BUNDLE_BYTES = 10_252_089
PHASE5_RESOLVER_PATH = Path(r"C:/s6lc261114/target/phase5-resolver-aux-build-owner-20261126-01/phase5-resolver-bounded-fat-v03.jar")
PHASE5_RESOLVER_SHA256 = "16f51dce0f45ff7b0b605faa3b7e8514d4cf7e672c0093e56186005b501b05ab"
PHASE5_RESOLVER_BYTES = 10_611_351
PHASE5_BUILD_MANIFEST_PATH = Path(r"C:/s6lc261114/target/phase5-resolver-aux-build-owner-20261126-01/BUILD-MANIFEST-bounded-v03.json")
PHASE5_BUILD_MANIFEST_SHA256 = "73bda85bf021d0591e38135608ef1ad5a1cc1a1c468294045f426a53b9400824"
PHASE4_BINDING_SCHEMA = "scholarchain.native-execution-binding.v1"
PHASE4_BINDING_FIELDS = {"schema", "sourceCommit", "candidateSha256", "inputManifestSha256", "configSha256",
                         "executionId", "runId", "inputManifestPath"}
PHASE6_METADATA_ROLE_FILES = {
    "inputManifest": "input-manifest.json", "sourceManifest": "source-manifest.json",
    "resolution": "resolution.json", "policyFile": "phase5-policy.conf",
    "buildFile": "build.sbt", "buildManifest": "build-manifest.json",
    "hadoopConfig": "hadoop-config.json", "sparkConfigTemplate": "phase6-config-template.json",
    "executionBindingTemplate": "execution-binding-template.json", "phase6StagePlan": "stage-plan.json",
    "runtimeManifest": "runtime-manifest.json", "stageManifest": "phase6-stage-manifest.json",
    "nativeStageManifest": "phase6-stage-manifest.json",
    "bootstrapScript": "bootstrap_publication_complete.sh",
    "phase6ExecutionRequest": "phase6-execution-request.json", "dblpSidecar": "dblp.metadata.provenance.json",
    "stageTool": "stage_hdfs_bundle.py", "evidenceExporter": "export_hdfs_evidence.py",
    "submitWrapper": "submit_yarn_smoke_with_evidence.sh", "pairSelector": "phase6_pair_selector.py",
    "phase4Helper": "phase4_stage_and_submit.py", "phase6Helper": "phase6_stage_submit_export.py",
    "resolverArtifact": "phase5-resolver-bounded-fat-v03.jar",
    "phase4NativeBinding": "execution-binding.json", "phase4ExecutionRequest": "phase4-execution-request.json",
    "phase6ExecutionRequest": "phase6-execution-request.json",
}
PHASE6_METADATA_JSON_ROLES = {
    "inputManifest", "sourceManifest", "resolution", "buildManifest", "hadoopConfig",
    "sparkConfigTemplate", "executionBindingTemplate", "phase6StagePlan", "runtimeManifest",
    "stageManifest", "nativeStageManifest", "dblpSidecar", "phase4NativeBinding", "phase4ExecutionRequest", "phase6ExecutionRequest",
}
PHASE6_METADATA_LIMITS = {"phase6-preplan-inputs": (7, 16_000_000, 64_000_000),
                          "phase6-stage-manifest": (1, 2_000_000, 2_000_000),
                          "phase6-native-stage-manifest": (1, 2_000_000, 2_000_000),
                          "phase6-bootstrap-script": (1, 18_055, 18_055),
                          "phase6-runtime-manifest": (1, 4_000_000, 4_000_000), "phase6-node-tools": (1, 2_000_000, 2_000_000),
                          "phase4-dblp-sidecar": (1, 8_000, 8_000),
                          "phase5-resolver-artifact": (1, 11_000_000, 11_000_000),
                          "phase4-native-binding": (1, 64_000, 64_000),
                          "phase4-execution-request": (1, 2_000_000, 2_000_000),
                          "phase6-execution-request": (1, 2_000_000, 2_000_000),
                          "phase6-node-tools": (3, 200_000, 250_000)}
PHASE6_METADATA_RECEIPT_ROOT = OWNER_ROOT / "evidence" / "phase6-metadata-receipts"
PHASE6_METADATA_RECEIPT_PATHS = {
    "phase6-stage-manifest": PHASE6_METADATA_RECEIPT_ROOT / "phase6-stage-manifest.receipt.actual.json",
    "phase6-runtime-manifest": PHASE6_METADATA_RECEIPT_ROOT / "phase6-runtime-manifest.receipt.actual.json",
    "phase6-bootstrap-script": PHASE6_METADATA_RECEIPT_ROOT / "phase6-bootstrap-script.receipt.actual.json",
    "phase6-preplan-inputs": PHASE6_METADATA_RECEIPT_ROOT / "phase6-preplan-inputs.receipt.actual.json",
    "phase6-node-tools": PHASE6_METADATA_RECEIPT_ROOT / "phase6-node-tools.receipt.actual.json",
}
PHASE6_NEW_PROFILE_RECEIPTS = {
    "phase5-resolver-artifact": PHASE6_METADATA_RECEIPT_ROOT / "phase5-resolver-artifact.receipt.actual.json",
    "phase4-native-binding": PHASE6_METADATA_RECEIPT_ROOT / "phase4-native-binding.receipt.actual.json",
}
PHASE6_STAGE_MANIFEST_RECEIPT_PATH = PHASE6_METADATA_RECEIPT_PATHS["phase6-stage-manifest"]
PHASE6_OPS_TOOLS_RECEIPT_PATH = OWNER_ROOT / "evidence" / "runtime-ops-tools.receipt.actual.json"
PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH = PHASE6_METADATA_OBJECT_ROOT / "phase6-stage-manifest" / "phase6-stage-manifest.json"
PHASE6_PLANNED_PREFIX_PATH = Path(r"C:/s6lc261114/target/phase15-runtime-operational-planning-20261126-01/PLANNED-OPERATIONAL-PREFIX.actual.json")
PHASE4_DBLP_IMPORT_RUN_ID = "87c4362a-456f-411b-b773-bbeae98e616a"
PHASE4_DBLP_CAPTURE_RECEIPT_SHA256 = "ae206bcbb920bb99a6ec4f07014ee6b54e2ff7912b4bf7cd02ca240e39336f7c"
PHASE4_DBLP_PREFIX_SHA256 = "62d59ff664ae15fdf4a3dfb0a64b4e1e2559642198477b09555d92658ca07c2f"
PHASE4_DBLP_INPUT_MANIFEST_SHA256 = "8e9ee41950950ed4762b63e33d02a37b6b1f7d56abfe5a630a7011e0bf188a11"
PHASE4_DBLP_SOURCE_TRANSFORM_SHA256 = "29abd0cb2189953144b87bc43b1a937c3138bcfefc9d1ec6fb092df7b8abe877"
PHASE4_DBLP_SOURCE_URL = "https://drops.dagstuhl.de/storage/artifacts/dblp/xml/2026/dblp-2026-11-01.xml.gz"
PHASE4_DBLP_RETRIEVED_AT = "2026-11-22T23:15:19Z"
PHASE4_DBLP_SIDECAR_SOURCE_ROOT = Path(r"C:/s6lc261114/target/current-dblp-provenance-owner-20261126-01")
PHASE4_DBLP_XML_ROOT = Path(r"C:/s6lc261114/target/coordinator-compatible-corpus-20261126-01/ready")
PHASE4_DBLP_SOURCE_TRANSFORM_PATH = Path(r"C:/s6lc261114/datasets/campaign/dblp_qualification.py")
PHASE4_DBLP_SIDECAR_BY_RUN = {
    "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f": {"count": "10000", "sha256": "b77e52e8fe1da71208f49a5d958d616073ef2329a7fea04361eea319a9f0c759", "bytes": 2234, "xml_sha256": "6af2bb73dbea22a1fb38ac9739fe4e925120af0cb5a4f6230ad207d1ca5d6e93", "xml_bytes": 5332585},
    "run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c": {"count": "50000", "sha256": "8a8a7314ea1c5cf847f803fb7e18275bb81f1c42b4fe3c8612e3a8d2d3803a83", "bytes": 2235, "xml_sha256": "c700fda8923826794214a9cc82d30016ac789312b15442074f7dc22f6ccb4908", "xml_bytes": 26604549},
}
PHASE6_APP_SOURCE_COMMIT = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
PHASE6_APP_CANDIDATE_SHA256 = "49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d"
PHASE6_APP_BUNDLE_SHA256 = "f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf"
PHASE6_APP_BINDING_PATH = Path(r"C:/scnq-20261125-04/source/target/phase13-production/application-binding.json")
PHASE6_APP_BINDING_SHA256 = "5e2787d781a99596e8bbf4d812ad5ccb6e562452c8e20e072d058168951aa4f1"
PHASE6_PAIR_SELECTOR_REPO_PATH = "scripts/phase6/emr/phase6_pair_selector.py"
PHASE6_SOURCE_REPO_ROOT = Path(r"C:/s6lc261114")
PHASE6_GIT_EXE = Path(r"C:/Program Files/Git/cmd/git.exe")
PHASE6_GIT_EXE_SHA256 = "7b7971dd13f0c3a284e538601f2f9770b3a87dfaccb5fb52d68141c67ed22364"
PHASE6_PAIR_SELECTOR_PATH = PHASE6_SOURCE_REPO_ROOT / PHASE6_PAIR_SELECTOR_REPO_PATH


RUNTIME_NINE_ROLES = (
    "auxiliary-openalex", "auxiliary-openalex-provenance",
    "auxiliary-crossref", "auxiliary-crossref-provenance",
    "auxiliary-orcid", "auxiliary-orcid-provenance",
    "runtime-spark-yarn", "runtime-yarn-jars", "runtime-jdk",
)
RUNTIME_NINE_EXCLUDED_SOURCE_PATHS = {
    r"C:\s6lc261114\target\producer-input-iam-owner-20261126-01\canonical-inputs\dataset-manifest.yaml",
    r"C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\experiments\phase6\ohio-candidate-20261112\runtime-code-root.zip",
    r"C:\s6lc261114\scripts\phase6\emr\ohio-candidate-20261112\bootstrap_publication_complete.sh",
}
RUNTIME_AUXILIARY_PROVENANCE_ONLY_REPO_PATHS = {"datasets/dataset-manifest.yaml"}
RUNTIME_NINE_ROLE_BY_REPO_PATH = {
    "datasets/samples/acquired/openalex.metadata": ("auxiliary-openalex", "raw"),
    "datasets/samples/acquired/openalex.metadata.provenance.json": ("auxiliary-openalex-provenance", "artifacts"),
    "datasets/samples/acquired/crossref.metadata": ("auxiliary-crossref", "raw"),
    "datasets/samples/acquired/crossref.metadata.provenance.json": ("auxiliary-crossref-provenance", "artifacts"),
    "datasets/samples/acquired/orcid.metadata": ("auxiliary-orcid", "raw"),
    "datasets/samples/acquired/orcid.metadata.provenance.json": ("auxiliary-orcid-provenance", "artifacts"),
}
RUNTIME_NINE_ROLE_BY_RUNTIME_NAME = {
    "custom-spark-3.5.7-scala2.13-yarn.tgz": ("runtime-spark-yarn", "artifacts"),
    "spark-yarn-jars-3.5.7-scala2.13.zip": ("runtime-yarn-jars", "artifacts"),
    "OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz": ("runtime-jdk", "artifacts"),
}
RAW_SOURCE_MANIFEST_PATHS = {
    "selection-10k-xml": "10000/selected.xml",
    "selection-10k-projection": "10000/projection.json",
    "selection-50k-xml": "50000/selected.xml",
    "selection-50k-projection": "50000/projection.json",
}


class PublicationError(ValueError):
    pass


def sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            size += len(block)
            digest.update(block)
    return digest.hexdigest(), size


def _strict_json_loads(raw: bytes | str) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError(f"duplicate JSON key: {key}")
            result[key] = value
        return result
    def reject_constant(value: str) -> Any:
        raise ValueError(f"non-finite JSON number: {value}")
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=reject_constant)


def _strict_canonical_object(raw: bytes, label: str) -> dict[str, Any]:
    try:
        value = _strict_json_loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise PublicationError(f"{label} is not valid strict JSON") from exc
    if not isinstance(value, dict):
        raise PublicationError(f"{label} must be a JSON object")
    canonical = (json.dumps(value, sort_keys=True, indent=2) + "\n").encode("utf-8")
    if raw != canonical:
        raise PublicationError(f"{label} is not in canonical receipt JSON form")
    return value


def read_json_bound(path: Path, expected_sha: str, label: str) -> dict[str, Any]:
    if path.is_symlink() or path.resolve() != path.absolute():
        raise PublicationError(f"{label} path must be a direct non-symlink file")
    raw = path.read_bytes()
    if sha_bytes(raw) != expected_sha:
        raise PublicationError(f"{label} bytes differ from the pinned SHA-256")
    try:
        value = _strict_json_loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise PublicationError(f"{label} is not valid strict JSON") from exc
    if not isinstance(value, dict):
        raise PublicationError(f"{label} must be a JSON object")
    return value


def _safe_projection_buckets() -> dict[str, str]:
    projection = read_json_bound(SAFE_STATE_PATH, SAFE_STATE_SHA256, "safe post-state projection")
    if (projection.get("schema") != "scholarchain.terraform-state-metadata.v1"
            or projection.get("status") != "COMPLETE"
            or projection.get("input_sha256") != "8443c3f2c425f75dc18aac09ee50210113577358a076c8b4b2d2340c1eea305a"
            or projection.get("lineage") != "c420e3f2-41f5-b3d5-12f0-01bb6c4e8943"
            or projection.get("serial") != 176):
        raise PublicationError("safe projection no longer binds the approved foundation lineage/serial")
    rows = projection.get("resource_rows")
    if not isinstance(rows, list):
        raise PublicationError("safe projection has no bounded resource rows")
    wanted = {"raw": 'aws_s3_bucket.lake["raw"]', "artifacts": 'aws_s3_bucket.lake["artifacts"]', "kms": "aws_kms_key.data"}
    found: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        for label, address in wanted.items():
            if row.get("address") == address:
                value = row.get("id") if label != "kms" else row.get("arn")
                if not isinstance(value, str) or not value:
                    raise PublicationError(f"safe projection lacks concrete {label} metadata")
                found[label] = value
    expected = {"raw": "scholarchain-course-raw-001531385091", "artifacts": "scholarchain-course-artifacts-001531385091", "kms": S3_KMS_ARN}
    if found != expected:
        raise PublicationError("safe projection bucket/KMS metadata differs from the reviewed foundation mapping")
    return {"raw": found["raw"], "artifacts": found["artifacts"]}


def _verify_compatible_selection(manifest: dict[str, Any], source_receipt: dict[str, Any]) -> None:
    source = manifest.get("source", {})
    selection = manifest.get("selection", {})
    outputs = manifest.get("outputs", {})
    normalizer = manifest.get("normalizerCompatibility", {})
    expected_roots = {"article", "inproceedings", "proceedings", "book", "incollection", "phdthesis", "mastersthesis"}
    if (manifest.get("schema") != "scholarchain-compatible-dblp-corpus-v1"
            or manifest.get("status") != "LOCAL_PREPARATION_ONLY"
            or manifest.get("published") is not False
            or manifest.get("awsCallsAuthorized") is not False
            or manifest.get("inferencePerformed") is not False):
        raise PublicationError("compatible selection manifest status/authority differs from local preparation")
    capture = source_receipt.get("capture", {})
    if (source.get("snapshot") != "DBLP 2026-11-01"
            or source.get("license") != "CC0"
            or source.get("fullArchiveIntegrity") != "INCOMPLETE"
            or source.get("prefixSelectionBias") is not True
            or source.get("sourceTransformSha256") != "29abd0cb2189953144b87bc43b1a937c3138bcfefc9d1ec6fb092df7b8abe877"
            or source.get("capturePrefixSha256") != capture.get("compressedPrefixSha256")
            or source.get("capturePrefixBytes") != source_receipt.get("limits", {}).get("compressedPrefixBytes")):
        raise PublicationError("compatible selection source/capture provenance differs from preserved prefix evidence")
    if (selection.get("completeRecordsObserved") != 154_515
            or selection.get("uniqueNativeWorkKeys") != 111_765
            or selection.get("conflictingDuplicateKeys") != 0
            or selection.get("duplicateEligibleKeys") != 0
            or selection.get("nested10KIn50K") is not True
            or selection.get("ordering") != "sha256(original DBLP key UTF-8), then original key"
            or set(selection.get("supportedSelectedWorkRoots", [])) != expected_roots
            or set(selection.get("excludedRoots", [])) != {"data", "www"}
            or not isinstance(selection.get("eligibility"), str)
            or not selection["eligibility"]):
        raise PublicationError("compatible selection counts, nesting, ordering, or supported-root guards differ")
    if (outputs.get("10000", {}).get("selectedWorks") != 10_000
            or outputs.get("50000", {}).get("selectedWorks") != 50_000
            or normalizer.get("checks", {}).get("10000", {}).get("recordCount") != 10_000
            or normalizer.get("checks", {}).get("50000", {}).get("recordCount") != 50_000
            or normalizer.get("checks", {}).get("10000", {}).get("allSupportedAndProjectable") is not True
            or normalizer.get("checks", {}).get("50000", {}).get("allSupportedAndProjectable") is not True
            or not str(normalizer.get("actualScalaInvocation", "")).startswith("NOT RUN:")):
        raise PublicationError("compatible selection output counts or honest normalizer-validation limits differ")
    files = manifest.get("files", {})
    expected_files = {
        RAW_SOURCE_MANIFEST_PATHS[source["role"]]: (source["bytes"], source["sha256"])
        for source in SOURCES if source["bucketClass"] == "raw"
    }
    if set(files) != set(expected_files) or any(
            (files.get(name, {}).get("bytes"), files.get(name, {}).get("sha256")) != expected
            for name, expected in expected_files.items()):
        raise PublicationError("compatible selection manifest file set/hash/size differs from the exact four-input binding")


def _verify_source_evidence() -> tuple[dict[str, str], list[dict[str, Any]]]:
    buckets = _safe_projection_buckets()
    selection_manifest = read_json_bound(COMPATIBLE_SELECTION_MANIFEST_PATH, COMPATIBLE_SELECTION_MANIFEST_SHA256,
                                         "compatible corpus selection manifest")
    source_receipt = read_json_bound(SOURCE_PREFIX_RECEIPT_PATH, SOURCE_PREFIX_RECEIPT_SHA256,
                                     "preserved DBLP source-prefix materialization receipt")
    _verify_compatible_selection(selection_manifest, source_receipt)
    qualification = read_json_bound(QUALIFICATION_PATH, QUALIFICATION_SHA256, "app qualification closure")
    if (qualification.get("source", {}).get("commit") != "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
            or qualification.get("source", {}).get("contentSha256") != "49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d"
            or qualification.get("image", {}).get("localImageId") != "sha256:729d7286bba8f3b21d21e619921bf7eae1b312c9a80144648090a1cded397ff8"
            or qualification.get("verification", {}).get("restrictedReview") != "PASS_SCOPED_LOCAL_MODEL_FREE_RELEASE"
            or qualification.get("notEstablished") is None
            or qualification.get("cloudActions") is not False):
        raise PublicationError("app qualification closure no longer matches its local-only accepted identity")
    manifest_path = Path(qualification["bindings"]["productionManifest"]["path"])
    production_manifest = read_json_bound(manifest_path, PRODUCTION_MANIFEST_SHA256, "production package manifest")
    expected_artifacts: list[dict[str, Any]] = []
    for source in SOURCES:
        path = Path(source["path"])
        if path.is_symlink() or not path.is_file():
            raise PublicationError(f"missing or symlinked approved local artifact: {source['role']}")
        actual_sha, actual_size = sha_file(path)
        if (actual_sha, actual_size) != (source["sha256"], source["bytes"]):
            raise PublicationError(f"local source changed from frozen bytes: {source['role']}")
        if source["bucketClass"] == "raw":
            expected_suffix = RAW_SOURCE_MANIFEST_PATHS.get(source["role"])
            manifest_file = selection_manifest.get("files", {}).get(expected_suffix, {})
            if (expected_suffix is None
                    or str(path) != str(COMPATIBLE_SELECTION_MANIFEST_PATH.parent / expected_suffix)
                    or (manifest_file.get("sha256"), manifest_file.get("bytes")) != (actual_sha, actual_size)):
                raise PublicationError(f"compatible selection evidence does not bind exactly one {source['role']}")
        else:
            bundle_name = "hadoopBundle" if source["role"] == "phase6-hadoop-bundle" else "sparkBundle"
            receipt = qualification["bindings"].get(bundle_name)
            if not isinstance(receipt, dict) or (receipt.get("path"), receipt.get("sha256"), receipt.get("bytes")) != (str(path), actual_sha, actual_size):
                raise PublicationError(f"qualification closure does not bind exact {source['role']} bytes")
            if production_manifest.get("sourceCommit") not in (None, "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"):
                raise PublicationError("production package manifest source commit differs from qualified source")
        bucket = buckets[source["bucketClass"]]
        key_prefix = "artifacts/" if source["bucketClass"] == "artifacts" else ""
        key = f"{key_prefix}phase15/campaign-preparation/sha256/{actual_sha}/{Path(source['path']).name}"
        expected_artifacts.append({
            "role": source["role"], "localPath": str(path), "bucketClass": source["bucketClass"],
            "bucket": bucket, "key": key, "uri": f"s3://{bucket}/{key}",
            "sha256": actual_sha, "bytes": actual_size,
        })
    if len(expected_artifacts) != 6 or len({x["key"] for x in expected_artifacts}) != 6:
        raise PublicationError("fixed six-object scope has duplicate or missing keys")
    total = sum(x["bytes"] for x in expected_artifacts)
    if total > TOTAL_BYTES_LIMIT or any(x["bytes"] > OBJECT_BYTES_LIMIT for x in expected_artifacts):
        raise PublicationError("fixed six-object payload exceeds its byte ceiling")
    return buckets, expected_artifacts


def _verify_runtime_sources() -> tuple[dict[str, str], list[dict[str, Any]], dict[str, Any]]:
    """Verify the closed first runtime batch; input pins come from the immutable data manifests."""
    parent = read_json_bound(RUNTIME_PARENT_MANIFEST_PATH, RUNTIME_PARENT_MANIFEST_SHA256,
                             "first runtime parent inventory")
    inventory = read_json_bound(RUNTIME_NINE_INVENTORY_PATH, RUNTIME_NINE_INVENTORY_SHA256,
                                "derived first runtime nine-object inventory")
    if (parent.get("schema") != "scholarchain.runtime-first-publication-data-manifest.v1"
            or parent.get("status") != "PREPARED_EXISTING_BYTES_NOT_AUTHORIZED"
            or parent.get("scope") != {
                "purpose": "Finite first-batch inventory of existing auxiliary captures/sidecars and local runtime archives. No publication or runtime activation is authorized.",
                "candidateObjectCount": 12, "candidateBytes": 642205313, "maxObjectBytes": 231989229,
                "maxReadbackStreamBytes": 642205313, "candidateBucketClasses": {"raw": 3, "artifacts": 9},
                "publicationAction": "NONE", "versionIds": "null until an actual publication receipt exists"}):
        raise PublicationError("first runtime parent inventory status/scope differs from its exact data-only record")
    auxiliary = parent.get("auxiliaryInputManifest")
    if (not isinstance(auxiliary, dict) or auxiliary.get("sourceHead") != "e52ab7b7fa63599c1d4d865f506d2579d74fbe61"
            or auxiliary.get("verifiedSidecarPairs") != ["openalex", "crossref", "orcid"]):
        raise PublicationError("runtime auxiliary inventory does not preserve the exact source/sidecar coverage")
    auxiliary_manifest = read_json_bound(Path(auxiliary.get("path", "")), str(auxiliary.get("sha256", "")),
                                         "canonical auxiliary input manifest")
    if (inventory.get("schema") != "scholarchain.runtime-first-nine-inventory.v1"
            or inventory.get("status") != "PREPARED_LOCAL_DERIVATION_NOT_EXECUTION_AUTHORITY"
            or inventory.get("parentInventory") != {"path": str(RUNTIME_PARENT_MANIFEST_PATH),
                                                       "sha256": RUNTIME_PARENT_MANIFEST_SHA256}
            or inventory.get("versionIdsInvented") is not False
            or inventory.get("actualPublicationStatus") is not None
            or inventory.get("noRepublicationOfCorpusOrEcr") is not True
            or inventory.get("preserveCorpusReceiptSha256") != RUNTIME_CORPUS_RECEIPT_SHA256
            or inventory.get("awsCalls") != 0):
        raise PublicationError("derived runtime inventory provenance/authority fields differ")
    parent_rows = parent.get("candidateObjects")
    rows = inventory.get("candidateObjects")
    excluded = inventory.get("excludedFromThisBatch")
    if not isinstance(parent_rows, list) or len(parent_rows) != 12 or not isinstance(rows, list) or len(rows) != 9 or not isinstance(excluded, list) or len(excluded) != 3:
        raise PublicationError("runtime inventory is not the exact closed 12-to-9 derivation")
    parent_by_path = {row.get("sourcePath"): row for row in parent_rows if isinstance(row, dict)}
    if len(parent_by_path) != 12 or {row.get("sourcePath") for row in excluded if isinstance(row, dict)} != RUNTIME_NINE_EXCLUDED_SOURCE_PATHS:
        raise PublicationError("runtime batch exclusions or parent source paths differ from the exact allowlist")
    if any(parent_by_path.get(row.get("sourcePath")) != row for row in excluded if isinstance(row, dict)):
        raise PublicationError("runtime excluded rows do not exactly match the immutable parent inventory")
    if {row.get("sourcePath") for row in rows if isinstance(row, dict)} | RUNTIME_NINE_EXCLUDED_SOURCE_PATHS != set(parent_by_path):
        raise PublicationError("runtime nine-object selection does not exactly partition the parent inventory")
    aux_sources = auxiliary_manifest.get("sources")
    expected_aux_repo_paths = set(RUNTIME_NINE_ROLE_BY_REPO_PATH) | RUNTIME_AUXILIARY_PROVENANCE_ONLY_REPO_PATHS
    if (not isinstance(aux_sources, list) or {item.get("repoPath") for item in aux_sources if isinstance(item, dict)} != expected_aux_repo_paths):
        raise PublicationError("canonical auxiliary manifest does not have the exact seven source/sidecar provenance bindings")
    aux_by_repo_path = {item.get("repoPath"): item for item in aux_sources if isinstance(item, dict)}
    parent_aux_by_repo_path = {row.get("sourceRepoPath"): row for row in parent_rows
                               if isinstance(row, dict) and row.get("sourceRepoPath") in expected_aux_repo_paths}
    if set(parent_aux_by_repo_path) != expected_aux_repo_paths:
        raise PublicationError("parent inventory does not bind the exact seven auxiliary provenance rows")
    for repo_path, source in aux_by_repo_path.items():
        parent_row = parent_aux_by_repo_path[repo_path]
        if (source.get("head"), source.get("gitBlob"), source.get("taskPath"), source.get("bytes"), source.get("sha256")) != (
                parent_row.get("sourceHead"), parent_row.get("gitBlob"), parent_row.get("sourcePath"),
                parent_row.get("bytes"), parent_row.get("sha256")):
            raise PublicationError("canonical auxiliary provenance differs from its immutable parent row")
    for row in rows:
        repo_path = row.get("sourceRepoPath")
        if repo_path in expected_aux_repo_paths:
            source = aux_by_repo_path[repo_path]
            if (source.get("head"), source.get("gitBlob"), source.get("taskPath"), source.get("bytes"), source.get("sha256")) != (
                    row.get("sourceHead"), row.get("gitBlob"), row.get("sourcePath"), row.get("bytes"), row.get("sha256")):
                raise PublicationError("runtime auxiliary object differs from the exact canonical source/sidecar record")
    buckets = _safe_projection_buckets()
    objects: list[dict[str, Any]] = []
    roles: list[str] = []
    source_paths: set[str] = set()
    keys: set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or parent_by_path.get(row.get("sourcePath")) != row:
            raise PublicationError("runtime source row differs from its actual parent inventory row")
        if (row.get("publicationState") != "LOCAL_BYTES_VERIFIED_NOT_PUBLISHED"
                or row.get("versionId") is not None):
            raise PublicationError("runtime inventory contains a claimed publication or future VersionId")
        if row.get("role") == "auxiliary-input":
            role_class = RUNTIME_NINE_ROLE_BY_REPO_PATH.get(row.get("sourceRepoPath"))
            if row.get("sourceHead") != "e52ab7b7fa63599c1d4d865f506d2579d74fbe61" or not re.fullmatch(r"[0-9a-f]{40}", str(row.get("gitBlob", ""))):
                raise PublicationError("runtime auxiliary source is not bound to the exact preserved host commit/blob")
        elif row.get("role") == "runtime-archive":
            role_class = RUNTIME_NINE_ROLE_BY_RUNTIME_NAME.get(row.get("runtimeManifestPath"))
        else:
            role_class = None
        if role_class is None or row.get("bucketClass") != role_class[1]:
            raise PublicationError("runtime role or bucket class is outside the exact nine-object profile")
        role, bucket_class = role_class
        if roles and RUNTIME_NINE_ROLES[len(roles)] != role:
            raise PublicationError("runtime inventory role order differs from the pinned nine-object profile")
        local = Path(row.get("sourcePath", ""))
        if local.is_symlink() or not local.is_file():
            raise PublicationError(f"runtime source is missing or symlinked: {role}")
        actual_sha, actual_bytes = sha_file(local)
        if (type(row.get("bytes")) is not int or type(row.get("sha256")) is not str
                or not SHA_RE.fullmatch(row["sha256"]) or (actual_sha, actual_bytes) != (row["sha256"], row["bytes"])):
            raise PublicationError(f"runtime source bytes/hash differ from derived inventory: {role}")
        expected_prefix = "artifacts/" if bucket_class == "artifacts" else ""
        expected_key = f"{expected_prefix}phase15/campaign-preparation/sha256/{actual_sha}/{local.name}"
        if row.get("proposedKey") != expected_key:
            raise PublicationError(f"runtime proposed object key differs from content-addressed allowlist: {role}")
        bucket = buckets[bucket_class]
        key = row["proposedKey"]
        if str(local) != row["sourcePath"] or str(local) in source_paths or key in keys:
            raise PublicationError("runtime inventory has a duplicate/ambiguous local path or object key")
        source_paths.add(str(local)); keys.add(key); roles.append(role)
        objects.append({"role": role, "localPath": str(local), "bucketClass": bucket_class,
                        "bucket": bucket, "key": key, "uri": f"s3://{bucket}/{key}",
                        "sha256": actual_sha, "bytes": actual_bytes})
    if tuple(roles) != RUNTIME_NINE_ROLES or len(objects) != 9 or len(keys) != 9:
        raise PublicationError("runtime object count or role closure differs from the exact nine-object profile")
    total = sum(row["bytes"] for row in objects)
    maximum = max(row["bytes"] for row in objects)
    scope = inventory.get("scope")
    preflight = 1 + 3 * len(buckets)
    expected_scope = {"objectCount": len(RUNTIME_NINE_ROLES), "uploadBytes": total,
                      "fullReadbackBytes": 2 * total,
                      "readbackBytesWithOneSentinelPerGet": 2 * total + 2 * len(objects),
                      "maxObjectBytes": maximum,
                      "apiCallsIfExistingSevenPreflightReused": preflight + 3 * len(objects),
                      "putCalls": len(objects), "getCalls": 2 * len(objects), "preflightCalls": preflight}
    if (scope != expected_scope or len(objects) != len(RUNTIME_NINE_ROLES)
            or total != sum(x["bytes"] for x in objects)
            or 2 * total + 2 * len(objects) != expected_scope["readbackBytesWithOneSentinelPerGet"]):
        raise PublicationError("runtime nine-object totals/API/readback bounds differ from the source-derived record")
    return buckets, objects, inventory


def _verify_precluster_fixed_sources() -> tuple[dict[str, str], list[dict[str, Any]], dict[str, Any]]:
    """Rehash only the two fixed precluster objects and their exact provenance records."""
    bootstrap_binding = read_json_bound(PRECLUSTER_BOOTSTRAP_BINDING_PATH,
                                        PRECLUSTER_BOOTSTRAP_BINDING_SHA256,
                                        "clean Git-LF bootstrap materialization receipt")
    expected_binding = {
        "schema": "scholarchain.phase15-bootstrap-clean-git-lf-materialization.v1",
        "status": "LOCAL_SOURCE_BYTES_MATERIALIZED_NOT_PUBLICATION_AUTHORITY",
        "sourceRepository": "C:/s6lc261114",
        "sourceCommit": PRECLUSTER_BOOTSTRAP_SOURCE_COMMIT,
        "sourceGitPath": PRECLUSTER_BOOTSTRAP_SOURCE_PATH,
        "materializedPath": str(PRECLUSTER_BOOTSTRAP_PATH),
        "bytes": PRECLUSTER_BOOTSTRAP_BYTES,
        "sha256": PRECLUSTER_BOOTSTRAP_SHA256,
        "lineEndings": "LF only from exact committed Git blob",
        "gitObjectRead": "git show commit:path; no checkout/source edit",
    }
    if bootstrap_binding != expected_binding:
        raise PublicationError("bootstrap source materialization receipt differs from the exact committed Git-LF binding")
    archive_manifest = read_json_bound(PRECLUSTER_CODE_ROOT_MANIFEST_PATH,
                                       PRECLUSTER_CODE_ROOT_MANIFEST_SHA256,
                                       "qualified code-root source-provenance manifest")
    new_archive = archive_manifest.get("newArchive")
    if (archive_manifest.get("schema") != "qualified-runtime-source-archive.v1"
            or archive_manifest.get("status") != "DETERMINISTIC_SOURCE_PROVENANCE_REPACK_NOT_RUNTIME_QUALIFICATION"
            or archive_manifest.get("qualifiedSource") != {
                "repository": "C:\\scnq-20261125-04\\source",
                "commit": PRECLUSTER_CODE_ROOT_SOURCE_COMMIT,
                "tree": PRECLUSTER_CODE_ROOT_SOURCE_TREE}
            or not isinstance(new_archive, dict)
            or (new_archive.get("path"), new_archive.get("bytes"), new_archive.get("sha256"),
                new_archive.get("memberCount")) != (
                str(PRECLUSTER_CODE_ROOT_PATH), PRECLUSTER_CODE_ROOT_BYTES,
                PRECLUSTER_CODE_ROOT_SHA256, 6)
            or not isinstance(new_archive.get("members"), list)
            or len(new_archive["members"]) != 6):
        raise PublicationError("qualified code-root manifest differs from the exact archive/source-provenance pins")
    buckets = _safe_projection_buckets()
    source_specs = (
        ("emr-bootstrap-script", PRECLUSTER_BOOTSTRAP_PATH, PRECLUSTER_BOOTSTRAP_BYTES,
         PRECLUSTER_BOOTSTRAP_SHA256),
        ("qualified-runtime-code-root-zip", PRECLUSTER_CODE_ROOT_PATH, PRECLUSTER_CODE_ROOT_BYTES,
         PRECLUSTER_CODE_ROOT_SHA256),
    )
    objects = []
    for role, local, expected_bytes, expected_sha in source_specs:
        if local.is_symlink() or not local.is_file():
            raise PublicationError(f"precluster fixed source is missing or symlinked: {role}")
        actual_sha, actual_bytes = sha_file(local)
        if (actual_sha, actual_bytes) != (expected_sha, expected_bytes):
            raise PublicationError(f"precluster fixed source bytes/hash differ from the reviewed pin: {role}")
        bucket_class = "artifacts"
        key = f"artifacts/phase15/campaign-preparation/sha256/{actual_sha}/{local.name}"
        objects.append({"role": role, "localPath": str(local), "bucketClass": bucket_class,
                        "bucket": buckets[bucket_class], "key": key,
                        "uri": f"s3://{buckets[bucket_class]}/{key}",
                        "sha256": actual_sha, "bytes": actual_bytes})
    if tuple(obj["role"] for obj in objects) != PRECLUSTER_FIXED_ROLES:
        raise PublicationError("precluster fixed object role set/order differs from the exact two-role profile")
    evidence = {"bootstrapBindingPath": str(PRECLUSTER_BOOTSTRAP_BINDING_PATH),
                "bootstrapBindingSha256": PRECLUSTER_BOOTSTRAP_BINDING_SHA256,
                "bootstrapSourceCommit": PRECLUSTER_BOOTSTRAP_SOURCE_COMMIT,
                "bootstrapSourceGitPath": PRECLUSTER_BOOTSTRAP_SOURCE_PATH,
                "codeRootManifestPath": str(PRECLUSTER_CODE_ROOT_MANIFEST_PATH),
                "codeRootManifestSha256": PRECLUSTER_CODE_ROOT_MANIFEST_SHA256,
                "codeRootSourceCommit": PRECLUSTER_CODE_ROOT_SOURCE_COMMIT,
                "codeRootSourceTree": PRECLUSTER_CODE_ROOT_SOURCE_TREE,
                "codeRootClaimLimit": "source provenance only; not runtime qualification"}
    return buckets, objects, evidence


def _load_runtime_ops_prefix_binding() -> tuple[dict[str, Any], str]:
    """Load the coordinator's fixed planned prefix; this grants no publication authority."""
    path = RUNTIME_OPS_PREFIX_BINDING_PATH
    if path.is_symlink() or path.resolve() != path.absolute() or not path.is_file():
        raise PublicationError("fixed runtime ops profile lacks the planned-prefix record")
    sha, size = sha_file(path)
    if sha != RUNTIME_OPS_PREFIX_BINDING_SHA256 or size > 65536:
        raise PublicationError("fixed runtime ops planned-prefix record differs from its pinned receipt")
    binding = read_json_bound(path, RUNTIME_OPS_PREFIX_BINDING_SHA256, "fixed planned operational prefix")
    expected_keys = {"schema", "status", "recordedUtc", "account", "region", "bucket", "runtimePrefix",
                     "bootstrapRunId", "laterRunId", "scope", "clusterId", "savedPlanSha256",
                     "awsCalls", "terraformApplyAuthorized"}
    if set(binding) != expected_keys:
        raise PublicationError("planned operational-prefix record fields differ from the exact supported shape")
    bucket = f"scholarchain-course-artifacts-{ACCOUNT}"
    if (binding.get("schema") != "scholarchain.phase15-planned-operational-prefix.v1"
            or binding.get("status") != "PLANNED_NOT_PUBLISHED_NOT_EXECUTION_AUTHORITY"
            or binding.get("account") != ACCOUNT or binding.get("region") != REGION
            or binding.get("bucket") != bucket or binding.get("awsCalls") != 0
            or binding.get("terraformApplyAuthorized") is not False
            or binding.get("clusterId") is not None or binding.get("savedPlanSha256") is not None):
        raise PublicationError("planned operational-prefix record identity or authority status differs")
    prefix = binding.get("runtimePrefix")
    expected_prefix = f"s3://{bucket}/artifacts/phase15/native-ab-20261126-01/operational"
    if prefix != expected_prefix:
        raise PublicationError("planned operational prefix differs from the exact fixed profile")
    for field in ("bootstrapRunId", "laterRunId"):
        run_id = binding.get(field)
        if not isinstance(run_id, str) or not re.fullmatch(
                r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", run_id):
            raise PublicationError(f"planned operational {field} is not a valid lowercase UUIDv4")
    return binding, sha


RUNTIME_MANIFEST_HASH_FIELDS = (
    "bundleSha256", "configSha256", "inputManifestSha256", "sourceManifestSha256",
    "resolutionSha256", "policySha256", "buildManifestSha256", "codeRootSha256",
)
RUNTIME_MANIFEST_ARTIFACT_NAMES = {
    "runtimeJdk": "OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz",
    "runtimeSpark": "custom-spark-3.5.7-scala2.13-yarn.tgz",
    "runtimeYarn": "spark-yarn-jars-3.5.7-scala2.13.zip",
    "runtimeCodeRoot": "runtime-code-root.zip",
}
RUNTIME_MANIFEST_ARTIFACT_PATHS = {
    "runtimeJdk": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz",
    "runtimeSpark": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz",
    "runtimeYarn": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip",
    "runtimeCodeRoot": "experiments/phase6/ohio-candidate-20261112/runtime-code-root.zip",
}
RUNTIME_PACKAGE_ROLES = ("stageManifest", "stageTool", "evidenceExporter", "submitWrapper")



def load_current_bootstrap_archive_refs() -> dict[str, dict[str, Any]]:
    """Bind all four runtime archive refs to the exact successful, readback-verified receipts."""
    expected_receipts = (
        (RUNTIME_NINE_RECEIPT_PATH, RUNTIME_NINE_RECEIPT_SHA256,
         set(RUNTIME_NINE_ROLES), {"runtime-spark-yarn", "runtime-yarn-jars", "runtime-jdk"}),
        (PRECLUSTER_RECEIPT_PATH, PRECLUSTER_RECEIPT_SHA256,
         {"emr-bootstrap-script", "qualified-runtime-code-root-zip"},
         {"qualified-runtime-code-root-zip"}),
    )
    refs: dict[str, dict[str, Any]] = {}
    for path, digest, expected_roles, roles in expected_receipts:
        receipt = read_json_bound(path, digest, "pinned runtime publication receipt")
        if (receipt.get("schema") != RUNTIME_BATCH_RECEIPT_SCHEMA
                or receipt.get("status") != "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN"
                or receipt.get("account") != ACCOUNT or receipt.get("region") != REGION
                or receipt.get("profile") != PROFILE or not isinstance(receipt.get("objects"), list)):
            raise PublicationError("runtime archive receipt is not a completed readback-verified receipt")
        actual: dict[str, dict[str, Any]] = {}
        for row in receipt["objects"]:
            if not isinstance(row, dict) or row.get("role") in actual:
                raise PublicationError("runtime archive receipt has malformed or duplicate roles")
            role = row["role"]
            actual[role] = row
        if set(actual) != expected_roles or not roles.issubset(actual):
            raise PublicationError("runtime archive receipt role set differs from the exact published batch")
        for role in roles:
            row = actual[role]
            if (row.get("putStatus") != "SUCCEEDED" or row.get("readbackStatus") != "PASS"
                    or row.get("sha256") != row.get("readbackSha256")
                    or row.get("bytes") != row.get("readbackBytes")
                    or row.get("uri") is None or row.get("versionId") != row.get("currentVersionId")
                    or row.get("sha256") != row.get("currentSha256")
                    or row.get("bytes") != row.get("currentBytes")):
                raise PublicationError(f"runtime archive receipt ref failed exact readback binding: {role}")
            refs[role] = {"uri": row["uri"], "versionId": row["versionId"],
                          "sha256": row["sha256"], "bytes": row["bytes"]}
    return refs



def validate_bootstrap_metadata_pair(runtime_manifest: dict[str, Any], stage_manifest: dict[str, Any],
                                     planned_prefix: dict[str, Any], archive_refs: dict[str, dict[str, Any]],
                                     package_refs: dict[str, dict[str, Any]] | None = None,
                                     native_receipt_rows: dict[str, dict[str, Any]] | None = None,
                                     native_config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Validate only the direct Ohio bootstrap consumer's finite manifest contract."""
    if not isinstance(runtime_manifest, dict) or not isinstance(stage_manifest, dict):
        raise PublicationError("runtime and stage metadata must be JSON objects")
    bucket = f"scholarchain-course-artifacts-{ACCOUNT}"
    prefix = planned_prefix.get("runtimePrefix")
    if (planned_prefix.get("status") != "PLANNED_NOT_PUBLISHED_NOT_EXECUTION_AUTHORITY"
            or planned_prefix.get("account") != ACCOUNT or planned_prefix.get("region") != REGION
            or planned_prefix.get("bucket") != bucket):
        raise PublicationError("bootstrap metadata planned-prefix identity is not the fixed Ohio binding")
    if (runtime_manifest.get("sealedDeploymentManifest") is not True
            or runtime_manifest.get("account") != ACCOUNT or runtime_manifest.get("region") != REGION
            or runtime_manifest.get("bucket") != bucket or runtime_manifest.get("runtimePrefix") != prefix):
        raise PublicationError("runtime manifest is not sealed to the exact planned Ohio prefix")
    if "phase6ExecutionContract" in runtime_manifest and runtime_manifest.get("phase6ExecutionContract") != "scholarchain.phase6-stage-submit-export.v10":
        raise PublicationError("runtime manifest has an unsupported Phase6 execution contract")
    native = runtime_manifest.get("phase6ExecutionContract") == "scholarchain.phase6-stage-submit-export.v10"
    hash_fields = ("bundleSha256", "configSha256", "inputManifestSha256", "policySha256",
                   "buildFileSha256", "codeRootSha256", "codeSourceTreeSha256") if native else RUNTIME_MANIFEST_HASH_FIELDS
    for field in hash_fields:
        value = runtime_manifest.get(field)
        if not isinstance(value, str) or not SHA_RE.fullmatch(value):
            raise PublicationError(f"runtime manifest is missing an exact SHA-256: {field}")
    if native:
        if (any(field in runtime_manifest for field in ("resolutionSha256", "sourceManifestSha256", "buildManifestSha256"))
                or runtime_manifest.get("runtimeDerivedHashes") != ["sourceHash", "resolutionHash"]
                or runtime_manifest.get("codeSourceTreeSha256") != "395f6bfb0e93c8d7e70e201ef10a5da821613269009b4d441aee443dc7d4b6a8"):
            raise PublicationError("native v10 runtime manifest derived-hash contract differs from the maintained producer")
        if native_receipt_rows is None or set(native_receipt_rows) != {"inputManifest", "sparkConfigTemplate", "policyFile", "buildFile", "bootstrapScript"}:
            raise PublicationError("native v10 runtime manifest lacks its exact preplan and bootstrap receipt rows")
        expected_native = {
            "configSha256": native_receipt_rows["sparkConfigTemplate"].get("sha256"),
            "inputManifestSha256": native_receipt_rows["inputManifest"].get("sha256"),
            "policySha256": native_receipt_rows["policyFile"].get("sha256"),
            "buildFileSha256": native_receipt_rows["buildFile"].get("sha256"),
            "bundleSha256": "f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf",
        }
        corpus = read_json_bound(PHASE6_CORPUS_PUBLICATION_RECEIPT_PATH,
                                 PHASE6_CORPUS_PUBLICATION_RECEIPT_SHA256,
                                 "qualified corpus publication receipt")
        corpus_rows = corpus.get("objects")
        corpus_matches = [row for row in corpus_rows if isinstance(row, dict) and row.get("role") == "phase6-spark-bundle"] if isinstance(corpus_rows, list) else []
        if (corpus.get("schema") != "scholarchain.phase15-campaign-artifact-publication-receipt.v1"
                or corpus.get("status") != "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN"
                or len(corpus_matches) != 1
                or any(corpus_matches[0].get(key) != value for key, value in {
                    "sha256": PHASE6_CORPUS_SPARK_BUNDLE_SHA256, "bytes": PHASE6_CORPUS_SPARK_BUNDLE_BYTES,
                    "readbackSha256": PHASE6_CORPUS_SPARK_BUNDLE_SHA256, "readbackBytes": PHASE6_CORPUS_SPARK_BUNDLE_BYTES,
                    "currentSha256": PHASE6_CORPUS_SPARK_BUNDLE_SHA256, "currentBytes": PHASE6_CORPUS_SPARK_BUNDLE_BYTES,
                    "uri": "s3://scholarchain-course-artifacts-001531385091/artifacts/phase15/campaign-preparation/sha256/f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf/spark-bundle.jar",
                }.items())):
            raise PublicationError("native v10 corpus Spark bundle no longer matches its exact publication receipt")
        if any(runtime_manifest.get(key) != value for key, value in expected_native.items()):
            raise PublicationError("native v10 runtime hash fields differ from exact preplan/corpus receipts")
        bootstrap_ref = runtime_manifest.get("bootstrapScript")
        bootstrap_row = native_receipt_rows["bootstrapScript"]
        expected_bootstrap_uri=(prefix.rstrip("/")+"/sha256/"+PHASE6_BOOTSTRAP_SCRIPT_SHA256+
                                "/bootstrap_publication_complete.sh")
        if (not isinstance(bootstrap_ref, dict) or set(bootstrap_ref) != {"uri", "versionId", "sha256", "bytes"}
                or any(bootstrap_ref.get(key) != bootstrap_row.get(key) for key in ("uri", "versionId", "sha256", "bytes"))
                or bootstrap_row.get("uri") != expected_bootstrap_uri
                or bootstrap_row.get("sha256") != "1b024412e98527091e25ece52940633ac522f2a9d7c3de9ce3ed2a2baa0388ba"
                or bootstrap_row.get("bytes") != 18_055):
            raise PublicationError("native v10 bootstrap script reference differs from its exact fixed-source receipt")
        if (native_config is None
                or native_config.get("selectedQueries") != []
                or native_config.get("sourceHash") != "unavailable"
                or native_config.get("resolutionHash") != "unavailable"
                or native_config.get("policyHash") != runtime_manifest.get("policySha256")
                or native_config.get("codeHash") != runtime_manifest.get("codeSourceTreeSha256")
                or native_config.get("buildHash") != runtime_manifest.get("buildFileSha256")
                or runtime_manifest.get("codeRootSha256") != "fd369b68ae0073e1250d0a484e0d5f8c4127b026483b243e0e9651f669b4066d"
                or runtime_manifest.get("applicationSourceCommit") != PHASE6_APP_SOURCE_COMMIT
                or runtime_manifest.get("candidateSha256") != PHASE6_APP_CANDIDATE_SHA256):
            raise PublicationError("native v10 runtime/config aliases differ from their exact source/receipt hashes")
    options = runtime_manifest.get("javaModuleOptions")
    if not isinstance(options, list) or not options or any(not isinstance(x, str) or not x for x in options):
        raise PublicationError("runtime manifest Java module options must be a nonempty string list")
    artifacts = runtime_manifest.get("artifacts")
    if not isinstance(artifacts, list) or len(artifacts) != 4 or any(not isinstance(x, dict) for x in artifacts):
        raise PublicationError("runtime manifest must contain exactly the four maintained archive roles")
    by_name: dict[str, dict[str, Any]] = {}
    expected_ref_roles = {RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeJdk"]: "runtime-jdk",
                          RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeSpark"]: "runtime-spark-yarn",
                          RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeYarn"]: "runtime-yarn-jars",
                          RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeCodeRoot"]: "qualified-runtime-code-root-zip"}
    code_root_path=RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeCodeRoot"]
    allowed_artifact_paths=set(RUNTIME_MANIFEST_ARTIFACT_PATHS.values())
    if set(archive_refs) != set(expected_ref_roles.values()):
        raise PublicationError("runtime archive bindings must contain exactly the four receipt-backed roles")
    for row in artifacts:
        artifact_path=row.get("path")
        name = Path(str(artifact_path)).name
        if artifact_path not in allowed_artifact_paths or name in by_name:
            raise PublicationError("runtime manifest artifact path is outside the four-role allowlist")
        uri, version, digest = row.get("uri"), row.get("versionId"), row.get("sha256")
        size = row.get("bytes")
        if (not isinstance(uri, str) or not uri.startswith("s3://") or not isinstance(version, str)
                or not version or version == "null" or not isinstance(digest, str) or not SHA_RE.fullmatch(digest)
                or not isinstance(size, int) or isinstance(size, bool) or size <= 0):
            raise PublicationError("runtime manifest archive ref lacks URI, immutable VersionId, hash, or size")
        expected_ref = archive_refs[expected_ref_roles[artifact_path]]
        if any(row.get(field) != expected_ref.get(field) for field in ("uri", "versionId", "sha256", "bytes")):
            raise PublicationError(f"runtime manifest artifact differs from pinned actual receipt: {name}")
        by_name[name] = row
    if set(row.get("path") for row in artifacts) != allowed_artifact_paths:
        raise PublicationError("runtime manifest archive roles are incomplete")
    if runtime_manifest.get("jdkRelease") != "17.0.20.1+1":
        raise PublicationError("runtime manifest JDK release differs from the direct bootstrap contract")
    if runtime_manifest.get("jdkSha256") != by_name[RUNTIME_MANIFEST_ARTIFACT_NAMES["runtimeJdk"]].get("sha256"):
        raise PublicationError("runtime manifest JDK top-level hash differs from its artifact ref")
    if runtime_manifest.get("customSparkArchiveSha256") != by_name[RUNTIME_MANIFEST_ARTIFACT_NAMES["runtimeSpark"]].get("sha256"):
        raise PublicationError("runtime manifest Spark top-level hash differs from its artifact ref")
    yarn = by_name[RUNTIME_MANIFEST_ARTIFACT_NAMES["runtimeYarn"]]
    if (runtime_manifest.get("yarnArchiveSha256") != yarn.get("sha256") or yarn.get("jarRoot") is not True
            or yarn.get("format") != "zip" or not isinstance(yarn.get("jarCount"), int)):
        raise PublicationError("runtime manifest YARN archive metadata differs from the direct bootstrap contract")
    code_root = by_name[Path(code_root_path).name]
    if (code_root.get("kind") != "file" or code_root.get("sha256") != PRECLUSTER_CODE_ROOT_SHA256
            or code_root.get("bytes") != PRECLUSTER_CODE_ROOT_BYTES
            or runtime_manifest.get("codeRootSha256") != code_root.get("sha256")):
        raise PublicationError("runtime manifest code-root ref differs from the qualified exact archive")
    package = runtime_manifest.get("phase6OperationalPackage")
    if not isinstance(package, dict) or set(package) != set(RUNTIME_PACKAGE_ROLES):
        raise PublicationError("runtime manifest operational package roles differ from the direct consumer")
    static_package = {
        "stageTool": (RUNTIME_OPS_TOOLS[0]["sha256"], "stage_hdfs_bundle.py"),
        "evidenceExporter": (RUNTIME_OPS_TOOLS[1]["sha256"], "export_hdfs_evidence.py"),
        "submitWrapper": (RUNTIME_OPS_TOOLS[2]["sha256"], "submit_yarn_smoke_with_evidence.sh"),
    }
    package_refs = package_refs or {}
    for role in RUNTIME_PACKAGE_ROLES:
        row = package[role]
        if not isinstance(row, dict):
            raise PublicationError(f"runtime manifest operational role is not an object: {role}")
        uri, version, digest = row.get("uri"), row.get("versionId"), row.get("sha256")
        if (not isinstance(uri, str) or not uri.startswith(prefix.rstrip("/") + "/")
                or not isinstance(version, str) or not version or version == "null"
                or not isinstance(digest, str) or not SHA_RE.fullmatch(digest)):
            raise PublicationError(f"runtime manifest operational ref is not a version-bound planned-prefix object: {role}")
        key = uri.removeprefix(f"s3://{bucket}/")
        if key.startswith("s3://") or "/../" in f"/{key}/" or "\\" in key:
            raise PublicationError(f"runtime manifest operational URI is malformed: {role}")
        expected_sha, expected_name = static_package.get(role, (digest, "phase6-stage-manifest.json"))
        expected_key = f"{prefix.removeprefix(f's3://{bucket}/')}/sha256/{expected_sha}/{expected_name}"
        receipt_ref = package_refs.get(role)
        if (digest != expected_sha or key != expected_key or not isinstance(receipt_ref, dict)
                or any(row.get(field) != receipt_ref.get(field) for field in ("uri", "versionId", "sha256"))):
            raise PublicationError(f"runtime manifest operational object is outside its exact content-addressed receipt role: {role}")
    if (stage_manifest.get("account") != ACCOUNT or stage_manifest.get("region") != REGION
            or stage_manifest.get("bucket") != bucket or stage_manifest.get("runtimePrefix") != prefix
            or stage_manifest.get("runId") != planned_prefix.get("bootstrapRunId")
            or not isinstance(stage_manifest.get("hdfsRoot"), str) or not stage_manifest["hdfsRoot"]
            or not isinstance(stage_manifest.get("objects"), list) or not stage_manifest["objects"]):
        raise PublicationError("stage manifest does not match the planned bootstrap run and runtime prefix")
    return {"status": "CONSUMER_SHAPE_VALIDATED_NOT_SEALED_OR_PUBLISHED", "artifactCount": 4,
            "operationalRoleCount": 4, "stageObjectCount": len(stage_manifest["objects"]),
            "runtimePrefix": prefix, "runId": planned_prefix["bootstrapRunId"]}


def _verify_runtime_ops_tool_sources() -> tuple[dict[str, str], list[dict[str, Any]], dict[str, Any]]:
    """Verify only the three committed static bootstrap package tools in this fixed round."""
    prefix_binding, prefix_sha = _load_runtime_ops_prefix_binding()
    archive_refs = load_current_bootstrap_archive_refs()
    buckets = _safe_projection_buckets()
    if buckets["artifacts"] != prefix_binding["bucket"]:
        raise PublicationError("fixed runtime ops prefix bucket differs from the approved account projection")
    runtime_prefix = prefix_binding["runtimePrefix"]
    prefix_key = runtime_prefix.removeprefix(f"s3://{buckets['artifacts']}/").rstrip("/")
    objects: list[dict[str, Any]] = []
    evidence_rows = []
    seen_keys: set[str] = set()
    for spec in RUNTIME_OPS_TOOLS:
        binding = read_json_bound(spec["bindingPath"], spec["bindingSha256"],
                                  f"committed source materialization for {spec['role']}")
        expected_binding = {
            "schema": "scholarchain.phase15-clean-git-source-materialization.v1",
            "status": "LOCAL_GIT_LF_MATERIALIZATION_NOT_PUBLICATION_AUTHORITY",
            "sourceCommit": RUNTIME_OPS_TOOLS_SOURCE_COMMIT,
            "sourceGitPath": spec["repoPath"],
            "materializedPath": str(spec["localPath"]),
            "bytes": spec["bytes"], "sha256": spec["sha256"],
            "lineEndings": "Git object bytes",
        }
        if binding != expected_binding:
            raise PublicationError(f"source materialization binding differs for fixed role {spec['role']}")
        local = spec["localPath"]
        if local.is_symlink() or not local.is_file():
            raise PublicationError(f"fixed runtime ops source is missing or symlinked: {spec['role']}")
        actual_sha, actual_bytes = sha_file(local)
        if (actual_sha, actual_bytes) != (spec["sha256"], spec["bytes"]):
            raise PublicationError(f"fixed runtime ops source differs from its committed Git object: {spec['role']}")
        bucket = buckets["artifacts"]
        key = f"{prefix_key}/sha256/{actual_sha}/{local.name}"
        if not key.startswith(prefix_key + "/") or key in seen_keys:
            raise PublicationError("runtime ops content-addressed key is outside its exact profile")
        seen_keys.add(key)
        objects.append({"role": spec["role"], "localPath": str(local), "bucketClass": "artifacts",
                        "bucket": bucket, "key": key, "uri": f"s3://{bucket}/{key}",
                        "sha256": actual_sha, "bytes": actual_bytes})
        evidence_rows.append({"role": spec["role"], "sourceCommit": RUNTIME_OPS_TOOLS_SOURCE_COMMIT,
                              "sourceGitPath": spec["repoPath"], "sha256": actual_sha,
                              "bytes": actual_bytes, "bindingPath": str(spec["bindingPath"]),
                              "bindingSha256": spec["bindingSha256"]})
    if tuple(item["role"] for item in objects) != ("stageTool", "evidenceExporter", "submitWrapper"):
        raise PublicationError("fixed runtime ops tool role set/order differs from the maintained contract")
    return buckets, objects, {"sourceCommit": RUNTIME_OPS_TOOLS_SOURCE_COMMIT,
                              "runtimePrefix": runtime_prefix,
                              "runtimePrefixBindingPath": str(RUNTIME_OPS_PREFIX_BINDING_PATH),
                              "runtimePrefixBindingSha256": prefix_sha,
                              "plannedRuntimeRunId": prefix_binding["bootstrapRunId"],
                              "laterRuntimeRunId": prefix_binding["laterRunId"],
                              "archiveReceiptBindings": {
                                  "runtimeNine": {"path": str(RUNTIME_NINE_RECEIPT_PATH), "sha256": RUNTIME_NINE_RECEIPT_SHA256,
                                                  "roles": {role: archive_refs[role] for role in ("runtime-spark-yarn", "runtime-yarn-jars", "runtime-jdk")}},
                                  "precluster": {"path": str(PRECLUSTER_RECEIPT_PATH), "sha256": PRECLUSTER_RECEIPT_SHA256,
                                                 "roles": {"qualified-runtime-code-root-zip": archive_refs["qualified-runtime-code-root-zip"]}},
                              },
                              "objects": evidence_rows,
                              "excludedRoles": ["stageManifest", "phase4helper", "phase4stager"],
                              "excludedReason": "these are generated or post-apply documents/tools and are not in this exact static source round"}


def _execution_context_bindings() -> dict[str, Any]:
    read_json_bound(SDK_POINTER_PATH, SDK_POINTER_SHA256, "existing SDK resolver pointer")
    deps_manifest = read_json_bound(DEPS_MANIFEST_PATH, DEPS_MANIFEST_SHA256, "existing isolated SDK dependency manifest")
    crt_proof = read_json_bound(CRT_IMPORT_PATH, CRT_IMPORT_SHA256, "existing CRT import proof")
    if ((crt_proof.get("boto3Version"), crt_proof.get("botocoreVersion"), crt_proof.get("awscrtVersion"))
            != ("1.43.36", "1.43.36", "0.32.2")
            or crt_proof.get("clientCreated") is not False
            or crt_proof.get("credentialProviderInstantiated") is not False):
        raise PublicationError("existing SDK import proof differs from the approved no-client/no-credential-provider proof")
    if (deps_manifest.get("version") != "0.32.2"
            or deps_manifest.get("wheelSha256") != "8d731edda20dce5afc15a04731d91136a31779a244672d1f0a292a8b04aa0fd3"
            or not isinstance(deps_manifest.get("files"), list) or len(deps_manifest["files"]) != 32):
        raise PublicationError("isolated dependency manifest differs from the previously reviewed CRT wheel inventory")
    observed_files = 0
    for row in deps_manifest["files"]:
        rel = row.get("path") if isinstance(row, dict) else None
        if not isinstance(rel, str) or Path(rel).is_absolute() or ".." in Path(rel).parts or "\\" in rel:
            raise PublicationError("isolated dependency manifest contains an unsafe relative file path")
        path = ISOLATED_DEPS_ROOT / rel
        if path.is_symlink() or not path.is_file():
            raise PublicationError(f"isolated dependency file is missing or symlinked: {rel}")
        actual_sha, actual_size = sha_file(path)
        if (actual_sha, actual_size) != (row.get("sha256"), row.get("bytes")):
            raise PublicationError(f"isolated dependency file changed: {rel}")
        observed_files += 1
    if observed_files != 32:
        raise PublicationError("isolated CRT dependency inventory is incomplete")
    expected_crt = str(ISOLATED_DEPS_ROOT / "awscrt" / "__init__.py")
    if crt_proof.get("awscrtModulePath") != expected_crt or crt_proof.get("moduleUnderIsolatedDeps") is not True:
        raise PublicationError("actual CRT import proof does not point to the task-owned isolated dependency copy")
    for path, expected in ((CAPTURE_HELPER_PATH, CAPTURE_HELPER_SHA256), (PYTHON_PATH, PYTHON_SHA256),
                           (BOUNDED_RUNNER_PATH, BOUNDED_RUNNER_SHA256), (WINDOWS_CONTEXT_PATH, WINDOWS_CONTEXT_SHA256)):
        if path.is_symlink() or sha_file(path)[0] != expected:
            raise PublicationError(f"existing execution dependency changed: {path.name}")
    return {
        "credentialResolution": "reuse existing boto3.Session(profile_name, region_name) and the already qualified Windows context launcher; no credential_process or second auth resolver",
        "resolverPointer": {"path": str(SDK_POINTER_PATH), "sha256": SDK_POINTER_SHA256},
        "captureHelper": {"path": str(CAPTURE_HELPER_PATH), "sha256": CAPTURE_HELPER_SHA256},
        "boundedParent": {"path": str(BOUNDED_RUNNER_PATH), "sha256": BOUNDED_RUNNER_SHA256,
                          "requiresJobObjectKillOnClose": True, "outerSeconds": MAX_ELAPSED_SECONDS + 60},
        "windowsRuntimeContext": {"path": str(WINDOWS_CONTEXT_PATH), "sha256": WINDOWS_CONTEXT_SHA256},
        "python": {"path": str(PYTHON_PATH), "sha256": PYTHON_SHA256},
        "isolatedDepsRoot": str(ISOLATED_DEPS_ROOT),
        "depsManifest": {"path": str(DEPS_MANIFEST_PATH), "sha256": DEPS_MANIFEST_SHA256,
                         "verifiedInstalledFiles": observed_files,
                         "manifestOriginalInstalledRootIsHistorical": True},
        "crtImportProof": {"path": str(CRT_IMPORT_PATH), "sha256": CRT_IMPORT_SHA256},
        "versions": {"boto3": "1.43.36", "botocore": "1.43.36", "awscrt": "0.32.2"},
        "runtimeModulePins": {name: {"path": str(path), "sha256": digest} for name, (path, digest) in SDK_MODULE_PINS.items()},
        "usesUserHomeProfile": True,
        "requiresExistingNativeWindowsContext": True,
    }


def _verify_runtime_sdk(boto3: Any, botocore: Any, awscrt: Any) -> None:
    import boto3.session
    import botocore.session
    import botocore.credentials
    import botocore.tokens
    if (boto3.__version__, botocore.__version__, awscrt.__version__) != ("1.43.36", "1.43.36", "0.32.2"):
        raise PublicationError("AWS SDK package versions differ from the reviewed task-owned context")
    modules = {"boto3": boto3, "boto3.session": boto3.session,
               "botocore": botocore, "botocore.session": botocore.session,
               "botocore.credentials": botocore.credentials, "botocore.tokens": botocore.tokens}
    for name, module in modules.items():
        expected_path, expected_sha = SDK_MODULE_PINS[name]
        module_path = Path(module.__file__).resolve()
        actual_sha, _ = sha_file(module_path)
        if (module_path != expected_path.resolve() or actual_sha != expected_sha):
            raise PublicationError(f"AWS SDK module differs from the reviewed runtime binding: {name}")
    crt_path = Path(awscrt.__file__).resolve()
    if ISOLATED_DEPS_ROOT.resolve() not in crt_path.parents:
        raise PublicationError("awscrt did not load from the exact isolated dependency root")
    if Path(sys.executable).resolve() != PYTHON_PATH.resolve():
        raise PublicationError("runtime Python executable differs from the reviewed path")


def _load_pinned_sdk() -> tuple[Any, Any, Any, Any]:
    """Load only after the exact local request and decision have passed."""
    _execution_context_bindings()
    isolated = str(ISOLATED_DEPS_ROOT.resolve())
    if isolated in sys.path:
        sys.path.remove(isolated)
    sys.path.insert(0, isolated)
    import boto3
    import botocore
    import awscrt
    from botocore.config import Config
    _verify_runtime_sdk(boto3, botocore, awscrt)
    return boto3, botocore, awscrt, Config


def build_scope() -> dict[str, Any]:
    buckets, objects = _verify_source_evidence()
    total = sum(x["bytes"] for x in objects)
    execution_context = _execution_context_bindings()
    return {
        "schema": "scholarchain.phase15-campaign-artifact-publication.v1",
        "status": "PREPARED_NOT_AUTHORIZED",
        "account": ACCOUNT, "region": REGION, "profile": PROFILE,
        "sourceEvidence": {
            "safePostStatePath": str(SAFE_STATE_PATH), "safePostStateSha256": SAFE_STATE_SHA256,
            "compatibleSelectionManifestPath": str(COMPATIBLE_SELECTION_MANIFEST_PATH),
            "compatibleSelectionManifestSha256": COMPATIBLE_SELECTION_MANIFEST_SHA256,
            "sourcePrefixReceiptPath": str(SOURCE_PREFIX_RECEIPT_PATH),
            "sourcePrefixReceiptSha256": SOURCE_PREFIX_RECEIPT_SHA256,
            "qualificationClosurePath": str(QUALIFICATION_PATH), "qualificationClosureSha256": QUALIFICATION_SHA256,
            "productionManifestSha256": PRODUCTION_MANIFEST_SHA256,
        },
        "executionContext": execution_context,
        "kmsKeyArn": S3_KMS_ARN,
        "objects": objects,
        "limits": {
            "maxObjects": 6, "maxObjectBytes": OBJECT_BYTES_LIMIT, "maxTotalBytes": TOTAL_BYTES_LIMIT,
            "exactPutCalls": 6, "exactVersionGetCalls": 6, "currentObjectGetCalls": 6,
            "bucketVersioningCalls": 2, "bucketEncryptionCalls": 2, "bucketLifecycleCalls": 2,
            "stsCalls": 1, "maxTotalAwsApiCalls": MAX_API_CALLS, "maxRetries": 0,
            "maxElapsedSeconds": MAX_ELAPSED_SECONDS, "maxUploadBytes": total,
            "maxReadbackBytes": 2 * total + 2 * len(objects) * READBACK_SENTINEL_BYTES_PER_GET,
            "readbackEofSentinelBytesPerGet": READBACK_SENTINEL_BYTES_PER_GET,
            "s3KmsRequestPlanningCount": 18,
            "s3KmsPlanningCountIsMeasuredOrHardApiCap": False,
        },
        "seal": {
            "statusAfterPublication": "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN",
            "publisherMutatesBucketPolicy": False,
            "requiredBeforeHdfsOrEmrUse": True,
            "policyObjectResources": {
                bucket_class: sorted(f"arn:aws:s3:::{bucket}/{x['key']}" for x in objects if x["bucketClass"] == bucket_class)
                for bucket_class, bucket in buckets.items()
            },
            "requiredActions": SSE_MUTATION_ACTIONS,
            "denialPrincipal": "*",
            "requiredSid": "DenyMutationOfPhase15CampaignArtifacts",
            "freezeOperatorArn": FREEZE_OPERATOR_ARN,
            "requiredBucketControlSid": "DenyCampaignBucketControlMutationExceptExactOperator",
            "requiredBucketControlActions": BUCKET_GUARD_ACTIONS,
            "requiredTransportDenySid": TRANSPORT_DENY_SID,
            "privilegedPolicyAdministratorCanStillChangeProtection": True,
        },
        "retention": {
            "maxStoredBytes": total,
            "objectRetention": "PRESERVE_FOR_CAMPAIGN_AND_GRADING; no automatic expiry or deletion",
            "retentionDurationDays": None,
            "storageCostBound": "byte volume is bounded; duration and resulting storage charge remain unbounded until a separate approved cleanup/lifecycle decision",
        },
        "costEstimate": {
            "planningEstimateUsd": 0.10,
            "planningOnly": True,
            "basis": "30-day storage planning assumption at captured us-east-2 Standard rate; two full readbacks priced conservatively at 0.20 USD/GB; 0.01 USD request/KMS reserve and 10 percent rounding",
            "storageDurationEnforced": False,
            "notBillingCapOrHeadroom": True,
            "rateEvidencePath": "C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/campaign-artifact-cost-preparation-20261126-01/S3-OHIO-SELECTED-RATES.actual.json",
            "rateEvidenceSha256": "990be68911ce3e4e03c938eef15426cffcbbe336c3cad8e2f040c6a7eff78360",
            "rateCatalogSha256": "5b735764ba807f4210b6e2583383411b33cab2dfd3cd49291d404af2fe3f640e"
        },
        "personalHumanApproval": False,
    }


def build_runtime_scope() -> dict[str, Any]:
    """Prepare the closed first nine-object runtime wave; future VersionIds are never included."""
    buckets, objects, inventory = _verify_runtime_sources()
    total = sum(x["bytes"] for x in objects)
    context = _execution_context_bindings()
    gb = total / 1_000_000_000
    storage_usd = gb * 0.023 * 30 / 28
    readback_usd = 2 * gb * 0.20
    planning_usd = (storage_usd + readback_usd + 0.01) * 1.10
    rounded_planning_usd = (int(planning_usd * 10 + 0.999999999) / 10)
    preflight = 1 + 3 * len(buckets)
    api_calls = preflight + len(objects) + 2 * len(objects)
    return {
        "schema": RUNTIME_BATCH_SCOPE_SCHEMA, "batchKind": RUNTIME_BATCH_KIND,
        "status": "PREPARED_NOT_AUTHORIZED", "account": ACCOUNT, "region": REGION, "profile": PROFILE,
        "sourceEvidence": {
            "safePostStatePath": str(SAFE_STATE_PATH), "safePostStateSha256": SAFE_STATE_SHA256,
            "parentInventoryPath": str(RUNTIME_PARENT_MANIFEST_PATH),
            "parentInventorySha256": RUNTIME_PARENT_MANIFEST_SHA256,
            "derivedInventoryPath": str(RUNTIME_NINE_INVENTORY_PATH),
            "derivedInventorySha256": RUNTIME_NINE_INVENTORY_SHA256,
            "preservedCorpusReceiptSha256": inventory["preserveCorpusReceiptSha256"],
            "noCorpusOrEcrRepublication": True,
        },
        "executionContext": context, "kmsKeyArn": S3_KMS_ARN, "objects": objects,
        "limits": {
            "maxObjects": len(RUNTIME_NINE_ROLES), "maxObjectBytes": max(x["bytes"] for x in objects), "maxTotalBytes": total,
            "exactPutCalls": len(objects), "exactVersionGetCalls": len(objects), "currentObjectGetCalls": len(objects),
            "bucketVersioningCalls": 2, "bucketEncryptionCalls": 2, "bucketLifecycleCalls": 2,
            "stsCalls": 1, "maxTotalAwsApiCalls": api_calls, "maxRetries": 0,
            "maxElapsedSeconds": 600, "maxUploadBytes": total,
            "maxReadbackBytes": 2 * total + 2 * len(objects),
            "readbackEofSentinelBytesPerGet": READBACK_SENTINEL_BYTES_PER_GET,
            "s3KmsRequestPlanningCount": 27,
            "s3KmsPlanningCountIsMeasuredOrHardApiCap": False,
        },
        "seal": {
            "statusAfterPublication": "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN",
            "publisherMutatesBucketPolicy": False, "requiredBeforeHdfsOrEmrUse": False,
            "runtimeUseAuthority": "NOT_GRANTED_BY_PUBLICATION_RECEIPT; separate reviewed runtime decision is required",
            "policyObjectResources": {
                bucket_class: sorted(f"arn:aws:s3:::{bucket}/{x['key']}" for x in objects if x["bucketClass"] == bucket_class)
                for bucket_class, bucket in buckets.items()
            },
            "requiredActions": SSE_MUTATION_ACTIONS, "denialPrincipal": "*",
            "requiredSid": "DenyMutationOfPhase15CampaignArtifacts", "freezeOperatorArn": FREEZE_OPERATOR_ARN,
            "requiredBucketControlSid": "DenyCampaignBucketControlMutationExceptExactOperator",
            "requiredBucketControlActions": BUCKET_GUARD_ACTIONS,
            "requiredTransportDenySid": TRANSPORT_DENY_SID,
            "privilegedPolicyAdministratorCanStillChangeProtection": True,
        },
        "retention": {
            "maxStoredBytes": total,
            "objectRetention": "PRESERVE_FOR_CAMPAIGN_AND_GRADING; no automatic expiry or deletion",
            "retentionDurationDays": None,
            "storageCostBound": "byte volume is bounded; duration and resulting storage charge remain unbounded until a separate approved cleanup/lifecycle decision",
        },
        "costEstimate": {
            "planningEstimateUsd": rounded_planning_usd, "planningOnly": True,
            "basis": "30-day storage planning at the captured Ohio Standard rate (0.023 USD/GB-month) plus two full-readback transfers priced at a conservative 0.20 USD/GB planning proxy (not the captured S3 GET rate), USD 0.01 request/KMS reserve, and 10 percent rounding. Planning estimate only; not a billing cap, exact KMS count, new allocation, or headroom claim.",
            "storageDurationEnforced": False, "notBillingCapOrHeadroom": True,
            "rateEvidencePath": "C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/campaign-artifact-cost-preparation-20261126-01/S3-OHIO-SELECTED-RATES.actual.json",
            "rateEvidenceSha256": "990be68911ce3e4e03c938eef15426cffcbbe336c3cad8e2f040c6a7eff78360",
            "rateCatalogSha256": "5b735764ba807f4210b6e2583383411b33cab2dfd3cd49291d404af2fe3f640e",
        },
        "personalHumanApproval": False,
    }


def build_precluster_fixed_scope() -> dict[str, Any]:
    """Prepare the exact bootstrap + source-provenance ZIP batch; never includes TLS or per-run data."""
    buckets, objects, evidence = _verify_precluster_fixed_sources()
    total = sum(item["bytes"] for item in objects)
    context = _execution_context_bindings()
    gb = total / 1_000_000_000
    storage_usd = gb * 0.023 * 30 / 28
    readback_usd = 2 * gb * 0.20
    planning_usd = (storage_usd + readback_usd + 0.01) * 1.10
    rounded_planning_usd = int(planning_usd * 10 + 0.999999999) / 10
    preflight = 1 + 3 * len(buckets)
    api_calls = preflight + len(objects) + 2 * len(objects)
    return {
        "schema": RUNTIME_BATCH_SCOPE_SCHEMA, "batchKind": PRECLUSTER_FIXED_BATCH_KIND,
        "status": "PREPARED_NOT_AUTHORIZED", "account": ACCOUNT, "region": REGION, "profile": PROFILE,
        "sourceEvidence": {
            "bootstrap": evidence,
            "codeRootZipBytesAreSourceProvenanceOnly": True,
            "noTlsPrivateMaterial": True,
            "noPerRunInputsOrStageDocs": True,
        },
        "executionContext": context, "kmsKeyArn": S3_KMS_ARN, "objects": objects,
        "limits": {
            "maxObjects": len(PRECLUSTER_FIXED_ROLES), "maxObjectBytes": max(x["bytes"] for x in objects),
            "maxTotalBytes": total, "exactPutCalls": len(objects),
            "exactVersionGetCalls": len(objects), "currentObjectGetCalls": len(objects),
            "bucketVersioningCalls": 2, "bucketEncryptionCalls": 2, "bucketLifecycleCalls": 2,
            "stsCalls": 1, "maxTotalAwsApiCalls": api_calls, "maxRetries": 0,
            "maxElapsedSeconds": 600, "maxUploadBytes": total,
            "maxReadbackBytes": 2 * total + 2 * len(objects),
            "readbackEofSentinelBytesPerGet": READBACK_SENTINEL_BYTES_PER_GET,
            "s3KmsRequestPlanningCount": 3 * len(objects),
            "s3KmsPlanningCountIsMeasuredOrHardApiCap": False,
        },
        "seal": {
            "statusAfterPublication": "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN",
            "publisherMutatesBucketPolicy": False, "requiredBeforeHdfsOrEmrUse": False,
            "runtimeUseAuthority": "NOT_GRANTED_BY_PUBLICATION_RECEIPT; separate reviewed runtime decision is required",
            "policyObjectResources": {
                "artifacts": sorted(f"arn:aws:s3:::{buckets['artifacts']}/{x['key']}" for x in objects)
            },
            "requiredActions": SSE_MUTATION_ACTIONS, "denialPrincipal": "*",
            "requiredSid": "DenyMutationOfPhase15CampaignArtifacts", "freezeOperatorArn": FREEZE_OPERATOR_ARN,
            "requiredBucketControlSid": "DenyCampaignBucketControlMutationExceptExactOperator",
            "requiredBucketControlActions": BUCKET_GUARD_ACTIONS,
            "requiredTransportDenySid": TRANSPORT_DENY_SID,
            "privilegedPolicyAdministratorCanStillChangeProtection": True,
        },
        "retention": {
            "maxStoredBytes": total,
            "objectRetention": "PRESERVE_FOR_CAMPAIGN_AND_GRADING; no automatic expiry or deletion",
            "retentionDurationDays": None,
            "storageCostBound": "byte volume is bounded; duration and resulting storage charge remain unbounded until a separate approved cleanup/lifecycle decision",
        },
        "costEstimate": {
            "planningEstimateUsd": rounded_planning_usd, "planningOnly": True,
            "basis": "30-day storage planning at the captured Ohio Standard rate (0.023 USD/GB-month) plus two full-readback transfers priced at a conservative 0.20 USD/GB planning proxy (not the captured S3 GET rate), USD 0.01 request/KMS reserve, and 10 percent rounding. Planning estimate only; within the existing campaign IO reserve; not a billing cap, new allocation, or headroom claim.",
            "storageDurationEnforced": False, "notBillingCapOrHeadroom": True,
            "rateEvidencePath": "C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/campaign-artifact-cost-preparation-20261126-01/S3-OHIO-SELECTED-RATES.actual.json",
            "rateEvidenceSha256": "990be68911ce3e4e03c938eef15426cffcbbe336c3cad8e2f040c6a7eff78360",
            "rateCatalogSha256": "5b735764ba807f4210b6e2583383411b33cab2dfd3cd49291d404af2fe3f640e",
        },
        "personalHumanApproval": False,
    }


def build_runtime_ops_tools_scope() -> dict[str, Any]:
    """Prepare the exact static package-tool round; this is not a sealed manifest."""
    buckets, objects, evidence = _verify_runtime_ops_tool_sources()
    total = sum(item["bytes"] for item in objects)
    context = _execution_context_bindings()
    gb = total / 1_000_000_000
    storage_usd = gb * 0.023 * 30 / 28
    readback_usd = 2 * gb * 0.20
    estimate = (storage_usd + readback_usd + 0.01) * 1.10
    rounded_estimate = int(estimate * 10 + 0.999999999) / 10
    preflight = 1 + 3 * len(buckets)
    api_calls = preflight + len(objects) + 2 * len(objects)
    return {
        "schema": RUNTIME_BATCH_SCOPE_SCHEMA, "batchKind": RUNTIME_OPS_TOOLS_BATCH_KIND,
        "status": "PREPARED_NOT_AUTHORIZED", "account": ACCOUNT, "region": REGION, "profile": PROFILE,
        "sourceEvidence": {"runtimeOpsTools": evidence,
                           "currentConsumer": "bootstrap_publication_complete.sh phase6OperationalPackage static tool references",
                           "doesNotCompleteBootstrapManifest": True,
                           "doesNotIncludeStaticConfigOrApplicationBundle": True,
                           "doesNotIncludeGeneratedStageManifestOrPostApplyPhase4Request": True},
        "runtimePrefix": evidence["runtimePrefix"],
        "executionContext": context, "kmsKeyArn": S3_KMS_ARN, "objects": objects,
        "limits": {
            "maxObjects": 3, "maxObjectBytes": max(item["bytes"] for item in objects),
            "maxTotalBytes": total, "exactPutCalls": 3,
            "exactVersionGetCalls": 3, "currentObjectGetCalls": 3,
            "bucketVersioningCalls": 2, "bucketEncryptionCalls": 2, "bucketLifecycleCalls": 2,
            "stsCalls": 1, "maxTotalAwsApiCalls": api_calls, "maxRetries": 0,
            "maxElapsedSeconds": 600, "maxUploadBytes": total,
            "maxReadbackBytes": 2 * total + 6,
            "readbackEofSentinelBytesPerGet": READBACK_SENTINEL_BYTES_PER_GET,
            "s3KmsRequestPlanningCount": 3 * len(objects),
            "s3KmsPlanningCountIsMeasuredOrHardApiCap": False,
        },
        "seal": {
            "statusAfterPublication": "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN",
            "publisherMutatesBucketPolicy": False, "requiredBeforeHdfsOrEmrUse": False,
            "runtimeUseAuthority": "NOT_GRANTED_BY_PUBLICATION_RECEIPT; complete approved bootstrap manifest and separate runtime decision remain required",
            "policyObjectResources": {"artifacts": sorted(
                f"arn:aws:s3:::{buckets['artifacts']}/{item['key']}" for item in objects)},
            "requiredActions": SSE_MUTATION_ACTIONS, "denialPrincipal": "*",
            "requiredSid": "DenyMutationOfPhase15CampaignArtifacts", "freezeOperatorArn": FREEZE_OPERATOR_ARN,
            "requiredBucketControlSid": "DenyCampaignBucketControlMutationExceptExactOperator",
            "requiredBucketControlActions": BUCKET_GUARD_ACTIONS,
            "requiredTransportDenySid": TRANSPORT_DENY_SID,
            "privilegedPolicyAdministratorCanStillChangeProtection": True,
        },
        "retention": {
            "maxStoredBytes": total,
            "objectRetention": "PRESERVE_FOR_CAMPAIGN_AND_GRADING; no automatic expiry or deletion",
            "retentionDurationDays": None,
            "storageCostBound": "byte volume is bounded; duration and resulting storage charge remain unbounded until a separate approved cleanup/lifecycle decision",
        },
        "costEstimate": {
            "planningEstimateUsd": rounded_estimate, "planningOnly": True,
            "basis": "30-day storage planning at the captured Ohio Standard rate (0.023 USD/GB-month) plus two full-readback transfers priced at a conservative 0.20 USD/GB planning proxy (not the captured S3 GET rate), USD 0.01 request/KMS reserve, and 10 percent rounding. Planning estimate only; within the existing campaign IO reserve; not a billing cap, new allocation, or headroom claim.",
            "storageDurationEnforced": False, "notBillingCapOrHeadroom": True,
            "rateEvidencePath": "C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/campaign-artifact-cost-preparation-20261126-01/S3-OHIO-SELECTED-RATES.actual.json",
            "rateEvidenceSha256": "990be68911ce3e4e03c938eef15426cffcbbe336c3cad8e2f040c6a7eff78360",
            "rateCatalogSha256": "5b735764ba807f4210b6e2583383411b33cab2dfd3cd49291d404af2fe3f640e",
        },
        "personalHumanApproval": False,
    }



def _phase6_planned_binding() -> tuple[dict[str, Any], str]:
    path=PHASE6_PLANNED_PREFIX_PATH
    if path.is_symlink() or path.resolve()!=path.absolute():
        raise PublicationError("fixed Phase6 planned-prefix record is not a direct file")
    sha,_=sha_file(path)
    if sha!="2950da94ecd2a3f4dc86564db3b8b0d877aec846e1595e91771bce8be7c0400c":
        raise PublicationError("fixed Phase6 planned-prefix record changed")
    data=read_json_bound(path,sha,"Phase6 planned operational prefix")
    return data,sha


def _load_phase6_publication_receipt(path: Path, expected_sha256: str, batch_kind: str,
                                     metadata_profile: str | None, roles: tuple[str, ...]) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file() or not SHA_RE.fullmatch(expected_sha256):
        raise PublicationError("required earlier metadata publication receipt is absent or unsafe")
    receipt=read_json_bound(path,expected_sha256,"exact earlier metadata publication receipt")
    if (receipt.get("schema")!=RUNTIME_BATCH_RECEIPT_SCHEMA
            or receipt.get("status")!="PUBLISHED_READBACK_VERIFIED_NOT_FROZEN"
            or receipt.get("batchKind")!=batch_kind or receipt.get("metadataProfile")!=metadata_profile
            or receipt.get("account")!=ACCOUNT or receipt.get("region")!=REGION
            or receipt.get("profile")!=PROFILE or not isinstance(receipt.get("objects"),list)):
        raise PublicationError("earlier metadata receipt is not the exact successful closed-profile batch")
    if tuple(row.get("role") if isinstance(row,dict) else None for row in receipt["objects"])!=roles:
        raise PublicationError("earlier metadata receipt role inventory differs from the exact closed batch")
    for row in receipt["objects"]:
        if (row.get("putStatus")!="SUCCEEDED" or row.get("readbackStatus")!="PASS"
                or row.get("sha256")!=row.get("readbackSha256") or row.get("bytes")!=row.get("readbackBytes")
                or row.get("versionId")!=row.get("currentVersionId") or row.get("sha256")!=row.get("currentSha256")
                or row.get("bytes")!=row.get("currentBytes") or not isinstance(row.get("uri"),str)
                or not isinstance(row.get("versionId"),str) or not row.get("versionId") or row.get("versionId")=="null"):
            raise PublicationError("earlier metadata receipt lacks exact successful VersionId/full-readback proof")
    return receipt


def _verify_phase6_pair_selector_source(source_commit: str, expected_sha: str, expected_bytes: int) -> None:
    if PHASE6_GIT_EXE.is_symlink() or sha_file(PHASE6_GIT_EXE)[0] != PHASE6_GIT_EXE_SHA256:
        raise PublicationError("pinned local Git executable differs from the accepted source proof")
    if not re.fullmatch(r"[0-9a-f]{40}", source_commit):
        raise PublicationError("selector inventory source commit is malformed")
    env=dict(os.environ); env.update({"GIT_TERMINAL_PROMPT":"0","GIT_CONFIG_NOSYSTEM":"1",
        "GIT_CONFIG_GLOBAL":"NUL","GIT_NO_REPLACE_OBJECTS":"1","GIT_OPTIONAL_LOCKS":"0"})
    try:
        head=subprocess.run([str(PHASE6_GIT_EXE),"-C",str(PHASE6_SOURCE_REPO_ROOT),"rev-parse","--verify","HEAD"],
            capture_output=True,timeout=10,check=False,env=env)
        blob=subprocess.run([str(PHASE6_GIT_EXE),"-C",str(PHASE6_SOURCE_REPO_ROOT),"show",
            f"{source_commit}:{PHASE6_PAIR_SELECTOR_REPO_PATH}"],capture_output=True,timeout=10,check=False,env=env)
    except (OSError,subprocess.TimeoutExpired) as exc:
        raise PublicationError("pinned local Git source proof could not be completed") from exc
    if head.returncode or head.stdout.decode("ascii","ignore").strip()!=source_commit:
        raise PublicationError("selector source commit differs from actual clean source HEAD")
    if blob.returncode or len(blob.stdout)>2_000_000 or (sha_bytes(blob.stdout),len(blob.stdout))!=(expected_sha,expected_bytes):
        raise PublicationError("selector bytes differ from the exact current committed logical source path")
    if PHASE6_PAIR_SELECTOR_PATH.is_symlink() or not PHASE6_PAIR_SELECTOR_PATH.is_file() or sha_file(PHASE6_PAIR_SELECTOR_PATH)!=(expected_sha,expected_bytes):
        raise PublicationError("selector carrier differs from its exact committed source blob")


PHASE6_FIXED_SOURCE_ROLES = {
    "phase4Helper": ("scripts/phase6/emr/phase4_stage_and_submit.py", PHASE4_HELPER_PATH, PHASE4_HELPER_SHA256, 38_256),
    "phase6Helper": ("scripts/phase6/emr/phase6_stage_submit_export.py", PHASE6_HELPER_PATH, PHASE6_HELPER_SHA256, 87_482),
    "pairSelector": (PHASE6_SELECTOR_REPO_PATH, PHASE6_SELECTOR_PATH, PHASE6_SELECTOR_SHA256, 20_920),
    "bootstrapScript": ("scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh",
                         Path(r"C:/s6lc261114/scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh"),
                         PHASE6_BOOTSTRAP_SCRIPT_SHA256, PHASE6_BOOTSTRAP_SCRIPT_BYTES),
}


def _verify_phase6_fixed_source(source_commit: str, role: str, digest: str, size: int) -> Path:
    fixed = PHASE6_FIXED_SOURCE_ROLES.get(role)
    if fixed is None:
        raise PublicationError("source-backed metadata role is outside the exact fixed path allowlist")
    repo_path, carrier, pinned_sha, pinned_size = fixed
    if (digest, size) != (pinned_sha, pinned_size):
        raise PublicationError(f"fixed source role differs from its exact reviewed source pin: {role}")
    if PHASE6_GIT_EXE.is_symlink() or sha_file(PHASE6_GIT_EXE)[0] != PHASE6_GIT_EXE_SHA256:
        raise PublicationError("pinned local Git executable differs from the accepted source proof")
    if not re.fullmatch(r"[0-9a-f]{40}", source_commit):
        raise PublicationError("metadata source commit is malformed")
    env = dict(os.environ)
    env.update({"GIT_TERMINAL_PROMPT":"0", "GIT_CONFIG_NOSYSTEM":"1", "GIT_CONFIG_GLOBAL":"NUL",
                "GIT_NO_REPLACE_OBJECTS":"1", "GIT_OPTIONAL_LOCKS":"0"})
    try:
        head = subprocess.run([str(PHASE6_GIT_EXE), "-C", str(PHASE6_SOURCE_REPO_ROOT), "rev-parse", "--verify", "HEAD"],
                              capture_output=True, timeout=10, check=False, env=env)
        blob = subprocess.run([str(PHASE6_GIT_EXE), "-C", str(PHASE6_SOURCE_REPO_ROOT), "show",
                               f"{source_commit}:{repo_path}"], capture_output=True, timeout=10, check=False, env=env)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise PublicationError("pinned local Git source proof could not be completed") from exc
    if head.returncode or head.stdout.decode("ascii", "ignore").strip() != source_commit:
        raise PublicationError("metadata source commit differs from actual clean source HEAD")
    if blob.returncode or len(blob.stdout) > 2_000_000 or (sha_bytes(blob.stdout), len(blob.stdout)) != (digest, size):
        raise PublicationError(f"source bytes differ from exact committed logical path: {role}")
    if role == "bootstrapScript":
        # The accepted shell source is committed as Git LF. Materialize only that
        # exact Git blob under the publisher-owned carrier root; never upload a
        # CRLF checkout or trust a candidate-side copy as source authority.
        worktree_path = PHASE6_SOURCE_REPO_ROOT / repo_path
        if worktree_path.is_symlink() or not worktree_path.is_file():
            raise PublicationError("fixed bootstrap source checkout is absent or symlinked")
        worktree_bytes = worktree_path.read_bytes()
        canonical = worktree_bytes.replace(b"\r\n", b"\n")
        if b"\r" in canonical or canonical != blob.stdout:
            raise PublicationError("bootstrap checkout does not normalize exactly to its committed Git-LF blob")
        materialized = PHASE6_METADATA_OBJECT_ROOT / "phase6-bootstrap-script" / PHASE6_METADATA_ROLE_FILES[role]
        materialized.parent.mkdir(parents=True, exist_ok=True)
        if materialized.is_symlink():
            raise PublicationError("canonical bootstrap materialization is symlinked")
        if materialized.exists():
            if not materialized.is_file() or materialized.read_bytes() != blob.stdout:
                raise PublicationError("existing canonical bootstrap materialization differs from the accepted Git blob")
        else:
            try:
                with materialized.open("xb") as stream:
                    stream.write(blob.stdout)
                    stream.flush()
                    os.fsync(stream.fileno())
            except FileExistsError as exc:
                raise PublicationError("canonical bootstrap materialization appeared concurrently") from exc
        return materialized
    if carrier.is_symlink() or not carrier.is_file() or sha_file(carrier) != (digest, size):
        raise PublicationError(f"fixed source carrier differs from its committed bytes: {role}")
    return carrier


def _strict_object_at(path: Path, maximum: int, label: str) -> tuple[dict[str, Any], bytes]:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > maximum:
        raise PublicationError(f"fixed metadata input is missing, symlinked, or too large: {label}")
    raw = path.read_bytes()
    try:
        document = _strict_json_loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise PublicationError(f"fixed metadata JSON is invalid: {label}") from exc
    if not isinstance(document, dict):
        raise PublicationError(f"fixed metadata JSON must be an object: {label}")
    return document, raw


def _load_fixed_helper(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise PublicationError("maintained request validator could not be loaded")
    module = importlib.util.module_from_spec(spec)
    try:
        sys.modules[name] = module
        spec.loader.exec_module(module)
    except Exception as exc:
        sys.modules.pop(name, None)
        raise PublicationError("maintained request validator failed to load") from exc
    return module


def _validate_fixed_postapply_request(role: str, document: dict[str, Any], inventory: dict[str, Any]) -> None:
    planned, _ = _phase6_planned_binding()
    if (document.get("runId") != inventory["runId"] or document.get("clusterId") != inventory["clusterId"]
            or document.get("planSha256") != inventory["planSha256"] or document.get("sourceCommit") != inventory["sourceCommit"]
            or document.get("account") != ACCOUNT or document.get("region") != REGION):
        raise PublicationError("post-apply request identity differs from its exact inventory run/cluster/plan/source")
    if role == "phase4ExecutionRequest":
        helper = _verify_phase6_fixed_source(inventory["sourceCommit"], "phase4Helper", PHASE4_HELPER_SHA256, 38_256)
        stager = RUNTIME_OPS_TOOLS[0]["localPath"]
        if stager.is_symlink() or not stager.is_file() or sha_file(stager)!=(RUNTIME_OPS_TOOLS[0]["sha256"],RUNTIME_OPS_TOOLS[0]["bytes"]):
            raise PublicationError("fixed Phase4 stager differs from the exact accepted runtime-operations source")
        module = _load_fixed_helper(helper, "scholarchain_phase4_request_validator")
        try:
            module.validate_request(document, helper_path=helper, stager_path=stager)
        except Exception as exc:
            raise PublicationError("Phase4 request failed the maintained helper's exact v2 validator") from exc
        return
    helper = _verify_phase6_fixed_source(inventory["sourceCommit"], "phase6Helper", PHASE6_HELPER_SHA256, 87_482)
    if PHASE6_REQUEST_SCHEMA_PATH.is_symlink() or sha_file(PHASE6_REQUEST_SCHEMA_PATH)[0] != PHASE6_REQUEST_SCHEMA_SHA256:
        raise PublicationError("Phase6 request schema differs from the exact final v10 source schema")
    schema, _ = _strict_object_at(PHASE6_REQUEST_SCHEMA_PATH, 32_000, "Phase6 v10 JSON schema")
    if (schema.get("$id") != PHASE6_REQUEST_SCHEMA
            or schema.get("properties", {}).get("schema", {}).get("const") != PHASE6_REQUEST_SCHEMA):
        raise PublicationError("Phase6 JSON schema identity is not the exact final v10 contract")
    module = _load_fixed_helper(helper, "scholarchain_phase6_request_validator")
    if module.REQUEST_SCHEMA != PHASE6_REQUEST_SCHEMA:
        raise PublicationError("maintained Phase6 helper does not validate the final v10 request schema")
    try:
        module.validate_request(document, resolver_sha256=PHASE5_RESOLVER_SHA256, resolver_bytes=PHASE5_RESOLVER_BYTES)
    except Exception as exc:
        raise PublicationError("Phase6 request failed the maintained helper's exact v10 validator") from exc
    expected_profile = "A" if inventory["runId"] == planned["bootstrapRunId"] else "B"
    if document.get("sparkResources", {}).get("profile") != expected_profile:
        raise PublicationError("Phase6 v10 request resource profile differs from exact A3=A or B3=B run mapping")


def _validate_phase4_dblp_sidecar(document: dict[str,Any], run_id: str) -> None:
    spec=PHASE4_DBLP_SIDECAR_BY_RUN.get(run_id)
    if spec is None:
        raise PublicationError("DBLP sidecar selection is outside the exact planned A3/B3 pair")
    expected={"schema","dataset","source_url","retrieved_at","runId","runIdSemantics","historicalAcquisitionRunId","bindingCreatedAt","snapshot","license","output_sha256","output_bytes","output_path","selectedWorks","inputManifestSha256","inputManifestPath","authenticCaptureReceiptSha256","authenticCaptureReceiptPath","capturedCompressedPrefixSha256","capturedCompressedPrefixBytes","fullArchiveIntegrityVerified","partialCapture","prefixSelectionBias","sourceTransformPath","sourceTransformSha256","limitations"}
    limitations=["Historical acquisition run ID was absent from the authentic capture receipt and remains unknown.","The source was captured as an HTTP 206 prefix; full archive integrity was not verified.","This binding records the present association of existing selected XML bytes with the authentic DBLP source observation; it does not claim this operation acquired or transformed the XML.","Selection is prefix-biased and does not establish a representative full-dataset sample."]
    expected_xml=PHASE4_DBLP_XML_ROOT/spec["count"]/"selected.xml"
    if expected_xml.is_symlink() or not expected_xml.is_file() or sha_file(expected_xml)!=(spec["xml_sha256"],spec["xml_bytes"]):
        raise PublicationError("actual selected DBLP XML bytes differ from the pinned retrospective sidecar output binding")
    if (set(document)!=expected or document.get("schema")!="scholarchain.dblp-retrospective-import-binding.v1" or document.get("dataset")!="dblp"
        or document.get("source_url")!=PHASE4_DBLP_SOURCE_URL or document.get("retrieved_at")!=PHASE4_DBLP_RETRIEVED_AT
        or document.get("runId")!=PHASE4_DBLP_IMPORT_RUN_ID
        or document.get("runIdSemantics")!="CURRENT_RETROSPECTIVE_IMPORT_BINDING; not the historical source acquisition run ID"
        or document.get("historicalAcquisitionRunId") is not None or document.get("snapshot")!="DBLP 2026-11-01" or document.get("license")!="CC0"
        or document.get("output_sha256")!=spec["xml_sha256"] or document.get("output_bytes")!=spec["xml_bytes"]
        or document.get("output_path")!=str(expected_xml) or document.get("selectedWorks")!=int(spec["count"])
        or document.get("inputManifestSha256")!=PHASE4_DBLP_INPUT_MANIFEST_SHA256
        or document.get("inputManifestPath")!="C:\\s6lc261114\\target\\coordinator-compatible-corpus-20261126-01\\ready\\manifest-final.json"
        or document.get("authenticCaptureReceiptSha256")!=PHASE4_DBLP_CAPTURE_RECEIPT_SHA256
        or document.get("capturedCompressedPrefixSha256")!=PHASE4_DBLP_PREFIX_SHA256 or document.get("capturedCompressedPrefixBytes")!=16_777_216
        or document.get("fullArchiveIntegrityVerified") is not False or document.get("partialCapture") is not True or document.get("prefixSelectionBias") is not True
        or document.get("sourceTransformPath")!=str(PHASE4_DBLP_SOURCE_TRANSFORM_PATH)
        or document.get("sourceTransformSha256")!=PHASE4_DBLP_SOURCE_TRANSFORM_SHA256 or document.get("limitations")!=limitations):
        raise PublicationError("DBLP sidecar does not match the exact truthful retrospective import contract")


def _phase6_inventory_role_schema(profile: str) -> tuple[str,...]:
    if profile not in PHASE6_METADATA_PROFILES:
        raise PublicationError("Phase6 metadata profile is outside the exact fixed allowlist")
    return PHASE6_METADATA_PROFILES[profile]


def _read_phase6_metadata_inventory(inventory_path: Path, inventory_sha256: str,
                                    profile: str) -> tuple[dict[str,Any],dict[str,Any],list[dict[str,Any]]]:
    if profile not in PHASE6_METADATA_PROFILES:
        raise PublicationError("Phase6 metadata profile is outside the exact fixed allowlist")
    if not SHA_RE.fullmatch(inventory_sha256):
        raise PublicationError("exact owner inventory SHA-256 is required")
    expected_path=PHASE6_METADATA_INVENTORY_ROOT/f"{profile}.{inventory_sha256}.json"
    if inventory_path.is_symlink() or inventory_path.resolve()!=expected_path.resolve():
        raise PublicationError("inventory path must be the exact profile and content-hash name under the canonical owner root")
    if not inventory_path.is_file():
        raise PublicationError("exact owner inventory is absent")
    raw=inventory_path.read_bytes()
    if len(raw)>2_000_000 or sha_bytes(raw)!=inventory_sha256:
        raise PublicationError("owner metadata inventory bytes differ from the supplied SHA-256 or size bound")
    try: inventory=_strict_json_loads(raw)
    except (UnicodeDecodeError,json.JSONDecodeError,ValueError) as exc:
        raise PublicationError("owner metadata inventory is not valid UTF-8 JSON") from exc
    exact={"schema","status","profile","account","region","bucket","runtimePrefix","runId",
           "sourceCommit","clusterId","planSha256","objects"}
    if profile in {"phase6-runtime-manifest", "phase6-native-stage-manifest", "phase4-native-binding", "phase4-execution-request", "phase6-execution-request"}:
        exact.add("receiptBindings")
    if not isinstance(inventory,dict) or set(inventory)!=exact:
        raise PublicationError("owner metadata inventory fields differ from the exact closed schema")
    if inventory.get("schema")!=PHASE6_METADATA_SCHEMA or inventory.get("status")!="OWNER_PREPARED_NOT_AUTHORIZED":
        raise PublicationError("owner metadata inventory is draft or outside the exact fixed inventory schema")
    planned,planned_sha=_phase6_planned_binding()
    bucket=f"scholarchain-course-artifacts-{ACCOUNT}"
    if ((inventory.get("profile"),inventory.get("account"),inventory.get("region"),inventory.get("bucket"),inventory.get("runtimePrefix"))
            !=(profile,ACCOUNT,REGION,bucket,planned.get("runtimePrefix"))):
        raise PublicationError("owner metadata inventory does not match exact account, profile, bucket, and planned prefix")
    source_commit=inventory.get("sourceCommit")
    if not isinstance(source_commit,str) or not re.fullmatch(r"[0-9a-f]{40}",source_commit):
        raise PublicationError("metadata inventory must bind an exact host source commit")
    run_id=inventory.get("runId")
    allowed_runs={planned.get("bootstrapRunId"),planned.get("laterRunId")}
    if run_id not in allowed_runs:
        raise PublicationError("owner metadata inventory run ID differs from the two planned A3/B3 runs")
    if profile in PHASE6_RUN_SCOPED_PROFILES:
        if run_id not in {planned.get("bootstrapRunId"),planned.get("laterRunId")} or inventory.get("clusterId") is not None or inventory.get("planSha256") is not None:
            if profile not in PHASE6_POSTAPPLY_PROFILES:
                raise PublicationError("preplan metadata must bind exactly planned A3 or B3 without post-apply bindings")
    if profile in PHASE6_POSTAPPLY_PROFILES:
        cluster=inventory.get("clusterId"); plan=inventory.get("planSha256")
        if (run_id not in {planned.get("bootstrapRunId"),planned.get("laterRunId")}
                or not isinstance(cluster,str) or not re.fullmatch(r"j-[A-Za-z0-9]{8,24}",cluster)
                or not isinstance(plan,str) or not SHA_RE.fullmatch(plan)):
            raise PublicationError("post-apply request inventory requires the exact planned A3/B3 run and actual cluster/plan bindings")
    elif profile in {"phase6-stage-manifest","phase6-runtime-manifest","phase6-node-tools","phase5-resolver-artifact","phase6-bootstrap-script"}:
        if run_id!=planned.get("bootstrapRunId") or inventory.get("clusterId") is not None or inventory.get("planSha256") is not None:
            raise PublicationError("bootstrap metadata inventory cannot contain post-apply cluster or plan bindings")
    elif profile not in PHASE6_RUN_SCOPED_PROFILES:
        cluster=inventory.get("clusterId"); plan=inventory.get("planSha256")
        if (run_id!=planned.get("laterRunId") or not isinstance(cluster,str) or not re.fullmatch(r"j-[A-Za-z0-9]{8,24}",cluster)
                or not isinstance(plan,str) or not SHA_RE.fullmatch(plan)):
            raise PublicationError("metadata inventory requires actual post-apply cluster/plan bindings")
    rows=inventory.get("objects")
    required_roles=_phase6_inventory_role_schema(profile)
    if not isinstance(rows,list) or tuple(row.get("role") if isinstance(row,dict) else None for row in rows)!=required_roles:
        raise PublicationError("metadata inventory role list/order differs from the exact profile")
    if profile=="phase6-runtime-manifest":
        bindings=inventory.get("receiptBindings")
        runtime_root=PHASE6_METADATA_OBJECT_ROOT/profile
        if profile in PHASE6_RUN_SCOPED_PROFILES:
            runtime_root=runtime_root/run_id
        runtime_path=runtime_root/PHASE6_METADATA_ROLE_FILES["runtimeManifest"]
        if runtime_path.is_symlink() or not runtime_path.is_file():
            raise PublicationError("runtime manifest materialization is absent or symlinked")
        runtime_candidate=_strict_json_loads(runtime_path.read_bytes())
        if not isinstance(runtime_candidate,dict):
            raise PublicationError("runtime manifest must be a strict JSON object")
        if ("phase6ExecutionContract" in runtime_candidate
                and runtime_candidate.get("phase6ExecutionContract")!="scholarchain.phase6-stage-submit-export.v10"):
            raise PublicationError("runtime manifest has an unsupported Phase6 execution contract")
        native_runtime="phase6ExecutionContract" in runtime_candidate
        required_bindings=({"stageManifestReceiptSha256","operationalToolsReceiptSha256",
                            "preplanInputsReceiptSha256","bootstrapReceiptSha256"} if native_runtime
                           else {"stageManifestReceiptSha256","operationalToolsReceiptSha256"})
        if not isinstance(bindings,dict) or set(bindings)!=required_bindings:
            raise PublicationError("runtime-manifest inventory lacks exact prior receipt hashes")
        if any(not isinstance(v,str) or not SHA_RE.fullmatch(v) for v in bindings.values()):
            raise PublicationError("runtime-manifest inventory receipt binding is malformed")
        stage_receipt=_load_phase6_publication_receipt(PHASE6_STAGE_MANIFEST_RECEIPT_PATH,bindings["stageManifestReceiptSha256"],
            "phase6-metadata-json","phase6-stage-manifest",("stageManifest",))
        tools_receipt=_load_phase6_publication_receipt(PHASE6_OPS_TOOLS_RECEIPT_PATH,bindings["operationalToolsReceiptSha256"],
            RUNTIME_OPS_TOOLS_BATCH_KIND,None,("stageTool","evidenceExporter","submitWrapper"))
        stage_row=stage_receipt["objects"][0]
        stage_path=PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH
        if stage_path.is_symlink() or stage_path.resolve()!=stage_path.absolute() or not stage_path.is_file():
            raise PublicationError("receipt-bound stage-manifest document is missing or symlinked")
        if sha_file(stage_path)!=(stage_row.get("sha256"),stage_row.get("bytes")):
            raise PublicationError("stage-manifest source bytes differ from its exact publication receipt")
        profile_receipt_rows={}
        native_config=None
        if native_runtime:
            planned,_=_phase6_planned_binding()
            preplan_path=PHASE6_METADATA_RECEIPT_ROOT/f"phase6-preplan-inputs.{planned['bootstrapRunId']}.receipt.actual.json"
            preplan_receipt=_load_phase6_publication_receipt(preplan_path,bindings["preplanInputsReceiptSha256"],
                "phase6-metadata-json","phase6-preplan-inputs",PHASE6_METADATA_PROFILES["phase6-preplan-inputs"])
            bootstrap_receipt=_load_phase6_publication_receipt(PHASE6_METADATA_RECEIPT_PATHS["phase6-bootstrap-script"],
                bindings["bootstrapReceiptSha256"],"phase6-metadata-json","phase6-bootstrap-script",("bootstrapScript",))
            preplan_rows={x["role"]:x for x in preplan_receipt["objects"]}
            config_path=PHASE6_METADATA_OBJECT_ROOT/"phase6-preplan-inputs"/planned["bootstrapRunId"]/PHASE6_METADATA_ROLE_FILES["sparkConfigTemplate"]
            if (config_path.is_symlink() or not config_path.is_file()
                    or sha_file(config_path)!=(preplan_rows["sparkConfigTemplate"].get("sha256"),preplan_rows["sparkConfigTemplate"].get("bytes"))):
                raise PublicationError("native runtime config bytes differ from the exact A3 preplan receipt")
            try:
                native_config=_strict_json_loads(config_path.read_bytes())
            except (UnicodeDecodeError,json.JSONDecodeError,ValueError) as exc:
                raise PublicationError("native runtime config is not strict UTF-8 JSON") from exc
            if not isinstance(native_config,dict):
                raise PublicationError("native runtime config receipt must name a JSON object")
            profile_receipt_rows={"preplanInputs":preplan_rows,
                                  "bootstrapScript":{x["role"]:x for x in bootstrap_receipt["objects"]}}
    else:
        profile_receipt_rows={}
    if profile=="phase6-native-stage-manifest":
        bindings=inventory.get("receiptBindings")
        if not isinstance(bindings,dict) or set(bindings)!={"preplanInputsReceiptSha256"} or not isinstance(bindings.get("preplanInputsReceiptSha256"),str) or not SHA_RE.fullmatch(bindings["preplanInputsReceiptSha256"]):
            raise PublicationError("native stage manifest inventory lacks exact A3/B3 preplan receipt binding")
        preplan_path=PHASE6_METADATA_RECEIPT_ROOT/f"phase6-preplan-inputs.{run_id}.receipt.actual.json"
        preplan=_load_phase6_publication_receipt(preplan_path,bindings["preplanInputsReceiptSha256"],"phase6-metadata-json",
            "phase6-preplan-inputs",PHASE6_METADATA_PROFILES["phase6-preplan-inputs"])
        profile_receipt_rows["preplanInputs"]={x["role"]:x for x in preplan["objects"]}
    elif profile=="phase4-native-binding":
        bindings=inventory.get("receiptBindings")
        if not isinstance(bindings,dict) or set(bindings)!={"preplanInputsReceiptSha256"} or not isinstance(bindings.get("preplanInputsReceiptSha256"),str) or not SHA_RE.fullmatch(bindings["preplanInputsReceiptSha256"]):
            raise PublicationError("native binding inventory lacks its exact preplan receipt binding")
        preplan_path=PHASE6_METADATA_RECEIPT_ROOT/f"phase6-preplan-inputs.{run_id}.receipt.actual.json"
        preplan=_load_phase6_publication_receipt(preplan_path,bindings["preplanInputsReceiptSha256"],"phase6-metadata-json",
            "phase6-preplan-inputs",PHASE6_METADATA_PROFILES["phase6-preplan-inputs"])
        profile_receipt_rows["preplanInputs"]={x["role"]:x for x in preplan["objects"]}
    elif profile=="phase4-execution-request":
        bindings=inventory.get("receiptBindings")
        if not isinstance(bindings,dict) or set(bindings)!={"phase4NativeBindingReceiptSha256"} or not isinstance(bindings.get("phase4NativeBindingReceiptSha256"),str) or not SHA_RE.fullmatch(bindings["phase4NativeBindingReceiptSha256"]):
            raise PublicationError("Phase4 request inventory lacks its exact native-binding receipt hash")
        receipt_path=PHASE6_METADATA_RECEIPT_ROOT/f"phase4-native-binding.{run_id}.receipt.actual.json"
        receipt=_load_phase6_publication_receipt(receipt_path,bindings["phase4NativeBindingReceiptSha256"],"phase6-metadata-json",
            "phase4-native-binding",PHASE6_METADATA_PROFILES["phase4-native-binding"])
        profile_receipt_rows["phase4NativeBinding"]={x["role"]:x for x in receipt["objects"]}
    elif profile=="phase6-execution-request":
        bindings=inventory.get("receiptBindings")
        required_bindings={"preplanInputsReceiptSha256","nodeToolsReceiptSha256","resolverArtifactReceiptSha256",
                           "runtimeManifestReceiptSha256"}
        if not isinstance(bindings,dict) or set(bindings)!=required_bindings or any(not isinstance(bindings.get(k),str) or not SHA_RE.fullmatch(bindings[k]) for k in required_bindings):
            raise PublicationError("Phase6 request inventory lacks exact preplan, node-tools, and resolver receipt hashes")
        receipt_specs=(
            ("preplanInputs",PHASE6_METADATA_RECEIPT_ROOT/f"phase6-preplan-inputs.{run_id}.receipt.actual.json",bindings["preplanInputsReceiptSha256"],"phase6-preplan-inputs",PHASE6_METADATA_PROFILES["phase6-preplan-inputs"]),
            ("nodeTools",PHASE6_METADATA_RECEIPT_PATHS["phase6-node-tools"],bindings["nodeToolsReceiptSha256"],"phase6-node-tools",PHASE6_METADATA_PROFILES["phase6-node-tools"]),
            ("resolverArtifact",PHASE6_NEW_PROFILE_RECEIPTS["phase5-resolver-artifact"],bindings["resolverArtifactReceiptSha256"],"phase5-resolver-artifact",PHASE6_METADATA_PROFILES["phase5-resolver-artifact"]),
            ("runtimeManifest",PHASE6_METADATA_RECEIPT_PATHS["phase6-runtime-manifest"],bindings["runtimeManifestReceiptSha256"],"phase6-runtime-manifest",PHASE6_METADATA_PROFILES["phase6-runtime-manifest"]),
        )
        for label,receipt_path,receipt_sha,receipt_profile,receipt_roles in receipt_specs:
            receipt=_load_phase6_publication_receipt(receipt_path,receipt_sha,"phase6-metadata-json",receipt_profile,receipt_roles)
            profile_receipt_rows[label]={x["role"]:x for x in receipt["objects"]}
    max_count,max_object,max_total=PHASE6_METADATA_LIMITS[profile]
    if len(rows)!=max_count:
        raise PublicationError("metadata inventory object count differs from the closed profile")
    total=0; validated=[]; object_root=PHASE6_METADATA_OBJECT_ROOT/profile
    if profile in PHASE6_RUN_SCOPED_PROFILES: object_root=object_root/run_id
    for row in rows:
        if not isinstance(row,dict) or set(row)!={"role","sha256","bytes"}:
            raise PublicationError("metadata inventory object row has unapproved fields")
        role=row["role"]
        if role not in PHASE6_METADATA_ROLE_FILES:
            raise PublicationError("metadata inventory contains an unknown artifact role")
        digest=row["sha256"]; size=row["bytes"]
        if not isinstance(digest,str) or not SHA_RE.fullmatch(digest) or not isinstance(size,int) or isinstance(size,bool) or size<1 or size>max_object:
            raise PublicationError(f"metadata inventory has invalid hash/size for {role}")
        if profile=="phase4-dblp-sidecar":
            spec=PHASE4_DBLP_SIDECAR_BY_RUN[run_id]
            path=PHASE4_DBLP_SIDECAR_SOURCE_ROOT/f"dblp-{spec['count']}.metadata.provenance.json"
            expected_static={"sha256":spec["sha256"],"bytes":spec["bytes"]}
        elif profile=="phase6-node-tools":
            path=_verify_phase6_fixed_source(inventory["sourceCommit"],role,digest,size)
            expected_static={"sha256":digest,"bytes":size}
        elif profile=="phase6-bootstrap-script":
            if role!="bootstrapScript":
                raise PublicationError("bootstrap script profile contains a non-bootstrap role")
            path=_verify_phase6_fixed_source(inventory["sourceCommit"],role,digest,size)
            expected_static={"sha256":"1b024412e98527091e25ece52940633ac522f2a9d7c3de9ce3ed2a2baa0388ba","bytes":18_055}
        elif profile=="phase5-resolver-artifact":
            if role!="resolverArtifact" or (digest,size)!=(PHASE5_RESOLVER_SHA256,PHASE5_RESOLVER_BYTES):
                raise PublicationError("resolver artifact differs from the exact bounded build output pin")
            if PHASE5_BUILD_MANIFEST_PATH.is_symlink() or sha_file(PHASE5_BUILD_MANIFEST_PATH)[0]!=PHASE5_BUILD_MANIFEST_SHA256:
                raise PublicationError("resolver build manifest differs from its exact reviewed local evidence pin")
            build,_=_strict_object_at(PHASE5_BUILD_MANIFEST_PATH,64_000,"bounded resolver build manifest")
            artifact=build.get("artifact")
            source=build.get("source")
            if (build.get("schema")!="scholarchain.phase5-resolver-bounded-fatjar-build.v2"
                    or build.get("status")!="LOCAL_OFFLINE_AUXILIARY_ARTIFACT_BUILT_AND_TESTED_NOT_PUBLISHED_OR_RUNTIME_QUALIFIED"
                    or not isinstance(artifact,dict) or artifact.get("sha256")!=digest or artifact.get("bytes")!=size
                    or not isinstance(source,dict) or source.get("commit")!=PHASE6_APP_SOURCE_COMMIT):
                raise PublicationError("resolver build manifest does not bind this exact local artifact")
            path=PHASE5_RESOLVER_PATH; expected_static={"sha256":digest,"bytes":size}
        else:
            path=object_root/PHASE6_METADATA_ROLE_FILES[role]; expected_static=None
        if path.is_symlink() or path.resolve()!=path.absolute() or not path.is_file():
            raise PublicationError(f"fixed source materialization is missing or symlinked: {role}")
        actual_sha,actual_size=sha_file(path)
        if expected_static is not None and (actual_sha,actual_size)!=(expected_static["sha256"],expected_static["bytes"]):
            raise PublicationError(f"fixed operational tool differs from its accepted source pin: {role}")
        if (actual_sha,actual_size)!=(digest,size):
            raise PublicationError(f"fixed source materialization differs from inventory: {role}")
        payload=path.read_bytes()
        if role in PHASE6_METADATA_JSON_ROLES:
            try: document=_strict_json_loads(payload)
            except (UnicodeDecodeError,json.JSONDecodeError,ValueError) as exc:
                raise PublicationError(f"metadata JSON role is malformed: {role}") from exc
            if not isinstance(document,dict):
                raise PublicationError(f"metadata JSON role must be an object: {role}")
            if role=="inputManifest" and profile=="phase6-preplan-inputs":
                # The maintained Phase4 producer emits a closed v1 closure record;
                # it intentionally has schemaVersion/recordType, not a schema alias.
                expected_manifest_fields={"schemaVersion","recordType","runId","sourceSelection","inputs"}
                if (set(document)!=expected_manifest_fields
                        or type(document.get("schemaVersion")) is not int or document["schemaVersion"]!=1
                        or document.get("recordType")!="scholarchain-phase4-input-closure-v1"
                        or document.get("runId")!=run_id
                        or not isinstance(document.get("sourceSelection"),str) or not document["sourceSelection"].strip()):
                    raise PublicationError("Phase4 input manifest differs from the exact maintained v1 closure contract")
                inputs=document.get("inputs")
                input_roles=("dblp-input","openalex-input","crossref-input","orcid-input")
                if not isinstance(inputs,list) or len(inputs)!=4 or tuple(x.get("role") if isinstance(x,dict) else None for x in inputs)!=input_roles:
                    raise PublicationError("Phase4 input manifest must contain exactly the four maintained source roles in order")
                input_fields={"role","uri","versionId","sha256","bytes","sidecarUri","sidecarVersionId","sidecarSha256","sidecarBytes"}
                for record in inputs:
                    if (set(record)!=input_fields
                            or any(not isinstance(record.get(key),str) or not record[key].strip()
                                   for key in ("role","uri","versionId","sha256","sidecarUri","sidecarVersionId","sidecarSha256"))
                            or any(not SHA_RE.fullmatch(record[key]) for key in ("sha256","sidecarSha256"))
                            or any(type(record.get(key)) is not int or record[key]<=0 for key in ("bytes","sidecarBytes"))):
                        raise PublicationError("Phase4 input manifest source/sidecar row differs from the exact maintained closure contract")
            elif role in {"inputManifest","sourceManifest","resolution","buildManifest","phase6StagePlan"}:
                if not isinstance(document.get("schema"),str) or not document["schema"]:
                    raise PublicationError(f"metadata document lacks its producer schema identifier: {role}")
            if role=="nativeStageManifest":
                doc_fields={"schemaVersion","mode","account","region","bucket","runId","hdfsRoot","maxTotalBytes","objects"}
                if (set(document)!=doc_fields or type(document.get("schemaVersion")) is not int or document.get("schemaVersion")!=1
                        or document.get("mode")!="phase4-exact-version-hdfs-stage" or document.get("account")!=ACCOUNT
                        or document.get("region")!=REGION or document.get("bucket")!=inventory["bucket"] or document.get("runId")!=run_id
                        or document.get("hdfsRoot")!=f"hdfs:///scholarchain/phase6/{run_id}"
                        or type(document.get("maxTotalBytes")) is not int or document["maxTotalBytes"]!=2*1024**3):
                    raise PublicationError("native stage manifest differs from the exact maintained Phase6 v10 staging contract")
                staged=document.get("objects")
                expected_stage=(("phase6-input-manifest","inputManifest","input/input-manifest.json"),
                                ("phase6-policy-file","policyFile","input/phase5-policy.conf"),
                                ("phase6-build-file","buildFile","input/build.sbt"))
                if not isinstance(staged,list) or len(staged)!=3:
                    raise PublicationError("native stage manifest must contain exactly the three Phase6 input refs")
                preplan=profile_receipt_rows["preplanInputs"]
                for item,(stage_role,ref_role,relative) in zip(staged,expected_stage):
                    ref=preplan.get(ref_role)
                    if (not isinstance(item,dict) or set(item)!={"role","uri","versionId","destination","relativePath","sha256","bytes"}
                            or not isinstance(ref,dict) or item.get("role")!=stage_role
                            or any(item.get(field)!=ref.get(field) for field in ("uri","versionId","sha256","bytes"))
                            or item.get("destination")!=document["hdfsRoot"]+"/"+relative
                            or item.get("relativePath")!=relative):
                        raise PublicationError("native stage manifest row differs from the exact per-run preplan receipt and HDFS alias")
            if role=="sparkConfigTemplate":
                planned_runs,_=_phase6_planned_binding()
                expected_partitions=8 if run_id==planned_runs.get("bootstrapRunId") else 20
                expected_config_fields={"buildHash","buildPath","checkpointDir","codeHash","codeRoot","endYear","eventLogDir",
                    "inputManifestPath","maxCommunityIterations","maxComponentIterations","maxEvidencePerEdge","maxFrontierRows",
                    "maxKCoreIterations","maxPathHops","missingYearPolicy","nativeGraphRoot","outputRoot","partitions",
                    "policyHash","policyPath","policyVersion","resolutionHash","resolutionPath","runId","selectedQueries",
                    "sourceHash","sourceSnapshot","startYear","windows"}
                run_prefix=f"hdfs:///scholarchain/phase6/{run_id}"
                expected_paths={"buildPath":"build.sbt","codeRoot":"code/scala","policyPath":"phase5-policy.conf",
                    "checkpointDir":run_prefix+"/checkpoints","eventLogDir":run_prefix+"/events",
                    "inputManifestPath":run_prefix+"/input/input-manifest.json","outputRoot":run_prefix+"/output",
                    "resolutionPath":run_prefix+"/input/resolution.json",
                    "nativeGraphRoot":f"hdfs:///scholarchain/phase4/outputs/run={run_id}/snapshot=dblp-prefix-2026-11-01-compatible-selection/graph-export/schema_version=1"}
                integer_values={"startYear":1900,"endYear":2027,"partitions":expected_partitions,
                    "maxCommunityIterations":20,"maxComponentIterations":100,"maxEvidencePerEdge":32,
                    "maxFrontierRows":1000000,"maxKCoreIterations":100,"maxPathHops":8}
                role_hashes={item["role"]:item["sha256"] for item in rows}
                if (set(document)!=expected_config_fields or document.get("runId")!=run_id
                        or any(type(document.get(k)) is not int or document[k]!=v for k,v in integer_values.items())
                        or any(document.get(k)!=v for k,v in expected_paths.items())
                        or document.get("sourceSnapshot")!="dblp-prefix-2026-11-01-compatible-selection"
                        or document.get("missingYearPolicy")!="exclude-temporal-retain-lineage"
                        or document.get("policyVersion")!="phase5-provisional-v4"
                        or document.get("sourceHash")!="unavailable" or document.get("resolutionHash")!="unavailable"
                        or document.get("codeHash")!="395f6bfb0e93c8d7e70e201ef10a5da821613269009b4d441aee443dc7d4b6a8"
                        or document.get("policyHash")!=role_hashes.get("policyFile")
                        or document.get("buildHash")!=role_hashes.get("buildFile")):
                    raise PublicationError("Phase6 config template differs from the exact qualified 29-field A3/B3 contract and its policy/build/code pins")
                if document.get("selectedQueries")!=[]:
                    raise PublicationError("Spark config template must keep the exact empty selectedQueries array required by the adopted selector")
                if document.get("windows")!=[{"label":"full-input-years","startYear":1900,"endYear":2027}]:
                    raise PublicationError("Phase6 config template windows differ from the exact qualified input-year alias")
            if role=="hadoopConfig":
                required={"runId","snapshot","dblpInput","outputRoot","schemaVersion","featureVersion","policyVersion","maxBlockSize","maxTeamSize","partitions","compression","openAlexInput","crossrefInput","orcidInput","maxInputBytes","maxRecords","maxRecordBytes","splitBytes","observedAt","inputManifest","dblpSidecar","openAlexSidecar","crossrefSidecar","orcidSidecar"}
                if not required.issubset(document) or any(not isinstance(document[k],str) or not document[k] for k in required-{"schemaVersion","maxBlockSize","maxTeamSize","partitions","compression","maxInputBytes","maxRecords","maxRecordBytes","splitBytes"}):
                    raise PublicationError("Hadoop config lacks fields consumed by the qualified HadoopConfigLoader")
                numeric={"schemaVersion","maxBlockSize","maxTeamSize","partitions","maxInputBytes","maxRecords","maxRecordBytes","splitBytes"}
                if any(not isinstance(document[k],int) or isinstance(document[k],bool) or document[k]<=0 for k in numeric) or document["schemaVersion"]!=1 or not isinstance(document["compression"],bool):
                    raise PublicationError("Hadoop config has invalid bounded scalar types")
            if role=="dblpSidecar":
                _validate_phase4_dblp_sidecar(document,run_id)
            if role=="phase4NativeBinding":
                if set(document)!=PHASE4_BINDING_FIELDS or document.get("schema")!=PHASE4_BINDING_SCHEMA:
                    raise PublicationError("Phase4 native binding differs from its exact eight-field maintained contract")
                if (document.get("sourceCommit")!=PHASE6_APP_SOURCE_COMMIT
                        or document.get("candidateSha256")!=PHASE6_APP_CANDIDATE_SHA256
                        or document.get("runId")!=run_id
                        or not isinstance(document.get("executionId"),str) or not document["executionId"]
                        or not isinstance(document.get("inputManifestPath"),str) or not document["inputManifestPath"]
                        or any(not isinstance(document.get(k),str) or not SHA_RE.fullmatch(document[k])
                               for k in ("inputManifestSha256","configSha256"))):
                    raise PublicationError("Phase4 native binding app/run/digest fields are invalid")
                preplan_rows=profile_receipt_rows["preplanInputs"]
                if (document["inputManifestSha256"]!=preplan_rows["inputManifest"]["sha256"]
                        or document["configSha256"]!=preplan_rows["hadoopConfig"]["sha256"]):
                    raise PublicationError("Phase4 native binding input/config hashes differ from the exact published preplan inputs")
            if role in {"phase4ExecutionRequest","phase6ExecutionRequest"}:
                _validate_fixed_postapply_request(role,document,inventory)
                if role=="phase4ExecutionRequest":
                    binding_ref=document["executionBinding"]
                    receipt_row=profile_receipt_rows["phase4NativeBinding"]["phase4NativeBinding"]
                    binding_path=PHASE6_METADATA_OBJECT_ROOT/"phase4-native-binding"/run_id/PHASE6_METADATA_ROLE_FILES["phase4NativeBinding"]
                    if binding_path.is_symlink() or not binding_path.is_file():
                        raise PublicationError("Phase4 request's exact native binding materialization is absent")
                    binding_raw=binding_path.read_bytes()
                    if (binding_ref.get("uri")!=receipt_row.get("uri") or binding_ref.get("versionId")!=receipt_row.get("versionId")
                            or binding_ref.get("sha256")!=receipt_row.get("sha256") or binding_ref.get("bytes")!=receipt_row.get("bytes")
                            or binding_ref.get("rawUtf8")!=binding_raw.decode("utf-8","strict")
                            or sha_bytes(binding_raw)!=receipt_row.get("sha256") or len(binding_raw)!=receipt_row.get("bytes")):
                        raise PublicationError("Phase4 request does not embed the exact previously published native binding bytes/version")
                else:
                    pre=profile_receipt_rows["preplanInputs"]
                    node=profile_receipt_rows["nodeTools"]
                    resolver=profile_receipt_rows["resolverArtifact"]["resolverArtifact"]
                    checks=(("inputManifest","inputManifest",document["inputManifest"]),
                            ("policyFile","policyFile",document["policyFile"]),
                            ("buildFile","buildFile",document["buildFile"]),
                            ("sparkConfigTemplate","phase6ConfigTemplate",document["phase6ConfigTemplate"]),
                            ("executionBindingTemplate","executionBindingTemplate",document["executionBindingTemplate"]))
                    for receipt_role,request_role,reference in checks:
                        row=pre[receipt_role]
                        if any(reference.get(k)!=row.get(k) for k in ("uri","versionId","sha256","bytes")):
                            raise PublicationError(f"Phase6 request {request_role} differs from its exact preplan receipt")
                    selector=node["pairSelector"]
                    if any(document["selectorModule"].get(k)!=selector.get(k) for k in ("uri","versionId","sha256","bytes")):
                        raise PublicationError("Phase6 request selector differs from its exact node-tools receipt")
                    if any(document["resolverArtifact"].get(k)!=resolver.get(k) for k in ("uri","versionId","sha256","bytes")):
                        raise PublicationError("Phase6 request resolver differs from its exact bounded artifact receipt")
                    runtime=profile_receipt_rows["runtimeManifest"]["runtimeManifest"]
                    if any(document["runtimeManifest"].get(k)!=runtime.get(k) for k in ("uri","versionId","sha256","bytes")):
                        raise PublicationError("Phase6 request runtime manifest differs from its exact bootstrap receipt")
            if role=="executionBindingTemplate":
                if set(document)!={"schema","sourceCommit","candidateSha256","inputManifestSha256","configSha256","executionId","runId","inputManifestPath"} or document.get("schema")!="scholarchain.native-execution-binding.v1":
                    raise PublicationError("execution binding does not match the exact maintained native binding contract")
                input_row=next(x for x in rows if x["role"]=="inputManifest")
                config_row=next(x for x in rows if x["role"]=="sparkConfigTemplate")
                config_path=object_root/PHASE6_METADATA_ROLE_FILES["sparkConfigTemplate"]
                config_sha=sha_file(config_path)[0]
                app_binding=read_json_bound(PHASE6_APP_BINDING_PATH,PHASE6_APP_BINDING_SHA256,"qualified Phase6 application binding")
                if (app_binding.get("schema")!="scholarchain.phase13.application-binding.v1"
                        or app_binding.get("sourceCommit")!=PHASE6_APP_SOURCE_COMMIT
                        or app_binding.get("candidateContentSha256")!=PHASE6_APP_CANDIDATE_SHA256):
                    raise PublicationError("qualified app binding differs from the exact current application candidate")
                if (document.get("sourceCommit")!=PHASE6_APP_SOURCE_COMMIT
                        or document.get("candidateSha256")!=PHASE6_APP_CANDIDATE_SHA256
                        or document.get("inputManifestSha256")!=input_row["sha256"]
                        or document.get("configSha256")!=config_sha
                        or document.get("runId")!=json.loads(config_path.read_text(encoding="utf-8")).get("runId")
                        or document.get("runId")!=inventory.get("runId")
                        or not isinstance(document.get("executionId"),str) or not document["executionId"]
                        or not isinstance(document.get("inputManifestPath"),str) or not document["inputManifestPath"]):
                    raise PublicationError("native binding source/candidate/input/run/config does not match qualified app and exact raw config bytes")
        total+=actual_size
        filename=PHASE6_METADATA_ROLE_FILES[role]
        metadata_prefix=prefix_key_for_metadata(inventory["runtimePrefix"],bucket)
        if profile=="phase6-preplan-inputs":
            # A3 and B3 are separate immutable create-only batches. Add the exact
            # already-bound run ID so their identical policy/build content pins do not collide.
            metadata_prefix=f"{metadata_prefix}/inputs/{run_id}"
        elif profile=="phase6-native-stage-manifest":
            metadata_prefix=f"{metadata_prefix}/stage-manifests/{run_id}"
        key=f"{metadata_prefix}/sha256/{digest}/{filename}"
        validated.append({"role":role,"localPath":str(path),"bucketClass":"artifacts","bucket":bucket,
                          "key":key,"uri":f"s3://{bucket}/{key}","sha256":digest,"bytes":size})
    if total>max_total:
        raise PublicationError("metadata inventory exceeds the exact aggregate byte bound")
    if profile=="phase6-native-stage-manifest":
        stage_doc=_strict_json_loads(Path(validated[0]["localPath"]).read_bytes())
        if (stage_doc.get("runId")!=inventory["runId"]
                or sum(item["bytes"] for item in stage_doc["objects"])>stage_doc["maxTotalBytes"]):
            raise PublicationError("native stage manifest exceeds its exact per-run staged byte bound")
    if profile=="phase6-stage-manifest":
        stage_doc=json.loads(Path(validated[0]["localPath"]).read_bytes())
        if (stage_doc.get("account")!=ACCOUNT or stage_doc.get("region")!=REGION
                or stage_doc.get("bucket")!=bucket or stage_doc.get("runId")!=planned.get("bootstrapRunId")
                or stage_doc.get("runtimePrefix")!=planned.get("runtimePrefix")
                or not isinstance(stage_doc.get("hdfsRoot"),str) or not stage_doc["hdfsRoot"]
                or not isinstance(stage_doc.get("objects"),list) or not stage_doc["objects"]):
            raise PublicationError("stage-manifest document fails the current Ohio bootstrap role schema")
    if profile=="phase6-runtime-manifest":
        runtime_doc=json.loads(Path(validated[0]["localPath"]).read_bytes())
        stage_doc=json.loads(PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH.read_bytes())
        archive_refs=load_current_bootstrap_archive_refs()
        package_refs={row["role"]:{"uri":row["uri"],"versionId":row["versionId"],"sha256":row["sha256"]}
                      for receipt in (stage_receipt,tools_receipt) for row in receipt["objects"]}
        native_rows = None
        if runtime_doc.get("phase6ExecutionContract") == "scholarchain.phase6-stage-submit-export.v10":
            native_preplan=profile_receipt_rows["preplanInputs"]
            native_rows={role:native_preplan[role] for role in
                         ("inputManifest","sparkConfigTemplate","policyFile","buildFile")}
            native_rows["bootstrapScript"]=profile_receipt_rows["bootstrapScript"]["bootstrapScript"]
        validate_bootstrap_metadata_pair(runtime_doc,stage_doc,planned,archive_refs,package_refs,native_rows,native_config)
    return inventory,planned,validated


def prefix_key_for_metadata(prefix: str,bucket: str) -> str:
    expected=f"s3://{bucket}/"
    if not prefix.startswith(expected):
        raise PublicationError("metadata runtime prefix is outside the exact artifact bucket")
    suffix=prefix[len(expected):].strip("/")
    if not suffix or ".." in suffix.split("/") or "\\" in suffix:
        raise PublicationError("metadata runtime prefix is malformed")
    return suffix


def _phase6_metadata_receipt_path(profile: str, run_id: str | None = None) -> Path | None:
    if profile in PHASE6_RUN_SCOPED_PROFILES:
        planned,_=_phase6_planned_binding()
        if run_id not in {planned.get("bootstrapRunId"),planned.get("laterRunId")}:
            return None
        return PHASE6_METADATA_RECEIPT_ROOT/f"{profile}.{run_id}.receipt.actual.json"
    if profile in PHASE6_NEW_PROFILE_RECEIPTS:
        return PHASE6_NEW_PROFILE_RECEIPTS[profile]
    if profile in PHASE6_POSTAPPLY_PROFILES:
        planned,_=_phase6_planned_binding()
        if run_id not in {planned.get("bootstrapRunId"),planned.get("laterRunId")}:
            return None
        return PHASE6_METADATA_RECEIPT_ROOT/f"{profile}.{run_id}.receipt.actual.json"
    return PHASE6_METADATA_RECEIPT_PATHS.get(profile)


def build_phase6_metadata_scope(inventory_path: Path,inventory_sha256: str,profile: str) -> dict[str,Any]:
    inventory,planned,objects=_read_phase6_metadata_inventory(inventory_path,inventory_sha256,profile)
    buckets=_safe_projection_buckets(); context=_execution_context_bindings()
    if buckets["artifacts"]!=inventory["bucket"]:
        raise PublicationError("metadata inventory artifact bucket differs from fixed account projection")
    total=sum(row["bytes"] for row in objects); count=len(objects)
    max_count,max_object,max_total=PHASE6_METADATA_LIMITS[profile]
    preflight=1+3*len(buckets); calls=preflight+3*count
    gb=total/1_000_000_000; estimate=(gb*0.023*30/28+2*gb*0.20+0.01)*1.10
    return {"schema":RUNTIME_BATCH_SCOPE_SCHEMA,"batchKind":PHASE6_METADATA_BATCH_KIND,
        "status":"PREPARED_NOT_AUTHORIZED","metadataProfile":profile,"account":ACCOUNT,"region":REGION,"profile":PROFILE,
        "runtimePrefix":inventory["runtimePrefix"],"executionContext":context,"kmsKeyArn":S3_KMS_ARN,"objects":objects,
        "sourceEvidence":{"metadataInventoryPath":str(inventory_path),"metadataInventorySha256":inventory_sha256,
            "ownerInventorySchema":PHASE6_METADATA_SCHEMA,"plannedPrefixSha256":sha_file(PHASE6_PLANNED_PREFIX_PATH)[0],
            "plannedRunId":inventory["runId"],"sourceCommit":inventory["sourceCommit"],
            "clusterId":inventory["clusterId"],"planSha256":inventory["planSha256"],
            "ownerInventoryStatus":inventory["status"],"noRuntimeUseAuthority":True,
            "profileRoles":list(_phase6_inventory_role_schema(profile))},
        "limits":{"maxObjects":max_count,"maxObjectBytes":max_object,"maxTotalBytes":max_total,
            "exactPutCalls":count,"exactVersionGetCalls":count,"currentObjectGetCalls":count,
            "bucketVersioningCalls":len(buckets),"bucketEncryptionCalls":len(buckets),"bucketLifecycleCalls":len(buckets),
            "stsCalls":1,"maxTotalAwsApiCalls":calls,"maxRetries":0,"maxElapsedSeconds":600,
            "maxUploadBytes":total,"maxReadbackBytes":2*total+2*count,
            "readbackEofSentinelBytesPerGet":READBACK_SENTINEL_BYTES_PER_GET,
            "s3KmsRequestPlanningCount":3*count,"s3KmsPlanningCountIsMeasuredOrHardApiCap":False},
        "seal":{"statusAfterPublication":"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN","publisherMutatesBucketPolicy":False,
            "requiredBeforeHdfsOrEmrUse":False,"runtimeUseAuthority":"NOT_GRANTED_BY_PUBLICATION_RECEIPT; separate reviewed runtime decision required",
            "policyObjectResources":{"artifacts":sorted(f"arn:aws:s3:::{buckets['artifacts']}/{x['key']}" for x in objects)},
            "requiredActions":SSE_MUTATION_ACTIONS,"denialPrincipal":"*","requiredSid":"DenyMutationOfPhase15CampaignArtifacts",
            "freezeOperatorArn":FREEZE_OPERATOR_ARN,"requiredBucketControlSid":"DenyCampaignBucketControlMutationExceptExactOperator",
            "requiredBucketControlActions":BUCKET_GUARD_ACTIONS,"requiredTransportDenySid":TRANSPORT_DENY_SID,
            "privilegedPolicyAdministratorCanStillChangeProtection":True},
        "retention":{"maxStoredBytes":total,"objectRetention":"PRESERVE_FOR_CAMPAIGN_AND_GRADING; no automatic expiry or deletion",
            "retentionDurationDays":None,"storageCostBound":"duration and resulting charge remain unbounded until separate approved cleanup/lifecycle decision"},
        "costEstimate":{"planningEstimateUsd":int(estimate*10+0.999999999)/10,"planningOnly":True,
            "basis":"30-day Ohio Standard storage at 0.023 USD/GB-month plus two full-readback transfers at the existing conservative 0.20 USD/GB planning proxy, USD 0.01 request/KMS reserve and 10 percent rounding; within existing IO reserve, not a cap or headroom claim.",
            "storageDurationEnforced":False,"notBillingCapOrHeadroom":True,
            "rateEvidencePath":"C:/s6lc261114/target/phase15-cost-model-readiness-20261125-01/campaign-artifact-cost-preparation-20261126-01/S3-OHIO-SELECTED-RATES.actual.json",
            "rateEvidenceSha256":"990be68911ce3e4e03c938eef15426cffcbbe336c3cad8e2f040c6a7eff78360",
            "rateCatalogSha256":"5b735764ba807f4210b6e2583383411b33cab2dfd3cd49291d404af2fe3f640e"},
        "personalHumanApproval":False}


def _verify_phase6_metadata_scope(scope:dict[str,Any]) -> tuple[dict[str,str],list[dict[str,Any]]]:
    evidence=scope.get("sourceEvidence")
    if not isinstance(evidence,dict): raise PublicationError("metadata scope lacks owner inventory binding")
    inventory_path=Path(evidence.get("metadataInventoryPath",""))
    expected=build_phase6_metadata_scope(inventory_path,evidence.get("metadataInventorySha256",""),scope.get("metadataProfile"))
    if any(scope.get(k)!=v for k,v in expected.items() if k!="status"):
        raise PublicationError("metadata scope differs from fixed inventory-derived publication scope")
    return _safe_projection_buckets(),expected["objects"]


def _canonical_policy_sha(policy_raw: str) -> tuple[str, dict[str, Any]]:
    try:
        policy = json.loads(policy_raw)
    except (TypeError, json.JSONDecodeError) as exc:
        raise PublicationError("bucket policy readback is not valid JSON") from exc
    if not isinstance(policy, dict) or not isinstance(policy.get("Statement"), list):
        raise PublicationError("bucket policy readback has no statements")
    canonical = (json.dumps(policy, sort_keys=True, separators=(",", ":")) + "\n").encode()
    return sha_bytes(canonical), policy


def _required_deny(scope: dict[str, Any], bucket_class: str) -> dict[str, Any]:
    return {
        "Sid": scope["seal"]["requiredSid"], "Effect": "Deny", "Principal": "*",
        "Action": scope["seal"]["requiredActions"],
        "Resource": scope["seal"]["policyObjectResources"][bucket_class],
    }


def _required_bucket_control_deny(scope: dict[str, Any], bucket_class: str) -> dict[str, Any]:
    bucket = next(x["bucket"] for x in scope["objects"] if x["bucketClass"] == bucket_class)
    return {
        "Sid": scope["seal"]["requiredBucketControlSid"], "Effect": "Deny", "Principal": "*",
        "Action": scope["seal"]["requiredBucketControlActions"],
        "Resource": f"arn:aws:s3:::{bucket}",
        "Condition": {"ArnNotEquals": {"aws:PrincipalArn": scope["seal"]["freezeOperatorArn"]}},
    }


def _required_transport_deny(scope: dict[str, Any], bucket_class: str) -> dict[str, Any]:
    bucket = next(x["bucket"] for x in scope["objects"] if x["bucketClass"] == bucket_class)
    bucket_arn = f"arn:aws:s3:::{bucket}"
    return {
        "Sid": scope["seal"]["requiredTransportDenySid"], "Effect": "Deny", "Principal": "*",
        "Action": "s3:*", "Resource": [bucket_arn, bucket_arn + "/*"],
        "Condition": {"Bool": {"aws:SecureTransport": "false"}},
    }


def _validate_scope(scope: dict[str, Any]) -> tuple[dict[str, str], list[dict[str, Any]]]:
    runtime_batch = scope.get("schema") == RUNTIME_BATCH_SCOPE_SCHEMA
    runtime_kind = scope.get("batchKind") if runtime_batch else None
    if not runtime_batch:
        expected = build_scope()
    elif runtime_kind == RUNTIME_BATCH_KIND:
        expected = build_runtime_scope()
    elif runtime_kind == PRECLUSTER_FIXED_BATCH_KIND:
        expected = build_precluster_fixed_scope()
    elif runtime_kind == RUNTIME_OPS_TOOLS_BATCH_KIND:
        expected = build_runtime_ops_tools_scope()
    elif runtime_kind == PHASE6_METADATA_BATCH_KIND:
        expected = build_phase6_metadata_scope(Path(scope.get("sourceEvidence",{}).get("metadataInventoryPath","")),
            scope.get("sourceEvidence",{}).get("metadataInventorySha256",""),scope.get("metadataProfile"))
    else:
        raise PublicationError("runtime publication batch kind is outside the exact fixed allowlist")
    status = scope.get("status")
    for key, value in expected.items():
        if key == "status":
            continue
        if scope.get(key) != value:
            raise PublicationError(f"approved scope differs from fixed candidate at {key}")
    if status != "COORDINATOR_APPROVED_EXACT_PUBLICATION":
        raise PublicationError("scope lacks an exact coordinator-approved publication decision")
    # Re-run source hashes immediately before any cloud call.
    if runtime_batch:
        if runtime_kind == RUNTIME_BATCH_KIND:
            buckets, objects, _ = _verify_runtime_sources()
        elif runtime_kind == PRECLUSTER_FIXED_BATCH_KIND:
            buckets, objects, _ = _verify_precluster_fixed_sources()
        elif runtime_kind == RUNTIME_OPS_TOOLS_BATCH_KIND:
            buckets, objects, _ = _verify_runtime_ops_tool_sources()
        else:
            buckets, objects = _verify_phase6_metadata_scope(scope)
    else:
        buckets, objects = _verify_source_evidence()
    if scope["objects"] != objects:
        raise PublicationError("approved scope artifact bytes changed after review")
    return buckets, objects


def _utc(value: str) -> datetime:
    if not isinstance(value, str):
        raise PublicationError("decision expiry timestamp is missing")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PublicationError("decision expiry timestamp is invalid") from exc
    if dt.tzinfo is None:
        raise PublicationError("decision expiry must include a timezone")
    return dt.astimezone(timezone.utc)


def _verify_approval(approval: dict[str, Any], scope_sha: str, scope: dict[str, Any], now: datetime) -> None:
    required = {"schema", "decision", "scopeSha256", "account", "region", "profile", "issuedUtc", "expiresAtUtc", "maxApiCalls", "maxElapsedSeconds"}
    if set(approval) != required:
        raise PublicationError("coordinator decision fields are not the exact supported shape")
    limits = scope.get("limits", {})
    if (approval["schema"] != "scholarchain.phase15-campaign-publication-decision.v1"
            or approval["decision"] != "COORDINATOR_APPROVED_ONE_ATTEMPT"
            or approval["scopeSha256"] != scope_sha
            or (approval["account"], approval["region"], approval["profile"]) != (ACCOUNT, REGION, PROFILE)
            or approval["maxApiCalls"] != limits.get("maxTotalAwsApiCalls")
            or approval["maxElapsedSeconds"] != limits.get("maxElapsedSeconds")):
        raise PublicationError("coordinator decision does not match this exact scope or operation bounds")
    expiry = _utc(approval["expiresAtUtc"])
    issue = _utc(approval["issuedUtc"])
    if issue > now.astimezone(timezone.utc) or expiry <= now.astimezone(timezone.utc) or expiry <= issue:
        raise PublicationError("coordinator decision is not currently valid")


def _atomic_receipt(path: Path, data: dict[str, Any], *, initial: bool = False) -> None:
    owner_root = OWNER_ROOT.resolve()
    resolved = path.resolve(strict=False)
    if owner_root not in resolved.parents:
        raise PublicationError("all candidate outputs must remain under the task-owned evidence directory")
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise PublicationError("receipt path may not be a symlink")
    if initial and path.exists():
        raise PublicationError("receipt output already exists; use a fresh attempt path")
    temp = path.with_name(path.name + f".{os.getpid()}.tmp")
    if temp.exists() or temp.is_symlink():
        raise PublicationError("receipt temporary path already exists")
    raw = (json.dumps(data, sort_keys=True, indent=2) + "\n").encode("utf-8")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        if initial and path.exists():
            raise PublicationError("receipt output appeared concurrently")
        os.replace(temp, path)
    finally:
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass


class _CallBudget:
    def __init__(self, deadline: float, clock: Callable[[], float] = time.monotonic,
                 guard: Callable[[], None] | None = None, max_calls: int = MAX_API_CALLS):
        self.deadline, self.clock, self.count, self.guard, self.max_calls = deadline, clock, 0, guard, max_calls

    def call(self, fn: Callable[..., Any], **kwargs: Any) -> Any:
        if self.clock() >= self.deadline:
            raise PublicationError("overall publication time bound expired")
        if self.guard is not None:
            self.guard()
        if self.count >= self.max_calls:
            raise PublicationError("AWS API call ceiling reached")
        self.count += 1
        result = fn(**kwargs)
        if self.clock() >= self.deadline:
            raise PublicationError("overall publication time bound expired after API call; outcome may be partial")
        if self.guard is not None:
            self.guard()
        return result


def _validate_bucket_policy(s3: Any, bucket: str, bucket_class: str, expected_sha: str, scope: dict[str, Any], calls: _CallBudget) -> None:
    response = calls.call(s3.get_bucket_policy, Bucket=bucket, ExpectedBucketOwner=ACCOUNT)
    observed_sha, parsed = _canonical_policy_sha(response.get("Policy"))
    if observed_sha != expected_sha:
        raise PublicationError(f"Terraform-managed {bucket_class} bucket policy hash mismatch")
    statements = parsed["Statement"]
    required = (_required_transport_deny(scope, bucket_class), _required_deny(scope, bucket_class),
                _required_bucket_control_deny(scope, bucket_class))
    if any(not any(statement == wanted for statement in statements) for wanted in required):
        raise PublicationError(f"Terraform-managed {bucket_class} bucket policy lacks the exact object and bucket-control denies")


def _validate_lifecycle(document: dict[str, Any], objects: list[dict[str, Any]], bucket_class: str) -> None:
    rules = document.get("Rules", [])
    if not isinstance(rules, list):
        raise PublicationError(f"{bucket_class} bucket lifecycle response has an invalid Rules field")
    keys = [item["key"] for item in objects if item["bucketClass"] == bucket_class]
    destructive = ("Expiration", "NoncurrentVersionExpiration", "Transitions",
                   "NoncurrentVersionTransitions", "AbortIncompleteMultipartUpload")
    for rule in rules:
        if not isinstance(rule, dict) or rule.get("Status") != "Enabled":
            continue
        filt = rule.get("Filter")
        if filt is None:
            prefix = rule.get("Prefix", "")
        elif not isinstance(filt, dict) or set(filt) - {"Prefix"}:
            raise PublicationError(f"{bucket_class} bucket has an enabled non-prefix lifecycle filter; target effect cannot be proved")
        else:
            prefix = filt.get("Prefix", "")
        if not isinstance(prefix, str):
            raise PublicationError(f"{bucket_class} bucket has an invalid lifecycle prefix")
        if any(rule.get(action) is not None for action in destructive) and any(key.startswith(prefix) for key in keys):
            raise PublicationError(f"{bucket_class} bucket lifecycle action overlaps an approved campaign key")


def execute(scope: dict[str, Any], approval: dict[str, Any], scope_raw: bytes, approval_raw: bytes,
            receipt_path: Path, session: Any, *, now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
            monotonic_fn: Callable[[], float] = time.monotonic, client_config: Any = None) -> dict[str, Any]:
    scope_sha, approval_sha = sha_bytes(scope_raw), sha_bytes(approval_raw)
    buckets, objects = _validate_scope(scope)
    limits = scope["limits"]
    runtime_batch = scope["schema"] == RUNTIME_BATCH_SCOPE_SCHEMA
    readback_budget = _ReadbackBudget(scope["limits"]["maxReadbackBytes"])
    _verify_approval(approval, scope_sha, scope, now_fn())
    if os.environ.get("SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED") != "YES":
        raise PublicationError("explicit one-attempt execution switch is required")
    started = monotonic_fn()
    deadline = started + limits["maxElapsedSeconds"]
    decision_expiry = _utc(approval["expiresAtUtc"])
    def decision_guard() -> None:
        if now_fn().astimezone(timezone.utc) >= decision_expiry:
            raise PublicationError("coordinator decision expired during publication")
    calls = _CallBudget(deadline, monotonic_fn, decision_guard, max_calls=limits["maxTotalAwsApiCalls"])
    receipt: dict[str, Any] = {
        "schema": RUNTIME_BATCH_RECEIPT_SCHEMA if runtime_batch else "scholarchain.phase15-campaign-artifact-publication-receipt.v1",
        "status": "PREFLIGHT_STARTED", "attempt": "ONE_ATTEMPT_NO_RETRY",
        "scopeSha256": scope_sha, "decisionSha256": approval_sha,
        "account": ACCOUNT, "region": REGION, "profile": PROFILE,
        "startedUtc": now_fn().astimezone(timezone.utc).isoformat(),
        "maxApiCalls": limits["maxTotalAwsApiCalls"], "apiCallsStarted": 0,
        "maxReadbackStreamBytes": readback_budget.limit, "readbackStreamBytes": 0,
        "objects": [{**item, "putStatus": "NOT_STARTED", "versionId": None, "readbackStatus": "NOT_STARTED"} for item in objects],
        "freezePolicyWrites": 0, "deleteCalls": 0,
    }
    if runtime_batch:
        receipt["batchKind"] = scope["batchKind"]
        if scope["batchKind"] == PHASE6_METADATA_BATCH_KIND:
            receipt["metadataProfile"] = scope.get("metadataProfile")
            receipt["inventorySha256"] = scope.get("sourceEvidence",{}).get("metadataInventorySha256")
    _atomic_receipt(receipt_path, receipt, initial=True)
    try:
        client_kwargs = {"config": client_config} if client_config is not None else {}
        sts = session.client("sts", **client_kwargs)
        identity = calls.call(sts.get_caller_identity)
        receipt["apiCallsStarted"] = calls.count
        arn = identity.get("Arn", "")
        if identity.get("Account") != ACCOUNT or not isinstance(arn, str) or not arn.startswith(ROLE_PREFIX):
            raise PublicationError("fresh STS identity is outside the exact approved account/role")
        receipt["identity"] = {"account": identity["Account"], "arn": arn}
        receipt["status"] = "IDENTITY_VERIFIED"
        _atomic_receipt(receipt_path, receipt)

        s3 = session.client("s3", **client_kwargs)
        seen_buckets: set[str] = set()
        for bucket_class in ("raw", "artifacts"):
            bucket = buckets[bucket_class]
            if bucket in seen_buckets:
                continue
            seen_buckets.add(bucket)
            versioning = calls.call(s3.get_bucket_versioning, Bucket=bucket, ExpectedBucketOwner=ACCOUNT)
            receipt["apiCallsStarted"] = calls.count
            if versioning.get("Status") != "Enabled":
                raise PublicationError(f"{bucket_class} bucket versioning is not Enabled")
            encryption = calls.call(s3.get_bucket_encryption, Bucket=bucket, ExpectedBucketOwner=ACCOUNT)
            receipt["apiCallsStarted"] = calls.count
            rules = encryption.get("ServerSideEncryptionConfiguration", {}).get("Rules", [])
            matches = [rule for rule in rules if rule.get("ApplyServerSideEncryptionByDefault", {}).get("SSEAlgorithm") == "aws:kms" and rule.get("ApplyServerSideEncryptionByDefault", {}).get("KMSMasterKeyID") == S3_KMS_ARN]
            if len(matches) != 1:
                raise PublicationError(f"{bucket_class} bucket default encryption differs from the exact foundation KMS key")
            lifecycle = calls.call(s3.get_bucket_lifecycle_configuration, Bucket=bucket, ExpectedBucketOwner=ACCOUNT)
            receipt["apiCallsStarted"] = calls.count
            _validate_lifecycle(lifecycle, objects, bucket_class)
            _atomic_receipt(receipt_path, receipt)

        receipt["status"] = "PUBLISHING"
        _atomic_receipt(receipt_path, receipt)
        for index, item in enumerate(objects):
            out = receipt["objects"][index]
            local = Path(item["localPath"])
            actual_sha, actual_size = sha_file(local)
            if (actual_sha, actual_size) != (item["sha256"], item["bytes"]):
                raise PublicationError(f"local object changed immediately before PUT: {item['role']}")
            body = local.read_bytes()
            out["putStatus"] = "STARTING"
            receipt["apiCallsStarted"] = calls.count
            _atomic_receipt(receipt_path, receipt)
            try:
                put = calls.call(s3.put_object, Bucket=item["bucket"], Key=item["key"], Body=body,
                                 ExpectedBucketOwner=ACCOUNT, IfNoneMatch="*", ChecksumAlgorithm="SHA256",
                                 ChecksumSHA256=base64.b64encode(bytes.fromhex(actual_sha)).decode("ascii"),
                                 ServerSideEncryption="aws:kms", SSEKMSKeyId=S3_KMS_ARN)
            except Exception:
                out["putStatus"] = "OUTCOME_UNKNOWN_STOP_NO_RETRY"
                receipt["status"] = "PARTIAL_OR_UNKNOWN_STOP_NO_RETRY"
                receipt["apiCallsStarted"] = calls.count
                _atomic_receipt(receipt_path, receipt)
                raise
            calls_count = calls.count
            version = put.get("VersionId")
            out.update({"putStatus": "SUCCEEDED", "versionId": version,
                        "putServerSideEncryption": put.get("ServerSideEncryption"),
                        "putKmsKeyId": put.get("SSEKMSKeyId"), "readbackStatus": "PENDING"})
            receipt["apiCallsStarted"] = calls_count
            receipt["status"] = "READBACK_PENDING_OR_INCOMPLETE"
            _atomic_receipt(receipt_path, receipt)
            if not isinstance(version, str) or not version or version == "null":
                raise PublicationError("PUT returned no concrete VersionId; receipt retained and no retry allowed")
            if put.get("ServerSideEncryption") != "aws:kms" or put.get("SSEKMSKeyId") not in (S3_KMS_ARN, S3_KMS_ARN.rsplit("/", 1)[-1]):
                raise PublicationError("PUT response does not confirm the exact foundation KMS key")
            exact = calls.call(s3.get_object, Bucket=item["bucket"], Key=item["key"], VersionId=version, ExpectedBucketOwner=ACCOUNT)
            receipt["apiCallsStarted"] = calls.count
            if exact.get("ServerSideEncryption") != "aws:kms" or exact.get("SSEKMSKeyId") not in (S3_KMS_ARN, S3_KMS_ARN.rsplit("/", 1)[-1]):
                raise PublicationError(f"exact VersionId readback has unexpected encryption metadata for {item['role']}")
            exact_version, exact_hash, exact_bytes = _read_object(exact, item["bytes"], readback_budget)
            receipt["readbackStreamBytes"] = readback_budget.bytes
            if (exact_version, exact_hash, exact_bytes) != (version, actual_sha, actual_size):
                raise PublicationError(f"exact VersionId full GET mismatch for {item['role']}")
            current = calls.call(s3.get_object, Bucket=item["bucket"], Key=item["key"], ExpectedBucketOwner=ACCOUNT)
            receipt["apiCallsStarted"] = calls.count
            if current.get("ServerSideEncryption") != "aws:kms" or current.get("SSEKMSKeyId") not in (S3_KMS_ARN, S3_KMS_ARN.rsplit("/", 1)[-1]):
                raise PublicationError(f"current object readback has unexpected encryption metadata for {item['role']}")
            current_version, current_hash, current_bytes = _read_object(current, item["bytes"], readback_budget)
            receipt["readbackStreamBytes"] = readback_budget.bytes
            if (current_version, current_hash, current_bytes) != (version, actual_sha, actual_size):
                raise PublicationError(f"current unversioned object differs from exact published VersionId for {item['role']}")
            out.update({"readbackStatus": "PASS", "readbackSha256": exact_hash, "readbackBytes": exact_bytes,
                        "currentVersionId": current_version, "currentSha256": current_hash, "currentBytes": current_bytes})
            receipt["apiCallsStarted"] = calls.count
            _atomic_receipt(receipt_path, receipt)
        if calls.count != limits["maxTotalAwsApiCalls"] or monotonic_fn() - started > limits["maxElapsedSeconds"]:
            raise PublicationError("actual API count or elapsed time differs from the exact bounded envelope")
        receipt["status"] = "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN"
        if runtime_batch:
            receipt["runtimeUseAuthorization"] = "NOT_GRANTED_BY_PUBLICATION_RECEIPT; separate reviewed runtime decision is required"
            receipt["policyFreezeRequiredByPublicationScope"] = False
        else:
            receipt["sealReadiness"] = "PENDING_EXACT_TERRAFORM_MANAGED_POLICY_VERIFICATION"
            receipt["hdfsOrEmrUseAllowedByThisReceipt"] = False
        receipt["finishedUtc"] = now_fn().astimezone(timezone.utc).isoformat()
        receipt["apiCallsStarted"] = calls.count
        receipt["elapsedSeconds"] = round(monotonic_fn() - started, 3)
        _atomic_receipt(receipt_path, receipt)
        return receipt
    except Exception as exc:
        receipt["status"] = receipt.get("status") if receipt.get("status") == "PARTIAL_OR_UNKNOWN_STOP_NO_RETRY" else "STOPPED_NO_RETRY"
        receipt["failureClass"] = type(exc).__name__
        receipt["failureMessage"] = str(exc)[:240] if isinstance(exc, PublicationError) else "nonlocal runtime/API exception; no retry was attempted"
        receipt["apiCallsStarted"] = calls.count
        receipt["readbackStreamBytes"] = readback_budget.bytes
        try:
            _atomic_receipt(receipt_path, receipt)
        finally:
            raise


class _ReadbackBudget:
    """One application-stream byte budget shared by all twelve S3 GETs."""

    def __init__(self, limit: int):
        if type(limit) is not int or limit <= 0:
            raise PublicationError("aggregate readback byte limit is invalid")
        self.limit = limit
        self.bytes = 0

    def read(self, stream: Any, requested: int) -> bytes:
        remaining = self.limit - self.bytes
        if remaining <= 0:
            raise PublicationError("aggregate S3 readback stream-byte limit exhausted")
        size = min(requested, remaining)
        block = stream.read(size)
        if block is None:
            raise PublicationError("S3 response body returned no read result")
        if not isinstance(block, bytes):
            raise PublicationError("S3 response body returned a non-bytes block")
        self.bytes += len(block)
        if len(block) > size:
            raise PublicationError("S3 response body exceeded the bounded read request")
        if self.bytes > self.limit:
            raise PublicationError("aggregate S3 readback stream-byte limit exceeded")
        return block


def _read_object(response: dict[str, Any], expected_bytes: int,
                 budget: _ReadbackBudget) -> tuple[str | None, str, int]:
    version = response.get("VersionId")
    content_length = response.get("ContentLength")
    stream = response.get("Body")
    if stream is None:
        raise PublicationError("S3 GET omitted response body")
    digest, total = hashlib.sha256(), 0
    try:
        if type(expected_bytes) is not int or expected_bytes < 0:
            raise PublicationError("expected S3 object byte count is invalid")
        if type(content_length) is not int or content_length != expected_bytes:
            raise PublicationError("S3 GET ContentLength differs from the exact expected object byte count")
        while True:
            object_remaining = expected_bytes - total
            requested = min(1024 * 1024, object_remaining + READBACK_SENTINEL_BYTES_PER_GET)
            block = budget.read(stream, requested)
            if not block:
                if total != expected_bytes:
                    raise PublicationError("S3 response body ended before the exact expected object byte count")
                break
            total += len(block)
            if total > expected_bytes:
                raise PublicationError("S3 response body exceeds the exact expected object byte count")
            digest.update(block)
    finally:
        close = getattr(stream, "close", None)
        if callable(close):
            close()
    return version, digest.hexdigest(), total


def verify_effective_seal(scope: dict[str, Any], scope_sha256: str,
                          publication_receipt: dict[str, Any],
                          publication_receipt_sha256: str,
                          expected_policy_sha: dict[str, str], s3: Any,
                          calls: _CallBudget) -> dict[str, Any]:
    """Read-only follow-up; never installs or changes Terraform-owned policy."""
    buckets, objects = _validate_scope(scope)
    if (publication_receipt.get("scopeSha256") != scope_sha256
            or publication_receipt.get("account") != ACCOUNT
            or publication_receipt.get("region") != REGION
            or publication_receipt.get("profile") != PROFILE
            or publication_receipt.get("apiCallsStarted") != MAX_API_CALLS):
        raise PublicationError("publication receipt is not bound to this exact reviewed scope")
    if publication_receipt.get("status") != "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN":
        raise PublicationError("seal check requires the exact completed but not-yet-frozen publication receipt")
    receipt_objects = publication_receipt.get("objects")
    if not isinstance(receipt_objects, list) or len(receipt_objects) != 6:
        raise PublicationError("publication receipt lacks the exact six-object inventory")
    for expected, actual in zip(objects, receipt_objects, strict=True):
        if not isinstance(actual, dict) or any(actual.get(k) != expected.get(k) for k in ("role", "bucket", "key", "uri", "sha256", "bytes")):
            raise PublicationError("publication receipt inventory differs from the fixed six-object scope")
        if (actual.get("putStatus") != "SUCCEEDED" or actual.get("readbackStatus") != "PASS"
                or actual.get("currentVersionId") != actual.get("versionId")
                or actual.get("readbackSha256") != expected["sha256"]
                or actual.get("readbackBytes") != expected["bytes"]
                or actual.get("currentSha256") != expected["sha256"]
                or actual.get("currentBytes") != expected["bytes"]):
            raise PublicationError("publication receipt does not prove exact and current full-byte readback")
    if set(expected_policy_sha) != {"raw", "artifacts"} or any(not isinstance(v, str) or not SHA_RE.fullmatch(v) for v in expected_policy_sha.values()):
        raise PublicationError("seal verification needs exact canonical policy SHA-256 values for both buckets")
    result: dict[str, Any] = {
        "schema": "scholarchain.phase15-campaign-artifact-seal-verification.v1",
        "status": "VERIFYING_TERRAFORM_MANAGED_POLICY", "scopeSha256": scope_sha256,
        "publicationReceiptSha256": publication_receipt_sha256, "bucketPolicies": {}, "policyMutationCalls": 0,
        "objectMutationCalls": 0, "privilegedPolicyAdministratorCanStillChangeProtection": True,
    }
    for bucket_class in ("raw", "artifacts"):
        _validate_bucket_policy(s3, buckets[bucket_class], bucket_class, expected_policy_sha[bucket_class], scope, calls)
        result["bucketPolicies"][bucket_class] = {
            "bucket": buckets[bucket_class], "canonicalSha256": expected_policy_sha[bucket_class],
            "requiredExactObjectMutationDeny": "PASS",
        }
    result["status"] = "FROZEN_POLICY_VERIFIED"
    result["hdfsOrEmrUseAllowedByThisReceipt"] = True
    return result


def _verify_seal_decision(decision: dict[str, Any], scope_sha: str, receipt_sha: str,
                          now: datetime) -> None:
    required = {"schema", "decision", "scopeSha256", "publicationReceiptSha256", "account", "region", "profile",
                "expectedBucketPolicySha256", "issuedUtc", "expiresAtUtc", "maxApiCalls", "maxElapsedSeconds"}
    if set(decision) != required:
        raise PublicationError("seal decision does not have the exact supported read-only shape")
    policies = decision["expectedBucketPolicySha256"]
    if (decision["schema"] != "scholarchain.phase15-campaign-seal-decision.v1"
            or decision["decision"] != "COORDINATOR_APPROVED_READ_ONLY_SEAL_CHECK"
            or decision["scopeSha256"] != scope_sha or decision["publicationReceiptSha256"] != receipt_sha
            or (decision["account"], decision["region"], decision["profile"]) != (ACCOUNT, REGION, PROFILE)
            or not isinstance(policies, dict) or set(policies) != {"raw", "artifacts"}
            or any(not isinstance(v, str) or not SHA_RE.fullmatch(v) for v in policies.values())
            or decision["maxApiCalls"] != MAX_SEAL_READ_CALLS or decision["maxElapsedSeconds"] != 120):
        raise PublicationError("seal decision differs from exact scope, receipt, identity, or read-only bounds")
    issue, expiry = _utc(decision["issuedUtc"]), _utc(decision["expiresAtUtc"])
    now_utc = now.astimezone(timezone.utc)
    if issue > now_utc or expiry <= now_utc or expiry <= issue:
        raise PublicationError("read-only seal decision is not currently valid")


def _write_prepared(path: Path) -> dict[str, Any]:
    if OWNER_ROOT.resolve() not in path.resolve(strict=False).parents:
        raise PublicationError("prepared scope output must remain under the task-owned evidence directory")
    if path.exists() or path.is_symlink():
        raise PublicationError("prepared scope path exists; use a new immutable path")
    scope = build_scope()
    _atomic_receipt(path, scope, initial=True)
    return {"status": scope["status"], "scopePath": str(path), "scopeSha256": sha_bytes(path.read_bytes()),
            "objectCount": len(scope["objects"]), "totalBytes": scope["limits"]["maxUploadBytes"],
            "maxApiCalls": MAX_API_CALLS, "noAwsCalls": True}


def _write_runtime_prepared(path: Path, batch_kind: str = RUNTIME_BATCH_KIND) -> dict[str, Any]:
    if OWNER_ROOT.resolve() not in path.resolve(strict=False).parents:
        raise PublicationError("prepared runtime scope output must remain under the task-owned evidence directory")
    if path.exists() or path.is_symlink():
        raise PublicationError("prepared runtime scope path exists; use a new immutable path")
    if batch_kind == RUNTIME_BATCH_KIND:
        scope = build_runtime_scope()
    elif batch_kind == PRECLUSTER_FIXED_BATCH_KIND:
        scope = build_precluster_fixed_scope()
    elif batch_kind == RUNTIME_OPS_TOOLS_BATCH_KIND:
        scope = build_runtime_ops_tools_scope()
    else:
        raise PublicationError("runtime preparation batch kind is outside the exact fixed allowlist")
    _atomic_receipt(path, scope, initial=True)
    return {"status": scope["status"], "batchKind": scope["batchKind"],
            "scopePath": str(path), "scopeSha256": sha_bytes(path.read_bytes()),
            "objectCount": len(scope["objects"]), "totalBytes": scope["limits"]["maxUploadBytes"],
            "maxApiCalls": scope["limits"]["maxTotalAwsApiCalls"], "noAwsCalls": True}



def _write_metadata_prepared(path: Path, inventory_path: Path, inventory_sha256: str, profile: str) -> dict[str,Any]:
    if OWNER_ROOT.resolve() not in path.resolve(strict=False).parents:
        raise PublicationError("prepared metadata scope must remain under the task-owned evidence directory")
    if path.exists() or path.is_symlink():
        raise PublicationError("prepared metadata scope path exists; use a fresh immutable path")
    scope=build_phase6_metadata_scope(inventory_path,inventory_sha256,profile)
    _atomic_receipt(path,scope,initial=True)
    return {"status":scope["status"],"batchKind":scope["batchKind"],"metadataProfile":profile,
            "scopePath":str(path),"scopeSha256":sha_bytes(path.read_bytes()),"objectCount":len(scope["objects"]),
            "totalBytes":scope["limits"]["maxUploadBytes"],"maxApiCalls":scope["limits"]["maxTotalAwsApiCalls"],"noAwsCalls":True}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    prepare = sub.add_parser("prepare", help="write a fixed offline scope; makes no AWS calls")
    prepare.add_argument("--output", type=Path, required=True)
    runtime_prepare = sub.add_parser("prepare-runtime", help="write one exact fixed runtime-batch scope; makes no AWS calls")
    runtime_prepare.add_argument("--output", type=Path, required=True)
    runtime_prepare.add_argument("--batch", choices=(RUNTIME_BATCH_KIND, PRECLUSTER_FIXED_BATCH_KIND,
                                                      RUNTIME_OPS_TOOLS_BATCH_KIND),
                                 default=RUNTIME_BATCH_KIND)
    metadata_prepare = sub.add_parser("prepare-metadata", help="prepare one exact owner-inventory-bound Phase6 JSON role batch")
    metadata_prepare.add_argument("--inventory", type=Path, required=True)
    metadata_prepare.add_argument("--inventory-sha256", required=True)
    metadata_prepare.add_argument("--profile", choices=tuple(PHASE6_METADATA_PROFILES), required=True)
    metadata_prepare.add_argument("--output", type=Path, required=True)
    run = sub.add_parser("publish-approved", help="one exact approved publication attempt")
    run.add_argument("--scope", type=Path, required=True)
    run.add_argument("--scope-sha256", required=True)
    run.add_argument("--decision", type=Path, required=True)
    run.add_argument("--decision-sha256", required=True)
    run.add_argument("--receipt", type=Path, required=True)
    run.add_argument("--execute", action="store_true")
    runtime_run = sub.add_parser("publish-runtime-approved", help="one exact approved closed runtime-batch publication attempt")
    runtime_run.add_argument("--scope", type=Path, required=True)
    runtime_run.add_argument("--scope-sha256", required=True)
    runtime_run.add_argument("--decision", type=Path, required=True)
    runtime_run.add_argument("--decision-sha256", required=True)
    runtime_run.add_argument("--receipt", type=Path, required=True)
    runtime_run.add_argument("--execute", action="store_true")
    seal = sub.add_parser("verify-seal-approved", help="one exact read-only verification of Terraform-managed object freezes")
    seal.add_argument("--scope", type=Path, required=True)
    seal.add_argument("--scope-sha256", required=True)
    seal.add_argument("--publication-receipt", type=Path, required=True)
    seal.add_argument("--publication-receipt-sha256", required=True)
    seal.add_argument("--decision", type=Path, required=True)
    seal.add_argument("--decision-sha256", required=True)
    seal.add_argument("--output", type=Path, required=True)
    seal.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command == "prepare":
            print(json.dumps(_write_prepared(args.output), sort_keys=True))
            return 0
        if args.command == "prepare-runtime":
            print(json.dumps(_write_runtime_prepared(args.output, args.batch), sort_keys=True))
            return 0
        if args.command == "prepare-metadata":
            print(json.dumps(_write_metadata_prepared(args.output,args.inventory,args.inventory_sha256,args.profile),sort_keys=True))
            return 0
        if args.command == "verify-seal-approved":
            if not args.execute:
                raise PublicationError("verify-seal-approved requires explicit --execute after exact coordinator review")
            pins = (args.scope_sha256, args.publication_receipt_sha256, args.decision_sha256)
            if any(not SHA_RE.fullmatch(x) for x in pins):
                raise PublicationError("scope, publication receipt, and decision SHA-256 values are required")
            paths = (args.scope, args.publication_receipt, args.decision)
            if any(p.is_symlink() or p.resolve() != p.absolute() for p in paths) or args.output.exists():
                raise PublicationError("seal inputs must be direct files and output path must be fresh")
            if OWNER_ROOT.resolve() not in args.output.resolve(strict=False).parents:
                raise PublicationError("seal output must remain under the task-owned evidence directory")
            scope_raw, publication_raw, decision_raw = (p.read_bytes() for p in paths)
            if tuple(map(sha_bytes, (scope_raw, publication_raw, decision_raw))) != pins:
                raise PublicationError("seal input bytes differ from external SHA-256 pins")
            scope, publication, decision = (
                _strict_canonical_object(raw, label)
                for raw, label in ((scope_raw, "seal scope"),
                                   (publication_raw, "seal publication receipt"),
                                   (decision_raw, "seal decision")))
            now = datetime.now(timezone.utc)
            _validate_scope(scope)
            _verify_seal_decision(decision, args.scope_sha256, args.publication_receipt_sha256, now)
            started = time.monotonic()
            deadline = started + 120
            receipt = {"schema": "scholarchain.phase15-campaign-artifact-seal-verification.v1",
                       "status": "VERIFYING_TERRAFORM_MANAGED_POLICY", "scopeSha256": args.scope_sha256,
                       "publicationReceiptSha256": args.publication_receipt_sha256,
                       "decisionSha256": args.decision_sha256, "account": ACCOUNT, "region": REGION,
                       "profile": PROFILE, "startedUtc": now.isoformat(), "maxApiCalls": MAX_SEAL_READ_CALLS,
                       "apiCallsStarted": 0, "policyMutationCalls": 0, "objectMutationCalls": 0}
            _atomic_receipt(args.output, receipt, initial=True)
            boto3, botocore, awscrt, Config = _load_pinned_sdk()
            cfg = Config(connect_timeout=10, read_timeout=30, retries={"total_max_attempts": 1, "mode": "standard"}, user_agent_extra="ScholarChain-Phase15-ExactCampaignSealCheck/1")
            session = boto3.Session(profile_name=PROFILE, region_name=REGION)
            sts, s3 = session.client("sts", config=cfg), session.client("s3", config=cfg)
            calls = _CallBudget(deadline, max_calls=MAX_SEAL_READ_CALLS,
                                guard=lambda: _verify_seal_decision(decision, args.scope_sha256, args.publication_receipt_sha256, datetime.now(timezone.utc)))
            try:
                identity = calls.call(sts.get_caller_identity)
                if identity.get("Account") != ACCOUNT or not isinstance(identity.get("Arn"), str) or not identity["Arn"].startswith(ROLE_PREFIX):
                    raise PublicationError("fresh STS identity is outside the exact approved account/role")
                receipt["identity"] = {"account": identity["Account"], "arn": identity["Arn"]}
                seal_result = verify_effective_seal(scope, args.scope_sha256, publication,
                                                    args.publication_receipt_sha256,
                                                    decision["expectedBucketPolicySha256"], s3, calls)
                receipt.update(seal_result)
                receipt["decisionSha256"] = args.decision_sha256
                receipt["apiCallsStarted"] = calls.count
                receipt["finishedUtc"] = datetime.now(timezone.utc).isoformat()
                receipt["elapsedSeconds"] = round(time.monotonic() - started, 3)
                _atomic_receipt(args.output, receipt)
            except Exception as exc:
                receipt["status"] = "STOPPED_NO_RETRY"
                receipt["apiCallsStarted"] = calls.count
                receipt["failureClass"] = type(exc).__name__
                receipt["failureMessage"] = str(exc)[:240] if isinstance(exc, PublicationError) else "read-only API/runtime exception"
                _atomic_receipt(args.output, receipt)
                raise
            print(json.dumps({"status": receipt["status"], "receiptPath": str(args.output),
                              "scopeSha256": args.scope_sha256,
                              "publicationReceiptSha256": args.publication_receipt_sha256,
                              "apiCallsStarted": calls.count}, sort_keys=True))
            return 0
        if not args.execute:
            raise PublicationError("publish-approved requires explicit --execute after exact coordinator review")
        if not SHA_RE.fullmatch(args.scope_sha256) or not SHA_RE.fullmatch(args.decision_sha256):
            raise PublicationError("expected scope and decision SHA-256 values are required")
        if args.scope.is_symlink() or args.decision.is_symlink() or args.receipt.exists():
            raise PublicationError("scope/decision must be direct files and receipt path must be fresh")
        if OWNER_ROOT.resolve() not in args.receipt.resolve(strict=False).parents:
            raise PublicationError("publication receipt must remain under the task-owned evidence directory")
        scope_raw, decision_raw = args.scope.read_bytes(), args.decision.read_bytes()
        if sha_bytes(scope_raw) != args.scope_sha256 or sha_bytes(decision_raw) != args.decision_sha256:
            raise PublicationError("scope/decision bytes differ from external SHA-256 pins")
        scope = _strict_canonical_object(scope_raw, "publication scope")
        decision = _strict_canonical_object(decision_raw, "publication decision")
        runtime_command = args.command == "publish-runtime-approved"
        if runtime_command != (scope.get("schema") == RUNTIME_BATCH_SCOPE_SCHEMA):
            raise PublicationError("publication command does not match the closed scope schema")
        _validate_scope(scope)
        if runtime_command and scope.get("batchKind")==PHASE6_METADATA_BATCH_KIND:
            profile=scope.get("metadataProfile")
            expected_receipt=_phase6_metadata_receipt_path(profile,scope.get("sourceEvidence",{}).get("plannedRunId"))
            if expected_receipt is None or args.receipt.resolve(strict=False)!=expected_receipt.resolve(strict=False):
                raise PublicationError("metadata receipt output differs from the exact profile-owned destination")
        _verify_approval(decision, args.scope_sha256, scope, datetime.now(timezone.utc))
        if os.environ.get("SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED") != "YES":
            raise PublicationError("explicit one-attempt execution switch is required")
        if OWNER_ROOT.resolve() not in args.receipt.resolve(strict=False).parents:
            raise PublicationError("publication receipt must remain under the task-owned evidence directory")
        boto3, botocore, awscrt, Config = _load_pinned_sdk()
        cfg = Config(connect_timeout=15, read_timeout=45, retries={"total_max_attempts": 1, "mode": "standard"}, user_agent_extra="ScholarChain-Phase15-ExactCampaignArtifacts/1")
        session = boto3.Session(profile_name=PROFILE, region_name=REGION)
        result = execute(scope, decision, scope_raw, decision_raw, args.receipt, session, client_config=cfg)
        print(json.dumps({"status": result["status"], "scopeSha256": result["scopeSha256"], "decisionSha256": result["decisionSha256"], "receiptPath": str(args.receipt), "apiCallsStarted": result["apiCallsStarted"], "objectCount": len(result["objects"])}, sort_keys=True))
        return 0
    except Exception as exc:
        safe_message = str(exc)[:240] if isinstance(exc, PublicationError) else "bounded operation failed; inspect only the task-private receipt"
        print(json.dumps({"status": "STOPPED_NO_RETRY", "failureClass": type(exc).__name__, "message": safe_message}, sort_keys=True))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

