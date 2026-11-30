"""Account/run-bound versioned cleanup. Default mode is an offline plan.

Execution requires a reviewed exact inventory and delete set, a durable
evidence closure plus remote full-byte readback receipt, an exact thaw policy,
and a separately approved freeze-policy restore. Terraform destroy stays
outside this tool and requires its own reviewed saved plan.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

import publication_controls as pub

ACCOUNT = pub.ACCOUNT
REGION = pub.REGION
BUCKET = pub.BUCKET
RUN_ID = pub.RUN_ID
PREFIX = pub.RUN_PREFIX
PROFILE = "scholarchain-readiness"
PURPOSE = "scholarchain-phase6-validation"
TERMINAL = {"TERMINATED", "TERMINATED_WITH_ERRORS"}


class CleanupError(ValueError):
    pass


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def canon(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def aws(profile: str, *args: str, runner=subprocess.run):
    env = {**os.environ, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME"):
        env.pop(name, None)
    return runner(["aws", *args, "--profile", profile, "--region", REGION, "--no-cli-pager"], check=True, capture_output=True, text=True, timeout=120, env=env)


def parse(result) -> dict:
    try:
        value = json.loads(result.stdout)
    except (TypeError, json.JSONDecodeError) as exc:
        raise CleanupError("AWS returned invalid JSON") from exc
    if not isinstance(value, dict):
        raise CleanupError("AWS result must be a JSON object")
    return value


def verify_identity(profile: str, runner=subprocess.run) -> dict:
    ident = parse(aws(profile, "sts", "get-caller-identity", "--output", "json", runner=runner))
    prefix = f"arn:aws:sts::{ACCOUNT}:assumed-role/AccountFullAccessRole/"
    if ident.get("Account") != ACCOUNT or not isinstance(ident.get("Arn"), str) or not ident["Arn"].startswith(prefix):
        raise CleanupError("caller is not the exact account-bound shared operator role")
    return ident


def inventory(profile: str, runner=subprocess.run) -> dict:
    vers = parse(aws(profile, "s3api", "list-object-versions", "--bucket", BUCKET, "--prefix", PREFIX, "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    uploads = parse(aws(profile, "s3api", "list-multipart-uploads", "--bucket", BUCKET, "--prefix", PREFIX, "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    rows = []
    for delete_marker, name in ((False, "Versions"), (True, "DeleteMarkers")):
        for item in vers.get(name, []):
            key, version = item.get("Key"), item.get("VersionId")
            if not isinstance(key, str) or not key.startswith(PREFIX) or not isinstance(version, str) or not version:
                raise CleanupError("AWS inventory returned an invalid or out-of-prefix version")
            rows.append({"key": key, "versionId": version, "deleteMarker": delete_marker,
                         "isLatest": item.get("IsLatest"), "lastModified": item.get("LastModified"),
                         "size": item.get("Size")})
    multipart = []
    for item in uploads.get("Uploads", []):
        key, upload_id = item.get("Key"), item.get("UploadId")
        if not isinstance(key, str) or not key.startswith(PREFIX) or not isinstance(upload_id, str) or not upload_id:
            raise CleanupError("AWS inventory returned an invalid or out-of-prefix multipart upload")
        multipart.append({"key": key, "uploadId": upload_id, "initiated": item.get("Initiated")})
    if len(rows) > 20000 or len(multipart) > 20000:
        raise CleanupError("prefix inventory exceeded 20,000 versions or uploads; stop for reviewed bounded handling")
    return {"account": ACCOUNT, "region": REGION, "bucket": BUCKET, "prefix": PREFIX,
            "versions": sorted(rows, key=lambda x: (x["key"], x["versionId"])),
            "uploads": sorted(multipart, key=lambda x: (x["key"], x["uploadId"]))}


def validate_inventory_and_selection(inv: dict, inventory_sha: str, selection: dict,
                                     selection_sha: str, *, evidence_sha: str, frozen_sha: str,
                                     thaw_sha: str) -> None:
    if any(selection.get(k) != v for k, v in (("account", ACCOUNT), ("region", REGION), ("bucket", BUCKET), ("prefix", PREFIX))):
        raise CleanupError("deletion selection account/bucket/region/prefix mismatch")
    if selection.get("inventorySha256") != inventory_sha or selection.get("evidenceClosureSha256") != evidence_sha or selection.get("frozenPolicySha256") != frozen_sha or selection.get("thawPolicySha256") != thaw_sha:
        raise CleanupError("deletion selection is not bound to approved inventory/evidence/policy hashes")
    if sha256(canon(selection)) != selection_sha:
        raise CleanupError("deletion selection hash differs from approved bytes")
    selected_versions = selection.get("objects")
    selected_uploads = selection.get("uploads")
    if not isinstance(selected_versions, list) or not isinstance(selected_uploads, list):
        raise CleanupError("selection must explicitly list version/delete-marker and multipart IDs")
    expected_versions = {(x["key"], x["versionId"]) for x in inv["versions"]}
    expected_uploads = {(x["key"], x["uploadId"]) for x in inv["uploads"]}
    actual_versions = {(x.get("key"), x.get("versionId")) for x in selected_versions if isinstance(x, dict)}
    actual_uploads = {(x.get("key"), x.get("uploadId")) for x in selected_uploads if isinstance(x, dict)}
    if actual_versions != expected_versions or len(actual_versions) != len(selected_versions):
        raise CleanupError("deletion selection must cover every and only exact listed version/delete marker")
    if actual_uploads != expected_uploads or len(actual_uploads) != len(selected_uploads):
        raise CleanupError("multipart selection must cover every and only exact listed upload")


def policy_hash(remote: dict) -> str:
    value = json.loads(remote["Policy"])
    return sha256(canon(value))


def set_policy(profile: str, path: Path, expected_sha: str, *, runner=subprocess.run) -> None:
    raw = path.read_bytes()
    value = json.loads(raw)
    if sha256(canon(value)) != expected_sha:
        raise CleanupError("provided policy bytes do not match the approved canonical hash")
    policy_data = {"principals": {
        "writerArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
        "freezeOperatorArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
        "executionArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
        "emrRuntimeArn": "arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2",
    }}
    if value == pub.freeze_policy(policy_data):
        pass
    elif value == pub.thaw_policy(policy_data):
        pub.validate_thaw_policy(value, policy_data)
    else:
        raise CleanupError("policy is neither the exact approved freeze nor exact cleanup thaw policy")
    result = aws(profile, "s3api", "put-bucket-policy", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT,
                 "--policy", f"file://{path}", runner=runner)
    if result.returncode != 0:
        raise CleanupError("bucket policy replacement failed")
    remote = parse(aws(profile, "s3api", "get-bucket-policy", "--bucket", BUCKET,
                       "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    if policy_hash(remote) != expected_sha:
        raise CleanupError("effective bucket policy readback differs after replacement")


def verify_run_scope(cluster_id: str, profile: str, evidence_path: Path,
                     evidence_sha: str, remote_receipt_path: Path, remote_receipt_sha: str,
                     *, runner=subprocess.run) -> dict:
    from account_bound_cleanup import verify_evidence
    evidence = verify_evidence(evidence_path, evidence_sha, bucket=BUCKET, prefix=PREFIX.rstrip("/"), cluster_id=cluster_id)
    raw = remote_receipt_path.read_bytes()
    if sha256(raw) != remote_receipt_sha:
        raise CleanupError("remote evidence readback receipt SHA-256 mismatch")
    receipt = json.loads(raw)
    if receipt.get("status") != "PASS_FULL_BYTE_VERSION_READBACK" or receipt.get("account") != ACCOUNT or receipt.get("region") != REGION or receipt.get("bucket") != BUCKET or receipt.get("runId") != RUN_ID:
        raise CleanupError("remote evidence receipt has wrong scope or incomplete status")
    manifest = receipt.get("exportManifest")
    manifest_readback = receipt.get("manifestReadback")
    if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), list) or not isinstance(manifest_readback, dict):
        raise CleanupError("receipt lacks the actual read-back evidence export manifest")
    if manifest_readback.get("readbackStatus") != "PASS" or manifest_readback.get("sha256") != manifest_readback.get("readbackSha256") or manifest_readback.get("bytes") != manifest_readback.get("readbackBytes"):
        raise CleanupError("evidence export manifest itself lacks exact complete-byte readback")
    if not receipt.get("objects") or any(x.get("readbackStatus") != "PASS" or x.get("sha256") != x.get("readbackSha256") or x.get("bytes") != x.get("readbackBytes") for x in receipt["objects"]):
        raise CleanupError("remote evidence receipt lacks exact complete-byte checks")
    export_rows = manifest["files"]
    declared = {(x.get("key"), x.get("versionId"), x.get("sha256"), x.get("bytes")) for x in export_rows if isinstance(x, dict)}
    readback = {(x.get("key"), x.get("versionId"), x.get("sha256"), x.get("bytes")) for x in receipt["objects"] if isinstance(x, dict)}
    if len(declared) != len(export_rows) or not declared.issubset(readback) or len(readback) != len(receipt["objects"]):
        raise CleanupError("readback receipt omits or duplicates an export-manifest version")
    if any(x.get("readbackClass") not in {"export-manifest-bound", "publication-manifest-bound", "readback-only-run-object"} for x in receipt["objects"]):
        raise CleanupError("run-prefix inventory contains an object without a stated readback provenance class")
    ident = verify_identity(profile, runner)
    cluster = parse(aws(profile, "emr", "describe-cluster", "--cluster-id", cluster_id, "--output", "json", runner=runner)).get("Cluster", {})
    tags = {x.get("Key"): x.get("Value") for x in cluster.get("Tags", [])}
    state = cluster.get("Status", {}).get("State")
    if cluster.get("Id") != cluster_id or tags.get("RunId") != RUN_ID or tags.get("Purpose") != PURPOSE or state not in TERMINAL:
        raise CleanupError("cluster account/tag/terminal-state check failed")
    tagging = parse(aws(profile, "s3api", "get-bucket-tagging", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    bucket_tags = {x.get("Key"): x.get("Value") for x in tagging.get("TagSet", [])}
    location = parse(aws(profile, "s3api", "get-bucket-location", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    if bucket_tags.get("RunId") != RUN_ID or bucket_tags.get("Purpose") != PURPOSE or location.get("LocationConstraint") != REGION:
        raise CleanupError("bucket RunId/Purpose/region check failed")
    return {"identity": ident, "clusterState": state, "evidence": evidence, "remoteEvidence": receipt}


def validate_readback_inventory(inv: dict, receipt: dict) -> None:
    if inv["uploads"]:
        raise CleanupError("multipart uploads exist outside completed versioned readback; cleanup blocked")
    if any(row.get("deleteMarker") for row in inv["versions"]):
        raise CleanupError("delete markers exist outside completed object readback; cleanup blocked")
    listed = {(row["key"], row["versionId"]) for row in inv["versions"]}
    readback = {(row.get("key"), row.get("versionId")) for row in receipt.get("objects", [])}
    if listed != readback or len(readback) != len(receipt.get("objects", [])):
        raise CleanupError("full run-prefix version inventory differs from exact full-byte readback receipt; unmanifested residuals block cleanup")


def execute_cleanup(selection: dict, *, inventory_path: Path, inventory_sha: str,
                    selection_sha: str, frozen_policy_path: Path, frozen_policy_sha: str,
                    thaw_policy_path: Path, thaw_policy_sha: str, evidence_path: Path,
                    evidence_sha: str, remote_receipt_path: Path, remote_receipt_sha: str,
                    cluster_id: str, profile: str = PROFILE, report_path: Path,
                    runner=subprocess.run) -> dict:
    inventory_raw = inventory_path.read_bytes()
    if sha256(inventory_raw) != inventory_sha:
        raise CleanupError("reviewed inventory file bytes differ from approved SHA-256")
    inventory_doc = json.loads(inventory_raw)
    if inventory_doc.get("status") != "PASS_EXACT_PREFIX_INVENTORY":
        raise CleanupError("inventory lacks a successful exact-prefix review record")
    if (inventory_doc.get("frozenPolicySha256") != frozen_policy_sha
            or inventory_doc.get("evidenceClosureSha256") != evidence_sha
            or inventory_doc.get("remoteEvidenceReceiptSha256") != remote_receipt_sha
            or inventory_doc.get("clusterId") != cluster_id):
        raise CleanupError("inventory provenance does not match approved evidence/policy/cluster bindings")
    inv_saved = inventory_doc.get("inventory")
    if not isinstance(inv_saved, dict):
        raise CleanupError("reviewed inventory body is missing")
    fresh = inventory(profile, runner)
    if fresh != inv_saved:
        raise CleanupError("fresh pre-delete inventory differs from the reviewed exact inventory")
    validate_inventory_and_selection(fresh, inventory_sha, selection, selection_sha,
                                     evidence_sha=evidence_sha, frozen_sha=frozen_policy_sha,
                                     thaw_sha=thaw_policy_sha)
    scope = verify_run_scope(cluster_id, profile, evidence_path, evidence_sha,
                             remote_receipt_path, remote_receipt_sha, runner=runner)
    validate_readback_inventory(fresh, scope["remoteEvidence"])
    versioning = parse(aws(profile, "s3api", "get-bucket-versioning", "--bucket", BUCKET,
                           "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    if versioning.get("Status") != "Enabled":
        raise CleanupError("bucket versioning must remain Enabled during version-aware cleanup")
    current_policy = parse(aws(profile, "s3api", "get-bucket-policy", "--bucket", BUCKET,
                               "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    if policy_hash(current_policy) != frozen_policy_sha:
        raise CleanupError("current policy does not match approved frozen policy")
    lifecycle = parse(aws(profile, "s3api", "get-bucket-lifecycle-configuration", "--bucket", BUCKET,
                          "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    pub.check_lifecycle(lifecycle, [pub.RUNTIME, pub.INPUT])
    report = {"status": "RUNNING", "scope": {"bucket": BUCKET, "prefix": PREFIX, "clusterId": cluster_id},
              "inventorySha256": inventory_sha, "selectionSha256": selection_sha,
              "frozenPolicySha256": frozen_policy_sha, "thawPolicySha256": thaw_policy_sha,
              "evidenceClosureSha256": evidence_sha, "remoteReadbackReceiptSha256": remote_receipt_sha,
              "identity": scope["identity"], "clusterState": scope["clusterState"],
              "versionCount": len(selection["objects"]), "multipartCount": len(selection["uploads"]),
              "deletions": [], "multipartAborts": [], "restoreFreeze": "pending", "residualInventory": None}
    def save():
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    save()
    thaw_attempted = False
    try:
        thaw_attempted = True
        set_policy(profile, thaw_policy_path, thaw_policy_sha, runner=runner)
        objects = [{"Key": x["key"], "VersionId": x["versionId"]} for x in selection["objects"]]
        for start in range(0, len(objects), 1000):
            batch = {"Objects": objects[start:start + 1000], "Quiet": True}
            with tempfile.NamedTemporaryFile(mode="w", suffix=".json", encoding="utf-8", delete=False) as stream:
                json.dump(batch, stream, sort_keys=True)
                path = Path(stream.name)
            try:
                result = parse(aws(profile, "s3api", "delete-objects", "--bucket", BUCKET,
                                   "--expected-bucket-owner", ACCOUNT, "--delete", f"file://{path}",
                                   "--output", "json", runner=runner))
            finally:
                path.unlink(missing_ok=True)
            if result.get("Errors"):
                raise CleanupError(f"exact version deletion returned errors: {result['Errors']}")
            report["deletions"].extend(batch["Objects"])
            save()
        for item in selection["uploads"]:
            aws(profile, "s3api", "abort-multipart-upload", "--bucket", BUCKET,
                "--key", item["key"], "--upload-id", item["uploadId"],
                "--expected-bucket-owner", ACCOUNT, runner=runner)
            report["multipartAborts"].append(item)
            save()
        residual = inventory(profile, runner)
        report["residualInventory"] = residual
        report["residualInventorySha256"] = sha256(canon(residual))
        if residual["versions"] or residual["uploads"]:
            raise CleanupError("run prefix still has object versions/delete markers or multipart uploads")
        report["status"] = "RUN_PREFIX_EMPTY"
    except Exception as exc:
        report["status"] = "FAILED_DURING_SCOPED_CLEANUP"
        report["error"] = f"{type(exc).__name__}: {exc}"
        try:
            residual = inventory(profile, runner)
            report["residualInventory"] = residual
            report["residualInventorySha256"] = sha256(canon(residual))
        except Exception as inventory_exc:
            report["residualInventoryError"] = f"{type(inventory_exc).__name__}: {inventory_exc}"
        save()
        raise
    finally:
        if thaw_attempted:
            try:
                set_policy(profile, frozen_policy_path, frozen_policy_sha, runner=runner)
                report["restoreFreeze"] = "PASS_EFFECTIVE_POLICY_HASH_READBACK"
            except Exception as exc:
                report["restoreFreeze"] = f"FAILED: {type(exc).__name__}: {exc}"
                report["status"] = "CRITICAL_POLICY_RESTORE_FAILURE"
            save()
    if report["restoreFreeze"] != "PASS_EFFECTIVE_POLICY_HASH_READBACK":
        raise CleanupError("cleanup did not restore and read back the approved freeze policy")
    return report


def create_reviewed_inventory(*, cluster_id: str, evidence_path: Path, evidence_sha: str,
                              remote_receipt_path: Path, remote_receipt_sha: str,
                              frozen_policy_path: Path, frozen_policy_sha: str,
                              output_path: Path, profile: str = PROFILE,
                              runner=subprocess.run) -> dict:
    policy_data = {"principals": {
        "writerArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
        "freezeOperatorArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
        "executionArn": "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole",
        "emrRuntimeArn": "arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2",
    }}
    frozen = json.loads(frozen_policy_path.read_text(encoding="utf-8"))
    pub.validate_freeze_policy(frozen, policy_data)
    if sha256(canon(frozen)) != frozen_policy_sha:
        raise CleanupError("frozen policy file hash differs from reviewed SHA-256")
    scope = verify_run_scope(cluster_id, profile, evidence_path, evidence_sha,
                             remote_receipt_path, remote_receipt_sha, runner=runner)
    versioning = parse(aws(profile, "s3api", "get-bucket-versioning", "--bucket", BUCKET,
                           "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    if versioning.get("Status") != "Enabled":
        raise CleanupError("bucket versioning is not Enabled")
    remote_policy = parse(aws(profile, "s3api", "get-bucket-policy", "--bucket", BUCKET,
                              "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    if policy_hash(remote_policy) != frozen_policy_sha:
        raise CleanupError("effective bucket policy does not match reviewed frozen hash")
    lifecycle = parse(aws(profile, "s3api", "get-bucket-lifecycle-configuration", "--bucket", BUCKET,
                          "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    pub.check_lifecycle(lifecycle, [pub.RUNTIME, pub.INPUT])
    current = inventory(profile, runner)
    validate_readback_inventory(current, scope["remoteEvidence"])
    document = {"status": "PASS_EXACT_PREFIX_INVENTORY", "account": ACCOUNT, "region": REGION,
                "bucket": BUCKET, "prefix": PREFIX, "inventory": current,
                "frozenPolicySha256": frozen_policy_sha,
                "evidenceClosureSha256": evidence_sha,
                "remoteEvidenceReceiptSha256": remote_receipt_sha,
                "clusterId": cluster_id, "clusterState": scope["clusterState"]}
    raw = json.dumps(document, sort_keys=True, indent=2).encode() + b"\n"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(raw)
    return {"status": "PASS_EXACT_PREFIX_INVENTORY", "inventoryPath": str(output_path),
            "inventorySha256": sha256(raw), "versions": len(current["versions"]),
            "uploads": len(current["uploads"]), "frozenPolicySha256": frozen_policy_sha,
            "evidenceClosureSha256": evidence_sha,
            "remoteEvidenceReceiptSha256": remote_receipt_sha, "clusterState": scope["clusterState"]}


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--cluster-id", required=True)
    p.add_argument("--bucket", default=BUCKET)
    p.add_argument("--profile", default=PROFILE)
    p.add_argument("--inventory", type=Path)
    p.add_argument("--inventory-sha256")
    p.add_argument("--selection", type=Path)
    p.add_argument("--selection-sha256")
    p.add_argument("--frozen-policy", type=Path)
    p.add_argument("--frozen-policy-sha256")
    p.add_argument("--thaw-policy", type=Path)
    p.add_argument("--thaw-policy-sha256")
    p.add_argument("--evidence", type=Path)
    p.add_argument("--evidence-sha256")
    p.add_argument("--remote-receipt", type=Path)
    p.add_argument("--remote-receipt-sha256")
    p.add_argument("--report", type=Path)
    p.add_argument("--inventory-only", action="store_true")
    p.add_argument("--inventory-output", type=Path)
    p.add_argument("--execute", action="store_true")
    p.add_argument("--human-approved", action="store_true")
    a = p.parse_args()
    if not a.execute:
        print(json.dumps({"mode": "offline-plan", "account": ACCOUNT, "region": REGION, "bucket": BUCKET,
                          "prefix": PREFIX, "clusterId": a.cluster_id,
                          "sequence": ["verify exact operator identity", "verify cluster terminal and exact tags",
                                       "verify local evidence and remote full-byte/version readback closure",
                                       "compare reviewed inventory and selection hashes to fresh exact-prefix inventory",
                                       "verify current freeze policy/versioning/lifecycle", "install exact approved thaw policy",
                                       "delete only selected exact VersionIds/delete markers", "abort only selected exact UploadIds",
                                       "verify zero run-prefix objects/uploads remain", "restore exact frozen policy and read back hash"],
                          "terraformDestroy": "separate future exact reviewed saved plan; never performed here",
                          "awsCalls": 0}, indent=2, sort_keys=True))
        return 0
    if not a.human_approved or os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
        raise SystemExit("execution requires --human-approved and SCHOLARCHAIN_HUMAN_APPROVED=YES")
    if a.bucket != BUCKET or a.profile != PROFILE:
        raise SystemExit("bucket/profile differs from concrete approved Ohio bindings")
    if a.inventory_only:
        required = (a.inventory_output, a.frozen_policy, a.evidence, a.remote_receipt)
        hashes = (a.frozen_policy_sha256, a.evidence_sha256, a.remote_receipt_sha256)
        if any(x is None for x in required) or any(not x for x in hashes):
            raise SystemExit("inventory-only requires output and exact frozen-policy/evidence/readback receipt paths and hashes")
        try:
            report = create_reviewed_inventory(cluster_id=a.cluster_id, evidence_path=a.evidence,
                                               evidence_sha=a.evidence_sha256,
                                               remote_receipt_path=a.remote_receipt,
                                               remote_receipt_sha=a.remote_receipt_sha256,
                                               frozen_policy_path=a.frozen_policy,
                                               frozen_policy_sha=a.frozen_policy_sha256,
                                               output_path=a.inventory_output, profile=a.profile)
            print(json.dumps(report, sort_keys=True))
            return 0
        except Exception as exc:
            print(json.dumps({"status": "FAILED_CLOSED", "error": f"{type(exc).__name__}: {exc}"}, sort_keys=True))
            return 2
    required_paths = (a.inventory, a.selection, a.frozen_policy, a.thaw_policy, a.evidence, a.remote_receipt, a.report)
    required_hashes = (a.inventory_sha256, a.selection_sha256, a.frozen_policy_sha256, a.thaw_policy_sha256, a.evidence_sha256, a.remote_receipt_sha256)
    if any(x is None for x in required_paths) or any(not x for x in required_hashes):
        raise SystemExit("all exact input paths and separately approved SHA-256 values are required")
    try:
        selection = json.loads(a.selection.read_text(encoding="utf-8"))
        report = execute_cleanup(selection, inventory_path=a.inventory, inventory_sha=a.inventory_sha256,
                                 selection_sha=a.selection_sha256, frozen_policy_path=a.frozen_policy,
                                 frozen_policy_sha=a.frozen_policy_sha256, thaw_policy_path=a.thaw_policy,
                                 thaw_policy_sha=a.thaw_policy_sha256, evidence_path=a.evidence,
                                 evidence_sha=a.evidence_sha256, remote_receipt_path=a.remote_receipt,
                                 remote_receipt_sha=a.remote_receipt_sha256, cluster_id=a.cluster_id,
                                 profile=a.profile, report_path=a.report)
        print(json.dumps(report, sort_keys=True))
        return 0
    except Exception as exc:
        print(json.dumps({"status": "FAILED_CLOSED", "error": f"{type(exc).__name__}: {exc}"}, sort_keys=True))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
