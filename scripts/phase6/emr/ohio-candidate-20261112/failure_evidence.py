"""Read-only validation for bootstrap-failure termination evidence.

This feature path preserves the actual partial readback status and grants no
cleanup/deletion authority. The normal success publication contract remains
owned by its existing validators.
"""
from __future__ import annotations

import hashlib
import base64
import binascii
import json
import re
from pathlib import Path, PurePosixPath


class FailureEvidenceError(ValueError):
    """Supplied failure evidence is incomplete, inconsistent, or unbound."""


ACCOUNT = "001531385091"
REGION = "us-east-2"
BUCKET = "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001"
RUN_ID = "p6s25-ohio-1112"
PURPOSE = "scholarchain-phase6-validation"
PROFILE = "scholarchain-readiness"
CLUSTER_NAME = "scholarchain-p6-ohio-p6s25-ohio-1112-validation"
CURRENT_PARTIAL_RECEIPT_SHA256 = "78917503d5cee535a121c65bf12893913f7909d541bb78d50c8f49a8b728026f"
PUBLICATION_RECEIPT_SHA256 = "aaf4135a4156d34b2890547fa01c2b9ebe174c9dbe0d620512a0399a0d5942a6"
PARTIAL_STATUS = "PARTIAL_MISSING_EXPORT_MANIFEST"
HEX = re.compile(r"[0-9a-f]{64}\Z")
INSTANCE_ID = re.compile(r"i-[0-9a-f]{8,17}\Z")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise FailureEvidenceError(message)


def _read_bound_file(root: Path, row: object, label: str) -> tuple[Path, bytes]:
    _require(isinstance(row, dict), f"{label} record missing")
    rel = row.get("path")
    digest = row.get("sha256")
    _require(isinstance(rel, str) and rel and not PurePosixPath(rel).is_absolute()
             and ".." not in PurePosixPath(rel).parts and "\\" not in rel,
             f"unsafe {label} path")
    _require(isinstance(digest, str) and HEX.fullmatch(digest) is not None,
             f"invalid {label} SHA-256")
    path = root.joinpath(*PurePosixPath(rel).parts)
    _require(path.is_file() and not path.is_symlink(), f"{label} missing or symlinked")
    raw = path.read_bytes()
    _require(hashlib.sha256(raw).hexdigest() == digest, f"{label} bytes differ from bound SHA-256")
    return path, raw


def _json_file(root: Path, row: object, label: str) -> tuple[Path, dict]:
    path, raw = _read_bound_file(root, row, label)
    try:
        value = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise FailureEvidenceError(f"{label} is not valid JSON") from exc
    _require(isinstance(value, dict), f"{label} JSON root must be an object")
    return path, value


def _capture(root: Path, record: object, label: str, operation: tuple[str, ...], *,
             expected_exit_codes: tuple[int, ...] = (0,)) -> tuple[dict, dict | None, str]:
    """Read an immutable CLI-capture wrapper and validate its invocation and bytes."""
    _, wrapper = _json_file(root, record, label)
    argv = wrapper.get("argv")
    _require(isinstance(argv, list) and all(isinstance(item, str) for item in argv)
             and isinstance(wrapper.get("stage"), str) and wrapper["stage"]
             and isinstance(wrapper.get("exitCode"), int)
             and wrapper["exitCode"] in expected_exit_codes,
             f"{label} capture wrapper is incomplete or has an unexpected exit code")
    _require(any(tuple(argv[index:index + len(operation)]) == operation
                 for index in range(len(argv) - len(operation) + 1)),
             f"{label} command is not the exact approved AWS operation")
    for flag, expected in (("--profile", PROFILE), ("--region", REGION), ("--output", "json")):
        positions = [index for index, item in enumerate(argv) if item == flag]
        joined = [item for item in argv if item.startswith(f"{flag}=")]
        _require(len(positions) == 1 and not joined
                 and positions[0] + 1 < len(argv) and argv[positions[0] + 1] == expected,
                 f"{label} command does not bind {flag}={expected}")
    _require("--no-paginate" in argv, f"{label} command must disable hidden CLI pagination")
    try:
        stdout = base64.b64decode(wrapper.get("stdoutBase64", ""), validate=True)
        stderr = base64.b64decode(wrapper.get("stderrBase64", ""), validate=True).decode("utf-8", errors="replace")
    except (binascii.Error, ValueError, TypeError) as exc:
        raise FailureEvidenceError(f"{label} capture stream is not valid base64") from exc
    if wrapper["exitCode"] == 0:
        try:
            body = json.loads(stdout)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise FailureEvidenceError(f"{label} successful stdout is not valid JSON") from exc
        _require(isinstance(body, dict), f"{label} successful stdout root must be an object")
    else:
        body = None
    return wrapper, body, stderr


def _option_values(argv: list[str], flag: str) -> list[str]:
    _require(flag in argv, f"capture command lacks {flag}")
    index = argv.index(flag) + 1
    values = []
    while index < len(argv) and not argv[index].startswith("--"):
        values.append(argv[index])
        index += 1
    return values


def _capture_wrapper(root: Path, record: object, label: str) -> tuple[dict, dict]:
    _, wrapper = _json_file(root, record, label)
    _require(isinstance(wrapper.get("argv"), list) and isinstance(wrapper.get("stage"), str)
             and isinstance(wrapper.get("exitCode"), int), f"{label} wrapper malformed")
    return record, wrapper


def _readback_logs(receipt_path: Path, expected_receipt_sha256: str,
                   cluster_id: str) -> tuple[dict, set[tuple[str, str]], list[str]]:
    receipt_path = receipt_path.resolve(strict=True)
    _require(isinstance(expected_receipt_sha256, str) and HEX.fullmatch(expected_receipt_sha256.lower()) is not None
             and _sha256(receipt_path) == expected_receipt_sha256.lower(),
             "partial readback receipt SHA-256 differs from its approved binding")
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise FailureEvidenceError("actual partial readback receipt is invalid JSON") from exc
    _require(receipt.get("status") == PARTIAL_STATUS
             and receipt.get("applicationEvidenceComplete") is not True
             and receipt.get("transportComplete") is False
             and receipt.get("evidenceClosure") is False
             and receipt.get("exportManifest") is None
             and receipt.get("canonicalExportRoot") is None,
             "source receipt partial/missing-manifest semantics changed")
    _require(receipt.get("account") == ACCOUNT and receipt.get("region") == REGION
             and receipt.get("bucket") == BUCKET and receipt.get("runId") == RUN_ID
             and receipt.get("clusterId") == cluster_id
             and receipt.get("clusterState") in {"TERMINATED", "TERMINATED_WITH_ERRORS"},
             "partial readback receipt scope mismatch")
    rows = receipt.get("objects")
    _require(isinstance(rows, list) and 0 < len(rows) <= 10000
             and receipt.get("objectCount") == len(rows),
             "partial receipt object count is empty or exceeds the bounded limit")
    _require(isinstance(receipt.get("totalBytes"), int) and 0 <= receipt["totalBytes"] <= 1024**3,
             "partial receipt total exceeds the bounded one-GiB evidence limit")
    output_root = Path(receipt.get("outputRoot", ""))
    _require(output_root.is_absolute() and output_root.is_dir() and not output_root.is_symlink(),
             "partial output root must be existing, absolute, and non-symlinked")
    root = output_root.resolve(strict=True)
    tuples: set[tuple[str, str]] = set()
    logs: list[str] = []
    seen_versions: set[str] = set()
    total = 0
    for row in rows:
        _require(isinstance(row, dict), "partial receipt contains a non-object row")
        key, version, sha, count = row.get("key"), row.get("versionId"), row.get("sha256"), row.get("bytes")
        log_prefix = f"runs/{RUN_ID}/logs/{cluster_id}/"
        _require(isinstance(key, str) and key.startswith(log_prefix)
                 and isinstance(version, str) and version and version.lower() != "null"
                 and isinstance(sha, str) and HEX.fullmatch(sha) is not None
                 and isinstance(count, int) and count >= 0,
                 "partial log row has an invalid exact S3 key/VersionId/hash/byte tuple")
        _require(row.get("uri") == f"s3://{BUCKET}/{key}"
                 and row.get("readbackStatus") == PARTIAL_STATUS
                 and row.get("hashProvenance") == "computed from exact full-byte version readback"
                 and isinstance(row.get("preboundHashMatched"), bool)
                 and isinstance(row.get("isLatest"), bool),
                 "partial log row status/provenance changed or was relabeled")
        rel = row.get("relativePath")
        pure = PurePosixPath(rel) if isinstance(rel, str) else PurePosixPath(".")
        _require(isinstance(rel, str) and pure.parts[:2] == ("unbound", "logs")
                 and ".." not in pure.parts and pure.parts[2:4] == (cluster_id, "node"),
                 "preserved log path is not scoped to the exact cluster")
        parts = pure.parts
        node_id = parts[4] if len(parts) > 4 else ""
        _require(INSTANCE_ID.fullmatch(node_id) is not None
                 and f"/node/{node_id}/" in f"/{key}/",
                 "preserved log path node ID differs from its exact S3 key")
        log_path = root.joinpath(*parts)
        _require(log_path.is_file() and not log_path.is_symlink(), "partial log file is missing or symlinked")
        root_real = root.resolve(strict=True)
        log_real = log_path.resolve(strict=True)
        try:
            log_real.relative_to(root_real)
        except ValueError as exc:
            raise FailureEvidenceError("partial log resolves outside the approved readback root") from exc
        current = root
        for part in parts:
            current = current / part
            _require(not current.is_symlink(), "symlink component is forbidden in preserved log path")
        raw = log_path.read_bytes()
        _require(len(raw) == count and hashlib.sha256(raw).hexdigest() == sha,
                 "preserved local log bytes/hash differ from exact-version readback receipt")
        pair = (key, version)
        _require(pair not in tuples,
                 "partial receipt contains duplicate key/version identity")
        tuples.add(pair)
        logs.append(rel)
        total += count
    _require(total == receipt.get("totalBytes"), "partial receipt total byte count differs from exact rows")
    return receipt, tuples, logs


def _verify_terminal_cluster(root: Path, record: dict, capture_ref: dict,
                             cluster_id: str, expected_state: str) -> dict:
    path, raw = _json_file(root, record, "raw terminal cluster response")
    wrapper, captured, _ = _capture(root, capture_ref, "raw terminal cluster capture",
                                    ("emr", "describe-cluster"))
    argv = wrapper["argv"]
    _require(_option_values(argv, "--cluster-id") == [cluster_id]
             and captured is not None and path.read_bytes() == base64.b64decode(wrapper["stdoutBase64"]),
             "terminal cluster capture is not byte-identical to the raw terminal response/exact ID")
    cluster = raw.get("Cluster", {})
    tags = {item.get("Key"): item.get("Value") for item in cluster.get("Tags", []) if isinstance(item, dict)}
    _require(cluster.get("Id") == cluster_id and cluster.get("Name") == CLUSTER_NAME
             and tags.get("RunId") == RUN_ID and tags.get("Purpose") == PURPOSE
             and cluster.get("Status", {}).get("State") == expected_state
             and expected_state in {"TERMINATED", "TERMINATED_WITH_ERRORS"},
             "raw terminal response does not prove the exact cluster/name/tags/terminal state")
    return {"path": record["path"], "sha256": record["sha256"], "state": expected_state}


def _verify_resource_proof(root: Path, proof: dict, cluster_id: str) -> dict:
    """Validate original CLI captures, including exact requests and NotFound bytes."""
    _require(isinstance(proof, dict) and proof.get("clusterId") == cluster_id,
             "resource proof cluster binding mismatch")
    emr, emr_body, _ = _capture(root, proof.get("emrInstancesCapture"), "EMR instance-list capture",
                                ("emr", "list-instances"))
    _require(_option_values(emr["argv"], "--cluster-id") == [cluster_id],
             "EMR list-instances capture is not bound to the exact cluster ID")
    emr_rows = emr_body.get("Instances") if emr_body else None
    _require(isinstance(emr_rows, list) and emr_rows, "EMR instance-list payload is empty")
    instance_ids = [row.get("Ec2InstanceId") for row in emr_rows if isinstance(row, dict)]
    _require(len(instance_ids) == len(emr_rows) and len(set(instance_ids)) == len(instance_ids)
             and all(isinstance(item, str) and INSTANCE_ID.fullmatch(item) for item in instance_ids),
             "EMR instance-list capture has missing or duplicate EC2 IDs")
    instance_set = set(instance_ids)

    live, live_body, _ = _capture(root, proof.get("liveEc2InstancesCapture"), "live EC2 mapping capture",
                                  ("ec2", "describe-instances"))
    requested = _option_values(live["argv"], "--instance-ids")
    _require(set(requested) == instance_set and len(requested) == len(instance_set),
             "live EC2 capture did not request the exact EMR instance set")
    live_rows = [item for group in live_body.get("Reservations", [])
                 for item in group.get("Instances", []) if isinstance(group, dict)]
    _require({item.get("InstanceId") for item in live_rows} == instance_set,
             "live EC2 capture does not return the exact EMR instance set")
    volume_ids, eni_ids = set(), set()
    for item in live_rows:
        _require(item.get("State", {}).get("Name") == "running",
                 "pretermination EC2 mapping is not exact running instance evidence")
        for mapping in item.get("BlockDeviceMappings", []):
            ebs = mapping.get("Ebs") if isinstance(mapping, dict) else None
            if isinstance(ebs, dict) and isinstance(ebs.get("VolumeId"), str):
                volume_ids.add(ebs["VolumeId"])
        for eni in item.get("NetworkInterfaces", []):
            if isinstance(eni, dict) and isinstance(eni.get("NetworkInterfaceId"), str):
                eni_ids.add(eni["NetworkInterfaceId"])
    _require(len(volume_ids) == 4 and len(eni_ids) == 2,
             "live EC2 mapping does not enumerate the expected four volumes and two interfaces")

    terminal_refs = proof.get("terminalEc2InstanceCaptures")
    _require(isinstance(terminal_refs, list) and terminal_refs,
             "postterminal EC2 captures are required")
    covered_instances, terminated = set(), set()
    for ref in terminal_refs:
        wrapper, body, stderr = _capture(root, ref, "postterminal EC2 capture",
                                         ("ec2", "describe-instances"), expected_exit_codes=(0, 254))
        requested_ids = _option_values(wrapper["argv"], "--instance-ids")
        _require(requested_ids and set(requested_ids).issubset(instance_set)
                 and not (covered_instances & set(requested_ids)),
                 "postterminal EC2 capture requests duplicate or out-of-attempt instance IDs")
        covered_instances.update(requested_ids)
        if wrapper["exitCode"] == 254:
            _require("InvalidInstanceID.NotFound" in stderr and
                     all(f"'{item}'" in stderr for item in requested_ids),
                     "EC2 NotFound stderr does not prove every exact requested instance ID")
            terminated.update(requested_ids)
        else:
            rows = [item for group in body.get("Reservations", [])
                    for item in group.get("Instances", []) if isinstance(group, dict)]
            _require({item.get("InstanceId") for item in rows} == set(requested_ids)
                     and all(item.get("State", {}).get("Name") == "terminated" for item in rows),
                     "postterminal EC2 response does not prove exact instances terminated")
            terminated.update(requested_ids)
    _require(covered_instances == instance_set, "postterminal captures omit an EMR instance ID")

    volume_refs = proof.get("volumeCaptures")
    _require(isinstance(volume_refs, list) and len(volume_refs) == len(volume_ids),
             "each exact attached EBS volume needs an individual describe capture")
    deleted_volumes, remaining_volumes = set(), set()
    for ref in volume_refs:
        wrapper, body, stderr = _capture(root, ref, "exact EBS volume capture",
                                        ("ec2", "describe-volumes"), expected_exit_codes=(0, 254))
        requested_ids = _option_values(wrapper["argv"], "--volume-ids")
        _require(len(requested_ids) == 1 and requested_ids[0] in volume_ids
                 and requested_ids[0] not in deleted_volumes | remaining_volumes,
                 "volume capture must query one unique exact mapped volume ID")
        volume_id = requested_ids[0]
        if wrapper["exitCode"] == 254:
            _require("InvalidVolume.NotFound" in stderr and f"'{volume_id}'" in stderr,
                     "volume NotFound capture lacks exact error code and quoted ID")
            deleted_volumes.add(volume_id)
        else:
            rows = body.get("Volumes", [])
            _require(len(rows) == 1 and rows[0].get("VolumeId") == volume_id,
                     "successful volume response differs from the exact requested ID")
            remaining_volumes.add(volume_id)
    _require(deleted_volumes | remaining_volumes == volume_ids,
             "volume captures do not cover every live EC2 block-device mapping")

    eni_refs = proof.get("eniCaptures")
    _require(isinstance(eni_refs, list) and len(eni_refs) == len(eni_ids),
             "each exact mapped network interface needs an individual describe capture")
    deleted_enis = set()
    for ref in eni_refs:
        wrapper, body, stderr = _capture(root, ref, "exact network-interface capture",
                                        ("ec2", "describe-network-interfaces"), expected_exit_codes=(0, 254))
        requested_ids = _option_values(wrapper["argv"], "--network-interface-ids")
        _require(len(requested_ids) == 1 and requested_ids[0] in eni_ids
                 and requested_ids[0] not in deleted_enis,
                 "network-interface capture must query one unique exact mapped ID")
        eni_id = requested_ids[0]
        if wrapper["exitCode"] == 254:
            _require("InvalidNetworkInterfaceID.NotFound" in stderr and f"'{eni_id}'" in stderr,
                     "network-interface NotFound capture lacks exact error code and quoted ID")
            deleted_enis.add(eni_id)
        else:
            rows = body.get("NetworkInterfaces", [])
            _require(len(rows) == 1 and rows[0].get("NetworkInterfaceId") == eni_id,
                     "network-interface response differs from the exact requested ID")
    _require(deleted_enis == eni_ids, "not every mapped network interface has exact NotFound proof")
    return {"instanceIds": sorted(instance_set), "terminatedInstances": sorted(terminated),
            "mappedVolumeIds": sorted(volume_ids), "volumeNotFoundIds": sorted(deleted_volumes),
            "residualVolumeIds": sorted(remaining_volumes), "mappedNetworkInterfaceIds": sorted(eni_ids),
            "networkInterfaceNotFoundIds": sorted(deleted_enis)}


def _verify_inventory_capture(root: Path, inv: dict, versions: list, cluster_id: str) -> dict:
    prefix = f"runs/{RUN_ID}/logs/{cluster_id}/"
    observations = []
    for field in ("rawListCapture", "rawListCorroboration"):
        wrapper, body, _ = _capture(root, inv.get(field), f"S3 version-list {field}",
                                   ("s3api", "list-object-versions"))
        argv = wrapper["argv"]
        _require(_option_values(argv, "--bucket") == [BUCKET]
                 and _option_values(argv, "--prefix") == [prefix]
                 and _option_values(argv, "--expected-bucket-owner") == [ACCOUNT]
                 and _option_values(argv, "--max-keys") == ["64"],
                 f"{field} is not an exact account-owned bounded log-prefix listing")
        _require(body.get("Name") == BUCKET and body.get("Prefix") == prefix
                 and body.get("MaxKeys") == 64 and body.get("IsTruncated") is False
                 and not body.get("DeleteMarkers"),
                 f"{field} response is not one complete, non-paginated exact prefix snapshot")
        rows = body.get("Versions")
        _require(isinstance(rows, list) and 0 < len(rows) <= 20000,
                 f"{field} has no bounded version inventory")
        observations.append({(row.get("Key"), row.get("VersionId")): {
            "bytes": row.get("Size"), "isLatest": row.get("IsLatest")} for row in rows})
    _require(observations[0] == observations[1],
             "second list capture does not corroborate the first identical snapshot")
    indexed = {(row["key"], row["versionId"]): row for row in versions}
    _require(set(indexed) == set(observations[0]),
             "bound inventory differs from the complete raw S3 version-list snapshot")
    for pair, row in indexed.items():
        _require(row.get("bytes") == observations[0][pair]["bytes"]
                 and row.get("isLatest") == observations[0][pair]["isLatest"],
                 "inventory byte count/latest state differs from raw S3 listing")
    return {"versionCount": len(indexed), "prefix": prefix,
            "captureFreshness": inv.get("captureFreshness")}


def validate_bootstrap_failure_bundle(document: dict, *, evidence_root: Path,
                                      expected_cluster_id: str | None,
                                      expected_inventory_sha256: str,
                                      expected_selection_sha256: str,
                                      partial_receipt_path: Path,
                                      partial_receipt_sha256: str = CURRENT_PARTIAL_RECEIPT_SHA256) -> dict:
    """Validate failure evidence without relabeling partial transport as success.

    The output is an accounting/evidence result only. It never calls AWS or
    authorizes cleanup. Selection is restricted to exact failed log versions;
    the 48 published objects and 51 reused frozen versions cannot be selected.
    """
    _require(isinstance(document, dict) and document.get("kind") == "bootstrap-failure"
             and document.get("status") == "PARTIAL_BOOTSTRAP_FAILURE",
             "failure bundle must preserve its explicit partial bootstrap-failure label")
    _require(document.get("cleanupAuthority") is False,
             "failure evidence must explicitly grant no cleanup authority")
    cluster_id = document.get("clusterId")
    _require(isinstance(cluster_id, str) and cluster_id.startswith("j-"), "exact cluster ID is required")
    if expected_cluster_id is not None:
        _require(cluster_id == expected_cluster_id, "cluster ID differs from approved exact ID")
    receipt, log_tuples, log_paths = _readback_logs(partial_receipt_path, partial_receipt_sha256, cluster_id)
    identity = document.get("clusterIdentityProof")
    _require(isinstance(identity, dict) and identity.get("clusterId") == cluster_id
             and identity.get("sourcePath") == document.get("rawTerminalCluster", {}).get("path")
             and identity.get("sourceSha256") == document.get("rawTerminalCluster", {}).get("sha256"),
             "cluster identity proof must bind the exact raw terminal response/hash")
    terminal = _verify_terminal_cluster(evidence_root, document.get("rawTerminalCluster", {}),
                                        document.get("rawTerminalClusterCapture", {}), cluster_id,
                                        receipt["clusterState"])
    resource_state = _verify_resource_proof(evidence_root, document.get("resourceProof", {}), cluster_id)

    inventory_ref = document.get("boundInventory")
    selection_ref = document.get("exactSelection")
    _require(isinstance(inventory_ref, dict) and inventory_ref.get("sha256") == expected_inventory_sha256
             and isinstance(selection_ref, dict) and selection_ref.get("sha256") == expected_selection_sha256,
             "inventory and exact selection must match approved hashes")
    _, inv = _json_file(evidence_root, inventory_ref, "bound S3 inventory")
    _, selection = _json_file(evidence_root, selection_ref, "exact S3 selection")
    versions = inv.get("versions")
    log_prefix = f"runs/{RUN_ID}/logs/{cluster_id}/"
    _require(inv.get("account") == ACCOUNT and inv.get("region") == REGION
             and inv.get("bucket") == BUCKET and inv.get("prefix") == log_prefix
             and inv.get("clusterId") == cluster_id and isinstance(versions, list)
             and len(versions) <= 20000,
             "bound inventory scope or count limit is invalid")
    inventory_capture = _verify_inventory_capture(evidence_root, inv, versions, cluster_id)
    inventory_tuples = set()
    inventory_by_tuple = {}
    for row in versions:
        _require(isinstance(row, dict), "inventory contains a malformed version row")
        key, version, count, digest = row.get("key"), row.get("versionId"), row.get("bytes"), row.get("sha256")
        _require(isinstance(key, str) and key.startswith(log_prefix)
                 and isinstance(version, str) and version and version.lower() != "null"
                 and isinstance(count, int) and count >= 0 and isinstance(digest, str)
                 and HEX.fullmatch(digest) is not None,
                 "inventory version needs exact key/VersionId/byte/hash evidence")
        pair = (key, version)
        _require(pair not in inventory_tuples, "inventory contains a duplicate key/VersionId tuple")
        inventory_tuples.add(pair)
        inventory_by_tuple[pair] = row
    for row in receipt["objects"]:
        pair = (row["key"], row["versionId"])
        inv_row = inventory_by_tuple.get(pair)
        _require(isinstance(inv_row, dict) and inv_row.get("bytes") == row["bytes"]
                 and inv_row.get("sha256") == row["sha256"],
                 "bound inventory does not contain the exact partial log version tuple/hash/size")

    _require(selection.get("account") == ACCOUNT and selection.get("region") == REGION
             and selection.get("bucket") == BUCKET and selection.get("prefix") == log_prefix
             and selection.get("clusterId") == cluster_id
             and selection.get("inventorySha256") == expected_inventory_sha256
             and selection.get("partialReadbackReceiptSha256") == partial_receipt_sha256.lower()
             and selection.get("applicationEvidenceComplete") is False,
             "exact selection is not bound to the failed attempt, partial receipt, and inventory")
    selected = selection.get("objects")
    _require(isinstance(selected, list) and selected,
             "exact selection must list the selected S3 key/VersionId tuples")
    selected_tuples = []
    for row in selected:
        _require(isinstance(row, dict), "selected S3 object entry is malformed")
        pair = (row.get("key"), row.get("versionId"))
        _require(pair in log_tuples and pair in inventory_by_tuple
                 and row.get("bytes") == inventory_by_tuple[pair]["bytes"]
                 and row.get("sha256") == inventory_by_tuple[pair]["sha256"],
                 "selection contains a non-log, out-of-inventory, or immutable publication/freeze version")
        selected_tuples.append(pair)
    _require(len(set(selected_tuples)) == len(selected_tuples), "exact selection contains duplicate tuples")
    _require(set(selected_tuples) == log_tuples,
             "exact selection must cover precisely every log version in the partial receipt")
    _require(inv.get("multipartUploadsStatus") == "NOT_INSPECTED"
             and selection.get("cleanupAuthority") is False
             and selection.get("uploads") in ({}, [], None)
             and selection.get("multipartUploadsStatus", "NOT_INSPECTED") == "NOT_INSPECTED",
             "multipart upload status must remain uninspected and outside selection authority")

    app_complete = receipt.get("applicationEvidenceComplete") is True
    _require(not app_complete, "partial bootstrap failure cannot claim complete application evidence")
    return {"status": "PARTIAL_FAILURE_EVIDENCE_VALIDATED_ONLY", "clusterId": cluster_id,
            "clusterTerminalState": terminal["state"], "cleanupAuthority": False,
            "partialReadbackReceiptSha256": partial_receipt_sha256.lower(),
            "sourceReadbackStatus": receipt["status"], "transportComplete": False,
            "applicationEvidenceComplete": False,
            "sourceApplicationEvidenceComplete": receipt["applicationEvidenceComplete"],
            "evidenceClosure": False, "preservedLogCount": len(log_paths),
            "selectedLogVersionCount": len(selected_tuples), "inventorySha256": expected_inventory_sha256,
            "selectionSha256": expected_selection_sha256, "resourceProof": resource_state,
            "inventoryCapture": inventory_capture,
            "multipartUploadsInspected": False, "multipartAbortAuthority": False,
            "chargesOffConfirmed": False,
            "terminalResponse": terminal,
            "residualResourceIds": resource_state["residualVolumeIds"]}
