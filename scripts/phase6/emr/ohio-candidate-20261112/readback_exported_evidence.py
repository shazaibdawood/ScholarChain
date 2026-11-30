"""Full-byte, exact-VersionId readback of the Ohio EMR evidence export.

Default mode prints an offline plan. Execute mode is read-only in AWS and
requires the later exact human-approved account/cluster/run bindings.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tempfile

import publication_controls as pub
import failure_evidence
import validate_local_launch_binding as launch_binding

ACCOUNT = pub.ACCOUNT
REGION = pub.REGION
BUCKET = pub.BUCKET
RUN_ID = pub.RUN_ID
RUN_PREFIX = f"runs/{RUN_ID}/"
EXPORT_PREFIX = f"runs/{RUN_ID}/output/evidence/{RUN_ID}/"
MANIFEST_KEY = EXPORT_PREFIX + "evidence-export-manifest.json"
MAX_FILES = 10000
MAX_BYTES = 2 * 1024 * 1024 * 1024
MAX_RUN_BYTES = 3 * 1024 * 1024 * 1024
MAX_RUN_VERSIONS = 20000
SHA = re.compile(r"^[0-9a-f]{64}$")
ACCEPTED_PUBLICATION_SHA256 = "7fd454ea41618bf445da8fec2ae8cc252c874c5658b7b19e681eb0361affa470"
ACCEPTED_RECEIPT_SHA256 = "aaf4135a4156d34b2890547fa01c2b9ebe174c9dbe0d620512a0399a0d5942a6"
ACCEPTED_LEDGER_SHA256 = "cdae1be7b31ddecf371b8cee51b46ca0abb433f5ae9c9eb7e35fe22061cd51e7"
MAX_LOG_OBJECT_BYTES = 256 * 1024 * 1024
MAX_LOG_TOTAL_BYTES = 1024 * 1024 * 1024


class ReadbackError(ValueError):
    pass


def digest(path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
            size += len(block)
    return h.hexdigest(), size


def validate_manifest(document: object) -> list[dict]:
    if not isinstance(document, dict):
        raise ReadbackError("evidence export manifest must be a JSON object")
    for key, value in (("mode", "pretermination-hdfs-evidence-export"), ("account", ACCOUNT),
                       ("region", REGION), ("bucket", BUCKET), ("runId", RUN_ID),
                       ("destinationPrefix", f"s3://{BUCKET}/{EXPORT_PREFIX.rstrip('/')}")):
        if document.get(key) != value:
            raise ReadbackError(f"evidence export manifest {key} differs from exact Ohio binding")
    rows = document.get("files")
    if not isinstance(rows, list) or not rows or len(rows) > MAX_FILES:
        raise ReadbackError("evidence export files must contain 1..10,000 objects")
    total = 0
    keys: set[str] = set()
    versions: set[tuple[str, str]] = set()
    rels: set[str] = set()
    for item in rows:
        if not isinstance(item, dict):
            raise ReadbackError("evidence export item must be an object")
        key, version, size, sha, rel = (item.get("key"), item.get("versionId"), item.get("bytes"), item.get("sha256"), item.get("relativePath"))
        if not isinstance(key, str) or not key.startswith(EXPORT_PREFIX) or key in keys:
            raise ReadbackError("evidence object key is outside exact export prefix or duplicated")
        if not isinstance(version, str) or not version or version == "null" or (key, version) in versions:
            raise ReadbackError("evidence object needs a unique concrete VersionId")
        if not isinstance(size, int) or isinstance(size, bool) or size < 0 or size > MAX_BYTES:
            raise ReadbackError("evidence object has invalid byte count")
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise ReadbackError("evidence object has invalid SHA-256")
        if not isinstance(rel, str) or "\\" in rel:
            raise ReadbackError("evidence relativePath must use safe POSIX paths")
        path = PurePosixPath(rel)
        if path.is_absolute() or not path.parts or any(part in ("", ".", "..") for part in path.parts):
            raise ReadbackError("evidence relativePath escapes output root")
        if rel in rels:
            raise ReadbackError("evidence relativePath collision")
        if rel == "evidence-export-manifest.json":
            raise ReadbackError("evidence object path collides with the export manifest copy")
        total += size
        if total > MAX_BYTES:
            raise ReadbackError("evidence export exceeds the 2-GiB limit")
        keys.add(key); versions.add((key, version)); rels.add(rel)
    if document.get("totalBytes") != total:
        raise ReadbackError("evidence export totalBytes does not match manifest entries")
    limits = document.get("limits", {})
    if limits.get("maxFiles") != MAX_FILES or limits.get("maxBytes") != MAX_BYTES:
        raise ReadbackError("evidence export limits differ from approved bounds")
    return rows


def aws(profile: str, *args: str, runner=subprocess.run):
    env = {**os.environ, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME"):
        env.pop(name, None)
    return runner(["aws", *args, "--profile", profile, "--region", REGION, "--no-cli-pager"], check=True,
                  capture_output=True, text=True, timeout=120, env=env)


def read_json(result) -> dict:
    try:
        value = json.loads(result.stdout)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ReadbackError("AWS returned invalid JSON") from exc
    if not isinstance(value, dict):
        raise ReadbackError("AWS JSON result must be an object")
    return value


def find_manifest_version(response: dict) -> str:
    rows = [x for x in response.get("Versions", []) if x.get("Key") == MANIFEST_KEY]
    markers = [x for x in response.get("DeleteMarkers", []) if x.get("Key") == MANIFEST_KEY]
    if len(rows) != 1 or markers:
        raise ReadbackError("exact export manifest key must have exactly one object version and no delete marker")
    version = rows[0].get("VersionId")
    if not isinstance(version, str) or not version or version == "null":
        raise ReadbackError("export manifest VersionId is missing/null")
    return version


def validate_publication(document: object, raw: bytes, approved_sha256: str) -> dict[tuple[str, str], dict]:
    if not isinstance(document, dict) or not SHA.fullmatch(approved_sha256) or hashlib.sha256(raw).hexdigest() != approved_sha256:
        raise ReadbackError("final publication JSON bytes differ from exact approved SHA-256")
    for key, value in (("account", ACCOUNT), ("region", REGION), ("bucket", BUCKET), ("runId", RUN_ID), ("profile", "scholarchain-readiness")):
        if document.get(key) != value:
            raise ReadbackError(f"publication {key} binding mismatch")
    objects = document.get("objects")
    if not isinstance(objects, list) or not objects:
        raise ReadbackError("final publication object list is required")
    result = {}
    for item in objects:
        if not isinstance(item, dict):
            raise ReadbackError("final publication object entry must be an object")
        uri = item.get("uri")
        key = uri[len(f"s3://{BUCKET}/"):] if isinstance(uri, str) and uri.startswith(f"s3://{BUCKET}/") else None
        version, sha, size = item.get("versionId"), item.get("sha256"), item.get("bytes")
        if not isinstance(key, str) or not key.startswith(RUN_PREFIX):
            raise ReadbackError("publication object URI is outside exact run bucket/prefix")
        if not isinstance(version, str) or not version or version == "null" or not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise ReadbackError("publication object lacks exact VersionId/SHA-256")
        if not isinstance(size, int) or isinstance(size, bool) or size < 0 or size > 512 * 1024 * 1024:
            raise ReadbackError("publication object size is outside bounded readback limit")
        identity = (key, version)
        if identity in result:
            raise ReadbackError("duplicate publication object/version")
        result[identity] = {"sha256": sha, "bytes": size, "role": item.get("role")}
    return result


def safe_output(root: Path, rel: str) -> Path:
    root = root.resolve()
    if root.exists() and root.is_symlink():
        raise ReadbackError("output root may not be a symlink")
    target = root / Path(*PurePosixPath(rel).parts)
    cursor = root
    for part in PurePosixPath(rel).parts:
        cursor = cursor / part
        if cursor.exists() and cursor.is_symlink():
            raise ReadbackError("output path may not traverse symlinks")
    resolved = target.resolve()
    if root not in resolved.parents:
        raise ReadbackError("output path escapes readback root")
    return resolved


def validate_reused_proofs(publication_path: Path, receipt_path: Path, ledger_path: Path,
                           publication_sha: str, receipt_sha: str, ledger_sha: str) -> tuple[dict, dict, dict]:
    """Bind the optional mode to the accepted, cached publication and freeze evidence."""
    def load_bound(path: Path, supplied: str, accepted: str, label: str) -> tuple[dict, bytes]:
        raw = path.read_bytes()
        actual = hashlib.sha256(raw).hexdigest()
        if supplied != accepted or actual != accepted:
            raise ReadbackError(f"{label} SHA-256 differs from accepted immutable evidence")
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ReadbackError(f"{label} must be a JSON object")
        return value, raw

    publication, raw = load_bound(publication_path, publication_sha, ACCEPTED_PUBLICATION_SHA256, "publication manifest")
    receipt, _ = load_bound(receipt_path, receipt_sha, ACCEPTED_RECEIPT_SHA256, "complete publication receipt")
    ledger, _ = load_bound(ledger_path, ledger_sha, ACCEPTED_LEDGER_SHA256, "accepted freeze ledger")
    published = validate_publication(publication, raw, ACCEPTED_PUBLICATION_SHA256)
    if (receipt.get("status"), receipt.get("account"), receipt.get("region"), receipt.get("bucket"),
            receipt.get("runId"), receipt.get("profile"), receipt.get("publicationSha256"), receipt.get("objectCount")) != (
            "COMPLETE_FULL_BYTE_READBACK", ACCOUNT, REGION, BUCKET, RUN_ID, "scholarchain-readiness",
            ACCEPTED_PUBLICATION_SHA256, 48):
        raise ReadbackError("cached complete publication receipt has incorrect exact bindings")
    receipt_objects = {}
    for item in receipt.get("objects", []):
        identity = (item.get("key"), item.get("versionId"))
        if identity in receipt_objects or item.get("readbackStatus") != "PASS" or item.get("sha256") != item.get("readbackSha256") or item.get("bytes") != item.get("readbackBytes"):
            raise ReadbackError("cached publication receipt contains duplicate or failed full-byte readback")
        receipt_objects[identity] = {"sha256": item.get("sha256"), "bytes": item.get("bytes")}
    if receipt_objects != {k: {"sha256": v["sha256"], "bytes": v["bytes"]} for k, v in published.items()}:
        raise ReadbackError("cached receipt objects differ from the exact approved publication manifest")
    versions = ledger.get("Versions", [])
    markers = ledger.get("DeleteMarkers", [])
    if ledger.get("Name") != BUCKET or ledger.get("Prefix") != RUN_PREFIX or ledger.get("IsTruncated") is not False:
        raise ReadbackError("accepted freeze ledger has incorrect scope or is truncated")
    if len(versions) != 51 or len(markers) != 0:
        raise ReadbackError("accepted freeze ledger is not the expected 51-version/zero-marker snapshot")
    expected = {}
    for row in versions:
        key, version = row.get("Key"), row.get("VersionId")
        if not isinstance(key, str) or not key.startswith(RUN_PREFIX) or not isinstance(version, str) or not version:
            raise ReadbackError("accepted freeze ledger has invalid key/version identity")
        ident = (key, version)
        if ident in expected:
            raise ReadbackError("accepted freeze ledger duplicates a key/version")
        expected[ident] = {"bytes": row.get("Size"), "isLatest": row.get("IsLatest")}
    if len({k for k, _ in expected}) != 48 or sum(1 for x in expected.values() if x["isLatest"]) != 48:
        raise ReadbackError("accepted freeze ledger does not contain 51 versions across 48 keys with 48 latest")
    return published, receipt, {"versions": expected, "sha256": ACCEPTED_LEDGER_SHA256}


def list_all_versions(profile: str, *, runner=subprocess.run) -> tuple[list[dict], list[dict]]:
    """Use explicit bounded marker pagination; AWS CLI auto-pagination is disabled."""
    versions, markers = [], []
    key_marker = version_marker = None
    for _ in range(1000):
        args = ["s3api", "list-object-versions", "--bucket", BUCKET, "--prefix", RUN_PREFIX,
                "--expected-bucket-owner", ACCOUNT, "--no-paginate", "--output", "json"]
        if key_marker:
            args += ["--key-marker", key_marker]
        if version_marker:
            args += ["--version-id-marker", version_marker]
        response = read_json(aws(profile, *args, runner=runner))
        page_versions, page_markers = response.get("Versions", []), response.get("DeleteMarkers", [])
        if not isinstance(page_versions, list) or not isinstance(page_markers, list):
            raise ReadbackError("version listing returned malformed page rows")
        versions.extend(page_versions)
        markers.extend(page_markers)
        if len(versions) + len(markers) > MAX_RUN_VERSIONS:
            raise ReadbackError("run-prefix listing exceeds the 20,000 version/marker bound")
        if response.get("IsTruncated") is not True:
            return versions, markers
        next_key, next_version = response.get("NextKeyMarker"), response.get("NextVersionIdMarker")
        if not isinstance(next_key, str) or not next_key or (next_key, next_version) == (key_marker, version_marker):
            raise ReadbackError("version listing pagination markers are missing or did not advance")
        key_marker, version_marker = next_key, next_version
    raise ReadbackError("run-prefix listing exceeded 1,000 explicitly paginated pages")


def readback_new_outputs(profile: str, cluster_id: str, output_root: Path, receipt_path: Path,
                         publication_path: Path, publication_sha: str, complete_receipt_path: Path,
                         complete_receipt_sha: str, ledger_path: Path, ledger_sha: str,
                         allow_partial_failure_evidence: bool = False, *,
                         bootstrap_repair_proposal: Path | None = None,
                         bootstrap_repair_proposal_sha: str | None = None,
                         bootstrap_repair_binding: Path | None = None,
                         bootstrap_repair_binding_sha: str | None = None,
                         repair_source_commit: str | None = None,
                         prior_failed_readback: Path | None = None,
                         prior_failed_readback_sha: str | None = None,
                         runner=subprocess.run) -> dict:
    published, _, accepted = validate_reused_proofs(publication_path, complete_receipt_path, ledger_path,
                                                     publication_sha, complete_receipt_sha, ledger_sha)
    repair = launch_binding.load_repair_extension(
        {}, str(bootstrap_repair_proposal) if bootstrap_repair_proposal else None,
        bootstrap_repair_proposal_sha, str(bootstrap_repair_binding) if bootstrap_repair_binding else None,
        bootstrap_repair_binding_sha, repair_source_commit)
    repair_args = (bootstrap_repair_proposal, bootstrap_repair_proposal_sha,
                   bootstrap_repair_binding, bootstrap_repair_binding_sha, repair_source_commit)
    if any(x is not None for x in repair_args) and repair is None:
        raise ReadbackError("bootstrap repair extension inputs are incomplete")
    if (prior_failed_readback is None) != (prior_failed_readback_sha is None):
        raise ReadbackError("prior failed readback requires both receipt path and SHA-256")
    prior_logs: dict[tuple[str, str], dict] = {}
    prior_cluster_id = None
    if prior_failed_readback:
        try:
            prior_doc = json.loads(prior_failed_readback.read_text(encoding="utf-8"))
            prior_cluster_id = prior_doc.get("clusterId")
            if prior_cluster_id != "j-0457538KRIY6OWKXPWF":
                raise ReadbackError("prior partial receipt is not bound to the approved failed cluster")
            prior_receipt, prior_tuples, _ = failure_evidence._readback_logs(
                prior_failed_readback, prior_failed_readback_sha, prior_cluster_id)
        except Exception as exc:
            raise ReadbackError(f"prior failed readback receipt is invalid: {exc}") from exc
        if len(prior_tuples) != 30:
            raise ReadbackError("prior partial receipt is not the approved 30-log failure snapshot")
        prior_logs = {(row["key"], row["versionId"]): row for row in prior_receipt["objects"]}
    if not re.fullmatch(r"j-[A-Za-z0-9]+", cluster_id):
        raise ReadbackError("cluster ID must be an exact EMR cluster ID")
    pub.verify_executor_identity(profile, "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole")
    cluster = read_json(aws(profile, "emr", "describe-cluster", "--cluster-id", cluster_id, "--output", "json", runner=runner)).get("Cluster", {})
    tags = {x.get("Key"): x.get("Value") for x in cluster.get("Tags", [])}
    state = cluster.get("Status", {}).get("State")
    if cluster.get("Id") != cluster_id or tags.get("RunId") != RUN_ID or tags.get("Purpose") != "scholarchain-phase6-validation" or state not in {"TERMINATED", "TERMINATED_WITH_ERRORS"}:
        raise ReadbackError("exact tagged terminal EMR cluster must be verified before output/log readback")
    if read_json(aws(profile, "s3api", "get-bucket-versioning", "--bucket", BUCKET,
                     "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner)).get("Status") != "Enabled":
        raise ReadbackError("bucket versioning is not Enabled")
    versions, markers = list_all_versions(profile, runner=runner)
    if markers:
        raise ReadbackError("delete marker blocks exact output/log evidence closure")
    actual_base = {}
    extra = []
    reused_repair = []
    reused_prior_logs = []
    for item in versions:
        key, version = item.get("Key"), item.get("VersionId")
        if not isinstance(key, str) or not key.startswith(RUN_PREFIX) or not isinstance(version, str) or not version or version == "null":
            raise ReadbackError("live run inventory contains invalid key/version")
        ident = (key, version)
        if ident in actual_base:
            raise ReadbackError("live run inventory contains a duplicate key/version")
        row = {"bytes": item.get("Size"), "isLatest": item.get("IsLatest")}
        if ident in accepted["versions"]:
            actual_base[ident] = row
        elif repair and key == repair["object"]["key"] and version == repair["versionId"]:
            if row != {"bytes": repair["object"]["bytes"], "isLatest": True}:
                raise ReadbackError("exact repair bootstrap version has unexpected size or is not current")
            reused_repair.append({"key": key, "versionId": version, **row,
                                  "sha256": repair["object"]["sha256"],
                                  "proposalSha256": repair["proposalSha256"],
                                  "bindingSha256": repair["bindingSha256"],
                                  "classification": "REUSED_IMMUTABLE_REPAIR_EXTENSION_NO_GET"})
        elif ident in prior_logs:
            prior = prior_logs[ident]
            if row != {"bytes": prior["bytes"], "isLatest": True}:
                raise ReadbackError("preserved failed-attempt log tuple size/current flag changed")
            reused_prior_logs.append({"key": key, "versionId": version, **row,
                                      "sha256": prior["sha256"],
                                      "classification": "REUSED_PRIOR_PARTIAL_FAILURE_LOG_NO_GET"})
        else:
            repair_key = f"{RUN_PREFIX}repairs/"
            if key.startswith(repair_key):
                raise ReadbackError(f"unknown bootstrap repair key or VersionId: {key}")
            if key.startswith(RUN_PREFIX + "logs/"):
                if prior_cluster_id and key.startswith(f"{RUN_PREFIX}logs/{prior_cluster_id}/"):
                    raise ReadbackError(f"unknown old failed-attempt log version: {key}")
                if not key.startswith(f"{RUN_PREFIX}logs/{cluster_id}/") or row["isLatest"] is not True:
                    raise ReadbackError(f"unapproved or noncurrent cluster log version: {key}")
            elif not key.startswith(RUN_PREFIX + "output/") or row["isLatest"] is not True:
                raise ReadbackError(f"unexpected new run object outside current output/current cluster logs: {key}")
            if not key.startswith(RUN_PREFIX + "output/") and not key.startswith(f"{RUN_PREFIX}logs/{cluster_id}/"):
                raise ReadbackError(f"unexpected new run object outside output/ or logs/: {key}")
            extra.append({"key": key, "versionId": version, "bytes": row["bytes"], "isLatest": row["isLatest"]})
    if actual_base != accepted["versions"]:
        raise ReadbackError("live inventory differs from immutable 51-version/48-key freeze ledger")
    if (not extra and repair is None and prior_failed_readback is None) or len(extra) > MAX_FILES or any(not isinstance(x["bytes"], int) or x["bytes"] < 0 for x in extra):
        raise ReadbackError("new output/log inventory is empty, malformed, or exceeds the 10,000-file limit")
    manifest_rows = [x for x in extra if x["key"] == MANIFEST_KEY]
    if len(manifest_rows) > 1:
        raise ReadbackError("multiple new versions of the evidence export manifest are present")
    manifest_document = None
    manifest_receipt = None
    if not manifest_rows:
        if not allow_partial_failure_evidence:
            raise ReadbackError("evidence export manifest is missing; partial failure capture requires explicit opt-in")
    else:
        row = manifest_rows[0]
        fd, name = tempfile.mkstemp(prefix="phase6-export-manifest-")
        os.close(fd)
        temp = Path(name)
        try:
            response = read_json(aws(profile, "s3api", "get-object", "--bucket", BUCKET,
                                     "--key", row["key"], "--version-id", row["versionId"],
                                     "--expected-bucket-owner", ACCOUNT, str(temp), runner=runner))
            manifest_sha, manifest_size = digest(temp)
            if response.get("VersionId") != row["versionId"] or manifest_size != row["bytes"] or manifest_size > 512 * 1024 * 1024:
                raise ReadbackError("exact export manifest version or size readback failed")
            manifest_document = json.loads(temp.read_bytes())
            export_rows = validate_manifest(manifest_document)
            missing_sources = manifest_document.get("missingSources")
            complete_export = manifest_document.get("completeEvidenceClosure")
            if not isinstance(missing_sources, list) or not isinstance(complete_export, bool):
                raise ReadbackError("present export manifest lacks valid closure fields")
            listed_export = {(x["key"], x["versionId"]): x for x in extra}
            for exported in export_rows:
                actual = listed_export.get((exported["key"], exported["versionId"]))
                if actual is None or actual["bytes"] != exported["bytes"]:
                    raise ReadbackError("export manifest references an output version absent from the exact inventory")
            manifest_receipt = {"key": row["key"], "versionId": row["versionId"],
                                "sha256": manifest_sha, "bytes": manifest_size,
                                "status": "PASS_MANIFEST_VALIDATION",
                                "completeEvidenceClosure": complete_export,
                                "missingSources": missing_sources,
                                "applicationEvidenceComplete": "PENDING_SEMANTIC_CHECK"}
        finally:
            temp.unlink(missing_ok=True)
    if sum(x["bytes"] for x in extra if x["key"].startswith(RUN_PREFIX + "output/")) > MAX_BYTES:
        raise ReadbackError("new output evidence exceeds 2 GiB")
    if any(x["bytes"] > MAX_LOG_OBJECT_BYTES for x in extra if x["key"].startswith(RUN_PREFIX + "logs/")) or sum(x["bytes"] for x in extra if x["key"].startswith(RUN_PREFIX + "logs/")) > MAX_LOG_TOTAL_BYTES:
        raise ReadbackError("new logs exceed explicit 256-MiB per-file/1-GiB total limits")
    output_root.mkdir(parents=True, exist_ok=False)
    object_receipts, total = [], 0
    exported_objects = {(x["key"], x["versionId"]): x for x in (validate_manifest(manifest_document) if manifest_document else [])}
    for row in sorted(extra, key=lambda x: (x["key"], x["versionId"])):
        key_rel = row["key"][len(RUN_PREFIX):]
        identity = (row["key"], row["versionId"])
        bound = exported_objects.get(identity)
        # Canonical exported files retain their validated tree names for downstream inspectors.
        # Unbound logs/cache entries remain version-suffixed so same-key versions never collide.
        version_suffix = hashlib.sha256(row["versionId"].encode("utf-8")).hexdigest()[:16]
        if bound:
            rel = f"export/{bound['relativePath']}"
        elif row["key"] == MANIFEST_KEY:
            rel = f"manifests/evidence-export-manifest.json.version-{version_suffix}"
        else:
            rel = f"unbound/{key_rel}.version-{version_suffix}"
        local = safe_output(output_root, rel)
        local.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix="phase6-new-output-")
        os.close(fd)
        temp = Path(name)
        try:
            response = read_json(aws(profile, "s3api", "get-object", "--bucket", BUCKET,
                                     "--key", row["key"], "--version-id", row["versionId"],
                                     "--expected-bucket-owner", ACCOUNT, str(temp), runner=runner))
            sha, size = digest(temp)
            if response.get("VersionId") != row["versionId"] or size != row["bytes"]:
                raise ReadbackError(f"exact output/log version or size readback failed: {row['key']}")
            if bound and (sha != bound["sha256"] or size != bound["bytes"]):
                raise ReadbackError(f"export manifest SHA-256/size mismatch: {row['key']}")
            is_manifest = row["key"] == MANIFEST_KEY
            is_unbound_output = row["key"].startswith(RUN_PREFIX + "output/") and not bound and not is_manifest
            is_service_log = row["key"].startswith(RUN_PREFIX + "logs/")
            if local.exists():
                raise ReadbackError(f"output/log destination collision: {local}")
            temp.replace(local)
            total += size
            object_receipts.append({"key": row["key"], "uri": f"s3://{BUCKET}/{row['key']}",
                                    "versionId": row["versionId"], "bytes": size, "sha256": sha,
                                    "relativePath": rel, "isLatest": row["isLatest"],
                                    "readbackStatus": ("PASS_MANIFEST_BOUND" if bound else
                                        "PASS_EXPORT_MANIFEST_READBACK" if is_manifest else
                                        "PARTIAL_MISSING_EXPORT_MANIFEST" if manifest_document is None else
                                        "PARTIAL_UNBOUND_OUTPUT" if is_unbound_output else
                                        "PASS_UNBOUND_SERVICE_LOG" if is_service_log else "PARTIAL_UNEXPECTED_OBJECT"),
                                    "preboundHashMatched": bound is not None,
                                    "hashProvenance": ("matched exact export-manifest SHA-256" if bound else
                                        "computed from exact full-byte version readback")})
        finally:
            temp.unlink(missing_ok=True)
    partial = manifest_document is None
    unbound_outputs = [x["key"] for x in extra if x["key"].startswith(RUN_PREFIX + "output/")
                       and x["key"] != MANIFEST_KEY
                       and (x["key"], x["versionId"]) not in exported_objects]
    transport_complete = manifest_document is not None and not unbound_outputs
    status = ("PARTIAL_MISSING_EXPORT_MANIFEST" if partial else
              "PARTIAL_UNBOUND_OUTPUT" if unbound_outputs else "PASS_MANIFEST_BOUND_READBACK")
    receipt = {"status": status,
               "transportComplete": transport_complete,
               "evidenceClosure": False,
               "applicationEvidenceComplete": "PENDING_SEMANTIC_CHECK",
               "unboundOutputObjects": unbound_outputs,
               "exportManifest": manifest_receipt,
               "canonicalExportRoot": str(output_root / "export") if manifest_document is not None else None,
               "account": ACCOUNT, "region": REGION,
               "bucket": BUCKET, "runId": RUN_ID, "clusterId": cluster_id, "clusterState": state,
               "publicationManifestSha256": ACCEPTED_PUBLICATION_SHA256,
               "completePublicationReceiptSha256": ACCEPTED_RECEIPT_SHA256,
               "acceptedFreezeLedgerSha256": ACCEPTED_LEDGER_SHA256,
               "reusedPublicationObjects": len(published), "reusedFreezeVersions": len(accepted["versions"]),
               "reusedRepairBootstrap": reused_repair,
               "reusedPriorFailureLogs": reused_prior_logs,
               "objects": object_receipts, "objectCount": len(object_receipts), "totalBytes": total,
               "outputRoot": str(output_root)}
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    receipt_path.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return receipt


def readback(profile: str, cluster_id: str, output_root: Path, receipt_path: Path,
             publication_path: Path, publication_sha256: str, *, runner=subprocess.run) -> dict:
    if not re.fullmatch(r"j-[A-Za-z0-9]+", cluster_id):
        raise ReadbackError("cluster ID must be an exact EMR cluster ID")
    pub.verify_executor_identity(profile, "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole")
    cluster_result = read_json(aws(profile, "emr", "describe-cluster", "--cluster-id", cluster_id, "--output", "json", runner=runner))
    cluster = cluster_result.get("Cluster", {})
    tags = {x.get("Key"): x.get("Value") for x in cluster.get("Tags", [])}
    state = cluster.get("Status", {}).get("State")
    if cluster.get("Id") != cluster_id or tags.get("RunId") != RUN_ID or tags.get("Purpose") != "scholarchain-phase6-validation" or state not in {"TERMINATED", "TERMINATED_WITH_ERRORS"}:
        raise ReadbackError("exact cluster ID/account tags/terminal state must be verified before evidence readback")
    versioning = read_json(aws(profile, "s3api", "get-bucket-versioning", "--bucket", BUCKET,
                               "--expected-bucket-owner", ACCOUNT, "--output", "json", runner=runner))
    if versioning.get("Status") != "Enabled":
        raise ReadbackError("bucket versioning is not Enabled")
    publication_raw = publication_path.read_bytes()
    publication_doc = json.loads(publication_raw)
    publication_objects = validate_publication(publication_doc, publication_raw, publication_sha256)
    versions = read_json(aws(profile, "s3api", "list-object-versions", "--bucket", BUCKET,
                             "--prefix", RUN_PREFIX, "--expected-bucket-owner", ACCOUNT,
                             "--output", "json", runner=runner))
    manifest_version = find_manifest_version(versions)
    version_rows = []
    for is_marker, collection in ((False, "Versions"), (True, "DeleteMarkers")):
        for item in versions.get(collection, []):
            key, version = item.get("Key"), item.get("VersionId")
            if not isinstance(key, str) or not key.startswith(RUN_PREFIX) or not isinstance(version, str) or not version:
                raise ReadbackError("S3 run-prefix inventory contains invalid/out-of-scope version")
            if is_marker:
                raise ReadbackError(f"delete marker blocks evidence closure and cleanup: {key} VersionId={version}")
            size = item.get("Size")
            if not isinstance(size, int) or isinstance(size, bool) or size < 0 or size > 512 * 1024 * 1024:
                raise ReadbackError(f"run-prefix object is over the per-object readback limit: {key}")
            version_rows.append({"key": key, "versionId": version, "bytes": size})
    if not version_rows or len(version_rows) > MAX_RUN_VERSIONS or sum(x["bytes"] for x in version_rows) > MAX_RUN_BYTES:
        raise ReadbackError("entire run-prefix version inventory exceeds the 20,000-object/3-GiB bound")
    multipart = read_json(aws(profile, "s3api", "list-multipart-uploads", "--bucket", BUCKET,
                              "--prefix", RUN_PREFIX, "--expected-bucket-owner", ACCOUNT,
                              "--output", "json", runner=runner))
    if multipart.get("Uploads"):
        raise ReadbackError("multipart uploads remain under the run prefix; record/abort them under cleanup approval")
    listed_versions = {(x["key"], x["versionId"]) for x in version_rows}
    expected_publication = set(publication_objects)
    if not expected_publication.issubset(listed_versions):
        raise ReadbackError("full run-prefix inventory is missing exact final publication versions")
    output_root.mkdir(parents=True, exist_ok=False)
    manifest_path = output_root / "evidence-export-manifest.json"
    fd, tmp_name = tempfile.mkstemp(prefix="phase6-export-manifest-")
    os.close(fd)
    temp = Path(tmp_name)
    try:
        get_response = read_json(aws(profile, "s3api", "get-object", "--bucket", BUCKET,
                                     "--key", MANIFEST_KEY, "--version-id", manifest_version,
                                     "--expected-bucket-owner", ACCOUNT, str(temp), runner=runner))
        manifest_sha, manifest_bytes = digest(temp)
        if get_response.get("VersionId") != manifest_version or manifest_bytes > 512 * 1024 * 1024:
            raise ReadbackError("manifest VersionId mismatch or manifest exceeds byte bound")
        document = json.loads(temp.read_bytes())
        rows = validate_manifest(document)
        manifest_path.write_bytes(temp.read_bytes())
    finally:
        temp.unlink(missing_ok=True)
    export_expected = {}
    for row in rows:
        identity = (row["key"], row["versionId"])
        if identity in export_expected:
            raise ReadbackError("export manifest has duplicate object/version entries")
        export_expected[identity] = row
        expected_pub = publication_objects.get(identity)
        if expected_pub and (expected_pub["sha256"] != row["sha256"] or expected_pub["bytes"] != row["bytes"]):
            raise ReadbackError("export and final publication bindings conflict for the same object/version")
    expected_objects = {**publication_objects}
    expected_objects.update({identity: {"sha256": row["sha256"], "bytes": row["bytes"], "role": "exported-evidence"} for identity, row in export_expected.items()})
    object_receipts = []
    total_readback = 0
    for index, version_row in enumerate(sorted(version_rows, key=lambda x: (x["key"], x["versionId"])), start=1):
        identity = (version_row["key"], version_row["versionId"])
        export_row = export_expected.get(identity)
        expected = expected_objects.get(identity)
        if export_row:
            rel = export_row["relativePath"]
            readback_class = "export-manifest-bound"
        elif expected:
            rel = f"published/{identity[0][len(RUN_PREFIX):]}"
            readback_class = "publication-manifest-bound"
        else:
            rel = f"unreferenced-run-object/{index:06d}/{PurePosixPath(identity[0]).name}"
            readback_class = "readback-only-run-object"
        local = safe_output(output_root, rel)
        local.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_name = tempfile.mkstemp(prefix="phase6-evidence-object-")
        os.close(fd)
        temp = Path(temp_name)
        try:
            response = read_json(aws(profile, "s3api", "get-object", "--bucket", BUCKET,
                                     "--key", version_row["key"], "--version-id", version_row["versionId"],
                                     "--expected-bucket-owner", ACCOUNT, str(temp), runner=runner))
            actual_sha, actual_size = digest(temp)
            if response.get("VersionId") != version_row["versionId"] or actual_size != version_row["bytes"]:
                raise ReadbackError(f"exact version/size readback failed for {version_row['key']}")
            if expected and (actual_sha != expected["sha256"] or actual_size != expected["bytes"]):
                raise ReadbackError(f"published/exported full-byte SHA/size mismatch for {version_row['key']}")
            if local.exists():
                raise ReadbackError(f"readback output already exists: {local}")
            local.parent.mkdir(parents=True, exist_ok=True)
            temp.replace(local)
            total_readback += actual_size
            object_receipts.append({"key": version_row["key"], "uri": f"s3://{BUCKET}/{version_row['key']}",
                                    "versionId": version_row["versionId"], "sha256": expected["sha256"] if expected else actual_sha,
                                    "readbackSha256": actual_sha, "bytes": actual_size,
                                    "readbackBytes": actual_size, "relativePath": rel,
                                    "readbackClass": readback_class, "readbackStatus": "PASS",
                                    "preboundHashMatched": expected is not None})
        finally:
            temp.unlink(missing_ok=True)
    manifest_local_sha, manifest_local_bytes = digest(manifest_path)
    manifest_receipt = next(x for x in object_receipts if x["key"] == MANIFEST_KEY and x["versionId"] == manifest_version)
    receipt = {
        "status": "PASS_FULL_BYTE_VERSION_READBACK", "account": ACCOUNT, "region": REGION,
        "bucket": BUCKET, "runId": RUN_ID, "clusterId": cluster_id, "clusterState": state,
        "exportManifest": document,
        "manifestReadback": {"key": MANIFEST_KEY, "versionId": manifest_version,
                             "sha256": manifest_sha, "readbackSha256": manifest_local_sha,
                             "bytes": manifest_bytes, "readbackBytes": manifest_local_bytes,
                             "readbackStatus": "PASS"},
        "objects": object_receipts,
        "totalBytes": total_readback,
        "objectCount": len(object_receipts),
        "publicationManifestSha256": publication_sha256,
        "unreferencedRunObjects": [{"key": x["key"], "versionId": x["versionId"], "bytes": x["bytes"], "sha256": x["readbackSha256"]} for x in object_receipts if x["readbackClass"] == "readback-only-run-object"],
        "outputRoot": str(output_root),
    }
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    receipt_path.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return receipt


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--cluster-id", required=True)
    p.add_argument("--output-root", type=Path, required=True)
    p.add_argument("--receipt", type=Path, required=True)
    p.add_argument("--publication-manifest", type=Path, required=True)
    p.add_argument("--publication-sha256", required=True)
    p.add_argument("--reuse-publication-proof", action="store_true",
                   help="reuse the accepted publication receipt and freeze ledger; fetch only new output/log versions")
    p.add_argument("--complete-publication-receipt", type=Path)
    p.add_argument("--complete-publication-receipt-sha256")
    p.add_argument("--accepted-freeze-ledger", type=Path)
    p.add_argument("--accepted-freeze-ledger-sha256")
    p.add_argument("--bootstrap-repair-proposal", type=Path)
    p.add_argument("--bootstrap-repair-proposal-sha256")
    p.add_argument("--bootstrap-repair-binding", type=Path)
    p.add_argument("--bootstrap-repair-binding-sha256")
    p.add_argument("--repair-source-commit")
    p.add_argument("--prior-failed-readback", type=Path)
    p.add_argument("--prior-failed-readback-sha256")
    p.add_argument("--allow-partial-failure-evidence", action="store_true",
                   help="allow output/log capture without an export manifest; marks the receipt partial")
    p.add_argument("--profile", default="scholarchain-readiness")
    p.add_argument("--execute", action="store_true")
    p.add_argument("--human-approved", action="store_true")
    a = p.parse_args()
    if a.allow_partial_failure_evidence and not a.reuse_publication_proof:
        p.error("--allow-partial-failure-evidence is available only with --reuse-publication-proof")
    if not a.execute:
        print(json.dumps({"mode": "offline-plan", "account": ACCOUNT, "region": REGION,
                          "bucket": BUCKET, "manifestKey": MANIFEST_KEY,
                          "clusterId": a.cluster_id, "readVersionIds": "exact values from uploaded manifest",
                          "reusePublicationProof": a.reuse_publication_proof,
                          "allowPartialFailureEvidence": a.allow_partial_failure_evidence,
                          "requiredReuseBindings": ([ACCEPTED_PUBLICATION_SHA256, ACCEPTED_RECEIPT_SHA256,
                              ACCEPTED_LEDGER_SHA256] if a.reuse_publication_proof else []),
                          "maxFiles": MAX_FILES, "maxBytes": MAX_BYTES,
                          "maxRunVersions": MAX_RUN_VERSIONS, "maxRunBytes": MAX_RUN_BYTES,
                          "maxLogObjectBytes": MAX_LOG_OBJECT_BYTES, "maxLogTotalBytes": MAX_LOG_TOTAL_BYTES,
                          "awsCalls": 0, "modeledActions": ["STS identity check", "exact tagged terminal cluster read",
                              "versioning read", "exact manifest-key version listing", "full GetObject of manifest and exact files"],
                          "writes": "local receipt and full-byte readback copies only"}, indent=2, sort_keys=True))
        return 0
    if not a.human_approved or os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
        raise SystemExit("execution requires --human-approved and SCHOLARCHAIN_HUMAN_APPROVED=YES")
    if a.profile != "scholarchain-readiness":
        raise SystemExit("profile must exactly match the approved Ohio profile")
    try:
        if a.reuse_publication_proof:
            if not all((a.complete_publication_receipt, a.complete_publication_receipt_sha256,
                        a.accepted_freeze_ledger, a.accepted_freeze_ledger_sha256)):
                raise ReadbackError("reuse mode requires the explicit receipt and freeze-ledger files and SHA-256 bindings")
            receipt = readback_new_outputs(a.profile, a.cluster_id, a.output_root, a.receipt,
                                           a.publication_manifest, a.publication_sha256,
                                           a.complete_publication_receipt, a.complete_publication_receipt_sha256,
                                           a.accepted_freeze_ledger, a.accepted_freeze_ledger_sha256,
                                           a.allow_partial_failure_evidence,
                                           bootstrap_repair_proposal=a.bootstrap_repair_proposal,
                                           bootstrap_repair_proposal_sha=a.bootstrap_repair_proposal_sha256,
                                           bootstrap_repair_binding=a.bootstrap_repair_binding,
                                           bootstrap_repair_binding_sha=a.bootstrap_repair_binding_sha256,
                                           repair_source_commit=a.repair_source_commit,
                                           prior_failed_readback=a.prior_failed_readback,
                                           prior_failed_readback_sha=a.prior_failed_readback_sha256)
        else:
            receipt = readback(a.profile, a.cluster_id, a.output_root, a.receipt,
                               a.publication_manifest, a.publication_sha256)
        print(json.dumps({"status": receipt["status"], "files": len(receipt["objects"]),
                          "totalBytes": receipt["totalBytes"], "receipt": str(a.receipt)}, sort_keys=True))
        return 0
    except Exception as exc:
        print(json.dumps({"status": "FAILED_CLOSED", "error": f"{type(exc).__name__}: {exc}"}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
