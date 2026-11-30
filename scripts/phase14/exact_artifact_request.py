"""Fetch one task-bound, exact-version Phase 6 loader request into a private file.

The caller must first run ``private_linux.bootstrap_identity`` and pass its
verified task identity and sanitized AWS CLI environment. This module makes
exactly one bounded S3 GetObject through the existing pinned-CLI helper; it does
not fetch the referenced proof objects itself.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from pathlib import Path
from typing import Callable

try:
    from . import private_linux
except ImportError:  # direct module loading in isolated operator package tests
    import private_linux

MAX_REQUEST_BYTES = 1_048_576
MAX_PROOF_OBJECTS = 20_000
MAX_TOTAL_READ_BYTES = 256 * 1024 * 1024
MAX_PROOF_OBJECT_BYTES = 256 * 1024 * 1024
MAX_LOADER_REQUESTS = 200_000
MAX_LOADER_ITEMS = 200_000
FIXED_FILENAME = "phase15-loader-request.json"
REGION = "us-east-2"
_SHA = re.compile(r"[0-9a-f]{64}")
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_VERSION = re.compile(r"[A-Za-z0-9+=/_.-]{1,1024}")


class RequestRefused(ValueError):
    pass


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _reject_constant(_value):
    raise ValueError("non-finite JSON constant")


def _bounded_tree(value, *, depth=0, counter=None):
    if counter is None:
        counter = [0]
    counter[0] += 1
    if depth > 40 or counter[0] > 250_000:
        raise RequestRefused("request_json_structure_bound")
    if type(value) is dict:
        if any(type(key) is not str or len(key.encode("utf-8")) > 4096 for key in value):
            raise RequestRefused("request_json_key_bound")
        for child in value.values():
            _bounded_tree(child, depth=depth + 1, counter=counter)
    elif type(value) is list:
        if len(value) > 100_000:
            raise RequestRefused("request_json_array_bound")
        for child in value:
            _bounded_tree(child, depth=depth + 1, counter=counter)
    elif type(value) is str:
        if len(value.encode("utf-8")) > MAX_REQUEST_BYTES:
            raise RequestRefused("request_json_string_bound")
    elif value is not None and type(value) not in (bool, int, float):
        raise RequestRefused("request_json_value_invalid")
    elif type(value) is float and (value != value or value in (float("inf"), float("-inf"))):
        raise RequestRefused("request_json_number_invalid")
    return counter[0]


def _safe_key(key: str) -> bool:
    return (type(key) is str and bool(key) and len(key.encode("utf-8")) <= 1024 and
            not key.startswith("/") and "\\" not in key and
            all(part not in ("", ".", "..") and not any(ord(c) < 32 for c in part)
                for part in key.split("/")))


def _valid_scope(bucket: str, prefix: str) -> bool:
    if (type(bucket) is not str or not _BUCKET.fullmatch(bucket) or type(prefix) is not str or
            not prefix or prefix.startswith("/") or not prefix.endswith("/") or "\\" in prefix or
            any(ord(c) < 32 for c in prefix)):
        return False
    return all(part not in ("", ".", "..") for part in prefix[:-1].split("/"))


_RUN_KEYS = {
    "runId", "sourceSnapshot", "policyVersion", "windowLabel", "windowStart", "windowEnd",
    "sourceHash", "identityResolutionHash", "policyHash", "codeHash", "buildHash",
}
_SOURCE_KEYS = {"uri", "versionId", "sha256", "bytes"}
_DIGEST_KEYS = {"path", "bytes", "sha256"}
CANONICAL_DDB_TABLES = {"RunLedger", "EntityLinkCache", "QuerySession", "EvidenceBundle", "ArtifactRegistry", "ResearcherMetricCache"}
_BOUND_KEYS = {
    "maxTotalBytes", "maxRequests", "maxDdbItems", "maxVertices", "maxEdges",
    "maxBatches", "maxTotalVertices", "maxTotalEdges", "maxStatusReads",
    "maxGraphReadbackRows", "deadlineEpochMillis", "timeoutMillis",
    "requiredRetainUntilEpochMillis",
}


def _exact_text(value, *, maximum=4096) -> bool:
    return (type(value) is str and bool(value) and len(value.encode("utf-8")) <= maximum and
            not any(ord(c) < 32 for c in value))


def _positive_int(value, maximum: int) -> bool:
    return type(value) is int and 1 <= value <= maximum


def _validate_run(value) -> None:
    if type(value) is not dict or set(value) != _RUN_KEYS:
        raise RequestRefused("request_json_run_shape_invalid")
    for key in ("runId", "sourceSnapshot", "policyVersion", "sourceHash", "identityResolutionHash",
                "policyHash", "codeHash", "buildHash"):
        if not _exact_text(value[key]):
            raise RequestRefused("request_json_run_value_invalid")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{2,127}", value["runId"]):
        raise RequestRefused("request_json_run_id_invalid")
    if value["windowLabel"] is not None and not _exact_text(value["windowLabel"]):
        raise RequestRefused("request_json_window_invalid")
    for key in ("windowStart", "windowEnd"):
        if value[key] is not None and (type(value[key]) is not int or value[key] < 0):
            raise RequestRefused("request_json_window_invalid")


def _validate_source(value, *, bucket: str, prefix: str, relative_path: str | None = None) -> tuple:
    if type(value) is not dict or set(value) != _SOURCE_KEYS:
        raise RequestRefused("request_json_source_shape_invalid")
    uri = value["uri"]
    root = f"s3://{bucket}/{prefix}"
    if (type(uri) is not str or not uri.startswith(root) or not _safe_key(uri[len(root):]) or
            (relative_path is not None and uri != root + relative_path) or
            type(value["versionId"]) is not str or not _VERSION.fullmatch(value["versionId"]) or
            value["versionId"] == "null" or type(value["sha256"]) is not str or
            not _SHA.fullmatch(value["sha256"]) or type(value["bytes"]) is not int or
            not 1 <= value["bytes"] <= MAX_PROOF_OBJECT_BYTES):
        raise RequestRefused("request_json_source_binding_invalid")
    return (uri, value["versionId"], value["sha256"], value["bytes"])


def _validate_request_document(raw: bytes, *, expected_bucket: str, expected_prefix: str,
                               expected_account: str) -> dict:
    if type(raw) is not bytes or not 1 <= len(raw) <= MAX_REQUEST_BYTES:
        raise RequestRefused("request_json_byte_bound")
    try:
        document = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs,
                              parse_constant=_reject_constant)
    except Exception:
        raise RequestRefused("request_json_invalid") from None
    if type(document) is not dict:
        raise RequestRefused("request_json_root_invalid")
    _bounded_tree(document)
    required = {"schemaVersion", "mode", "accountId", "callerRoleArn", "region", "bucketName",
                "publishedRun", "physicalTables", "physicalTableArns", "neptuneEndpoint",
                "loaderRoleArn", "bounds", "publishedArtifacts"}
    if set(document) != required:
        raise RequestRefused("request_json_binding_shape_invalid")
    if (document["schemaVersion"] != "scholarchain.published-storage-loader.v1" or
            document["region"] != REGION or document["bucketName"] != expected_bucket):
        raise RequestRefused("request_json_storage_scope_mismatch")
    if not _valid_scope(expected_bucket, expected_prefix):
        raise RequestRefused("request_json_storage_scope_invalid")
    account = document["accountId"]
    if (type(account) is not str or not re.fullmatch(r"[0-9]{12}", account) or account != expected_account or
            type(document["callerRoleArn"]) is not str or
            not re.fullmatch(rf"arn:aws:iam::{account}:role/[A-Za-z0-9+=,.@_/-]{{1,512}}", document["callerRoleArn"]) or
            type(document["loaderRoleArn"]) is not str or
            not re.fullmatch(rf"arn:aws:iam::{account}:role/[A-Za-z0-9+=,.@_/-]{{1,512}}", document["loaderRoleArn"])):
        raise RequestRefused("request_json_identity_binding_invalid")
    bucket = document["bucketName"]
    if type(bucket) is not str or not _BUCKET.fullmatch(bucket):
        raise RequestRefused("request_json_bucket_invalid")
    endpoint = document["neptuneEndpoint"]
    endpoint_match = (re.fullmatch(r"https://([a-z0-9.-]+):8182", endpoint)
                      if type(endpoint) is str else None)
    if not endpoint_match or not endpoint_match.group(1).endswith(f".{REGION}.neptune.amazonaws.com"):
        raise RequestRefused("request_json_neptune_endpoint_invalid")
    tables = document["physicalTables"]
    if (type(tables) is not dict or not 1 <= len(tables) <= 6 or
            not set(tables).issubset(CANONICAL_DDB_TABLES) or
            any(not re.fullmatch(r"[A-Za-z0-9_.-]+", key) or not _exact_text(value, maximum=255) or
                not re.fullmatch(r"[A-Za-z0-9_.-]{3,255}", value) for key, value in tables.items()) or
            len(set(tables.values())) != len(tables)):
        raise RequestRefused("request_json_physical_tables_invalid")
    table_arns = document.get("physicalTableArns")
    if (type(table_arns) is not dict or set(table_arns) != set(tables) or
            any(type(name) is not str or type(arn) is not str or
                arn != f"arn:aws:dynamodb:{REGION}:{account}:table/{tables[name]}"
                for name, arn in table_arns.items())):
        raise RequestRefused("request_json_physical_table_arns_invalid")
    if type(document["publishedRun"]) is not dict:
        raise RequestRefused("request_json_published_run_invalid")
    published = document["publishedRun"]
    published_keys = {"prefix", "fixture", "fixtureSha256", "expectedRun", "expectedProof",
                      "proofObjectsByPath", "maxFixtureBytes", "maxProofObjectBytes", "maxTotalReadBytes",
                      "maxS3Reads", "startupDeadlineMillis"}
    if set(published) != published_keys or published.get("prefix") != expected_prefix:
        raise RequestRefused("request_json_published_run_shape_or_scope_invalid")
    if type(document["mode"]) is not str or document["mode"] not in ("publish", "execute"):
        raise RequestRefused("request_json_mode_invalid")
    artifacts = document["publishedArtifacts"]
    if (document["mode"] == "publish") != (artifacts is None):
        raise RequestRefused("request_json_artifact_mode_mismatch")
    run_id = (published.get("expectedRun", {}).get("runId")
              if type(published.get("expectedRun")) is dict else None)
    if artifacts is not None:
        if type(artifacts) is not list or not artifacts or len(artifacts) > 256:
            raise RequestRefused("request_json_artifacts_shape_or_count_invalid")
        base = f"s3://{bucket}/graph/neptune-load/run_id={run_id}/content="
        app_prefix = f"s3://{bucket}/graph/neptune-load-manifests/run_id={run_id}/"
        seen = set()
        for batch in artifacts:
            if type(batch) is not dict or set(batch) != {"vertices", "edges", "applicationManifest"}:
                raise RequestRefused("request_json_artifacts_shape_invalid")
            for name in ("vertices", "edges", "applicationManifest"):
                ref = batch[name]
                if type(ref) is not dict or set(ref) != _SOURCE_KEYS:
                    raise RequestRefused("request_json_artifact_reference_invalid")
                if (not _exact_text(ref["uri"]) or type(ref["versionId"]) is not str or
                        not _VERSION.fullmatch(ref["versionId"]) or ref["versionId"] == "null" or
                        type(ref["sha256"]) is not str or not _SHA.fullmatch(ref["sha256"]) or
                        type(ref["bytes"]) is not int or ref["bytes"] <= 0):
                    raise RequestRefused("request_json_artifact_reference_invalid")
            vertices, edges, app_manifest = batch["vertices"], batch["edges"], batch["applicationManifest"]
            digest = _SHA.pattern
            if (not re.fullmatch(re.escape(base) + digest + r"/vertices\.csv", vertices["uri"]) or
                    edges["uri"] != vertices["uri"].removesuffix("vertices.csv") + "edges.csv"):
                raise RequestRefused("request_json_graph_artifact_binding_invalid")
            if not (app_manifest["uri"].startswith(app_prefix) and
                    re.fullmatch(digest + r"\.json", app_manifest["uri"][len(app_prefix):])):
                raise RequestRefused("request_json_application_manifest_binding_invalid")
            identity = (vertices["uri"], vertices["versionId"], edges["uri"], edges["versionId"],
                        app_manifest["uri"], app_manifest["versionId"])
            if identity in seen:
                raise RequestRefused("request_json_duplicate_batch_artifacts")
            seen.add(identity)
    expected_run = published.get("expectedRun")
    _validate_run(expected_run)
    run_prefix = expected_prefix
    if published.get("fixtureSha256") != published.get("fixture", {}).get("sha256"):
        raise RequestRefused("request_json_fixture_hash_mismatch")
    if not _SHA.fullmatch(published["fixtureSha256"]):
        raise RequestRefused("request_json_fixture_hash_invalid")
    fixture = published.get("fixture")
    if (type(fixture) is not dict or set(fixture) != {"key", "versionId", "sha256", "bytes", "run", "sources"} or
            type(fixture.get("key")) is not str or not _safe_key(fixture["key"]) or
            not fixture["key"].startswith(run_prefix) or type(fixture.get("versionId")) is not str or
            not _VERSION.fullmatch(fixture["versionId"]) or fixture["versionId"] == "null" or
            type(fixture.get("sha256")) is not str or not _SHA.fullmatch(fixture["sha256"]) or
            type(fixture.get("bytes")) is not int or fixture["bytes"] <= 0 or
            type(fixture.get("sources")) is not list or len(fixture["sources"]) > MAX_PROOF_OBJECTS):
        raise RequestRefused("request_json_fixture_binding_invalid")
    _validate_run(fixture["run"])
    if fixture["run"] != expected_run:
        raise RequestRefused("request_json_fixture_run_mismatch")
    refs = published["proofObjectsByPath"]
    if type(refs) is not dict or len(refs) > MAX_PROOF_OBJECTS:
        raise RequestRefused("request_json_proof_reference_count_bound")
    total = 0
    for path, reference in refs.items():
        if not _safe_key(path):
            raise RequestRefused("request_json_proof_reference_invalid")
        _validate_source(reference, bucket=expected_bucket, prefix=expected_prefix, relative_path=path)
        total += reference["bytes"]
    if fixture["bytes"] > MAX_TOTAL_READ_BYTES:
        raise RequestRefused("request_json_fixture_binding_invalid")
    total += fixture["bytes"]
    expected_proof = published["expectedProof"]
    if type(expected_proof) is not dict or set(expected_proof) != {
            "evidenceRun", "runId", "bindingFileSha256", "relationInventorySha256",
            "artifactInventorySha256", "storageAuditSha256", "files"}:
        raise RequestRefused("request_json_expected_provenance_invalid")
    for field in ("evidenceRun", "runId"):
        if not _exact_text(expected_proof[field]):
            raise RequestRefused("request_json_expected_provenance_invalid")
    if expected_proof["runId"] != expected_run["runId"]:
        raise RequestRefused("request_json_expected_provenance_run_mismatch")
    for field in ("bindingFileSha256", "relationInventorySha256", "artifactInventorySha256", "storageAuditSha256"):
        if type(expected_proof[field]) is not str or not _SHA.fullmatch(expected_proof[field]):
            raise RequestRefused("request_json_expected_provenance_invalid")
    proof_files = expected_proof.get("files")
    if type(proof_files) is not list or len(proof_files) > MAX_PROOF_OBJECTS:
        raise RequestRefused("request_json_expected_proof_file_count_bound")
    proof_by_path = {}
    for row in proof_files:
        if (type(row) is not dict or set(row) != _DIGEST_KEYS or type(row.get("path")) is not str or not _safe_key(row["path"]) or
                type(row.get("sha256")) is not str or not _SHA.fullmatch(row["sha256"]) or
                type(row.get("bytes")) is not int or not 0 <= row["bytes"] <= MAX_PROOF_OBJECT_BYTES or
                row["path"] in proof_by_path):
            raise RequestRefused("request_json_expected_proof_file_invalid")
        proof_by_path[row["path"]] = (row["sha256"], row["bytes"])
    if set(proof_by_path) != set(refs):
        raise RequestRefused("request_json_proof_path_set_mismatch")
    for path, ref in refs.items():
        if proof_by_path[path] != (ref["sha256"], ref["bytes"]):
            raise RequestRefused("request_json_proof_hash_or_size_mismatch")
    source_tuples = set()
    for ref in fixture["sources"]:
        source_tuples.add(_validate_source(ref, bucket=expected_bucket, prefix=expected_prefix))
    proof_tuples = {(ref["uri"], ref["versionId"], ref["sha256"], ref["bytes"]) for ref in refs.values()}
    if source_tuples != proof_tuples:
        raise RequestRefused("request_json_fixture_source_set_mismatch")
    bounds = document["bounds"]
    if type(bounds) is not dict or set(bounds) != _BOUND_KEYS:
        raise RequestRefused("request_json_outer_bounds_shape_invalid")
    limits = (("maxTotalBytes", MAX_TOTAL_READ_BYTES), ("maxRequests", MAX_LOADER_REQUESTS),
              ("maxDdbItems", MAX_LOADER_ITEMS), ("maxVertices", MAX_LOADER_ITEMS),
              ("maxEdges", MAX_LOADER_ITEMS), ("maxBatches", 256),
              ("maxTotalVertices", 1_000_000), ("maxTotalEdges", 2_000_000),
              ("maxStatusReads", 256),
              ("maxGraphReadbackRows", 101), ("deadlineEpochMillis", 9_007_199_254_740_991),
              ("timeoutMillis", 300_000), ("requiredRetainUntilEpochMillis", 9_007_199_254_740_991))
    if any(not _positive_int(bounds[key], maximum) for key, maximum in limits):
        raise RequestRefused("request_json_outer_bounds_invalid")
    now_ms = int(__import__("time").time() * 1000)
    if (bounds["deadlineEpochMillis"] <= now_ms or
            bounds["timeoutMillis"] > bounds["deadlineEpochMillis"] - now_ms or
            bounds["requiredRetainUntilEpochMillis"] < bounds["deadlineEpochMillis"] or
            bounds["maxRequests"] < bounds["maxDdbItems"] * 3 + bounds["maxStatusReads"] +
            bounds["maxBatches"] * 12 + 540):
        raise RequestRefused("request_json_outer_bounds_inconsistent")
    inner_bounds = (published["maxFixtureBytes"], published["maxProofObjectBytes"],
                    published["maxTotalReadBytes"], published["maxS3Reads"],
                    published["startupDeadlineMillis"])
    if (any(type(v) is not int or v <= 0 for v in inner_bounds) or
            published["maxFixtureBytes"] > bounds["maxTotalBytes"] or
            published["maxProofObjectBytes"] > bounds["maxTotalBytes"] or
            published["maxTotalReadBytes"] > bounds["maxTotalBytes"] or
            published["maxS3Reads"] > bounds["maxRequests"] or
            published["startupDeadlineMillis"] > bounds["timeoutMillis"] or
            fixture["bytes"] > published["maxFixtureBytes"] or
            any(ref["bytes"] > published["maxProofObjectBytes"] for ref in refs.values()) or
            total > published["maxTotalReadBytes"] or
            published["maxS3Reads"] < len(refs) + 1 or
            (artifacts is not None and len(artifacts) > bounds["maxBatches"])):
        raise RequestRefused("request_json_inner_outer_budget_mismatch")
    return document


def materialize_exact_request(*, binding: dict, expected_request_bucket: str,
                              expected_request_prefix: str, expected_artifact_bucket: str,
                              expected_artifact_prefix: str,
                              expected_account: str, task_identity: dict, inherited_env: dict[str, str],
                              aws_env: dict[str, str], aws_cli_path: str, aws_cli_sha256: str,
                              output_dir: str | Path, git_root: str | Path,
                              runner: Callable | None = None) -> dict:
    """Fetch one reviewed S3 VersionId and create a private, write-once JSON input file.

    ``binding`` is supplied as typed values from the future approved task definition,
    not decoded from an arbitrary environment JSON blob. ``task_identity`` and
    ``aws_env`` must be the outputs of the existing ``bootstrap_identity`` call.
    The loader's task role must separately scope GetObject to the bound request prefix
    and required Phase 6 artifact prefixes.
    """
    if type(binding) is not dict or set(binding) != {"bucket", "key", "versionId", "sha256", "byteLength"}:
        raise RequestRefused("request_object_binding_shape_invalid")
    if (type(expected_account) is not str or not re.fullmatch(r"\d{12}", expected_account) or
            type(task_identity) is not dict or task_identity.get("status") != "VERIFIED" or
            task_identity.get("region") != REGION or task_identity.get("account") != expected_account):
        raise RequestRefused("verified_task_identity_required")
    if (not _valid_scope(expected_request_bucket, expected_request_prefix) or
            not _valid_scope(expected_artifact_bucket, expected_artifact_prefix) or
            binding["bucket"] != expected_request_bucket or
            not _safe_key(binding["key"]) or not binding["key"].startswith(expected_request_prefix) or
            type(binding["versionId"]) is not str or not _VERSION.fullmatch(binding["versionId"]) or binding["versionId"] == "null" or
            type(binding["sha256"]) is not str or not _SHA.fullmatch(binding["sha256"]) or
            type(binding["byteLength"]) is not int or not 1 <= binding["byteLength"] <= MAX_REQUEST_BYTES):
        raise RequestRefused("request_object_binding_invalid")
    try:
        expected_env = private_linux.sanitized_ecs_environment(inherited_env,
            expected_region=REGION, aws_cli_path=aws_cli_path, aws_cli_sha256=aws_cli_sha256)
    except Exception:
        raise RequestRefused("ecs_task_role_cli_context_invalid") from None
    if aws_env != expected_env:
        raise RequestRefused("aws_cli_environment_not_pinned_ecs_task_role")
    root = Path(git_root).resolve(strict=True)
    out = Path(output_dir)
    if out.is_symlink():
        raise RequestRefused("request_output_directory_invalid")
    try:
        out = out.resolve(strict=True)
        info = out.stat()
    except OSError:
        raise RequestRefused("request_output_directory_invalid") from None
    if (not out.is_dir() or out == root or root in out.parents or (os.name != "nt" and info.st_mode & 0o077)):
        raise RequestRefused("request_output_directory_not_private")
    target = out / FIXED_FILENAME
    if target.exists() or target.is_symlink():
        raise RequestRefused("request_output_already_exists")
    try:
        raw = private_linux.load_versioned_input(cli_path=aws_cli_path, env=aws_env,
            bucket=binding["bucket"], key=binding["key"], version_id=binding["versionId"],
            expected_sha256=binding["sha256"], output_dir=out, git_root=root,
            expected_bucket_owner=expected_account, runner=runner,
            max_bytes=binding["byteLength"])
    except Exception:
        raise RequestRefused("request_object_fetch_or_integrity_failed") from None
    if len(raw) != binding["byteLength"] or hashlib.sha256(raw).hexdigest() != binding["sha256"]:
        raise RequestRefused("request_object_exact_size_or_hash_mismatch")
    _validate_request_document(raw, expected_bucket=expected_artifact_bucket,
        expected_prefix=expected_artifact_prefix, expected_account=expected_account)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = None
    try:
        fd = os.open(target, flags, 0o600)
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as stream:
            fd = None
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        if (target.is_symlink() or target.stat().st_size != len(raw) or
                hashlib.sha256(target.read_bytes()).hexdigest() != binding["sha256"]):
            raise RequestRefused("request_output_readback_mismatch")
    except FileExistsError:
        raise RequestRefused("request_output_already_exists") from None
    except RequestRefused:
        try: target.unlink()
        except OSError: pass
        raise
    except Exception:
        try: target.unlink()
        except OSError: pass
        raise RequestRefused("request_output_materialization_failed") from None
    finally:
        if fd is not None:
            os.close(fd)
    return {"status": "MATERIALIZED_EXACT_REQUEST", "path": str(target),
            "versionId": binding["versionId"], "bytes": len(raw), "sha256": binding["sha256"]}
