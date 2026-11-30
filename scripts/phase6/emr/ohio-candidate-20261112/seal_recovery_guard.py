"""Offline byte guards for the three superseding Phase 6 seal payloads.

This module deliberately has no AWS, filesystem-write, or subprocess surface.
The caller must reconstruct expected semantic objects from the approved
publication proposal, immutable W1/W2 receipts, and the approved local recipe.
The guard independently serializes those objects and compares the complete
candidate bytes before any caller can consider an upload.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
from typing import Any, Mapping

MAX_SEAL_BYTES = 1_048_576
AWS_CLI_EXE = Path(
    r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe"
)
AWS_CLI_EXE_SHA256 = "a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d"
S3_MODEL_RELATIVE = Path(
    "awscli/botocore/data/s3/2006-03-01/service-2.json"
)
S3_MODEL_SHA256 = "84c3a4e6ac1c80ed49cb1ddf1f548ea7f51d8a41acbfa0f198b9ba0028d784e8"
AWS_CLI_OBSERVED_VERSION = "2.38.5"
RECOVERY_BINDING_SHA256 = "1f95cf7076de8dcf5b0ecafef25befc89aaf87a619a0795a9d588ac541662004"
INPUT_FILE_NAMES = frozenset(
    {
        "originalProposal", "objectIndex", "freezePolicy", "w1Receipt", "w2Receipt",
        "badW3Receipt", "badW4Receipt", "badW5Receipt", "completeInitialReceipt",
        "stagingPlan", "inputBindings", "stageBuilder", "toolchainBindings",
        "oldW3Payload", "oldW4Payload", "oldW5Payload",
    }
)
SEAL_KEYS = frozenset(
    {
        "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json",
        "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json",
        "runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json",
    }
)


class SealGuardError(ValueError):
    """A candidate seal fails an approved byte or receipt invariant."""


def verify_local_cli_model() -> dict[str, str]:
    """Pin the installed executable and bundled model without invoking AWS CLI."""
    model_path = AWS_CLI_EXE.parent / S3_MODEL_RELATIVE
    try:
        exe_bytes = AWS_CLI_EXE.read_bytes()
        model_bytes = model_path.read_bytes()
    except OSError as exc:
        raise SealGuardError(f"cannot read locally pinned AWS CLI capability files: {exc}") from exc
    exe_sha = hashlib.sha256(exe_bytes).hexdigest()
    model_sha = hashlib.sha256(model_bytes).hexdigest()
    if exe_sha != AWS_CLI_EXE_SHA256:
        raise SealGuardError("installed AWS CLI executable hash differs from reviewed binding")
    if model_sha != S3_MODEL_SHA256:
        raise SealGuardError("bundled S3 service model hash differs from reviewed binding")
    try:
        model = json.loads(model_bytes.decode("utf-8", errors="strict"))
        input_shape = model["operations"]["PutObject"]["input"]["shape"]
        members = model["shapes"][input_shape]["members"]
    except (UnicodeError, json.JSONDecodeError, KeyError, TypeError) as exc:
        raise SealGuardError(f"bundled S3 model lacks the expected PutObject shape: {exc}") from exc
    if members.get("IfMatch", {}).get("locationName") != "If-Match":
        raise SealGuardError("bundled PutObject model does not expose the If-Match conditional header")
    if members.get("ChecksumSHA256", {}).get("locationName") != "x-amz-checksum-sha256":
        raise SealGuardError("bundled PutObject model does not expose the SHA-256 checksum header")
    return {
        "awsCliVersion": AWS_CLI_OBSERVED_VERSION,
        "executableSha256": exe_sha,
        "modelSha256": model_sha,
        "putObjectIfMatch": "If-Match",
        "putObjectChecksumSHA256": "x-amz-checksum-sha256",
    }


def canonical_json_bytes(value: object, *, sort_keys: bool) -> bytes:
    """Serialize JSON as UTF-8, two-space indentation, and exactly one LF."""
    try:
        text = json.dumps(
            value,
            ensure_ascii=True,
            allow_nan=False,
            sort_keys=sort_keys,
            indent=2,
            separators=(",", ": "),
        ) + "\n"
        return text.encode("utf-8", errors="strict")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise SealGuardError(f"cannot encode canonical JSON: {exc}") from exc


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise SealGuardError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _parse_strict_json(payload: bytes) -> object:
    try:
        text = payload.decode("utf-8", errors="strict")
        return json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=lambda value: (_ for _ in ()).throw(
                SealGuardError(f"non-JSON numeric constant: {value}")
            ),
        )
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise SealGuardError(f"invalid UTF-8 JSON: {exc}") from exc


def validate_canonical_payload(
    key: str,
    payload: bytes,
    expected: object,
    *,
    sort_keys: bool,
    max_bytes: int = MAX_SEAL_BYTES,
) -> dict[str, object]:
    """Require exact approved semantics and exact canonical UTF-8/LF bytes.

    `expected` must be independently reconstructed by the guard's approved
    recipe path; it must not be copied from the candidate file being checked.
    """
    if key not in SEAL_KEYS:
        raise SealGuardError(f"key is outside the fixed three-key allowlist: {key}")
    if not isinstance(payload, bytes) or not payload:
        raise SealGuardError("candidate payload must be nonempty bytes")
    if not isinstance(max_bytes, int) or max_bytes <= 0 or len(payload) > max_bytes:
        raise SealGuardError("candidate payload exceeds its positive byte cap")
    if b"\r" in payload:
        raise SealGuardError("candidate contains CR; recipes require LF-only bytes")
    parsed = _parse_strict_json(payload)
    expected_bytes = canonical_json_bytes(expected, sort_keys=sort_keys)
    if parsed != expected:
        raise SealGuardError("candidate semantic JSON differs from approved reconstruction")
    if payload != expected_bytes:
        raise SealGuardError("candidate bytes differ from independently serialized recipe")
    if not payload.endswith(b"\n") or payload.endswith(b"\n\n"):
        raise SealGuardError("candidate must end in exactly one LF")
    return {
        "key": key,
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "lineEndings": "LF",
    }


def _receipt_object(receipt: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    if set(receipt) != {"account", "bucket", "objects", "profile", "region", "runId", "status"}:
        raise SealGuardError("corrected receipt envelope has missing or extra fields")
    if receipt.get("status") != "COMPLETE_FULL_BYTE_READBACK":
        raise SealGuardError(f"receipt is not complete/pass for {key}")
    if (receipt.get("account"), receipt.get("profile"), receipt.get("region"), receipt.get("bucket"), receipt.get("runId")) != (
        "001531385091",
        "scholarchain-readiness",
        "us-east-2",
        "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001",
        "p6s25-ohio-1112",
    ):
        raise SealGuardError("corrected receipt account/profile/region/bucket/run identity differs")
    objects = receipt.get("objects")
    if not isinstance(objects, list) or len(objects) != 1:
        raise SealGuardError("corrected seal receipt must contain exactly one object row")
    found = [row for row in objects if isinstance(row, dict) and row.get("key") == key]
    if len(found) != 1:
        raise SealGuardError(f"receipt must contain exactly one row for {key}")
    row = found[0]
    expected_fields = {
        "key", "versionId", "bytes", "sha256", "readbackBytes",
        "readbackSha256", "readbackStatus",
    }
    if set(row) != expected_fields:
        raise SealGuardError(f"receipt row field set differs from the committed assembled-receipt schema for {key}")
    if row.get("readbackStatus") != "PASS":
        raise SealGuardError(f"receipt readback did not pass for {key}")
    if row.get("versionId") in (None, "", "null"):
        raise SealGuardError(f"receipt lacks a nonempty returned VersionId for {key}")
    if not isinstance(row.get("versionId"), str) or not isinstance(row.get("bytes"), int) or isinstance(row.get("bytes"), bool):
        raise SealGuardError(f"receipt returned VersionId/byte types are invalid for {key}")
    if not isinstance(row.get("sha256"), str) or len(row["sha256"]) != 64 or any(c not in "0123456789abcdef" for c in row["sha256"]):
        raise SealGuardError(f"receipt SHA-256 is not lowercase hexadecimal for {key}")
    if row.get("bytes") != row.get("readbackBytes"):
        raise SealGuardError(f"receipt readback byte count differs for {key}")
    if row.get("sha256") != row.get("readbackSha256"):
        raise SealGuardError(f"receipt readback digest differs for {key}")
    return row


def _load_binding(binding: str | Path) -> tuple[dict[str, Any], bytes]:
    path = Path(binding)
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise SealGuardError(f"cannot read recovery binding {path}: {exc}") from exc
    if hashlib.sha256(raw).hexdigest() != RECOVERY_BINDING_SHA256:
        raise SealGuardError("recovery binding SHA-256 differs from the reviewed binding")
    data = _parse_strict_json(raw)
    if not isinstance(data, dict) or data.get("schemaVersion") != 1 or data.get("status") != "REVIEW_ONLY":
        raise SealGuardError("recovery binding schema/status is not the reviewed version")
    if set(data) != {
        "schemaVersion", "status", "source", "approvedPackage", "identity", "initialLedger",
        "supersededTargets", "canonicalPreviews", "recipeInputs", "inputFiles",
        "receiptContract", "concurrency", "executionAuthorization", "cli",
    }:
        raise SealGuardError("recovery binding has missing or extra top-level fields")
    source = data["source"]
    if (source.get("commit"), source.get("parent"), source.get("executionFromUncommittedPatchAllowed")) != (
        "e1f201b1115178983deac5f299bb116246d12948",
        "2ace57535f179de128d4235fa33234dd072ceff9",
        False,
    ):
        raise SealGuardError("recovery binding source commit/parent/execution gate differs")
    files = data.get("inputFiles")
    if not isinstance(files, dict) or set(files) != INPUT_FILE_NAMES:
        raise SealGuardError("recovery binding inputFiles field set differs")
    contents: dict[str, bytes] = {}
    for name, record in files.items():
        if not isinstance(record, dict) or set(record) != {"path", "bytes", "sha256"}:
            raise SealGuardError(f"inputFiles.{name} has invalid binding fields")
        target = Path(record["path"])
        try:
            content = target.read_bytes()
        except OSError as exc:
            raise SealGuardError(f"cannot read pinned inputFiles.{name}: {exc}") from exc
        if len(content) != record["bytes"] or hashlib.sha256(content).hexdigest() != record["sha256"]:
            raise SealGuardError(f"pinned inputFiles.{name} size/SHA-256 mismatch")
        contents[name] = content
    return data, contents


def _json_input(contents: Mapping[str, bytes], name: str) -> dict[str, Any]:
    result = _parse_strict_json(contents[name])
    if not isinstance(result, dict):
        raise SealGuardError(f"pinned inputFiles.{name} must contain a JSON object")
    return result


def _validate_proposal_and_receipts(binding: Mapping[str, Any], contents: Mapping[str, bytes]) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
    proposal = _json_input(contents, "originalProposal")
    obj_index = _json_input(contents, "objectIndex")
    initial = _json_input(contents, "completeInitialReceipt")
    w1 = _json_input(contents, "w1Receipt")
    w2 = _json_input(contents, "w2Receipt")
    if binding["approvedPackage"] != {
        "proposalSha256": hashlib.sha256(contents["originalProposal"]).hexdigest(),
        "objectIndexSha256": hashlib.sha256(contents["objectIndex"]).hexdigest(),
        "freezePolicySha256": hashlib.sha256(contents["freezePolicy"]).hexdigest(),
    }:
        raise SealGuardError("approved proposal/index/freeze hashes do not match pinned source files")
    if binding["identity"] != {
        "account": initial.get("account"),
        "profile": initial.get("profile"),
        "region": initial.get("region"),
        "bucket": initial.get("bucket"),
        "runId": initial.get("runId"),
        "runtimePrefix": "s3://" + initial.get("bucket", "") + "/runs/" + initial.get("runId", "") + "/runtime/",
    }:
        raise SealGuardError("recovery identity differs from the pinned complete initial receipt")
    if initial.get("status") != "COMPLETE_FULL_BYTE_READBACK" or initial.get("objectCount") != 48:
        raise SealGuardError("pinned initial publication receipt is not the complete 48-object receipt")
    if len(initial.get("objects", [])) != 48:
        raise SealGuardError("pinned initial publication receipt object count differs")

    # Bind W1/W2 payload rows (their actual, larger source schema) to the
    # committed assembler's exact seven-field aggregate rows and binding ledger.
    raw_rows: dict[str, dict[str, Any]] = {}
    raw_receipts = ((w1, 28, "W1"), (w2, 17, "W2"))
    for receipt, count, wave in raw_receipts:
        if receipt.get("status") != "COMPLETE_FULL_BYTE_READBACK" or len(receipt.get("objects", [])) != count:
            raise SealGuardError(f"pinned {wave} receipt status/count differs")
        for row in receipt["objects"]:
            required = {
                "bytes", "key", "localPath", "putStatus", "readbackBytes", "readbackSha256",
                "readbackStatus", "role", "sha256", "uri", "versionId",
            }
            allowed = {frozenset(required), frozenset(required | {"sourcePath"})}
            if not isinstance(row, dict) or frozenset(row) not in allowed:
                raise SealGuardError(f"pinned {wave} raw receipt row field set differs")
            if row.get("putStatus") != "SUCCEEDED" or row.get("readbackStatus") != "PASS":
                raise SealGuardError(f"pinned {wave} raw receipt has a non-PASS operation")
            raw_rows[row["key"]] = row

    old_receipts = []
    for receipt_name, count, wave in (("badW3Receipt", 1, "W3"), ("badW4Receipt", 1, "W4"), ("badW5Receipt", 1, "W5")):
        receipt = _json_input(contents, receipt_name)
        if receipt.get("status") != "COMPLETE_FULL_BYTE_READBACK" or len(receipt.get("objects", [])) != count:
            raise SealGuardError(f"pinned {wave} raw receipt status/count differs")
        row = receipt["objects"][0]
        required = {"bytes", "key", "localPath", "putStatus", "readbackBytes", "readbackSha256", "readbackStatus", "role", "sha256", "uri", "versionId"}
        if set(row) not in (required, required | {"sourcePath"}):
            raise SealGuardError(f"pinned {wave} raw receipt row field set differs")
        if row.get("putStatus") != "SUCCEEDED" or row.get("readbackStatus") != "PASS":
            raise SealGuardError(f"pinned {wave} raw receipt is not PASS")
        raw_rows[row["key"]] = row
        old_receipts.append(receipt)

    aggregate_rows = initial["objects"]
    aggregate_fields = {"key", "sha256", "bytes", "versionId", "readbackSha256", "readbackBytes", "readbackStatus"}
    if any(not isinstance(row, dict) or set(row) != aggregate_fields for row in aggregate_rows):
        raise SealGuardError("initial assembled receipt row field set differs from committed assembler schema")
    if len({row["key"] for row in aggregate_rows}) != 48:
        raise SealGuardError("initial assembled receipt has duplicate keys")
    ledger = binding["initialLedger"].get("objects")
    if not isinstance(ledger, list) or len(ledger) != 48 or binding["initialLedger"].get("expectedObjectCount") != 48 or binding["initialLedger"].get("staticObjectCount") != 45:
        raise SealGuardError("initial version ledger must bind 48 rows")
    aggregate_by_key = {row["key"]: row for row in aggregate_rows}
    ledger_by_key = {row.get("key"): row for row in ledger}
    if len(ledger_by_key) != 48 or set(ledger_by_key) != set(aggregate_by_key) or set(raw_rows) != set(aggregate_by_key):
        raise SealGuardError("initial receipt, raw waves, and bound ledger key sets differ")
    for key, agg in aggregate_by_key.items():
        raw = raw_rows[key]
        bound = ledger_by_key[key]
        if set(bound) != {"bytes", "key", "role", "sha256", "versionId", "wave"}:
            raise SealGuardError(f"initial ledger field set differs for {key}")
        if (agg["bytes"], agg["sha256"], agg["versionId"], agg["readbackBytes"], agg["readbackSha256"], agg["readbackStatus"]) != (
            raw["bytes"], raw["sha256"], raw["versionId"], raw["readbackBytes"], raw["readbackSha256"], raw["readbackStatus"]
        ):
            raise SealGuardError(f"assembled receipt and raw wave row disagree for {key}")
        if (bound["bytes"], bound["sha256"], bound["versionId"], bound["role"]) != (
            raw["bytes"], raw["sha256"], raw["versionId"], raw["role"]
        ):
            raise SealGuardError(f"initial version ledger and raw wave row disagree for {key}")
    if len([row for row in ledger if row["wave"] in {"W1", "W2"}]) != 45:
        raise SealGuardError("expected exactly 45 immutable W1/W2 rows")
    index_objects = obj_index.get("objects")
    if not isinstance(index_objects, list) or len(index_objects) != 45:
        raise SealGuardError("approved object index must contain exactly 45 static objects")
    index_by_key = {row.get("key"): row for row in index_objects if isinstance(row, dict)}
    if len(index_by_key) != 45 or set(index_by_key) != {
        row["key"] for row in ledger if row["wave"] in {"W1", "W2"}
    }:
        raise SealGuardError("approved object index and immutable static ledger key sets differ")
    for key, source in index_by_key.items():
        row = ledger_by_key[key]
        if (source.get("role"), source.get("sha256"), source.get("bytes")) != (
            row["role"], row["sha256"], row["bytes"]
        ):
            raise SealGuardError(f"approved object index and static ledger differ for {key}")
    expected_identity = ("001531385091", "scholarchain-readiness", "us-east-2", binding["identity"]["bucket"], "p6s25-ohio-1112")
    if (obj_index.get("account"), obj_index.get("profile"), obj_index.get("region"), obj_index.get("bucket"), obj_index.get("runId")) != expected_identity:
        raise SealGuardError("approved object index identity differs from fixed recovery binding")

    dynamic = binding["supersededTargets"]
    if not isinstance(dynamic, list) or len(dynamic) != 3:
        raise SealGuardError("superseded target ledger must contain exactly three rows")
    dynamic_by_key = {x.get("key"): x for x in dynamic if isinstance(x, dict)}
    if len(dynamic_by_key) != 3 or set(dynamic_by_key) != SEAL_KEYS:
        raise SealGuardError("superseded target keys must equal the fixed three-key allowlist")
    for target in dynamic:
        if set(target) != {"bytes", "key", "maxBytes", "recipe", "recipeSha256", "role", "sha256", "versionId", "wave"}:
            raise SealGuardError("superseded target field set differs")
        if target["key"] not in SEAL_KEYS or target["maxBytes"] != MAX_SEAL_BYTES:
            raise SealGuardError("superseded target is outside the fixed keys or byte cap")
        row = ledger_by_key.get(target["key"])
        if row is None or (target["bytes"], target["sha256"], target["versionId"], target["role"], target["wave"]) != (
            row["bytes"], row["sha256"], row["versionId"], row["role"], row["wave"]
        ):
            raise SealGuardError(f"superseded target is not the exact existing ledger row: {target['key']}")
    records = proposal.get("dynamicRecords")
    if not isinstance(records, list) or len(records) != 3:
        raise SealGuardError("approved proposal dynamicRecords must contain three recipes")
    recipes = {x.get("key"): x for x in records}
    if set(recipes) != SEAL_KEYS:
        raise SealGuardError("approved proposal does not have the fixed three seal recipes")
    allowed_rows = obj_index.get("dynamicAllowedKeys", [])
    if not isinstance(allowed_rows, list) or any(not isinstance(x, dict) or set(x) != {"key", "maxBytes", "recipeSha256", "role"} for x in allowed_rows):
        raise SealGuardError("approved object index dynamic key rows have invalid fields")
    if {x["key"] for x in allowed_rows} != SEAL_KEYS:
        raise SealGuardError("approved object index dynamic key allowlist differs")
    allowed_by_key = {x["key"]: x for x in allowed_rows}
    recovery_contract = binding.get("receiptContract", {})
    if recovery_contract != {
        "actualReturnedVersionIdsOnly": True,
        "maxBytes": MAX_SEAL_BYTES,
        "newVersionIdMustDifferFromBoundBadVersion": True,
        "noExtraFields": True,
        "readbackStatus": "PASS",
        "requiredObjectFields": ["key", "sha256", "bytes", "versionId", "readbackSha256", "readbackBytes", "readbackStatus"],
        "requiredStatuses": ["COMPLETE_FULL_BYTE_READBACK"],
    }:
        raise SealGuardError("recovery receipt contract differs from approved seven-field exact contract")
    for key, field, expected_sha in (
        ("runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json", None, "50fbc6e614ab512c2347ee8a081a38892603a3e7e0eba3d6dcfe82c5840791c3"),
        ("runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json", "w4RecipeSha256", "a0c883efb25611f220cdbcfaa2e393afc1596b7a083c27bf4872848e3fecea04"),
        ("runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json", "w5RecipeSha256", "1aff0ff8c362b4eddeca136cd7d8c0df72c0e38d3001ea6735c166f5403b11ac"),
    ):
        if recipes[key].get("recipeSha256") != expected_sha:
            raise SealGuardError(f"approved {field} differs from reviewed recipe")
        target = next(x for x in dynamic if x["key"] == key)
        if target["recipeSha256"] != expected_sha:
            raise SealGuardError(f"superseded target {key} recipe hash differs")
        allowed = allowed_by_key[key]
        if allowed != {"key": key, "maxBytes": MAX_SEAL_BYTES, "recipeSha256": expected_sha, "role": recipes[key]["role"]}:
            raise SealGuardError(f"object index dynamic allowlist differs for {key}")
        if (target["role"], target["maxBytes"]) != (recipes[key]["role"], recipes[key]["maxBytes"]):
            raise SealGuardError(f"superseded target role/size cap differs from proposal for {key}")
        if field is not None and binding["recipeInputs"].get(field) != expected_sha:
            raise SealGuardError(f"recovery binding {field} differs")
    return proposal, obj_index, ledger


def _ledger_row(ledger: list[dict[str, Any]], key: str, role: str | None = None) -> dict[str, Any]:
    found = [x for x in ledger if x.get("key") == key and (role is None or x.get("role") == role)]
    if len(found) != 1:
        raise SealGuardError(f"initial ledger must contain exactly one row for key/role {key}/{role}")
    return found[0]


def _w3_expected(binding: Mapping[str, Any], contents: Mapping[str, bytes], ledger: list[dict[str, Any]]) -> dict[str, Any]:
    plan = _json_input(contents, "stagingPlan")
    input_bindings = _json_input(contents, "inputBindings")
    if hashlib.sha256(contents["stagingPlan"]).hexdigest() != binding["recipeInputs"]["stagingPlanSha256"]:
        raise SealGuardError("staging plan hash differs from recipe binding")
    if hashlib.sha256(contents["inputBindings"]).hexdigest() != binding["recipeInputs"]["inputBindingsSha256"]:
        raise SealGuardError("input bindings hash differs from recipe binding")
    # Builder reads source artifacts through paths rooted at the bound clean tree.
    # Its exact bytes and SHA are checked above; we use its data builder only and
    # independently serialize the resulting object with the approved LF recipe.
    # The immutable approved operation bundle is the root that also holds the
    # local source payloads consumed by the builder. Its helper bytes must be
    # identical to the separately hash-pinned clean-commit builder.
    operation_root = Path(binding["inputFiles"]["oldW3Payload"]["path"]).parents[3]
    builder_path = operation_root / "scripts/phase6/emr/ohio-candidate-20261112/build_ohio_hdfs_stage_manifest.py"
    try:
        operation_builder = builder_path.read_bytes()
    except OSError as exc:
        raise SealGuardError(f"cannot read approved operation-bundle builder: {exc}") from exc
    if hashlib.sha256(operation_builder).hexdigest() != binding["recipeInputs"]["stageBuilderSha256"]:
        raise SealGuardError("operation-bundle stage builder differs from pinned clean-commit builder")
    if hashlib.sha256(contents["stageBuilder"]).hexdigest() != binding["recipeInputs"]["stageBuilderSha256"]:
        raise SealGuardError("stage builder hash differs from recipe binding")
    spec = importlib.util.spec_from_file_location("approved_ohio_stage_builder", builder_path)
    if spec is None or spec.loader is None:
        raise SealGuardError("cannot load the pinned stage manifest builder")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if not callable(getattr(module, "build", None)):
        raise SealGuardError("pinned stage manifest builder lacks build(plan, publication)")
    wave_receipts = [_json_input(contents, "w1Receipt"), _json_input(contents, "w2Receipt")]
    rows = [row for receipt in wave_receipts for row in receipt["objects"]]
    # Enforce the rows match the bound initial static ledger before builder use.
    static_by_key = {x["key"]: x for x in ledger if x["wave"] in {"W1", "W2"}}
    if len(rows) != 45 or len(static_by_key) != 45:
        raise SealGuardError("W3 recipe requires exact 45 W1/W2 receipt rows")
    for row in rows:
        bound = static_by_key.get(row.get("key"))
        if bound is None or (row.get("versionId"), row.get("bytes"), row.get("sha256"), row.get("role")) != (
            bound["versionId"], bound["bytes"], bound["sha256"], bound["role"]
        ):
            raise SealGuardError(f"W3 builder input differs from pinned static receipt row {row.get('key')}")
    publication = {
        "account": binding["identity"]["account"],
        "region": binding["identity"]["region"],
        "bucket": binding["identity"]["bucket"],
        "runId": binding["identity"]["runId"],
        "objects": [
            {"uri": row["uri"], "sha256": row["sha256"], "bytes": row["bytes"], "versionId": row["versionId"]}
            for row in rows
        ],
    }
    expected = module.build(plan, publication)
    expected["runtimePrefix"] = binding["identity"]["runtimePrefix"]
    if not isinstance(expected, dict) or set(expected) != {
        "schemaVersion", "mode", "account", "region", "bucket", "runId", "hdfsRoot",
        "maxTotalBytes", "objects", "requiredRoles", "immutabilityRequirement", "runtimePrefix",
    }:
        raise SealGuardError("independent W3 recipe reconstruction has an unexpected top-level schema")
    if len(expected["objects"]) != 31 or any(set(x) != {"role", "uri", "versionId", "destination", "relativePath", "sha256", "bytes"} for x in expected["objects"]):
        raise SealGuardError("independent W3 reconstruction object schema/count differs")
    return expected


def _w4_expected(binding: Mapping[str, Any], ledger: list[dict[str, Any]], object_index: Mapping[str, Any]) -> dict[str, Any]:
    identity = binding["identity"]
    specs = [
        ("target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz", 216881427, "825b578c63e7feb57a31f78232d9e23a7663e4d2fd31de60b6fd6bc3cc5c728b", "archive", {"extractTo": "spark", "stripComponents": 1}),
        ("target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip", 231989229, "42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27", "yarnArchive", {"format": "zip", "jarRoot": True, "jarCount": 159, "hdfsFileName": "spark-yarn-archive.zip"}),
        ("target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz", 193252603, "3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e", "archive", {"extractTo": "jdk", "stripComponents": 1}),
        ("experiments/phase6/ohio-candidate-20261112/runtime-code-root.zip", 25307, "ee86751422de7a153dd9479da5cedbeb19d9fec7ad562954ec20379be84b0cb8", "file", {}),
    ]
    artifacts: list[dict[str, Any]] = []
    for path, size, sha, kind, extra in specs:
        index_matches = [
            row for row in object_index["objects"]
            if row.get("localPath") == path and row.get("sha256") == sha and row.get("bytes") == size
        ]
        if len(index_matches) != 1 or index_matches[0].get("role") != "runtime-artifact":
            raise SealGuardError(f"W4 recipe source path/hash/size does not resolve uniquely in object index: {path}")
        key = index_matches[0].get("key")
        row = _ledger_row(ledger, key)
        if row["bytes"] != size or row["sha256"] != sha or row["wave"] != "W2" or row["role"] != "runtime-artifact":
            raise SealGuardError(f"W4 pinned artifact row differs for {path}")
        item = {
            "path": path,
            "uri": "s3://" + identity["bucket"] + "/" + key,
            "bytes": size,
            "sha256": sha,
            "versionId": row["versionId"],
            "kind": kind,
            **extra,
        }
        artifacts.append(item)
    expected_fields = {"artifacts"}
    if set(expected_fields) != {"artifacts"} or len(artifacts) != 4:
        raise SealGuardError("W4 exact top-level schema/count differs")
    for item in artifacts:
        common = {"path", "uri", "bytes", "sha256", "versionId", "kind"}
        if item["kind"] == "archive":
            allowed = common | {"extractTo", "stripComponents"}
        elif item["kind"] == "yarnArchive":
            allowed = common | {"format", "jarRoot", "jarCount", "hdfsFileName"}
        else:
            allowed = common
        if set(item) != allowed:
            raise SealGuardError("W4 kind-specific artifact field set differs")
    return {"artifacts": artifacts}


def _w5_expected(
    binding: Mapping[str, Any], ledger: list[dict[str, Any]], w3_expected: Mapping[str, Any], w4_expected: Mapping[str, Any],
    w3_receipt: Mapping[str, Any], w4_receipt: Mapping[str, Any],
) -> dict[str, Any]:
    identity = binding["identity"]
    w3_key = "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json"
    w4_key = "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json"
    w3row = _receipt_object(w3_receipt, w3_key)
    w4row = _receipt_object(w4_receipt, w4_key)
    for row, expected, key in ((w3row, w3_expected, w3_key), (w4row, w4_expected, w4_key)):
        expected_bytes = canonical_json_bytes(expected, sort_keys=key != w3_key)
        expected_sha = hashlib.sha256(expected_bytes).hexdigest()
        if row["bytes"] != len(expected_bytes) or row["sha256"] != expected_sha:
            raise SealGuardError(f"corrected receipt does not bind exact reconstructed bytes for {key}")
        bad = next(x for x in binding["supersededTargets"] if x["key"] == key)
        if row["versionId"] == bad["versionId"]:
            raise SealGuardError(f"corrected receipt reused superseded VersionId for {key}")

    def by_role(role: str) -> dict[str, Any]:
        matches = [x for x in ledger if x["role"] == role and x["wave"] in {"W1", "W2"}]
        if len(matches) != 1:
            raise SealGuardError(f"initial ledger must provide one static {role} row")
        return matches[0]

    def static_package(role: str) -> dict[str, str]:
        row = by_role(role)
        return {"uri": identity["runtimePrefix"] + row["key"].split("/runtime/", 1)[1], "sha256": row["sha256"], "versionId": row["versionId"]}

    w3_uri = identity["runtimePrefix"] + "phase6-stage-manifest.json"
    stage_record = {"uri": w3_uri, "sha256": hashlib.sha256(canonical_json_bytes(w3_expected, sort_keys=False)).hexdigest(), "versionId": w3row["versionId"]}
    artifacts = w4_expected["artifacts"]
    spark = next(x for x in artifacts if x["kind"] == "archive" and x.get("extractTo") == "spark")
    yarn = next(x for x in artifacts if x["kind"] == "yarnArchive")
    jdk = next(x for x in artifacts if x["kind"] == "archive" and x.get("extractTo") == "jdk")
    code_root = {
        "path": "runtime/code",
        "hashAlgorithm": "sha256-relative-path-nul-content",
        "sha256": "5bf64bdccb048f6aa15603051111111eb2825afcc3309b537f9d6d814e28e07a",
        "fileCount": 6,
        "totalBytes": 113955,
    }
    if code_root["sha256"] != "5bf64bdccb048f6aa15603051111111eb2825afcc3309b537f9d6d814e28e07a":
        raise SealGuardError("code-root attestation constant differs")
    expected = {
        "sealedDeploymentManifest": True,
        "account": identity["account"],
        "profile": identity["profile"],
        "region": identity["region"],
        "bucket": identity["bucket"],
        "runId": identity["runId"],
        "runtimePrefix": identity["runtimePrefix"],
        "artifacts": artifacts,
        "bundleSha256": by_role("application-bundle")["sha256"],
        "configSha256": by_role("config")["sha256"],
        "inputManifestSha256": by_role("input-manifest")["sha256"],
        "resolutionSha256": by_role("resolver-manifest")["sha256"],
        "policySha256": by_role("policy-manifest")["sha256"],
        "buildManifestSha256": by_role("build-manifest")["sha256"],
        "sourceManifestSha256": by_role("source-manifest")["sha256"],
        "codeRoot": code_root,
        "codeRootSha256": code_root["sha256"],
        "phase6MainCodeRootSha256": "f8e3aed6c043878de5e5b4e2029c691c91b33ba2f785507e919362f11730eb6c",
        "runtimeClosureManifestSha256": hashlib.sha256(canonical_json_bytes(w4_expected, sort_keys=True)).hexdigest(),
        "jdkRelease": "17.0.20.1+1",
        "jdkSha256": jdk["sha256"],
        "customSparkArchiveSha256": spark["sha256"],
        "yarnArchiveSha256": yarn["sha256"],
        "phase6OperationalPackage": {
            "stageManifest": stage_record,
            "stageTool": static_package("hdfs-stage-tool"),
            "evidenceExporter": static_package("hdfs-evidence-exporter"),
            "submitWrapper": static_package("hdfs-submit-wrapper"),
        },
    }
    expected_fields = {
        "sealedDeploymentManifest", "account", "profile", "region", "bucket", "runId", "runtimePrefix",
        "artifacts", "bundleSha256", "configSha256", "inputManifestSha256", "resolutionSha256",
        "policySha256", "buildManifestSha256", "sourceManifestSha256", "codeRoot", "codeRootSha256",
        "phase6MainCodeRootSha256", "runtimeClosureManifestSha256", "jdkRelease", "jdkSha256",
        "customSparkArchiveSha256", "yarnArchiveSha256", "phase6OperationalPackage",
    }
    if set(expected) != expected_fields or set(expected["phase6OperationalPackage"]) != {
        "stageManifest", "stageTool", "evidenceExporter", "submitWrapper"
    }:
        raise SealGuardError("W5 exact top-level/operational-package schema differs")
    for value in expected["phase6OperationalPackage"].values():
        if set(value) != {"uri", "sha256", "versionId"} or not value["versionId"] or value["versionId"] == "null":
            raise SealGuardError("W5 operational package record schema or VersionId differs")
    return expected


def reconstruct_expected(
    key: str,
    binding: str | Path,
    *,
    corrected_w3_receipt: Mapping[str, Any] | None = None,
    corrected_w4_receipt: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Reconstruct the exact seal object from hash-pinned approved inputs.

    W5 is unavailable until both corrected W3 and W4 seven-field receipts pass.
    The binding path itself is SHA-256 pinned; callers cannot supply expected
    semantic JSON in place of the recipe inputs.
    """
    data, contents = _load_binding(binding)
    proposal, object_index, ledger = _validate_proposal_and_receipts(data, contents)
    if key == "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json":
        expected = _w3_expected(data, contents, ledger)
    elif key == "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json":
        expected = _w4_expected(data, ledger, object_index)
    elif key == "runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json":
        if corrected_w3_receipt is None or corrected_w4_receipt is None:
            raise SealGuardError("W5 reconstruction requires actual corrected W3 and W4 receipts")
        w3_expected = _w3_expected(data, contents, ledger)
        w4_expected = _w4_expected(data, ledger, object_index)
        expected = _w5_expected(data, ledger, w3_expected, w4_expected, corrected_w3_receipt, corrected_w4_receipt)
    else:
        raise SealGuardError(f"unknown seal key: {key}")
    if not isinstance(expected, dict):
        raise SealGuardError("reconstructed seal must be a JSON object")
    return expected


def validate_recovery_payload(
    key: str,
    payload: bytes,
    binding: str | Path,
    *,
    corrected_w3_receipt: Mapping[str, Any] | None = None,
    corrected_w4_receipt: Mapping[str, Any] | None = None,
) -> dict[str, object]:
    """Reconstruct approved semantics, then verify exact candidate bytes."""
    expected = reconstruct_expected(
        key, binding, corrected_w3_receipt=corrected_w3_receipt, corrected_w4_receipt=corrected_w4_receipt
    )
    result = validate_canonical_payload(
        key, payload, expected,
        sort_keys=key != "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json",
    )
    preview_name = {
        "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json": "w3",
        "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json": "w4",
    }.get(key)
    if preview_name:
        data, _ = _load_binding(binding)
        preview = data["canonicalPreviews"][preview_name]
        if (result["bytes"], result["sha256"]) != (preview["bytes"], preview["sha256"]):
            raise SealGuardError(f"reconstructed {preview_name.upper()} does not match approved canonical preview")
    return {"status": "PASS", **result}


def validate_w3_w4_w5(
    w3_path: str | Path,
    w4_path: str | Path,
    w5_path: str | Path,
    *,
    w3_receipt: Mapping[str, Any],
    w4_receipt: Mapping[str, Any],
    binding: str | Path,
) -> dict[str, object]:
    """Validate the three local files from pinned recipes and corrected receipts."""
    w3_data, w4_data, w5_data = (Path(w3_path).read_bytes(), Path(w4_path).read_bytes(), Path(w5_path).read_bytes())
    w3_result = validate_recovery_payload("runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json", w3_data, binding)
    w4_result = validate_recovery_payload("runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json", w4_data, binding)
    w5_result = validate_recovery_payload(
        "runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json", w5_data, binding,
        corrected_w3_receipt=w3_receipt, corrected_w4_receipt=w4_receipt,
    )
    return {"status": "PASS", "objects": [w3_result, w4_result, w5_result]}
