"""Join bounded, version-pinned native roots into the existing Phase 12 receipt.

This module never creates AWS clients. ``adapter`` is supplied by the guarded
Phase 14 Session and may only read explicitly approved roots and object versions.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
from pathlib import Path


class NativeArchiveError(ValueError):
    pass


MAX_CONTROL = 1_048_576
MAX_FILES = 50_000
MAX_BYTES = 2_147_483_648
MAX_PAGES = 2_000
MAX_SECONDS = 1_800
REQUIRED_INPUT_PATHS = {"hadoop/input-manifest", "configs/hadoop.conf", "configs/spark.json"}
DERIVED_LINEAGE_PATHS = {
    "lineage/phase6-derivation.json", "lineage/template-config.json",
    "lineage/template-execution-binding.json", "lineage/actual-execution-binding.json",
    "lineage/selected-pair.json",
}
PHASE6_RECEIPT_AUTHORITY_FIELDS = {"host", "app", "runId", "clusterId", "planSha256", "operation"}


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise NativeArchiveError("derived_json_duplicate_key")
        result[key] = value
    return result


def _diff_paths(before, after, prefix=""):
    if type(before) is dict and type(after) is dict:
        paths = []
        for key in sorted(set(before) | set(after)):
            child = prefix + "/" + str(key).replace("~", "~0").replace("/", "~1")
            if key not in before or key not in after:
                paths.append(child)
            else:
                paths.extend(_diff_paths(before[key], after[key], child))
        return paths
    if type(before) is list and type(after) is list:
        return [] if before == after else [prefix or "/"]
    return [] if type(before) is type(after) and before == after else [prefix or "/"]


def _hash_bytes(data: bytes, label: str) -> str:
    if type(data) is not bytes or len(data) > MAX_CONTROL:
        raise NativeArchiveError(label + "_bytes_invalid")
    return hashlib.sha256(data).hexdigest()


def _validate_derived_bundle(spec: dict, derived_inputs: dict, bundle: dict, template_plan: dict,
                             template_plan_bytes: bytes, expected_authority: dict) -> tuple[bytes, dict, bytes, dict]:
    """Bind operations' Session capability output to this exact native template and run."""
    if (type(derived_inputs) is not dict or set(derived_inputs) != {"schema", "receiptObject", "receiptRawUtf8"} or
            derived_inputs.get("schema") != "scholarchain.phase6-validated-derived-inputs.v1"):
        raise NativeArchiveError("phase6_derived_inputs_shape_invalid")
    ref = derived_inputs.get("receiptObject")
    receipt_text = derived_inputs.get("receiptRawUtf8")
    ref_fields = {"bucket", "key", "versionId", "sha256", "bytes"}
    if (type(ref) is not dict or set(ref) != ref_fields or type(receipt_text) is not str or
            type(ref.get("bucket")) is not str or type(ref.get("key")) is not str or
            type(ref.get("versionId")) is not str or not ref["versionId"] or
            type(ref.get("bytes")) is not int or ref["bytes"] <= 0 or ref["bytes"] > MAX_CONTROL):
        raise NativeArchiveError("phase6_derived_receipt_ref_invalid")
    receipt_raw = receipt_text.encode("utf-8")
    receipt_sha = _hash_bytes(receipt_raw, "phase6_derived_receipt")
    if len(receipt_raw) != ref["bytes"] or receipt_sha != ref.get("sha256"):
        raise NativeArchiveError("phase6_derived_receipt_hash_mismatch")
    if re.fullmatch(r"[0-9a-f]{64}", str(ref["sha256"])) is None:
        raise NativeArchiveError("phase6_derived_receipt_sha_invalid")
    if type(bundle) is not dict or set(bundle) != {
            "receiptObject", "receiptSha256", "actualConfig", "actualExecutionBinding", "lineageFiles"}:
        raise NativeArchiveError("phase6_derived_bundle_shape_invalid")
    if bundle.get("receiptObject") != ref or bundle.get("receiptSha256") != receipt_sha:
        raise NativeArchiveError("phase6_derived_bundle_receipt_mismatch")
    try:
        receipt = json.loads(receipt_text, object_pairs_hook=_unique_pairs,
                             parse_constant=lambda _x: (_ for _ in ()).throw(ValueError()))
    except Exception:
        raise NativeArchiveError("phase6_derived_receipt_json_invalid") from None
    receipt_fields = {"schema", "authority", "templateConfig", "templateExecutionBinding", "selectorSourceSha256",
        "selectionPolicySha256", "selectedPair", "phase4Outputs", "actualConfig", "actualExecutionBinding", "jsonPathDiff"}
    if type(receipt) is not dict or set(receipt) != receipt_fields or receipt.get("schema") != "scholarchain.phase6-derived-inputs.v1":
        raise NativeArchiveError("phase6_derived_receipt_schema_invalid")
    if (type(expected_authority) is not dict or set(expected_authority) != PHASE6_RECEIPT_AUTHORITY_FIELDS or
            any(type(value) is not str or not value for value in expected_authority.values())):
        raise NativeArchiveError("phase6_derived_expected_authority_invalid")
    actual_records = []
    documents = {}
    for field, template in (("templateConfig", True), ("templateExecutionBinding", True),
                            ("actualConfig", False), ("actualExecutionBinding", False)):
        item = receipt.get(field)
        fields = {"rawUtf8", "sha256", "bytes", "uri", "versionId"} if template else {"rawUtf8", "sha256", "bytes"}
        if type(item) is not dict or set(item) != fields or type(item.get("rawUtf8")) is not str:
            raise NativeArchiveError("phase6_derived_document_shape_invalid")
        data = item["rawUtf8"].encode("utf-8")
        digest = _hash_bytes(data, "phase6_derived_document")
        if type(item.get("bytes")) is not int or item["bytes"] != len(data) or item.get("sha256") != digest:
            raise NativeArchiveError("phase6_derived_document_hash_mismatch")
        if template and (type(item.get("uri")) is not str or type(item.get("versionId")) is not str or not item["versionId"]):
            raise NativeArchiveError("phase6_derived_template_ref_invalid")
        try:
            doc = json.loads(item["rawUtf8"], object_pairs_hook=_unique_pairs,
                             parse_constant=lambda _x: (_ for _ in ()).throw(ValueError()))
        except Exception:
            raise NativeArchiveError("phase6_derived_document_json_invalid") from None
        if type(doc) is not dict:
            raise NativeArchiveError("phase6_derived_document_not_object")
        if not template and json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != item["rawUtf8"]:
            raise NativeArchiveError("phase6_derived_actual_document_not_canonical")
        documents[field] = (item, doc)
        if not template:
            actual_records.append({"rawUtf8": item["rawUtf8"], "sha256": digest, "bytes": len(data)})
    tc_item, tc = documents["templateConfig"]
    tb_item, tb = documents["templateExecutionBinding"]
    ac_item, ac = documents["actualConfig"]
    ab_item, ab = documents["actualExecutionBinding"]
    native_spark_ref = next((item for item in spec["directFiles"] if item["path"] == "configs/spark.json"), None)
    if (native_spark_ref is None or tc_item["sha256"] != native_spark_ref["sha256"] or
            tc_item["bytes"] != native_spark_ref["bytes"] or
            tb.get("configSha256") != tc_item["sha256"] or
            ab.get("configSha256") != ac_item["sha256"]):
        raise NativeArchiveError("phase6_derived_templates_not_native_ref_bound")
    if (_diff_paths(tc, ac) != ["/selectedQueries"] or _diff_paths(tb, ab) != ["/configSha256"] or
            receipt.get("jsonPathDiff") != {"config": ["/selectedQueries"], "executionBinding": ["/configSha256"]}):
        raise NativeArchiveError("phase6_derived_diff_outside_allowlist")
    selected = receipt.get("selectedPair")
    if (type(selected) is not dict or type(selected.get("source")) is not str or type(selected.get("target")) is not str or
            ac.get("selectedQueries") != [{"source": selected["source"], "target": selected["target"]}]):
        raise NativeArchiveError("phase6_derived_selected_pair_mismatch")
    authority = receipt.get("authority")
    if type(authority) is not dict or set(authority) != PHASE6_RECEIPT_AUTHORITY_FIELDS or authority != expected_authority:
        raise NativeArchiveError("phase6_derived_authority_outer_binding_mismatch")
    native_binding_identity = {
        "sourceCommit": spec["sourceCommit"], "candidateSha256": spec["candidateSha256"],
        "inputManifestSha256": spec["inputManifestSha256"], "runId": spec["runId"],
        "executionId": spec["executionId"],
    }
    if any(ab.get(key) != value for key, value in native_binding_identity.items()):
        raise NativeArchiveError("phase6_derived_actual_native_binding_identity_mismatch")
    supplied_actual_config = bundle.get("actualConfig")
    supplied_actual_binding = bundle.get("actualExecutionBinding")
    if supplied_actual_config != actual_records[0] or supplied_actual_binding != actual_records[1]:
        raise NativeArchiveError("phase6_derived_session_bundle_actual_mismatch")
    if template_plan.get("stageConfigSha256", {}).get("spark") != tc_item["sha256"]:
        raise NativeArchiveError("phase6_template_plan_config_hash_mismatch")
    actual_plan = json.loads(template_plan_bytes.decode("utf-8"))
    actual_plan["stageConfigSha256"]["spark"] = ac_item["sha256"]
    config_capsule = {"schema": "scholarchain.native-config-capsule.v1",
        "stageConfigSha256": actual_plan["stageConfigSha256"]}
    actual_plan["configGlobalSha256"] = hashlib.sha256(
        json.dumps(config_capsule, sort_keys=True).encode("utf-8")).hexdigest()
    derived_plan_bytes = json.dumps(actual_plan, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    if len(derived_plan_bytes) > MAX_CONTROL:
        raise NativeArchiveError("phase6_derived_plan_oversized")
    provenance = {"schema": "scholarchain.phase15-derived-native-plan.v1",
        "templatePlanSha256": hashlib.sha256(template_plan_bytes).hexdigest(),
        "derivedPlanSha256": hashlib.sha256(derived_plan_bytes).hexdigest(),
        "templateDirectFiles": [dict(item) for item in spec["directFiles"]],
        "receiptObject": dict(ref), "receiptSha256": receipt_sha,
        "actualConfigSha256": ac_item["sha256"], "actualExecutionBindingSha256": ab_item["sha256"],
        "allowedPlanDiff": {"stageConfigSha256.spark": ac_item["sha256"],
            "configGlobalSha256": actual_plan["configGlobalSha256"]}}
    return ac_item["rawUtf8"].encode("utf-8"), actual_plan, derived_plan_bytes, provenance


def _local_regular_bytes(path_value: str, trusted_root: Path, label: str) -> bytes:
    """Read a bounded regular file below a trusted root without following links."""
    if type(path_value) is not str or not path_value:
        raise NativeArchiveError(label + "_path_invalid")
    path = Path(path_value)
    root = Path(trusted_root)
    if not path.is_absolute() or root.is_symlink() or not root.is_dir():
        raise NativeArchiveError(label + "_path_invalid")
    try:
        relative = path.relative_to(root)
    except ValueError:
        raise NativeArchiveError(label + "_path_outside_trusted_root") from None
    if any(part in ("", ".", "..") for part in relative.parts):
        raise NativeArchiveError(label + "_path_invalid")
    cursor = root
    for part in relative.parts:
        cursor = cursor / part
        if cursor.is_symlink() or (hasattr(cursor, "is_junction") and cursor.is_junction()):
            raise NativeArchiveError(label + "_path_reparse_point")
    try:
        root_real = root.resolve(strict=True)
        path_real = path.resolve(strict=True)
        path_real.relative_to(root_real)
        if not path.is_file():
            raise NativeArchiveError(label + "_not_regular_file")
        size = path.stat().st_size
        if size < 0 or size > MAX_CONTROL:
            raise NativeArchiveError(label + "_size_invalid")
        data = path.read_bytes()
    except NativeArchiveError:
        raise
    except (OSError, ValueError):
        raise NativeArchiveError(label + "_read_failed") from None
    if len(data) != size:
        raise NativeArchiveError(label + "_size_changed_during_read")
    return data


def _materialize_verified_step_documents(adapter, native_root: Path, session_output: Path,
                                         expected_cluster_id: str, run_id: str, job_run_index: int,
                                         verified_step_ids: dict) -> dict:
    """Require the Session capability and independently verify its copied evidence."""
    capability = getattr(adapter, "materialize_verified_step_documents", None)
    if not callable(capability):
        raise NativeArchiveError("native_verified_step_document_capability_unavailable")
    root = Path(native_root)
    session_root = Path(session_output)
    if (not root.is_absolute() or root.is_symlink() or not root.is_dir() or
            not session_root.is_absolute() or session_root.is_symlink() or not session_root.is_dir()):
        raise NativeArchiveError("native_verified_step_document_root_invalid")
    try:
        root.resolve(strict=True).relative_to(session_root.resolve(strict=True))
    except (ValueError, OSError):
        raise NativeArchiveError("native_verified_step_document_root_not_session_owned") from None
    capture_root = session_root / "aws-raw"
    if (not capture_root.is_dir() or capture_root.is_symlink() or
            type(expected_cluster_id) is not str or not expected_cluster_id or len(expected_cluster_id) > 128):
        raise NativeArchiveError("native_verified_step_capture_context_invalid")
    try:
        bundle = capability(root)
    except Exception as exc:
        if isinstance(exc, NativeArchiveError):
            raise
        raise NativeArchiveError("native_verified_step_document_materialization_failed") from None
    required = {"schema", "clusterId", "runId", "jobRunIndex", "stepDocuments"}
    if (type(bundle) is not dict or set(bundle) != required or
            bundle.get("schema") != "scholarchain.session-completed-step-documents.v1" or
            bundle.get("clusterId") != expected_cluster_id or bundle.get("runId") != run_id or
            type(bundle.get("jobRunIndex")) is not int or bundle["jobRunIndex"] != job_run_index):
        raise NativeArchiveError("native_verified_step_document_bundle_binding_mismatch")
    records = bundle.get("stepDocuments")
    if type(records) is not dict or set(records) != {"hadoop", "spark"}:
        raise NativeArchiveError("native_verified_step_document_bundle_shape_invalid")
    output = {}
    for stage in ("hadoop", "spark"):
        record = records.get(stage)
        fields = {"stepId", "path", "bytes", "sha256", "captureReceiptPath",
            "captureReceiptSha256", "sourceResponsePath", "sourceResponseSha256"}
        if type(record) is not dict or set(record) != fields:
            raise NativeArchiveError("native_verified_step_document_record_shape_invalid")
        expected_path = "steps/" + stage + ".json"
        if (record.get("stepId") != verified_step_ids.get(stage) or record.get("path") != expected_path or
                type(record.get("bytes")) is not int or not 0 < record["bytes"] <= MAX_CONTROL or
                any(type(record.get(name)) is not str or
                    re.fullmatch(r"[0-9a-f]{64}", record.get(name, "")) is None
                    for name in ("sha256", "captureReceiptSha256", "sourceResponseSha256"))):
            raise NativeArchiveError("native_verified_step_document_binding_invalid")
        relative = _safe_relative(record["path"])
        destination = root.joinpath(*relative)
        if destination.is_symlink() or not destination.is_file():
            raise NativeArchiveError("native_verified_step_document_destination_missing")
        destination_raw = _local_regular_bytes(str(destination), root, "native_step_document")
        source_raw = _local_regular_bytes(record["sourceResponsePath"], capture_root, "native_step_source_response")
        receipt_raw = _local_regular_bytes(record["captureReceiptPath"], capture_root, "native_step_capture_receipt")
        if Path(record["sourceResponsePath"]).parent != Path(record["captureReceiptPath"]).parent:
            raise NativeArchiveError("native_verified_step_capture_pair_path_mismatch")
        source_sha = hashlib.sha256(source_raw).hexdigest()
        if (len(destination_raw) != record["bytes"] or len(source_raw) != record["bytes"] or
                destination_raw != source_raw or source_sha != record["sha256"] or
                source_sha != record["sourceResponseSha256"] or
                hashlib.sha256(receipt_raw).hexdigest() != record["captureReceiptSha256"]):
            raise NativeArchiveError("native_verified_step_document_hash_mismatch")
        try:
            document = json.loads(source_raw.decode("utf-8"), object_pairs_hook=_unique_pairs,
                parse_constant=lambda _x: (_ for _ in ()).throw(ValueError()))
            capture_receipt = json.loads(receipt_raw.decode("utf-8"), object_pairs_hook=_unique_pairs,
                parse_constant=lambda _x: (_ for _ in ()).throw(ValueError()))
        except Exception:
            raise NativeArchiveError("native_verified_step_capture_json_invalid") from None
        step = document.get("Step") if type(document) is dict else None
        status = step.get("Status") if type(step) is dict else None
        if (type(status) is not dict or step.get("Id") != record["stepId"] or
                status.get("State") != "COMPLETED"):
            raise NativeArchiveError("native_verified_step_document_state_or_id_mismatch")
        if (type(capture_receipt) is not dict or
                capture_receipt.get("schema") != "scholarchain.aws-capture-receipt.v1" or
                capture_receipt.get("operation") != "emr:DescribeStep" or
                capture_receipt.get("status") != "PASS" or capture_receipt.get("errorType") is not None or
                capture_receipt.get("rawResponseRetained") is not False or
                capture_receipt.get("redactedResponseSha256") != source_sha):
            raise NativeArchiveError("native_verified_step_capture_receipt_mismatch")
        output[stage] = {key: record[key] for key in fields}
    provenance = {"schema": "scholarchain.phase15-verified-step-documents.v1",
        "clusterId": bundle["clusterId"], "runId": bundle["runId"],
        "jobRunIndex": bundle["jobRunIndex"], "stepDocuments": output}
    provenance_raw = json.dumps(provenance, sort_keys=True, separators=(",", ":"),
        ensure_ascii=True).encode("utf-8")
    if len(provenance_raw) > MAX_CONTROL:
        raise NativeArchiveError("native_verified_step_document_provenance_oversized")
    provenance_path = root.parent / "native-batch-verified-step-documents-provenance.json"
    _write_new_file(provenance_path, provenance_raw)
    return {**provenance, "provenancePath": str(provenance_path),
        "provenanceSha256": hashlib.sha256(provenance_raw).hexdigest(),
        "provenanceBytes": len(provenance_raw)}


def _write_new_file(path: Path, data: bytes) -> None:
    if type(data) is not bytes or len(data) > MAX_CONTROL or path.exists() or path.is_symlink():
        raise NativeArchiveError("native_sidecar_destination_invalid")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data); stream.flush(); os.fsync(stream.fileno())
    except OSError:
        raise NativeArchiveError("native_sidecar_write_failed") from None


def _verify_derived_lineage_files(native_root: Path, derived_inputs: dict, bundle: dict) -> None:
    try:
        receipt = json.loads(derived_inputs["receiptRawUtf8"], object_pairs_hook=_unique_pairs)
    except Exception:
        raise NativeArchiveError("phase6_derived_receipt_json_invalid") from None
    config = receipt["templateConfig"]["rawUtf8"].encode("utf-8")
    binding = receipt["templateExecutionBinding"]["rawUtf8"].encode("utf-8")
    actual_binding = receipt["actualExecutionBinding"]["rawUtf8"].encode("utf-8")
    pair = (json.dumps(receipt["selectedPair"], sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode("utf-8")
    expected = {
        "lineage/phase6-derivation.json": derived_inputs["receiptRawUtf8"].encode("utf-8"),
        "lineage/template-config.json": config,
        "lineage/template-execution-binding.json": binding,
        "lineage/actual-execution-binding.json": actual_binding,
        "lineage/selected-pair.json": pair,
    }
    lineage_manifest = bundle.get("lineageFiles")
    if type(lineage_manifest) is not dict or set(lineage_manifest) != DERIVED_LINEAGE_PATHS:
        raise NativeArchiveError("phase6_derived_lineage_manifest_invalid")
    for relative, expected_bytes in expected.items():
        meta = lineage_manifest.get(relative)
        if (type(meta) is not dict or set(meta) != {"sha256", "bytes"} or
                meta.get("bytes") != len(expected_bytes) or
                meta.get("sha256") != hashlib.sha256(expected_bytes).hexdigest()):
            raise NativeArchiveError("phase6_derived_lineage_manifest_mismatch")
        path = native_root.joinpath(*_safe_relative(relative))
        if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_CONTROL:
            raise NativeArchiveError("phase6_derived_lineage_file_invalid")
        try:
            actual = path.read_bytes()
        except OSError:
            raise NativeArchiveError("phase6_derived_lineage_file_unreadable") from None
        if actual != expected_bytes:
            raise NativeArchiveError("phase6_derived_lineage_file_mismatch")


def _safe_relative(value: str) -> tuple[str, ...]:
    if type(value) is not str or not value or "\\" in value:
        raise NativeArchiveError("native_archive_path_invalid")
    path = Path(value)
    if path.is_absolute() or any(part in ("", ".", "..") for part in path.parts):
        raise NativeArchiveError("native_archive_path_invalid")
    return path.parts


def _validate_spec(spec: dict) -> tuple[dict[str, dict], list[dict], dict]:
    expected = {"schema", "runId", "executionId", "sourceCommit", "candidateSha256", "inputManifestSha256",
        "selectedRecordCount", "roots", "directFiles", "bounds", "planPath", "planSha256"}
    if type(spec) is not dict or set(spec) != expected or spec.get("schema") != "scholarchain.native-roots-collection.v1":
        raise NativeArchiveError("native_roots_spec_invalid")
    if type(spec["selectedRecordCount"]) is not int or not 1 <= spec["selectedRecordCount"] <= 50_000:
        raise NativeArchiveError("selected_record_count_invalid")
    if (any(type(spec[k]) is not str or not spec[k] for k in ("runId", "executionId")) or
            re.fullmatch(r"[0-9a-f]{40}", str(spec["sourceCommit"])) is None or
            any(re.fullmatch(r"[0-9a-f]{64}", str(spec[k])) is None for k in ("candidateSha256", "inputManifestSha256"))):
        raise NativeArchiveError("native_collection_identity_invalid")
    bounds = spec["bounds"]
    if type(bounds) is not dict or set(bounds) != {"maxObjects", "maxBytes", "maxPages", "maxSeconds", "pageSize"}:
        raise NativeArchiveError("native_collection_bounds_invalid")
    if any(type(bounds[k]) is not int or bounds[k] <= 0 for k in bounds):
        raise NativeArchiveError("native_collection_bounds_invalid")
    if (bounds["maxObjects"] > MAX_FILES or bounds["maxBytes"] > MAX_BYTES or
            bounds["maxPages"] > MAX_PAGES or bounds["maxSeconds"] > MAX_SECONDS or
            not 1 <= bounds["pageSize"] <= 1000 or bounds["pageSize"] * bounds["maxPages"] < bounds["maxObjects"]):
        raise NativeArchiveError("native_collection_bounds_exceed_protocol")
    if type(spec["planPath"]) is not str or not spec["planPath"] or re.fullmatch(r"[0-9a-f]{64}", str(spec["planSha256"])) is None:
        raise NativeArchiveError("native_collection_plan_binding_invalid")
    roots = spec["roots"]
    if type(roots) is not list or not 1 <= len(roots) <= 8:
        raise NativeArchiveError("native_collection_root_count_invalid")
    by_id = {}
    output_prefixes = set()
    for root in roots:
        fields = {"rootId", "bucket", "prefix", "pathPrefix", "maxObjects", "maxBytes", "maxPages",
            "pageSize", "maxSeconds", "listRecipeIndex", "getRecipeIndex"}
        if type(root) is not dict or set(root) != fields:
            raise NativeArchiveError("native_collection_root_shape_invalid")
        rid, bucket, prefix = root["rootId"], root["bucket"], root["prefix"]
        if type(rid) is not str or not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", rid) or rid in by_id:
            raise NativeArchiveError("native_collection_root_id_invalid")
        if type(bucket) is not str or re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket) is None:
            raise NativeArchiveError("native_collection_bucket_invalid")
        if (type(prefix) is not str or not prefix or prefix.startswith("/") or "\\" in prefix or
                ".." in prefix.split("/") or not prefix.endswith("/")):
            raise NativeArchiveError("native_collection_prefix_invalid")
        path_parts = _safe_relative(root["pathPrefix"])
        if "/".join(path_parts) not in {"source", "hadoop", "spark", "steps"}:
            raise NativeArchiveError("native_collection_path_prefix_not_allowlisted")
        if root["listRecipeIndex"] is not None and (type(root["listRecipeIndex"]) is not int or root["listRecipeIndex"] < 0):
            raise NativeArchiveError("native_collection_recipe_index_invalid")
        if root["getRecipeIndex"] is not None and (type(root["getRecipeIndex"]) is not int or root["getRecipeIndex"] < 0):
            raise NativeArchiveError("native_collection_recipe_index_invalid")
        if path_parts in output_prefixes:
            raise NativeArchiveError("native_collection_archive_prefix_duplicate")
        output_prefixes.add(path_parts)
        root_bounds = ("maxObjects", "maxBytes", "maxPages", "pageSize", "maxSeconds")
        if any(type(root[k]) is not int or root[k] <= 0 for k in root_bounds):
            raise NativeArchiveError("native_collection_root_bounds_invalid")
        if (root["maxObjects"] > bounds["maxObjects"] or root["maxBytes"] > bounds["maxBytes"] or
                root["maxPages"] > bounds["maxPages"] or root["pageSize"] > bounds["pageSize"] or
                root["maxSeconds"] > bounds["maxSeconds"] or root["pageSize"] * root["maxPages"] < root["maxObjects"]):
            raise NativeArchiveError("native_collection_root_bounds_exceed_total")
        by_id[rid] = root
    if {"/".join(_safe_relative(root["pathPrefix"])) for root in roots} != {"source", "hadoop", "spark", "steps"}:
        raise NativeArchiveError("native_collection_root_roles_incomplete")
    if (sum(root["maxObjects"] for root in roots) > bounds["maxObjects"] or
            sum(root["maxBytes"] for root in roots) > bounds["maxBytes"] or
            sum(root["maxPages"] for root in roots) > bounds["maxPages"]):
        raise NativeArchiveError("native_collection_root_budget_sum_exceeds_total")
    refs = spec["directFiles"]
    if type(refs) is not list or len(refs) > bounds["maxObjects"]:
        raise NativeArchiveError("native_direct_file_count_invalid")
    seen_paths, seen_keys, total = set(), set(), 0
    for ref in refs:
        fields = {"rootId", "path", "key", "versionId", "bytes", "sha256"}
        if type(ref) is not dict or set(ref) != fields or ref["rootId"] not in by_id:
            raise NativeArchiveError("native_direct_file_shape_invalid")
        root = by_id[ref["rootId"]]
        parts = _safe_relative(ref["path"])
        path = "/".join(parts)
        if path not in REQUIRED_INPUT_PATHS:
            raise NativeArchiveError("native_direct_file_not_an_input_or_config")
        key = ref["key"]
        if type(key) is not str or not key.startswith(root["prefix"]) or ".." in key.split("/") or "\\" in key:
            raise NativeArchiveError("native_direct_file_outside_approved_prefix")
        if type(ref["versionId"]) is not str or not ref["versionId"] or len(ref["versionId"]) > 1024:
            raise NativeArchiveError("native_direct_file_version_missing")
        if type(ref["bytes"]) is not int or not 0 < ref["bytes"] <= MAX_CONTROL:
            raise NativeArchiveError("native_direct_file_size_invalid")
        if re.fullmatch(r"[0-9a-f]{64}", str(ref["sha256"])) is None:
            raise NativeArchiveError("native_direct_file_sha_invalid")
        identity = (ref["rootId"], key)
        if path in seen_paths or identity in seen_keys:
            raise NativeArchiveError("native_direct_file_duplicate")
        seen_paths.add(path); seen_keys.add(identity); total += ref["bytes"]
        if total > bounds["maxBytes"]:
            raise NativeArchiveError("native_declared_bytes_exceeded")
    if seen_paths != REQUIRED_INPUT_PATHS:
        raise NativeArchiveError("native_input_manifest_or_config_missing")
    return by_id, refs, bounds


def materialize_native_roots(spec: dict, adapter, native_root: Path, archive: Path, receipt: Path,
                             producer, *, derived_inputs: dict | None = None,
                             expected_authority: dict | None = None,
                             verified_step_ids: dict | None = None,
                             session_output: Path | None = None,
                             expected_cluster_id: str | None = None,
                             job_run_index: int | None = None,
                             clock=time.monotonic) -> dict:
    """Fetch explicit control refs and latest output versions from bounded roots.

    Adapter contract: ``list_object_versions(root, key_marker, version_id_marker,
    max_keys)`` and ``get_object(root, key, version_id)``.  The concrete
    production adapter must be created by the guarded Session after the exact
    Hadoop and Spark steps are observed complete.
    """
    by_id, direct_refs, bounds = _validate_spec(spec)
    plan = Path(spec["planPath"])
    if plan.is_symlink() or not plan.is_file() or plan.stat().st_size > MAX_CONTROL:
        raise NativeArchiveError("native_plan_file_invalid")
    plan_bytes = plan.read_bytes()
    if hashlib.sha256(plan_bytes).hexdigest() != spec["planSha256"]:
        raise NativeArchiveError("native_plan_sha_mismatch")
    try:
        plan_doc = json.loads(plan_bytes.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError):
        raise NativeArchiveError("native_plan_json_invalid") from None
    if type(plan_doc) is not dict or plan_doc.get("schema") != "scholarchain.native-batch-plan.v1":
        raise NativeArchiveError("native_plan_schema_invalid")
    source = plan_doc.get("source") if type(plan_doc.get("source")) is dict else {}
    if (plan_doc.get("selectedRecordCount") != spec["selectedRecordCount"] or
            plan_doc.get("runId") != spec["runId"] or plan_doc.get("executionId") != spec["executionId"] or
            plan_doc.get("inputRawManifestSha256") != spec["inputManifestSha256"] or
            source.get("commit") != spec["sourceCommit"] or source.get("candidateSha256") != spec["candidateSha256"]):
        raise NativeArchiveError("native_plan_selected_count_mismatch")
    root = Path(native_root)
    if root.exists() or root.is_symlink():
        raise NativeArchiveError("native_root_must_be_new")
    producer_plan_path = spec["planPath"]
    producer_plan_sha = spec["planSha256"]
    derived_config_bytes = None
    derived_plan_bytes = None
    derived_provenance = None
    derived_bundle = None
    if derived_inputs is None:
        root.mkdir(parents=True, exist_ok=False)
    else:
        if (type(expected_authority) is not dict or set(expected_authority) != PHASE6_RECEIPT_AUTHORITY_FIELDS or
                any(type(value) is not str or not value for value in expected_authority.values())):
            raise NativeArchiveError("phase6_derived_expected_authority_invalid")
        materialize = getattr(adapter, "materialize_validated_derived_inputs", None)
        if not callable(materialize):
            raise NativeArchiveError("phase6_derived_session_capability_unavailable")
        ref = derived_inputs.get("receiptObject") if type(derived_inputs) is dict else None
        if type(ref) is not dict or type(ref.get("sha256")) is not str:
            raise NativeArchiveError("phase6_derived_receipt_ref_invalid")
        derived_bundle = materialize(root, expected_receipt_object=ref,
            expected_receipt_sha256=ref["sha256"])
        if root.is_symlink() or not root.is_dir():
            raise NativeArchiveError("phase6_derived_native_root_invalid")
        if type(derived_bundle) is not dict or set(derived_bundle) != {
                "receiptObject", "receiptSha256", "actualConfig", "actualExecutionBinding", "lineageFiles"}:
            raise NativeArchiveError("phase6_derived_bundle_shape_invalid")
        _verify_derived_lineage_files(root, derived_inputs, derived_bundle)
        (derived_config_bytes, derived_plan_doc, derived_plan_bytes,
            derived_provenance) = _validate_derived_bundle(spec, derived_inputs, derived_bundle, plan_doc,
                plan_bytes, expected_authority)
        derived_plan_path = root.parent / "derived-native-batch-plan.json"
        _write_new_file(derived_plan_path, derived_plan_bytes)
        producer_plan_path = str(derived_plan_path)
        producer_plan_sha = hashlib.sha256(derived_plan_bytes).hexdigest()
        _write_new_file(root / "lineage" / "template-native-batch-plan.json", plan_bytes)
    verified_step_documents = None
    if verified_step_ids is not None:
        if session_output is None or expected_cluster_id is None:
            raise NativeArchiveError("native_verified_step_capture_context_missing")
        verified_step_documents = _materialize_verified_step_documents(adapter, root, Path(session_output),
            expected_cluster_id, spec["runId"], job_run_index=job_run_index, verified_step_ids=verified_step_ids)
    started = clock(); pages = 0; listed_total = 0; fetched_total = 0; objects = []
    latest_by_root = {}; root_started_by_id = {}
    for rid, item in by_id.items():
        root_started_by_id[rid] = clock()
        cursor_key = cursor_version = None
        keys = {}
        root_pages = 0; root_seen = 0; root_listed_bytes = 0
        while True:
            if clock() - started > bounds["maxSeconds"] or clock() - root_started_by_id[rid] > item["maxSeconds"]:
                raise NativeArchiveError("native_collection_deadline_exceeded")
            page = adapter.list_object_versions(item, cursor_key, cursor_version, item["pageSize"])
            pages += 1; root_pages += 1
            if pages > bounds["maxPages"] or root_pages > item["maxPages"] or type(page) is not dict:
                raise NativeArchiveError("native_listing_page_bound_or_shape_invalid")
            rows = page.get("Versions", [])
            markers = page.get("DeleteMarkers", [])
            if type(rows) is not list or type(markers) is not list:
                raise NativeArchiveError("native_listing_rows_invalid")
            listed_total += len(rows) + len(markers)
            root_seen += len(rows) + len(markers)
            if listed_total > bounds["maxObjects"] or root_seen > item["maxObjects"]:
                raise NativeArchiveError("native_listing_object_bound_exceeded")
            for tombstone in markers:
                if type(tombstone) is not dict or type(tombstone.get("Key")) is not str:
                    raise NativeArchiveError("native_delete_marker_invalid")
                if tombstone["Key"].startswith(item["prefix"]) and tombstone.get("IsLatest") is True:
                    raise NativeArchiveError("native_latest_delete_marker_refused")
            for row in rows:
                if (type(row) is not dict or type(row.get("Key")) is not str or
                        type(row.get("VersionId")) is not str or type(row.get("Size")) is not int or
                        row["Size"] < 0 or type(row.get("IsLatest")) is not bool):
                    raise NativeArchiveError("native_listing_version_invalid")
                if not row["Key"].startswith(item["prefix"]):
                    raise NativeArchiveError("native_listing_prefix_escape")
                if row["IsLatest"]:
                    if row["Key"] in keys:
                        raise NativeArchiveError("native_duplicate_latest_version")
                    keys[row["Key"]] = row
                root_listed_bytes += row["Size"]
                if root_listed_bytes > item["maxBytes"]:
                    raise NativeArchiveError("native_root_listed_byte_bound_exceeded")
            if page.get("IsTruncated") is not True:
                break
            next_key = page.get("NextKeyMarker"); next_version = page.get("NextVersionIdMarker")
            if (type(next_key) is not str or not next_key or type(next_version) is not str or not next_version or
                    (next_key, next_version) == (cursor_key, cursor_version)):
                raise NativeArchiveError("native_listing_cursor_invalid")
            cursor_key, cursor_version = next_key, next_version
            if root_pages > item["maxPages"]:
                raise NativeArchiveError("native_listing_page_bound_exceeded")
        latest_by_root[rid] = keys

    # The three exact source/config refs must refer to the listed latest versions.
    for ref in direct_refs:
        latest = latest_by_root[ref["rootId"]].get(ref["key"])
        if latest is None or latest["VersionId"] != ref["versionId"] or latest["Size"] != ref["bytes"]:
            raise NativeArchiveError("native_direct_file_not_latest_listed_version")
        objects.append((by_id[ref["rootId"]], ref["path"], ref["key"], ref["versionId"], ref["bytes"], ref["sha256"]))

    direct_keys = {(ref["rootId"], ref["key"]) for ref in direct_refs}
    for rid, item in by_id.items():
        path_prefix = item["pathPrefix"].rstrip("/")
        for key, row in sorted(latest_by_root[rid].items()):
            if (rid, key) in direct_keys:
                continue
            suffix = key[len(item["prefix"]):]
            if not suffix or suffix.startswith("/") or ".." in suffix.split("/") or "\\" in suffix:
                raise NativeArchiveError("native_output_key_path_invalid")
            relpath = path_prefix + "/" + suffix
            _safe_relative(relpath)
            if relpath in {"steps/hadoop.json", "steps/spark.json"}:
                continue
            digest = row.get("ChecksumSHA256")
            if type(digest) is str:
                try:
                    import base64
                    digest = base64.b64decode(digest, validate=True).hex()
                except Exception:
                    digest = None
            if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                digest = None
            objects.append((item, relpath, key, row["VersionId"], row["Size"], digest))
    if len(objects) > bounds["maxObjects"]:
        raise NativeArchiveError("native_file_count_exceeded")
    relpaths = [obj[1] for obj in objects]
    if len(set(relpaths)) != len(relpaths):
        raise NativeArchiveError("native_archive_path_collision")

    fetched_by_root = {rid: 0 for rid in by_id}
    for item, relpath, key, version_id, expected_size, expected_sha in objects:
        if clock() - started > bounds["maxSeconds"] or clock() - root_started_by_id[item["rootId"]] > item["maxSeconds"]:
            raise NativeArchiveError("native_collection_deadline_exceeded")
        data = adapter.get_object(item, key, version_id)
        if type(data) is not bytes or len(data) != expected_size:
            raise NativeArchiveError("native_exact_version_size_mismatch")
        digest = hashlib.sha256(data).hexdigest()
        if expected_sha is not None and digest != expected_sha:
            raise NativeArchiveError("native_exact_version_checksum_mismatch")
        fetched_total += len(data)
        fetched_by_root[item["rootId"]] += len(data)
        if fetched_total > bounds["maxBytes"] or fetched_by_root[item["rootId"]] > item["maxBytes"]:
            raise NativeArchiveError("native_fetched_byte_bound_exceeded")
        path = root.joinpath(*_safe_relative(relpath))
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(data)
    if derived_inputs is not None:
        template_config_path = root / "configs" / "spark.json"
        if template_config_path.is_symlink() or not template_config_path.is_file():
            raise NativeArchiveError("phase6_native_template_spark_config_missing")
        template_spark_bytes = template_config_path.read_bytes()
        template_direct = next(item for item in direct_refs if item["path"] == "configs/spark.json")
        if (len(template_spark_bytes) != template_direct["bytes"] or
                hashlib.sha256(template_spark_bytes).hexdigest() != template_direct["sha256"]):
            raise NativeArchiveError("phase6_native_template_spark_config_mismatch")
        _write_new_file(root / "lineage" / "native-template-spark-config.json", template_spark_bytes)
        derived_provenance["nativeTemplateSparkConfig"] = {"localPath": "lineage/native-template-spark-config.json",
            "sha256": hashlib.sha256(template_spark_bytes).hexdigest(), "bytes": len(template_spark_bytes)}
        derived_provenance["actualConfig"] = {"localPath": "configs/spark.json",
            "sha256": derived_provenance["actualConfigSha256"], "bytes": len(derived_config_bytes)}
        derived_provenance["actualExecutionBinding"] = {"localPath": "lineage/actual-execution-binding.json",
            "sha256": derived_provenance["actualExecutionBindingSha256"],
            "bytes": derived_bundle["actualExecutionBinding"]["bytes"]}
        derived_provenance["receiptLineagePath"] = "lineage/phase6-derivation.json"
        derived_provenance["templatePlanLineagePath"] = "lineage/template-native-batch-plan.json"
        temp_config = template_config_path.with_name(".spark.json.actual")
        _write_new_file(temp_config, derived_config_bytes)
        if template_config_path.is_symlink() or not template_config_path.is_file():
            raise NativeArchiveError("phase6_native_actual_spark_config_target_invalid")
        os.replace(temp_config, template_config_path)
        if (template_config_path.is_symlink() or
                hashlib.sha256(template_config_path.read_bytes()).hexdigest() != derived_provenance["actualConfigSha256"]):
            raise NativeArchiveError("phase6_native_actual_spark_config_write_mismatch")
        provenance_raw = json.dumps(derived_provenance, sort_keys=True, separators=(",", ":"),
            ensure_ascii=True).encode("utf-8")
        provenance_path = root.parent / "native-batch-derivation-provenance.json"
        _write_new_file(provenance_path, provenance_raw)
        extra_lineage = {
            "lineage/native-template-spark-config.json": template_spark_bytes,
            "lineage/template-native-batch-plan.json": plan_bytes,
        }
        lineage_hashes = dict(derived_bundle["lineageFiles"])
        for relative, data in extra_lineage.items():
            lineage_hashes[relative] = {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
        derived_result = {
            "templatePlanSha256": derived_provenance["templatePlanSha256"],
            "derivedPlanSha256": derived_provenance["derivedPlanSha256"],
            "actualConfig": derived_provenance["actualConfig"],
            "actualExecutionBinding": derived_provenance["actualExecutionBinding"],
            "receiptObject": derived_provenance["receiptObject"],
            "receiptSha256": derived_provenance["receiptSha256"],
            "provenancePath": str(provenance_path),
            "provenanceSha256": hashlib.sha256(provenance_raw).hexdigest(),
            "derivedPlanPath": str(derived_plan_path), "lineageFiles": lineage_hashes,
        }
    else:
        derived_result = None
    verified_step_plan = None
    if verified_step_ids is not None:
        if (type(verified_step_ids) is not dict or set(verified_step_ids) != {"hadoop", "spark"} or
                any(type(verified_step_ids[stage]) is not str or not verified_step_ids[stage] or
                    len(verified_step_ids[stage]) > 128 for stage in ("hadoop", "spark")) or
                verified_step_ids["hadoop"] == verified_step_ids["spark"]):
            raise NativeArchiveError("native_verified_step_ids_invalid")
        try:
            base_plan_bytes = Path(producer_plan_path).read_bytes()
            if (len(base_plan_bytes) > MAX_CONTROL or
                    hashlib.sha256(base_plan_bytes).hexdigest() != producer_plan_sha):
                raise NativeArchiveError("native_producer_plan_changed_before_step_derivation")
            final_plan = json.loads(base_plan_bytes.decode("utf-8"), object_pairs_hook=_unique_pairs)
        except NativeArchiveError:
            raise
        except Exception:
            raise NativeArchiveError("native_producer_plan_json_invalid") from None
        expected_ids = final_plan.get("expectedStepIDs") if type(final_plan) is dict else None
        if (type(expected_ids) is not dict or not {"hadoop", "spark"}.issubset(expected_ids) or
                any(value is not None and (type(value) is not str or not value or len(value) > 128)
                    for value in (expected_ids.get("hadoop"), expected_ids.get("spark")))):
            raise NativeArchiveError("native_template_expected_step_ids_invalid")
        template_expected_ids = dict(expected_ids)
        derived_expected_ids = dict(expected_ids)
        derived_expected_ids.update(verified_step_ids)
        final_plan["expectedStepIDs"] = derived_expected_ids
        final_plan_bytes = json.dumps(final_plan, sort_keys=True, separators=(",", ":"),
            ensure_ascii=True).encode("utf-8")
        if len(final_plan_bytes) > MAX_CONTROL:
            raise NativeArchiveError("native_verified_step_plan_oversized")
        final_plan_path = root.parent / "derived-native-batch-plan-verified-steps.json"
        _write_new_file(final_plan_path, final_plan_bytes)
        producer_plan_path = str(final_plan_path)
        producer_plan_sha = hashlib.sha256(final_plan_bytes).hexdigest()
        step_provenance = {"schema": "scholarchain.phase15-verified-step-plan.v1",
            "templatePlanPath": spec["planPath"], "templatePlanSha256": spec["planSha256"],
            "baseProducerPlanSha256": hashlib.sha256(base_plan_bytes).hexdigest(),
            "derivedPlanPath": producer_plan_path, "derivedPlanSha256": producer_plan_sha,
            "derivedPlanBytes": len(final_plan_bytes),
            "templateExpectedStepIDs": template_expected_ids,
            "verifiedStepIDs": dict(verified_step_ids),
            "mapping": {"hadoop": "hadoop_step_id", "spark": "spark_step_id"},
            "authority": "guarded Session.native_batch_adapter accepted submitted and completed IDs",
            "verifiedStepDocuments": verified_step_documents}
        provenance_raw = json.dumps(step_provenance, sort_keys=True, separators=(",", ":"),
            ensure_ascii=True).encode("utf-8")
        provenance_path = root.parent / "native-batch-verified-step-plan-provenance.json"
        _write_new_file(provenance_path, provenance_raw)
        verified_step_plan = {**step_provenance, "provenancePath": str(provenance_path),
            "provenanceSha256": hashlib.sha256(provenance_raw).hexdigest(),
            "provenanceBytes": len(provenance_raw)}

    exit_code = producer.main(["produce", "--native-root", str(root), "--plan", producer_plan_path,
        "--expected-plan-sha256", producer_plan_sha, "--archive", str(archive), "--receipt", str(receipt)])
    if exit_code != 0:
        raise NativeArchiveError("native_batch_producer_rejected_materialized_roots")
    result = json.loads(Path(receipt).read_text(encoding="utf-8"))
    if result.get("status") != "COMPLETE_LOCAL_ARCHIVE" or len(result.get("logicalJobs", [])) != 11:
        raise NativeArchiveError("native_batch_eleven_contracts_not_complete")
    output = {"status": "COMPLETE_LOCAL_ARCHIVE", "trust": result.get("trust"), "pages": pages,
        "objectCount": len(objects), "bytes": fetched_total, "selectedRecordCount": spec["selectedRecordCount"],
        "receiptSha256": hashlib.sha256(Path(receipt).read_bytes()).hexdigest(),
        "identity": result.get("identity"), "logicalJobCount": len(result["logicalJobs"])}
    if derived_result is not None:
        output["derivedPlan"] = derived_result
    if verified_step_plan is not None:
        output.setdefault("derivedPlan", {})["verifiedStepPlan"] = verified_step_plan
    return output


def collect_completed_batch_run(session, spec: dict, *, job_run_index: int, hadoop_step_id: str,
                                spark_step_id: str, run_id: str, execution_id: str,
                                source_commit: str, candidate_sha256: str,
                                native_root: Path, archive: Path, receipt: Path, producer,
                                derived_inputs: dict | None = None,
                                expected_authority: dict | None = None) -> dict:
    """Run only after the existing runner has observed both exact EMR steps complete."""
    adapter_factory = getattr(session, "native_batch_adapter", None)
    if not callable(adapter_factory):
        return {"status": "INCOMPLETE_NATIVE_SESSION_ADAPTER_UNAVAILABLE", "claimLimit": "No native A/B completion claim."}
    if any(spec.get(k) != expected for k, expected in (("runId", run_id), ("executionId", execution_id),
            ("sourceCommit", source_commit), ("candidateSha256", candidate_sha256))):
        raise NativeArchiveError("native_spec_run_source_binding_mismatch")
    adapter_args = dict(job_run_index=job_run_index, hadoop_step_id=hadoop_step_id,
        spark_step_id=spark_step_id, run_id=run_id, execution_id=execution_id,
        source_commit=source_commit, candidate_sha256=candidate_sha256, roots=spec.get("roots"), bounds=spec.get("bounds"))
    if derived_inputs is not None:
        if (type(expected_authority) is not dict or set(expected_authority) != PHASE6_RECEIPT_AUTHORITY_FIELDS or
                any(type(value) is not str or not value for value in expected_authority.values())):
            raise NativeArchiveError("phase6_derived_expected_authority_invalid")
        adapter_args["derived_inputs"] = derived_inputs
    adapter = adapter_factory(**adapter_args)
    session_output = getattr(session, "output", None)
    request = getattr(session, "request", None)
    resources = request.get("deployment", {}).get("resources", {}) if type(request) is dict else {}
    expected_cluster_id = resources.get("emrClusterId") if type(resources) is dict else None
    if not isinstance(session_output, (str, Path)) or type(expected_cluster_id) is not str or not expected_cluster_id:
        raise NativeArchiveError("native_verified_step_capture_context_missing")
    result = materialize_native_roots(spec, adapter, native_root, archive, receipt, producer,
        derived_inputs=derived_inputs, expected_authority=expected_authority,
        verified_step_ids={"hadoop": hadoop_step_id, "spark": spark_step_id},
        session_output=Path(session_output), expected_cluster_id=expected_cluster_id,
        job_run_index=job_run_index)
    identity = result.get("identity")
    if type(identity) is not dict or identity.get("runId") != run_id or identity.get("executionId") != execution_id:
        raise NativeArchiveError("native_receipt_run_execution_mismatch")
    return result
