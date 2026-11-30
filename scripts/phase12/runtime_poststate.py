#!/usr/bin/env python3
"""Bounded saved-plan/post-state inventory check for the generic Phase 12 route.

Only address/type metadata is compared or emitted. The raw Terraform state is
read by the existing offline state-metadata projector and is never printed.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import sys
from pathlib import Path
from typing import Any

MAX_PLAN_BYTES = 50_000_000
MAX_ROWS = 512
SECRET_VERSION_TYPE = "aws_secretsmanager_secret_version"


class Refused(ValueError):
    pass


def _json(path: Path, cap: int = MAX_PLAN_BYTES) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise Refused("required_regular_file_missing")
    raw = path.read_bytes()
    if len(raw) > cap:
        raise Refused("input_size_bound")
    try:
        value = json.loads(raw.decode("utf-8"))
    except Exception:
        raise Refused("invalid_json") from None
    if type(value) is not dict:
        raise Refused("object_required")
    return value


def _walk(module: dict[str, Any]):
    for row in module.get("resources", []):
        if type(row) is dict:
            yield row
    for child in module.get("child_modules", []):
        if type(child) is dict:
            yield from _walk(child)


def configured_resource_types(terraform_root: Path) -> set[str]:
    if terraform_root.is_symlink() or not terraform_root.is_dir():
        raise Refused("terraform_configuration_root_invalid")
    found: set[str] = set()
    for path in terraform_root.rglob("*.tf"):
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 2_000_000:
            raise Refused("terraform_configuration_file_invalid")
        text = path.read_text(encoding="utf-8")
        found.update(re.findall(r'(?m)^\s*resource\s+"(aws_[a-z0-9_]{1,80})"\s+"[A-Za-z_][A-Za-z0-9_-]{0,79}"\s*\{', text))
    if not found:
        raise Refused("terraform_resource_type_allowlist_empty")
    return found


def expected_inventory(plan: dict[str, Any], max_rows: int = MAX_ROWS,
                       allowed_types: set[str] | None = None) -> list[dict[str, str]]:
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Refused("planned_values_missing")
    rows: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in _walk(root):
        if item.get("mode", "managed") != "managed":
            continue
        address, kind = item.get("address"), item.get("type")
        if (type(address) is not str or not re.fullmatch(r"(?:module\.[A-Za-z0-9_-]+\.)*aws_[a-z0-9_]+\.[A-Za-z0-9_-]+(?:\[[^\]\r\n]{1,128}\])?", address)
                or type(kind) is not str or not re.fullmatch(r"aws_[a-z0-9_]{1,80}", kind)):
            raise Refused("planned_resource_identity_invalid")
        if kind == SECRET_VERSION_TYPE:
            raise Refused("secret_version_resource_forbidden")
        if allowed_types is not None and kind not in allowed_types:
            raise Refused("planned_resource_type_not_in_source_configuration")
        values = item.get("values")
        if kind == "aws_secretsmanager_secret" and type(values) is dict and any(
                re.search(r"secret.?string|secret.?binary|version.?id|version.?stage|secret.?value", key, re.I)
                for key in values):
            raise Refused("secret_value_or_version_attribute_forbidden")
        if address in seen:
            raise Refused("duplicate_planned_resource_address")
        seen.add(address)
        rows.append({"address": address, "type": kind})
        if len(rows) > max_rows:
            raise Refused("planned_resource_count_exceeds_projector_cap")
    if not rows:
        raise Refused("empty_managed_resource_inventory")
    return sorted(rows, key=lambda row: row["address"])


def _load_projector(path: Path):
    spec = importlib.util.spec_from_file_location("runtime_state_metadata", path)
    if spec is None or spec.loader is None:
        raise Refused("state_projector_unavailable")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def preflight(plan_path: Path, terraform_root: Path | None = None, max_rows: int = MAX_ROWS) -> dict[str, Any]:
    plan = _json(plan_path)
    allowed_types = configured_resource_types(terraform_root) if terraform_root is not None else None
    inventory = expected_inventory(plan, max_rows, allowed_types)
    return {"status": "POSTSTATE_CAPACITY_PREFLIGHT_PASSED", "expectedManagedResources": len(inventory),
            "projectorRowCap": max_rows, "secretVersionResources": 0,
            "inventorySha256": hashlib.sha256(json.dumps(inventory, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}


def verify(plan_path: Path, backend_path: Path, state_path: Path, output_path: Path,
           projector_path: Path, terraform_root: Path | None = None, max_rows: int = MAX_ROWS) -> dict[str, Any]:
    plan = _json(plan_path)
    allowed_types = configured_resource_types(terraform_root) if terraform_root is not None else None
    expected = expected_inventory(plan, max_rows, allowed_types)
    backend = _json(backend_path, 1_048_576)
    if (backend.get("schema") != "scholarchain.phase12.backend-state.v1"
            or backend.get("backend_type") != "local" or backend.get("workspace") != "default"
            or type(backend.get("state_path")) is not str or not Path(backend["state_path"]).is_absolute()
            or str(state_path.absolute()) != backend["state_path"] or backend.get("backend_key") != backend["state_path"]
            or type(backend.get("state_lineage")) is not str
            or type(backend.get("serial")) is not int or backend["serial"] < 0):
        raise Refused("known_state_backend_binding_invalid")
    state_hash = hashlib.sha256(state_path.read_bytes()).hexdigest()
    projector = _load_projector(projector_path)
    result = projector.project(state_path, state_hash, output_path)
    if result.get("status") != "COMPLETE" or result.get("resource_row_cap") != max_rows:
        raise Refused("poststate_projection_incomplete")
    if result.get("lineage") != backend["state_lineage"] or result.get("serial", -1) <= backend["serial"]:
        raise Refused("poststate_lineage_or_serial_mismatch")
    actual = sorted(({"address": row.get("address"), "type": row.get("type")} for row in result.get("resource_rows", [])), key=lambda row: row["address"] or "")
    if actual != expected:
        raise Refused("poststate_inventory_differs_from_saved_plan")
    if any(row["address"] == "aws_neptune_cluster.main[0]" for row in expected):
        cluster = next((row for row in result.get("resource_rows", [])
                        if row.get("address") == "aws_neptune_cluster.main[0]"), None)
        if type(cluster) is not dict or type(cluster.get("endpoint")) is not str:
            raise Refused("neptune_cluster_endpoint_projection_missing")
    return {"status": "POSTSTATE_INVENTORY_VERIFIED", "stateSha256": state_hash,
            "stateLineage": result["lineage"], "stateSerial": result["serial"],
            "expectedManagedResources": len(expected), "resourceRowsEmitted": result["resource_rows_emitted"],
            "projectionPath": str(output_path)}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("preflight", "verify"), required=True)
    parser.add_argument("--plan-json", required=True, type=Path)
    parser.add_argument("--max-rows", type=int, default=MAX_ROWS)
    parser.add_argument("--backend", type=Path)
    parser.add_argument("--state", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--projector", type=Path)
    parser.add_argument("--terraform-root", type=Path)
    args = parser.parse_args(argv)
    try:
        if not 1 <= args.max_rows <= MAX_ROWS:
            raise Refused("projector_cap_out_of_reviewed_bound")
        if args.mode == "preflight":
            if args.terraform_root is None:
                raise Refused("terraform_configuration_root_required")
            result = preflight(args.plan_json, args.terraform_root, args.max_rows)
        else:
            if any(value is None for value in (args.backend, args.state, args.output, args.projector, args.terraform_root)):
                raise Refused("poststate_bindings_incomplete")
            result = verify(args.plan_json, args.backend, args.state, args.output, args.projector,
                            args.terraform_root, args.max_rows)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except Exception as exc:
        reason = str(exc) if isinstance(exc, Refused) else "invalid_input"
        print(json.dumps({"status": "REFUSED", "reason": reason}, sort_keys=True, separators=(",", ":")))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
