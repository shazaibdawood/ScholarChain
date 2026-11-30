#!/usr/bin/env python3
"""Extract a tiny, hash-bound metadata projection from a Terraform state file.

Offline only: this module never invokes Terraform, AWS, a shell, or a network API.
It must not be run against a real state file without separate human authorization.
"""

from __future__ import annotations

import argparse
import hashlib
from decimal import Decimal, InvalidOperation
import json
import os
import re
import stat
import sys
from pathlib import Path
from typing import Any

MAX_INPUT = 8_388_608
MAX_OUTPUT = 262_144
MAX_ROWS = 512
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
TERRAFORM_VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?\Z")
UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z")
ARN = re.compile(r"arn:aws(?:-[a-z0-9-]+)?:[a-z0-9-]+:[a-z0-9-]*:[0-9]{12}:[A-Za-z0-9/_+=,.@:-]{1,512}\Z")
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,79}\Z")
_MODULE_SEGMENT = r'module\.[A-Za-z_][A-Za-z0-9_-]{0,79}(?:\[(?:[0-9]+|"[A-Za-z0-9_-]{1,40}")\])?'
MODULE = re.compile(rf"{_MODULE_SEGMENT}(?:\.{_MODULE_SEGMENT})*\Z")
# Terraform for_each keys may be the bounded physical secret identifiers
# (for example tls/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD). Keep the alphabet
# deliberately narrow while allowing those exact slash/uppercase/underscore
# components.
INDEX = re.compile(r"[A-Za-z0-9_.:/-]{1,128}\Z")
BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]\Z")
RESOURCE_NAME_ID = re.compile(r"[A-Za-z0-9+=,.@_-]{1,128}\Z")
PATH_NAME_ID = re.compile(r"[A-Za-z0-9/_+=,.@-]{1,256}\Z")
NEPTUNE_ENDPOINT = re.compile(r"(?=.{1,253}\Z)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+neptune\.amazonaws\.com\Z")

# Only these project-owned resource types can emit an identifier. Other managed
# resources may appear by address/type, but their ID and ARN are withheld.
ID_PATTERNS: dict[str, re.Pattern[str]] = {
    "aws_vpc": re.compile(r"vpc-[0-9a-f]{8,17}\Z"),
    "aws_subnet": re.compile(r"subnet-[0-9a-f]{8,17}\Z"),
    "aws_security_group": re.compile(r"sg-[0-9a-f]{8,17}\Z"),
    "aws_route_table": re.compile(r"rtb-[0-9a-f]{8,17}\Z"),
    "aws_internet_gateway": re.compile(r"igw-[0-9a-f]{8,17}\Z"),
    "aws_vpc_endpoint": re.compile(r"vpce-[0-9a-f]{8,17}\Z"),
    "aws_nat_gateway": re.compile(r"nat-[0-9a-f]{8,17}\Z"),
    "aws_eip": re.compile(r"eipalloc-[0-9a-f]{8,17}\Z"),
    "aws_route_table_association": re.compile(r"rtbassoc-[0-9a-f]{8,17}\Z"),
    "aws_emr_cluster": re.compile(r"j-[A-Z0-9]{8,24}\Z"),
    "aws_emr_security_configuration": RESOURCE_NAME_ID,
    "aws_iam_role": RESOURCE_NAME_ID,
    "aws_iam_instance_profile": RESOURCE_NAME_ID,
    "aws_s3_bucket": BUCKET,
    "aws_kms_key": re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"),
    "aws_kms_alias": re.compile(r"alias/[A-Za-z0-9/_+=,.@-]{1,250}\Z"),
    "aws_dynamodb_table": re.compile(r"[A-Za-z0-9_.-]{3,255}\Z"),
    "aws_ecr_repository": re.compile(r"[a-z0-9]+(?:[._/-][a-z0-9]+)*\Z"),
    "aws_ecs_cluster": re.compile(r"(?:[A-Za-z0-9+=,.@_-]{1,128}|arn:aws(?:-[a-z0-9-]+)?:ecs:[a-z0-9-]+:[0-9]{12}:cluster/[A-Za-z0-9_-]{1,255})\Z"),
    "aws_ecs_task_definition": re.compile(r"[A-Za-z0-9_-]{1,255}:[0-9]{1,10}\Z"),
    "aws_neptune_cluster": RESOURCE_NAME_ID,
    "aws_neptune_cluster_instance": RESOURCE_NAME_ID,
    "aws_neptune_cluster_parameter_group": RESOURCE_NAME_ID,
    "aws_neptune_parameter_group": RESOURCE_NAME_ID,
    "aws_neptune_subnet_group": RESOURCE_NAME_ID,
    "aws_cloudwatch_log_group": PATH_NAME_ID,
    "aws_cloudwatch_metric_alarm": RESOURCE_NAME_ID,
    "aws_cloudwatch_dashboard": RESOURCE_NAME_ID,
    "aws_budgets_budget": re.compile(r"(?:[0-9]{12}:)?scholarchain-phase12-monthly-gross-monitor\Z"),
    "aws_sfn_state_machine": RESOURCE_NAME_ID,
    "aws_sqs_queue": re.compile(r"https://sqs\.[a-z0-9-]+\.amazonaws\.com/[0-9]{12}/[A-Za-z0-9_-]{1,80}\Z"),
    "aws_ecs_service": re.compile(r"arn:aws(?:-[a-z0-9-]+)?:ecs:[a-z0-9-]+:[0-9]{12}:service/[A-Za-z0-9_-]{1,255}/[A-Za-z0-9_-]{1,255}\Z"),
    "aws_s3vectors_vector_bucket": re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]\Z"),
    "aws_s3vectors_index": re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]\Z"),
}


class ProjectionError(Exception):
    """Safe, non-content-bearing failure."""


def _is_reparse(path: Path) -> bool:
    try:
        attrs = path.lstat().st_file_attributes  # Windows
    except (AttributeError, FileNotFoundError):
        return False
    return bool(attrs & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _check_path_chain(path: Path, *, output: bool) -> Path:
    absolute = path.absolute()
    cursor = absolute
    while True:
        if cursor.exists() or cursor.is_symlink():
            if cursor.is_symlink() or _is_reparse(cursor):
                raise ProjectionError("reparse_path")
        if cursor.parent == cursor:
            break
        cursor = cursor.parent
    if output:
        if not absolute.parent.is_dir():
            raise ProjectionError("output_parent_missing")
        if absolute.exists() or absolute.is_symlink():
            raise ProjectionError("output_exists")
    else:
        try:
            mode = absolute.stat().st_mode
        except OSError:
            raise ProjectionError("input_unavailable") from None
        if not stat.S_ISREG(mode):
            raise ProjectionError("input_not_regular")
    return absolute


def _duplicate_rejecting_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ProjectionError("duplicate_json_key")
        result[key] = value
    return result


def _index_suffix(value: Any) -> str:
    if type(value) is int and value >= 0:
        return f"[{value}]"
    if isinstance(value, str) and INDEX.fullmatch(value):
        return f"[{json.dumps(value, ensure_ascii=True)}]"
    raise ProjectionError("unsafe_resource_index")


def _resource_address(resource: dict[str, Any], index: Any) -> str:
    module = resource.get("module")
    if module is None:
        prefix = ""
    elif isinstance(module, str) and MODULE.fullmatch(module):
        prefix = module + "."
    else:
        raise ProjectionError("unsafe_module_address")
    kind, name = resource.get("type"), resource.get("name")
    if not isinstance(kind, str) or not re.fullmatch(r"aws_[a-z0-9_]{1,80}", kind):
        raise ProjectionError("unsafe_resource_type")
    if not isinstance(name, str) or not NAME.fullmatch(name):
        raise ProjectionError("unsafe_resource_name")
    suffix = "" if index is None else _index_suffix(index)
    return f"{prefix}{kind}.{name}{suffix}"


def _budget_amount_is_exact_twenty(value: Any) -> bool:
    if type(value) not in (str, int, float):
        return False
    if type(value) is str and not re.fullmatch(r"20(?:\.0+)?", value):
        return False
    try:
        amount = Decimal(str(value))
        return amount.is_finite() and amount == Decimal("20")
    except (InvalidOperation, ValueError):
        return False


def _safe_resource(resource: Any, rows: list[dict[str, Any]], budget_diagnostics: list[dict[str, Any]] | None = None) -> None:
    if not isinstance(resource, dict):
        raise ProjectionError("invalid_resource_record")
    kind = resource.get("type")
    # Access-key resources are rejected explicitly, even if marked as data.
    if kind == "aws_iam_access_key":
        raise ProjectionError("disallowed_resource_type")
    # Secret version state can contain secret payloads and version identifiers.
    # Never project it, even as a withheld-ID address row.
    if kind == "aws_secretsmanager_secret_version":
        raise ProjectionError("disallowed_sensitive_resource_type")
    mode = resource.get("mode", "managed")
    if mode != "managed":
        return
    instances = resource.get("instances", [])
    if not isinstance(instances, list):
        raise ProjectionError("invalid_instances")
    if not instances:
        rows.append({"address": _resource_address(resource, None), "type": kind, "id_status": "absent"})
        return
    for instance in instances:
        if not isinstance(instance, dict):
            raise ProjectionError("invalid_instance")
        address = _resource_address(resource, instance.get("index_key"))
        row: dict[str, Any] = {"address": address, "type": kind}
        attributes = instance.get("attributes")
        if not isinstance(attributes, dict) or kind not in ID_PATTERNS:
            row["id_status"] = "withheld"
        else:
            raw_id = attributes.get("id")
            id_pattern = ID_PATTERNS[kind]
            if isinstance(raw_id, str) and id_pattern.fullmatch(raw_id):
                row["id"] = raw_id
                row["id_status"] = "included"
            else:
                row["id_status"] = "withheld"
            raw_arn = attributes.get("arn")
            if isinstance(raw_arn, str) and ARN.fullmatch(raw_arn):
                row["arn"] = raw_arn
            if kind == "aws_neptune_cluster" and _resource_address(resource, instance.get("index_key")) == "aws_neptune_cluster.main[0]":
                endpoint = attributes.get("endpoint")
                if not isinstance(endpoint, str) or not NEPTUNE_ENDPOINT.fullmatch(endpoint):
                    raise ProjectionError("invalid_neptune_cluster_endpoint")
                row["endpoint"] = endpoint
            if kind == "aws_budgets_budget" and address == "aws_budgets_budget.monthly_gross_monitor[0]":
                name, budget_type, time_unit = attributes.get("name"), attributes.get("budget_type"), attributes.get("time_unit")
                limit_amount, limit_unit = attributes.get("limit_amount"), attributes.get("limit_unit")
                checks = {
                    "name": name == "scholarchain-phase12-monthly-gross-monitor",
                    "budgetType": budget_type == "COST",
                    "timeUnit": time_unit == "MONTHLY",
                    "limitAmount": _budget_amount_is_exact_twenty(limit_amount),
                    "limitUnit": limit_unit == "USD",
                }
                if budget_diagnostics is not None:
                    budget_diagnostics.append({
                        "fieldTypes": {"name": type(name).__name__, "budget_type": type(budget_type).__name__,
                                       "time_unit": type(time_unit).__name__, "limit_amount": type(limit_amount).__name__,
                                       "limit_unit": type(limit_unit).__name__},
                        "checks": checks,
                        "limitAmountExactValue": (str(limit_amount) if _budget_amount_is_exact_twenty(limit_amount)
                                                   and type(limit_amount) in (str, int, float) else None),
                    })
                if not all(checks.values()) and budget_diagnostics is None:
                    raise ProjectionError("invalid_budget_monitor_metadata")
                row["budget"] = {"name": name, "budget_type": budget_type, "time_unit": time_unit,
                                 "limit_amount": "20", "limit_unit": limit_unit}
        rows.append(row)


def _projection(raw: bytes, digest: str, *, diagnose_budget: bool = False) -> dict[str, Any]:
    try:
        text = raw.decode("utf-8", errors="strict")
        state = json.loads(text, object_pairs_hook=_duplicate_rejecting_object)
    except ProjectionError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
        raise ProjectionError("invalid_state_json") from None
    if not isinstance(state, dict):
        raise ProjectionError("invalid_state_root")
    version = state.get("version")
    if type(version) is not int or version != 4:
        raise ProjectionError("unsupported_state_format")
    tf_version = state.get("terraform_version")
    lineage = state.get("lineage")
    serial = state.get("serial")
    resources = state.get("resources")
    if not isinstance(tf_version, str) or not TERRAFORM_VERSION.fullmatch(tf_version):
        raise ProjectionError("invalid_terraform_version")
    if not isinstance(lineage, str) or not UUID.fullmatch(lineage):
        raise ProjectionError("invalid_lineage")
    if type(serial) is not int or serial < 0:
        raise ProjectionError("invalid_serial")
    if not isinstance(resources, list):
        raise ProjectionError("invalid_resources")
    rows: list[dict[str, Any]] = []
    budget_diagnostics: list[dict[str, Any]] | None = [] if diagnose_budget else None
    for resource in resources:
        _safe_resource(resource, rows, budget_diagnostics)
        if len(rows) > MAX_ROWS:
            break
    complete = len(rows) <= MAX_ROWS and len([r for r in resources if isinstance(r, dict) and r.get("mode", "managed") == "managed"]) <= MAX_ROWS
    if diagnose_budget:
        return {
            "schema": "scholarchain.terraform-budget-metadata-diagnostic.v1",
            "status": "DIAGNOSTIC_NOT_AUTHORITY",
            "input_sha256": digest,
            "state_format_version": version,
            "terraform_version": tf_version,
            "lineage": lineage,
            "serial": serial,
            "managed_resource_count": len([r for r in resources if isinstance(r, dict) and r.get("mode", "managed") == "managed"]),
            "budget_row_count": len(budget_diagnostics or []),
            "budget": (budget_diagnostics or [None])[0],
        }
    return {
        "schema": "scholarchain.terraform-state-metadata.v1",
        "status": "COMPLETE" if complete else "INCOMPLETE",
        "state_format_version": version,
        "terraform_version": tf_version,
        "lineage": lineage,
        "serial": serial,
        "input_sha256": digest,
        "resource_rows": rows[:MAX_ROWS],
        "resource_rows_emitted": min(len(rows), MAX_ROWS),
        "resource_row_cap": MAX_ROWS,
    }


def _write_output(path: Path, value: dict[str, Any]) -> dict[str, Any]:
    encoded = (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode("ascii")
    if len(encoded) > MAX_OUTPUT:
        # No partial records or source content in a cap response.
        value = {
            "schema": "scholarchain.terraform-state-metadata.v1",
            "status": "INCOMPLETE",
            "reason": "output_byte_cap_exceeded",
        }
        encoded = (json.dumps(value, separators=(",", ":")) + "\n").encode("ascii")
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    try:
        fd = os.open(path, flags, 0o600)
    except FileExistsError:
        raise ProjectionError("output_exists") from None
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise ProjectionError("output_write_failed") from None
    return value


def project(state_path: str | Path, expected_sha256: str, output_path: str | Path, *, diagnose_budget: bool = False) -> dict[str, Any]:
    if not isinstance(expected_sha256, str) or not HEX64.fullmatch(expected_sha256):
        raise ProjectionError("invalid_expected_hash")
    source = _check_path_chain(Path(state_path), output=False)
    output = _check_path_chain(Path(output_path), output=True)
    if source == output:
        raise ProjectionError("input_output_collision")
    size = source.stat().st_size
    if size > MAX_INPUT:
        value = {
            "schema": "scholarchain.terraform-state-metadata.v1",
            "status": "INCOMPLETE",
            "reason": "input_byte_cap_exceeded",
            "input_bytes": size,
            "input_sha256": None,
        }
        return _write_output(output, value)
    flags = os.O_RDONLY
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        fd = os.open(source, flags)
    except OSError:
        raise ProjectionError("input_unavailable") from None
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or getattr(before, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
            raise ProjectionError("input_not_regular")
        chunks: list[bytes] = []
        remaining = MAX_INPUT + 1
        while remaining:
            chunk = os.read(fd, min(65_536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        after = os.fstat(fd)
        raw = b"".join(chunks)
        if (before.st_size, before.st_mtime_ns, before.st_ino) != (after.st_size, after.st_mtime_ns, after.st_ino):
            raise ProjectionError("input_changed_during_read")
    except OSError:
        raise ProjectionError("input_unavailable") from None
    finally:
        os.close(fd)
    if len(raw) > MAX_INPUT or len(raw) != before.st_size:
        raise ProjectionError("input_changed_during_read")
    digest = hashlib.sha256(raw).hexdigest()
    if digest != expected_sha256:
        raise ProjectionError("input_hash_mismatch")
    value = _projection(raw, digest, diagnose_budget=diagnose_budget)
    return _write_output(output, value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, help="exact regular state-file path; no state is opened without its expected hash")
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--output", required=True, help="fresh output path; overwrite is refused")
    parser.add_argument("--diagnose-budget", action="store_true", help="emit hash-bound field-type/predicate diagnostics only; never authorize or emit a state projection")
    args = parser.parse_args(argv)
    try:
        value = project(args.state, args.expected_sha256, args.output, diagnose_budget=args.diagnose_budget)
        print(json.dumps({"status": value["status"], "output": str(Path(args.output).absolute())}, separators=(",", ":")))
        return 0 if value["status"] in ("COMPLETE", "DIAGNOSTIC_NOT_AUTHORITY") else 3
    except ProjectionError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    except (OSError, UnicodeError, ValueError, TypeError, RecursionError):
        print("ERROR: internal_validation_error", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
