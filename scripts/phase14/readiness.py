#!/usr/bin/env python3
"""Validate a synthetic Phase 14 readiness fixture without external effects."""

import argparse
import json
import re
import stat
import sys
from pathlib import Path

MAX_BYTES = 64 * 1024
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
EXPECTED_KEYS = {
    "source_sha", "account", "region", "environment", "plan_sha256", "roles",
    "reviewed_destroy_addresses", "reviewed_replacement_addresses",
    "max_stabilization_seconds",
}
OBSERVED_KEYS = {
    "source_sha", "source_clean", "account", "region", "environment",
    "plan_sha256", "roles", "destroy_addresses", "replacement_addresses",
    "stabilization_seconds", "stabilization_timed_out", "critical_alarms",
    "alarm_collection_complete", "smoke_query_pass", "smoke_evidence_pass",
    "primary_exit_code", "evidence_exit_code", "evidence_collected",
}
SIGNOFF_KEYS = {"kind", "status", "source_sha", "account", "region", "environment", "plan_sha256"}


class Invalid(ValueError):
    pass


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Invalid("duplicate_key")
        result[key] = value
    return result


def _constant(_value):
    raise Invalid("nonstandard_number")


def _object(value, keys, code):
    if type(value) is not dict or set(value) != keys:
        raise Invalid(code)


def _string(value, pattern, code):
    if type(value) is not str or not re.fullmatch(pattern, value):
        raise Invalid(code)


def _integer(value, low, high, code):
    if type(value) is not int or not low <= value <= high:
        raise Invalid(code)


def _addresses(value, code):
    if type(value) is not list or len(value) > 64:
        raise Invalid(code)
    for item in value:
        if type(item) is not str or not item or len(item) > 256:
            raise Invalid(code)
    if len(set(value)) != len(value):
        raise Invalid(code)


def _roles(value, expected=False):
    if type(value) is not dict or set(value) != set(ROLES):
        raise Invalid("expected_roles" if expected else "observed_roles")
    for name in ROLES:
        role = value[name]
        keys = {"image_digest", "task_revision"} if expected else {
            "image_digest", "task_revision", "healthy", "ready"
        }
        _object(role, keys, "expected_role_fields" if expected else "observed_role_fields")
        _string(role["image_digest"], r"sha256:[0-9a-f]{64}", "image_digest")
        _integer(role["task_revision"], 1, 2**63 - 1, "task_revision")
        if not expected and (type(role["healthy"]) is not bool or type(role["ready"]) is not bool):
            raise Invalid("role_health_type")


def validate(data):
    _object(data, {"kind", "expected", "observed", "signoff"}, "root_fields")
    if data["kind"] != "SCHOLARCHAIN_PHASE14_SYNTHETIC_REHEARSAL":
        raise Invalid("fixture_kind")
    expected, observed, signoff = data["expected"], data["observed"], data["signoff"]
    _object(expected, EXPECTED_KEYS, "expected_fields")
    _object(observed, OBSERVED_KEYS, "observed_fields")
    _object(signoff, SIGNOFF_KEYS, "signoff_fields")

    _string(expected["source_sha"], r"[0-9a-f]{40}", "source_sha")
    _string(expected["account"], r"[0-9]{12}", "account")
    _string(expected["region"], r"us-east-2", "region")
    if expected["environment"] not in ("local", "course", "persistent") or type(expected["environment"]) is not str:
        raise Invalid("environment")
    _string(expected["plan_sha256"], r"[0-9a-f]{64}", "plan_sha256")
    _roles(expected["roles"], True)
    _addresses(expected["reviewed_destroy_addresses"], "reviewed_destroy_addresses")
    _addresses(expected["reviewed_replacement_addresses"], "reviewed_replacement_addresses")
    _integer(expected["max_stabilization_seconds"], 1, 600, "max_stabilization_seconds")

    for key in ("source_sha", "account", "region", "environment", "plan_sha256"):
        if observed[key] != expected[key]:
            raise Invalid("identity_mismatch")
    for key, pattern, code in (("source_sha", r"[0-9a-f]{40}", "source_sha"),
                               ("account", r"[0-9]{12}", "account"),
                               ("region", r"us-east-2", "region"),
                               ("plan_sha256", r"[0-9a-f]{64}", "plan_sha256")):
        _string(observed[key], pattern, code)
    if type(observed["environment"]) is not str or observed["environment"] not in ("local", "course", "persistent"):
        raise Invalid("environment")
    if type(observed["source_clean"]) is not bool:
        raise Invalid("source_clean_type")
    _roles(observed["roles"])
    for name in ROLES:
        for key in ("image_digest", "task_revision"):
            if observed["roles"][name][key] != expected["roles"][name][key]:
                raise Invalid("role_identity_mismatch")
        if observed["roles"][name]["healthy"] is not True or observed["roles"][name]["ready"] is not True:
            raise Invalid("role_not_ready")
    _addresses(observed["destroy_addresses"], "destroy_addresses")
    _addresses(observed["replacement_addresses"], "replacement_addresses")
    if observed["destroy_addresses"] != expected["reviewed_destroy_addresses"]:
        raise Invalid("destroy_addresses_mismatch")
    if observed["replacement_addresses"] != expected["reviewed_replacement_addresses"]:
        raise Invalid("replacement_addresses_mismatch")
    _integer(observed["stabilization_seconds"], 0, 6000, "stabilization_seconds")
    if type(observed["stabilization_timed_out"]) is not bool:
        raise Invalid("stabilization_timeout_type")
    if observed["stabilization_timed_out"] or observed["stabilization_seconds"] > expected["max_stabilization_seconds"]:
        raise Invalid("stabilization_failed")
    alarms = observed["critical_alarms"]
    if type(alarms) is not list or len(alarms) > 64 or any(type(x) is not str or not x or len(x) > 256 for x in alarms):
        raise Invalid("critical_alarms")
    for key in ("alarm_collection_complete", "smoke_query_pass", "smoke_evidence_pass", "evidence_collected"):
        if type(observed[key]) is not bool:
            raise Invalid("observed_boolean_type")
    for key in ("primary_exit_code", "evidence_exit_code"):
        _integer(observed[key], 0, 125, key)
    if observed["source_clean"] is not True or observed["alarm_collection_complete"] is not True or alarms:
        raise Invalid("source_or_alarm_gate")
    if observed["smoke_query_pass"] is not True or observed["smoke_evidence_pass"] is not True:
        raise Invalid("smoke_gate")
    if observed["primary_exit_code"] != 0 or observed["evidence_exit_code"] != 0 or observed["evidence_collected"] is not True:
        raise Invalid("execution_evidence_gate")

    if signoff["kind"] != "SYNTHETIC_NOT_HUMAN_APPROVAL" or signoff["status"] != "FIXTURE_APPROVED":
        raise Invalid("signoff_kind_or_status")
    for key in ("source_sha", "account", "region", "environment", "plan_sha256"):
        if signoff[key] != expected[key]:
            raise Invalid("signoff_identity_mismatch")
    return []


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", required=True, help="local synthetic JSON fixture")
    args = parser.parse_args(argv)
    result = {
        "status": "REFUSED", "findings": [],
        "primary_exit_code": None, "evidence_exit_code": None,
        "classification": "OFFLINE_SYNTHETIC_REHEARSAL_ONLY",
        "deployExecuted": False, "executionAuthorized": False, "liveGates": "PENDING",
    }
    try:
        path = Path(args.fixture)
        info = path.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise Invalid("fixture_not_regular_file")
        if info.st_size > MAX_BYTES:
            raise Invalid("fixture_too_large")
        raw = path.read_bytes()
        if len(raw) > MAX_BYTES:
            raise Invalid("fixture_too_large")
        data = json.loads(raw.decode("utf-8", errors="strict"), object_pairs_hook=_pairs, parse_constant=_constant)
        if type(data) is dict and type(data.get("observed")) is dict:
            for key in ("primary_exit_code", "evidence_exit_code"):
                val = data["observed"].get(key)
                if type(val) is int and 0 <= val <= 125:
                    result[key] = val
        validate(data)
        result["status"] = "PASS"
        exit_code = 0
    except (Invalid, OSError, UnicodeError, json.JSONDecodeError, RecursionError, ValueError):
        result["findings"] = ["fixture_invalid_or_readiness_gate_failed"]
        primary, evidence = result["primary_exit_code"], result["evidence_exit_code"]
        exit_code = primary if primary not in (None, 0) else evidence if evidence not in (None, 0) else 2
    sys.stdout.write(json.dumps(result, separators=(",", ":")) + "\n")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
