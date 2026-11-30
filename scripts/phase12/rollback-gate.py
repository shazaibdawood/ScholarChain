#!/usr/bin/env python3
"""Fail-closed local validation for synthetic/externally collected rollback prerequisites."""
import argparse
import hashlib
import importlib.util
import json
import re
import sys
from datetime import datetime
from pathlib import Path

MAX = 1_048_576
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
SHA = re.compile(r"[0-9a-f]{64}\Z")
GIT = re.compile(r"[0-9a-f]{40}\Z")


class Invalid(ValueError):
    pass


def pairs(items):
    out = {}
    for key, value in items:
        if key in out:
            raise Invalid("duplicate JSON key")
        out[key] = value
    return out


def read(path):
    p = Path(path)
    if p.is_symlink() or not p.is_file() or p.stat().st_size > MAX:
        raise Invalid(f"not a bounded regular non-symlink file: {path}")
    b = p.read_bytes()
    if len(b) > MAX:
        raise Invalid(f"oversized file: {path}")
    return b


def obj(path):
    try:
        return json.loads(read(path).decode("utf-8"), object_pairs_hook=pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(Invalid("invalid JSON number")))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise Invalid(f"invalid JSON: {path}") from e


def exact(value, keys, label):
    if type(value) is not dict or set(value) != set(keys):
        raise Invalid(f"{label} has unexpected or missing fields")


def hashfile(path):
    return hashlib.sha256(read(path)).hexdigest()


def sha(value, pattern, label):
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise Invalid(f"invalid {label}")


def timestamp(value):
    if not isinstance(value, str) or not value.endswith("Z"):
        raise Invalid("timestamps must be explicit UTC RFC3339 strings")
    try:
        return datetime.fromisoformat(value[:-1] + "+00:00").timestamp()
    except ValueError as e:
        raise Invalid("invalid UTC timestamp") from e


def validate_service_drain(path, row, expected, start, end, role):
    """Validate emitted service event; identity/window are caller-manifest context."""
    event = obj(path)
    exact(event, ("event", "drained", "uncertainWork", "interrupted", "executorTerminationUncertain"),
          f"{role} service_drain event")
    if event["event"] != "service_drain":
        raise Invalid(f"{role} event is not service_drain")
    if (event["drained"] is not True or type(event["uncertainWork"]) is not int
            or event["uncertainWork"] != 0 or event["interrupted"] is not False
            or event["executorTerminationUncertain"] is not False):
        raise Invalid(f"drain is not quiescent for {role}; executor termination must be certain")
    if row["service_drain_sha256"] != hashfile(path):
        raise Invalid(f"service drain raw hash mismatch for {role}")
    # The event carries no task/config/image identity; bind identity from the explicit local row.
    if row["admissions_stopped"] is not True:
        raise Invalid(f"drain is not quiescent for {role}; admissions are not stopped")
    if (row["task_definition_arn"] != expected["task_definition_arn"]
            or row["image_digest"] != expected["image_digest"]):
        raise Invalid(f"drain identity differs from current manifest for {role}")
    sha(row["config_sha256"], SHA, f"{role} config fingerprint")
    if timestamp(end) < timestamp(start) or timestamp(end) - timestamp(start) > 600:
        raise Invalid("drain observation window is invalid or exceeds 600 seconds")


def validate(a):
    base = Path(__file__).resolve().parent
    spec = importlib.util.spec_from_file_location("phase12_receipts", base / "receipts.py")
    receipts = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(receipts)
    try:
        current = receipts.verify_manifest(a.current_manifest, a.current_sha)
        previous = receipts.verify_manifest(a.previous_manifest, a.previous_sha)
    except ValueError as e:
        raise Invalid(str(e)) from e
    sha(a.current_sha, GIT, "current Git revision")
    sha(a.previous_sha, GIT, "previous Git revision")
    if a.current_sha == a.previous_sha:
        raise Invalid("current and previous revisions must differ")
    current_hash, previous_hash = hashfile(a.current_manifest), hashfile(a.previous_manifest)
    drain = obj(a.drain_set)
    exact(drain, ("current_manifest_sha256", "current_git_sha", "captured_at_start", "captured_at_end", "roles"), "drain set")
    if drain["current_manifest_sha256"] != current_hash or drain["current_git_sha"] != a.current_sha:
        raise Invalid("drain set is not bound to the current deployment")
    start, end = timestamp(drain["captured_at_start"]), timestamp(drain["captured_at_end"])
    if end < start or end - start > 600:
        raise Invalid("drain observation window is invalid or exceeds 600 seconds")
    if type(drain["roles"]) is not dict or set(drain["roles"]) != set(ROLES):
        raise Invalid("drain set must cover all seven roles")
    for role in ROLES:
        row = drain["roles"][role]
        exact(row, ("task_definition_arn", "config_sha256", "image_digest", "admissions_stopped", "unfinished", "uncertain", "interrupted", "service_drain_file", "service_drain_sha256"), f"drain {role}")
        validate_service_drain(row["service_drain_file"], row, current["roles"][role],
                               drain["captured_at_start"], drain["captured_at_end"], role)
        if (type(row["unfinished"]) is not int or row["unfinished"] != 0
                or type(row["uncertain"]) is not int or row["uncertain"] != 0
                or row["interrupted"] is not False):
            raise Invalid(f"drain is not quiescent for {role}")
    compat = obj(a.compatibility)
    exact(compat, ("status", "current_git_sha", "previous_git_sha", "current_manifest_sha256", "previous_manifest_sha256", "current_durable_fingerprint", "previous_durable_fingerprint", "raw_observation_sha256"), "compatibility receipt")
    if compat["status"] != "COMPATIBLE" or compat["current_git_sha"] != a.current_sha or compat["previous_git_sha"] != a.previous_sha or compat["current_manifest_sha256"] != current_hash or compat["previous_manifest_sha256"] != previous_hash:
        raise Invalid("state compatibility is unknown or not bound to both deployments and revisions")
    for field in ("current_durable_fingerprint", "previous_durable_fingerprint"):
        sha(compat[field], SHA, field)
    raw = compat["raw_observation_sha256"]
    if type(raw) is not list or not raw or any(not isinstance(x, str) or not SHA.fullmatch(x) for x in raw):
        raise Invalid("compatibility must bind immutable raw observation hashes")
    signoff = obj(a.signoff)
    exact(signoff, ("current_manifest_sha256", "previous_manifest_sha256", "current_git_sha", "previous_git_sha", "drain_set_sha256", "compatibility_sha256"), "signoff")
    expected_signoff = {"current_manifest_sha256": current_hash, "previous_manifest_sha256": previous_hash,
                        "current_git_sha": a.current_sha, "previous_git_sha": a.previous_sha,
                        "drain_set_sha256": hashfile(a.drain_set), "compatibility_sha256": hashfile(a.compatibility)}
    if signoff != expected_signoff:
        raise Invalid("signoff does not bind the exact manifests, revisions, drain set, and compatibility receipt")
    evidence = Path(a.evidence).absolute()
    for part in (evidence, *evidence.parents):
        if part.is_symlink():
            raise Invalid("evidence path contains a symlink")
    if evidence.exists():
        raise Invalid("evidence directory must not already exist")
    return "LOCAL_GATE"


def main():
    p = argparse.ArgumentParser()
    subs = p.add_subparsers(dest="command", required=True)
    v = subs.add_parser("validate")
    for name in ("current-manifest", "previous-manifest", "drain-set", "compatibility", "signoff", "current-sha", "previous-sha", "evidence"):
        v.add_argument("--" + name, required=True)
    a = p.parse_args()
    try:
        validate(a)
    except (Invalid, OSError, TypeError, AttributeError) as e:
        print(f"BLOCKED: {e}", file=sys.stderr)
        return 2
    print("LOCAL_GATE: synthetic/local prerequisites validate; receipt authenticity is unproven")
    print("BLOCKED: no prior deployed rollback target is established")
    return 3


if __name__ == "__main__":
    raise SystemExit(main())
