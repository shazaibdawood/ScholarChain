"""Strict, synthetic-fixture-only importer for normalized observations."""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

MAX_INPUT_BYTES = 1_048_576
MAX_SAMPLES = 1000
MAX_OUTPUT_BYTES = 2_097_152
OUTPUT_ROOT = Path(__file__).resolve().parent / "tests" / "collector-output"
BASELINE_SOURCE_SHA = "6addf125cceada8a12565105b7ef22ce6ebb698e"
HASH_RE = re.compile(r"^[0-9a-f]{64}$")
SAFE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,80}$")

# Each metric has one canonical unit and, where relevant, an integer constraint.
METRICS = {
    **{k: ("count", True) for k in ("input_records", "output_records", "task_count", "map_tasks", "reduce_tasks", "spark_tasks", "failures", "pending_capacity", "requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity", "released_capacity", "ecs_requested_tasks", "ecs_desired_tasks", "ecs_provisioned_tasks", "ecs_running_tasks", "sqs_visible", "sqs_inflight", "embedding_desired", "embedding_running", "embedding_completed", "embedding_retries", "embedding_dlq", "http_requests", "http_errors", "dynamodb_throttles", "retry_attempts", "dead_letter_count", "logical_operations", "physical_attempts")},
    "shuffle_bytes": ("bytes", True),
    "duration": ("seconds", False), "drain_time": ("seconds", False),
    "cpu_percent": ("percent", False), "memory_percent": ("percent", False),
    "neptune_latency": ("milliseconds", False), "vector_latency": ("milliseconds", False),
    "llm_latency": ("milliseconds", False),
}
MISSING_REASONS = {"not_exported", "not_instrumented", "not_applicable", "collection_failed", "redacted"}
TOP_KEYS = {"designation", "source_sha256", "input_sha256", "config_sha256", "required_metrics", "samples"}
SAMPLE_KEYS = {"atUtc", "metric", "unit", "value", "missingReason", "source", "resource", "sequence"}


class ObservationError(ValueError):
    pass


def _hash(s: object, name: str) -> str:
    if not isinstance(s, str) or not HASH_RE.fullmatch(s):
        raise ObservationError(f"{name} must be lowercase SHA-256")
    return s


def _keys(obj: object, expected: set[str], name: str) -> dict:
    if not isinstance(obj, dict) or any(not isinstance(k, str) for k in obj) or set(obj) != expected:
        raise ObservationError(f"{name} must have exactly the declared fields")
    return obj


def _timestamp(value: object) -> None:
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z", value):
        raise ObservationError("atUtc must be canonical RFC3339 UTC")
    try:
        datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise ObservationError("invalid atUtc") from exc


def validate_document(doc: object, *, source_sha256: str, input_sha256: str, config_sha256: str) -> dict:
    d = _keys(doc, TOP_KEYS, "document")
    if d["designation"] != "SYNTHETIC TEST DATA":
        raise ObservationError("this importer accepts synthetic test fixtures only")
    for k, v in (("source_sha256", source_sha256), ("input_sha256", input_sha256), ("config_sha256", config_sha256)):
        if _hash(d[k], k) != _hash(v, "expected " + k):
            raise ObservationError(f"{k} does not match expected binding")
    req = d["required_metrics"]
    if not isinstance(req, list) or len(req) > len(METRICS) or any(not isinstance(m, str) for m in req) or len(req) != len(set(req)) or any(m not in METRICS for m in req):
        raise ObservationError("required_metrics must be a unique list of declared metrics")
    rows = d["samples"]
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_SAMPLES:
        raise ObservationError("samples must contain 1..1000 rows")
    identities, last = set(), {}
    present = set()
    for row in rows:
        s = _keys(row, SAMPLE_KEYS, "sample")
        _timestamp(s["atUtc"])
        metric, unit = s["metric"], s["unit"]
        if not isinstance(metric, str) or metric not in METRICS or not isinstance(unit, str) or unit != METRICS[metric][0]:
            raise ObservationError("unknown metric or incorrect unit")
        if not all(isinstance(s[k], str) and SAFE_RE.fullmatch(s[k]) for k in ("source", "resource")):
            raise ObservationError("source/resource must be fixed safe identifiers")
        seq = s["sequence"]
        if type(seq) is not int or not 0 <= seq <= 2**63 - 1:
            raise ObservationError("sequence must be a nonnegative integer")
        ident = (metric, s["source"], s["resource"], seq)
        if ident in identities:
            raise ObservationError("duplicate sample identity")
        identities.add(ident)
        series = ident[:3]
        ts = datetime.fromisoformat(s["atUtc"][:-1] + "+00:00").timestamp()
        if series in last and (ts < last[series][0] or seq <= last[series][1]):
            raise ObservationError("timestamps must not decrease and sequence must strictly increase within each series")
        last[series] = (ts, seq)
        value, reason = s["value"], s["missingReason"]
        if value is None:
            if not isinstance(reason, str) or reason not in MISSING_REASONS:
                raise ObservationError("null values require a declared missingReason")
        else:
            try:
                finite = math.isfinite(value) if type(value) in (int, float) else False
            except (OverflowError, TypeError):
                finite = False
            if reason is not None or not finite or value < 0 or value > 2**63 - 1:
                raise ObservationError("value must be finite and nonnegative; missingReason must be null")
            unit_type = METRICS[metric]
            if unit_type[1] and (type(value) is not int):
                raise ObservationError("count metrics require integer values")
            if unit == "percent" and value > 100:
                raise ObservationError("percent must be within 0..100")
            present.add(metric)
    return {"missingRequiredMetrics": sorted(set(req) - present)}


def _safe_dir(path: Path) -> None:
    # Inspect the original lexical ancestors before resolving or creating anything.
    absolute = Path(os.path.abspath(os.fspath(path)))
    forbidden = {".git", ".claude", ".codex", "__pycache__", "node_modules", "cache", "caches", "state", "credentials", "secrets", ".aws"}
    for part in absolute.parts:
        low = part.casefold()
        if part in (".", "..") or (low.startswith(".") and part not in (".", "..")) or low in forbidden or "credential" in low or low.endswith(".pem"):
            raise ObservationError("unsafe hidden, traversal, credential, state, or cache output path")
    cur = absolute
    while True:
        drive, tail = os.path.splitdrive(os.fspath(cur))
        if drive and tail in ("\\", "/"):
            break
        try:
            info = cur.lstat()
        except FileNotFoundError:
            info = None
        except OSError as exc:
            raise ObservationError("output ancestor inspection failed") from exc
        if info is not None and (stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400):
            raise ObservationError("output path contains a symlink/reparse ancestor")
        if cur == cur.parent:
            break
        cur = cur.parent
    root = Path(os.path.abspath(os.fspath(OUTPUT_ROOT)))
    try:
        absolute.relative_to(root)
    except ValueError as exc:
        raise ObservationError("output must be below fixed collector output root") from exc
    cur = root
    for part in absolute.relative_to(root).parts:
        cur = cur / part
        if cur.exists() or cur.is_symlink():
            info = cur.lstat()
            if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400 or not stat.S_ISDIR(info.st_mode):
                raise ObservationError("output path contains a symlink/reparse or non-directory")


def import_normalized(source_file: str | Path, *, expected_sha256: str, source_sha256: str,
                      input_artifact_sha256: str, config_sha256: str,
                      mode: str = "synthetic-test", out_root: str | Path | None = None) -> dict:
    """Copy and receipt a bound fixture. No cloud/substantive mode is supported."""
    if mode != "synthetic-test":
        raise ObservationError("unknown or substantive execution mode is refused")
    start = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    monotonic_start = time.monotonic_ns()
    expected = _hash(expected_sha256, "expected_sha256")
    source_binding = _hash(source_sha256, "source_sha256")
    input_binding = _hash(input_artifact_sha256, "input_artifact_sha256")
    config_binding = _hash(config_sha256, "config_sha256")
    from experiments.phase15.phase15 import ContractError, strict_json
    src = Path(source_file)
    try:
        doc, raw = strict_json(src, MAX_INPUT_BYTES)
    except (ContractError, OSError, UnicodeError, ValueError) as exc:
        raise ObservationError("input failed bounded strict JSON/path validation") from exc
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected:
        raise ObservationError("input SHA-256 mismatch")
    declared_input_sha = _hash(doc.get("input_sha256"), "document input_sha256") if isinstance(doc, dict) else ""
    if declared_input_sha != input_binding:
        raise ObservationError("input artifact SHA-256 does not match expected binding")
    validation = validate_document(doc, source_sha256=source_binding, input_sha256=declared_input_sha, config_sha256=config_binding)
    importer_sha = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    copied_hash = hashlib.sha256(raw).hexdigest()
    # Receipt shape is fixed and below 4 KiB; reserve it before any mkdir/write.
    if len(raw) + 4096 > MAX_OUTPUT_BYTES:
        raise ObservationError("output byte limit exceeded before output write")
    root = Path(out_root) if out_root is not None else OUTPUT_ROOT
    # Tests may redirect only to the fixed root. Production API keeps constant root.
    if out_root is not None and root.absolute() != OUTPUT_ROOT.absolute():
        raise ObservationError("output root is fixed by the collector")
    _safe_dir(root / "placeholder")
    root.mkdir(parents=True, exist_ok=True)
    run_id, attempt_id = str(uuid.uuid4()), str(uuid.uuid4())
    dest = root / run_id / attempt_id
    _safe_dir(dest)
    dest.parent.mkdir(exist_ok=False)
    dest.mkdir(exist_ok=False)
    raw_path = dest / "source.raw.json"
    receipt_path = dest / "receipt.json"
    _safe_dir(raw_path)
    # Unique exclusive files; partial evidence is deliberately retained on I/O failure.
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    fd = os.open(raw_path, flags, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    monotonic_end = time.monotonic_ns()
    end = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    receipt = {"designation": "SYNTHETIC TEST DATA", "clockClassification": "LOCAL_SINGLE_HOST_UNSYNCHRONIZED_CLOCK",
               "runId": run_id, "attemptId": attempt_id, "sourceSha256": source_binding,
               "inputArtifactSha256": declared_input_sha, "normalizedFileSha256": actual,
               "copiedRawSha256": copied_hash, "copiedRawBytes": len(raw), "configSha256": config_binding,
               "collectorSha256": importer_sha, "sourceBaselineReference": BASELINE_SOURCE_SHA,
               "startedAtUtc": start, "endedAtUtc": end,
               "monotonicDurationNs": monotonic_end - monotonic_start,
               "clock": "local UTC wall clock; LOCAL_SINGLE_HOST_UNSYNCHRONIZED_CLOCK",
               "missingRequiredMetrics": validation["missingRequiredMetrics"],
               "rawFile": raw_path.name, "classification": "SYNTHETIC TEST DATA"}
    encoded = (json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(raw) + len(encoded) > MAX_OUTPUT_BYTES:
        raise ObservationError("receipt exceeded reserved output size; raw partial preserved")
    fd = os.open(receipt_path, flags, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(encoded)
        f.flush()
        os.fsync(f.fileno())
    return receipt


def run_experiment(*args, **kwargs):
    raise ObservationError("substantive Phase 15 experiment execution is not implemented")
