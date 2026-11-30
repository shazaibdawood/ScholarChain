"""Strict offline proposal contract; implements the schema vocabulary documented in proposals-contract.md."""
from __future__ import annotations

import hashlib
import base64
import json
import math
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "experiments/phase15/manifest.schema.json"
IDS = {
    "A": "phase15-A-baseline", "B": "phase15-B-burst",
    "C": "phase15-C-embedding-backlog", "D": "phase15-D-query-load",
    "E": "phase15-E-retrieval-modes", "F": "phase15-F-failure-recovery",
}
BASELINE = {
    "commit": "6addf125cceada8a12565105b7ef22ce6ebb698e",
    "parent": "c8324f77a040684fd08fbb4cf178abc09703bb00",
    "tree": "37c6a2686ed0f3b0713b7be86a20ecc4d4de2662",
}
ALLOWED_REFERENCES = {
    "datasets/phase6/source-manifest.json",
    "experiments/phase15/reference-evidence/source-manifest-phase6-crlf.json.base64.txt",
    "experiments/phase15/reference-evidence/frozen-policy-phase5-crlf.json.base64.txt",
    "experiments/phase15/reference-evidence/Resolution-phase6-crlf.scala.base64.txt",
    "reports/experiments/phase5-supplement-20261101/frozen-policy.json",
    "modules/entity-resolution/src/main/scala/edu/uic/scholarchain/entityresolution/Resolution.scala",
    "modules/storage/src/main/scala/edu/uic/scholarchain/storage/SemanticIngestion.scala",
    "modules/storage/src/main/scala/edu/uic/scholarchain/storage/Vectors.scala",
    "modules/rag/src/main/scala/edu/uic/scholarchain/rag/QueryPlannerAgent.scala",
    "modules/services/src/main/scala/edu/uic/scholarchain/services/QueryApplicationService.scala",
    "prompts/runtime/query-planner-v1.md",
    "prompts/runtime/answer-synthesis-v1.md",
    "prompts/schemas/query-plan-v1.json",
}
LINE_ENDING_BINDING_SCHEMA = "scholarchain.phase15-git-text-reference-binding.v1"
TEXT_BINDINGS = {
    "datasets/phase6/source-manifest.json": ("experiments/phase15/reference-evidence/source-manifest-phase6-crlf.json.base64.txt", "fbd3fd071e9e9aea25b1dec1e9cae6b6f71aa816", "0e22419a61c66b4974bf6fdf6651dcef8a1fe05a048dba91b7ac6fa4f89e5a16"),
    "reports/experiments/phase5-supplement-20261101/frozen-policy.json": ("experiments/phase15/reference-evidence/frozen-policy-phase5-crlf.json.base64.txt", "eb05a4c59f619ca581fc3b3017fb33ed9bd927e3", "7b6768f22733f271d3809910b58cbf49709564a3fef6232f35598c29ce0455a5"),
    "modules/entity-resolution/src/main/scala/edu/uic/scholarchain/entityresolution/Resolution.scala": ("experiments/phase15/reference-evidence/Resolution-phase6-crlf.scala.base64.txt", "acaf27868db00a824350335d39ddc42c58ad2d29", "8aa21dde3f5356b0e53066a1f2474eb4129c7200fc5471995b60e98454cce530"),
}

def _binding_for(relative: str) -> dict:
    evidence_path, blob_oid, canonical_sha = TEXT_BINDINGS[relative]
    return {"schema": LINE_ENDING_BINDING_SCHEMA, "normalization": "CRLF_TO_LF_ONLY",
        "canonicalSha256": canonical_sha, "gitBlobOid": blob_oid, "gitMode": "100644",
        "baselineCommit": BASELINE["commit"], "baselineTree": BASELINE["tree"],
        "baselinePath": relative, "rawEvidencePath": evidence_path, "rawEvidenceEncoding": "BASE64_SINGLE_LINE"}



class ContractError(ValueError):
    """Proposal does not satisfy the local, fail-closed contract."""


MAX_MANIFEST_BYTES = 1024 * 1024
MAX_MANIFEST_NODES = 50_000
MAX_MANIFEST_DEPTH = 64
SUPPORTED_KEYWORDS = {
    "$schema", "$id", "type", "const", "enum", "required", "properties",
    "additionalProperties", "items", "minItems", "maxItems", "minimum",
    "maximum", "minLength", "maxLength", "pattern", "oneOf",
}


def _fail(message: str) -> None:
    raise ContractError(message)


def _type_ok(value, kind: str) -> bool:
    if kind == "object": return type(value) is dict
    if kind == "array": return type(value) is list
    if kind == "string": return type(value) is str
    if kind == "integer": return type(value) is int
    if kind == "number": return type(value) in (int, float) and math.isfinite(value)
    if kind == "boolean": return type(value) is bool
    if kind == "null": return value is None
    return False


def _check(value, schema, path="$", *, one_of=True) -> None:
    if type(schema) is not dict or set(schema) - SUPPORTED_KEYWORDS:
        _fail(f"{path}: unsupported schema keyword")
    if "oneOf" in schema:
        matches = 0
        for alternative in schema["oneOf"]:
            try:
                _check(value, alternative, path)
                matches += 1
            except ContractError:
                pass
        if matches != 1:
            _fail(f"{path}: must match exactly one schema")
    if "type" in schema and not _type_ok(value, schema["type"]):
        _fail(f"{path}: wrong type")
    if "const" in schema and (type(value) is not type(schema["const"]) or value != schema["const"]):
        _fail(f"{path}: const mismatch")
    if "enum" in schema and not any(type(value) is type(x) and value == x for x in schema["enum"]):
        _fail(f"{path}: unsupported value")
    if type(value) is dict:
        props = schema.get("properties", {})
        if any(key not in value for key in schema.get("required", [])):
            _fail(f"{path}: required property missing")
        if schema.get("additionalProperties") is False and any(key not in props for key in value):
            _fail(f"{path}: unknown property")
        for key, item in value.items():
            if key in props:
                _check(item, props[key], f"{path}.{key}")
    if type(value) is list:
        if not schema.get("minItems", 0) <= len(value) <= schema.get("maxItems", 10**9):
            _fail(f"{path}: array length outside bounds")
        if "items" in schema:
            for index, item in enumerate(value):
                _check(item, schema["items"], f"{path}[{index}]")
    if type(value) in (int, float) and type(value) is not bool:
        if not schema.get("minimum", -math.inf) <= value <= schema.get("maximum", math.inf):
            _fail(f"{path}: numeric bound exceeded")
    if type(value) is str:
        if not schema.get("minLength", 0) <= len(value) <= schema.get("maxLength", 10**9):
            _fail(f"{path}: string length outside bounds")
        if "pattern" in schema and re.search(schema["pattern"], value) is None:
            _fail(f"{path}: pattern mismatch")


def _bound_manifest(m) -> None:
    """Bound direct API callers before schema recursion or other deep traversal."""
    pending = [(m, 0)]
    nodes = 0
    while pending:
        value, depth = pending.pop()
        nodes += 1
        if nodes > MAX_MANIFEST_NODES or depth > MAX_MANIFEST_DEPTH:
            _fail("manifest structure exceeds bounded node/depth limits")
        if type(value) is dict:
            pending.extend((v, depth + 1) for pair in value.items() for v in pair)
        elif type(value) is list:
            pending.extend((item, depth + 1) for item in value)
    try:
        encoded = json.dumps(m, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, OverflowError, RecursionError):
        _fail("manifest is not bounded JSON-compatible data")
    if len(encoded) > MAX_MANIFEST_BYTES:
        _fail("manifest exceeds encoded size limit")


def _safe_reference(relative: str) -> Path:
    if (type(relative) is not str or not relative or "\\" in relative or ":" in relative
            or relative.startswith("/") or any(part in ("", ".", "..") for part in relative.split("/"))):
        _fail("unsafe reference path")
    path = ROOT
    try:
        for part in relative.split("/"):
            path = path / part
            if path.is_symlink() or getattr(path.stat(), "st_file_attributes", 0) & 0x400:
                _fail("reference path contains symlink/reparse component")
        if not path.is_file() or path.resolve(strict=True).parent != path.parent.resolve(strict=True):
            _fail("reference must be a regular file")
        if path.stat().st_size > 2 * 1024 * 1024:
            _fail("reference exceeds bounded read")
        return path
    except (OSError, RuntimeError):
        _fail("reference file unavailable or unsafe")


def _normalize_crlf_only(raw: bytes) -> bytes:
    """Canonicalize only CRLF text; reject lone CR, binary and non-UTF-8 inputs."""
    if type(raw) is not bytes or b"\x00" in raw:
        _fail("text reference is not bounded UTF-8 text")
    try: raw.decode("utf-8")
    except UnicodeDecodeError: _fail("text reference is not UTF-8")
    if b"\r\n" not in raw or b"\r" in raw.replace(b"\r\n", b""):
        _fail("reference line-ending mode is not CRLF-only")
    return raw.replace(b"\r\n", b"\n")


def _decode_raw_witness_carrier(carrier: bytes) -> bytes:
    if carrier.endswith(b"\r\n"): encoded = carrier[:-2]
    elif carrier.endswith(b"\n"): encoded = carrier[:-1]
    else: encoded = carrier
    if not encoded or b"\r" in encoded or b"\n" in encoded:
        _fail("historical text reference carrier must be one base64 line")
    try: return base64.b64decode(encoded, validate=True)
    except (ValueError, base64.binascii.Error): _fail("historical text reference base64 is invalid")


def _verify_v2_text_reference(row: dict, relative: str) -> None:
    expected = _binding_for(relative)
    binding = row.get("gitTextReferenceBinding")
    if type(binding) is not dict or binding != expected:
        _fail("Git text reference binding must match the pinned baseline")
    historical = _decode_raw_witness_carrier(_safe_reference(expected["rawEvidencePath"]).read_bytes())
    if hashlib.sha256(historical).hexdigest() != row.get("sha256"):
        _fail("historical text reference raw SHA mismatch")
    normalized = _normalize_crlf_only(historical)
    if hashlib.sha256(normalized).hexdigest() != expected["canonicalSha256"]:
        _fail("historical text reference canonical SHA mismatch")
    commit = expected["baselineCommit"]
    try:
        tree = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", commit + "^{tree}"],
            stderr=subprocess.DEVNULL, timeout=5).decode("ascii").strip()
        entry = subprocess.check_output(["git", "-C", str(ROOT), "ls-tree", commit, "--", relative],
            stderr=subprocess.DEVNULL, timeout=5).decode("ascii").strip().split()
        git_blob = subprocess.check_output(["git", "-C", str(ROOT), "cat-file", "blob", f"{commit}:{relative}"],
            stderr=subprocess.DEVNULL, timeout=5)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        _fail("accepted baseline Git object unavailable")
    if (len(entry) != 4 or entry[1] != "blob" or entry[3] != relative or entry[0] != expected["gitMode"]
            or entry[2] != expected["gitBlobOid"] or tree != expected["baselineTree"] or git_blob != normalized):
        _fail("accepted baseline Git tree/blob/text proof mismatch")



def _verify_v2_exact_reference(row: dict, relative: str) -> None:
    """Bind exact-byte references to the accepted Git tree, independent of checkout edits."""
    commit = BASELINE["commit"]
    try:
        tree = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", commit + "^{tree}"],
            stderr=subprocess.DEVNULL, timeout=5).decode("ascii").strip()
        entry = subprocess.check_output(["git", "-C", str(ROOT), "ls-tree", commit, "--", relative],
            stderr=subprocess.DEVNULL, timeout=5).decode("ascii").strip().split()
        blob = subprocess.check_output(["git", "-C", str(ROOT), "cat-file", "blob", f"{commit}:{relative}"],
            stderr=subprocess.DEVNULL, timeout=5)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        _fail("accepted baseline Git object unavailable")
    if (len(entry) != 4 or entry[1] != "blob" or entry[3] != relative or entry[0] != "100644"
            or tree != BASELINE["tree"] or hashlib.sha256(blob).hexdigest() != row.get("sha256")):
        _fail(f"reference input does not match accepted baseline Git blob: {relative}")

def validate_manifest(m, expected_id=None):
    """Validate JSON-compatible data, exact source identity and referenced bytes."""
    try:
        _bound_manifest(m)
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        _check(m, schema)
        if expected_id is not None and (type(expected_id) is not str or m["experimentId"] != expected_id):
            _fail("experiment identity mismatch")
        if m["classification"] != "LOCAL" or m["region"] != "LOCAL" or m["intendedExecution"] != "CLOUD_FUTURE_ONLY":
            _fail("only LOCAL preparation with separate future cloud intent is valid")
        experiment_id = m["experimentId"]
        source = m["source"]
        if source["manifestPath"] != f"experiments/phase15/manifests/{experiment_id}.json":
            _fail("manifest path does not match experiment identity")
        if (source["acceptedBaseline"] != BASELINE
                or {name: source[name] for name in BASELINE} != BASELINE
                or source["status"] != "REFERENCE_ONLY"
                or source["executionSource"] != "PENDING_COMMITTED_RUN_SOURCE"):
            _fail("source identity must equal accepted baseline; execution source remains pending")
        if experiment_id == IDS["D"] and m["parameters"]["concurrency"] != [1, 10, 50, 100]:
            _fail("D requires concurrency levels 1, 10, 50 and 100")
        if experiment_id != IDS["D"] and m["parameters"]["concurrency"] != [1]:
            _fail("non-query experiment concurrency must be [1]")
        seen = set()
        schema_version = m.get("schemaVersion")
        if schema_version not in ("scholarchain-phase15-manifest-v1", "scholarchain-phase15-manifest-v2"):
            _fail("proposal schema version unsupported")
        for row in m["inputs"]:
            relative = row["path"]
            if relative in seen: _fail("duplicate input reference")
            seen.add(relative)
            if row["status"] == "REFERENCE_ONLY":
                if relative not in ALLOWED_REFERENCES: _fail("reference path is not allowlisted")
                if row.get("gitTextReferenceBinding") is not None:
                    if schema_version != "scholarchain-phase15-manifest-v2" or relative not in TEXT_BINDINGS:
                        _fail("Git text equivalence requires an exact v2 bound text reference")
                    _verify_v2_text_reference(row, relative)
                elif schema_version == "scholarchain-phase15-manifest-v2" and relative.startswith("experiments/phase15/reference-evidence/"):
                    if hashlib.sha256(_safe_reference(relative).read_bytes()).hexdigest() != row["sha256"]:
                        _fail(f"reference evidence bytes/hash mismatch: {relative}")
                elif schema_version == "scholarchain-phase15-manifest-v2":
                    _verify_v2_exact_reference(row, relative)
                else:
                    actual = hashlib.sha256(_safe_reference(relative).read_bytes()).hexdigest()
                    if row["sha256"] != actual: _fail(f"reference input bytes/hash mismatch: {relative}")
            elif row.get("gitTextReferenceBinding") is not None:
                _fail("pending input cannot carry a Git text binding")
            elif (relative != "PENDING_RUNTIME_DATASET_INPUT"
                  or not row["sha256"].startswith("PENDING:")):
                _fail("pending input must use exact runtime placeholder")
        if not any(row["path"] == "datasets/phase6/source-manifest.json" and row["status"] == "REFERENCE_ONLY" for row in m["inputs"]):
            _fail("accepted dataset lineage reference missing")
        if seen.intersection(ALLOWED_REFERENCES) != ALLOWED_REFERENCES:
            _fail("one or more required readable source references are missing")
        pending = [row for row in m["inputs"] if row["status"] == "PENDING_VERIFIED_INPUT"]
        if len(pending) != 1 or pending[0]["path"] != "PENDING_RUNTIME_DATASET_INPUT":
            _fail("exactly one pending runtime dataset input is required")
        if m["approval"] != {"human": "NOT_APPROVED", "committedManifestRequired": True, "substantiveExecution": "REFUSE"}:
            _fail("proposal cannot contain approval")
        if m["executionGate"]["substantiveExecution"] != "REFUSE" or m["executionGate"]["humanApproval"] != "NOT_APPROVED":
            _fail("execution gate must refuse")
        return m
    except ContractError:
        raise
    except (KeyError, TypeError, ValueError, OverflowError, OSError, json.JSONDecodeError) as exc:
        raise ContractError(f"invalid manifest: {exc}") from None
