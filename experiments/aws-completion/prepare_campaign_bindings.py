"""Create a provenance-bound, offline manifest from a closed local capture."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import time
from pathlib import Path

MAX_CONTROL_BYTES = 1024 * 1024
MAX_PROJECTION_BYTES = 128 * 1024 * 1024
MAX_RECORDS = 60_000
DEADLINE_SECONDS = 180
EXPECTED = (10_000, 50_000)
SHA = re.compile(r"^[0-9a-f]{64}$")
MODEL_POLICY = Path("docs/agent-runs/phase-12/local-20261118/accepted-local-model-binding.json")
INDEXES = ("researcher-profile-v1", "collaboration-community-v1", "paper-abstract-v1", "collaboration-path-v1", "topic-institution-summary-v1")


def _json(path: Path, limit: int) -> tuple[dict, bytes]:
    data = _read(path, limit)
    value = json.loads(data.decode("utf-8"), parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite JSON")))
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} must contain a JSON object")
    return value, data


def _read(path: Path, limit: int) -> bytes:
    if path.is_symlink() or not path.is_file() or getattr(path.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
        raise ValueError(f"input must be a regular nonsymlink file: {path.name}")
    if path.stat().st_size > limit:
        raise ValueError(f"input exceeds byte limit: {path.name}")
    data = path.read_bytes()
    if len(data) > limit:
        raise ValueError(f"input exceeds byte limit: {path.name}")
    return data


def _safe_relative(value: object) -> str:
    if (not isinstance(value, str) or not value or "\\" in value or value.startswith("/")
            or re.match(r"^[A-Za-z]:", value) or any(part in ("", ".", "..") for part in value.split("/"))):
        raise ValueError("inventory paths must be safe root-relative POSIX paths")
    return value


def _regular_tree_files(root: Path) -> set[str]:
    result = set()
    for path in root.rglob("*"):
        if path.is_symlink() or getattr(path.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
            raise ValueError("capture tree contains symlink/reparse point")
        if path.is_file():
            result.add(path.relative_to(root).as_posix())
    return result


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _projection(path: Path, expected_count: int, expected_hash: str, deadline: float) -> tuple[int, bytes, list[str]]:
    data = _read(path, MAX_PROJECTION_BYTES)
    if time.monotonic() > deadline:
        raise ValueError("campaign preparation exceeded 180 second bound")
    digest = _sha(data)
    if not isinstance(expected_hash, str) or not SHA.fullmatch(expected_hash) or digest != expected_hash:
        raise ValueError(f"projection SHA-256 mismatch: {path.name}")
    records = json.loads(data.decode("utf-8"), parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite JSON")))
    if not isinstance(records, list) or len(records) > MAX_RECORDS or len(records) != expected_count:
        raise ValueError(f"projection record count mismatch: {path.name}")
    keys = [r.get("key") for r in records if isinstance(r, dict)]
    if len(keys) != len(records) or any(not isinstance(k, str) or not k for k in keys) or len(set(keys)) != len(keys):
        raise ValueError(f"projection must contain unique original DBLP keys: {path.name}")
    title_count = 0
    for record in records:
        if not isinstance(record, dict) or not isinstance(record.get("title"), str) or not record["title"].strip():
            raise ValueError(f"projection record has no nonempty producer title: {path.name}")
        if not isinstance(record.get("authors"), list) or not isinstance(record.get("sourceFragmentXml"), str):
            raise ValueError(f"projection record does not match producer schema: {path.name}")
        source_hash = record.get("sourceFragmentSha256")
        if not isinstance(source_hash, str) or not SHA.fullmatch(source_hash):
            raise ValueError(f"projection source fragment hash is invalid: {path.name}")
        if _sha(record["sourceFragmentXml"].encode("utf-8")) != source_hash:
            raise ValueError(f"projection source fragment hash mismatch: {path.name}")
        title_count += 1
    if keys != sorted(keys, key=lambda key: (_sha(key.encode("utf-8")), key)):
        raise ValueError(f"projection is not in producer original-key selection order: {path.name}")
    return title_count, data, keys


def prepare_bindings(*, capture_dir: Path, inventory_path: Path, model_policy_path: Path,
                     source_commit: str, candidate_sha256: str, output: Path) -> dict:
    start = time.monotonic()
    deadline = start + DEADLINE_SECONDS
    if not re.fullmatch(r"[0-9a-f]{40}", source_commit):
        raise ValueError("source commit must be a 40-character lowercase Git SHA")
    if not SHA.fullmatch(candidate_sha256):
        raise ValueError("candidate SHA-256 must be 64 lowercase hex characters")
    if output.exists() or output.is_symlink():
        raise FileExistsError("output must be absent; overwrite is forbidden")
    inventory, inv_bytes = _json(inventory_path, MAX_CONTROL_BYTES)
    sidecar = inventory_path.with_name("capture-inventory.sha256")
    sidecar_bytes = _read(sidecar, 256)
    if sidecar_bytes.decode("ascii", "strict") != f"{_sha(inv_bytes)}  capture-inventory.json\n":
        raise ValueError("capture inventory SHA sidecar mismatch")
    capture_root = capture_dir.resolve(strict=True)
    root = inventory_path.parent.resolve(strict=True)
    if not capture_root.is_dir() or capture_dir.is_symlink() or root not in (capture_root, *capture_root.parents):
        raise ValueError("capture directory must be a real directory")
    entries = inventory.get("files")
    if not isinstance(entries, dict):
        raise ValueError("capture inventory files must be an object")
    normalized_inventory = {}
    total_bytes = projection_bytes = control_bytes = 0
    for rel, item in entries.items():
        rel = _safe_relative(rel)
        if not isinstance(item, dict) or type(item.get("bytes")) is not int or item["bytes"] < 0 or not SHA.fullmatch(str(item.get("sha256", ""))):
            raise ValueError("capture inventory file entry is malformed")
        total_bytes += item["bytes"]
        if rel.endswith("projection.json"):
            projection_bytes += item["bytes"]
        if rel.endswith("receipt.json"):
            control_bytes += item["bytes"]
        normalized_inventory[rel] = item
    if (len(normalized_inventory) + 2 > 128 or total_bytes > 256 * 1024 * 1024
            or projection_bytes > MAX_PROJECTION_BYTES or control_bytes > MAX_CONTROL_BYTES):
        raise ValueError("capture inventory exceeds file or byte bounds")
    if inventory.get("selfExcluded") != ["capture-inventory.json", "capture-inventory.sha256"]:
        raise ValueError("capture inventory self-exclusion declaration is invalid")
    actual = _regular_tree_files(root)
    expected_files = set(normalized_inventory) | {"capture-inventory.json", "capture-inventory.sha256"}
    if actual != expected_files:
        raise ValueError("capture filesystem payload set differs from root inventory")
    for rel, item in normalized_inventory.items():
        path = root.joinpath(*rel.split("/"))
        data = _read(path, min(item["bytes"] + 1, 256 * 1024 * 1024))
        if len(data) != item["bytes"] or _sha(data) != item["sha256"]:
            raise ValueError(f"capture inventory payload mismatch: {rel}")
    receipt_rel = "materialized/receipt.json"
    if receipt_rel not in normalized_inventory:
        raise ValueError("root inventory does not bind materialization receipt")
    receipt, receipt_bytes = _json(root / receipt_rel, MAX_CONTROL_BYTES)
    receipt_files = receipt.get("files")
    if not isinstance(receipt_files, dict):
        raise ValueError("materialization receipt files must be an object")
    expected_receipt_files = {rel.removeprefix("materialized/"): item for rel, item in normalized_inventory.items()
                              if rel.startswith("materialized/") and rel != receipt_rel}
    if receipt_files != expected_receipt_files:
        raise ValueError("materialization receipt payload set differs from root inventory")
    outputs = receipt.get("outputs")
    if not isinstance(outputs, dict) or set(outputs) != {"10000", "50000"}:
        raise ValueError("materialization receipt must bind 10000 and 50000 outputs")
    entries = [(count, f"materialized/{count}/projection.json") for count in (10_000, 50_000)]
    policy, policy_bytes = _json(model_policy_path, MAX_CONTROL_BYTES)
    if policy.get("identity", {}).get("dimension") != 384 or policy.get("modelVersion") != "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712" or policy.get("distanceMetric") != "cosine":
        raise ValueError("model policy does not match accepted MiniLM 384 binding")
    expected_identity = policy["identity"]
    seen_counts = set()
    runs = []
    projection_keys = {}
    for count, rel in entries:
        if count not in EXPECTED or count in seen_counts:
            raise ValueError("projections must be distinct 10000 and 50000 record sets")
        seen_counts.add(count)
        file_entry = normalized_inventory.get(rel)
        if file_entry is None:
            raise ValueError(f"root inventory does not bind projection: {rel}")
        output_info = outputs[str(count)]
        stats = output_info.get("stats") if isinstance(output_info, dict) else None
        if not isinstance(stats, dict) or stats.get("selectedWorks") != count:
            raise ValueError(f"materialization receipt selectedWorks count mismatch for {count}")
        title_count, raw, keys = _projection(root / rel, count, file_entry["sha256"], deadline)
        projection_keys[count] = keys
        runs.append({
            "selectedRecordCount": count,
            "providedTitleTextRecordCount": title_count,
            "projection": {"file": rel, "sha256": _sha(raw), "byteCount": len(raw)},
            "source": {"snapshot": receipt.get("snapshot"), "captureInventorySha256": _sha(inv_bytes), "receiptSha256": _sha(receipt_bytes),
                       "selectionKey": "original DBLP key", "prefixBias": True,
                       "fullArchiveIntegrity": "INCOMPLETE", "enrichmentCoverage": 0},
            "vectorGeneration": "NOT_AUTHORIZED", "actualVectorCount": None,
            "targetMeaningfulVectors": 10_000,
            "model": {"identity": expected_identity, "modelVersion": policy["modelVersion"], "distanceMetric": "cosine",
                      "acceptedPolicySha256": _sha(policy_bytes)},
            "indexNames": list(INDEXES),
            "actualRenderedChunks": None, "indexPayload": None,
        })
    if seen_counts != set(EXPECTED):
        raise ValueError("required 10000 and 50000 projections are both mandatory")
    if projection_keys[10_000] != projection_keys[50_000][:10_000]:
        raise ValueError("10000 projection is not the nested prefix of the 50000 projection")
    manifest = {
        "schema": "scholarchain-campaign-bindings-v1", "status": "PREPARATION_ONLY",
        "source": {"commit": source_commit, "candidateSha256": candidate_sha256},
        "humanApproval": False, "awsEvidence": "UNOBSERVED", "awsCallsAuthorized": False,
        "scopeBasis": "human-directed published other-student accommodations; no personal or classwide approval claim",
        "limitations": ["bounded prefix selection bias", "incomplete full archive integrity", "enrichment coverage is zero"],
        "runs": sorted(runs, key=lambda run: run["selectedRecordCount"]),
    }
    encoded = (json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
    if time.monotonic() > deadline:
        raise ValueError("campaign preparation exceeded 180 second bound")
    output.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(output, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
    except Exception:
        try:
            output.unlink()
        except OSError:
            pass
        raise
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture-dir", type=Path, required=True)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--model-policy", type=Path, default=MODEL_POLICY)
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--candidate-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    prepare_bindings(capture_dir=args.capture_dir, inventory_path=args.inventory, model_policy_path=args.model_policy,
                     source_commit=args.source_commit, candidate_sha256=args.candidate_sha256, output=args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
