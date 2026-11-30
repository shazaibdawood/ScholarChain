#!/usr/bin/env python3
"""Build a deterministic, provenance-bound title text-unit inventory."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import sys
import time
import unicodedata
from pathlib import Path
from typing import Any

MAX_PROJECTION_BYTES = 64 * 1024 * 1024
MAX_ROWS = 50_000
MAX_OUTPUT_BYTES = 256 * 1024 * 1024
OUTPUT_CHUNK_BYTES = 64 * 1024
MAX_SECONDS = 180
MODEL_FIELDS = {
    "provider": "onnxruntime-cpu", "modelId": "sentence-transformers/all-MiniLM-L6-v2",
    "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "artifactSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "licenseId": "Apache-2.0", "dimension": 384, "normalization": "l2",
    "pooling": "attention-mask-mean", "inputLimitTokens": 256,
    "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
    "settingsHash": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e",
    "modelVersion": "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712",
    "distanceMetric": "cosine",
}
MAX_RECEIPT_BYTES = 1024 * 1024
MAX_POLICY_BYTES = 1024 * 1024
POLICY_ID = (
    "title-nfkc-ws-v1:min8-whitespace-tokens:min50-utf8-bytes:"
    "max200-codepoints:unique-casefolded-title:no-placeholder-prefix"
)
FILLER = re.compile(
    r"^(?:untitled|unknown|no title|title unavailable|placeholder|test|sample|dummy)(?:\b|$)",
    re.IGNORECASE,
)


class InventoryError(ValueError):
    """An input violates the bounded inventory protocol."""


def _check_deadline(started: float) -> None:
    if time.monotonic() - started > MAX_SECONDS:
        raise InventoryError("180 second execution limit exceeded")


def _reject_link_components(path: Path) -> None:
    absolute = path.absolute()
    parts = [absolute, *absolute.parents]
    for component in parts:
        if component == component.anchor or component == Path(component.anchor):
            continue
        try:
            info = component.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
            raise InventoryError(f"symlink or reparse path component refused: {component}")


def _regular_file(path: Path) -> Path:
    _reject_link_components(path)
    resolved = path.resolve(strict=True)
    info = resolved.stat()
    if not stat.S_ISREG(info.st_mode) or path.is_symlink():
        raise InventoryError(f"not a regular non-symlink file: {path}")
    if getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
        raise InventoryError(f"reparse point refused: {path}")
    return resolved


def _safe_output(output: Path, allowed_root: Path) -> tuple[Path, Path]:
    _reject_link_components(allowed_root)
    _reject_link_components(output)
    root = allowed_root.resolve(strict=True)
    root_info = root.stat()
    if not stat.S_ISDIR(root_info.st_mode) or allowed_root.is_symlink():
        raise InventoryError("allowed root must be a directory")
    if getattr(root_info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
        raise InventoryError("allowed root reparse point refused")
    candidate = output.absolute()
    parent = candidate.parent.resolve(strict=True)
    target = parent / candidate.name
    if target.exists() or target.is_symlink():
        raise InventoryError(f"output already exists: {target}")
    if os.path.commonpath((str(root), str(target))) != str(root):
        raise InventoryError("output is outside allowed root")
    if parent != root and root not in parent.parents:
        raise InventoryError("output parent is outside allowed root")
    return root, target


def _bounded_read(path: Path, limit: int, label: str, started: float) -> bytes:
    _check_deadline(started)
    with path.open("rb") as stream:
        chunks: list[bytes] = []
        total = 0
        while True:
            _check_deadline(started)
            chunk = stream.read(min(65536, limit + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise InventoryError(f"{label} exceeds {limit} bytes")
            chunks.append(chunk)
        return b"".join(chunks)


def _decode_json(data: bytes, label: str) -> Any:
    try:
        return json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InventoryError(f"invalid {label} JSON: {exc}") from exc


def build_inventory(
    projection_path: Path,
    receipt_path: Path,
    model_policy_path: Path,
    expected_sha256: str,
    expected_receipt_sha256: str,
    requested_count: int,
    output_path: Path,
    allowed_root: Path,
) -> dict[str, Any]:
    started = time.monotonic()
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise InventoryError("expected SHA-256 must be 64 lowercase hexadecimal characters")
    if not re.fullmatch(r"[0-9a-f]{64}", expected_receipt_sha256):
        raise InventoryError("expected receipt SHA-256 must be 64 lowercase hexadecimal characters")
    if requested_count <= 0 or requested_count > MAX_ROWS:
        raise InventoryError(f"count must be between 1 and {MAX_ROWS}")
    _safe_output(output_path, allowed_root)
    projection_file = _regular_file(projection_path)
    receipt_file = _regular_file(receipt_path)
    policy_file = _regular_file(model_policy_path)
    projection_bytes = _bounded_read(projection_file, MAX_PROJECTION_BYTES, "projection", started)
    actual_sha = hashlib.sha256(projection_bytes).hexdigest()
    if actual_sha != expected_sha256:
        raise InventoryError("projection SHA-256 does not match expected value")
    receipt_bytes = _bounded_read(receipt_file, MAX_RECEIPT_BYTES, "receipt", started)
    if hashlib.sha256(receipt_bytes).hexdigest() != expected_receipt_sha256:
        raise InventoryError("receipt SHA-256 does not match expected value")
    receipt = _decode_json(receipt_bytes, "receipt")
    if not isinstance(receipt, dict) or receipt.get("license") != "CC0" or receipt.get("snapshot") != "DBLP 2026-11-01":
        raise InventoryError("receipt must identify the pinned CC0 DBLP 2026-11-01 source")
    try:
        projection_rel = projection_file.relative_to(receipt_file.parent).as_posix()
        binding = receipt["files"][projection_rel]
        selected_stats = receipt["outputs"][projection_file.parent.name]["stats"]
    except (KeyError, TypeError, ValueError):
        raise InventoryError("receipt lacks an inventory entry for this projection") from None
    if not isinstance(binding, dict) or binding.get("sha256") != actual_sha or binding.get("bytes") != len(projection_bytes):
        raise InventoryError("receipt projection inventory does not match actual bytes")
    if not isinstance(selected_stats, dict) or selected_stats.get("selectedWorks") != len(_decode_json(projection_bytes, "projection")):
        raise InventoryError("receipt selectedWorks does not match projection row count")
    policy_bytes = _bounded_read(policy_file, MAX_POLICY_BYTES, "model policy", started)
    policy = _decode_json(policy_bytes, "model policy")
    try:
        identity = policy["identity"]
        accepted_fields = {**identity, "modelVersion": policy["modelVersion"], "distanceMetric": policy["distanceMetric"]}
    except (TypeError, KeyError):
        raise InventoryError("model policy lacks accepted identity, version, or distance metric") from None
    if accepted_fields != MODEL_FIELDS:
        raise InventoryError("model policy does not match the accepted MiniLM identity/settings")
    policy_sha = hashlib.sha256(policy_bytes).hexdigest()
    rows = _decode_json(projection_bytes, "projection")
    if not isinstance(rows, list) or len(rows) > MAX_ROWS:
        raise InventoryError("projection must be a JSON array of at most 50000 rows")
    counts = {
        "rows": len(rows), "nonempty": 0, "passes_length_and_words": 0,
        "filler_rejected": 0, "duplicate_normalized": 0, "unique_eligible": 0,
    }
    prefix_counts: dict[str, int] | None = None
    seen: set[str] = set()
    items: list[dict[str, Any]] = []
    keys: set[str] = set()
    rows_scanned = 0
    for row in rows:
        rows_scanned += 1
        _check_deadline(started)
        if not isinstance(row, dict):
            raise InventoryError("projection rows must be objects")
        key = row.get("key")
        source_hash = row.get("sourceFragmentSha256")
        if not isinstance(key, str) or not key.strip() or key in keys:
            raise InventoryError("projection keys must be nonempty and unique")
        keys.add(key)
        if not isinstance(source_hash, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", source_hash):
            raise InventoryError("projection sourceFragmentSha256 must be 64 hexadecimal characters")
        raw = row.get("title")
        if not isinstance(raw, str) or not raw.strip():
            continue
        counts["nonempty"] += 1
        normalized = " ".join(unicodedata.normalize("NFKC", raw).split())
        tokens = normalized.split()
        encoded = normalized.encode("utf-8")
        if len(tokens) < 8 or len(encoded) < 50 or len(normalized) > 200:
            continue
        counts["passes_length_and_words"] += 1
        if FILLER.search(normalized):
            counts["filler_rejected"] += 1
            continue
        folded = " ".join(normalized.casefold().split())
        if folded in seen:
            counts["duplicate_normalized"] += 1
            continue
        seen.add(folded)
        counts["unique_eligible"] += 1
        if len(items) < requested_count:
            fragment = row.get("sourceFragmentXml")
            if fragment is not None:
                if not isinstance(fragment, str) or hashlib.sha256(fragment.encode("utf-8")).hexdigest() != source_hash.lower():
                    raise InventoryError("sourceFragmentXml SHA-256 does not match sourceFragmentSha256")
            items.append({
                "dblpKey": row.get("key"),
                "originalTitle": raw,
                "sourceFragmentSha256": row.get("sourceFragmentSha256"),
                "inputProjectionSha256": actual_sha,
                "normalizedTitleSha256": hashlib.sha256(folded.encode("utf-8")).hexdigest(),
                "textUnitSha256": hashlib.sha256(encoded).hexdigest(),
                "normalizedTitle": normalized,
                "mechanicalPolicy": POLICY_ID,
            })
            if len(items) == requested_count:
                prefix_counts = {**counts, "rowsScannedAtSelection": rows_scanned}

    if len(items) != requested_count:
        raise InventoryError(f"only {len(items)} eligible unique rows; requested {requested_count}")
    obj = {
        "artifactType": "deterministic-title-text-unit-inventory",
        "status": "CANDIDATE_TEXT_UNITS_NOT_CHUNKS_OR_EMBEDDINGS",
        "source": str(projection_file),
        "sourceProjectionSha256": actual_sha,
        "sourceProjectionBytes": len(projection_bytes),
        "sourceReceiptSha256": hashlib.sha256(receipt_bytes).hexdigest(),
        "sourceReceiptLicense": receipt.get("license"),
        "sourceReceiptSnapshot": {
            "snapshot": receipt.get("snapshot"),
            "partialCapture": receipt.get("partialCapture"),
            "fullArchiveIntegrityVerified": receipt.get("fullArchiveIntegrityVerified"),
            "projectionRows": len(rows),
            "qualification": "projection derived from a partial archive prefix; prefix bias remains",
        },
        "modelBinding": {**MODEL_FIELDS, "acceptedPolicySha256": policy_sha},
        "selectionOrder": f"projection order; first {requested_count} passing unique rows",
        "counts": counts,
        "prefixSelectionCounts": prefix_counts,
        "eligibilityRule": "NFKC then whitespace collapse; at least 8 whitespace-delimited tokens; at least 50 UTF-8 bytes; at most 200 Unicode codepoints; reject titles beginning with frozen placeholder prefixes; deduplicate by case-folded normalized title. No semantic/human judgment.",
        "limitations": [
            "Title-only units; abstracts absent in source receipt.",
            "This is a deterministic selection from a partial archive prefix; prefix bias remains.",
            "Word counts are not model token counts; tokenizer was not executed.",
            "Existing chunker/template have not been run; inventory rows are not prepared semantic documents or chunks.",
            "No embeddings or model inference were run; meaningful-vector count is unobserved.",
        ],
        "items": items,
    }
    output_bytes = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(output_bytes) > MAX_OUTPUT_BYTES:
        raise InventoryError("output exceeds 256 MiB")
    _check_deadline(started)
    # Exclusive creation avoids replacing files even if a competing process races the preflight.
    fd = os.open(output_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        stream = os.fdopen(fd, "wb")
        try:
            offset = 0
            while offset < len(output_bytes):
                _check_deadline(started)
                end = min(offset + OUTPUT_CHUNK_BYTES, len(output_bytes))
                written = stream.write(output_bytes[offset:end])
                _check_deadline(started)
                if written is None or written <= 0 or written > end - offset:
                    raise InventoryError("output write made invalid progress")
                offset += written
            _check_deadline(started)
            stream.flush()
            _check_deadline(started)
        finally:
            stream.close()
        _check_deadline(started)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise
    _check_deadline(started)
    digest = hashlib.sha256()
    for offset in range(0, len(output_bytes), OUTPUT_CHUNK_BYTES):
        _check_deadline(started)
        digest.update(output_bytes[offset:offset + OUTPUT_CHUNK_BYTES])
    _check_deadline(started)
    return {"path": str(output_path), "bytes": len(output_bytes), "sha256": digest.hexdigest(), "counts": counts, "prefixSelectionCounts": prefix_counts}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--projection", required=True, type=Path)
    parser.add_argument("--receipt", required=True, type=Path)
    parser.add_argument("--model-policy", required=True, type=Path)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--expected-receipt-sha256", required=True)
    parser.add_argument("--count", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--allowed-root", required=True, type=Path)
    args = parser.parse_args(argv)
    started = time.monotonic()
    try:
        result = build_inventory(args.projection, args.receipt, args.model_policy, args.expected_sha256, args.expected_receipt_sha256, args.count, args.output, args.allowed_root)
        summary = {
            "status": "CREATED",
            "path": result["path"],
            "outputBytes": result["bytes"],
            "outputSha256": result["sha256"],
            "counts": result["counts"],
            "prefixSelectionCounts": result["prefixSelectionCounts"],
            "modelVersion": MODEL_FIELDS["modelVersion"],
        }
        encoded_summary = json.dumps(summary, ensure_ascii=False, separators=(",", ":"))
        if len(encoded_summary.encode("utf-8")) > 8 * 1024:
            raise InventoryError("compact CLI receipt exceeds 8 KiB")
        # Do not publish success if receipt preparation crossed the bound.
        _check_deadline(started)
        print(encoded_summary)
        return 0
    except (InventoryError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
