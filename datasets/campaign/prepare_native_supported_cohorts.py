#!/usr/bin/env python3
"""Prepare deterministic, native-work-compatible DBLP 10K/50K cohorts offline."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import stat
import time
from collections import Counter
from pathlib import Path
from typing import Iterable

MAX_COMPRESSED_BYTES = 16 * 1024 * 1024
MAX_DECOMPRESSED_BYTES = 128 * 1024 * 1024
MAX_SCAN_RECORDS = 160_000
DEFAULT_SCAN_RECORDS = MAX_SCAN_RECORDS
TARGET_COUNTS = (10_000, 50_000)
PINNED_TRANSFORM_SHA256 = "29abd0cb2189953144b87bc43b1a937c3138bcfefc9d1ec6fb092df7b8abe877"
WORK_ROOTS = frozenset({
    "article", "inproceedings", "proceedings", "book", "incollection",
    "phdthesis", "mastersthesis",
})
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class PreparationError(ValueError):
    """Input or output does not meet the bounded preparation contract."""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _is_reparse_or_symlink(path: Path) -> bool:
    try:
        st = path.lstat()
    except FileNotFoundError:
        return False
    return path.is_symlink() or bool(
        getattr(st, "st_file_attributes", 0)
        & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    )


def _regular_file(path: Path) -> None:
    if _is_reparse_or_symlink(path) or not path.is_file():
        raise PreparationError("input must be a regular non-link file")


def _safe_fresh_output(path: Path) -> Path:
    if not path.is_absolute():
        path = Path.cwd() / path
    path = Path(os.path.abspath(path))
    if path.exists() or _is_reparse_or_symlink(path):
        raise FileExistsError("output directory must be absent; overwrite is forbidden")
    parent = path.parent
    if not parent.exists() or not parent.is_dir():
        raise PreparationError("output parent must already exist")
    cursor = parent
    while cursor != cursor.parent:
        if _is_reparse_or_symlink(cursor):
            raise PreparationError("output path contains a link or reparse point")
        cursor = cursor.parent
    return path


def validate_limits(input_bytes: int, scan_records: int) -> None:
    if type(input_bytes) is not int or not 1 <= input_bytes <= MAX_COMPRESSED_BYTES:
        raise PreparationError("compressed input byte count exceeds the 16 MiB bound")
    if type(scan_records) is not int or not 1 <= scan_records <= MAX_SCAN_RECORDS:
        raise PreparationError("candidate record scan cap must be 1..160000")


def load_transform(transform_path: Path):
    """Load the pinned repository transform without mutating its source file."""
    _regular_file(transform_path)
    transform_path = transform_path.resolve(strict=True)
    source = transform_path.read_bytes()
    actual = sha256_bytes(source)
    if actual != PINNED_TRANSFORM_SHA256:
        raise PreparationError("pinned DBLP transform SHA-256 mismatch")
    spec = importlib.util.spec_from_file_location("scholarchain_pinned_dblp_transform", transform_path)
    if spec is None or spec.loader is None:
        raise PreparationError("cannot load the pinned DBLP transform")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # The old qualification cap was 80K. This in-memory-only extension lets the
    # same pure scanner enumerate the rest of the frozen 16 MiB prefix.
    module.LOCAL_RECORD_LIMIT = MAX_SCAN_RECORDS
    return module, actual


def select_supported(records: Iterable, transform, counts: tuple[int, ...] = TARGET_COUNTS):
    """Filter, conflict-check, deduplicate, then select nested deterministic key cohorts."""
    if not counts or any(type(n) is not int or n < 1 for n in counts):
        raise PreparationError("selection counts must be positive integers")
    ordered_counts = tuple(sorted(set(counts)))
    if ordered_counts != tuple(counts):
        raise PreparationError("selection counts must be strictly increasing and unique")

    root_counts: Counter[str] = Counter()
    non_work_counts: Counter[str] = Counter()
    invalid_counts: Counter[str] = Counter()
    by_key: dict[str, tuple[bytes, dict, int]] = {}
    duplicate_keys = 0

    for fragment, kind, key, offset in records:
        root_counts[kind] += 1
        if kind == "data":
            non_work_counts[kind] += 1
            continue
        # www is supported by the Hadoop reader and DBLP parser, but the pinned
        # dataset project() deliberately excludes it from the publication cohort.
        projected = transform.project(fragment, kind, key)
        if projected is None:
            invalid_counts[kind] += 1
            continue
        if kind not in WORK_ROOTS:
            non_work_counts[kind] += 1
            continue
        previous = by_key.get(projected["key"])
        if previous is not None:
            duplicate_keys += 1
            if previous[0] != fragment:
                raise PreparationError("conflicting duplicate original DBLP key")
            continue
        by_key[projected["key"]] = (fragment, projected, offset)

    if not by_key:
        raise PreparationError("no supported normalized work records found")
    if len(by_key) < ordered_counts[-1]:
        raise PreparationError(
            f"eligible distinct native-work keys {len(by_key)} below required {ordered_counts[-1]}"
        )
    ordered_keys = sorted(by_key, key=lambda k: (hashlib.sha256(k.encode("utf-8")).hexdigest(), k))
    cohorts = {}
    for count in ordered_counts:
        cohorts[count] = [by_key[key] for key in ordered_keys[:count]]
    eligible_by_root = Counter(row[1]["kind"] for row in by_key.values())
    stats = {
        "completeRecordsObserved": sum(root_counts.values()),
        "candidateRootCounts": dict(sorted(root_counts.items())),
        "eligibleByRoot": dict(sorted(eligible_by_root.items())),
        "uniqueNativeWorkKeys": len(by_key),
        "duplicateEligibleKeys": duplicate_keys,
        "invalidSupportedRootCounts": dict(sorted(invalid_counts.items())),
        "nonWorkRootCounts": dict(sorted(non_work_counts.items())),
        "selectionOrder": "sha256(original DBLP key UTF-8), then original key",
    }
    return cohorts, stats


def _write_exclusive(path: Path, data: bytes) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, 0o644)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def render_cohort(rows_in_order: list[tuple[bytes, dict, int]], transform):
    projection_rows = []
    xml_rows = []
    type_counts: Counter[str] = Counter()
    authorships = 0
    for fragment, projected, offset in rows_in_order:
        safe_xml = transform._projection_xml(fragment)
        if safe_xml is None:
            raise PreparationError("selected source fragment no longer passes XML sanitization")
        xml_rows.append(transform.ET.tostring(transform.ET.fromstring(safe_xml), encoding="unicode"))
        projection_rows.append({
            **projected,
            "sourceOffset": offset,
            "sourceFragmentSha256": sha256_bytes(fragment),
            "sourceFragmentXml": fragment.decode("utf-8", "strict"),
        })
        type_counts[projected["kind"]] += 1
        authorships += len(projected["authors"])
    projection = (
        json.dumps(projection_rows, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    ).encode("utf-8")
    selected_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n<dblp>\n'
        + "\n".join(xml_rows)
        + "\n</dblp>\n"
    ).encode("utf-8")
    return projection, selected_xml, dict(sorted(type_counts.items())), authorships


def prepare(
    *,
    input_prefix: Path,
    expected_input_bytes: int,
    expected_input_sha256: str,
    output_dir: Path,
    transform_path: Path | None = None,
    scan_cap: int = DEFAULT_SCAN_RECORDS,
) -> dict:
    validate_limits(expected_input_bytes, scan_cap)
    if not SHA256_RE.fullmatch(expected_input_sha256):
        raise PreparationError("expected source SHA-256 must be lowercase hexadecimal")
    output_dir = _safe_fresh_output(output_dir)
    _regular_file(input_prefix)
    input_prefix = input_prefix.resolve(strict=True)
    if input_prefix.stat().st_size != expected_input_bytes:
        raise PreparationError("compressed input size differs from declared bytes")
    raw = input_prefix.read_bytes()
    if len(raw) != expected_input_bytes or sha256_bytes(raw) != expected_input_sha256:
        raise PreparationError("compressed source prefix size/hash mismatch")

    if transform_path is None:
        transform_path = Path(__file__).with_name("dblp_qualification.py")
    transform, transform_sha = load_transform(transform_path)
    start = time.monotonic()
    plain = transform.decompress_prefix(raw, start)
    if len(plain) > MAX_DECOMPRESSED_BYTES:
        raise PreparationError("decompressed source exceeds 128 MiB")
    records = transform.scan_records(plain, start, scan_cap)
    cohorts, population = select_supported(records, transform)
    if tuple(cohorts) != TARGET_COUNTS:
        raise PreparationError("both exact 10000 and 50000 cohorts are required")

    producer_bytes = Path(__file__).read_bytes()
    producer_sha = sha256_bytes(producer_bytes)
    source_url = getattr(transform, "PAGE", "DBLP source URL unavailable")
    output_dir.mkdir()
    output_inventory = {}
    outputs = {}
    for count, selected in cohorts.items():
        count_dir = output_dir / str(count)
        count_dir.mkdir()
        projection, xml, root_counts, authorships = render_cohort(selected, transform)
        for filename, content in (("projection.json", projection), ("selected.xml", xml)):
            target = count_dir / filename
            _write_exclusive(target, content)
            output_inventory[f"{count}/{filename}"] = {
                "bytes": len(content),
                "sha256": sha256_bytes(content),
            }
        outputs[str(count)] = {
            "selectedWorks": count,
            "rootTypeCounts": root_counts,
            "authorMentions": authorships,
            "projectionBytes": len(projection),
            "selectedXmlBytes": len(xml),
        }

    manifest = {
        "schema": "scholarchain-compatible-dblp-corpus-v1",
        "status": "LOCAL_PREPARATION_ONLY",
        "source": {
            "snapshot": "DBLP 2026-11-01",
            "license": "CC0",
            "url": source_url,
            "inputFileName": input_prefix.name,
            "capturePrefixBytes": len(raw),
            "capturePrefixSha256": sha256_bytes(raw),
            "decompressedPrefixBytes": len(plain),
            "decompressedPrefixSha256": sha256_bytes(plain),
            "fullArchiveIntegrity": "INCOMPLETE",
            "prefixSelectionBias": True,
        },
        "producer": {
            "codeSha256": producer_sha,
            "sourceTransformSha256": transform_sha,
            "selectionRule": "pinned transform project() plus supported publication-work roots",
            "selectionOrder": population["selectionOrder"],
        },
        "selection": {
            **population,
            "scanRecordCap": scan_cap,
            "supportedWorkRoots": sorted(WORK_ROOTS),
            "excludedRootClassification": {
                "data": "unsupported by DblpInput and DblpXmlNormalizer",
                "www": "recognized by reader/parser but excluded by the pinned dataset project as a non-work/profile kind",
            },
            "nested10KIn50K": True,
            "eligibility": "original key, nonempty title, 1..256 actual author elements, projectable XML, distinct key",
        },
        "outputs": outputs,
        "files": output_inventory,
        "limits": {
            "compressedBytesMaximum": MAX_COMPRESSED_BYTES,
            "decompressedBytesMaximum": MAX_DECOMPRESSED_BYTES,
            "scanRecordsMaximum": MAX_SCAN_RECORDS,
            "networkRequests": 0,
            "awsCalls": 0,
        },
        "renderedChunks": None,
        "actualVectors": None,
        "indexPayload": None,
        "awsCallsAuthorized": False,
        "humanApproval": False,
        "vectorGeneration": "NOT_AUTHORIZED",
        "actualRenderedChunks": None,
        "published": False,
    }
    manifest_bytes = (json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    _write_exclusive(output_dir / "manifest.json", manifest_bytes)
    manifest["manifestSha256"] = sha256_bytes(manifest_bytes)
    manifest["manifestBytes"] = len(manifest_bytes)
    manifest["elapsedSeconds"] = round(time.monotonic() - start, 3)
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-prefix", type=Path, required=True)
    parser.add_argument("--input-bytes", type=int, required=True)
    parser.add_argument("--input-sha256", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--transform-source", type=Path, default=None)
    parser.add_argument("--scan-cap", type=int, default=DEFAULT_SCAN_RECORDS)
    args = parser.parse_args(argv)
    try:
        result = prepare(
            input_prefix=args.input_prefix,
            expected_input_bytes=args.input_bytes,
            expected_input_sha256=args.input_sha256,
            output_dir=args.output_dir,
            transform_path=args.transform_source,
            scan_cap=args.scan_cap,
        )
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0
    except Exception as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc)}, sort_keys=True))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

