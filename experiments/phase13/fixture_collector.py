#!/usr/bin/env python3
"""Deterministic, model-free collector for the explicitly synthetic Phase 13 fixture."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import re
import stat
import sys

MAX_INPUT_BYTES = 65536
MAX_OUTPUT_BYTES = 65536
_ID = re.compile(r"synthetic-[0-9]{3}\Z")


class InputError(ValueError):
    pass


def _pairs(rows):
    out = {}
    for key, value in rows:
        if key in out:
            raise InputError("duplicate JSON key")
        out[key] = value
    return out


def _constant(value):
    raise InputError(f"invalid JSON numeric constant: {value}")


def _load(path: Path, max_items: int):
    if path.is_symlink() or not path.is_file():
        raise InputError("input must be a regular file without a symlink")
    size = path.stat().st_size
    if size > MAX_INPUT_BYTES:
        raise InputError("input exceeds 65536 bytes")
    raw = path.read_bytes()
    if len(raw) != size or len(raw) > MAX_INPUT_BYTES:
        raise InputError("input changed or exceeds its byte bound")
    data = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant)
    if type(data) is not dict or set(data) != {"designation", "fixtureId", "modelFree", "observations"}:
        raise InputError("input schema keys mismatch")
    if (data["designation"] != "local-test-fixture" or
            data["fixtureId"] != "phase13-bounded-collector-v1" or data["modelFree"] is not True):
        raise InputError("input is not the pinned synthetic model-free fixture")
    rows = data["observations"]
    if type(rows) is not list or len(rows) > max_items:
        raise InputError("observation count exceeds max-items or is not an array")
    if not rows:
        raise InputError("observations must not be empty")
    seen = set()
    values = []
    for row in rows:
        if type(row) is not dict or set(row) != {"id", "value"}:
            raise InputError("observation schema keys mismatch")
        ident, value = row["id"], row["value"]
        if not isinstance(ident, str) or not _ID.fullmatch(ident) or ident in seen:
            raise InputError("observation id is invalid or duplicated")
        if type(value) not in (int, float) or not math.isfinite(value) or abs(value) > 1_000_000:
            raise InputError("observation value must be a finite number within +/-1000000")
        seen.add(ident)
        values.append(value)
    return raw, values


def _new_output(path: Path):
    if not path.is_absolute():
        raise InputError("output path must be absolute")
    absolute = Path(os.path.abspath(path))
    for part in reversed((absolute, *absolute.parents)):
        try:
            info = part.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise InputError("output path contains a symlink or reparse point")
    if absolute.exists():
        raise InputError("output already exists")
    absolute.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(absolute, flags, 0o600)
    return absolute, fd


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--max-items", required=True, type=int, choices=range(1, 11))
    args = parser.parse_args(argv)
    output = None
    try:
        raw, values = _load(args.input, args.max_items)
        count = len(values)
        result = {
            "designation": "local-test-fixture",
            "fixtureId": "phase13-bounded-collector-v1",
            "modelFree": True,
            "metrics": {"count": count, "sum": sum(values), "mean": sum(values) / count},
            "inputBytes": len(raw),
            "interpretation": "synthetic model-free fixture metrics; not experiment quality, model output, or human evaluation",
        }
        encoded = (json.dumps(result, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
        if len(encoded) > MAX_OUTPUT_BYTES:
            raise InputError("metrics output exceeds 65536 bytes")
        output, fd = _new_output(args.output)
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        return 0
    except (InputError, OSError, UnicodeDecodeError, json.JSONDecodeError, OverflowError) as exc:
        print(f"ERROR fixture collector: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
