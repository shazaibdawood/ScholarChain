"""Dependency-free bounded HTTP, hashing, and atomic promotion primitives."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import BinaryIO


MAX_REQUEST_BYTES = 16 * 1024
MAX_TOTAL_BYTES = 1024 * 1024
MAX_RECORDS = 4
REQUEST_TIMEOUT = 20
TOTAL_TIMEOUT = 90
RATE_DELAY_SECONDS = 2.0


class AcquisitionError(RuntimeError):
    pass


def read_bounded(response, *, started: float, max_bytes: int = MAX_REQUEST_BYTES,
                 expected_status: int = 200, require_content_length: bool = False) -> bytes:
    """Read with a hard streaming cap; Content-Length is optional for small APIs."""
    status = getattr(response, "status", None)
    if status != expected_status:
        raise AcquisitionError(f"source returned HTTP {status}; no sample promoted")
    raw_length = response.headers.get("Content-Length")
    declared = None
    if raw_length is not None:
        try:
            declared = int(raw_length)
        except (TypeError, ValueError) as exc:
            raise AcquisitionError("invalid Content-Length; no sample promoted") from exc
        if declared < 0 or declared > max_bytes:
            raise AcquisitionError(f"declared response size {declared} exceeds {max_bytes}")
    elif require_content_length:
        raise AcquisitionError("source omitted Content-Length; no sample promoted")
    chunks: list[bytes] = []
    total = 0
    while True:
        if time.monotonic() - started > REQUEST_TIMEOUT:
            raise AcquisitionError("request time limit exceeded; no sample promoted")
        chunk = response.read(min(8192, max_bytes - total + 1))
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise AcquisitionError("response exceeded byte limit; no sample promoted")
        chunks.append(chunk)
    if declared is not None and total != declared:
        raise AcquisitionError(f"short response: declared {declared}, read {total}")
    return b"".join(chunks)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
    except Exception:
        try:
            os.unlink(name)
        except FileNotFoundError:
            pass
        raise


def write_json(path: Path, value: object) -> None:
    atomic_write(path, (json.dumps(value, indent=2, sort_keys=True) + "\n").encode("utf-8"))


def publish_bundle(output: Path, dataset: str, sample: bytes, descriptor: object, *, writer=atomic_write) -> tuple[Path, Path]:
    """Publish a sample and descriptor as one immutable local generation.

    The current pointer is the only mutable publication record.  A failed
    write leaves the previous pointer and generation untouched.
    """
    output.mkdir(parents=True, exist_ok=True)
    generations = output / ".generations" / dataset
    generations.mkdir(parents=True, exist_ok=True)
    generation = str(getattr(descriptor, "get", lambda *_: None)("runId") or "generation")
    staging = generations / f".staging-{generation}"
    final = generations / generation
    if staging.exists() or final.exists():
        raise AcquisitionError(f"generation already exists: {generation}")
    staging.mkdir()
    sample_path = staging / f"{dataset}.metadata"
    descriptor_path = staging / f"{dataset}.metadata.provenance.json"
    try:
        writer(sample_path, sample)
        writer(descriptor_path, (json.dumps(descriptor, indent=2, sort_keys=True) + "\n").encode("utf-8"))
        # The directory becomes immutable before it is made current.
        os.replace(staging, final)
        pointer = {
            "schema_version": "dataset-publication-v1",
            "dataset": dataset,
            "generation": generation,
            "sample": str(final.relative_to(output)).replace("\\", "/") + f"/{dataset}.metadata",
            "descriptor": str(final.relative_to(output)).replace("\\", "/") + f"/{dataset}.metadata.provenance.json",
        }
        pointer_path = output / f"{dataset}.current.json"
        write_json(pointer_path, pointer)
    except Exception:
        if staging.exists():
            import shutil
            shutil.rmtree(staging, ignore_errors=True)
        raise
    return output / pointer["sample"], output / pointer["descriptor"]


def current_bundle(output: Path, dataset: str) -> tuple[Path, Path] | None:
    """Resolve the atomically published generation, if one exists."""
    pointer = output / f"{dataset}.current.json"
    if not pointer.is_file():
        return None
    try:
        value = json.loads(pointer.read_text(encoding="utf-8"))
        if value.get("schema_version") != "dataset-publication-v1" or value.get("dataset") != dataset:
            return None
        sample = (output / value["sample"]).resolve()
        descriptor = (output / value["descriptor"]).resolve()
        sample.relative_to(output.resolve()); descriptor.relative_to(output.resolve())
        if not sample.is_file() or not descriptor.is_file():
            return None
        return sample, descriptor
    except (OSError, KeyError, TypeError, ValueError):
        return None
