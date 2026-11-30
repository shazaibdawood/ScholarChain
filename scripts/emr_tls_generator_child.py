#!/usr/bin/env python3
"""Offline crypto child. Stdout is one bounded binary frame; stderr is generic."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import struct
from io import BytesIO
import zipfile
import sys

IMAGE = "sha256:3fd55575990da8429f2d9f724f80b422419e4f3596274eaaf4c42b91b8db2434"
MAX_BUNDLE = 2 * 1024 * 1024
MAX_FRAME = 4 * 1024 * 1024


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def generate(generator_path: Path, expected_generator_sha: str, expected_child_sha: str,
             validity_days: int) -> bytes:
    generator_raw = generator_path.read_bytes()
    child_raw = Path(__file__).read_bytes()
    if sha256(generator_raw) != expected_generator_sha or sha256(child_raw) != expected_child_sha:
        raise ValueError("source binding mismatch")
    spec = importlib.util.spec_from_file_location("reviewed_emr_tls_generator", generator_path)
    if spec is None or spec.loader is None:
        raise ValueError("source load failed")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    bundle, metadata = module.generate_pem_zip(validity_days)
    if not isinstance(bundle, bytes) or not 0 < len(bundle) <= MAX_BUNDLE:
        raise ValueError("bundle bounds failed")
    if (metadata.get("requiredCryptoRuntimeImage") != IMAGE
            or metadata.get("cryptoVersion") != "46.0.5"
            or metadata.get("hostnamePattern") != "*.us-east-2.compute.internal"
            or metadata.get("subjectAlternativeNames") != ["*.us-east-2.compute.internal"]):
        raise ValueError("runtime or certificate metadata mismatch")
    if metadata.get("bundleSha256") != sha256(bundle) or metadata.get("bundleBytes") != len(bundle):
        raise ValueError("generated bundle metadata mismatch")
    with zipfile.ZipFile(BytesIO(bundle), "r") as archive:
        metadata["zipEntries"] = sorted(archive.namelist())
    encoded = json.dumps(metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    frame = struct.pack("!I", len(encoded)) + encoded + bundle
    if len(frame) > MAX_FRAME:
        raise ValueError("frame bound exceeded")
    return frame


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--generator", type=Path, required=True)
    parser.add_argument("--generator-sha256", required=True)
    parser.add_argument("--child-sha256", required=True)
    parser.add_argument("--validity-days", type=int, required=True)
    args = parser.parse_args()
    try:
        output = generate(args.generator, args.generator_sha256, args.child_sha256, args.validity_days)
        sys.stdout.buffer.write(output)
        sys.stdout.buffer.flush()
        return 0
    except Exception:
        # Never emit exception text or PEM bytes to diagnostic output.
        sys.stderr.write("offline certificate generation refused\n")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
