#!/usr/bin/env python3
"""Bind the local qualified app base and pure source inventory before build."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import re


def verify(source: Path, *, inventory_sha256: str, source_manifest_sha256: str,
           application_source_revision: str,
           base_image: str, base_platform_digest: str) -> dict:
    if not re.fullmatch(r"[0-9a-f]{64}", inventory_sha256):
        raise ValueError("build_inventory_sha256_invalid")
    if not re.fullmatch(r"[0-9a-f]{64}", source_manifest_sha256):
        raise ValueError("source_manifest_sha256_invalid")
    if not re.fullmatch(r"[0-9a-f]{40}", application_source_revision):
        raise ValueError("application_source_revision_invalid")
    if not re.fullmatch(r"[0-9a-f]{64}", base_platform_digest):
        raise ValueError("application_base_platform_digest_invalid")
    spec = importlib.util.spec_from_file_location("private_operator_build_operations",
                                                   source / "scripts/phase14/operations.py")
    if spec is None or spec.loader is None:
        raise ValueError("operations_import_spec_unavailable")
    manifest_path = source / "scripts/phase14/private_operator_source_manifest.json"
    if hashlib.sha256(manifest_path.read_bytes()).hexdigest() != source_manifest_sha256:
        raise ValueError("source_manifest_raw_hash_mismatch")
    operations = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(operations)
    result = operations.verify_private_operator_build_inventory(
        source, inventory_sha256,
        expected_application_source_revision=application_source_revision)
    if result.get("status") != "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED":
        raise ValueError("build_inventory_status_invalid")
    manifest = json.loads((source / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
    app = manifest["applicationBase"]
    index_digest = app["imageIndexDigest"]
    if not re.fullmatch(r"[0-9a-f]{64}", index_digest):
        raise ValueError("application_base_index_digest_invalid")
    if not isinstance(base_image, str) or any(ch.isspace() for ch in base_image):
        raise ValueError("application_base_reference_invalid")
    if not re.fullmatch(r"[A-Za-z0-9._:/-]+@sha256:[0-9a-f]{64}", base_image):
        raise ValueError("application_base_reference_must_be_digest_pinned")
    if base_image.rsplit("@sha256:", 1)[1] != index_digest:
        raise ValueError("application_base_index_digest_mismatch")
    if app["imagePlatformDigest"] != base_platform_digest:
        raise ValueError("application_base_platform_digest_mismatch")
    return {"status": "QUALIFIED_APPLICATION_BASE_AND_BUILD_INVENTORY_BOUND_NOT_OPERATOR_QUALIFIED",
            "applicationSourceRevision": application_source_revision,
            "applicationImageIndexDigest": index_digest,
            "applicationImagePlatformDigest": base_platform_digest,
            "inventorySha256": inventory_sha256,
            "sourceManifestSha256": source_manifest_sha256,
            "fileCount": result["fileCount"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument("--source-manifest-sha256", required=True)
    parser.add_argument("--application-source-revision", required=True)
    parser.add_argument("--base-image", required=True)
    parser.add_argument("--base-platform-digest", required=True)
    args = parser.parse_args(argv)
    result = verify(args.source, inventory_sha256=args.inventory_sha256,
                    source_manifest_sha256=args.source_manifest_sha256,
                    application_source_revision=args.application_source_revision,
                    base_image=args.base_image, base_platform_digest=args.base_platform_digest)
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
