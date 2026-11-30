"""Freeze bounded Phase 5 experiment inputs without invoking the resolver.

This preparation tool only reads the explicitly listed Phase 4 artifact roots and
writes a manifest containing per-file SHA-256 digests. It does not run SBT,
contact a model, read labels, or modify the source artifacts.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path


def digest_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def freeze_root(root: Path, repo: Path) -> dict:
    files = []
    for path in sorted(p for p in root.rglob("*") if p.is_file() and not p.name.endswith(".crc")):
        files.append({
            "path": path.relative_to(repo).as_posix(),
            "bytes": path.stat().st_size,
            "sha256": digest_file(path),
        })
    aggregate = hashlib.sha256()
    for item in files:
        aggregate.update(f"{item['path']}\0{item['bytes']}\0{item['sha256']}\n".encode())
    return {"root": root.relative_to(repo).as_posix(), "file_count": len(files),
            "aggregate_sha256": aggregate.hexdigest(), "files": files}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("roots", nargs="+", type=Path)
    args = parser.parse_args()
    repo = args.repo.resolve()
    roots = [p.resolve() for p in args.roots]
    for root in roots:
        if not root.is_dir() or repo not in root.parents:
            raise SystemExit(f"input root must be an existing directory below repo: {root}")
    manifest = {
        "schema": "phase5-experiment-freeze-v1",
        "status": "prepared-only-no-resolver-run",
        "accepted_phase4_commit": "a39f6b3a3db02bbe01fb49647442262f8a5c5cc6",
        "policy_version": "phase5-provisional-v1",
        "feature_version": "phase5-features-v1",
        "requested_model": "gpt-5.6-luna",
        "runtime_model_identity": "unverified",
        "resolver_interface": "LocalResolverCli --input <artifact-dir> --output <raw-json> --run-id <uuid>",
        "budgets": {"max_bytes": 67108864, "max_records": 100000,
                    "max_adjudication_cases": 100, "max_retries": 2,
                    "max_real_ambiguous_requests": 3},
        "inputs": [freeze_root(root, repo) for root in roots],
        "human_labels": {"available": False, "evaluation_metrics": "blocked-until-at-least-200-genuine-labels"},
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
