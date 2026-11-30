#!/usr/bin/env python3
"""Bounded post-check verifier for Phase 2 test evidence.

This does not create or modify evidence.  Run it only after ``sbt check``.
It uses Git's NUL-delimited output so unusual Scala paths remain distinct.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from pathlib import Path


def git(root: Path, *args: str) -> bytes:
    result = subprocess.run(
        ["git", *args], cwd=root, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    return result.stdout


def changed_scala(root: Path) -> list[str]:
    names: list[str] = []
    commands = (
        ("diff", "--cached", "--name-only", "-z", "--no-renames", "--", "*.scala"),
        ("diff", "--name-only", "-z", "--no-renames", "--", "*.scala"),
        ("ls-files", "--others", "--exclude-standard", "-z", "--", "*.scala"),
    )
    for command in commands:
        names.extend(item.decode("utf-8", "surrogateescape") for item in git(root, *command).split(b"\0") if item)
    return list(dict.fromkeys(names))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", type=Path, default=Path("."))
    parser.add_argument("--marker", type=Path, default=Path(".claude/.last-test-run"))
    args = parser.parse_args()
    root = args.repo.resolve()
    marker = root / args.marker
    if not marker.is_file():
        raise SystemExit(f"missing marker: {marker}")
    try:
        evidence = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SystemExit(f"invalid marker JSON: {exc}") from exc
    deleted = evidence.get("deleted_digests") if isinstance(evidence, dict) else None
    if not isinstance(deleted, dict):
        raise SystemExit("marker lacks deleted_digests object")

    marker_mtime = marker.stat().st_mtime_ns
    for name in changed_scala(root):
        source = root / name
        if source.exists():
            if marker_mtime <= source.stat().st_mtime_ns:
                raise SystemExit(f"marker is not newer than changed source: {name!r}")
        else:
            digest = hashlib.sha256(git(root, "show", f"HEAD:{name}")).hexdigest()
            if deleted.get(name) != digest:
                raise SystemExit(f"deleted Scala path lacks exact digest evidence: {name!r}")
    print(f"marker valid; checked {len(changed_scala(root))} changed Scala path(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
