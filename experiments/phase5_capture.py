"""Immutable, provenance-first capture helper for the Phase 5 final run.

This module has two deliberately separate operations:

``freeze``
    Offline only. Hashes the compiled class tree/jar, source/config/prompt
    files, and input roots before a run is authorized. The manifest path must
    be new.

``capture``
    Runs one explicitly supplied argv with no shell, after writing a pre-run
    command record. Every capture gets a new directory and preserves raw
    stdout/stderr, start/end timestamps, exit status, argv, safe environment,
    and SHA-256/size records. Existing paths are never overwritten.

The script does not select a model, discover credentials, contact the audit
chat, or provide an authorization gate. The hub must authorize invocation of
these operations separately.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable


SENSITIVE_KEY = re.compile(r"(token|secret|password|passwd|credential|api[_-]?key|cookie|auth|private[_-]?key)", re.I)
SAFE_ENV_KEYS = {
    "JAVA_HOME", "COURSIER_CACHE", "SCALA_HOME", "SBT_OPTS", "JAVA_OPTS",
    "LANG", "LC_ALL", "TZ", "CI", "PATH",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def relative_or_absolute(path: Path, repo: Path) -> str:
    try:
        return path.resolve().relative_to(repo.resolve()).as_posix()
    except ValueError:
        return str(path.resolve())


def file_record(path: Path, repo: Path) -> dict:
    if not path.is_file():
        raise ValueError(f"expected a file: {path}")
    return {
        "path": relative_or_absolute(path, repo),
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
    }


def tree_record(path: Path, repo: Path) -> dict:
    path = path.resolve()
    if path.is_file():
        return {"kind": "file", **file_record(path, repo)}
    if not path.is_dir():
        raise ValueError(f"expected an existing file or directory: {path}")
    files = [file_record(item, repo) for item in sorted(path.rglob("*")) if item.is_file()]
    aggregate = hashlib.sha256()
    for item in files:
        aggregate.update(f"{item['path']}\0{item['bytes']}\0{item['sha256']}\n".encode())
    return {
        "kind": "directory",
        "path": relative_or_absolute(path, repo),
        "file_count": len(files),
        "aggregate_sha256": aggregate.hexdigest(),
        "files": files,
    }


def safe_environment(environment: dict[str, str]) -> dict:
    """Record useful pin values while never serializing secret-looking values."""
    safe = {}
    for key in sorted(environment):
        value = environment[key]
        if key not in SAFE_ENV_KEYS or SENSITIVE_KEY.search(key):
            safe[key] = "<redacted>"
        else:
            safe[key] = value
    return safe


def require_new(path: Path, label: str) -> None:
    if path.exists():
        raise SystemExit(f"refusing to overwrite existing {label}: {path}")


def write_new_json(path: Path, payload: dict) -> None:
    require_new(path, "manifest")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")


def parse_labeled_paths(values: Iterable[str], repo: Path) -> dict[str, dict]:
    records = {}
    for value in values:
        if "=" not in value:
            raise SystemExit(f"artifact must use label=path: {value}")
        label, raw_path = value.split("=", 1)
        if not label or label in records:
            raise SystemExit(f"duplicate or empty artifact label: {label!r}")
        records[label] = tree_record(Path(raw_path), repo)
    return records


def freeze(args: argparse.Namespace) -> None:
    repo = args.repo.resolve()
    if not repo.is_dir():
        raise SystemExit(f"repo is not a directory: {repo}")
    if args.run_id and (not args.run_id.startswith("run-") or not _is_uuid4(args.run_id[4:])):
        raise SystemExit("run-id must be run- followed by a UUIDv4")
    artifacts = parse_labeled_paths(args.artifact, repo)
    manifest = {
        "schema": "phase5-preexecution-freeze-v2",
        "status": "frozen-before-execution",
        "created_at_utc": utc_now(),
        "run_id": args.run_id,
        "requested_model": args.requested_model,
        "served_model_identity": "unverified",
        "policy_version": args.policy_version,
        "feature_version": args.feature_version,
        "limits": {"real_subscription_requests": args.max_requests},
        "runtime": {
            "java": args.java,
            "sbt_launch": args.sbt_launch,
            "global_base": args.global_base,
            "boot_directory": args.boot_directory,
            "ivy_home": args.ivy_home,
            "repository_config": args.repository_config,
            "classpath": args.classpath,
        },
        "artifacts": artifacts,
        "human_labels_included": False,
        "execution_authorized": False,
    }
    write_new_json(args.output.resolve(), manifest)
    print(json.dumps({"status": manifest["status"], "output": str(args.output.resolve())}, indent=2))


def _is_uuid4(value: str) -> bool:
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        return False
    return parsed.version == 4 and str(parsed) == value.lower()


def capture(args: argparse.Namespace) -> int:
    if not args.run_id.startswith("run-") or not _is_uuid4(args.run_id[4:]):
        raise SystemExit("run-id must be run- followed by a UUIDv4")
    run_dir = args.run_dir.resolve()
    require_new(run_dir, "capture directory")
    if not args.argv:
        raise SystemExit("capture requires a command after --")
    run_dir.mkdir(parents=True)
    output = run_dir / "stdout.raw"
    error = run_dir / "stderr.raw"
    command = {
        "schema": "phase5-capture-command-v2",
        "run_id": args.run_id,
        "started_at_utc": utc_now(),
        "argv": args.argv,
        "cwd": str(Path(args.cwd or os.getcwd()).resolve()),
        "environment": safe_environment(dict(os.environ)),
        "environment_keys": sorted(os.environ),
        "raw_stdout": output.name,
        "raw_stderr": error.name,
        "exit_record": "result.json",
    }
    with (run_dir / "command.json").open("x", encoding="utf-8", newline="\n") as handle:
        json.dump(command, handle, indent=2, sort_keys=True)
        handle.write("\n")
    started = utc_now()
    exit_code = None
    spawn_error = None
    try:
        with output.open("xb") as stdout, error.open("xb") as stderr:
            completed = subprocess.run(args.argv, cwd=args.cwd, env=os.environ.copy(), stdin=subprocess.DEVNULL,
                                       stdout=stdout, stderr=stderr, check=False)
            exit_code = completed.returncode
    except OSError as exc:
        spawn_error = f"{type(exc).__name__}: {exc}"
    ended = utc_now()
    result = {
        "schema": "phase5-capture-result-v2",
        "run_id": args.run_id,
        "started_at_utc": started,
        "ended_at_utc": ended,
        "exit_code": exit_code,
        "spawn_error": spawn_error,
        "argv": args.argv,
        "stdout": {"path": output.name, "bytes": output.stat().st_size, "sha256": sha256_file(output)},
        "stderr": {"path": error.name, "bytes": error.stat().st_size, "sha256": sha256_file(error)},
    }
    with (run_dir / "result.json").open("x", encoding="utf-8", newline="\n") as handle:
        json.dump(result, handle, indent=2, sort_keys=True)
        handle.write("\n")
    return exit_code if exit_code is not None else 127


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    sub = root.add_subparsers(required=True)
    f = sub.add_parser("freeze", help="hash pre-execution inputs; never runs a command")
    f.add_argument("--repo", type=Path, required=True)
    f.add_argument("--output", type=Path, required=True)
    f.add_argument("--artifact", action="append", default=[], help="label=existing file or directory; repeatable")
    f.add_argument("--run-id")
    f.add_argument("--requested-model", default="gpt-5.6-luna")
    f.add_argument("--policy-version", required=True)
    f.add_argument("--feature-version", required=True)
    f.add_argument("--max-requests", type=int, default=3)
    for name in ("java", "sbt-launch", "global-base", "boot-directory", "ivy-home", "repository-config", "classpath"):
        f.add_argument(f"--{name}")
    f.set_defaults(func=freeze)
    c = sub.add_parser("capture", help="execute one explicitly authorized argv into a new capture directory")
    c.add_argument("--run-dir", type=Path, required=True)
    c.add_argument("--run-id", required=True)
    c.add_argument("--cwd", type=Path)
    c.add_argument("argv", nargs=argparse.REMAINDER, help="command argv after --")
    c.set_defaults(func=capture)
    return root


if __name__ == "__main__":
    parsed = parser().parse_args()
    if getattr(parsed, "argv", None) and parsed.argv[0] == "--":
        parsed.argv = parsed.argv[1:]
    sys.exit(parsed.func(parsed))
