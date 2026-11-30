#!/usr/bin/env python3
"""Create an isolated, sparse Git context from one accepted local commit.

The script never downloads data and accepts only a local source directory.  It
is a candidate build helper, not a project deployment command.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import subprocess
import tempfile

MAX_CONTEXT_FILES = 32
MAX_CONTEXT_FILE_BYTES = 2_097_152
MAX_CONTEXT_TOTAL_BYTES = 12 * 1_048_576
MAX_GIT_METADATA_BYTES = 512 * 1024 * 1024
MANIFEST_PATH = "scripts/phase14/private_operator_source_manifest.json"


class ContextError(ValueError):
    pass


def _git_env() -> dict[str, str]:
    env = {key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "LANG") if key in os.environ}
    env.update({"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
                "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0"})
    return env


def _git(executable: str, root: Path, *args: str, timeout: int = 30) -> str:
    env = _git_env()
    result = subprocess.run([executable, "-C", str(root), *args], stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
                            timeout=timeout, env=env, cwd=str(root))
    if result.returncode:
        raise ContextError("git_command_failed:" + args[0])
    try:
        return result.stdout.decode("utf-8").strip()
    except UnicodeError as exc:
        raise ContextError("git_output_not_utf8") from exc


def _git_bytes(executable: str, root: Path, content: bytes, *args: str, timeout: int = 30) -> str:
    result = subprocess.run([executable, "-C", str(root), *args], input=content,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
                            timeout=timeout, env=_git_env(), cwd=str(root))
    if result.returncode:
        raise ContextError("git_canonical_hash_failed")
    try:
        return result.stdout.decode("ascii").strip()
    except UnicodeError as exc:
        raise ContextError("git_hash_output_invalid") from exc


def _verify_approved_postimage(path: str, raw: bytes, approved_sha256: str,
                               canonical_blob: str, expected_blob: str) -> None:
    if hashlib.sha256(raw).hexdigest() != approved_sha256:
        raise ContextError("approved_raw_source_hash_mismatch")
    if canonical_blob != expected_blob:
        raise ContextError("approved_raw_source_not_canonical_git_blob")


def _safe_path(value: object) -> str:
    if type(value) is not str or not value or "\\" in value or "\x00" in value:
        raise ContextError("inventory_path_invalid")
    path = PurePosixPath(value)
    if path.is_absolute() or path.as_posix() != value or any(part in ("", ".", "..") for part in path.parts):
        raise ContextError("inventory_path_escapes_context")
    return path.as_posix()


def _load_build_inventory(source: Path, expected_sha256: str, app_revision: str) -> tuple[list[str], dict[str, str]]:
    operations = source / "scripts" / "phase14" / "operations.py"
    if not operations.is_file() or operations.is_symlink():
        raise ContextError("accepted_operations_source_missing_or_not_regular")
    spec = importlib.util.spec_from_file_location("private_operator_build_operations", operations)
    if spec is None or spec.loader is None:
        raise ContextError("operations_import_spec_unavailable")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    verified = module.verify_private_operator_build_inventory(
        source, expected_sha256, expected_application_source_revision=app_revision)
    if (type(verified) is not dict or verified.get("status") != "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED"
            or verified.get("fileCount") != 10):
        raise ContextError("build_inventory_result_unexpected")
    manifest = json.loads((source / MANIFEST_PATH).read_text("utf-8"))
    paths = [_safe_path(row["path"]) for row in manifest["files"]]
    if len(paths) != 10 or len(set(paths)) != 10:
        raise ContextError("build_inventory_file_set_invalid")
    if MANIFEST_PATH in paths:
        raise ContextError("build_inventory_manifest_self_reference")
    raw_hashes = {}
    for row in manifest["files"]:
        digest = row.get("sha256")
        if type(digest) is not str or len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
            raise ContextError("build_inventory_raw_hash_invalid")
        raw_hashes[_safe_path(row["path"])] = digest
    manifest_file = source / MANIFEST_PATH
    if not manifest_file.is_file() or manifest_file.is_symlink():
        raise ContextError("accepted_inventory_manifest_missing_or_not_regular")
    raw_hashes[MANIFEST_PATH] = hashlib.sha256(manifest_file.read_bytes()).hexdigest()
    return sorted(paths + [MANIFEST_PATH]), raw_hashes


def _check_no_alternates(source: Path) -> None:
    alternates = source / ".git" / "objects" / "info" / "alternates"
    if alternates.exists() or alternates.is_symlink():
        raise ContextError("git_object_alternates_forbidden")


def _remove_private_staging(staging: Path) -> None:
    # Git pack/index files can be read-only on Windows. Make only files in the
    # exact helper-created temp tree removable; never traverse a caller path.
    if not staging.exists():
        return
    for item in staging.rglob("*"):
        if item.is_file() and not item.is_symlink():
            try:
                item.chmod(item.stat().st_mode | stat.S_IWUSR)
            except OSError:
                pass
    shutil.rmtree(staging)


def _accepted_source_file(source: Path, relative: str) -> Path:
    current = source
    for part in PurePosixPath(relative).parts:
        current = current / part
        if current.is_symlink():
            raise ContextError("approved_source_symlink_forbidden")
    try:
        resolved = current.resolve(strict=True)
        resolved.relative_to(source)
    except (OSError, ValueError):
        raise ContextError("approved_source_path_outside_checkout") from None
    if not resolved.is_file():
        raise ContextError("approved_source_not_regular")
    return resolved


def _git_files(source: Path, executable: str) -> set[str]:
    result = subprocess.run([executable, "-C", str(source), "ls-files", "-z"], stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
                            env=_git_env(), cwd=str(source), timeout=30)
    if result.returncode:
        raise ContextError("git_ls_files_failed")
    try:
        return {item.decode("utf-8") for item in result.stdout.split(b"\0") if item}
    except UnicodeError as exc:
        raise ContextError("tracked_path_not_utf8") from exc


def materialize(source_root: Path, destination: Path, *, commit: str, tree: str,
                approved_paths: list[str], approved_raw_sha256: dict[str, str] | None = None,
                git_executable: str = "git") -> dict:
    source = source_root.resolve(strict=True)
    dest = destination.absolute()
    if dest.exists() or dest.is_symlink():
        raise ContextError("destination_must_not_exist")
    if len(approved_paths) > MAX_CONTEXT_FILES or len(set(approved_paths)) != len(approved_paths):
        raise ContextError("approved_context_file_count_invalid")
    paths = sorted(_safe_path(path) for path in approved_paths)
    if approved_raw_sha256 is None or set(approved_raw_sha256) != set(paths):
        raise ContextError("approved_raw_hash_inventory_mismatch")
    for digest in approved_raw_sha256.values():
        if type(digest) is not str or len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
            raise ContextError("approved_raw_hash_invalid")
    if _git(git_executable, source, "rev-parse", "--verify", "HEAD") != commit:
        raise ContextError("source_commit_mismatch")
    if _git(git_executable, source, "rev-parse", "HEAD^{tree}") != tree:
        raise ContextError("source_tree_mismatch")
    if _git(git_executable, source, "-c", "core.autocrlf=input", "status", "--porcelain", "--untracked-files=normal"):
        raise ContextError("accepted_source_checkout_not_clean")
    tracked = _git_files(source, git_executable)
    if not set(paths).issubset(tracked):
        raise ContextError("approved_path_not_tracked")

    dest.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix="operator-context-", dir=dest.parent))
    clone = staging / "source"
    try:
        env = _git_env()
        result = subprocess.run([git_executable, "clone", "--no-local", "--no-hardlinks", "--depth=1", "--no-tags", "--no-checkout",
                                 "--", str(source), str(clone)], stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
                               timeout=120, env=env, cwd=str(staging))
        if result.returncode:
            raise ContextError("standalone_local_clone_failed")
        _git(git_executable, clone, "config", "core.autocrlf", "input")
        if _git(git_executable, clone, "rev-parse", "--verify", "HEAD") != commit:
            raise ContextError("clone_commit_mismatch")
        _git(git_executable, clone, "checkout", "--force", commit)
        _git(git_executable, clone, "sparse-checkout", "init", "--no-cone")
        _git(git_executable, clone, "sparse-checkout", "set", "--no-cone", *["/" + path for path in paths])
        # Remove only clone-created origin metadata, which otherwise records a
        # host path and enables an unnecessary remote fallback.
        _git(git_executable, clone, "remote", "remove", "origin")
        _check_no_alternates(clone)
        if _git(git_executable, clone, "rev-parse", "HEAD^{tree}") != tree:
            raise ContextError("clone_tree_mismatch")
        if _git(git_executable, clone, "status", "--porcelain", "--untracked-files=normal"):
            raise ContextError("sparse_source_checkout_not_clean")
        actual_files = _git_files(clone, git_executable)
        # ls-files includes skip-worktree entries. Inspect materialized regular
        # files separately so excluded tracked paths and ignored canaries cannot
        # enter the Docker context.
        materialized = set()
        for path in clone.rglob("*"):
            if ".git" in path.relative_to(clone).parts:
                continue
            if path.is_symlink():
                raise ContextError("source_symlink_forbidden")
            if path.is_file():
                materialized.add(path.relative_to(clone).as_posix())
        if materialized != set(paths) or not set(paths).issubset(actual_files):
            raise ContextError("materialized_source_file_set_mismatch")
        if _git(git_executable, clone, "write-tree") != tree:
            raise ContextError("clone_index_tree_mismatch_before_overlay")
        # Export only finite inventoried raw postimages. Git's normal clean
        # filter must map each approved raw file to its committed blob.
        approved_total_bytes = 0
        canonical_blobs = {}
        for path in paths:
            original = _accepted_source_file(source, path)
            size = original.stat().st_size
            if size > MAX_CONTEXT_FILE_BYTES:
                raise ContextError("context_source_file_byte_cap_exceeded")
            approved_total_bytes += size
            if approved_total_bytes > MAX_CONTEXT_TOTAL_BYTES:
                raise ContextError("context_source_total_byte_cap_exceeded")
            raw = original.read_bytes()
            blob = _git(git_executable, clone, "rev-parse", "HEAD:" + path)
            canonical = _git_bytes(git_executable, clone, raw, "hash-object", "--path=" + path, "--stdin")
            _verify_approved_postimage(path, raw, approved_raw_sha256[path], canonical, blob)
            canonical_blobs[path] = blob
            target = clone.joinpath(*PurePosixPath(path).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(raw)
        # Stage only into this disposable clone's private index, then prove the
        # index tree is byte-for-byte the original committed tree. This records
        # Git's normal clean-filter stat/content result; it is not a project
        # source/index write or a skip-worktree/assume-unchanged mask.
        _git(git_executable, clone, "add", "--", *paths)
        if _git(git_executable, clone, "write-tree") != tree:
            raise ContextError("approved_raw_postimage_changes_git_tree")
        if _git(git_executable, clone, "status", "--porcelain", "--untracked-files=normal"):
            raise ContextError("raw_postimage_checkout_not_clean")
        total_source_bytes = 0
        for path in paths:
            source_file = clone.joinpath(*PurePosixPath(path).parts)
            size = source_file.stat().st_size
            if size > MAX_CONTEXT_FILE_BYTES:
                raise ContextError("context_source_file_byte_cap_exceeded")
            total_source_bytes += size
            if total_source_bytes > MAX_CONTEXT_TOTAL_BYTES:
                raise ContextError("context_source_total_byte_cap_exceeded")
            raw = source_file.read_bytes()
            blob = _git(git_executable, clone, "rev-parse", "HEAD:" + path)
            canonical = _git_bytes(git_executable, clone, raw, "hash-object", "--path=" + path, "--stdin")
            if hashlib.sha256(raw).hexdigest() != approved_raw_sha256[path]:
                raise ContextError("materialized_raw_source_hash_mismatch")
            if canonical != blob:
                raise ContextError("materialized_source_not_canonical_git_blob")
        metadata_bytes = sum(p.stat().st_size for p in (clone / ".git").rglob("*") if p.is_file())
        if metadata_bytes > MAX_GIT_METADATA_BYTES:
            raise ContextError("git_metadata_byte_cap_exceeded")
        os.replace(clone, dest)
        return {"sourceCommit": commit, "sourceTree": tree, "materializedPaths": paths,
                "sourceBytes": total_source_bytes, "gitMetadataBytes": metadata_bytes, "gitHistoryDepth": 1,
                "rawSha256": approved_raw_sha256, "canonicalGitBlobIds": canonical_blobs,
                "contextIndexTree": tree, "gitObjectAlternates": False,
                "trackedCommitFiles": len(actual_files), "status": "LOCAL_CONTEXT_MATERIALIZED_NOT_IMAGE_QUALIFIED"}
    finally:
        if staging.exists():
            _remove_private_staging(staging)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--tree", required=True)
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument("--application-source-revision", required=True)
    parser.add_argument("--git-executable", default="git")
    args = parser.parse_args(argv)
    paths, raw_hashes = _load_build_inventory(args.source.resolve(strict=True), args.inventory_sha256,
                                             args.application_source_revision)
    result = materialize(args.source, args.destination, commit=args.commit, tree=args.tree,
                         approved_paths=paths, approved_raw_sha256=raw_hashes,
                         git_executable=args.git_executable)
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
