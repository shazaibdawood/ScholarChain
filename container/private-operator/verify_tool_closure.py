#!/usr/bin/env python3
"""Verify an exact staged Linux tool closure; does not run the tools."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess

MAX_FILES = 20_000
MAX_TOTAL_BYTES = 1_073_741_824
MAX_FILE_BYTES = 268_435_456
MAX_MANIFEST_BYTES = 8 * 1_048_576


class ClosureError(ValueError):
    pass


def _rel(value: object) -> str:
    if type(value) is not str or not value or "\\" in value or "\x00" in value:
        raise ClosureError("tool_path_invalid")
    path = PurePosixPath(value)
    if path.is_absolute() or path.as_posix() != value or any(part in ("", ".", "..") for part in path.parts):
        raise ClosureError("tool_path_escape")
    return path.as_posix()


def _sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _verify_entrypoint(path: Path) -> str:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or not (info.st_mode & stat.S_IXUSR):
        raise ClosureError("tool_entrypoint_not_executable_regular_file")
    with path.open("rb") as stream:
        header = stream.read(64)
    if header.startswith(b"\x7fELF"):
        if len(header) < 20 or header[4] != 2 or header[5] != 1 or int.from_bytes(header[18:20], "little") != 62:
            raise ClosureError("tool_entrypoint_not_linux_x86_64_elf")
        return "ELF64_LINUX_X86_64"
    first = header.splitlines()[0] if header else b""
    if first.startswith(b"#!") and len(first) <= 127:
        return "EXECUTABLE_SCRIPT_INTERPRETER_REQUIRES_IMAGE_PROBE"
    raise ClosureError("tool_entrypoint_format_unrecognized")


def verify(root: Path, manifest_path: Path, expected_sha256: str,
           aws_cli_sha256: str, git_sha256: str) -> dict:
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256 or ""):
        raise ClosureError("tool_closure_sha256_required")
    if not re.fullmatch(r"[0-9a-f]{64}", aws_cli_sha256 or "") or not re.fullmatch(r"[0-9a-f]{64}", git_sha256 or ""):
        raise ClosureError("tool_executable_sha256_required")
    manifest_info = manifest_path.lstat()
    if not stat.S_ISREG(manifest_info.st_mode) or manifest_info.st_size > MAX_MANIFEST_BYTES:
        raise ClosureError("tool_closure_manifest_type_or_size_invalid")
    raw = manifest_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ClosureError("tool_closure_manifest_hash_mismatch")
    manifest = json.loads(raw)
    if type(manifest) is not dict or set(manifest) != {"schema", "platform", "tools"}:
        raise ClosureError("tool_closure_manifest_shape_invalid")
    if manifest["schema"] != "scholarchain.operator-tool-closure.v1" or manifest["platform"] != "linux-x86_64":
        raise ClosureError("tool_closure_platform_invalid")
    if type(manifest["tools"]) is not list or not manifest["tools"]:
        raise ClosureError("tool_closure_tools_invalid")
    root = root.resolve(strict=True)
    all_paths: set[str] = set()
    total_bytes = 0
    verified_tools = []
    names = set()
    for tool in manifest["tools"]:
        if type(tool) is not dict or set(tool) != {"name", "root", "entrypoint", "files"}:
            raise ClosureError("tool_closure_tool_shape_invalid")
        if tool["name"] not in ("aws-cli", "git") or tool["name"] in names:
            raise ClosureError("tool_closure_tool_name_invalid")
        names.add(tool["name"])
        tool_root_rel = _rel(tool["root"])
        entry_rel = _rel(tool["entrypoint"])
        if type(tool["files"]) is not list or not 1 <= len(tool["files"]) <= MAX_FILES:
            raise ClosureError("tool_closure_file_count_invalid")
        expected: set[str] = set()
        for row in tool["files"]:
            if type(row) is not dict or row.get("kind") not in ("file", "symlink"):
                raise ClosureError("tool_closure_file_row_invalid")
            if row["kind"] == "file":
                if set(row) != {"path", "kind", "sha256", "mode"} or not re.fullmatch(r"[0-9a-f]{64}", str(row["sha256"])):
                    raise ClosureError("tool_closure_regular_row_invalid")
                if type(row["mode"]) is not int or row["mode"] & ~0o777:
                    raise ClosureError("tool_closure_mode_invalid")
            elif set(row) != {"path", "kind", "target"}:
                raise ClosureError("tool_closure_symlink_row_invalid")
            rel = _rel(row["path"])
            if rel in expected or rel in all_paths:
                raise ClosureError("tool_closure_duplicate_path")
            expected.add(rel)
        tool_root = root / tool_root_rel
        if tool_root.is_symlink() or not tool_root.is_dir():
            raise ClosureError("tool_closure_root_not_directory")
        actual: set[str] = set()
        for current, dirs, files in os.walk(tool_root, followlinks=False):
            current_path = Path(current)
            for dirname in list(dirs):
                child = current_path / dirname
                if child.is_symlink():
                    dirs.remove(dirname)
                    actual.add(child.relative_to(tool_root).as_posix())
            for filename in files:
                actual.add((current_path / filename).relative_to(tool_root).as_posix())
        if actual != expected:
            raise ClosureError("tool_closure_file_set_mismatch")
        for row in tool["files"]:
            rel = row["path"]
            full = root.joinpath(*PurePosixPath(tool_root_rel, rel).parts)
            try:
                info = full.lstat()
            except OSError as exc:
                raise ClosureError("tool_closure_path_missing") from exc
            if row["kind"] == "file":
                if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_FILE_BYTES:
                    raise ClosureError("tool_closure_regular_file_type_or_size_invalid")
                if stat.S_IMODE(info.st_mode) != row["mode"] or _sha(full) != row["sha256"]:
                    raise ClosureError("tool_closure_regular_file_binding_mismatch")
                total_bytes += info.st_size
            else:
                if not stat.S_ISLNK(info.st_mode) or os.readlink(full) != row["target"]:
                    raise ClosureError("tool_closure_symlink_binding_mismatch")
                resolved = full.resolve(strict=True)
                if not resolved.is_relative_to((root / tool_root_rel).resolve(strict=True)) or not resolved.is_file():
                    raise ClosureError("tool_closure_symlink_escape")
            if total_bytes > MAX_TOTAL_BYTES:
                raise ClosureError("tool_closure_total_bytes_exceeded")
        if entry_rel not in expected:
            raise ClosureError("tool_entrypoint_not_in_manifest")
        entry_path = root.joinpath(*PurePosixPath(tool_root_rel, entry_rel).parts)
        if not stat.S_ISREG(entry_path.lstat().st_mode):
            raise ClosureError("tool_entrypoint_must_be_regular_file")
        expected_executable_hash = aws_cli_sha256 if tool["name"] == "aws-cli" else git_sha256
        entry_row = next(row for row in tool["files"] if row["path"] == entry_rel)
        if entry_row["kind"] != "file" or entry_row["sha256"] != expected_executable_hash:
            raise ClosureError("tool_executable_hash_binding_mismatch")
        entry_format = _verify_entrypoint(entry_path)
        all_paths |= {f"{tool_root_rel}/{p}" for p in expected}
        verified_tools.append({"name": tool["name"], "fileCount": len(expected), "entrypointFormat": entry_format})
    if names != {"aws-cli", "git"}:
        raise ClosureError("both_required_tools_must_be_bound")
    return {"status": "TOOL_CLOSURES_VERIFIED_NOT_RUNTIME_QUALIFIED", "platform": manifest["platform"],
            "manifestSha256": expected_sha256, "tools": verified_tools, "totalBytes": total_bytes}


def probe_versions(root: Path, manifest_path: Path, expected_sha256: str,
                   aws_cli_sha256: str, git_sha256: str) -> dict:
    verify(root, manifest_path, expected_sha256, aws_cli_sha256, git_sha256)
    manifest = json.loads(manifest_path.read_bytes())
    output = {}
    clean_env = {"PATH": "/usr/bin:/bin", "HOME": "/tmp", "TMPDIR": "/tmp", "LANG": "C",
                 "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_OPTIONAL_LOCKS": "0",
                 "GIT_TERMINAL_PROMPT": "0", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
                 "AWS_CONFIG_FILE": "/dev/null", "AWS_EC2_METADATA_DISABLED": "true"}
    for tool in manifest["tools"]:
        exe = (root / tool["root"] / tool["entrypoint"]).resolve(strict=True)
        try:
            result = subprocess.run([str(exe), "--version"], stdin=subprocess.DEVNULL,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    check=False, timeout=10, env=clean_env, cwd="/tmp")
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ClosureError("tool_version_probe_failed") from exc
        if result.returncode or not result.stdout or len(result.stdout) > 4096:
            raise ClosureError("tool_version_probe_failed")
        try:
            version = result.stdout.decode("utf-8").strip()
        except UnicodeError as exc:
            raise ClosureError("tool_version_output_not_utf8") from exc
        if "\n" in version or "\r" in version:
            raise ClosureError("tool_version_output_shape_invalid")
        output[tool["name"]] = version
    return {"status": "OFFLINE_TOOL_VERSION_PROBES_PASS_NOT_IMAGE_QUALIFIED", "versions": output}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--aws-cli-sha256", required=True)
    parser.add_argument("--git-sha256", required=True)
    parser.add_argument("--probe-versions", action="store_true")
    args = parser.parse_args(argv)
    method = probe_versions if args.probe_versions else verify
    result = method(args.root, args.manifest, args.sha256, args.aws_cli_sha256, args.git_sha256)
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
