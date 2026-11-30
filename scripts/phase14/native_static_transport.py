#!/usr/bin/env python3
"""Closed Phase 15 transport entrypoint; workload code remains pinned to H4."""
from __future__ import annotations

import importlib.util
import argparse
import hashlib
import json
import re
import stat
import sys
from pathlib import Path


COMPONENT_ROOT = Path(r"C:\Users\shaza\.codex\worktrees\phase15-cf-listtasks-successor\s6lc261114")
WORKLOAD_ROOT = Path(r"C:\Users\shaza\.codex\worktrees\emr-role-input-repair\s6lc261114")
WORKLOAD_RUNNER_RELATIVE = Path("experiments/phase15/live_runner.py")
COMPONENT_OPERATIONS_RELATIVE = Path("scripts/phase14/operations.py")
COMPONENT_BOUNDED_COMMAND_RELATIVE = Path("scripts/phase12/bounded-command.py")
COMPONENT_ENTRY_RELATIVE = Path("scripts/phase14/native_static_transport.py")
COMPONENT_SCHEMA = "scholarchain.phase15-native-static-transport.v1"
COMPONENT_KIND = "WINDOWS_STATIC_ENV_REPAIR_V1"
COMPONENT_BASELINE_COMMIT = "c46dabb637bedce02d2326aadcfeef23125f32e7"
WORKLOAD_TREE = "38aa364dd1051750b73c025f551090c2455eabc7"
WORKLOAD_RUNNER_SHA256 = "6a8fe7f2b1bd5fac1f1761df85edac1e9ca1f582309ec44c92ea23dbf01e082a"
BOUNDED_COMMAND_SHA256 = "e17acdab8d4e86d5b1a51f92603b55279e5d7927c0e1f1409df32556f08ef271"
MAX_GATE_BYTES = 1_048_576


def _load_exact_module(name: str, path: Path, expected_sha256: str):
    resolved = path.resolve(strict=True)
    if resolved != path or not path.is_file() or path.is_symlink():
        raise RuntimeError("pinned source module path is unavailable")
    if hashlib.sha256(path.read_bytes()).hexdigest() != expected_sha256:
        raise RuntimeError("pinned source module digest mismatch")
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError("pinned source module loader is unavailable")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    if Path(module.__file__).resolve(strict=True) != path:
        raise RuntimeError("loaded module path differs from its pinned path")
    return module


def _reject_reparse_ancestors(path: Path) -> None:
    for current in (path, *path.parents):
        info = current.lstat()
        if current.is_symlink() or bool(getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)):
            raise RuntimeError("pinned root or module contains a reparse point")


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _read_regular_json(path: Path) -> tuple[dict, bytes]:
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or path.is_symlink() or
            info.st_size > MAX_GATE_BYTES or
            bool(getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))):
        raise RuntimeError("request or approval file is not a bounded regular file")
    raw = path.read_bytes()
    if len(raw) > MAX_GATE_BYTES:
        raise RuntimeError("request or approval file exceeds size bound")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs,
                       parse_constant=lambda _value: (_ for _ in ()).throw(ValueError("invalid JSON number")))
    if type(value) is not dict:
        raise RuntimeError("request or approval is not an object")
    return value, raw


def _preflight(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--request", required=True)
    parser.add_argument("--approval", required=True)
    parser.add_argument("--approval-sha256", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[0-9a-f]{64}", args.approval_sha256):
        raise RuntimeError("approval digest format invalid")
    request, _ = _read_regular_json(Path(args.request))
    approval, approval_raw = _read_regular_json(Path(args.approval))
    if hashlib.sha256(approval_raw).hexdigest() != args.approval_sha256:
        raise RuntimeError("approval file digest mismatch")
    request_sha = hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    if approval.get("requestSha256") != request_sha:
        raise RuntimeError("approval request binding mismatch")
    component = request.get("transportComponent")
    required = {"schema", "kind", "componentRoot", "componentSource", "componentModuleSha256",
                "boundedCommandSha256", "baselineCommit", "reviewedDiffSha256"}
    if type(component) is not dict or set(component) != required:
        raise RuntimeError("closed transport component request required")
    if component["schema"] != COMPONENT_SCHEMA or component["kind"] != COMPONENT_KIND:
        raise RuntimeError("transport component schema invalid")
    if type(component.get("componentRoot")) is not str or Path(component["componentRoot"]).resolve(strict=True) != COMPONENT_ROOT.resolve(strict=True):
        raise RuntimeError("transport component root mismatch")
    if component["baselineCommit"] != COMPONENT_BASELINE_COMMIT:
        raise RuntimeError("transport component baseline mismatch")
    source = component["componentSource"]
    if (type(source) is not dict or set(source) != {"commit", "tree", "clean"} or source.get("clean") is not True or
            type(source.get("commit")) is not str or not re.fullmatch(r"[0-9a-f]{40}", source["commit"]) or
            type(source.get("tree")) is not str or not re.fullmatch(r"[0-9a-f]{40}", source["tree"])):
        raise RuntimeError("transport component source shape invalid")
    expected_workload_source = {"commit": COMPONENT_BASELINE_COMMIT, "tree": WORKLOAD_TREE, "clean": True}
    if request.get("source") != expected_workload_source:
        raise RuntimeError("fixed workload source mismatch")
    for key in ("componentModuleSha256", "boundedCommandSha256", "reviewedDiffSha256"):
        if type(component[key]) is not str or not re.fullmatch(r"[0-9a-f]{64}", component[key]):
            raise RuntimeError("transport component digest shape invalid")
    if component["boundedCommandSha256"] != BOUNDED_COMMAND_SHA256:
        raise RuntimeError("bounded command is not the reviewed static transport")
    component_root = COMPONENT_ROOT.resolve(strict=True)
    workload_root = WORKLOAD_ROOT.resolve(strict=True)
    operations_path = component_root / COMPONENT_OPERATIONS_RELATIVE
    runner_path = workload_root / WORKLOAD_RUNNER_RELATIVE
    helper_path = component_root / COMPONENT_BOUNDED_COMMAND_RELATIVE
    if operations_path.resolve(strict=True) != operations_path or runner_path.resolve(strict=True) != runner_path or helper_path.resolve(strict=True) != helper_path:
        raise RuntimeError("pinned module path mismatch")
    for path in (COMPONENT_ROOT, WORKLOAD_ROOT, operations_path, runner_path, helper_path):
        _reject_reparse_ancestors(path)
    if hashlib.sha256(operations_path.read_bytes()).hexdigest() != component["componentModuleSha256"]:
        raise RuntimeError("operations module digest mismatch before import")
    if hashlib.sha256(helper_path.read_bytes()).hexdigest() != BOUNDED_COMMAND_SHA256:
        raise RuntimeError("bounded command digest mismatch before import")
    if hashlib.sha256(runner_path.read_bytes()).hexdigest() != WORKLOAD_RUNNER_SHA256:
        raise RuntimeError("workload runner digest mismatch before import")
    return args, component


def main(argv=None) -> int:
    _reject_reparse_ancestors(COMPONENT_ROOT)
    component_root = COMPONENT_ROOT.resolve(strict=True)
    workload_root = WORKLOAD_ROOT.resolve(strict=True)
    if Path(__file__).resolve(strict=True) != component_root / COMPONENT_ENTRY_RELATIVE:
        raise RuntimeError("transport entrypoint is outside the fixed component root")
    args, component = _preflight(sys.argv[1:] if argv is None else argv)
    if str(workload_root) not in sys.path:
        sys.path.insert(0, str(workload_root))
    operations = _load_exact_module("phase15_native_static_component_operations",
                                    component_root / COMPONENT_OPERATIONS_RELATIVE,
                                    component["componentModuleSha256"])
    runner = _load_exact_module("phase15_native_static_c46_live_runner",
                                workload_root / WORKLOAD_RUNNER_RELATIVE, WORKLOAD_RUNNER_SHA256)
    if not callable(getattr(operations, "open_session", None)) or not callable(getattr(runner, "run_cli", None)):
        raise RuntimeError("pinned Phase 15 operation interfaces are unavailable")
    return runner.run_cli(argv, open_session=operations.open_session)


if __name__ == "__main__":
    raise SystemExit(main())
