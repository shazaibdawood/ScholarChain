#!/usr/bin/env python3
"""Local, uncommitted Windows adapter for the Phase 12 PLAN path only.

This wrapper intentionally has no test-mode switch. Tests inject internal seams.
No init, apply, deploy, Terraform workspace selection, state projection,
or AWS command other than the separately gated STS identity check is available.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import subprocess
import stat
import sys
import threading
import time

EXPECTED = {
    "approval.py": "c6987b561f32a2fdad482c7d9e7fbe7ff3ce43301e4d4207ad327a095bb8ad62",
    "receipts.py": "54d398944b9198ad0ec990f4857652fc9d3a65d0642fddd46e13d97c8dded696",
    "bounded-command.py": "8042f00a18be6851c7148a5ecdf7bc78d711e7ec8952e49dc730496b94b5d6bb",
    "windows-runtime-context.py": "e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19",
    "plan.sh": "3474e3bfafb78491fb874e4967d92185d76bf8e22908dae7b47b3982f5c39f54",
    "common.sh": "cd87fe0f740519f8e5f50fb0f2a10d62aa54e4615f4a3b7e6a1bd766846d352d",
    "lock": "4523a9ec7c8d66122fee64742160706d0c919bea70298681bdbf763c795f5efb",
}
MAX_PLAN = 50_000_000
MAX_LOGS = 10_000_000
MAX_JSON = 50_000_000
MAX_PRIVATE_LOADER_CONFIG = 64 * 1024
MAX_IDENTITY = 65_536
RESERVE_SECONDS = 15
KNOWN_STATE_PLAN_SECONDS = 1200
KNOWN_STATE_RESERVE_SECONDS = 60
NATIVE_PLAN_OUTER_SECONDS = 900
NATIVE_PLAN_INNER_MAX_SECONDS = NATIVE_PLAN_OUTER_SECONDS - KNOWN_STATE_RESERVE_SECONDS


class Refused(RuntimeError):
    pass


def _load_runtime_context():
    path = Path(__file__).with_name("windows-runtime-context.py")
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 1_048_576:
        raise Refused("pinned Windows runtime context unavailable")
    if hashlib.sha256(path.read_bytes()).hexdigest() != EXPECTED["windows-runtime-context.py"]:
        raise Refused("pinned Windows runtime context changed")
    spec = importlib.util.spec_from_file_location("phase12_windows_runtime_context", path)
    if spec is None or spec.loader is None:
        raise Refused("pinned Windows runtime context unavailable")
    module = importlib.util.module_from_spec(spec)
    bytecode_policy = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = bytecode_policy
    return module


_RUNTIME_CONTEXT = _load_runtime_context()
BINARIES = _RUNTIME_CONTEXT.BINARIES


def _sha(path: Path, max_bytes: int = 1_073_741_824) -> str:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > max_bytes:
        raise Refused(f"required bounded regular file missing or symlinked: {path.name}")
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _check_path_chain(path: Path) -> None:
    if not path.is_absolute():
        raise Refused("all runtime paths must be absolute")
    for part in (path, *path.parents):
        is_junction = getattr(part, "is_junction", lambda: False)()
        if part.exists() and (part.is_symlink() or is_junction):
            raise Refused("symlink/reparse path component refused")


def _bound_source(root: Path, expected_source_sha: str, expected_tree_sha: str) -> tuple[str, str, dict[str, Path]]:
    if os.name != "nt":
        raise Refused("native Windows adapter requires Windows process-tree containment")
    if not root.is_absolute():
        raise Refused("source checkout path must be absolute")
    _check_path_chain(root)
    root = root.resolve(strict=True)
    git = Path(BINARIES["git"][0])
    if not git.is_file():
        raise Refused("pinned Git executable missing")
    proc = subprocess.run([str(git), "-c", "core.longpaths=true", "-C", str(root), "status", "--porcelain", "--untracked-files=normal"],
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          timeout=10, check=False, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    if proc.returncode or proc.stdout:
        raise Refused("source checkout must be clean, including untracked files")
    commit = subprocess.run([str(git), "-c", "core.longpaths=true", "-C", str(root), "rev-parse", "--verify", "HEAD"],
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            timeout=10, check=False, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    tree = subprocess.run([str(git), "-c", "core.longpaths=true", "-C", str(root), "rev-parse", "--verify", "HEAD^{tree}"],
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          timeout=10, check=False, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    source_sha = commit.stdout.decode("ascii", "strict").strip()
    tree_sha = tree.stdout.decode("ascii", "strict").strip()
    if (not re.fullmatch(r"[0-9a-f]{40}", expected_source_sha)
            or not re.fullmatch(r"[0-9a-f]{40}", expected_tree_sha)
            or commit.returncode or tree.returncode
            or source_sha != expected_source_sha or tree_sha != expected_tree_sha):
        raise Refused("source commit and tree must exactly match the hash-bound human approval")
    phase = root / "scripts" / "phase12"
    names = {"approval.py": phase / "approval.py", "receipts.py": phase / "receipts.py",
             "bounded-command.py": phase / "bounded-command.py", "plan.sh": phase / "plan.sh",
             "windows-runtime-context.py": phase / "windows-runtime-context.py",
             "common.sh": phase / "common.sh", "lock": root / "infra" / "terraform" / "phase12-local-20261118" / ".terraform.lock.hcl"}
    for label, path in names.items():
        if _sha(path) != EXPECTED[label]:
            raise Refused(f"qualified committed helper changed: {label}")
    for key, (filename, digest) in BINARIES.items():
        path = Path(filename)
        if _sha(path) != digest:
            raise Refused(f"pinned executable changed: {key}")
    return source_sha, tree_sha, names


def _windows_env(profile: str, region: str, tf_data: str) -> dict[str, str]:
    return _RUNTIME_CONTEXT.windows_env(profile, region, tf_data)


def _strict_json(path: Path, limit: int = 65536) -> dict:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise Refused("bounded local approval/backend file required")
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise Refused("duplicate JSON key in backend receipt")
            result[key] = value
        return result
    value = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique,
                       parse_constant=lambda _: (_ for _ in ()).throw(Refused("invalid backend JSON number")))
    if type(value) is not dict:
        raise Refused("backend receipt must be a JSON object")
    return value


def _configuration_hash(tf_root: Path) -> str:
    for pattern in ("*.auto.tfvars", "*.auto.tfvars.json", "terraform.tfvars", "terraform.tfvars.json"):
        if list(tf_root.glob(pattern)):
            raise Refused("implicit Terraform tfvars are prohibited")
    files = sorted([*tf_root.glob("*.tf"), *tf_root.glob("*.tf.json")], key=lambda p: p.name)
    if not files:
        raise Refused("Terraform configuration files missing")
    entries = [(path.name, path) for path in files]
    dependency = tf_root.parent.parent.parent / "scripts" / "phase14" / "private_loader_bootstrap.py"
    entries.append(("@scripts/phase14/private_loader_bootstrap.py", dependency))
    h = hashlib.sha256()
    for name, path in sorted(entries, key=lambda item: item[0]):
        try:
            info = path.lstat()
        except OSError:
            raise Refused("Terraform configuration input missing") from None
        if not stat.S_ISREG(info.st_mode):
            raise Refused("Terraform configuration input is unsafe")
        if name == "@scripts/phase14/private_loader_bootstrap.py" and info.st_size > MAX_PRIVATE_LOADER_CONFIG:
            raise Refused("pinned private-loader configuration dependency is oversized")
        data = path.read_bytes()
        encoded = name.encode("utf-8")
        h.update(len(encoded).to_bytes(4, "big") + encoded + len(data).to_bytes(8, "big") + data)
    return h.hexdigest()


def _input_snapshot(root: Path, tf_root: Path, helpers: dict[str, Path], tfvars: Path,
                    backend: Path, approval: Path, terraform: Path, aws: Path,
                    tf_data: Path) -> dict[str, str]:
    backend_obj = _strict_json(backend)
    state_path = Path(backend_obj.get("state_path", ""))
    first_use = backend_obj.get("schema") == "scholarchain.phase12.backend-state.v2"
    if not state_path.is_absolute() or state_path.is_symlink():
        raise Refused("approved local backend state file is missing or unsafe")
    if first_use:
        if backend_obj.get("state_status") != "ABSENT_FIRST_USE" or any(
                p.exists() or p.is_symlink() for p in (
                    state_path, Path(str(state_path) + ".backup"), Path(str(state_path) + ".lock.info"),
                    Path(str(state_path) + ".tflock"),
                    state_path.parent / f".{state_path.name}.lock.info",
                    tf_data / "terraform.tfstate", tf_data / "terraform.tfstate.backup",
                    tf_data / "terraform.tfstate.lock.info", tf_data / "environment", tf_data / "workspaces",
                    tf_data / ".terraform.tfstate.lock.info",
                    tf_root / ".terraform" / "terraform.tfstate", tf_root / ".terraform" / "environment",
                    tf_root / ".terraform" / "terraform.tfstate.backup",
                    tf_root / ".terraform" / "terraform.tfstate.lock.info",
                    tf_root / ".terraform" / ".terraform.tfstate.lock.info",
                    tf_root / "terraform.tfstate.d", tf_root / ".terraform" / "workspace",
                    tf_root / ".terraform" / "workspaces", tf_root / "terraform.tfstate",
                    tf_root / "terraform.tfstate.backup", tf_root / "terraform.tfstate.lock.info",
                    tf_root / ".terraform.tfstate.lock.info",
                    Path(str(state_path) + ".tflock"))):
            raise Refused("first-use state, backup, lock-info, and workspace metadata must remain absent")
    elif not state_path.is_file():
        raise Refused("approved local backend state file is missing or unsafe")
    snapshot = {
        "provider_lock": _sha(helpers["lock"]), "tfvars": _sha(tfvars),
        "backend_receipt": _sha(backend), "approval": _sha(approval, 65536),
        "configuration": _configuration_hash(tf_root), "terraform": _sha(terraform),
        "aws_cli": _sha(aws), "state": "ABSENT" if first_use else _sha(state_path),
    }
    for label, metadata in (("data_metadata", tf_data / "terraform.tfstate"),
                            ("root_metadata", tf_root / ".terraform" / "terraform.tfstate")):
        if metadata.is_symlink():
            raise Refused("backend metadata symlink refused")
        snapshot[label] = _sha(metadata) if metadata.exists() else "ABSENT"
    return snapshot


def _stop_tree(pid: int, end: float) -> None:
    # taskkill /T targets the exact process owner and its descendants.
    left = max(0.1, min(3.0, end - time.monotonic()))
    killer = subprocess.Popen([BINARIES["taskkill"][0], "/PID", str(pid), "/T", "/F"],
                              stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        killer.wait(timeout=left)
    except subprocess.TimeoutExpired:
        killer.kill()
        killer.wait(timeout=max(0.1, min(1.0, end - time.monotonic())))


def _capture(argv: list[str], env: dict[str, str], out: Path, err: Path,
             timeout: float, deadline: float, cap: int) -> tuple[int, dict]:
    if not (0 < timeout <= 1200 and 1024 <= cap <= MAX_JSON):
        raise Refused("invalid bounded child limits")
    end = min(deadline, time.monotonic() + timeout)
    work_end = end - min(5.0, timeout * 0.1)
    if work_end - time.monotonic() <= 0.25:
        raise Refused("deadline reserve reached before launch")
    _check_path_chain(out); _check_path_chain(err)
    if out == err:
        raise Refused("stdout and stderr evidence paths must differ")
    counters = {"bytes": 0, "overflow": False}
    lock = threading.Lock()
    handles = []
    try:
        handles = [out.open("xb"), err.open("xb")]
        child = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 env=env, creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) |
                                 getattr(subprocess, "CREATE_NO_WINDOW", 0), close_fds=True)
    except Exception:
        for handle in handles:
            handle.close()
        raise

    def drain(pipe, handle):
        try:
            while True:
                chunk = pipe.read1(8192)
                if not chunk:
                    return
                with lock:
                    room = cap - counters["bytes"]
                    if room <= 0:
                        counters["overflow"] = True
                        return
                    take = chunk[:room]
                    handle.write(take)
                    handle.flush()
                    counters["bytes"] += len(take)
                    if len(take) < len(chunk):
                        counters["overflow"] = True
                        return
        except (OSError, ValueError):
            counters["overflow"] = True

    readers = [threading.Thread(target=drain, args=(child.stdout, handles[0]), daemon=True),
               threading.Thread(target=drain, args=(child.stderr, handles[1]), daemon=True)]
    for thread in readers:
        thread.start()
    timed_out = False
    while (child.poll() is None or any(thread.is_alive() for thread in readers)) and time.monotonic() < work_end and not counters["overflow"]:
        time.sleep(min(0.05, max(0.001, work_end - time.monotonic())))
    if child.poll() is None or any(thread.is_alive() for thread in readers) or counters["overflow"]:
        timed_out = child.poll() is None or any(thread.is_alive() for thread in readers)
        _stop_tree(child.pid, end)
        if child.poll() is None:
            child.kill()
    try:
        child.wait(timeout=max(0.05, end - time.monotonic()))
    except subprocess.TimeoutExpired as exc:
        raise Refused("child did not exit within bounded teardown") from exc
    for thread in readers:
        thread.join(timeout=max(0.05, end - time.monotonic()))
    if any(thread.is_alive() for thread in readers):
        raise Refused("capture reader did not stop within deadline")
    for pipe in (child.stdout, child.stderr):
        pipe.close()
    for handle in handles:
        handle.close()
    if time.monotonic() >= end or timed_out or counters["overflow"]:
        raise Refused("child timed out or exceeded aggregate output cap; preserve partial evidence")
    return child.returncode, {"capturedOutputBytes": counters["bytes"], "timeoutSeconds": timeout, "outputCapBytes": cap}


def _validator(runner, py: Path, helpers: dict[str, Path], source_sha: str, tree_sha: str,
               profile: str, region: str, tf_data: str, tfvars: Path, backend: Path,
               output: Path, terraform: Path, aws: Path, approval: Path, approval_hash: str,
               identity: Path | None, env: dict[str, str], deadline: float, base: Path) -> int:
    argv = [str(py), "-B", str(helpers["approval.py"]), "--mode", "plan",
            "--approval", str(approval), "--approval-sha256", approval_hash,
            "--source-sha", source_sha, "--source-tree-sha", tree_sha,
            "--region", region, "--profile", profile, "--tf-data-dir", tf_data,
            "--tf-root", str(helpers["approval.py"].parents[2] / "infra" / "terraform" / "phase12-local-20261118"),
            "--lock", str(helpers["lock"]), "--tfvars", str(tfvars), "--backend", str(backend),
            "--terraform", str(terraform), "--aws-cli", str(aws), "--output-path", str(output)]
    argv += ["--preflight"] if identity is None else ["--identity", str(identity)]
    suffix = ".preflight" if identity is None else ".live-validation"
    stdout, stderr = Path(str(base) + suffix + ".stdout"), Path(str(base) + suffix + ".stderr")
    code, _ = runner(argv, env, stdout, stderr, 20, deadline, 65536)
    if code:
        raise Refused("committed approval.py refused the exact plan bindings")
    raw = stdout.read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[1-9][0-9]{0,3}", raw):
        raise Refused("committed approval.py returned an invalid runtime bound")
    return int(raw)


def build_plan_argv(terraform: Path, tf_root: Path, state_path: str, tfvars: Path,
                    output: Path, *, refresh: bool = False) -> list[str]:
    """Keep first-use/legacy plan argv unchanged; refresh requires new explicit approval."""
    argv = [str(terraform), f"-chdir={tf_root}", "plan", f"-state={state_path}",
            "-input=false", "-no-color", "-refresh=true" if refresh else "-refresh=false",
            "-detailed-exitcode", "-lock=true"]
    if refresh:
        argv.append("-lock-timeout=5s")
    argv.extend(["-parallelism=1", f"-var-file={tfvars}", f"-out={output}"])
    return argv


def select_plan_policy(approval: dict) -> tuple[bool, int, int]:
    """Only the new explicit known-state kind gets refreshed/extended planning."""
    kind = approval.get("kind")
    status = approval.get("status")
    if (kind == "PHASE12_KNOWN_STATE_REFRESH_PLAN" and approval.get("refresh_authorized") is True
            and status in ("HUMAN_APPROVED_KNOWN_STATE_REFRESH_PLAN_ONLY",
                           "COORDINATOR_AUTHORIZED_KNOWN_STATE_REFRESH_PLAN_ONLY")):
        return True, KNOWN_STATE_PLAN_SECONDS, KNOWN_STATE_RESERVE_SECONDS
    if kind in ("PHASE12_PLAN", "PHASE12_FIRST_USE_PLAN"):
        return False, 600, RESERVE_SECONDS
    raise Refused("unknown plan kind or missing explicit refresh authority")


def execute_plan(args, runner=_capture, source_reader=_bound_source) -> dict:
    operation_start = time.monotonic()
    if not args.approval or not args.approval_sha256:
        raise Refused("exact plan approval document and independent SHA-256 are required")
    if not re.fullmatch(r"[0-9a-f]{64}", args.approval_sha256):
        raise Refused("approval SHA-256 must be 64 lowercase hex characters")
    root = Path(args.source_root)
    approval = Path(args.approval)
    _check_path_chain(approval)
    if not approval.is_file() or approval.is_symlink():
        raise Refused("bounded regular approval document required")
    if _sha(approval, 65536) != args.approval_sha256:
        raise Refused("approval document SHA does not match independent confirmation")
    approval_obj = _strict_json(approval)
    known_state_refresh, runtime_limit, reserve_seconds = select_plan_policy(approval_obj)
    hard_deadline = operation_start + runtime_limit
    if (approval_obj.get("kind") not in ("PHASE12_PLAN", "PHASE12_FIRST_USE_PLAN", "PHASE12_KNOWN_STATE_REFRESH_PLAN")
            or type(approval_obj.get("source_sha")) is not str
            or type(approval_obj.get("source_tree_sha")) is not str
            or not re.fullmatch(r"[0-9a-f]{40}", approval_obj["source_sha"])
            or not re.fullmatch(r"[0-9a-f]{40}", approval_obj["source_tree_sha"])):
        raise Refused("human-approved plan must bind valid full source and tree revisions")
    if (approval_obj["kind"] == "PHASE12_FIRST_USE_PLAN"
            and approval_obj.get("status") != "HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY"):
        raise Refused("first-use plan requires its explicit plan-only approval status")
    source_sha, tree_sha, helpers = source_reader(root, approval_obj["source_sha"], approval_obj["source_tree_sha"])
    if source_sha != approval_obj["source_sha"] or tree_sha != approval_obj["source_tree_sha"]:
        raise Refused("source identity differs from the hash-bound human approval")
    py, tf, aws = (Path(BINARIES[k][0]) for k in ("python", "terraform", "aws"))
    tf_root = root / "infra" / "terraform" / "phase12-local-20261118"
    tfvars, backend, output = map(Path, (args.tfvars, args.backend, args.output))
    receipt = Path(args.receipt) if args.receipt else Path(str(output) + ".receipt")
    files = [tfvars, backend, helpers["lock"]]
    for path in files:
        _check_path_chain(path)
        if not path.is_file() or path.is_symlink():
            raise Refused(f"required input is missing or symlinked: {path.name}")
    outputs = [output, receipt, Path(str(output) + ".identity.json"), Path(str(output) + ".identity.stderr"),
               Path(str(output) + ".log"), Path(str(output) + ".stderr"), Path(str(output) + ".json"),
               Path(str(output) + ".show.stderr"), Path(str(output) + ".preflight.stdout"),
               Path(str(output) + ".preflight.stderr"), Path(str(output) + ".live-validation.stdout"),
               Path(str(output) + ".live-validation.stderr")]
    if len({str(p).casefold() for p in outputs}) != len(outputs):
        raise Refused("output artifact paths must be unique")
    for path in outputs:
        _check_path_chain(path)
        if path.exists():
            raise Refused(f"refusing to overwrite plan evidence: {path.name}")
    if not output.parent.is_dir():
        raise Refused("approved output parent directory must already exist")
    backend_obj = _strict_json(backend)
    if backend_obj.get("schema") == "scholarchain.phase12.backend-state.v2":
        if (backend_obj.get("campaign_id") not in output.parts or output.parent.name != backend_obj.get("campaign_id")
                or backend_obj.get("backend_key") != backend_obj.get("state_path")
                or Path(backend_obj["state_path"]).parent.name != "state"
                or Path(backend_obj["state_path"]).parent.parent != output.parent):
            raise Refused("first-use state and plan paths must share the approved campaign-specific directory")
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", args.profile) or not re.fullmatch(r"[a-z]{2}(-gov)?-[a-z]+-[0-9]", args.region):
        raise Refused("explicit AWS profile and region are malformed")
    if not Path(args.tf_data_dir).is_absolute():
        raise Refused("explicit preinitialized TF_DATA_DIR must be absolute")
    env = _windows_env(args.profile, args.region, args.tf_data_dir)
    # Preflight fully validates exact approval, local backend/state, output path,
    # account/region/principal, tool/config/input hashes, expiry, and cost/time bounds.
    timeout = _validator(runner, py, helpers, source_sha, tree_sha, args.profile, args.region,
                         args.tf_data_dir, tfvars, backend, output, tf, aws, approval,
                         args.approval_sha256, None, env, hard_deadline - reserve_seconds, output)
    if timeout > NATIVE_PLAN_INNER_MAX_SECONDS:
        raise Refused("approved plan runtime exceeds the native outer-process bound")
    if timeout <= 30:
        raise Refused("approved runtime leaves no time for identity, planning, and saved-plan export")
    if timeout > runtime_limit:
        raise Refused("approved runtime exceeds adapter hard deadline")
    deadline = min(hard_deadline, operation_start + timeout)
    if deadline - time.monotonic() <= reserve_seconds + 15:
        raise Refused("preflight consumed the approved runtime reserve")
    identity = Path(str(output) + ".identity.json")
    identity_err = Path(str(output) + ".identity.stderr")
    sts_env = dict(env)
    sts_env.update({"AWS_PAGER": "", "AWS_CLI_AUTO_PROMPT": "off"})
    sts = [str(aws), "sts", "get-caller-identity", "--query", "{Account:Account,Arn:Arn}",
           "--output", "json", "--no-cli-pager", "--no-cli-auto-prompt", "--no-paginate"]
    code, _ = runner(sts, sts_env, identity, identity_err, min(20, timeout), deadline - reserve_seconds, MAX_IDENTITY)
    if code:
        raise Refused("separately approved STS identity check failed; plan not started")
    live_timeout = _validator(runner, py, helpers, source_sha, tree_sha, args.profile, args.region,
                              args.tf_data_dir, tfvars, backend, output, tf, aws, approval,
                              args.approval_sha256, identity, env, deadline - reserve_seconds, output)
    if live_timeout != timeout:
        raise Refused("approval runtime changed between preflight and live validation")
    snapshot = _input_snapshot(root, tf_root, helpers, tfvars, backend, approval, tf, aws, Path(args.tf_data_dir))
    remaining = deadline - time.monotonic() - reserve_seconds
    if remaining <= 10:
        raise Refused("approval deadline leaves insufficient time to plan")
    log, err = Path(str(output) + ".log"), Path(str(output) + ".stderr")
    state_path = _strict_json(backend).get("state_path")
    plan_argv = build_plan_argv(tf, tf_root, state_path, tfvars, output, refresh=known_state_refresh)
    code, _ = runner(plan_argv, env, log, err, remaining, deadline - reserve_seconds, MAX_LOGS)
    if code not in (0, 2):
        raise Refused(f"Terraform plan returned {code}; preserve plan evidence")
    if _input_snapshot(root, tf_root, helpers, tfvars, backend, approval, tf, aws, Path(args.tf_data_dir)) != snapshot:
        raise Refused("approved inputs, tool binaries, configuration, or state changed during plan")
    plan_size = output.stat().st_size if output.exists() and not output.is_symlink() else 0
    if not 0 < plan_size <= MAX_PLAN:
        raise Refused("saved plan missing, empty, symlinked, or over 50 MB")
    show_json, show_err = Path(str(output) + ".json"), Path(str(output) + ".show.stderr")
    remaining = deadline - time.monotonic() - reserve_seconds
    if remaining <= 0:
        raise Refused("approval deadline expired before saved-plan JSON export")
    show = [str(tf), f"-chdir={tf_root}", "show", "-json", str(output)]
    show_code, _ = runner(show, env, show_json, show_err, remaining, deadline - reserve_seconds, MAX_JSON)
    if show_code:
        raise Refused("saved-plan JSON export failed or is uncertain")
    if _input_snapshot(root, tf_root, helpers, tfvars, backend, approval, tf, aws, Path(args.tf_data_dir)) != snapshot:
        raise Refused("approved inputs, tool binaries, configuration, or state changed during saved-plan export")
    plan_digest = _sha(output, MAX_PLAN)
    fields = {
        "source_sha": source_sha, "provider_lock_sha256": _sha(helpers["lock"]),
        "tfvars_sha256": _sha(tfvars), "backend_receipt_sha256": _sha(backend),
        "plan_sha256": plan_digest, "terraform_detailed_exit": str(code),
    }
    receipt_data = "".join(f"{key}={value}\n" for key, value in fields.items()).encode("ascii")
    with receipt.open("xb") as stream:
        stream.write(receipt_data)
    return {"status": "PLAN_ARTIFACT_CREATED", "plan": str(output), "receipt": str(receipt),
            "plan_sha256": plan_digest, "plan_bytes": plan_size,
            "source_sha": source_sha, "source_tree_sha": tree_sha,
            "terraform_detailed_exit": code, "elapsed_seconds": round(time.monotonic() - operation_start, 3),
            "refresh": known_state_refresh, "workspace": "default", "backend_type": "local",
            "automatic_init": False, "aws_calls": ["sts get-caller-identity"],
            "explicit_cli_aws_calls": ["sts get-caller-identity"],
            "terraform_provider_reads": "possible during plan; refresh=True additionally refreshes tracked state resources; API count and mix are unmeasured",
            "apply_available": False}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run one separately approved, bounded Phase 12 saved plan on Windows.")
    for name in ("source-root", "approval", "approval-sha256", "profile", "region", "tf-data-dir", "tfvars", "backend", "output"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--receipt")
    args = parser.parse_args(argv)
    try:
        result = execute_plan(args)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except (Refused, OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())


