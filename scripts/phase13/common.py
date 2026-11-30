"""Shared bounded, local-only primitives for Phase 13 commands."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import queue
import threading
import time
from scripts.phase13.content_safety import contains_credential

ROOT = Path(__file__).resolve().parents[2]
MAX_JSON = 8 * 1024 * 1024
MAX_LOG = 8 * 1024 * 1024
MAX_INVENTORY_FILES = 20_000
MAX_INVENTORY_BYTES = 512 * 1024 * 1024


class Failure(Exception):
    def __init__(self, message: str, code: int = 2, *, raw_exit_status=None):
        super().__init__(message)
        self.code = code if 1 <= code <= 255 else 5
        self.raw_exit_status = raw_exit_status


def step(message: str) -> None:
    print(f"STEP {message}", flush=True)


def fail(message: str, code: int = 2):
    raise Failure(message, code)


def _safe_path(path: Path, *, must_exist: bool) -> Path:
    p = path.expanduser()
    # Check every existing component, including Windows junction/reparse points.
    absolute = Path(os.path.abspath(p))
    chain = list(reversed((absolute, *absolute.parents)))
    for part in chain:
        try:
            st = part.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(st.st_mode) or getattr(st, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
            fail(f"symlink or reparse point in path: {part}")
    if must_exist and not absolute.exists():
        fail(f"path does not exist: {absolute}")
    return absolute


def read_json(path, max_bytes=MAX_JSON):
    p = _safe_path(Path(path), must_exist=True)
    st = p.stat()
    if not stat.S_ISREG(st.st_mode) or st.st_size > max_bytes:
        fail(f"JSON input must be a bounded regular file: {p}")
    data = p.read_bytes()
    if len(data) > max_bytes:
        fail(f"JSON input exceeds {max_bytes} bytes: {p}")
    def pairs(rows):
        out = {}
        for key, value in rows:
            if key in out:
                fail(f"duplicate JSON key in {p}")
            out[key] = value
        return out
    try:
        return json.loads(data.decode("utf-8"), object_pairs_hook=pairs,
                          parse_constant=lambda v: fail(f"invalid JSON constant {v} in {p}"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        fail(f"invalid UTF-8 JSON in {p}: {exc}")


def file_hash(path):
    p = _safe_path(Path(path), must_exist=True)
    if not p.is_file():
        fail(f"hash input is not a regular file: {p}")
    h = hashlib.sha256()
    with p.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def new_output(path):
    p = Path(path).expanduser()
    if not p.is_absolute():
        fail("output path must be absolute")
    p = _safe_path(p, must_exist=False)
    if p.exists():
        fail(f"output already exists: {p}")
    try:
        p.relative_to(ROOT)
    except ValueError:
        pass
    else:
        fail("output cannot be inside the source checkout")
    return p


def _git_bytes(*args):
    try:
        p = subprocess.run(["git", *args], cwd=ROOT, stdin=subprocess.DEVNULL,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           timeout=10, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        fail(f"read-only Git identity check unavailable: {exc}", 3)
    if p.returncode:
        fail("read-only Git identity check failed")
    return p.stdout


def _nul_paths(data):
    if not data:
        return []
    if not data.endswith(b"\0"):
        fail("Git returned a truncated NUL-delimited path list")
    try:
        paths = [part.decode("utf-8", "strict") for part in data[:-1].split(b"\0")]
    except UnicodeDecodeError:
        fail("Git source paths must be UTF-8")
    if any(not p or p != p.strip() or "\\" in p for p in paths):
        fail("Git returned an unusual source path; refusing to reinterpret it")
    return paths


def _git(*args):
    try:
        return _git_bytes(*args).decode("utf-8", "strict").rstrip("\r\n")
    except UnicodeDecodeError:
        fail("Git returned non-UTF-8 identity data")


def _inventory(paths):
    rows = []
    total_bytes = 0
    for rel in sorted(set(paths)):
        if "\\" in rel or rel.startswith("/") or any(x in ("", ".", "..") for x in rel.split("/")):
            fail("unsafe source inventory path")
        p = _safe_path(ROOT / Path(rel), must_exist=True)
        if not p.is_file():
            fail(f"source inventory entry is not a regular file: {rel}")
        st = p.stat()
        total_bytes += st.st_size
        if len(rows) >= MAX_INVENTORY_FILES or total_bytes > MAX_INVENTORY_BYTES:
            fail("source inventory exceeds file-count or aggregate-byte bound")
        rows.append({"path": rel, "bytes": st.st_size, "sha256": file_hash(p)})
    return rows


def source_info(candidate_manifest=None):
    head = _git("rev-parse", "--verify", "HEAD^{commit}")
    if not re.fullmatch(r"[0-9a-f]{40}", head):
        fail("Git returned an invalid HEAD commit identity")
    tracked = _nul_paths(_git_bytes("ls-files", "-z"))
    untracked = _nul_paths(_git_bytes("ls-files", "--others", "--exclude-standard", "-z"))
    tracked_excluded = re.compile(
        r"(^|/)(?:target|\.cache|\.terraform|state|__pycache__|node_modules|\.pytest_cache)(/|$)"
        r"|(^|/)docs/agent-runs/|(^|/)\.last-test-run(?:$|/)|(^|/)(?:\.aws|auth|authhome|credentials?)(/|$)"
        r"|(^|/)(?:credentials?(?:\.[^/]*)?|.*\.(?:pem|key|p12|pfx))$"
        r"|(?:^|/)(?:terraform\.tfstate(?:\.backup)?|crash\.log)$",
        re.IGNORECASE,
    )
    untracked_excluded = re.compile(
        tracked_excluded.pattern
        + r"|\.(?:pyc|pyo|class|jar|zip|gz|db|sqlite|png|jpe?g|gif|pdf|bin|exe|dll|so|dylib)$",
        re.IGNORECASE,
    )
    tracked_source = {x for x in tracked if not tracked_excluded.search(x)}
    owned_untracked_roots = (
        "scripts/", "tests/", "modules/", "experiments/", "project/", "config/",
        "datasets/", "infra/terraform/", ".github/workflows/", "docs/", "prompts/",
        "load-tests/", "reports/experiments/phase13/",
    )
    root_extensions = {".md", ".txt", ".json", ".yaml", ".yml", ".toml", ".xml", ".sbt", ".sh", ".py", ".scala", ".conf", ".properties"}
    root_names = {"Dockerfile", ".gitignore", ".dockerignore", ".scalafmt.conf"}
    def source_path(x):
        if untracked_excluded.search(x):
            return False
        if x.startswith(owned_untracked_roots):
            return True
        if "/" not in x:
            return x in root_names or Path(x).suffix.lower() in root_extensions
        return False
    untracked_source = {x for x in untracked if source_path(x)}
    expected = tracked_source | untracked_source
    if len(expected) > MAX_INVENTORY_FILES:
        fail("source inventory exceeds file-count bound")
    status = _git_bytes("status", "--porcelain=v1", "--untracked-files=all", "-z")
    if candidate_manifest is None and status:
        fail("source tree is dirty; no source identity accepted")
    if candidate_manifest is None:
        committed = _inventory(tracked_source)
        digest = hashlib.sha256(json.dumps(committed, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return {"sourceCommit": head, "candidateContentSha256": digest, "sourceKind": "COMMITTED"}
    manifest_path = _safe_path(Path(candidate_manifest), must_exist=True)
    try:
        manifest_path.relative_to(ROOT)
    except ValueError:
        pass
    else:
        fail("candidate manifest must be external to the source checkout")
    manifest_raw = manifest_path.read_bytes()
    if len(manifest_raw) > MAX_JSON:
        fail("candidate materialization manifest exceeds bounded JSON size")
    manifest = read_json(manifest_path)
    if type(manifest) is not dict or set(manifest) != {"kind", "baseCommit", "files"} or manifest["kind"] != "PHASE13_CANDIDATE_MATERIALIZATION" or manifest["baseCommit"] != head or type(manifest["files"]) is not list:
        fail("candidate materialization manifest schema/baseCommit mismatch")
    rows = []
    seen = set()
    total_bytes = 0
    for row in manifest["files"]:
        if type(row) is not dict or set(row) != {"path", "bytes", "sha256"}:
            fail("candidate file row schema invalid")
        rel, size, digest = row["path"], row["bytes"], row["sha256"]
        if not isinstance(rel, str) or rel in seen or rel not in expected or type(size) is not int or size < 0 or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            fail("candidate manifest contains duplicate, untracked, malformed, or out-of-scope file")
        total_bytes += size
        if len(seen) >= MAX_INVENTORY_FILES or total_bytes > MAX_INVENTORY_BYTES:
            fail("candidate source inventory exceeds file-count or aggregate-byte bound")
        seen.add(rel)
        p = _safe_path(ROOT / rel, must_exist=True)
        if p.stat().st_size != size or file_hash(p) != digest:
            fail(f"candidate source bytes differ from manifest: {rel}")
        rows.append({"path": rel, "bytes": size, "sha256": digest})
    if seen != expected:
        fail("candidate manifest is not a complete tracked source inventory")
    # Modified, staged, and deleted source must be explicitly represented by current bytes.
    changed = _nul_paths(_git_bytes("diff", "--name-only", "-z", "HEAD", "--"))
    source_changes = {x for x in changed if source_path(x)} | untracked_source
    if source_changes - seen:
        fail("candidate manifest omits modified or untracked source files")
    missing = expected - seen
    if missing:
        fail("candidate manifest omits or deletes required source files")
    rows.sort(key=lambda x: x["path"])
    for row in rows:
        current = _safe_path(ROOT / row["path"], must_exist=True)
        if current.stat().st_size != row["bytes"] or file_hash(current) != row["sha256"]:
            fail(f"candidate source bytes changed during manifest validation: {row['path']}")
    if manifest_path.read_bytes() != manifest_raw:
        fail("candidate manifest changed while being validated")
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"sourceCommit": head, "candidateContentSha256": digest, "sourceKind": "UNCOMMITTED_CANDIDATE"}


def child_env(extra=None):
    env = dict(os.environ)
    scrub = {"BASH_ENV", "ENV", "SHELLOPTS", "BASHOPTS", "PYTHONSTARTUP", "PYTHONPATH", "PYTHONHOME",
             "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "SBT_OPTS", "COURSIER_CREDENTIALS",
             "SCHOLARCHAIN_LOCAL_BEARER_TOKEN"}
    for key in list(env):
        upper = key.upper()
        if upper in scrub or upper.startswith(("AWS_", "TF_VAR_", "TF_CLI_ARGS", "TF_TOKEN_")) or upper in {
            "AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE",
            "AWS_ROLE_ARN", "AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE",
            "TF_WORKSPACE", "TF_PLUGIN_CACHE_DIR", "TF_DATA_DIR",
            "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "TF_CLI_CONFIG_FILE", "DOCKER_HOST", "DOCKER_CONTEXT",
            "BUILDX_BUILDER", "BUILDKIT_HOST", "DOCKER_BUILDKIT",
        }:
            env.pop(key, None)
    if extra:
        for key, value in extra.items():
            upper = key.upper()
            forbidden_extra = (scrub - {"SCHOLARCHAIN_LOCAL_BEARER_TOKEN", "TF_DATA_DIR", "TF_CLI_CONFIG_FILE"}) | {
                "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "DOCKER_HOST", "DOCKER_CONTEXT",
                "BUILDX_BUILDER", "BUILDKIT_HOST", "DOCKER_BUILDKIT", "TF_WORKSPACE", "TF_PLUGIN_CACHE_DIR",
            }
            if upper.startswith(("AWS_", "TF_VAR_", "TF_CLI_ARGS", "TF_TOKEN_")) or upper in forbidden_extra:
                fail(f"child environment override is forbidden for {upper}")
            env[key] = value
    null_device = "NUL" if os.name == "nt" else os.devnull
    env.update({"AWS_EC2_METADATA_DISABLED": "true", "AWS_SHARED_CREDENTIALS_FILE": null_device,
                "AWS_CONFIG_FILE": null_device, "AWS_EC2_METADATA_SERVICE_ENDPOINT": "http://127.0.0.1:9"})
    return env


def local_docker(return_context=False):
    """Return Docker executable only after proving the selected daemon is local."""
    executable = shutil.which("docker")
    if executable is None:
        fail("Docker prerequisite missing", 3)
    if os.environ.get("DOCKER_HOST") or os.environ.get("DOCKER_CONTEXT"):
        fail("DOCKER_HOST and DOCKER_CONTEXT overrides are refused for local-only operations", 3)
    try:
        selected = subprocess.run([executable, "context", "show"], stdin=subprocess.DEVNULL,
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=10, check=False, env=child_env())
        context_name = selected.stdout.decode("utf-8", "replace").strip()
        if selected.returncode or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", context_name):
            fail("cannot verify selected local Docker context", 3)
        context = subprocess.run([executable, "context", "inspect", context_name, "--format", "{{.Endpoints.docker.Host}}"],
                                 stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                 timeout=10, check=False, env=child_env())
    except (OSError, subprocess.TimeoutExpired):
        fail("cannot verify local Docker context", 3)
    host = context.stdout.decode("utf-8", "replace").strip()
    if context.returncode or not (host.startswith("npipe:////./pipe/") or host.startswith("unix:///")):
        fail("Docker context is not verified as local", 3)
    return (executable, context_name, host) if return_context else executable


def run(argv, out_dir, name, timeout=900, cwd=ROOT, env=None, input_data=None):
    if not argv or any(not isinstance(x, str) for x in argv):
        fail("child argv must be a nonempty string list")
    if input_data is not None and (not isinstance(input_data, bytes) or len(input_data) > 64 * 1024):
        fail("child stdin must be bytes bounded to 64 KiB")
    for index, arg in enumerate(argv):
        if contains_credential(arg):
            fail("refusing known credential-shaped child argument")
        if (re.search(r"(?i)(?:secret|token|password|credential)\s*=", arg)
                or re.search(r'''(?i)["'](?:secret|token|password|access_token|refresh_token)["']\s*:\s*["'][^"']+["']''', arg)):
            fail("refusing secret-bearing child argument")
        if (arg.startswith("-") and re.search(r"(?i)(?:secret|token|password|credential|access[-_]key)", arg)
                and index + 1 < len(argv)):
            fail("refusing secret value in child argv")
        if arg in {"--env", "-e"} and index + 1 < len(argv):
            if not re.fullmatch(r"[A-Z_][A-Z0-9_]*", argv[index + 1]):
                fail("container environment arguments must name a variable without a value")
    lowered = [x.lower() for x in argv]
    if Path(argv[0]).name.lower() in {"aws", "aws.exe"} or (any(Path(x).name.lower() in {"terraform", "terraform.exe"} for x in argv[:1]) and any(x in {"plan", "init", "apply", "destroy"} for x in lowered[1:])):
        fail("cloud-capable AWS/Terraform operations are disabled for Phase 13 local automation", 20)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    stdout_path, stderr_path = out / f"{name}.stdout.log", out / f"{name}.stderr.log"
    if stdout_path.exists() or stderr_path.exists():
        fail("child log path already exists")
    started = time.time()
    step("RUN " + Path(argv[0]).name)
    creation = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    kwargs = {"cwd": cwd, "env": child_env(env),
              "stdin": subprocess.PIPE if input_data is not None else subprocess.DEVNULL,
              "stdout": subprocess.PIPE, "stderr": subprocess.PIPE,
              "creationflags": creation}
    if os.name != "nt":
        kwargs["start_new_session"] = True
    try:
        proc = subprocess.Popen(argv, **kwargs)
    except OSError as exc:
        fail(f"cannot start {Path(argv[0]).name}: {exc}", 3)
    timed_out = False
    limit_hit = False
    buffers = [bytearray(), bytearray()]
    pipes = [proc.stdout, proc.stderr]
    chunks = queue.Queue(maxsize=16)
    def reader(index, pipe):
        try:
            while True:
                # read1 returns available pipe bytes without waiting to fill the
                # requested block; this preserves short flushed output on timeout.
                read_available = getattr(pipe, "read1", pipe.read)
                block = read_available(65536)
                if not block:
                    break
                chunks.put((index, block, None))
        except BaseException as exc:
            chunks.put((index, b"", exc))
        finally:
            chunks.put((index, b"", "EOF"))
    readers = [threading.Thread(target=reader, args=(i, pipe), daemon=True) for i, pipe in enumerate(pipes)]
    for thread in readers: thread.start()
    eof = set()
    reader_error = None
    input_error = None
    deadline = time.monotonic() + timeout
    def terminate_owned():
        if proc.poll() is None:
            if os.name == "nt":
                try: subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10, check=False)
                except (OSError, subprocess.TimeoutExpired): proc.kill()
            else:
                import signal
                try: os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError: pass
                try: proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    try: os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError: pass
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            try: proc.wait(timeout=5)
            except subprocess.TimeoutExpired: fail("owned child did not exit after forced termination", 5)
    input_thread = None
    if input_data is not None:
        def write_input():
            nonlocal input_error
            try:
                proc.stdin.write(input_data)
                proc.stdin.close()
            except (BrokenPipeError, OSError) as exc:
                input_error = exc
                try: proc.stdin.close()
                except OSError: pass
        input_thread = threading.Thread(target=write_input, daemon=True)
        input_thread.start()
    try:
        while len(eof) < 2:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            try: idx, block, err = chunks.get(timeout=min(0.2, remaining))
            except queue.Empty: continue
            if err == "EOF": eof.add(idx); continue
            if err is not None: reader_error = err; break
            buf = buffers[idx]
            room = MAX_LOG - len(buf)
            if len(block) > room:
                buf.extend(block[:room]); limit_hit = True; break
            buf.extend(block)
    except BaseException:
        terminate_owned()
        raise
    if timed_out or limit_hit or reader_error:
        terminate_owned()
    else:
        # EOF does not imply process exit: a child can close both output handles
        # and continue running. Keep the original invocation deadline through reap.
        remaining = max(0.0, deadline - time.monotonic())
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            timed_out = True
            terminate_owned()
    if timed_out or limit_hit or reader_error:
        # Once the owned child is stopped, collect only chunks already emitted by
        # reader threads during a short, finite cleanup window. This is cleanup
        # time, not an extension of the child execution deadline.
        drain_deadline = time.monotonic() + 2.0
        while len(eof) < 2:
            remaining = drain_deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                idx, block, err = chunks.get(timeout=min(0.05, remaining))
            except queue.Empty:
                continue
            if err == "EOF":
                eof.add(idx)
                continue
            if err is not None:
                reader_error = reader_error or err
                continue
            buf = buffers[idx]
            room = MAX_LOG - len(buf)
            if len(block) > room:
                buf.extend(block[:room])
                limit_hit = True
            else:
                buf.extend(block)
    if proc.poll() is None: terminate_owned()
    if input_thread is not None:
        input_thread.join(timeout=2)
        if input_thread.is_alive() and not timed_out:
            terminate_owned()
            input_thread.join(timeout=2)
            input_error = input_error or TimeoutError("bounded stdin writer did not finish")
    for thread in readers: thread.join(timeout=2)
    for pipe in pipes:
        try: pipe.close()
        except OSError: pass
    log_error = None
    stdout_withheld = contains_credential(buffers[0])
    stderr_withheld = contains_credential(buffers[1])
    persisted_stdout = b"[WITHHELD: known credential-shaped child output]\n" if stdout_withheld else bytes(buffers[0])
    persisted_stderr = b"[WITHHELD: known credential-shaped child output]\n" if stderr_withheld else bytes(buffers[1])
    try:
        stdout_path.write_bytes(persisted_stdout)
        stderr_path.write_bytes(persisted_stderr)
    except OSError as exc:
        log_error = exc
    ended = time.time()
    result = {"command": Path(argv[0]).name, "safeArgv": [Path(argv[0]).name, *(["<redacted>"] * (len(argv)-1))],
              "argumentCount": len(argv), "argvSha256": hashlib.sha256(json.dumps(argv, separators=(",", ":")).encode()).hexdigest(), "exitCode": proc.returncode,
              "startedEpoch": started, "endedEpoch": ended, "durationSeconds": ended-started,
              "timedOut": timed_out, "outputLimitExceeded": limit_hit,
              "stdout": {"path": str(stdout_path), "bytes": len(persisted_stdout), "sha256": hashlib.sha256(persisted_stdout).hexdigest(), "withheld": stdout_withheld},
              "stderr": {"path": str(stderr_path), "bytes": len(persisted_stderr), "sha256": hashlib.sha256(persisted_stderr).hexdigest(), "withheld": stderr_withheld}}
    if timed_out:
        raise Failure(f"bounded child timed out; logs retained at {out}", 4)
    if limit_hit:
        raise Failure(f"bounded child output exceeded {MAX_LOG} bytes per stream; logs retained at {out}", 5)
    if reader_error:
        raise Failure(f"child output reader failed; logs retained at {out}: {reader_error}", 5)
    if input_error and proc.returncode == 0:
        raise Failure(f"child closed bounded stdin unexpectedly; logs retained at {out}", 5)
    if proc.returncode:
        exit_code = proc.returncode if proc.returncode > 0 else min(255, 128 + abs(proc.returncode))
        raise Failure(f"child exited {proc.returncode}; logs retained at {out}", exit_code,
                      raw_exit_status=proc.returncode)
    if log_error:
        raise Failure(f"child succeeded but log persistence failed: {log_error}", 5)
    if stdout_withheld or stderr_withheld:
        raise Failure(f"known credential-shaped child output withheld; logs retained at {out}", 5,
                      raw_exit_status=proc.returncode)
    return result
