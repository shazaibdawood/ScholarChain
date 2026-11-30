#!/usr/bin/env python3
"""Windows Job Object launcher for the one-query Phase 13 MiniLM worker.

This owner-local launcher imposes a 300 second wall deadline, 2 GiB Job
memory ceiling, kill-on-close and a one-process ceiling before releasing the
child to import NumPy/ONNX Runtime. It also bounds request/response bytes and
requires Python-level sockets to be blocked inside the child. It is a local
host wrapper; callers in other runtimes must provide equivalent enforced
process controls before invoking the worker.
"""
from __future__ import annotations

import argparse
import ctypes
from ctypes import wintypes
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import queue
import struct
import subprocess
import sys
import threading
import time

MAX_WALL_SECONDS = 300
MAX_MEMORY_BYTES = 2 * 1024 * 1024 * 1024
MAX_REQUEST_BYTES = 16 * 1024
MAX_RESPONSE_BYTES = 16 * 1024
MAX_STDERR_BYTES = 256
READ_CHUNK_BYTES = 8192
READ_QUEUE_CHUNKS = 4
SCRIPT = Path(__file__).with_name("local_minilm_worker.py").resolve()
ROOT = SCRIPT.parents[2]


class ChildFailure(RuntimeError):
    def __init__(self, exit_code: int):
        super().__init__("bounded worker exited unsuccessfully")
        self.exit_code = exit_code if 1 <= exit_code <= 255 else 2


class OutputLimitFailure(RuntimeError):
    pass


def _write_receipt(receipt_dir: Path, asset_root: Path, request: bytes, response: dict,
                   execution: dict, asset_digests: dict[str, str], stderr: bytes = b"") -> Path:
    from local_minilm_worker import ASSETS, parse_request
    _, text_bytes, _ = parse_request(request)
    target = ROOT / "target"
    if target.is_symlink() or getattr(target, "is_junction", lambda: False)() or not target.is_dir():
        raise ValueError("receipt target must be a real checkout target directory")
    expected_parent = target.resolve(strict=True)
    if receipt_dir.parent.resolve(strict=False) != expected_parent or not receipt_dir.name.startswith("phase13-production-minilm-"):
        raise ValueError("receipt directory must be a new target/phase13-production-minilm-* path")
    if receipt_dir.exists() or receipt_dir.is_symlink() or getattr(receipt_dir, "is_junction", lambda: False)():
        raise FileExistsError("refusing to overwrite an existing Phase 13 inference receipt directory")
    receipt_dir.mkdir()
    vector_bytes = struct.pack("<384f", *[float(value) for value in response["vector"]])
    try:
        commit = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"],
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL, timeout=5, check=True, text=True).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        commit = "unavailable"
    pins = []
    for relative, size, kind, digest in ASSETS:
        pins.append({"path": relative, "bytes": size, "digestKind": kind, "expectedDigest": digest,
                     "verifiedSha256": asset_digests[relative]})
    receipt = {
        "kind": "phase13-local-minilm-single-query",
        "recordedUtc": datetime.now(timezone.utc).isoformat(),
        "sourceCommit": commit,
        "implementation": {"workerSha256": hashlib.sha256(SCRIPT.read_bytes()).hexdigest(),
                           "launcherSha256": hashlib.sha256(Path(__file__).resolve().read_bytes()).hexdigest()},
        "assets": {"explicitAssetRoot": str(asset_root.resolve()), "pins": pins},
        "model": response["model"], "settings": response["settings"],
        "modelVersion": response["modelVersion"],
        "input": {"textHash": response["textHash"], "utf8Bytes": len(text_bytes),
                  "tokenCount": response["tokenCount"], "originalTokenCount": response["originalTokenCount"],
                  "truncated": response["truncated"]},
        "embedding": {"dimension": len(response["vector"]), "float32LittleEndianSha256": hashlib.sha256(vector_bytes).hexdigest()},
        "execution": {**execution, "deadlineSeconds": MAX_WALL_SECONDS, "memoryLimitBytes": MAX_MEMORY_BYTES,
                      "workerProcessLimit": 1, "exitCode": 0,
                      "networkControls": {"pythonSocketApis": "BLOCKED_IN_WORKER",
                                          "onnxRuntimeTelemetry": "DISABLED",
                                          "nativeOrOsNetworkEnforcement": "NOT_ENFORCED"}},
        "localOnly": True,
    }
    (receipt_dir / "worker.stdout.json").write_bytes(json.dumps(response, separators=(",", ":"),
                                                        allow_nan=False).encode("utf-8") + b"\n")
    (receipt_dir / "worker.stderr.log").write_bytes(stderr[:MAX_STDERR_BYTES])
    (receipt_dir / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return receipt_dir / "receipt.json"


def _validate_response(stdout: bytes, expected_hash: str) -> dict:
    if not stdout or len(stdout) > MAX_RESPONSE_BYTES or not stdout.endswith(b"\n"):
        raise ValueError("worker response is empty or outside protocol bounds")
    response = json.loads(stdout.decode("utf-8", errors="strict"))
    required = {"status", "textHash", "model", "settings", "modelVersion", "tokenCount",
                "originalTokenCount", "truncated", "vector"}
    if not isinstance(response, dict) or set(response) != required:
        raise ValueError("worker response has unknown or missing fields")
    if response["status"] != "OK" or response["textHash"] != expected_hash:
        raise ValueError("worker response status or text hash mismatch")
    expected_model = {"provider": "onnxruntime-cpu", "modelId": "sentence-transformers/all-MiniLM-L6-v2",
                      "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
                      "artifactSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
                      "licenseId": "Apache-2.0", "dimension": 384}
    expected_settings = {"normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": 256,
                         "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
                         "settingsHash": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"}
    if response["model"] != expected_model or response["settings"] != expected_settings:
        raise ValueError("worker response model/settings binding mismatch")
    if response["modelVersion"] != "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712":
        raise ValueError("worker response model version mismatch")
    vector = response["vector"]
    if not isinstance(vector, list) or len(vector) != 384 or any(
        isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value)
        for value in vector
    ):
        raise ValueError("worker response vector is not 384 finite values")
    norm = math.sqrt(sum(float(value) * float(value) for value in vector))
    if abs(norm - 1.0) > 1e-3:
        raise ValueError("worker response vector is not L2 normalized")
    if (isinstance(response["tokenCount"], bool) or not isinstance(response["tokenCount"], int)
            or not 1 <= response["tokenCount"] <= 256
            or isinstance(response["originalTokenCount"], bool)
            or not isinstance(response["originalTokenCount"], int)
            or response["originalTokenCount"] < response["tokenCount"]
            or not isinstance(response["truncated"], bool)
            or response["truncated"] != (response["originalTokenCount"] > 256)):
        raise ValueError("worker response token receipt is invalid")
    return response


def _job_object():
    if os.name != "nt":
        raise RuntimeError("bounded local inference requires Windows Job Object enforcement")

    class BasicLimit(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit", ctypes.c_longlong),
                    ("PerJobUserTimeLimit", ctypes.c_longlong),
                    ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t), ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD)]

    class IoCounters(ctypes.Structure):
        _fields_ = [(name, ctypes.c_ulonglong) for name in
                    ("ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
                     "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

    class ExtendedLimit(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", BasicLimit), ("IoInfo", IoCounters),
                    ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t)]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
    kernel.SetInformationJobObject.restype = wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel.TerminateJobObject.restype = wintypes.BOOL
    kernel.QueryInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID,
                                                  wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)]
    kernel.QueryInformationJobObject.restype = wintypes.BOOL
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    info = ExtendedLimit()
    info.BasicLimitInformation.LimitFlags = 0x00002000 | 0x00000200 | 0x00000008
    info.BasicLimitInformation.ActiveProcessLimit = 1
    info.JobMemoryLimit = MAX_MEMORY_BYTES
    if not kernel.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
        error = ctypes.get_last_error()
        kernel.CloseHandle(job)
        raise ctypes.WinError(error)
    return kernel, job, ExtendedLimit


def _run_bounded_child(command: list[str], request: bytes, expected_hash: str, *,
                      job_factory=_job_object, wall_seconds: int = MAX_WALL_SECONDS,
                      stdout_limit: int = MAX_RESPONSE_BYTES, stderr_limit: int = MAX_STDERR_BYTES) -> tuple[bytes, dict]:
    if len(request) > MAX_REQUEST_BYTES:
        raise ValueError("request exceeds the local protocol byte limit")
    if not 0 < stdout_limit <= MAX_RESPONSE_BYTES or not 0 < stderr_limit <= MAX_STDERR_BYTES:
        raise ValueError("child output bounds cannot exceed the protocol limits")
    kernel, job, info_type = job_factory()
    env = {key: value for key in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "USERPROFILE", "APPDATA", "LOCALAPPDATA")
           if (value := os.environ.get(key))}
    proc = None
    chunks = queue.Queue(maxsize=READ_QUEUE_CHUNKS)
    stop = threading.Event()
    threads: list[threading.Thread] = []
    started = time.monotonic()
    stdout = bytearray()
    stderr = bytearray()
    eof: set[int] = set()
    writer_done = False
    writer_error: BaseException | None = None
    overflow: int | None = None
    reader_error: BaseException | None = None
    stats = {"wallMillis": None, "peakMemoryBytes": None, "exitCode": None}

    def put(item):
        while not stop.is_set():
            try:
                chunks.put(item, timeout=0.1)
                return
            except queue.Full:
                continue

    def reader(index, pipe):
        try:
            while not stop.is_set():
                block = pipe.read1(READ_CHUNK_BYTES)
                if not block:
                    break
                put(("data", index, block))
        except BaseException as exc:
            put(("read-error", index, exc))
        finally:
            put(("eof", index, None))

    def writer():
        nonlocal writer_done, writer_error
        try:
            proc.stdin.write(b"GO\n" + request)
            proc.stdin.close()
        except BaseException as exc:
            writer_error = exc
        finally:
            writer_done = True
            put(("writer-done", -1, None))

    def terminate_owned(code: int) -> None:
        if proc is not None and proc.poll() is None:
            try:
                if not kernel.TerminateJobObject(job, code):
                    proc.kill()
            except Exception:
                proc.kill()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    try:
        proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, cwd=SCRIPT.parent, env=env)
        if not kernel.AssignProcessToJobObject(job, wintypes.HANDLE(proc._handle)):
            raise ctypes.WinError(ctypes.get_last_error())
        threads = [threading.Thread(target=reader, args=(0, proc.stdout), daemon=True),
                   threading.Thread(target=reader, args=(1, proc.stderr), daemon=True),
                   threading.Thread(target=writer, daemon=True)]
        for thread in threads:
            thread.start()
        deadline = time.monotonic() + wall_seconds
        while len(eof) < 2:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                terminate_owned(124)
                raise TimeoutError(f"local embedding exceeded the {wall_seconds} second wall bound")
            try:
                kind, index, payload = chunks.get(timeout=min(0.1, remaining))
            except queue.Empty:
                continue
            if kind == "eof":
                eof.add(index)
                continue
            if kind == "writer-done":
                continue
            if kind == "read-error":
                reader_error = payload
                terminate_owned(125)
                raise RuntimeError("bounded worker pipe read failed")
            target = stdout if index == 0 else stderr
            limit = stdout_limit if index == 0 else stderr_limit
            room = limit - len(target)
            if len(payload) > room:
                target.extend(payload[:max(0, room)])
                overflow = index
                terminate_owned(125)
                raise OutputLimitFailure("bounded worker exceeded its stdout or stderr byte limit")
            target.extend(payload)
        remaining = max(0.001, deadline - time.monotonic())
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            terminate_owned(124)
            raise TimeoutError(f"local embedding exceeded the {wall_seconds} second wall bound")
        if not writer_done or writer_error is not None:
            raise RuntimeError("bounded worker request pipe failed")
        if proc.returncode != 0:
            stats["exitCode"] = proc.returncode
            raise ChildFailure(proc.returncode)
        response = _validate_response(bytes(stdout), expected_hash)
        info = info_type()
        returned = wintypes.DWORD()
        if not kernel.QueryInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info), ctypes.byref(returned)):
            raise ctypes.WinError(ctypes.get_last_error())
        peak = int(info.PeakJobMemoryUsed)
        required_flags = 0x00002000 | 0x00000200 | 0x00000008
        if (peak <= 0 or peak > MAX_MEMORY_BYTES
                or int(info.JobMemoryLimit) != MAX_MEMORY_BYTES
                or int(info.BasicLimitInformation.ActiveProcessLimit) != 1
                or int(info.BasicLimitInformation.LimitFlags) & required_flags != required_flags):
            raise RuntimeError("Windows Job Object returned invalid peak memory evidence")
        stats.update({"exitCode": proc.returncode, "wallMillis": round((time.monotonic() - started) * 1000),
                      "peakMemoryBytes": peak, "configuredMemoryLimitBytes": int(info.JobMemoryLimit),
                      "activeProcessLimit": int(info.BasicLimitInformation.ActiveProcessLimit),
                      "jobLimitFlags": int(info.BasicLimitInformation.LimitFlags)})
        return bytes(stdout), stats, bytes(stderr)
    except BaseException:
        terminate_owned(125)
        raise
    finally:
        stop.set()
        if proc is not None and proc.poll() is None:
            terminate_owned(125)
        for thread in threads:
            thread.join(timeout=2)
        if proc is not None:
            for pipe in (proc.stdin, proc.stdout, proc.stderr):
                if pipe is not None:
                    try:
                        pipe.close()
                    except OSError:
                        pass
        kernel.CloseHandle(job)


def run(asset_root: Path, request: bytes) -> tuple[bytes, dict, dict[str, str], bytes]:
    from local_minilm_worker import parse_request, verify_assets
    _, _, text_hash = parse_request(request)
    if len(request) > MAX_REQUEST_BYTES:
        raise ValueError("request exceeds the local protocol byte limit")
    asset_digests = verify_assets(asset_root)
    command = [sys.executable, "-B", str(SCRIPT), "--asset-root", str(asset_root.resolve()),
               "--_worker", "--expected-text-hash", text_hash]
    stdout, execution, stderr = _run_bounded_child(command, request, text_hash)
    return stdout, execution, asset_digests, stderr


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Bounded single-query local MiniLM inference")
    parser.add_argument("--asset-root", required=True, type=Path)
    parser.add_argument("--receipt-dir", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        request = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
        response_bytes, execution, asset_digests, stderr = run(args.asset_root, request)
        response = _validate_response(response_bytes, __import__("local_minilm_worker").parse_request(request)[2])
        receipt = _write_receipt(args.receipt_dir, args.asset_root, request, response, execution, asset_digests, stderr)
        sys.stderr.write(f"receipt={receipt}\n")
        sys.stdout.buffer.write(response_bytes)
        sys.stdout.buffer.flush()
        return 0
    except ChildFailure as exc:
        sys.stderr.write("bounded local embedding failed: ChildFailure\n")
        return exc.exit_code
    except Exception as exc:
        # Never include query text, request bytes, or environment values.
        sys.stderr.write(f"bounded local embedding failed: {type(exc).__name__}\n")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
