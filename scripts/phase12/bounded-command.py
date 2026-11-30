#!/usr/bin/env python3
"""Run one external command with immutable, per-invocation evidence files."""
import argparse
import subprocess
import sys
import os
import signal
import time
import math
import selectors
import threading
from pathlib import Path


def stop_and_reap(child, deadline):
    """Best-effort process-group stop with every wait bounded by the owner deadline."""
    failures = []
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError as exc:
        failures.append(f"process-group stop {type(exc).__name__}")
    try:
        child.wait(timeout=max(0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired:
        failures.append("child reap deadline expired")
    except OSError as exc:
        failures.append(f"child reap {type(exc).__name__}")
    return failures


def _static_credential_mode(assignments):
    """True only for explicit static credentials with isolated NUL config files."""
    return (
        all(type(assignments.get(name)) is str and assignments.get(name)
            and "\x00" not in assignments.get(name)
            and "\r" not in assignments.get(name) and "\n" not in assignments.get(name) for name in
            ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"))
        and assignments.get("AWS_CONFIG_FILE", "").upper() == "NUL"
        and assignments.get("AWS_SHARED_CREDENTIALS_FILE", "").upper() == "NUL"
        and not assignments.get("AWS_PROFILE", "")
        and not assignments.get("AWS_DEFAULT_PROFILE", "")
    )


def _native_windows_run(command, stdout_path, stderr_path, deadline, byte_limit):
    """Reuse pinned phase12 Windows env/tool pins; contain each child in a job."""
    import importlib.util
    helper = Path(__file__).with_name("windows-runtime-context.py")
    expected = "e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19"
    digest = __import__("hashlib").sha256(helper.read_bytes()).hexdigest()
    if digest != expected:
        print("ERROR: pinned Windows runtime context changed", file=sys.stderr)
        return 125
    spec = importlib.util.spec_from_file_location("phase12_windows_plan_runtime", helper)
    if spec is None or spec.loader is None:
        print("ERROR: pinned Windows runtime context unavailable", file=sys.stderr)
        return 125
    module = importlib.util.module_from_spec(spec)
    bytecode_policy = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = bytecode_policy
    for name in ("python", "aws", "terraform", "git"):
        path, expected_hash = module.BINARIES[name]
        tool = Path(path)
        if not tool.is_file() or module.sha(tool) != expected_hash:
            print("ERROR: pinned Windows tool unavailable: " + name, file=sys.stderr)
            return 125

    # `env -i KEY=value ... COMMAND` is declarative environment input here;
    # don't execute a shell utility or permit shell syntax.
    assignments = {}
    argv = list(command)
    if len(argv) >= 2 and Path(argv[0]).name.lower() in {"env", "env.exe"} and argv[1] == "-i":
        argv = argv[2:]
        while argv and "=" in argv[0] and not argv[0].startswith("="):
            key, value = argv.pop(0).split("=", 1)
            if not key or not key.replace("_", "a").isalnum():
                print("ERROR: invalid child environment assignment", file=sys.stderr)
                return 125
            assignments[key] = value
        if not argv:
            print("ERROR: empty native Windows child command", file=sys.stderr)
            return 125
    # Static request credentials are authoritative only with the closed NUL
    # config pair. In that mode, profile selectors must not leak back in from
    # windows_env (or the caller's process environment).
    static_credential_mode = _static_credential_mode(assignments)
    profile = assignments.get("AWS_PROFILE", os.environ.get("AWS_PROFILE", ""))
    region = assignments.get("AWS_REGION", os.environ.get("AWS_REGION", ""))
    tf_data = assignments.get("TF_DATA_DIR", os.environ.get("TF_DATA_DIR", ""))
    env = module.windows_env(profile, region, tf_data)
    cygpath = Path(r"C:\Program Files\Git\usr\bin\cygpath.exe")
    cygpath_sha = "8b6f1f10f36ca370f20d8f155c5ce6f333a2fb65887d14a980909d1d843da537"
    if not cygpath.is_file() or __import__("hashlib").sha256(cygpath.read_bytes()).hexdigest() != cygpath_sha:
        print("ERROR: pinned MSYS path converter unavailable", file=sys.stderr)
        return 125
    for key, value in assignments.items():
        # The profile helper supplies the pinned native PATH. Caller PATH is
        # a POSIX Git Bash list and must never replace it in a native child.
        if key == "PATH":
            continue
        if __import__("re").match(r"^/[A-Za-z]/", value):
            result = subprocess.run([str(cygpath), "-w", value],
                                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                    timeout=5, check=False, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            if result.returncode:
                print("ERROR: bounded MSYS assignment conversion failed", file=sys.stderr)
                return 125
            value = result.stdout.decode("utf-8", "strict").strip()
        if key == "TF_CLI_CONFIG_FILE" and value == "/dev/null":
            value = "NUL"
        env[key] = value
    if static_credential_mode:
        for name in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SDK_LOAD_CONFIG"):
            env.pop(name, None)
    env["HOME"] = env.get("USERPROFILE", os.environ.get("USERPROFILE", ""))
    if not env.get("USERPROFILE") or not env.get("HOME") or not env.get("SystemRoot"):
        print("ERROR: native Windows profile/home context unavailable", file=sys.stderr)
        return 125

    executable = Path(argv[0]).name.lower()
    if executable in {"python3", "python3.exe", "python.exe"}:
        argv[0] = module.BINARIES["python"][0]
    elif executable in {"aws", "aws.exe"}:
        argv[0] = module.BINARIES["aws"][0]
    elif executable in {"terraform", "terraform.exe"}:
        argv[0] = module.BINARIES["terraform"][0]
    else:
        print("ERROR: native Windows bounded command is outside the Python/AWS/Terraform allowlist", file=sys.stderr)
        return 125

    # Convert only MSYS drive paths to native paths before CreateProcess.
    converted = []
    for item in argv:
        prefix, value = (item.split("=", 1) if "=" in item and item.startswith("-") else ("", item))
        if item == "PATH" or (not prefix and item.startswith("PATH=")):
            value = item.split("=", 1)[1]
            result = subprocess.run([str(cygpath), "-p", "-w", value], stdin=subprocess.DEVNULL,
                                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5,
                                    check=False, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            if result.returncode:
                print("ERROR: bounded MSYS path conversion failed", file=sys.stderr)
                return 125
            value = result.stdout.decode("utf-8", "strict").strip()
            converted.append("PATH=" + value)
            continue
        if __import__("re").match(r"^/[A-Za-z]/", value):
            result = subprocess.run([str(cygpath), "-w", value], stdin=subprocess.DEVNULL,
                                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5,
                                    check=False, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            if result.returncode:
                print("ERROR: bounded MSYS path conversion failed", file=sys.stderr)
                return 125
            value = result.stdout.decode("utf-8", "strict").strip()
        converted.append(prefix + "=" + value if prefix else value)
    import ctypes
    from ctypes import wintypes
    class BasicLimit(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit", ctypes.c_longlong), ("PerJobUserTimeLimit", ctypes.c_longlong), ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t), ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD), ("Affinity", ctypes.c_size_t), ("PriorityClass", wintypes.DWORD), ("SchedulingClass", wintypes.DWORD)]
    class IoCounters(ctypes.Structure):
        _fields_ = [(name, ctypes.c_ulonglong) for name in ("ReadOperationCount", "WriteOperationCount", "OtherOperationCount", "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]
    class ExtendedLimit(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", BasicLimit), ("IoInfo", IoCounters), ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t), ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t)]
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]; kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]; kernel.SetInformationJobObject.restype = wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]; kernel.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]; kernel.TerminateJobObject.restype = wintypes.BOOL
    kernel.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]; kernel.TerminateProcess.restype = wintypes.BOOL
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]; kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]; kernel.CloseHandle.restype = wintypes.BOOL
    job = kernel.CreateJobObjectW(None, None)
    if not job:
        print("ERROR: Windows job creation failed", file=sys.stderr); return 125
    info = ExtendedLimit(); info.BasicLimitInformation.LimitFlags = 0x00002000
    if not kernel.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
        kernel.CloseHandle(job); print("ERROR: Windows job containment setup failed", file=sys.stderr); return 125
    output = [bytearray(), bytearray()]
    overflow = threading.Event(); read_error = threading.Event(); eof = [threading.Event(), threading.Event()]
    lock = threading.Lock(); child = None; readers = []
    handles = []
    cleanup_uncertain = False
    def terminate_and_reap(exit_code):
        """Stop the job and prove the owned leader is reaped within a fixed bound."""
        job_stopped = bool(kernel.TerminateJobObject(job, exit_code))
        teardown_deadline = time.monotonic() + 5.0
        if child is not None and child.poll() is None:
            try: child.wait(timeout=min(1.0, max(0.0, teardown_deadline-time.monotonic())))
            except subprocess.TimeoutExpired: pass
            except OSError: pass
        if child is not None and child.poll() is None:
            try: child.kill()
            except OSError: pass
            try: child.wait(timeout=min(1.0, max(0.0, teardown_deadline-time.monotonic())))
            except subprocess.TimeoutExpired: pass
            except OSError: pass
        if child is not None and child.poll() is None:
            process_handle = wintypes.HANDLE(child._handle)
            try: kernel.TerminateProcess(process_handle, exit_code)
            except OSError: pass
            remaining_ms = max(0, min(2000, int((teardown_deadline-time.monotonic())*1000)))
            try: kernel.WaitForSingleObject(process_handle, remaining_ms)
            except OSError: pass
            try: child.wait(timeout=min(1.0, max(0.0, teardown_deadline-time.monotonic())))
            except subprocess.TimeoutExpired: pass
            except OSError: pass
        reaped = child is None or child.poll() is not None
        if not reaped:
            print("ERROR: Windows cleanup UNCERTAIN; child could not be reaped", file=sys.stderr)
        elif not job_stopped:
            print("ERROR: Windows cleanup UNCERTAIN; job termination failed, leader reaped; kill-on-close fallback required", file=sys.stderr)
        return reaped and job_stopped
    try:
        handles = [stdout_path.open("xb"), stderr_path.open("xb")]
        # Python on Windows does not expose CREATE_SUSPENDED on every build.
        # Use the documented Win32 flag explicitly; starting unsuspended would
        # let the child run before it is assigned to the containment job.
        WIN32_CREATE_SUSPENDED = 0x00000004
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) | WIN32_CREATE_SUSPENDED
        child = subprocess.Popen(converted, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 env=env, close_fds=True, creationflags=flags)
        if not kernel.AssignProcessToJobObject(job, wintypes.HANDLE(child._handle)):
            # Assignment failure means the suspended process is not owned by
            # this job. Terminate the Popen process handle directly and reap it
            # before closing the pipes; TerminateJobObject alone cannot reach it.
            try:
                child.kill()
            except OSError:
                pass
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    kernel.TerminateProcess(wintypes.HANDLE(child._handle), 125)
                    kernel.WaitForSingleObject(wintypes.HANDLE(child._handle), 5000)
                finally:
                    try: child.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        print("ERROR: unassigned Windows child could not be reaped", file=sys.stderr)
                        return 125
            finally:
                for stream in (child.stdout, child.stderr):
                    if stream is not None:
                        try: stream.close()
                        except OSError: pass
            print("ERROR: Windows job assignment failed; suspended child terminated and reaped", file=sys.stderr); return 125
        ntdll = ctypes.WinDLL("ntdll", use_last_error=True); resume = ntdll.NtResumeProcess
        resume.argtypes = [wintypes.HANDLE]; resume.restype = wintypes.LONG
        if resume(wintypes.HANDLE(child._handle)) != 0:
            if not terminate_and_reap(125): cleanup_uncertain = True
            print("ERROR: suspended Windows child resume failed", file=sys.stderr); return 125
        def drain(index, stream):
            try:
                while True:
                    block = stream.read(8192)
                    if not block: break
                    with lock:
                        room = byte_limit - len(output[0]) - len(output[1])
                        if room > 0: output[index].extend(block[:room])
                        if len(block) > room: overflow.set()
            except BaseException: read_error.set()
            finally: eof[index].set()
        readers = [threading.Thread(target=drain, args=(0, child.stdout), daemon=True), threading.Thread(target=drain, args=(1, child.stderr), daemon=True)]
        for thread in readers: thread.start()
        timed_out = False
        while child.poll() is None or not all(event.is_set() for event in eof):
            if overflow.is_set() or read_error.is_set():
                if not terminate_and_reap(125): cleanup_uncertain = True; return 125
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                if not terminate_and_reap(124): cleanup_uncertain = True; return 125
                break
            time.sleep(min(0.02, remaining))
        try: child.wait(timeout=max(0.1, min(5.0, deadline-time.monotonic())))
        except subprocess.TimeoutExpired:
            if not terminate_and_reap(125): cleanup_uncertain = True
            return 125
        for thread in readers: thread.join(timeout=2)
        if any(thread.is_alive() for thread in readers) or read_error.is_set():
            print("ERROR: Windows child pipe cleanup failed", file=sys.stderr); return 125
        for handle, data in zip(handles, output):
            handle.write(data); handle.flush(); os.fsync(handle.fileno())
        for handle in handles: handle.close()
        handles.clear()
        if timed_out:
            print("ERROR: bounded command deadline expired; entire Windows job terminated", file=sys.stderr); return 124
        if overflow.is_set():
            print("ERROR: bounded command output cap exceeded; entire Windows job terminated", file=sys.stderr); return 125
        return child.returncode
    except OSError as exc:
        print("ERROR: native Windows bounded runner failed ("+type(exc).__name__+")", file=sys.stderr); return 127 if child is None else 125
    finally:
        if child is not None and child.poll() is None:
            if not terminate_and_reap(125): cleanup_uncertain = True
        if not kernel.CloseHandle(job):
            print("ERROR: Windows cleanup UNCERTAIN; Job Object close failed", file=sys.stderr)
            cleanup_uncertain = True
        for thread in readers: thread.join(timeout=0.5)
        if child is not None:
            for stream in (child.stdout, child.stderr):
                if stream is not None:
                    try: stream.close()
                    except OSError: pass
        for thread in readers: thread.join(timeout=0.5)
        for handle in handles:
            try: handle.close()
            except OSError: pass
        if cleanup_uncertain:
            raise SystemExit(125)



def timeout_within_cap(timeout, maximum):
    return maximum in (900, 1800) and 0 < timeout <= maximum


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--timeout", type=float, required=True)
    p.add_argument("--max-timeout", type=int, choices=(900, 1800), default=900)
    p.add_argument("--deadline", type=float, help="shared absolute time.monotonic() deadline")
    p.add_argument("--stdout", required=True)
    p.add_argument("--stderr", required=True)
    p.add_argument("--max-output-bytes", type=int, help="aggregate stdout/stderr byte cap")
    p.add_argument("command", nargs=argparse.REMAINDER)
    a = p.parse_args()
    if not timeout_within_cap(a.timeout, a.max_timeout) or not a.command or a.command[0] != "--" or len(a.command) < 2:
        p.error("timeout must fit the finite selected maximum, with -- and a command")
    if a.deadline is not None and not math.isfinite(a.deadline):
        p.error("deadline must be finite")
    if a.max_output_bytes is not None and not 1024 <= a.max_output_bytes <= 50_000_000:
        p.error("max-output-bytes must be from 1024 through 50000000")
    deadline = min(time.monotonic() + a.timeout, a.deadline) if a.deadline is not None else time.monotonic() + a.timeout
    work_deadline = deadline - min(0.1, a.timeout * 0.1)
    if deadline <= time.monotonic():
        print("ERROR: shared command deadline expired before launch; outcome uncertain", file=sys.stderr)
        return 124
    if os.name == "nt":
        cygpath = Path(r"C:\Program Files\Git\usr\bin\cygpath.exe")
        expected_cygpath = "8b6f1f10f36ca370f20d8f155c5ce6f333a2fb65887d14a980909d1d843da537"
        if not cygpath.is_file() or __import__("hashlib").sha256(cygpath.read_bytes()).hexdigest() != expected_cygpath:
            print("ERROR: pinned MSYS path converter unavailable", file=sys.stderr)
            return 125
        converted_paths = []
        for value in (a.stdout, a.stderr):
            if __import__("re").match(r"^/[A-Za-z]/", value):
                result = subprocess.run([str(cygpath), "-w", value], stdin=subprocess.DEVNULL,
                                        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5,
                                        check=False, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                if result.returncode:
                    print("ERROR: bounded evidence path conversion failed", file=sys.stderr)
                    return 125
                value = result.stdout.decode("utf-8", "strict").strip()
            converted_paths.append(Path(value).absolute())
        paths = converted_paths
    else:
        paths = [Path(a.stdout).absolute(), Path(a.stderr).absolute()]
    if paths[0] == paths[1]:
        p.error("stdout and stderr evidence paths must differ")
    # Reject every existing symlink component before creating either evidence file.
    for path in paths:
        for component in (path, *path.parents):
            if component.is_symlink():
                print(f"ERROR: evidence path has symlink component: {component}", file=sys.stderr)
                return 125
    if os.name == "nt":
        return _native_windows_run(a.command[1:], paths[0], paths[1], work_deadline, a.max_output_bytes or 50_000_000)
    if os.name != "posix":
        print("ERROR: bounded process-tree containment is unsupported on this platform", file=sys.stderr)
        return 125
    handles = []
    try:
        for path in paths:
            if path.is_symlink():
                raise OSError(f"evidence path is symlinked: {path}")
            handles.append(path.open("xb"))
    except OSError as exc:
        for handle in handles:
            handle.close()
        print(f"ERROR: cannot create immutable evidence: {exc}", file=sys.stderr)
        return 125
    child = None
    selector = None
    previous_sigterm = signal.getsignal(signal.SIGTERM)

    def interrupt_on_sigterm(signum, frame):
        raise KeyboardInterrupt("SIGTERM")

    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            print("ERROR: command deadline expired before launch; mutation outcome uncertain", file=sys.stderr)
            return 124
        # Keep termination signals inside this owner's cleanup path while its
        # process group is live. The prior handler is restored in finally.
        signal.signal(signal.SIGTERM, interrupt_on_sigterm)
        child = subprocess.Popen(a.command[1:], stdin=subprocess.DEVNULL,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 start_new_session=True)
        selector = selectors.DefaultSelector()
        selector.register(child.stdout, selectors.EVENT_READ, handles[0])
        selector.register(child.stderr, selectors.EVENT_READ, handles[1])
        total = 0
        capped = timed_out = False
        while selector.get_map():
            if child.poll() is not None:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            remaining = work_deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            for key, _ in selector.select(min(0.25, remaining)):
                chunk = os.read(key.fd, 65536)
                if not chunk:
                    selector.unregister(key.fileobj)
                    key.fileobj.close()
                    continue
                room = a.max_output_bytes - total if a.max_output_bytes is not None else len(chunk)
                if room <= 0:
                    capped = True
                    break
                key.data.write(chunk[:room])
                total += min(len(chunk), room)
                if len(chunk) > room:
                    capped = True
                    break
            if capped:
                break
        if timed_out or capped:
            cleanup = stop_and_reap(child, deadline)
            if selector:
                for key in list(selector.get_map().values()):
                    selector.unregister(key.fileobj)
                    key.fileobj.close()
                selector.close()
            reason = "output cap exceeded" if capped else "command deadline expired"
            print(f"ERROR: {reason}; outcome may be uncertain", file=sys.stderr)
            if cleanup:
                print("ERROR: cleanup failures: " + "; ".join(cleanup), file=sys.stderr)
            return 125 if capped or cleanup else 124
        try:
            code = child.wait(timeout=max(0, work_deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            cleanup = stop_and_reap(child, deadline)
            print("ERROR: command deadline expired; outcome may be uncertain", file=sys.stderr)
            if cleanup:
                print("ERROR: cleanup failures: " + "; ".join(cleanup), file=sys.stderr)
            return 125 if cleanup else 124
        selector.close()
        # A successful leader may leave descendants holding evidence handles.
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        if time.monotonic() >= deadline:
            print("ERROR: deadline expired during final process-tree check; mutation outcome may be uncertain", file=sys.stderr)
            return 124
        close_failures = []
        for handle in handles:
            try:
                handle.close()
            except OSError as exc:
                close_failures.append(type(exc).__name__)
        handles.clear()
        if close_failures:
            print(f"ERROR: evidence finalization failed after command exit {code} ({', '.join(close_failures)}); outcome may be uncertain", file=sys.stderr)
            return 125
        return code
    except KeyboardInterrupt as exc:
        if child is None:
            print("ERROR: interrupted before command launch", file=sys.stderr)
            return 130
        cleanup = stop_and_reap(child, deadline)
        if selector:
            try:
                for key in list(selector.get_map().values()):
                    selector.unregister(key.fileobj)
                    key.fileobj.close()
                selector.close()
            except OSError as close_exc:
                cleanup.append(f"selector close {type(close_exc).__name__}")
        print(f"ERROR: command interrupted after launch ({exc}); outcome may be uncertain", file=sys.stderr)
        if cleanup:
            print("ERROR: cleanup failures: " + "; ".join(cleanup), file=sys.stderr)
        return 125
    except OSError as exc:
        if child is None:
            print(f"ERROR: command could not be started ({type(exc).__name__})", file=sys.stderr)
            return 127
        cleanup = stop_and_reap(child, deadline)
        if selector:
            try:
                selector.close()
            except OSError as close_exc:
                cleanup.append(f"selector close {type(close_exc).__name__}")
        print(f"ERROR: command runner failed after launch ({type(exc).__name__}); outcome may be uncertain", file=sys.stderr)
        if cleanup:
            print("ERROR: cleanup failures: " + "; ".join(cleanup), file=sys.stderr)
        return 125
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)
        for handle in handles:
            try:
                handle.close()
            except OSError as exc:
                print(f"ERROR: evidence close failed ({type(exc).__name__}); command outcome may be uncertain", file=sys.stderr)


if __name__ == "__main__":
    raise SystemExit(main())
