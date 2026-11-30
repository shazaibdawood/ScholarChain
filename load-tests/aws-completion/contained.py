"""POSIX process supervision and immutable, redacted local result archives."""
from __future__ import annotations

import hashlib, json, multiprocessing as mp, os, re, signal, stat, time
from datetime import datetime, timezone
from pathlib import Path

TAIL = 2.0
QUERY_ID_RE = re.compile(r"^query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}$")
JOB_ID_RE = re.compile(r"^job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,95}$")
TRACE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,95}$")
SAFE_FIELDS = {"queryId", "jobId", "requestId", "traceId", "status"}

class ContainmentFailure(RuntimeError):
    pass

def _sha(data): return hashlib.sha256(data).hexdigest()

def _write_exclusive(path, payload):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(payload); f.flush(); os.fsync(f.fileno())

def _safe_dir(path, trusted_root):
    if os.name != "posix": raise ValueError("POSIX process containment is required")
    raw_root, raw_dest = Path(trusted_root), Path(path)
    if ".." in raw_root.parts or ".." in raw_dest.parts: raise ValueError("path traversal is not allowed")
    root = raw_root.absolute(); dest = raw_dest.absolute()
    try: rel = dest.relative_to(root)
    except ValueError: raise ValueError("evidence_dir must be beneath trusted_root")
    cur = root
    for part in (".",) + rel.parts:
        if part != ".": cur = cur / part
        try:
            st = os.lstat(cur)
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode): raise ValueError("unsafe evidence path")
        except FileNotFoundError: raise ValueError("trusted_root and evidence_dir must already exist")
    return dest

def _safe_projection(data, token):
    try: obj = json.loads(data.decode("utf-8"))
    except (UnicodeError, ValueError): return {}
    if not isinstance(obj, dict): return {}
    out = {}
    patterns = {"queryId": QUERY_ID_RE, "jobId": JOB_ID_RE, "requestId": REQUEST_ID_RE, "traceId": TRACE_ID_RE,
                "status": re.compile(r"^(?:HTTP|TIMEOUT|ERROR|done|accepted|queued|running|completed|failed)$")}
    for key in SAFE_FIELDS:
        value = obj.get(key)
        if isinstance(value, str) and len(value) <= 96 and patterns[key].fullmatch(value) and not (token and token in value):
            out[key] = value
    return out

def _child(transport, url, body, token, timeout, response_limit, headers, outfile, token_redaction):
    # All transport execution, including fakes, occurs in this supervised child.
    transport_started_utc = datetime.now(timezone.utc).isoformat()
    transport_started_monotonic = time.monotonic()
    try:
        status, payload = transport.perform(url, body, token, timeout, response_limit, headers)
        if not isinstance(payload, bytes) or len(payload) > response_limit: raise ValueError("response bound exceeded")
        row = {"status": "HTTP", "http_status": status, "response_bytes": len(payload),
               "raw_response_sha256": _sha(payload), "response_identity": _safe_projection(payload, token_redaction),
               "classification": "REDACTED_SAFE_PROJECTION_NOT_RAW"}
    except TimeoutError:
        row = {"status": "TIMEOUT", "remote_outcome": "UNCERTAIN"}
    except BaseException as exc:
        row = {"status": "ERROR", "failure": "TRANSPORT_ERROR", "error_type": type(exc).__name__, "remote_outcome": "UNCERTAIN"}
    transport_finished_monotonic = time.monotonic()
    transport_finished_utc = datetime.now(timezone.utc).isoformat()
    row.update({"transport_started_utc": transport_started_utc,
                "transport_finished_utc": transport_finished_utc,
                "transport_elapsed_monotonic_ms": round((transport_finished_monotonic-transport_started_monotonic)*1000, 3),
                "transport_clock": "child UTC wall clock and child time.monotonic; no clock synchronization asserted"})
    _write_exclusive(outfile, json.dumps(row, sort_keys=True, separators=(",", ":")).encode())

class HttpTransport:
    def perform(self, url, body, token, timeout, response_limit, headers):
        import ssl, urllib.error, urllib.request
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args, **kwargs): return None
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect(), urllib.request.HTTPSHandler(context=ssl.create_default_context()))
        req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type":"application/json", "Authorization":"Bearer "+token, **headers})
        try:
            with opener.open(req, timeout=timeout) as response:
                payload = response.read(response_limit + 1)
                if len(payload) > response_limit: raise ValueError("response bound exceeded")
                return response.status, payload
        except urllib.error.HTTPError as exc: return exc.code, b""

class FakeTransport:
    def __init__(self, handler): self.handler = handler
    def perform(self, url, body, token, timeout, response_limit, headers):
        return self.handler(url, body, token, timeout, headers)

def execute(plan, transport, token, body, url, canonical_input, utc_now):
    if os.name != "posix" or "fork" not in mp.get_all_start_methods():
        raise ValueError("POSIX fork process containment unavailable")
    root = plan.get("trusted_root") or str(Path(__file__).resolve().parents[2])
    directory = _safe_dir(plan["evidence_dir"], root)
    run_dir = directory / plan["run_id"]
    os.mkdir(run_dir, 0o700)  # exclusive: no existing run is reused
    _write_exclusive(run_dir / "initial-receipt.json", json.dumps({"run_id": plan["run_id"], "input_sha256": plan["input_sha256"], "state": "STARTED"}, sort_keys=True).encode())
    n, concurrency, duration = plan["requests"], plan["concurrency"], plan["deadline_seconds"]
    started = time.monotonic(); deadline = started + duration; stamp = utc_now(); rows = {}; active = {}; next_id = 0; archive_failure = False
    ctx = mp.get_context("fork")
    while (next_id < n or active) and time.monotonic() < deadline and not archive_failure:
        while next_id < n and len(active) < concurrency and time.monotonic() < deadline:
            i = next_id; next_id += 1; rid = f"sc-{plan['run_id']}-{i}"; path = run_dir / f"request-{i:05d}.json"
            headers = {"Idempotency-Key": rid, "X-Request-ID": rid, "X-Trace-ID": rid}
            admission_monotonic = time.monotonic()
            admission_offset_ms = round((admission_monotonic-started)*1000, 3)
            admission_utc = utc_now()
            proc = None
            try:
                proc = ctx.Process(target=_child, args=(transport, url, body, token, min(60, max(.001, deadline-time.monotonic())), plan["response_limit_bytes"], headers, str(path), token))
                proc.start()
                active[i] = (proc, path, admission_monotonic, rid, admission_utc, admission_offset_ms)
            except BaseException as exc:
                if proc is not None and getattr(proc, "pid", None) is not None:
                    active[i] = (proc, path, admission_monotonic, rid, admission_utc, admission_offset_ms)
                else:
                    rows[i] = {"index":i,"status":"ERROR","failure":"TRANSPORT_START_FAILED","remote_outcome":"NOT_SENT","error_type":type(exc).__name__}
        for i, (proc, path, began, rid, admission_utc, admission_offset_ms) in list(active.items()):
            if not proc.is_alive():
                proc.join(0)
                try: row = json.loads(path.read_text("utf-8"))
                except (OSError, ValueError):
                    row = {"status":"ERROR","failure":"CHILD_RESULT_UNAVAILABLE","remote_outcome":"UNCERTAIN"}
                    archive_failure = True
                rows[i] = {"index":i,"request_id":rid,"trace_id":rid,"started_utc":admission_utc,
                           "admission_utc":admission_utc,"admission_monotonic_offset_ms":admission_offset_ms,
                           **row,"process_supervision_elapsed_monotonic_ms":round((time.monotonic()-began)*1000,3)}
                active.pop(i)
        time.sleep(.002)
    pending = list(active.items())
    for _, (proc, _, _, _, _, _) in pending:
        if proc.is_alive(): proc.terminate()
    kill_at = time.monotonic() + TAIL
    for _, (proc, _, _, _, _, _) in pending: proc.join(max(0, kill_at-time.monotonic()))
    for i, (proc, path, began, rid, admission_utc, admission_offset_ms) in pending:
        if proc.is_alive() and hasattr(proc, "kill"): proc.kill()
    for i, (proc, path, began, rid, admission_utc, admission_offset_ms) in pending:
        proc.join(max(0, kill_at-time.monotonic()))
        if proc.is_alive(): raise ContainmentFailure("worker remains alive; unfinished requests have uncertain remote outcome")
        rows[i] = {"index":i,"status":"TIMEOUT","failure":"GLOBAL_DEADLINE","remote_outcome":"UNCERTAIN","request_id":rid,
                   "started_utc":admission_utc,"admission_utc":admission_utc,"admission_monotonic_offset_ms":admission_offset_ms,
                   "process_supervision_elapsed_monotonic_ms":round((time.monotonic()-began)*1000,3)}
    for i in range(next_id,n): rows[i] = {"index":i,"status":"NOT_SENT_ARCHIVE_FAILURE" if archive_failure else "NOT_SENT_DEADLINE","remote_outcome":"NOT_SENT"}
    result = {"schema":"scholarchain-http-load-v3","classification":"LOCAL_DRIVER_RESULT_NOT_AWS_EVIDENCE","run_id":plan["run_id"],"scenario_id":plan["scenario_id"],"mode":"UNVERIFIED_REQUESTED_MODE","requested_mode":plan["mode"],"requests_planned":n,"requests_recorded":n,"concurrency":concurrency,"concurrency_levels":plan["concurrency_levels"],"started_utc":stamp,"finished_utc":utc_now(),"elapsed_monotonic_ms":round((time.monotonic()-started)*1000,3),"workload_deadline_seconds":duration,"shutdown_tail_limit_seconds":TAIL,"input_sha256":plan["input_sha256"],"source_sha256":plan["source_sha256"],"request_body_sha256":_sha(body),"results":[rows[i] for i in range(n)]}
    encoded = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    try:
        _write_exclusive(run_dir / "final-result.json", encoded)
    except OSError as exc:
        partial = {"run_id": plan["run_id"], "input_sha256": plan["input_sha256"], "requests_planned": n,
                   "requests_recorded": len(rows) + (n-next_id), "archive_error": type(exc).__name__,
                   "results": [rows[i] for i in sorted(rows)], "durable": False}
        try: _write_exclusive(run_dir / "partial-result.json", json.dumps(partial, sort_keys=True, separators=(",", ":")).encode())
        except OSError: pass
        raise ContainmentFailure("final archive write failed; request outcomes may be uncertain") from None
    return result
