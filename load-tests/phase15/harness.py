"""Bounded, offline scripted harness. Every emitted sample is synthetic test data."""
import asyncio
import hashlib
import json
import os
import re
import stat
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "load-tests" / "phase15" / "test-output"
BASELINE_COMMIT = "6addf125cceada8a12565105b7ef22ce6ebb698e"
class HarnessError(ValueError):
    pass

def _utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")

def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

def _check_config(c):
    keys = {"schema", "designation", "requests", "concurrency", "operationDelayMs", "outcomes", "operationTimeoutMs", "runTimeoutMs", "maxFailures", "maxOutputBytes", "warmupCount"}
    if type(c) is not dict or set(c) != keys or c.get("schema") != "phase15-scripted-v1" or c.get("designation") != "SYNTHETIC TEST DATA":
        raise HarnessError("strict synthetic config schema required")
    bounds = (("requests",1,200),("concurrency",1,50),("operationDelayMs",0,5000),("operationTimeoutMs",1,10000),("runTimeoutMs",1,30000),("maxFailures",0,200),("maxOutputBytes",1024,2_000_000),("warmupCount",0,100))
    for key, low, high in bounds:
        if type(c[key]) is not int or not low <= c[key] <= high:
            raise HarnessError("invalid bound: " + key)
    outcomes = c["outcomes"]
    if type(outcomes) is not list or not 1 <= len(outcomes) <= 200 or any(type(x) is not str or x not in ("success", "error") for x in outcomes):
        raise HarnessError("invalid outcomes")
    if c["warmupCount"] >= c["requests"]:
        raise HarnessError("warmupCount must be less than requests")
    # Conservative per-operation reservation prevents a byte limit from discarding measurements.
    if 4096 + c["requests"] * 1024 > c["maxOutputBytes"]:
        raise HarnessError("maxOutputBytes cannot conservatively hold bounded receipt")

def _safe_output(output_dir):
    allowed = Path(OUT).absolute()
    candidate = Path(output_dir).absolute()
    try:
        if os.path.commonpath((str(allowed), str(candidate))) != str(allowed):
            raise HarnessError("output outside fixed test-output subtree")
    except ValueError as exc:
        raise HarnessError("output outside fixed test-output subtree") from exc
    # Inspect the lexical, unresolved path and every ancestor first. Windows junctions/reparse
    # points may not report as symlinks, so inspect the reparse attribute as well.
    cur = candidate
    while True:
        try:
            info = cur.lstat()
        except FileNotFoundError:
            info = None
        if info is not None:
            attrs = getattr(info, "st_file_attributes", 0)
            reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
            if stat.S_ISLNK(info.st_mode) or attrs & reparse:
                raise HarnessError("symlink/reparse output path refused")
        if cur == cur.parent:
            break
        cur = cur.parent
    resolved = candidate.resolve(strict=False)
    if resolved != allowed and allowed not in resolved.parents:
        raise HarnessError("resolved output outside fixed test-output subtree")
    return candidate

def _save(raw, output_dir, max_bytes):
    encoded = (_canonical(raw) + b"\n")
    if len(encoded) > max_bytes:
        # Never emit a success-shaped receipt after dropping observations. Preflight
        # reserves 4096 + 1024 bytes per planned row; an invariant failure is explicit.
        raise HarnessError("receipt exceeded reserved output bound; no completed receipt emitted")
    name = f"run-{raw['runId']}-attempt-{raw['attemptId']}.json"
    if not re.fullmatch(r"run-[0-9a-f-]{36}-attempt-[0-9a-f-]{36}\.json", name):
        raise HarnessError("unsafe output name")
    fd = os.open(output_dir / name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        # Keep partial files as evidence; never unlink or overwrite a failed attempt.
        raise
    return output_dir / name

async def run(c, output_dir=None):
    _check_config(c)
    # Detach mutable caller state before any await/task creation. This snapshot
    # drives execution and all config/input provenance hashes.
    c = json.loads(_canonical(c).decode("utf-8"))
    _check_config(c)
    target = _safe_output(OUT if output_dir is None else output_dir)
    # All fallible preflight is complete before creating output or starting operations.
    target.mkdir(parents=True, exist_ok=True)
    _safe_output(target)
    run_id, attempt_id = str(uuid.uuid4()), str(uuid.uuid4())
    start_utc, start_ns = _utc(), time.monotonic_ns()
    clock_resolution = max(1, int(time.get_clock_info("monotonic").resolution * 1_000_000_000))
    rows, active, peak, failures = [], 0, 0, 0
    admitted = 0
    active_tasks = set()
    stop_reason = "completed"
    stop_admission = asyncio.Event()
    warmup_gate = asyncio.Event()
    warmups_left = c["warmupCount"]
    if warmups_left == 0:
        warmup_gate.set()
    semaphore = asyncio.Semaphore(c["concurrency"])
    loop = asyncio.get_running_loop()

    async def one(i):
        nonlocal active, peak, failures, admitted, warmups_left, measure_start_ns
        before_ns = time.monotonic_ns()
        try:
            if i >= c["warmupCount"]:
                await warmup_gate.wait()
            async with semaphore:
                if stop_admission.is_set():
                    return None
                admitted += 1
                active += 1
                active_tasks.add(asyncio.current_task())
                peak = max(peak, active)
                before_ns = time.monotonic_ns()
                try:
                    async with asyncio.timeout(c["operationTimeoutMs"] / 1000):
                        await asyncio.sleep(c["operationDelayMs"] / 1000)
                    status = c["outcomes"][i % len(c["outcomes"])]
                    uncertain = False
                except TimeoutError:
                    status, uncertain = "timeout", True
                except asyncio.CancelledError:
                    end_ns = time.monotonic_ns()
                    return {"sampleId":str(i),"logicalId":str(i),"atUtc":_utc(),"startMonotonicNs":before_ns,"endMonotonicNs":end_ns,"durationMs":max(0,(end_ns-before_ns)/1_000_000),"status":"cancelled","attempts":1,"warmup":i<c["warmupCount"],"uncertainOutcome":True}
                finally:
                    active -= 1
                    active_tasks.discard(asyncio.current_task())
        except asyncio.CancelledError:
            cancellation_ns = time.monotonic_ns()
            return {"sampleId":str(i),"logicalId":str(i),"atUtc":_utc(),"startMonotonicNs":cancellation_ns,"endMonotonicNs":cancellation_ns,"durationMs":0.0,"status":"not-started","attempts":0,"warmup":i<c["warmupCount"],"uncertainOutcome":False}
        end_ns = time.monotonic_ns()
        row = {"sampleId":str(i),"logicalId":str(i),"atUtc":_utc(),"startMonotonicNs":before_ns,"endMonotonicNs":end_ns,"durationMs":max(0,(end_ns-before_ns)/1_000_000),"status":status,"attempts":1,"warmup":i<c["warmupCount"],"uncertainOutcome":uncertain}
        if status != "success":
            failures += 1
            if c["maxFailures"] == 0 or failures >= max(1, c["maxFailures"]):
                stop_admission.set()
        if i < c["warmupCount"]:
            warmups_left -= 1
            if warmups_left == 0:
                measure_start_ns = time.monotonic_ns()
                warmup_gate.set()
        return row

    tasks = [asyncio.create_task(one(i)) for i in range(c["requests"])]
    measure_start_ns = None
    if c["warmupCount"] == 0:
        measure_start_ns = time.monotonic_ns()
    stop_task = asyncio.create_task(stop_admission.wait())
    done_task = asyncio.gather(*tasks, return_exceptions=True)
    timeout_task = asyncio.create_task(asyncio.sleep(c["runTimeoutMs"] / 1000))
    try:
        done, _ = await asyncio.wait((done_task, timeout_task, stop_task), return_when=asyncio.FIRST_COMPLETED)
        if stop_task in done and done_task not in done:
            stop_reason = "maxFailures"
            for task in tasks:
                if not task.done() and task not in active_tasks: task.cancel()
        elif done_task not in done:
            stop_reason = "runTimeout"
            for task in tasks:
                if not task.done(): task.cancel()
        if stop_reason == "maxFailures":
            drain, _ = await asyncio.wait((done_task, timeout_task), return_when=asyncio.FIRST_COMPLETED)
            if timeout_task in drain and done_task not in drain:
                # The deadline is the final stop cause when it wins during drain.
                # Earlier failures remain recorded in their original sample rows.
                stop_reason = "runTimeout"
                for task in tasks:
                    if not task.done(): task.cancel()
            results = await done_task
        else:
            results = await done_task
        for i, result in enumerate(results):
            if type(result) is dict:
                rows.append(result)
            elif result is None or isinstance(result, BaseException):
                continue
        if stop_reason == "completed" and stop_admission.is_set():
            stop_reason = "maxFailures"
    except asyncio.CancelledError:
        stop_reason = "cancelled"
        for task in tasks:
            if not task.done(): task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in results:
            if type(result) is dict: rows.append(result)
    finally:
        stop_task.cancel(); timeout_task.cancel()
        await asyncio.gather(stop_task, timeout_task, return_exceptions=True)
        end_ns = time.monotonic_ns()
        if measure_start_ns is None:
            # No warmup gate opened, so no measurement phase existed.
            measure_start_ns = end_ns
        by_id = {int(r["sampleId"]): r for r in rows}
        for i in range(c["requests"]):
            if i not in by_id:
                by_id[i] = {"sampleId":str(i),"logicalId":str(i),"atUtc":_utc(),"startMonotonicNs":end_ns,"endMonotonicNs":end_ns,"durationMs":0.0,"status":"not-started","attempts":0,"warmup":i<c["warmupCount"],"uncertainOutcome":False}
        rows = sorted(by_id.values(), key=lambda r: (r["endMonotonicNs"], int(r["sampleId"])))
        raw = {"schema":"phase15-harness-raw-v2","designation":"SYNTHETIC TEST DATA","runId":run_id,"attemptId":attempt_id,
            "sourceSha256":hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),"sourceBaselineCommit":BASELINE_COMMIT,"sourceKind":"UNCOMMITTED_TOOLING",
            "configSha256":hashlib.sha256(_canonical(c)).hexdigest(),"inputSha256":hashlib.sha256(_canonical(c["outcomes"])).hexdigest(),"config":c,
            "startedUtc":start_utc,"endedUtc":_utc(),"startMonotonicNs":start_ns,"measureStartMonotonicNs":measure_start_ns,"endMonotonicNs":end_ns,
            "clock":{"scope":"LOCAL_SINGLE_HOST","synchronized":False,"uncertaintyNs":clock_resolution},"samples":rows,"peakConcurrency":peak,
            "partial":stop_reason != "completed" or any(r["status"] in ("cancelled","not-started") for r in rows),
            "uncertainOutcome":any(r["uncertainOutcome"] for r in rows),"retries":0,"stopReason":stop_reason}
        path = _save(raw, target, c["maxOutputBytes"])
    if stop_reason == "cancelled":
        raise asyncio.CancelledError
    return raw, path

def run_sync(c, output_dir=None):
    return asyncio.run(run(c, output_dir))
