"""Offline Phase 15 proposal gate and bounded synthetic raw reducer."""
from __future__ import annotations
import argparse, hashlib, json, math, os, re, sys
import stat
from datetime import datetime
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path: sys.path.insert(0,str(ROOT))
MAX_MANIFEST=131072; MAX_RAW=16*1024*1024; MAX_ROWS=100000
try:
 from experiments.phase15.proposal import ContractError,validate_manifest
except ImportError:
 class ContractError(ValueError): pass
 def validate_manifest(*_a,**_k): raise ContractError("proposal validator unavailable")
def _pairs(pairs):
 out={}
 for k,v in pairs:
  if k in out: raise ContractError("duplicate JSON key")
  out[k]=v
 return out
def _constant(_): raise ContractError("nonstandard JSON constant")
def strict_json(path,limit):
 if type(limit) is not int or not 1<=limit<=MAX_RAW: raise ContractError("invalid caller input limit")
 p=_guard_path(path, input_path=True, suffixes={".json"})
 try: info=p.lstat()
 except OSError as e: raise ContractError("input unavailable") from e
 if not stat.S_ISREG(info.st_mode): raise ContractError("input must be a regular file")
 n=info.st_size
 if n>limit: raise ContractError("input exceeds byte limit")
 with p.open("rb") as stream: raw=stream.read(limit+1)
 if len(raw)!=n: raise ContractError("input changed while reading")
 return json.loads(raw.decode("utf-8"),object_pairs_hook=_pairs,parse_constant=_constant),raw
def _utc(s):
 if type(s) is not str or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z",s): raise ContractError("timestamp must be RFC3339 UTC")
 try:return datetime.fromisoformat(s[:-1]+"+00:00")
 except ValueError as e:raise ContractError("invalid UTC timestamp") from e
def _guard_path(path,input_path=False,suffixes=None):
 lexical=Path(os.fspath(path))
 if any(part==".." for part in lexical.parts): raise ContractError("path traversal refused")
 p=Path(os.path.abspath(os.fspath(path)))
 forbidden={".git",".claude",".codex","__pycache__","node_modules","cache","caches","state","credentials","secrets",".aws"}
 for part in p.parts:
  low=part.casefold()
  if part in (".","..") or (low.startswith(".") and part not in (".","..")) or low in forbidden or "credential" in low or low.endswith(".pem"):
   raise ContractError("unsafe hidden, traversal, credential, state, or cache path")
 cur=p
 while cur!=cur.parent:
  try: info=cur.lstat()
  except FileNotFoundError: info=None
  except OSError as e: raise ContractError("path inspection failed") from e
  if info is not None and (stat.S_ISLNK(info.st_mode) or getattr(info,"st_file_attributes",0)&0x400):
   raise ContractError("symlink/reparse path refused")
  cur=cur.parent
 if suffixes is not None and p.suffix.casefold() not in suffixes: raise ContractError("unsupported file suffix")
 resolved=p.resolve(strict=False)
 if resolved!=p and any(part.casefold() in forbidden for part in resolved.parts): raise ContractError("resolved path enters protected component")
 return p
def _num(x,positive=False):
 if type(x) not in (int,float): return False
 try: finite=math.isfinite(x)
 except (OverflowError,TypeError): return False
 return finite and (x>0 if positive else x>=0)
def quantile(values,p):
 if type(p) not in (int,float) or not _num(p) or not 0<=p<=1 or not values or any(not _num(x) for x in values): raise ContractError("quantile needs finite data and p in [0,1]")
 xs=sorted(values); h=(len(xs)-1)*p; lo=math.floor(h); hi=math.ceil(h)
 return xs[lo]+(xs[hi]-xs[lo])*(h-lo)
def reduce_raw(path,expected_sha256=None):
 o,raw=strict_json(path,MAX_RAW)
 if type(o) is dict and o.get("schema")=="scholarchain.phase15-live-raw.v1": return _live_raw(o,raw,expected_sha256)
 if type(o) is not dict or o.get("designation") not in ("synthetic-test-data","SYNTHETIC TEST DATA") or type(o.get("samples")) is not list: raise ContractError("only explicitly synthetic raw observations accepted")
 if o.get("schema")=="phase15-harness-raw-v2": return _v2(o,raw,expected_sha256)
 if set(o)!={"designation","measuredIntervalSeconds","samples"}: raise ContractError("v1 raw schema keys mismatch")
 return _summary(o,raw,o["measuredIntervalSeconds"],expected_sha256=expected_sha256)
def _summary(o,raw,span,v2=False,expected_sha256=None):
 digest=hashlib.sha256(raw).hexdigest()
 if expected_sha256 is not None and digest!=expected_sha256: raise ContractError("raw SHA-256 mismatch")
 if not _num(span): raise ContractError("measured interval must be finite and nonnegative")
 if not v2 and span <= 0: raise ContractError("measured interval must be positive finite")
 rows=o["samples"]
 if len(rows)>MAX_ROWS: raise ContractError("excessive sample rows")
 counts={s:0 for s in ("success","error","timeout","cancelled","not-started")}; ids=set(); stamps=[]; vals=[]; attempts=warmups=0; last_end=-1; last_numeric=-1
 for r in rows:
  if type(r) is not dict: raise ContractError("sample must be object")
  base={"sampleId","atUtc","durationMs","status","attempts"}
  if v2:
   if set(r)!=base|{"logicalId","startMonotonicNs","endMonotonicNs","warmup","uncertainOutcome"}: raise ContractError("v2 sample schema mismatch")
   sid=r["logicalId"]
   if type(sid) is not str or not sid.isdigit() or r["sampleId"]!=sid: raise ContractError("invalid logical identity")
   st,en=r["startMonotonicNs"],r["endMonotonicNs"]
   if type(st) is not int or type(en) is not int or st<0 or en<st or en>o["endMonotonicNs"]: raise ContractError("invalid monotonic sample bounds")
   if en<last_end or (en==last_end and int(sid)<last_numeric): raise ContractError("v2 sample order invalid")
   last_end,last_numeric=en,int(sid)
   if not _num(r["durationMs"]) or abs(r["durationMs"]-(en-st)/1e6)>max(.002,(en-st)/1e6*1e-6): raise ContractError("duration/monotonic mismatch")
   if type(r["uncertainOutcome"]) is not bool: raise ContractError("uncertain flag must be boolean")
  else:
   if set(r) not in (base,base|{"warmup"}): raise ContractError("v1 sample schema mismatch")
   sid=r["sampleId"]
  if type(sid) is not str or not sid or sid in ids: raise ContractError("duplicate/invalid logical sample id")
  ids.add(sid); stamp=_utc(r["atUtc"])
  if stamps and stamp<stamps[-1]: raise ContractError("out-of-order timestamps")
  stamps.append(stamp)
  if not _num(r["durationMs"]): raise ContractError("invalid duration")
  status=r["status"]
  if status not in counts: raise ContractError("unknown status")
  a=r["attempts"]
  if type(a) is not int or a<0 or (status=="not-started")!=(a==0) or (v2 and a!=(0 if status=="not-started" else 1)): raise ContractError("attempt count/status mismatch")
  warm=r.get("warmup",False)
  if type(warm) is not bool: raise ContractError("warmup must be boolean")
  if warm:
   if not v2 or a > 0: warmups+=1
   continue
  counts[status]+=1; attempts+=a
  if status=="success": vals.append(r["durationMs"])
 attempted=sum(counts.values())-counts["not-started"]
 out={"label":"SYNTHETIC TEST DATA","designation":"SYNTHETIC TEST DATA","rawSha256":digest,"schema":o.get("schema","v1"),"sampleCount":len(rows),"warmupExcludedCount":warmups,"successCount":len(vals),"errorCount":counts["error"],"timeoutCount":counts["timeout"],"failedOrTimedOutCount":counts["error"]+counts["timeout"]+counts["cancelled"],"cancelledCount":counts["cancelled"],"notStartedCount":counts["not-started"],"attemptCount":attempts,"logicalAttemptedCount":attempted,"measuredDenominator":attempted,"p50SuccessfulMs":quantile(vals,.5) if vals else None,"p95SuccessfulMs":quantile(vals,.95) if vals else None,"p99SuccessfulMs":quantile(vals,.99) if vals else None,"throughputLogicalSuccessPerSecond":len(vals)/span if span>0 else None,"measuredIntervalSeconds":span,"smallSampleWarning":len(vals)<100,"uncertainty":"No confidence interval; observational sample only","retryAttemptsArePhysicalAttempts":True}
 if v2: out.update({"runId":o["runId"],"attemptId":o["attemptId"],"sourceSha256":o["sourceSha256"],"sourceBaselineCommit":o["sourceBaselineCommit"],"configSha256":o["configSha256"],"inputSha256":o["inputSha256"],"peakConcurrency":o["peakConcurrency"],"requestedCount":o["config"]["requests"],"partial":o["partial"],"stopReason":o["stopReason"],"clock":o["clock"]})
 return out

def _live_raw(o,raw,expected_sha256=None):
 digest=hashlib.sha256(raw).hexdigest()
 if expected_sha256 is not None and digest!=expected_sha256: raise ContractError("raw SHA-256 mismatch")
 if o.get("executionDesignation")=="OFFLINE_MOCKED_LIVE_PATH": label="OFFLINE_MOCKED_LIVE_PATH"
 elif o.get("executionDesignation")=="LIVE_OPERATION": label="DECLARED_LIVE_NOT_INDEPENDENTLY_VERIFIED"
 else: raise ContractError("unknown live-path designation")
 if (o.get("designation")!=("OFFLINE_MOCKED_LIVE_PATH" if label=="OFFLINE_MOCKED_LIVE_PATH" else "LIVE DATA") or
     type(o.get("requestSha256")) is not str or not re.fullmatch(r"[0-9a-f]{64}",o["requestSha256"])): raise ContractError("live raw request/designation binding invalid")
 source=o.get("source"); dataset=o.get("dataset")
 if (type(source) is not dict or type(source.get("commit")) is not str or not re.fullmatch(r"[0-9a-f]{40}",source["commit"]) or
     type(source.get("tree")) is not str or not re.fullmatch(r"[0-9a-f]{40}",source["tree"]) or type(source.get("clean")) is not bool or
     type(dataset) is not dict or type(dataset.get("manifestSha256")) is not str or not re.fullmatch(r"[0-9a-f]{64}",dataset["manifestSha256"])):
  raise ContractError("live raw source/dataset binding invalid")
 start,end=_utc(o.get("startedAtUtc")),_utc(o.get("endedAtUtc"))
 if end<start or not _num(o.get("monotonicDurationSeconds")): raise ContractError("live raw time bounds invalid")
 samples=o.get("httpSamples")
 if type(samples) is not list or len(samples)>MAX_ROWS: raise ContractError("live raw HTTP sample list invalid")
 telemetry=o.get("telemetry",[])
 if type(telemetry) is not list or len(telemetry)>10000: raise ContractError("live telemetry snapshot list invalid")
 native_audit=[]
 allowed_native={"scholarchain_semantic_chunk_active_workers","scholarchain_semantic_chunk_deliveries_total",
  "scholarchain_semantic_chunk_ingestion_attempts_total","scholarchain_semantic_chunk_retries_total",
  "scholarchain_semantic_chunk_completed_total","scholarchain_semantic_chunk_idempotent_skips_total",
  "scholarchain_llm_requests_total","scholarchain_llm_latency_milliseconds_sum","scholarchain_llm_retries_total",
  "scholarchain_storage_requests_total","scholarchain_storage_latency_milliseconds_sum","scholarchain_mixed_queue_poison_total"}
 for item in telemetry:
  if type(item) is not dict: raise ContractError("live telemetry row must be an object")
  snapshot=item.get("nativeServiceSnapshot")
  if snapshot is None: continue
  if (type(snapshot) is not dict or snapshot.get("schema")!="scholarchain.service-metrics.v1" or
      snapshot.get("status") not in ("COMPLETE","INCOMPLETE") or type(snapshot.get("services")) is not list or
      type(snapshot.get("tasks")) is not list or len(snapshot["services"])>32 or len(snapshot["tasks"])>100):
   raise ContractError("native service snapshot schema invalid")
  canonical=json.dumps(snapshot,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode("utf-8")
  snap_sha=hashlib.sha256(canonical).hexdigest()
  if item.get("nativeServiceSnapshotSha256")!=snap_sha: raise ContractError("native service snapshot hash mismatch")
  task_metrics=[]
  for task in snapshot["tasks"]:
   if (type(task) is not dict or type(task.get("taskArnSha256")) is not str or not re.fullmatch(r"[0-9a-f]{64}",task["taskArnSha256"]) or
       type(task.get("metrics")) is not dict or set(task["metrics"])-allowed_native):
    raise ContractError("native service task identity/metric schema invalid")
   names=[]
   for name,points in task["metrics"].items():
    if type(points) is not list or len(points)>128: raise ContractError("native service series bound invalid")
    for point in points:
     if (type(point) is not dict or set(point)!={"value","status","labels"} or point.get("status") not in ("OBSERVED","UNKNOWN") or
         type(point.get("labels")) is not dict or len(point["labels"])>8 or
         (point.get("value") is not None and (not _num(point["value"]) or point["value"]<0))):
      raise ContractError("native service metric point invalid")
    names.append(name)
   task_metrics.append({"taskArnSha256":task["taskArnSha256"],"metricNames":sorted(names)})
  native_audit.append({"label":item.get("label"),"capturedAtUtc":snapshot.get("capturedAtUtc"),
   "status":snapshot["status"],"taskCount":len(snapshot["tasks"]),"serviceCount":len(snapshot["services"]),
   "taskMetrics":task_metrics,"snapshotSha256":snap_sha})
 phase=o.get("experimentId")
 normalized=[]; ids=set(); counts={"success":0,"failure":0,"warmup":0,"lateSuccess":0}; attempts=0; durations=[]; per_cell={}
 if phase in ("phase15-D","phase15-E"):
  for row in samples:
   if type(row) is not dict: raise ContractError("live HTTP sample must be an object")
   logical_id=row.get("logicalId"); outcome=row.get("outcome"); warm=row.get("warmup"); success=row.get("logicalSuccess")
   latency=row.get("latencySeconds"); physical=row.get("physicalAttempts"); within=row.get("completedWithinWindow")
   if (type(logical_id) is not str or not logical_id or logical_id in ids or type(outcome) is not str or
       type(warm) is not bool or type(success) is not bool or type(within) is not bool or
       type(physical) is not int or physical<1 or not _num(latency)):
    raise ContractError("live HTTP sample identity or measurement invalid")
   ids.add(logical_id); _utc(row.get("atUtc")); attempts+=physical if not warm else 0
   if warm: counts["warmup"]+=1
   elif success and within:
    counts["success"]+=1; durations.append(float(latency)*1000)
    parts=logical_id.split(":")
    if len(parts)>=5:
     key=":".join(parts[:3]); per_cell[key]=per_cell.get(key,0)+1
   elif success: counts["lateSuccess"]+=1
   else: counts["failure"]+=1
   normalized.append({"logicalId":logical_id,"mode":row.get("mode"),"atUtc":row["atUtc"],
       "status":"success" if success else outcome,"warmup":warm,"durationMs":float(latency)*1000,
       "physicalAttempts":physical,"completedWithinWindow":within})
 else:
  normalized=[]
 result=o.get("result") if type(o.get("result")) is dict else {}
 native_counter_reconciliation=None
 if phase=="phase15-C":
  native_counter_reconciliation=_audit_native_c_counters(telemetry,result)
 cells=result.get("cells") if type(result.get("cells")) is list else []
 denominator=0.0; denominator_complete=True
 if phase in ("phase15-D","phase15-E"):
  for cell in cells:
   if type(cell) is not dict: denominator_complete=False; continue
   timing=cell.get("measurementTiming",{}); span=timing.get("admissionWindowSeconds") if type(timing) is dict else None
   if not _num(span) or span<=0: denominator_complete=False
   else: denominator+=float(span)
 throughput=counts["success"]/denominator if denominator_complete and denominator>0 else None
 vals=durations
 return {"schema":"phase15-live-reduction.v1","label":label,"designation":label,
  "rawSha256":digest,"experimentId":phase,"runId":o.get("runId"),"attemptId":o.get("attemptId"),
  "requestSha256":o["requestSha256"],"sourceCommit":source["commit"],"sourceTree":source["tree"],
  "datasetManifestSha256":dataset["manifestSha256"],"runStatus":o.get("status"),
  "successCount":counts["success"],"failureCount":counts["failure"],"warmupExcludedCount":counts["warmup"],
  "lateSuccessCensoredCount":counts["lateSuccess"],"physicalAttemptCount":attempts,
  "p50SuccessfulMs":quantile(vals,.5) if vals else None,"p95SuccessfulMs":quantile(vals,.95) if vals else None,
  "p99SuccessfulMs":quantile(vals,.99) if vals else None,"throughputSuccessPerSecond":throughput,
  "throughputDenominatorSeconds":denominator if denominator_complete and denominator>0 else None,
  "throughputMissingReason":None if throughput is not None else "complete measured admission intervals unavailable",
  "samples":normalized,"nativeServiceSnapshotAudit":native_audit,"nativeCounterReconciliation":native_counter_reconciliation,
  "quality":{"relevanceJudgments":None,"generationRatings":None,"missingReason":"human ratings not supplied"}}

def _audit_native_c_counters(telemetry,result):
 targets={
  "embedding_completed":"scholarchain_semantic_chunk_completed_total",
  "embedding_retries":"scholarchain_semantic_chunk_retries_total",
  "embedding_idempotent_skips":"scholarchain_semantic_chunk_idempotent_skips_total",
 }
 names={"embedding_active":"scholarchain_semantic_chunk_active_workers",**targets}
 states={key:{} for key in targets}; active_last={}; snapshots=0
 for item in telemetry:
  snapshot=item.get("nativeServiceSnapshot") if type(item) is dict else None
  if snapshot is None: continue
  snapshots+=1; tasks=snapshot.get("tasks",[]); current=set()
  for task in tasks:
   task_id=task.get("taskArnSha256"); metrics=task.get("metrics",{})
   active_series=metrics.get(names["embedding_active"],[])
   if type(active_series) is list and len(active_series)==1 and type(active_series[0].get("value")) is int:
    active_last[task_id]=active_series[0]["value"]
   for logical,native in targets.items():
    series=metrics.get(native,[])
    if type(series) is not list or len(series)!=1 or type(series[0].get("value")) is not int: continue
    value=series[0]["value"]; current.add(task_id)
    state=states[logical].get(task_id)
    if state is None:
     known=(snapshots==1 or value==0)
     states[logical][task_id]={"base":value,"last":value,"knownBaseline":known,"reset":False,"retired":False}
    elif state["retired"] or value<state["last"]: state["reset"]=True
    else: state["last"]=value
  all_task_ids={task.get("taskArnSha256") for task in tasks if type(task) is dict}
  for logical in targets:
   for task_id,state in states[logical].items():
    if task_id not in all_task_ids and not state["retired"]:
     state["retired"]=True; state["retiredAfterActiveZero"]=active_last.get(task_id)==0
 for logical,task_states in states.items():
  known=all(state["knownBaseline"] and not state["reset"] and
      (not state["retired"] or state.get("retiredAfterActiveZero") is True) for state in task_states.values())
  lower=sum(max(0,state["last"]-state["base"]) for state in task_states.values() if state["knownBaseline"] and not state["reset"])
  targets[logical]={"lowerBound":lower,"coverageComplete":bool(known and task_states),
   "retiredTaskCount":sum(1 for state in task_states.values() if state["retired"]),
   "retiredFinalNotObserved":any(state["retired"] for state in task_states.values()),
   "unknownBaselineOrReset":not bool(known)}
 result_coverage=result.get("nativeCounterCoverage")
 if result.get("status") == "PASS_MEASUREMENTS" and snapshots == 0:
  raise ContractError("native C PASS lacks preserved task-series evidence")
 if snapshots and type(result_coverage) is dict:
  for logical in targets:
   expected=result_coverage.get(logical); observed=targets[logical]
   if type(expected) is not dict or expected.get("lowerBound")!=observed["lowerBound"] or expected.get("coverageComplete")!=observed["coverageComplete"]:
    raise ContractError("native C counter summary does not reconcile to preserved task series")
  completed=targets["embedding_completed"]["lowerBound"]
  skipped=targets["embedding_idempotent_skips"]["lowerBound"]
  if result.get("observedCompletedCounterDelta")!=completed or result.get("observedIdempotentSkipCounterDelta")!=skipped or result.get("completedPlusIdempotentSkips")!=completed+skipped:
   raise ContractError("native C acknowledgement summary does not reconcile to preserved task series")
 return {"snapshotCount":snapshots,"counterLowerBounds":targets,"status":"RECONCILED" if snapshots else "NO_NATIVE_SNAPSHOTS"}
def _v2(o,raw,expected):
 required={"schema","designation","runId","attemptId","sourceSha256","sourceBaselineCommit","sourceKind","configSha256","inputSha256","config","startedUtc","endedUtc","startMonotonicNs","measureStartMonotonicNs","endMonotonicNs","clock","samples","peakConcurrency","partial","uncertainOutcome","retries","stopReason"}
 if set(o)!=required: raise ContractError("v2 raw schema keys mismatch")
 c=o["config"]
 ck={"schema","designation","requests","concurrency","operationDelayMs","outcomes","operationTimeoutMs","runTimeoutMs","maxFailures","maxOutputBytes","warmupCount"}
 if type(c) is not dict or set(c)!=ck or c.get("schema")!="phase15-scripted-v1" or c.get("designation")!="SYNTHETIC TEST DATA": raise ContractError("invalid bound config")
 canon=lambda x:json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
 if hashlib.sha256(canon(c)).hexdigest()!=o["configSha256"] or hashlib.sha256(canon(c["outcomes"])).hexdigest()!=o["inputSha256"]: raise ContractError("config/input hash mismatch")
 bounds=(("requests",1,200),("concurrency",1,50),("operationDelayMs",0,5000),("operationTimeoutMs",1,10000),("runTimeoutMs",1,30000),("maxFailures",0,200),("maxOutputBytes",1024,2_000_000),("warmupCount",0,100))
 for k,lo,hi in bounds:
  if type(c[k]) is not int or not lo<=c[k]<=hi: raise ContractError("config bound invalid")
 if type(c["outcomes"]) is not list or not 1<=len(c["outcomes"])<=200 or any(type(x) is not str or x not in ("success","error") for x in c["outcomes"]): raise ContractError("invalid outcomes")
 if c["warmupCount"]>=c["requests"] or 4096+c["requests"]*1024>c["maxOutputBytes"]: raise ContractError("warmup/output reservation bound invalid")
 if len(raw)>c["maxOutputBytes"]: raise ContractError("raw receipt exceeds configured output reservation")
 if len(o["samples"])!=c["requests"] or type(o["peakConcurrency"]) is not int or not 0<=o["peakConcurrency"]<=c["concurrency"]: raise ContractError("planned rows/peak mismatch")
 if sorted((r.get("logicalId") for r in o["samples"]),key=lambda x:int(x) if type(x) is str and x.isdigit() else -1)!=[str(i) for i in range(c["requests"])]: raise ContractError("logical IDs missing/duplicated")
 if o["sourceKind"]!="UNCOMMITTED_TOOLING" or type(o["sourceSha256"]) is not str or not re.fullmatch("[0-9a-f]{64}",o["sourceSha256"]): raise ContractError("invalid source binding")
 if o["sourceBaselineCommit"]!="6addf125cceada8a12565105b7ef22ce6ebb698e": raise ContractError("wrong source baseline commit")
 uuid_re=r"[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
 if type(o["runId"]) is not str or type(o["attemptId"]) is not str or not re.fullmatch(uuid_re,o["runId"]) or not re.fullmatch(uuid_re,o["attemptId"]) or o["runId"]==o["attemptId"]: raise ContractError("invalid/distinct UUID run and attempt IDs required")
 for k in ("startMonotonicNs","measureStartMonotonicNs","endMonotonicNs"):
  if type(o[k]) is not int or o[k]<0: raise ContractError("invalid run time")
 if not o["startMonotonicNs"]<=o["measureStartMonotonicNs"]<=o["endMonotonicNs"]: raise ContractError("run time order invalid")
 started,ended=_utc(o["startedUtc"]),_utc(o["endedUtc"])
 if ended<started: raise ContractError("UTC run ordering invalid")
 cl=o["clock"]
 if type(cl) is not dict or set(cl)!={"scope","synchronized","uncertaintyNs"} or cl["scope"]!="LOCAL_SINGLE_HOST" or cl["synchronized"] is not False or type(cl["uncertaintyNs"]) is not int or cl["uncertaintyNs"]<=0: raise ContractError("invalid clock declaration")
 if type(o["partial"]) is not bool or type(o["uncertainOutcome"]) is not bool or type(o["retries"]) is not int or o["retries"]!=0 or type(o["stopReason"]) is not str or o["stopReason"] not in ("completed","maxFailures","runTimeout","cancelled"): raise ContractError("invalid run outcome")
 if o["partial"] != (o["stopReason"]!="completed" or any(r.get("status") in ("cancelled","not-started") for r in o["samples"])): raise ContractError("partial flag mismatch")
 if o["uncertainOutcome"] != any(r.get("uncertainOutcome") is True for r in o["samples"]): raise ContractError("uncertain outcome flag mismatch")
 span=(o["endMonotonicNs"]-o["measureStartMonotonicNs"])/1e9
 measured_started=[r for r in o["samples"] if not r.get("warmup") and r.get("status")!="not-started"]
 no_measurement=span==0 and not measured_started and o["partial"] and o["stopReason"] in ("maxFailures","runTimeout","cancelled")
 if span<=0 and not no_measurement: raise ContractError("nonpositive measured interval")
 for r in o["samples"]:
  i=int(r["logicalId"]); warm=i<c["warmupCount"]
  if type(r.get("warmup")) is not bool or r["warmup"] is not warm: raise ContractError("warmup identity/config mismatch")
  st,en=r.get("startMonotonicNs"),r.get("endMonotonicNs")
  if type(st) is not int or type(en) is not int or st<o["startMonotonicNs"] or en>o["endMonotonicNs"]: raise ContractError("sample outside run interval")
  if type(r.get("atUtc")) is not str or not started<=_utc(r["atUtc"])<=ended: raise ContractError("sample UTC outside run bounds")
  if r["status"]=="not-started" and (r["attempts"]!=0 or st!=en or r["durationMs"]!=0 or r["uncertainOutcome"]): raise ContractError("invalid not-started row")
  if r["status"]=="cancelled" and (r["attempts"]!=1 or not r["uncertainOutcome"]): raise ContractError("invalid cancelled row")
  if warm and r["attempts"]>0 and en>o["measureStartMonotonicNs"]: raise ContractError("warmup sample must finish before measurement")
  if not warm and r["status"]!="not-started" and st<o["measureStartMonotonicNs"]: raise ContractError("measured sample starts before measurement")
 if o["stopReason"]=="completed" and any(r["status"]=="not-started" for r in o["samples"]): raise ContractError("completed run has not-started rows")
 if o["measureStartMonotonicNs"]>o["endMonotonicNs"] or (measured_started and not any(r["endMonotonicNs"]<=o["endMonotonicNs"] for r in measured_started)): raise ContractError("invalid measurement interval denominator")
 result=_summary(o,raw,span,True,expected)
 measured=[r for r in o["samples"] if not r["warmup"] and r["status"]!="not-started"]
 if any(r["endMonotonicNs"]>o["endMonotonicNs"] for r in measured): raise ContractError("measured sample exceeds run end")
 result["errorRate"]=(result["errorCount"]+result["timeoutCount"]+result["cancelledCount"])/result["logicalAttemptedCount"] if result["logicalAttemptedCount"] else None
 if no_measurement:
  result["throughputLogicalSuccessPerSecond"]=None
  result["errorRate"]=None
  result["measurementStarted"]=False
  result["measurementAbsentReason"]="aborted_before_measurement"
  result["measuredIntervalSeconds"]=0
 else:
  result["measurementStarted"]=span>0
 result["physicalRetryCount"]=result["attemptCount"]-result["logicalAttemptedCount"]
 result["measuredIntervalExternallySupplied"]=False
 return result
def refuse_substantive(*_a,**_k): raise ContractError("substantive Phase15 execution is disabled; no approved committed manifest or live authorization is accepted here")
def _series(rows,keys):
 if type(rows) is not list or len(rows)>10000: raise ContractError("invalid series")
 last=None
 for r in rows:
  if type(r) is not dict: raise ContractError("invalid series row")
  t=_utc(r.get("atUtc"))
  if last is not None and t<=last: raise ContractError("series timestamps must increase uniquely")
  last=t
  for k in keys:
   if type(r.get(k)) is not int or r[k]<0: raise ContractError("missing/invalid sample; missing is never zero")
def validate_backlog_drain(samples):
 _series(samples,("backlog","active")); return len(samples)>=2 and all(x["backlog"]==x["active"]==0 for x in samples[-2:])
def capacity_events(samples):
 _series(samples,("requested","desired","provisioned","running")); out=[]
 for a,b in zip(samples,samples[1:]): out.append({"requested":b["requested"],"desired":b["desired"],"provisioned":b["provisioned"],"running":b["running"],"scaleOutObserved":b["provisioned"]>a["provisioned"] and b["running"]>a["running"],"scaleInObserved":b["provisioned"]<a["provisioned"] and b["running"]<a["running"]})
 return out
def counter_deltas(samples,key):
 _series(samples,(key,)); return [{"atUtc":b["atUtc"],"delta":b[key]-a[key] if b[key]>=a[key] else None,"reset":b[key]<a[key]} for a,b in zip(samples,samples[1:])]
def _exclusive(path,data):
 p=_guard_path(path,suffixes={".json",".svg",".csv"})
 p.parent.mkdir(parents=True,exist_ok=True)
 try: fd=os.open(p,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
 except FileExistsError as e: raise ContractError("output exists; refusing overwrite") from e
 with os.fdopen(fd,"wb") as f:f.write(data);f.flush();os.fsync(f.fileno())
def reduce_frozen(raw_path,output_dir,expected_sha256=None):
 out=reduce_raw(raw_path,expected_sha256); target=_guard_path(Path(output_dir)/"reduction.json",suffixes={".json"}); _exclusive(target,(json.dumps(out,sort_keys=True,indent=2)+"\n").encode()); return out
def main(argv=None):
 ap=argparse.ArgumentParser(); s=ap.add_subparsers(dest="cmd",required=True); v=s.add_parser("validate-proposal");v.add_argument("manifest",type=Path); r=s.add_parser("reduce");r.add_argument("raw",type=Path);r.add_argument("output",type=Path);s.add_parser("run");n=ap.parse_args(argv)
 try:
  if n.cmd=="run":refuse_substantive()
  elif n.cmd=="validate-proposal":validate_manifest(strict_json(n.manifest,MAX_MANIFEST)[0]);print("PROPOSAL VALID; execution remains REFUSED")
  else:out=reduce_raw(n.raw);_exclusive(n.output,(json.dumps(out,sort_keys=True,indent=2)+"\n").encode());print(json.dumps(out,sort_keys=True))
  return 0
 except (ContractError,OSError,UnicodeError,json.JSONDecodeError) as e:print("REFUSED: "+str(e),file=sys.stderr);return 2
if __name__=="__main__":raise SystemExit(main())
