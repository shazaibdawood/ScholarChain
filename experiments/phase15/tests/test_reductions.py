import hashlib, json, tempfile, unittest
from unittest.mock import patch
from pathlib import Path
from experiments.phase15 import phase15 as P
from experiments.phase15 import plot

class ReducerContracts(unittest.TestCase):
 def rawfile(self,d,obj):
  p=Path(d)/"raw.json"; p.write_text(json.dumps(obj,separators=(",",":")),encoding="utf-8"); return p
 def test_v1_warmup_failure_denominator_and_physical_attempts(self):
  rows=[{"sampleId":"w","atUtc":"2026-01-01T00:00:00Z","durationMs":99,"status":"error","attempts":2,"warmup":True},{"sampleId":"a","atUtc":"2026-01-01T00:00:01Z","durationMs":10,"status":"success","attempts":3},{"sampleId":"b","atUtc":"2026-01-01T00:00:02Z","durationMs":20,"status":"timeout","attempts":2}]
  with tempfile.TemporaryDirectory() as d:
   p=self.rawfile(d,{"designation":"synthetic-test-data","measuredIntervalSeconds":2,"samples":rows}); r=P.reduce_raw(p)
   self.assertEqual((r["warmupExcludedCount"],r["measuredDenominator"],r["attemptCount"],r["timeoutCount"]),(1,2,5,1)); self.assertEqual(r["p50SuccessfulMs"],10)
 def test_v1_invalid_nan_status_order_and_quantile(self):
  row={"sampleId":"a","atUtc":"2026-01-01T00:00:00Z","durationMs":1,"status":"success","attempts":1}
  with tempfile.TemporaryDirectory() as d:
   p=self.rawfile(d,{"designation":"synthetic-test-data","measuredIntervalSeconds":1,"samples":[dict(row,durationMs=float("nan"))]})
   with self.assertRaises(P.ContractError):P.reduce_raw(p)
   with self.assertRaises(P.ContractError):P.quantile([1,float("inf")],.5)
 def test_series_capacity_backlog_and_counter_reset(self):
  ts=lambda i:f"2026-01-01T00:00:0{i}Z"
  rows=[{"atUtc":ts(0),"requested":1,"desired":1,"provisioned":1,"running":1},{"atUtc":ts(1),"requested":5,"desired":5,"provisioned":1,"running":1},{"atUtc":ts(2),"requested":5,"desired":5,"provisioned":3,"running":2},{"atUtc":ts(3),"requested":1,"desired":1,"provisioned":1,"running":1}]
  ev=P.capacity_events(rows); self.assertFalse(ev[0]["scaleOutObserved"]); self.assertTrue(ev[1]["scaleOutObserved"]); self.assertTrue(ev[2]["scaleInObserved"])
  self.assertIsNone(P.counter_deltas([{"atUtc":ts(0),"x":9},{"atUtc":ts(1),"x":2}],"x")[0]["delta"])
  drain=[{"atUtc":ts(0),"backlog":0,"active":0},{"atUtc":ts(1),"backlog":0,"active":0},{"atUtc":ts(2),"backlog":1,"active":1}]
  self.assertFalse(P.validate_backlog_drain(drain)); self.assertTrue(P.validate_backlog_drain(drain[:2]))
 def test_v2_binding_and_reproducible_plot(self):
  c={"schema":"phase15-scripted-v1","designation":"SYNTHETIC TEST DATA","requests":2,"concurrency":1,"operationDelayMs":1,"outcomes":["success"],"operationTimeoutMs":20,"runTimeoutMs":100,"maxFailures":1,"maxOutputBytes":8192,"warmupCount":0}
  canon=lambda x:json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
  import time
  start=time.monotonic_ns(); end=start+2_000_000
  samples=[{"sampleId":"0","logicalId":"0","atUtc":"2026-01-01T00:00:00Z","startMonotonicNs":start,"endMonotonicNs":end,"durationMs":2.0,"status":"success","attempts":1,"warmup":False,"uncertainOutcome":False},{"sampleId":"1","logicalId":"1","atUtc":"2026-01-01T00:00:01Z","startMonotonicNs":end,"endMonotonicNs":end+1_000_000,"durationMs":1.0,"status":"success","attempts":1,"warmup":False,"uncertainOutcome":False}]
  raw={"schema":"phase15-harness-raw-v2","designation":"SYNTHETIC TEST DATA","runId":"00000000-0000-4000-8000-000000000001","attemptId":"00000000-0000-4000-8000-000000000002","sourceSha256":"a"*64,"sourceBaselineCommit":"6addf125cceada8a12565105b7ef22ce6ebb698e","sourceKind":"UNCOMMITTED_TOOLING","configSha256":hashlib.sha256(canon(c)).hexdigest(),"inputSha256":hashlib.sha256(canon(c["outcomes"])).hexdigest(),"config":c,"startedUtc":"2026-01-01T00:00:00Z","endedUtc":"2026-01-01T00:00:02Z","startMonotonicNs":start,"measureStartMonotonicNs":start,"endMonotonicNs":end+1_000_000,"clock":{"scope":"LOCAL_SINGLE_HOST","synchronized":False,"uncertaintyNs":1},"samples":samples,"peakConcurrency":1,"partial":False,"uncertainOutcome":False,"retries":0,"stopReason":"completed"}
  with tempfile.TemporaryDirectory() as d:
   path=self.rawfile(d,raw); r=P.reduce_raw(path); self.assertEqual(r["sampleCount"],2)
   sha=hashlib.sha256(path.read_bytes()).hexdigest(); a=Path(d)/"a"; b=Path(d)/"b"; ra=plot.render(path,a,sha); rb=plot.render(path,b,sha); self.assertEqual(ra,rb)
   self.assertEqual((a/"table.json").read_bytes(),(b/"table.json").read_bytes()); self.assertIn(b"SYNTHETIC TEST DATA",(a/"latency.svg").read_bytes())
   with self.assertRaises(P.ContractError):plot.render(path,a,sha)
   with self.assertRaises(P.ContractError):P.reduce_raw(path,"0"*64)

 def test_empty_success_histogram_is_safe_and_labelled(self):
  obj={"designation":"synthetic-test-data","measuredIntervalSeconds":1,"samples":[{"sampleId":"x","atUtc":"2026-01-01T00:00:00Z","durationMs":1,"status":"error","attempts":1}]}
  with tempfile.TemporaryDirectory() as d:
   raw=self.rawfile(d,obj); out=Path(d)/"plots"
   plot.render(raw,out)
   svg=(out/"latency.svg").read_text(encoding="utf-8")
   self.assertIn("n=0",svg); self.assertIn("empty histogram",svg)

 def test_plot_rejects_raw_change_before_output(self):
  obj={"designation":"synthetic-test-data","measuredIntervalSeconds":1,"samples":[{"sampleId":"x","atUtc":"2026-01-01T00:00:00Z","durationMs":1,"status":"success","attempts":1}]}
  with tempfile.TemporaryDirectory() as d:
   raw=self.rawfile(d,obj); out=Path(d)/"plots"
   original=plot.strict_json; calls=[0]
   def changing(path,limit):
    calls[0]+=1
    result=original(path,limit)
    if calls[0]==1:
     changed=json.loads(Path(path).read_text(encoding="utf-8")); changed["samples"][0]["durationMs"]=2
     Path(path).write_text(json.dumps(changed),encoding="utf-8")
     return original(path,limit)
    return result
   with patch.object(plot,"strict_json",side_effect=changing):
    with self.assertRaises(P.ContractError):plot.render(raw,out)
   self.assertFalse(out.exists())

 def test_v2_aborted_warmup_zero_interval_has_no_measurement(self):
  c={"schema":"phase15-scripted-v1","designation":"SYNTHETIC TEST DATA","requests":2,"concurrency":1,"operationDelayMs":1,"outcomes":["error"],"operationTimeoutMs":20,"runTimeoutMs":100,"maxFailures":0,"maxOutputBytes":8192,"warmupCount":1}
  canon=lambda x:json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode(); t=1000000000
  rows=[{"sampleId":"0","logicalId":"0","atUtc":"2026-01-01T00:00:00Z","startMonotonicNs":t,"endMonotonicNs":t+1,"durationMs":0.000001,"status":"error","attempts":1,"warmup":True,"uncertainOutcome":False},{"sampleId":"1","logicalId":"1","atUtc":"2026-01-01T00:00:01Z","startMonotonicNs":t+2,"endMonotonicNs":t+2,"durationMs":0.0,"status":"not-started","attempts":0,"warmup":False,"uncertainOutcome":False}]
  raw={"schema":"phase15-harness-raw-v2","designation":"SYNTHETIC TEST DATA","runId":"00000000-0000-4000-8000-000000000001","attemptId":"00000000-0000-4000-8000-000000000002","sourceSha256":"a"*64,"sourceBaselineCommit":"6addf125cceada8a12565105b7ef22ce6ebb698e","sourceKind":"UNCOMMITTED_TOOLING","configSha256":hashlib.sha256(canon(c)).hexdigest(),"inputSha256":hashlib.sha256(canon(c["outcomes"])).hexdigest(),"config":c,"startedUtc":"2026-01-01T00:00:00Z","endedUtc":"2026-01-01T00:00:02Z","startMonotonicNs":t,"measureStartMonotonicNs":t+2,"endMonotonicNs":t+2,"clock":{"scope":"LOCAL_SINGLE_HOST","synchronized":False,"uncertaintyNs":1},"samples":rows,"peakConcurrency":1,"partial":True,"uncertainOutcome":False,"retries":0,"stopReason":"maxFailures"}
  with tempfile.TemporaryDirectory() as d:
   p=self.rawfile(d,raw); result=P.reduce_raw(p)
   self.assertFalse(result["measurementStarted"]); self.assertEqual(result["measurementAbsentReason"],"aborted_before_measurement")
   self.assertEqual(result["measuredIntervalSeconds"],0); self.assertIsNone(result["throughputLogicalSuccessPerSecond"]); self.assertIsNone(result["errorRate"]); self.assertIsNone(result["p50SuccessfulMs"])
   bad=json.loads(p.read_text()); bad["samples"][1].update(status="error",attempts=1,uncertainOutcome=False); bad["samples"][1]["warmup"]=False
   p.write_text(json.dumps(bad),encoding="utf-8")
   with self.assertRaises(P.ContractError):P.reduce_raw(p)

if __name__=="__main__":unittest.main()
