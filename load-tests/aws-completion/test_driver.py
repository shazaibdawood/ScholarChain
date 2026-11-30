import math, time, unittest, tempfile, os, json, hashlib
from pathlib import Path
from unittest import mock
from driver import FakeTransport, run, Refused, operational_main, _canonical_input
def good_handler(url,body,token,timeout,headers): return 200,(__import__("json").dumps({"url":url,"requestId":headers["X-Request-ID"],"queryId":"query:label:"+"a"*64})).encode()
def too_big_handler(url,body,token,timeout,headers): return 200,b"too long"
def empty_handler(url,body,token,timeout,headers): return 200,b""
def redirect_handler(url,body,token,timeout,headers): return 302,b"secret-location"
def hanging_handler(url,body,token,timeout,headers): time.sleep(10); return 200,b"{}"
def echo_body_handler(url,body,token,timeout,headers): return 200,body

def plan(**changes):
 root=tempfile.mkdtemp(prefix="aws-completion-test-")
 p={"run_id":"test-run","scenario_id":"scenario-fixed","mode":"fused","base_url":"https://service.invalid","api_contract":{"path":"/v1/query","schema":{"type":"object"}},"request_body":{"question":"fixture","constraints":{},"analysis":{"includeTeamSize":False,"includeBridgeMetrics":False,"includeCommunities":False,"includePaths":False},"retrieval":{"graphLimit":10,"vectorLimit":10,"maxPathDepth":2},"output":{"includeEvidence":True,"includeScores":False,"includeUncertainty":False}},"requests":7,"concurrency":1,"concurrency_levels":[1,2,4,8],"deadline_seconds":5,"response_limit_bytes":1024,"input_sha256":"a"*64,"source_sha256":"b"*64,"evidence_dir":root,"trusted_root":root}; p.update(changes)
 try: p["input_sha256"]=__import__("hashlib").sha256(_canonical_input(p)).hexdigest()
 except ValueError: pass
 return p
class DriverTests(unittest.TestCase):
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_accounting_request_bindings_and_mode_not_claimed(self):
  result=run(plan(),transport=FakeTransport(good_handler),token="synthetic-secret")
  self.assertEqual(result["requests_recorded"],7); self.assertEqual(result["mode"],"UNVERIFIED_REQUESTED_MODE"); self.assertEqual(result["concurrency_levels"],[1,2,4,8]); self.assertNotIn("synthetic-secret",str(result))
  self.assertTrue(all(row["status"]=="HTTP" for row in result["results"]))
  self.assertTrue(all(row["response_identity"].get("queryId")=="query:label:"+"a"*64 for row in result["results"]))
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_sequential_requests_have_individual_admission_and_transport_timing(self):
  from datetime import datetime
  def measured(*args): time.sleep(.03); return 200,b"{}"
  result=run(plan(requests=2,concurrency=1),transport=FakeTransport(measured),token="x")
  first,second=result["results"]
  self.assertNotEqual(first["admission_utc"],second["admission_utc"])
  self.assertEqual(first["started_utc"],first["admission_utc"])
  self.assertLess(first["admission_monotonic_offset_ms"],second["admission_monotonic_offset_ms"])
  self.assertGreaterEqual(first["admission_monotonic_offset_ms"],0)
  for row in (first,second):
   datetime.fromisoformat(row["admission_utc"])
   datetime.fromisoformat(row["transport_started_utc"])
   datetime.fromisoformat(row["transport_finished_utc"])
   self.assertGreaterEqual(row["transport_elapsed_monotonic_ms"],20)
   self.assertIn("no clock synchronization",row["transport_clock"])
   self.assertGreaterEqual(row["process_supervision_elapsed_monotonic_ms"],row["transport_elapsed_monotonic_ms"])
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_sent_body_uses_api_mode_and_request_not_retrieval_label(self):
  p=plan(requests=1); result=run(p,transport=FakeTransport(echo_body_handler),token="x")
  actual=__import__("hashlib").sha256(__import__("json").dumps({**p["request_body"],"mode":"synchronous"},separators=(",",":"),ensure_ascii=False).encode()).hexdigest()
  self.assertEqual(result["results"][0]["raw_response_sha256"],actual)
  self.assertEqual(result["results"][0]["response_identity"],{})
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_timeout_hard_process_bound_and_exact_planned_accounting(self):
  started=time.monotonic(); result=run(plan(requests=4,concurrency=1,deadline_seconds=1),transport=FakeTransport(hanging_handler),token="x")
  self.assertLess(time.monotonic()-started,2.5); self.assertEqual(result["requests_recorded"],4); self.assertEqual([r["index"] for r in result["results"]],[0,1,2,3]); self.assertEqual(result["results"][0]["status"],"TIMEOUT"); self.assertEqual(sum(r["status"]=="NOT_SENT_DEADLINE" for r in result["results"]),3)
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_plan_validation_redirect_safe_error_and_bounds(self):
  bad_nested={"question":"x","constraints":{},"analysis":{"includePaths":"yes","includeTeamSize":False,"includeBridgeMetrics":False,"includeCommunities":False},"retrieval":{"graphLimit":1,"vectorLimit":1,"maxPathDepth":1},"output":{"includeEvidence":True,"includeScores":False,"includeUncertainty":False}}
  for p in (plan(requests=True),plan(concurrency=3),plan(mode="x"),plan(base_url="http://example.org"),plan(base_url="https://u:p@example.org"),plan(api_contract={"path":"/x?secret","schema":{}}),plan(request_body={"question":"x","constraints":{},"analysis":{},"retrieval":{},"output":{},"bad":math.nan}),plan(request_body=bad_nested)):
   with self.assertRaises(ValueError): run(p,transport=FakeTransport(empty_handler),token="x")
  p=plan(requests=1); p["input_sha256"]="0"*64
  with self.assertRaises(ValueError): run(p,transport=FakeTransport(empty_handler),token="x")
  result=run(plan(requests=1),transport=FakeTransport(redirect_handler),token="x")
  self.assertEqual(result["results"][0]["http_status"],302); self.assertNotIn("secret-location",str(result))
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_oversized_response_and_refusal(self):
  result=run(plan(requests=1,response_limit_bytes=1),transport=FakeTransport(too_big_handler),token="x")
  self.assertEqual(result["results"][0]["status"],"ERROR")
  with self.assertRaises(Refused): operational_main(["--activate"])
 def test_concurrency_levels_are_frozen_hash_inputs_and_strictly_typed(self):
  p=plan(requests=8,concurrency=4); original=p["input_sha256"]
  p["concurrency_levels"]=[1,3,4,8]
  self.assertNotEqual(hashlib.sha256(_canonical_input(p)).hexdigest(),original)
  with self.assertRaisesRegex(ValueError,"input_sha256"):
   run(p,transport=FakeTransport(empty_handler),token="x")
  for levels in ([1,2,2,8],[1,2,4,101],[1,2,True,8],[1,2,4],[0,1,2,4]):
   with self.subTest(levels=levels):
    with self.assertRaises(ValueError): run(plan(requests=8,concurrency=4,concurrency_levels=levels),transport=FakeTransport(empty_handler),token="x")
  for invalid in (plan(requests=3,concurrency=4),plan(requests=8,concurrency=True)):
   with self.assertRaises(ValueError): run(invalid,transport=FakeTransport(empty_handler),token="x")
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_archive_is_immutable_hashes_and_redacts_token_private_fields(self):
  secret="synthetic-secret"
  def sensitive(*args): return 200,json.dumps({"queryId":"query:label:"+"a"*64,"status":"done","answer":"private answer","traceId":secret}).encode()
  p=plan(requests=1); result=run(p,transport=FakeTransport(sensitive),token=secret)
  folder=os.path.join(p["evidence_dir"],p["run_id"])
  archived=json.loads(Path(folder,"request-00000.json").read_text(encoding="utf-8"))
  final=Path(folder,"final-result.json").read_bytes()
  self.assertEqual(json.loads(final),result); self.assertEqual(archived["response_identity"],{"queryId":"query:label:"+"a"*64,"status":"done"})
  self.assertEqual(archived["raw_response_sha256"],hashlib.sha256(json.dumps({"queryId":"query:label:"+"a"*64,"status":"done","answer":"private answer","traceId":secret}).encode()).hexdigest())
  self.assertNotIn(secret,final.decode()); self.assertNotIn("private answer",final.decode()); self.assertEqual(archived["classification"],"REDACTED_SAFE_PROJECTION_NOT_RAW")
  with self.assertRaises(FileExistsError): run(p,transport=FakeTransport(good_handler),token="x")
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_deadline_workers_all_stopped_with_single_bounded_tail(self):
  start=time.monotonic()
  result=run(plan(requests=4,concurrency=4,deadline_seconds=1),transport=FakeTransport(hanging_handler),token="x")
  self.assertLess(time.monotonic()-start,3.1); self.assertEqual(result["requests_recorded"],4)
  self.assertTrue(all(r.get("remote_outcome")=="UNCERTAIN" for r in result["results"]))
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_process_start_failure_counts_all_planned_requests(self):
  class BadContext:
   def Process(self,**kwargs): raise OSError("simulated start failure")
  p=plan(requests=3,concurrency=1)
  with mock.patch("contained.mp.get_context",return_value=BadContext()): result=run(p,transport=FakeTransport(good_handler),token="x")
  self.assertEqual(result["requests_recorded"],3); self.assertTrue(all(r["failure"]=="TRANSPORT_START_FAILED" for r in result["results"]))
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_partial_process_start_is_uncertain_and_reaped_with_shared_tail(self):
  import multiprocessing as mp
  actual_context=mp.get_context("fork")
  launched=[]
  class Partial:
   def __init__(self, target, args): self.inner=actual_context.Process(target=target,args=args); self.pid=None
   def start(self): self.inner.start(); self.pid=self.inner.pid; launched.append(self); raise OSError("simulated post-start failure")
   def is_alive(self): return self.inner.is_alive()
   def terminate(self): self.inner.terminate()
   def kill(self): self.inner.kill()
   def join(self, timeout=None): return self.inner.join(timeout)
  class Context:
   def Process(self, **kwargs): return Partial(kwargs["target"],kwargs["args"])
  p=plan(requests=1,deadline_seconds=2)
  with mock.patch("contained.mp.get_context",return_value=Context()): result=run(p,transport=FakeTransport(hanging_handler),token="x")
  self.assertEqual(result["requests_recorded"],1)
  self.assertEqual(result["results"][0]["remote_outcome"],"UNCERTAIN")
  self.assertEqual(len(launched),1); self.assertIsNotNone(launched[0].pid)
  self.assertFalse(launched[0].is_alive()); self.assertIsNotNone(launched[0].inner.exitcode)
 def test_safe_projection_production_query_ids_and_token_embedded_ids(self):
  from contained import _safe_projection
  query="query:label:"+"a"*64
  job="job-550e8400-e29b-41d4-a716-446655440000"
  data=json.dumps({"queryId":query,"requestId":"req:valid-123","traceId":"trace-123","jobId":job}).encode()
  self.assertEqual(_safe_projection(data,"secret"),json.loads(data))
  for invalid_query in (
   "q1", "safe-123", "Query:label:"+"a"*64, "query:Label:"+"a"*64,
   "query:label:"+"A"*64, "query:label:"+"a"*63, "query:label:"+"g"*64,
  ):
   with self.subTest(queryId=invalid_query):
    self.assertNotIn("queryId",_safe_projection(json.dumps({"queryId":invalid_query}).encode(),"secret"))
  for invalid_job in (
   "550e8400-e29b-41d4-a716-446655440000", "job-550e8400-e29b-11d4-a716-446655440000",
   "job-550E8400-e29b-41d4-a716-446655440000",
  ):
   with self.subTest(jobId=invalid_job):
    self.assertNotIn("jobId",_safe_projection(json.dumps({"jobId":invalid_job}).encode(),"secret"))
  self.assertNotIn("queryId",_safe_projection(json.dumps({"queryId":"query:label:secret"+"a"*64}).encode(),"secret"))
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_evidence_path_rejects_parent_traversal_and_symlink_components(self):
  from contained import _safe_dir
  root=tempfile.mkdtemp(); outside=tempfile.mkdtemp(); link=Path(root,"link"); link.symlink_to(outside,target_is_directory=True)
  with self.assertRaises(ValueError): _safe_dir(str(Path(root,"..",Path(outside).name)),root)
  with self.assertRaises(ValueError): _safe_dir(str(link),root)
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_bad_input_hash_response_bound_and_body_mode(self):
  p=plan(requests=1); p["input_sha256"]="0"*64
  with self.assertRaises(ValueError): run(p,transport=FakeTransport(good_handler),token="x")
  p=plan(requests=1,response_limit_bytes=2)
  self.assertEqual(run(p,transport=FakeTransport(good_handler),token="x")["results"][0]["status"],"ERROR")
  p=plan(requests=1); result=run(p,transport=FakeTransport(echo_body_handler),token="x")
  sent=json.dumps({**p["request_body"],"mode":"synchronous"},separators=(",",":"),ensure_ascii=False).encode()
  self.assertEqual(result["results"][0]["raw_response_sha256"],hashlib.sha256(sent).hexdigest())
 @unittest.skipUnless(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"requires POSIX fork; Windows fails closed")
 def test_existing_evidence_directory_symlink_and_cli_refusal(self):
  p=plan(requests=1); run(p,transport=FakeTransport(empty_handler),token="x")
  with self.assertRaises(FileExistsError): run(p,transport=FakeTransport(empty_handler),token="x")
  if hasattr(os,"symlink"):
   parent=tempfile.mkdtemp(); link=os.path.join(parent,"link")
   os.symlink(p["evidence_dir"],link)
   with self.assertRaises(ValueError): run(plan(evidence_dir=os.path.join(link,"nested"),trusted_root=parent,requests=1),transport=FakeTransport(empty_handler),token="x")
  with self.assertRaises(Refused): operational_main([])
 @unittest.skipIf(os.name=="posix" and "fork" in __import__("multiprocessing").get_all_start_methods(),"platform supports supervised fork")
 def test_nonposix_execution_fails_before_creating_archive(self):
  p=plan(requests=1)
  with self.assertRaisesRegex(ValueError,"POSIX fork"):
   run(p,transport=FakeTransport(good_handler),token="x")
  self.assertEqual(os.listdir(p["evidence_dir"]),[])
if __name__=="__main__": unittest.main()
