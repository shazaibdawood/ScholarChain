"""Local feature tests for the closed Phase 6 receipt protocol."""
import hashlib, json, tempfile, unittest
from pathlib import Path
import batch_execution as batch

class BatchReceiptTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory(); self.root=Path(self.tmp.name)/"archive"; (self.root/"output").mkdir(parents=True); (self.root/"counters").mkdir()
  for n,v in (("input-manifest.json",{"files":[]}),("config.json",{"runId":"r1"}),("source-manifest.json",{"sourceCommit":"a"*40,"candidateSha256":"b"*64,"runId":"r1"})):(self.root/n).write_text(json.dumps(v))
  self.output=Path(self.tmp.name)/"receipt.json"; self.jobs=[]
  for jid,(contract,names) in batch.CONTRACTS.items():
   physical=[]
   for name in names:
    rel=f"output/job-{jid}/{name}/part-00000.json" if name=="load-manifests" else f"output/job-{jid}/{name}/part-00000.parquet" if name!="manifests/run.json" else f"output/job-{jid}/manifests/run.json"
    p=self.root/rel; p.parent.mkdir(parents=True,exist_ok=True); p.write_bytes(b'{"runId":"r1"}' if rel.endswith(".json") else b"PAR1fixturePAR1")
    physical.append({"logical":name,"path":rel,"bytes":p.stat().st_size,"sha256":batch._sha(p)})
   counters={"records":jid}; (self.root/f"counters/{jid}.json").write_text(json.dumps({"counters":counters}))
   self.jobs.append({"id":jid,"contract":contract,"executionId":"exec1","state":"SUCCEEDED","outputs":list(names),"physicalOutputs":physical,"counters":counters})
  self._write_actual()
 def _write_actual(self,state="SUCCEEDED"):
  raw={"runId":"r1","executionId":"exec1","inputManifestSha256":batch._sha(self.root/"input-manifest.json"),"configSha256":batch._sha(self.root/"config.json"),"sourceSha256":batch._sha(self.root/"source-manifest.json"),"jobs":self.jobs,"actualJobs":[{"jobId":"job-1","kind":"EMR_STEP","state":state,"executionId":"exec1","runId":"r1"}]}
  (self.root/"observations.json").write_text(json.dumps(raw))
 def tearDown(self): self.tmp.cleanup()
 def test_complete_closed_inventory_is_local_unverified(self):
  r=batch.archive_receipt(self.root,self.output); self.assertEqual(r["status"],"COMPLETE_LOCAL_ARCHIVE"); self.assertEqual(r["trust"],"IMPORTED_UNVERIFIED"); self.assertEqual(len(r["logicalJobs"]),11)
 def test_mutated_output_rejected_by_declared_hash(self):
  batch.archive_receipt(self.root,self.output); p=self.root/self.jobs[0]["physicalOutputs"][0]["path"]; p.write_bytes(b"tamper")
  with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,Path(self.tmp.name)/"second.json")
 def test_job_id_required(self):
  p=self.root/"observations.json"; d=json.loads(p.read_text()); d["actualJobs"][0].pop("jobId"); p.write_text(json.dumps(d))
  with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.output)
 def test_missing_logical_output_is_rejected(self):
  self.jobs[0]["physicalOutputs"].pop(); self._write_actual()
  with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.output)
 def test_failed_outcome_emits_finite_noncomplete_receipt(self):
  self._write_actual("FAILED"); r=batch.archive_receipt(self.root,self.output); self.assertEqual(r["status"],"FAILED_LOCAL_ARCHIVE")
 def test_logical_pipeline_failure_survives_successful_provider_observations(self):
  p=self.root/"observations.json"; d=json.loads(p.read_text()); d["pipelineOutcome"]="FAILED"; p.write_text(json.dumps(d))
  r=batch.archive_receipt(self.root,self.output)
  self.assertEqual(r["actualExecution"]["state"],"FAILED")
  self.assertEqual(r["actualExecution"]["jobObservations"][0]["state"],"SUCCEEDED")
 def test_pipeline_outcome_precedence_retains_failure_and_uncertainty(self):
  p=self.root/"observations.json"; d=json.loads(p.read_text()); d["pipelineOutcome"]="UNCERTAIN"; d["actualJobs"][0]["state"]="FAILED"; p.write_text(json.dumps(d))
  r=batch.archive_receipt(self.root,self.output); self.assertEqual(r["actualExecution"]["state"],"FAILED")
 def test_unknown_pipeline_outcome_is_rejected(self):
  p=self.root/"observations.json"; d=json.loads(p.read_text()); d["pipelineOutcome"]="SUCCESSISH"; p.write_text(json.dumps(d))
  with self.assertRaisesRegex(batch.ProtocolError,"invalid pipeline outcome"): batch.archive_receipt(self.root,self.output)
 def test_identical_replay_is_idempotent_and_conflicting_replay_refused(self):
  one=batch.archive_receipt(self.root,self.output); self.assertEqual(batch.archive_receipt(self.root,self.output),one)
  self.jobs[0]["counters"]={"records":99}; self._write_actual()
  with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.output)
 def test_input_size_limit_and_submission_refusal(self):
  p=self.root/"config.json"; p.write_bytes(b"{"+b" "*batch.MAX_JSON_BYTES+b"}")
  with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.output)
  with self.assertRaises(batch.ProtocolError): batch.refuse_submission()
 def test_partitioned_logical_output_allows_multiple_parts(self):
  d=self.jobs[0]["physicalOutputs"][0]; original=self.root/d["path"]
  part=original.with_name("part-00001.parquet"); part.write_bytes(b"PAR1another-partPAR1")
  self.jobs[0]["physicalOutputs"].append({"logical":d["logical"],"path":part.relative_to(self.root).as_posix(),"bytes":part.stat().st_size,"sha256":batch._sha(part)})
  self._write_actual(); r=batch.archive_receipt(self.root,self.output)
  self.assertEqual(r["status"],"COMPLETE_LOCAL_ARCHIVE")
 def test_same_physical_file_can_back_distinct_logical_contracts(self):
  shared=self.jobs[0]["physicalOutputs"][0]
  self.jobs[1]["physicalOutputs"].append({**shared,"logical":self.jobs[1]["physicalOutputs"][0]["logical"]})
  self._write_actual(); r=batch.archive_receipt(self.root,self.output)
  self.assertEqual(r["status"],"COMPLETE_LOCAL_ARCHIVE")
 def test_shared_physical_file_with_conflicting_hash_is_rejected(self):
  shared=self.jobs[0]["physicalOutputs"][0]
  self.jobs[1]["physicalOutputs"].append({**shared,"logical":self.jobs[1]["physicalOutputs"][0]["logical"],"sha256":"c"*64})
  self._write_actual()
  with self.assertRaisesRegex(batch.ProtocolError,"shared physical output has conflicting bytes"):
   batch.archive_receipt(self.root,self.output)
 def test_noncomplete_execution_allows_missing_logical_output(self):
  self.jobs[0]["state"]="FAILED"
  for declaration in self.jobs[0]["physicalOutputs"]: (self.root/declaration["path"]).unlink()
  self.jobs[0]["physicalOutputs"].clear()
  self._write_actual("FAILED")
  r=batch.archive_receipt(self.root,self.output)
  self.assertEqual(r["status"],"FAILED_LOCAL_ARCHIVE")
 def test_noncomplete_execution_iterates_only_observed_logical_jobs(self):
  self.tearDown()
  for actual_state, expected in (("FAILED","FAILED"),("CANCELLED","CANCELLED"),("RUNNING","PARTIAL"),("UNKNOWN","UNCERTAIN")):
   for count in (0,1,3):
    with self.subTest(actual_state=actual_state,count=count):
     self.setUp()
     try:
      self.jobs=self.jobs[:count]
      for job in self.jobs:
       job["state"]="FAILED"; job["physicalOutputs"]=[]
      import shutil
      for job_dir in (self.root/"output").iterdir(): shutil.rmtree(job_dir)
      self._write_actual(actual_state)
      receipt=batch.archive_receipt(self.root,self.output)
      # FAILED logical observations outrank the synthetic provider-state matrix.
      self.assertEqual(receipt["actualExecution"]["state"],"FAILED" if count else expected)
      self.assertEqual(len(receipt["logicalJobs"]),count)
     finally: self.tearDown()
 def test_complete_execution_still_requires_all_logical_jobs(self):
  self.jobs=self.jobs[:-1]
  import shutil; shutil.rmtree(self.root/"output/job-11")
  (self.root/"counters/11.json").unlink()
  self._write_actual("SUCCEEDED")
  with self.assertRaisesRegex(batch.ProtocolError,"all eleven logical jobs"):
   batch.archive_receipt(self.root,self.output)
 def test_negative_counter_rejected(self):
  self.jobs[0]["counters"]={"records":-1}
  (self.root/"counters/1.json").write_text(json.dumps({"counters":{"records":-1}}))
  self._write_actual()
  with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.output)
 def test_invalid_parquet_placeholder_rejected(self):
  p=self.root/self.jobs[0]["physicalOutputs"][0]["path"]; p.write_bytes(b"not-parquet-data")
  d=self.jobs[0]["physicalOutputs"][0]; d.update(bytes=p.stat().st_size,sha256=batch._sha(p)); self._write_actual()
  with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.output)

if __name__=="__main__": unittest.main(verbosity=2)
