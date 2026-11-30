"""Physical archive and provenance adversarial tests; no provider access."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("batch_execution", ROOT / "scripts/phase12/batch_execution.py")
batch = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(batch)


class BatchReceiptAdversarialTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "archive"
        (self.root / "output").mkdir(parents=True)
        (self.root / "counters").mkdir()
        for name, data in (("input-manifest.json", {"entries": []}), ("config.json", {}),
                           ("source-manifest.json", {"sourceCommit": "a" * 40, "candidateSha256": "b" * 64})):
            (self.root / name).write_text(json.dumps(data), encoding="utf-8")
        jobs=[]
        for jid,(contract,outputs) in batch.CONTRACTS.items():
            for name in outputs:
                p=self.root / "output" / f"job-{jid}" / name
                # Physical relation outputs are directories containing part files.
                if name not in {"manifests/run.json", "load-manifests"}:
                    p.mkdir(parents=True, exist_ok=True)
                    parts = ("part-00000.parquet", "part-00001.parquet") if name == "researchers" else ("part-00000.parquet",)
                    for part in parts:
                        (p / part).write_bytes(b"PAR1fixturePAR1")
                else:
                    manifest_path = p / "manifest.json" if name == "load-manifests" else p
                    manifest_path.parent.mkdir(parents=True, exist_ok=True)
                    manifest_path.write_text(json.dumps({"runId": "run1", "manifest": "manifest.json"}), encoding="utf-8")
            counters={"records":jid}
            (self.root / "counters" / f"{jid}.json").write_text(json.dumps({"counters":counters}), encoding="utf-8")
            physical=[]
            for name in outputs:
                target=self.root/"output"/f"job-{jid}"/name
                files=[target] if target.is_file() else sorted(target.rglob("*"))
                for file in files:
                    if file.is_file():
                        physical.append({"logical":name,"path":file.relative_to(self.root).as_posix(),
                                         "bytes":file.stat().st_size,"sha256":batch._sha(file)})
            jobs.append({"id":jid,"contract":contract,"executionId":"exec-actual","state":"SUCCEEDED",
                         "physicalOutputs":physical,"counters":counters})
        raw={"runId":"run1","executionId":"exec-actual","inputManifestSha256":batch._sha(self.root/"input-manifest.json"),
             "configSha256":batch._sha(self.root/"config.json"),"sourceSha256":batch._sha(self.root/"source-manifest.json"),
             "jobs":jobs,"actualJobs":[{"jobId":"actual-1","kind":"BATCH","state":"SUCCEEDED",
                                           "executionId":"exec-actual","runId":"run1"}]}
        (self.root/"observations.json").write_text(json.dumps(raw), encoding="utf-8")
        self.out=Path(self.tmp.name)/"receipt.json"

    def tearDown(self): self.tmp.cleanup()

    def _raw(self):
        p=self.root/"observations.json"; return p,json.loads(p.read_text(encoding="utf-8"))

    def _set_observation_state(self, state, logical_count):
        p,d=self._raw()
        d["actualJobs"][0]["state"] = state
        d["jobs"] = d["jobs"][:logical_count]
        retained={f"job-{j['id']}" for j in d["jobs"]}
        for directory in (self.root/"output").iterdir():
            if directory.name not in retained:
                import shutil
                shutil.rmtree(directory)
        p.write_text(json.dumps(d),encoding="utf-8")

    def test_complete_physical_fixture_is_accepted(self):
        receipt=batch.archive_receipt(self.root,self.out)
        self.assertEqual(receipt["status"],"COMPLETE_LOCAL_ARCHIVE")

    def test_actual_job_id_required(self):
        p,d=self._raw(); d["actualJobs"]=[{"kind":"BATCH","state":"SUCCEEDED","executionId":"exec-actual","runId":"run1"}]; p.write_text(json.dumps(d))
        with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.out)

    def test_tampered_physical_output_is_bound_by_inventory(self):
        receipt=batch.archive_receipt(self.root,self.out)
        row=receipt["outputInventory"][0]; target=self.root/row["path"]
        target.write_bytes(b"tampered")
        # A replay destination is immutable; archive must independently validate
        # declarations against physical bytes before creating another receipt.
        second=Path(self.tmp.name)/"second.json"
        with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,second)

    def test_manifest_filename_is_not_a_relation_payload(self):
        p,d=self._raw()
        d["jobs"][0]["physicalOutputs"][0]["path"]="output/researchers/researchers"
        p.write_text(json.dumps(d),encoding="utf-8")
        with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.out)

    def test_noncomplete_states_accept_zero_or_partial_logical_records(self):
        expected={"FAILED":"FAILED_LOCAL_ARCHIVE", "CANCELLED":"CANCELLED_LOCAL_ARCHIVE",
                  "PARTIAL":"PARTIAL_LOCAL_ARCHIVE", "UNKNOWN":"UNCERTAIN_LOCAL_ARCHIVE"}
        for state,status in expected.items():
            for count in (0,1):
                with self.subTest(state=state,logical_count=count):
                    self.tmp.cleanup()
                    self.setUp()
                    try:
                        self._set_observation_state(state,count)
                        receipt=batch.archive_receipt(self.root,self.out)
                        self.assertEqual(receipt["status"],status)
                        self.assertEqual(len(receipt["logicalJobs"]),count)
                    finally:
                        self.tearDown()

    def test_complete_execution_with_missing_logical_records_is_rejected(self):
        p,d=self._raw(); d["jobs"]=[]
        p.write_text(json.dumps(d),encoding="utf-8")
        with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.out)

    def test_present_but_corrupted_counter_is_rejected(self):
        counter=self.root/"counters"/"1.json"
        counter.write_text(json.dumps({"counters":{"records":999}}),encoding="utf-8")
        with self.assertRaises(batch.ProtocolError): batch.archive_receipt(self.root,self.out)

    def test_identical_receipt_replay_is_idempotent(self):
        first=batch.archive_receipt(self.root,self.out)
        replay=batch.archive_receipt(self.root,self.out)
        self.assertEqual(replay,first)


if __name__ == "__main__": unittest.main(verbosity=2)
