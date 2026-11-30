"""Offline tests; synthetic receipt objects are test fixtures, never AWS evidence."""
import hashlib, importlib.util, json, tempfile, unittest, sys, time
from pathlib import Path

SCRIPT=Path(__file__).resolve().parents[1]/"native_phase6_fixture_export.py"
spec=importlib.util.spec_from_file_location("native_phase6_fixture_export",SCRIPT)
exporter=importlib.util.module_from_spec(spec); spec.loader.exec_module(exporter)
REPO=Path("C:/s6lc261114")
ACCEPTED=Path(r"C:/Users/shaza/GitHub/UIC/CS 441/ScholarChain/target/phase6-source25-experiment/acquired-connected/output")
FIXTURE=REPO/"tests/phase7/fixtures/acquired-connected-phase6.json"

class ExportTests(unittest.TestCase):
    def test_offline_normalization_matches_accepted_257_record_rows_and_mappings(self):
        """Uses prior accepted local bytes plus an explicitly synthetic test receipt."""
        files=sorted(p for p in ACCEPTED.rglob("*") if p.is_file())
        output=[]
        for p in files:
            rel=p.relative_to(ACCEPTED).as_posix(); raw=p.read_bytes()
            output.append({"path":"output/spark/"+rel,"bytes":len(raw),"sha256":hashlib.sha256(raw).hexdigest()})
        run=json.loads((ACCEPTED/"manifests/run.json").read_text(encoding="utf-8"))
        rid=run["runId"]
        binding_bytes=json.dumps({"sourceCommit":"a"*40,"candidateSha256":"b"*64}).encode()
        receipt={"schema":"scholarchain.phase6.batch-receipt.v2","status":"COMPLETE_LOCAL_ARCHIVE","trust":"IMPORTED_UNVERIFIED","identity":{"runId":rid,"executionId":"synthetic-test-execution","sourceSha256":hashlib.sha256(binding_bytes).hexdigest()},"source":{"sourceCommit":"a"*40},"logicalJobs":[{"id":i,"state":"SUCCEEDED"} for i in range(1,12)],"outputInventory":output}
        accepted=json.loads(FIXTURE.read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); receipt_path=root/"receipt.json"; receipt_path.write_text(json.dumps(receipt),encoding="utf-8")
            binding=root/"binding.json"; binding.write_bytes(binding_bytes)
            out=root/"export"
            result=exporter.export_fixture(ACCEPTED,receipt_path,binding,rid,out,max_files=1000,max_source_bytes=50_000_000,max_rows=100_000,max_seconds=180)
            self.assertEqual(result["status"],"COMPLETE_LOCAL_FIXTURE")
            produced=json.loads((out/"fixture.json").read_text(encoding="utf-8"))
            self.assertEqual(produced["run"],accepted["run"])
            self.assertEqual({x["name"]:x for x in produced["relations"]},{x["name"]:x for x in accepted["relations"]})
            self.assertEqual(produced["mappings"],accepted["mappings"])
            self.assertEqual(len(produced["sourceProof"]["files"]),235)
            publication=json.loads((out/"publication-files.json").read_text(encoding="utf-8"))
            self.assertTrue(all(Path(x["localPath"]).is_absolute() and Path(x["localPath"]).is_file() for x in publication["objects"]))
            export_receipt=json.loads((out/"export-receipt.json").read_text(encoding="utf-8"))
            self.assertTrue(all(Path(x["localPath"]).is_absolute() and Path(x["localPath"]).is_file() for x in export_receipt["outputs"].values()))
            self.assertEqual(result["identity"]["runId"],rid)
            self.assertIn("NOT_AUTHORIZED",json.loads((out/"publication-files.json").read_text(encoding="utf-8"))["publicationAuthority"])



    def test_real_batch_execution_archive_receipt_schema(self):
        """Runs the maintained receipt producer on its local test archive, never a cloud call."""
        phase12=str(REPO/"scripts/phase12")
        sys.path.insert(0,phase12)
        try:
            helper_spec=importlib.util.spec_from_file_location("existing_batch_execution_test",REPO/"scripts/phase12/test_batch_execution.py")
            helper=importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helper)
            case=helper.BatchReceiptTests("test_complete_closed_inventory_is_local_unverified"); case.setUp()
            try:
                receipt=helper.batch.archive_receipt(case.root,case.output)
                self.assertEqual(receipt["schema"],"scholarchain.phase6.batch-receipt.v2")
                self.assertEqual(set(receipt["identity"]),{"runId","executionId","inputManifestSha256","configSha256","sourceSha256"})
                self.assertEqual(len(receipt["logicalJobs"]),11)
                self.assertTrue(all(set(row)=={"path","bytes","sha256"} for row in receipt["outputInventory"]))
                self.assertEqual(receipt["status"],"COMPLETE_LOCAL_ARCHIVE")
            finally: case.tearDown()
        finally:
            if phase12 in sys.path: sys.path.remove(phase12)

    def _make_historical_export(self, root, output):
        files=sorted(p for p in root.rglob("*") if p.is_file())
        run=json.loads((root/"manifests/run.json").read_text(encoding="utf-8")); rid=run["runId"]
        binding_bytes=json.dumps({"sourceCommit":"a"*40,"candidateSha256":"b"*64}).encode()
        native_receipt={"schema":"scholarchain.phase6.batch-receipt.v2","status":"COMPLETE_LOCAL_ARCHIVE","trust":"IMPORTED_UNVERIFIED","identity":{"runId":rid,"executionId":"synthetic-test-execution","sourceSha256":hashlib.sha256(binding_bytes).hexdigest()},"source":{"sourceCommit":"a"*40},"logicalJobs":[{"id":i,"state":"SUCCEEDED"} for i in range(1,12)],"outputInventory":[{"path":"output/spark/"+p.relative_to(root).as_posix(),"bytes":p.stat().st_size,"sha256":hashlib.sha256(p.read_bytes()).hexdigest()} for p in files]}
        receipt_path=output.parent/"native-test-receipt.json"; receipt_path.write_text(json.dumps(native_receipt),encoding="utf-8")
        binding=output.parent/"source-manifest.json"; binding.write_bytes(binding_bytes)
        exporter.export_fixture(root,receipt_path,binding,rid,output,max_files=1000,max_source_bytes=50_000_000,max_rows=100_000,max_seconds=180)
        return rid

    def test_bind_requires_actual_scoped_create_only_version_receipt(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); out=root/"export"; rid=self._make_historical_export(ACCEPTED,out)
            manifest=json.loads((out/"publication-files.json").read_text(encoding="utf-8"))
            bucket="phase6-test-bucket"; prefix="runs/"+rid+"/"
            resource={"schema":"scholarchain.phase6.graph-resource-binding.v1","accountId":"001531385091","region":"us-east-2","bucket":bucket,"bucketArn":"arn:aws:s3:::"+bucket,"prefix":prefix,"fixtureKey":prefix+"fixture.json","maxFixtureBytes":exporter.LOADER_TOTAL_READ_CAP,"maxProofObjectBytes":exporter.LOADER_TOTAL_READ_CAP,"maxProofObjects":512,"maxTotalReadBytes":exporter.LOADER_TOTAL_READ_CAP,"maxS3Reads":513,"startupDeadlineMillis":120000}
            objects=[{"localPath":x["localPath"],"key":prefix+x["path"],"versionId":"test-version-"+str(i),"bytes":x["bytes"],"sha256":x["sha256"],"createdOnly":True,"checksumVerified":True} for i,x in enumerate(manifest["objects"])]
            pub={"schema":"scholarchain.phase6.graph-publication-receipt.v1","status":"VERIFIED_CREATE_ONLY","accountId":resource["accountId"],"region":resource["region"],"bucketArn":resource["bucketArn"],"bucket":bucket,"prefix":prefix,"objects":objects}
            pub_path=root/"publication-receipt.json"; pub_path.write_text(json.dumps(pub),encoding="utf-8"); resource_path=root/"resource.json"; resource_path.write_text(json.dumps(resource),encoding="utf-8")
            result=exporter.bind_published_run(out,pub_path,resource_path,root/"bound.json")
            self.assertEqual(result["status"],"BOUND_TO_SUPPLIED_CREATE_ONLY_VERSION_RECEIPT")
            self.assertEqual(result["binding"]["expectedRun"]["runId"],rid)
            self.assertEqual(len(result["binding"]["proofObjectsByPath"]),235)
            self.assertEqual({json.dumps(x,sort_keys=True) for x in result["binding"]["fixture"]["sources"]},{json.dumps(x,sort_keys=True) for x in result["binding"]["proofObjectsByPath"].values()})
            self.assertEqual(set(result["loaderPublishedRun"]),{"prefix","fixture","fixtureSha256","expectedRun","expectedProof","proofObjectsByPath","maxFixtureBytes","maxProofObjectBytes","maxTotalReadBytes","maxS3Reads","startupDeadlineMillis"})
            self.assertEqual(set(result["loaderPublishedRun"]["fixture"]),{"key","versionId","sha256","bytes","run","sources"})
            self.assertEqual(set(result["runtimePublishedConfig"]),{"bucket","prefix","fixture","fixtureSha256","expectedRun","expectedProof","proofObjectsByPath","maxFixtureBytes","maxProofObjectBytes"})
            self.assertEqual(set(result["runtimePublishedConfig"]["fixture"]),{"key","versionId","sha256","bytes","sources"})
            wrong_fixture=dict(resource); wrong_fixture["fixtureKey"]=prefix+"wrong.json"; resource_path.write_text(json.dumps(wrong_fixture),encoding="utf-8")
            with self.assertRaisesRegex(exporter.ExportError,"graph_fixture_key_mismatch"):
                exporter.bind_published_run(out,pub_path,resource_path,root/"wrong-fixture-key.json")
            resource_path.write_text(json.dumps(resource),encoding="utf-8")
            wrong_scope=dict(pub); wrong_scope["prefix"]="other/"; pub_path.write_text(json.dumps(wrong_scope),encoding="utf-8")
            with self.assertRaisesRegex(exporter.ExportError,"graph_publication_receipt_scope_invalid"):
                exporter.bind_published_run(out,pub_path,resource_path,root/"wrong-scope.json")
            pub["objects"][0]["sha256"]="f"*64; pub_path.write_text(json.dumps(pub),encoding="utf-8")
            with self.assertRaisesRegex(exporter.ExportError,"destination_object_binding_mismatch"):
                exporter.bind_published_run(out,pub_path,resource_path,root/"wrong-hash.json")
            pub["objects"][0]["sha256"]=manifest["objects"][0]["sha256"]
            pub["objects"][0]["versionId"]="null"
            pub_path.write_text(json.dumps(pub),encoding="utf-8")
            with self.assertRaisesRegex(exporter.ExportError,"destination_receipt_not_create_only_exact_version"):
                exporter.bind_published_run(out,pub_path,resource_path,root/"bad-bound.json")


    def test_bind_fixture_oversize_is_rejected_before_reading_bytes(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); export=root/"export"; export.mkdir(); fixture=export/"fixture.json"
            with fixture.open("wb") as stream: stream.truncate(exporter.LOADER_TOTAL_READ_CAP+1)
            bucket="phase6-test-bucket"; prefix="oversize/"
            resource={"schema":"scholarchain.phase6.graph-resource-binding.v1","accountId":"001531385091","region":"us-east-2","bucket":bucket,"bucketArn":"arn:aws:s3:::"+bucket,"prefix":prefix,"fixtureKey":prefix+"fixture.json","maxFixtureBytes":exporter.LOADER_TOTAL_READ_CAP,"maxProofObjectBytes":exporter.LOADER_TOTAL_READ_CAP,"maxProofObjects":512,"maxTotalReadBytes":exporter.LOADER_TOTAL_READ_CAP,"maxS3Reads":513,"startupDeadlineMillis":120000}
            receipt={"schema":"scholarchain.phase6.graph-publication-receipt.v1","status":"VERIFIED_CREATE_ONLY","accountId":resource["accountId"],"region":resource["region"],"bucketArn":resource["bucketArn"],"bucket":bucket,"prefix":prefix,"objects":[]}
            rp=root/"resource.json"; pp=root/"receipt.json"; rp.write_text(json.dumps(resource)); pp.write_text(json.dumps(receipt))
            with self.assertRaisesRegex(exporter.ExportError,"input_file_missing_unsafe_or_oversize"):
                exporter.bind_published_run(export,pp,rp,root/"out.json")

    def test_shared_bind_deadline_is_enforced_during_bounded_read(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"small.json"; p.write_bytes(b"{}")
            with self.assertRaisesRegex(exporter.ExportError,"bind_time_bound_exceeded"):
                exporter._read_bytes_bounded(p,10,time.monotonic()-1)

    def test_export_source_proof_record_loop_observes_caller_deadline(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)/"spark"; root.mkdir(); artifact=root/"proof.parquet"; artifact.write_bytes(b"actual-proof-bytes")
            deadline=time.monotonic()-1
            with self.assertRaisesRegex(exporter.ExportError,"time_bound_exceeded"):
                exporter._source_artifact_records([artifact],root,deadline)
            records=exporter._source_artifact_records([artifact],root,time.monotonic()+1)
            self.assertEqual(records,[{"path":"proof.parquet","bytes":len(b"actual-proof-bytes"),"sha256":hashlib.sha256(b"actual-proof-bytes").hexdigest()}])

    def test_combined_fixture_and_exact_source_proof_bytes_cap(self):
        with self.assertRaisesRegex(exporter.ExportError,"64MiB"):
            exporter._validate_combined_read(exporter.LOADER_TOTAL_READ_CAP,1)

    def test_source_binding_must_match_receipt_source_hash_and_commit(self):
        native={"identity":{"sourceSha256":"a"*64},"source":{"sourceCommit":"b"*40}}
        with self.assertRaisesRegex(exporter.ExportError,"binding_file_not_native_receipt_source_manifest"):
            exporter._verify_binding("c"*64,{"sourceCommit":"b"*40},native)
        with self.assertRaisesRegex(exporter.ExportError,"binding_source_commit_mismatch"):
            exporter._verify_binding("a"*64,{"sourceCommit":"d"*40},native)

    def test_parquet_schema_mismatch_refuses_without_coercion(self):
        import pyarrow as pa
        table=pa.table({"n":pa.array([1],type=pa.int64())})
        declared={"count":"1","schema":{"type":"struct","fields":[{"name":"n","type":"string","nullable":True,"metadata":{}}]}}
        with self.assertRaisesRegex(exporter.ExportError,"parquet_schema_type_mismatch"):
            exporter._verify_relation_schema("nodes",declared,table,pa)

    def test_run_identity_requires_lowercase_prefixed_uuid4(self):
        for bad in ("7d0441a3-7834-4b4d-8b4f-9c1afe623473","run-7d0441a3-7834-1b4d-8b4f-9c1afe623473","RUN-7d0441a3-7834-4b4d-8b4f-9c1afe623473"):
            with self.subTest(value=bad), self.assertRaises(exporter.ExportError): exporter.validate_bounds(bad,10,10,10,10)

    def test_exact_source_output_hash_and_size_are_required(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); spark=root/"spark"; spark.mkdir(); (spark/"x").write_bytes(b"abc")
            receipt={"schema":"scholarchain.phase6.batch-receipt.v2","status":"COMPLETE_LOCAL_ARCHIVE","trust":"IMPORTED_UNVERIFIED","identity":{"runId":"run-7d0441a3-7834-4b4d-8b4f-9c1afe623473","executionId":"x"},"logicalJobs":[{"id":i,"state":"SUCCEEDED"} for i in range(1,12)],"outputInventory":[{"path":"output/spark/x","bytes":2,"sha256":hashlib.sha256(b"ab").hexdigest()}]}
            with self.assertRaises(exporter.ExportError): exporter._verify_native_receipt(receipt,json.dumps(receipt).encode(),receipt["identity"]["runId"],spark,[spark/"x"],9999999999)

    def test_missing_receipt_member_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); spark=root/"spark"; spark.mkdir(); p=spark/"nodes.parquet"; p.write_bytes(b"data")
            receipt={"schema":"scholarchain.phase6.batch-receipt.v2","status":"COMPLETE_LOCAL_ARCHIVE","trust":"IMPORTED_UNVERIFIED","identity":{"runId":"run-7d0441a3-7834-4b4d-8b4f-9c1afe623473","executionId":"x"},"logicalJobs":[{"id":i,"state":"SUCCEEDED"} for i in range(1,12)],"outputInventory":[]}
            with self.assertRaises(exporter.ExportError): exporter._verify_native_receipt(receipt,json.dumps(receipt).encode(),receipt["identity"]["runId"],spark,[p],9999999999)

    def test_path_escape_and_aggregate_caps_refuse(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)
            with self.assertRaises(exporter.ExportError): exporter._safe_child(root,"../outside")
        with self.assertRaises(exporter.ExportError): exporter.validate_bounds("run-7d0441a3-7834-4b4d-8b4f-9c1afe623473",50001,10,10,10)
        with self.assertRaises(exporter.ExportError): exporter.validate_bounds("run-7d0441a3-7834-4b4d-8b4f-9c1afe623473",10,exporter.MAX_ARCHIVE_BYTES+1,10,10)

if __name__=="__main__": unittest.main()
