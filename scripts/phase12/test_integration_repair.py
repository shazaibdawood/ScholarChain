import importlib.util
import json
import hashlib
import os
import sys
import tempfile
import unittest
import time
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("integration_repair", Path(__file__).with_name("integration-repair.py"))
M = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = M
SPEC.loader.exec_module(M)


class IntegrationRepairTests(unittest.TestCase):
    def verified_context(self):
        if hasattr(self, "temp"):
            self.temp.cleanup()
        self.temp = tempfile.TemporaryDirectory(); self.root = Path(self.temp.name)
        git="a"*40; cluster="arn:aws:ecs:us-east-2:123456789012:cluster/demo"; configs={}; observations={}; roles={}
        def write(name,value):
            raw=json.dumps(value,separators=(",", ":")).encode(); (self.root/name).write_bytes(raw)
            return {"path":name,"sha256":hashlib.sha256(raw).hexdigest()}
        for role in M.ROLES:
            td=f"arn:aws:ecs:us-east-2:123456789012:task-definition/demo-{role}:1"; repo=f"123456789012.dkr.ecr.us-east-2.amazonaws.com/demo/{role}"
            roles[role]={"cluster_arn":cluster,"service_name":role,"task_definition_arn":td,"repository_uri":repo,"image_digest":"sha256:"+"b"*64,"expected_running_count":1}
            cfg={"scholarchain":{"production":{"role":role,"runId":"run-1","sourceId":"src-1","applicationSourceRevision":git}}}; cfgraw=json.dumps(cfg,separators=(",", ":"))
            configs[role]=write(role+"-config.json",cfg)
            svc={"services":[{"serviceName":role,"clusterArn":cluster,"serviceArn":f"arn:aws:ecs:us-east-2:123456789012:service/demo/{role}","status":"ACTIVE","taskDefinition":td,"desiredCount":1,"runningCount":1,"deployments":[{"taskDefinition":td,"rolloutState":"COMPLETED"}]}]}
            task={"tasks":[{"taskArn":f"arn:aws:ecs:us-east-2:123456789012:task/demo/{'a'*32}","taskDefinitionArn":td,"clusterArn":cluster,"lastStatus":"RUNNING","desiredStatus":"RUNNING","group":"service:"+role,"containers":[{"name":role,"image":repo+"@sha256:"+"b"*64,"imageDigest":"sha256:"+"b"*64,"lastStatus":"RUNNING"}]}]}
            definition={"taskDefinition":{"taskDefinitionArn":td,"family":"demo-"+role,"containerDefinitions":[{"name":role,"image":repo+"@sha256:"+"b"*64,"essential":True,"logConfiguration":{"logDriver":"awslogs","options":{"awslogs-group":"/ecs/scholarchain","awslogs-region":"us-east-2","awslogs-stream-prefix":"service"}},"environment":[{"name":"SCHOLARCHAIN_SERVICE_ROLE","value":role},{"name":"SCHOLARCHAIN_PRODUCTION_CONFIG_JSON","value":cfgraw}]}]}}
            observations[role]={"services":write(role+"-services.json",svc),"tasks":write(role+"-tasks.json",task),"task_definition":write(role+"-definition.json",definition)}
        manifest=write("deployment.json",{"source_sha":git,"roles":roles}); inputref=write("input.json",{"synthetic":True})
        ctx={"schema":"scholarchain.local-smoke-bindings.v1","source_sha":git,"dataset_source_sha256":inputref["sha256"],"run_id":"run-1","source_id":"src-1","origin":"https://service.example","principal":"p-1","expected_evidence":{"ev-1":{"sourceRecordId":"record-1"}},"deployment_manifest":manifest,"input_manifest":inputref,"runtime_configs":configs,"observations":observations,"capture_start":"2026-11-21T00:00:00Z","capture_end":"2026-11-22T00:00:00Z"}
        self.context_path=self.root/"context.json"; self.context_path.write_text(json.dumps(ctx),encoding="utf-8")
        self.context_sha=hashlib.sha256(self.context_path.read_bytes()).hexdigest()
        return M.verify_smoke_bindings(self.context_path,captured_at="2026-11-21T12:00:00Z",expected_context_sha256=self.context_sha)

    def tearDown(self):
        if hasattr(self, "temp"):
            self.temp.cleanup()

    def test_terraform_scopes_and_endpoints_remain_default_off(self):
        root = Path(__file__).resolve().parents[2]
        variables = (root / "infra/terraform/phase12-local-20261118/variables.tf").read_text(encoding="utf-8")
        network = (root / "infra/terraform/phase12-local-20261118/network.tf").read_text(encoding="utf-8")
        runtime = (root / "infra/terraform/phase12-local-20261118/runtime.tf").read_text(encoding="utf-8")
        for name in ("enable_interface_endpoints", "enable_bedrock_endpoint",
                     "enable_bedrock_runtime_endpoint", "enable_states_endpoint"):
            self.assertRegex(variables, rf'variable "{name}"\s*\{{\s*type\s*=\s*bool\s*default\s*=\s*false')
        self.assertIn('"bedrock-runtime"', network)
        self.assertIn('"bedrock:GetFoundationModelAvailability"', network)
        self.assertIn('"states:DescribeStateMachine", "states:StartExecution"', network)
        self.assertIn('"states:DescribeExecution"', network)
        self.assertIn('"runtime_peer"', runtime)
        self.assertIn('containerPath = "/tmp"', runtime)
        self.assertIn('default = { graph = [], vector = [], ranking = [], worker = [] }', variables)
        self.assertIn('bedrock:${var.region}::foundation-model/', variables)
        self.assertIn('var.worker_execution_name_prefix == "job-"', variables)
        self.assertIn('execution:")}:job-*', runtime)
        self.assertIn('Action = ["dynamodb:GetItem"], Resource = [aws_dynamodb_table.records["QuerySession"].arn]', runtime)
        self.assertIn('for_each = var.published_object_arns_by_role', runtime)
        self.assertIn('policy = length(each.value) == 0 ? jsonencode(', runtime)
        self.assertIn('Effect = "Deny", Action = "s3:GetObjectVersion", Resource = "*"', runtime)
        self.assertIn('Effect = "Allow", Action = ["s3:GetObjectVersion"], Resource = each.value', runtime)
        self.assertIn('Action = ["kms:Decrypt"], Resource = [aws_kms_key.data.arn]', runtime)
        self.assertIn('"kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.lake["reports"].arn', runtime)
        self.assertIn('alltrue([for arn in each.value : anytrue([', runtime)
        self.assertIn('aws_s3_bucket.lake["reports"].arn}/${trimsuffix', runtime)
        self.assertIn('aws_s3_bucket.lake["semantic-context"].arn}/', runtime)

    def test_transport_has_no_proxy_or_redirect_handler(self):
        source = (Path(__file__).with_name("integration-repair.py")).read_text(encoding="utf-8")
        self.assertIn('urllib.request.ProxyHandler({})', source)
        self.assertIn('class NoRedirect', source)

    @unittest.skipUnless(os.name == "posix", "supervised transport requires POSIX child containment")
    def test_authenticated_query_result_evidence_identity_and_redaction(self):
        observed = []
        expected_paths = ["/v1/query", "/v1/jobs/job-12345678-1234-4234-8234-123456789abc",
                          "/v1/query-results/query:production:" + "a"*64,
                          "/v1/queries/query:production:" + "a"*64 + "/evidence"]
        def transport(method, url, headers, body, timeout):
            path = url.removeprefix("https://service.example")
            # These assertions execute in the supervised child. Invalid requests
            # therefore fail the smoke even though parent memory is not shared.
            assert headers.get("Authorization") == "Bearer DO_NOT_LOG"
            assert headers.get("X-Trace-Id") == "trace-1"
            assert timeout <= 10
            if path == "/v1/query":
                assert method == "POST" and body is not None
                request = json.loads(body)
                assert request["question"] == "bounded"
                assert request["mode"] == "asynchronous"
            else:
                assert method == "GET" and body is None
            observed.append({"method": method, "path": path})
            if url.endswith("/v1/query"):
                value = {"queryId":"query:production:" + "a"*64, "jobId":"job-12345678-1234-4234-8234-123456789abc",
                         "statusUrl":"/v1/jobs/job-12345678-1234-4234-8234-123456789abc"}
            elif url.endswith("/v1/jobs/job-12345678-1234-4234-8234-123456789abc"):
                value = {"jobId":"job-12345678-1234-4234-8234-123456789abc", "queryId":"query:production:" + "a"*64,
                         "state":"SUCCEEDED", "resultUrl":"/v1/query-results/query:production:" + "a"*64}
            elif "/v1/query-results/" in url:
                value = {"queryId":"query:production:" + "a"*64, "mode":"synchronous",
                         "links":{"evidence":"/v1/queries/query:production:" + "a"*64 + "/evidence"}}
            else:
                value = {"queryId":"query:production:" + "a"*64,
                         "evidence":[{"evidenceId":"ev-1", "evidenceType":"TextChunk",
                                      "provenance":{"sourceRecordId":"record-1"}, "chunkId":"chunk-1"}]}
            return M.HttpResult(200, {"Content-Type":"application/json", "X-Trace-Id":"trace-1"}, json.dumps(value).encode())
        report = M.run_query_smoke(bindings=self.verified_context(), token="DO_NOT_LOG", query="bounded", trace_id="trace-1", transport=transport)
        rendered = json.dumps(report)
        self.assertNotIn("DO_NOT_LOG", rendered)
        self.assertEqual(report["calls"], 4)
        self.assertEqual([r["path"] for r in report["receipts"]], expected_paths)
        self.assertEqual([r["method"] for r in report["receipts"]], ["POST", "GET", "GET", "GET"])
        self.assertEqual(observed, [])  # Child-side observations are deliberately isolated.

    @unittest.skipUnless(os.name == "posix", "supervised transport requires POSIX child containment")
    def test_smoke_accepts_real_projection_without_invented_top_level_proof_fields(self):
        provenance = {"sourceRecordId": "record-1"}
        def transport(method, url, headers, body, timeout):
            path = url.removeprefix("https://service.example")
            if path == "/v1/query":
                value = {"queryId":"query:production:" + "a"*64, "jobId":"job-12345678-1234-4234-8234-123456789abc",
                         "statusUrl":"/v1/jobs/job-12345678-1234-4234-8234-123456789abc"}
            elif path == "/v1/jobs/job-12345678-1234-4234-8234-123456789abc":
                value = {"jobId":"job-12345678-1234-4234-8234-123456789abc", "queryId":"query:production:" + "a"*64,
                         "state":"SUCCEEDED", "resultUrl":"/v1/query-results/query:production:" + "a"*64}
            elif "/v1/query-results/" in path:
                value = {"queryId":"query:production:" + "a"*64, "mode":"synchronous",
                         "links":{"evidence":"/v1/queries/query:production:" + "a"*64 + "/evidence"}}
            else:
                value = {"queryId":"query:production:" + "a"*64,
                         "evidence":[{"evidenceId":"ev-1", "evidenceType":"TextChunk",
                                      "provenance":provenance, "chunkId":"chunk-1",
                                      "displayText":"A real projected citation", "score":0.91}]}
            return M.HttpResult(200, {"Content-Type":"application/json", "X-Trace-Id":"trace-1"}, json.dumps(value).encode())
        report = M.run_query_smoke(bindings=self.verified_context(), token="DO_NOT_LOG", query="bounded",
                                   trace_id="trace-1", transport=transport)
        self.assertEqual(report["status"], "PASS")
        self.assertEqual(report["calls"], 4)
        self.assertNotIn("DO_NOT_LOG", json.dumps(report))

    @unittest.skipUnless(os.name == "posix", "supervised transport requires POSIX child containment")
    def test_evidence_requires_projection_provenance(self):
        def transport(method, url, headers, body, timeout):
            path = url.removeprefix("https://service.example")
            if path == "/v1/query":
                value = {"queryId":"query:production:" + "a"*64, "jobId":"job-12345678-1234-4234-8234-123456789abc",
                         "statusUrl":"/v1/jobs/job-12345678-1234-4234-8234-123456789abc"}
            elif path == "/v1/jobs/job-12345678-1234-4234-8234-123456789abc":
                value = {"jobId":"job-12345678-1234-4234-8234-123456789abc", "queryId":"query:production:" + "a"*64,
                         "state":"SUCCEEDED", "resultUrl":"/v1/query-results/query:production:" + "a"*64}
            elif "/v1/query-results/" in path:
                value = {"queryId":"query:production:" + "a"*64, "mode":"synchronous",
                         "links":{"evidence":"/v1/queries/query:production:" + "a"*64 + "/evidence"}}
            else:
                value = {"queryId":"query:production:" + "a"*64,
                         "evidence":[{"evidenceId":"ev-1", "evidenceType":"TextChunk",
                                      "provenance":{"sourceRecordId":"wrong-record"}, "chunkId":"chunk-1"}]}
            return M.HttpResult(200, {"Content-Type":"application/json"}, json.dumps(value).encode())
        with self.assertRaises(M.SmokeFailure):
            M.run_query_smoke(bindings=self.verified_context(), token="t", query="q", trace_id="trace-1",
                transport=transport)

    def test_response_read_deadline_catches_slow_drip(self):
        class SlowResponse:
            fp = None
            def read(self, _size):
                time.sleep(0.03)
                return b""
        with self.assertRaisesRegex(M.SmokeFailure, "deadline"):
            M._read_deadline_limited(SlowResponse(), 0.01)

    @unittest.skipUnless(os.name == "posix", "supervised transport requires POSIX child containment")
    def test_fake_transport_hang_is_killed_before_return(self):
        started=time.monotonic()
        with self.assertRaisesRegex(M.SmokeFailure, "whole-operation deadline"):
            M.supervised_transport("GET", "https://service.example/x", {}, None, .15,
                                   transport=lambda *args: time.sleep(5))
        self.assertLess(time.monotonic()-started, 2)

    def test_transport_fails_closed_on_unsupported_platform(self):
        if os.name == "posix": self.skipTest("POSIX supervisor is available")
        with self.assertRaisesRegex(M.SmokeFailure, "unsupported"):
            M.supervised_transport("GET", "https://service.example/x", {}, None, 1)

    def test_smoke_rejects_bad_origin_identity_and_unexpected_evidence(self):
        with self.assertRaises(M.SmokeFailure):
            M.validate_origin("http://service.example")
        with self.assertRaises(M.SmokeFailure):
            M.run_query_smoke(bindings={"status":"PASS"}, token="t", query="q", trace_id="t")

    def test_context_input_manifest_and_role_image_hash_mutations_fail_closed(self):
        self.verified_context()
        for filename in ("input.json", "query-definition.json"):
            self.verified_context()
            target=self.root/filename
            target.write_bytes(target.read_bytes()+b" ")
            with self.assertRaises(M.SmokeFailure):
                M.verify_smoke_bindings(self.context_path,captured_at="2026-11-21T12:00:00Z",expected_context_sha256=self.context_sha)
        self.verified_context()
        self.context_path.write_text(self.context_path.read_text(encoding="utf-8").replace("run-1","run-2"),encoding="utf-8")
        with self.assertRaisesRegex(M.SmokeFailure,"frozen digest"):
            M.verify_smoke_bindings(self.context_path,captured_at="2026-11-21T12:00:00Z",expected_context_sha256=self.context_sha)

    def test_alarm_fail_closed_and_collection_accounting(self):
        with self.assertRaises(M.SmokeFailure): M.classify_alarms([{"name":"a", "state":"INSUFFICIENT_DATA"}])
        with self.assertRaises(M.SmokeFailure):
            M.classify_alarms([])
        report = M.collect_failure_report("query failed", lambda **_: (_ for _ in ()).throw(OSError()))
        self.assertEqual(report["primary_failure"], "query failed")
        self.assertEqual(report["collection_status"], "FAIL")

    def test_alarm_identity_and_collection_fail_closed(self):
        manifest={"alarms":[{"name":"a","arn":"arn:aws:cloudwatch:us-east-2:123456789012:alarm:a","account":"123456789012","region":"us-east-2"}]}
        def good(**kw):
            self.assertEqual(kw["operation"], "DescribeAlarms")
            self.assertEqual(kw["parameters"],{"names":["a"]})
            return {"MetricAlarms":[{"AlarmName":"a","AlarmArn":manifest["alarms"][0]["arn"],"StateValue":"OK"}],"CompositeAlarms":[]}
        self.assertEqual(M.collect_selected_alarms(manifest=manifest,executor=good,deadline=time.monotonic()+5)[0]["healthy"],True)
        for bad in ({"MetricAlarms":[{"AlarmName":"a","AlarmArn":"wrong","StateValue":"OK"}],"CompositeAlarms":[]}, {"MetricAlarms":[],"CompositeAlarms":[]}):
            with self.assertRaises(M.SmokeFailure): M.collect_selected_alarms(manifest=manifest,executor=lambda **_:bad,deadline=time.monotonic()+5)

    def test_ecs_collection_uses_closed_calls_and_respects_bounds(self):
        manifest={"roles":{r:{"cluster_arn":"arn:cluster","service_name":r,"task_definition_arn":"arn:td"} for r in M.ROLES}}
        calls=[]
        def fake(**kw):
            calls.append(kw["operation"])
            if kw["operation"]=="ListTasks": return {"taskArns":[],"_evidence":{"sha256":"a"*64}}
            if kw["operation"]=="DescribeServices": return {"services":[{}],"failures":[],"_evidence":{"sha256":"a"*64}}
            if kw["operation"]=="DescribeTaskDefinition": return {"taskDefinition":{},"_evidence":{"sha256":"a"*64}}
            return {"tasks":[],"failures":[],"_evidence":{"sha256":"a"*64}}
        result=M.collect_ecs_snapshot(manifest=manifest,executor=fake,deadline=time.monotonic()+20)
        self.assertEqual(result["status"],"LOCAL_COLLECTION_ONLY")
        self.assertEqual(calls.count("DescribeServices"),7)
        self.assertEqual(calls.count("DescribeTasks"),7)
        self.assertEqual(calls.count("DescribeTaskDefinition"),7)

    def test_bounded_runner_uses_helper_and_unique_evidence_paths(self):
        with tempfile.TemporaryDirectory() as d:
            calls=[]
            def fake(argv,**kwargs):
                calls.append((argv,kwargs)); return type("P",(),{"returncode":0,"stdout":b"","stderr":b""})()
            runner=M.BoundedCollectionRunner(Path(d)/"evidence",region="us-east-2",profile="readonly",popen=fake)
            # Helper invocation contract is inspectable without launching AWS/helper.
            self.assertEqual(runner.calls,0)
            argv=M.aws_read_command("DescribeAlarms",{"names":["approved"]})
            self.assertEqual(argv[0],"aws")
            runner.popen=lambda *a,**k: type("P",(),{"returncode":127,"stdout":b"","stderr":b""})()
            if os.name=="posix":
                with self.assertRaises(M.SmokeFailure): runner(argv=argv,deadline=time.monotonic()+5)
                self.assertEqual(runner.calls,1)
            else:
                with self.assertRaisesRegex(M.SmokeFailure,"POSIX"): runner(argv=argv,deadline=time.monotonic()+5)
                self.assertEqual(runner.calls,0)
            pending=Path(d)/"evidence/call-01.pending.json"
            if os.name=="posix": self.assertTrue(pending.is_file())
            self.assertIn("bounded-command.py",str(runner.helper))

    def test_collection_rejects_cli_injection_and_alarm_manifest_arn_mismatch(self):
        for op,params in (("DescribeAlarms",{"names":["--profile"]}),("ListTasks",{"cluster":"arn:aws:ecs:us-east-2:123456789012:cluster/x","serviceName":"x","extra":"--endpoint-url"}),("DescribeTasks",{"cluster":"arn:aws:ecs:us-east-2:123456789012:cluster/x","tasks":["--endpoint-url"]})):
            with self.assertRaises(M.SmokeFailure): M.aws_read_command(op,params)
        bad={"alarms":[{"name":"x","arn":"arn:aws:cloudwatch:us-east-2:000000000000:alarm:x","account":"123456789012","region":"us-east-2"}]}
        with self.assertRaises(M.SmokeFailure): M.collect_selected_alarms(manifest=bad,executor=lambda **_: {},deadline=time.monotonic()+3)

    def test_ecs_next_token_is_incomplete(self):
        manifest={"roles":{r:{"cluster_arn":"arn:aws:ecs:us-east-2:123456789012:cluster/demo","service_name":r,"task_definition_arn":"arn:aws:ecs:us-east-2:123456789012:task-definition/demo:1"} for r in M.ROLES}}
        def fake(**kw):
            op=kw["operation"]
            if op=="ListTasks": return {"taskArns":[],"nextToken":"more","_evidence":{"sha256":"a"*64}}
            if op=="DescribeServices": return {"services":[{}],"failures":[],"_evidence":{"sha256":"a"*64}}
            return {"taskDefinition":{},"_evidence":{"sha256":"a"*64}}
        with self.assertRaisesRegex(M.SmokeFailure,"paging"): M.collect_ecs_snapshot(manifest=manifest,executor=fake,deadline=time.monotonic()+30)

    def test_receipt_is_exclusive_and_contains_no_token(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "receipt.json"
            digest = M.write_immutable_receipt(path, {"status":"PASS", "trace":"t"})
            self.assertEqual(len(digest), 64)
            with self.assertRaises(FileExistsError):
                M.write_immutable_receipt(path, {"status":"changed"})
            if os.name != "nt":
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_failure_report_archive_status_is_prewrite_and_receipt_is_out_of_band(self):
        archived = {}
        def writer(report):
            archived["bytes"] = json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
            archived["alias"] = report
        result = M.collect_failure_report("primary", lambda **_: {"ok": True}, report_writer=writer)
        self.assertEqual(json.loads(archived["bytes"])["reporting_status"], "PENDING")
        self.assertEqual(archived["alias"]["reporting_status"], "PENDING")
        self.assertEqual(result["reporting_status"], "PENDING")
        self.assertEqual(result["persistence_receipt"], {"status": "WRITER_RETURNED", "artifact_sha256": None})

    def test_failure_report_writer_cannot_mutate_returned_collection(self):
        def writer(report):
            report["collection"]["ok"] = False
            report["collection"]["injected"] = True
        result = M.collect_failure_report("primary", lambda **_: {"ok": True}, report_writer=writer)
        self.assertEqual(result["collection"], {"ok": True})
        self.assertEqual(result["persistence_receipt"]["status"], "WRITER_RETURNED")

    def test_release_report_binds_raw_observation_and_rejects_forgery_or_secrets(self):
        bindings = self.verified_context()
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "alarm.json"
            raw = b'{"state":"ALARM"}'
            path.write_bytes(raw)
            ref = {"kind":"alarms", "path":str(path), "sha256":hashlib.sha256(raw).hexdigest(),
                   "identity":"all", "outcome":"ALARM"}
            report = M.assemble_local_release_report(bindings=bindings, primary_outcome="FAIL",
                observations=[ref], captured_at="2026-11-21T12:00:00Z")
            self.assertEqual(report["status"], "LOCAL_BINDINGS_ONLY")
            self.assertEqual(report["qualification"], "LIVE_QUALIFICATION_PENDING")
            self.assertFalse(report["aws_acceptance"])
            self.assertEqual(report["observations"][0]["raw_sha256"], ref["sha256"])
            self.assertEqual(set(report["role_observations"]), set(M.ROLES))
            self.assertEqual(report["outcome_status"], "CLAIM_NOT_VERIFIED")
            self.assertEqual(report["observations"][0]["verification"], "UNVERIFIED_OUTCOME_CLAIM")
            self.assertEqual(set(report["missing_kinds"]), {"smoke", "alarms", "ecs", "drain"})
            with self.assertRaisesRegex(M.SmokeFailure, "hash mismatch"):
                M.assemble_local_release_report(bindings=bindings, primary_outcome="PASS",
                    observations=[ref | {"sha256":"0"*64}], captured_at="2026-11-21T12:00:00Z")
            path.write_text('{"authorization":"Bearer hidden"}', encoding="utf-8")
            bad = ref | {"sha256":hashlib.sha256(path.read_bytes()).hexdigest()}
            with self.assertRaisesRegex(M.SmokeFailure, "prohibited"):
                M.assemble_local_release_report(bindings=bindings, primary_outcome="UNKNOWN",
                    observations=[bad], captured_at="2026-11-21T12:00:00Z")
        with self.assertRaises(M.SmokeFailure):
            M.assemble_local_release_report(bindings={"status":"PASS"}, primary_outcome="PASS",
                observations=[], captured_at="2026-11-21T12:00:00Z")
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "alarms.json"
            manifest={"alarms":[{"name":"a","arn":"arn:aws:cloudwatch:us-east-2:123456789012:alarm:a","account":"123456789012","region":"us-east-2"}]}
            native=M.collect_selected_alarms(manifest=manifest, executor=lambda **_: {
                "MetricAlarms":[{"AlarmName":"a","AlarmArn":manifest["alarms"][0]["arn"],"StateValue":"OK"}],
                "CompositeAlarms":[], "_evidence":{"stdout":"native.json","sha256":"a"*64,"result":"native.result"}}, deadline=time.monotonic()+5)
            path.write_text(json.dumps(native), encoding="utf-8")
            ref={"kind":"alarms","path":str(path),"sha256":hashlib.sha256(path.read_bytes()).hexdigest(),"identity":"all","outcome":"PASS"}
            result=M.assemble_local_release_report(bindings=bindings,primary_outcome="PASS",observations=[ref],captured_at="2026-11-21T12:00:00Z")
            self.assertEqual(result["observations"][0]["verification"],"NATIVE_ADAPTER_OUTPUT")
            self.assertNotIn("alarms",result["missing_kinds"])
            for bad_time in ("2026-11-21T12:00:00", "2026-11-21T12:00:00+01:00"):
                with self.assertRaisesRegex(M.SmokeFailure,"timestamp"):
                    M.assemble_local_release_report(bindings=bindings,primary_outcome="PASS",observations=[ref],captured_at=bad_time)

    def test_rollback_drain_requires_all_proofs(self):
        args = dict(current_sha="1"*40, previous_sha="2"*40, current_fingerprint="a"*64,
                    previous_fingerprint="b"*64, admission_stopped=True, in_flight=0, uncertain=0,
                    compatibility="COMPATIBLE")
        self.assertTrue(M.verify_drain_admission(**args)["admitted"])
        for key, value in (("uncertain", 1), ("compatibility", None), ("admission_stopped", False)):
            bad = dict(args); bad[key] = value
            with self.assertRaises(M.SmokeFailure): M.verify_drain_admission(**bad)

    def test_native_get_log_events_maps_verified_tasks_and_returns_local_receipts(self):
        bindings=self.verified_context(); seen=[]
        message=json.dumps({"event":"service_drain","drained":True,"uncertainWork":0,"interrupted":False,"executorTerminationUncertain":False},separators=(",",":"))
        def fake(**kw):
            self.assertEqual(kw["operation"],"GetLogEvents"); seen.append(kw["parameters"])
            return {"events":[{"timestamp":1795219260000,"message":message,"ingestionTime":1795219261000}],
                    "nextForwardToken":"f/next","_evidence":{"stdout":"native.json","sha256":"a"*64}}
        with tempfile.TemporaryDirectory() as d:
            receipt=M.collect_service_drain(bindings=bindings,start_utc="2026-11-21T00:00:00Z",end_utc="2026-11-21T00:10:00Z",evidence_dir=d,executor=fake)
            self.assertEqual(receipt["status"],"LOCAL_BINDINGS"); self.assertFalse(receipt["aws_approval"])
            drain_set=receipt["rollback_gate_drain_set"]
            self.assertEqual(set(drain_set),{"current_manifest_sha256","current_git_sha","captured_at_start","captured_at_end","roles"})
            self.assertEqual(len(drain_set["roles"]),7); self.assertEqual(len(seen),7)
            self.assertEqual(seen[0]["logStreamName"],"service/query/"+"a"*32)
            row=drain_set["roles"]["query"]
            self.assertEqual(row["service_drain_sha256"],hashlib.sha256(message.encode()).hexdigest())
            self.assertTrue(row["admissions_stopped"]); self.assertEqual(row["unfinished"],0)
            self.assertEqual(json.loads(Path(row["service_drain_file"]).read_text()),json.loads(message))
            self.assertEqual(receipt["observations"][0]["message_sha256"],hashlib.sha256(message.encode()).hexdigest())
            self.assertIn("not established",receipt["observations"][0]["page_coverage"])

    def test_native_drain_missing_uncertain_and_conflicting_events_fail_closed(self):
        bindings=self.verified_context()
        def run(events):
            with tempfile.TemporaryDirectory() as d:
                return M.collect_service_drain(bindings=bindings,start_utc="2026-11-21T00:00:00Z",end_utc="2026-11-21T00:10:00Z",evidence_dir=d,
                    executor=lambda **_: {"events":events,"_evidence":{"stdout":"native.json","sha256":"a"*64}})
        with self.assertRaisesRegex(M.SmokeFailure,"missing"):
            run([])
        uncertain=json.dumps({"event":"service_drain","drained":True,"uncertainWork":0,"interrupted":False,"executorTerminationUncertain":True})
        with self.assertRaisesRegex(M.SmokeFailure,"quiescent"):
            run([{"timestamp":1795219260000,"message":uncertain,"ingestionTime":1795219261000}])
        first=json.dumps({"event":"service_drain","drained":True,"uncertainWork":0,"interrupted":False,"executorTerminationUncertain":False})
        second=json.dumps({"event":"service_drain","drained":False,"uncertainWork":0,"interrupted":False,"executorTerminationUncertain":False})
        with self.assertRaisesRegex(M.SmokeFailure,"conflicting"):
            run([{"timestamp":1795219260000,"message":first,"ingestionTime":1795219261000},{"timestamp":1795219260001,"message":second,"ingestionTime":1795219261001}])

    def test_get_log_events_argv_is_closed_bounded_and_cli_stays_disabled(self):
        params={"logGroupName":"/ecs/demo","logStreamName":"service/query/abc","startTime":1,"endTime":600001,"limit":1000,"region":"us-east-2"}
        argv=M.aws_read_command("GetLogEvents",params)
        self.assertIn("--no-paginate",argv); self.assertIn("--region",argv); self.assertNotIn("--next-token",argv)
        self.assertEqual(argv[argv.index("--limit")+1],"1000")
        for bad in (params|{"endTime":600002},params|{"limit":1001},params|{"logGroupName":"arbitrary"}):
            with self.assertRaises(M.SmokeFailure): M.aws_read_command("GetLogEvents",bad)
        with self.assertRaises(SystemExit): M.main()

    def test_drain_wrong_stream_window_deadline_and_no_implicit_executor(self):
        bindings=self.verified_context()
        with self.assertRaisesRegex(M.SmokeFailure,"disabled"):
            M.collect_service_drain(bindings=bindings,start_utc="2026-11-21T00:00:00Z",end_utc="2026-11-21T00:10:00Z",evidence_dir="unused")
        def wrong_stream(**kw):
            self.assertEqual(kw["parameters"]["logStreamName"],"service/query/"+"a"*32)
            return {"events":[{"timestamp":1795219999999,"message":"{}","ingestionTime":1795220000000}],"_evidence":{"stdout":"native.json","sha256":"a"*64}}
        with tempfile.TemporaryDirectory() as d, self.assertRaisesRegex(M.SmokeFailure,"missing"):
            M.collect_service_drain(bindings=bindings,start_utc="2026-11-21T00:00:00Z",end_utc="2026-11-21T00:10:00Z",evidence_dir=d,executor=wrong_stream)
        ticks=iter((1.0,1.0,122.0))
        def expired_clock(): return next(ticks,122.0)
        with tempfile.TemporaryDirectory() as d, self.assertRaisesRegex(M.SmokeFailure,"deadline"):
            M.collect_service_drain(bindings=bindings,start_utc="2026-11-21T00:00:00Z",end_utc="2026-11-21T00:10:00Z",evidence_dir=d,
                executor=lambda **_: {"events":[],"_evidence":{"stdout":"native.json","sha256":"a"*64}},clock=expired_clock)


if __name__ == "__main__":
    unittest.main()
