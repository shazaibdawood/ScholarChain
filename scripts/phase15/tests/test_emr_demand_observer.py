import hashlib
import importlib.util
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

SOURCE = Path(__file__).parents[1] / "emr_demand_observer.py"
SPEC = importlib.util.spec_from_file_location("emr_demand_observer_test", SOURCE)
observer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(observer)


def compact(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def put(path, value):
    raw = compact(value)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


class ObserverTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.role_arn = "arn:aws:iam::001531385091:role/ReadOnly"
        self.sts_arn = "arn:aws:sts::001531385091:assumed-role/ReadOnly/session"
        self.cluster = "j-2ABCDEF123456"
        self.instance_ids = ["i-0123456789abcdef0", "i-1123456789abcdef0", "i-2123456789abcdef0"]
        self.requests, self.raws, self.evidence = {}, {}, {}
        for label, run_id, exp_id, start, end in (
            ("A", "fc029aea-097d-49e0-8dc0-abaf12f8b78f", "phase15-A", "2026-11-26T00:00:00Z", "2026-11-26T00:20:00Z"),
            ("B", "1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c", "phase15-B", "2026-11-26T00:30:00Z", "2026-11-26T01:00:00Z"),
        ):
            evidence = self.root / f"evidence-{label}"
            evidence.mkdir()
            request = {"runId": f"run-{label}-unit", "identity": {"account": "001531385091", "region": "us-east-2", "profile": "scholarchain-readiness", "roleArn": self.role_arn},
                       "deployment": {"planSha256": "a" * 64, "resources": {"emrClusterId": self.cluster}},
                       "experiment": {"experimentId": exp_id},
                       "source": {"commit": "c" * 40, "tree": "d" * 40, "clean": True},
                       "dataset": {"manifestSha256": "e" * 64},
                       "evidence": {"directory": str(evidence)},
                       "recipes": [{"action": "collect_emr", "service": "emr", "operation": "ListInstances",
                                    "parameters": {"clusterId": self.cluster}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False}]}
            self.requests[label] = request
            self.evidence[label] = evidence
            response_path = evidence / "aws-raw" / "call-00009" / "stdout.redacted.json"
            receipt_path = response_path.with_name("receipt.json")
            response = {"Instances": [{"Ec2InstanceId": x, "Status": {"State": "RUNNING"}} for x in self.instance_ids]}
            response_hash = put(response_path, response)
            put(receipt_path, {"schema": "scholarchain.aws-capture-receipt.v1", "operation": "emr:ListInstances",
                               "status": "PASS", "errorType": None, "originalResponseSha256": "b" * 64,
                               "redactedResponseSha256": response_hash, "rawResponseRetained": False,
                               "paginationStatus": "COMPLETE_SINGLE_PAGE"})
            self.raws[label] = {"schema": "scholarchain.phase15-live-raw.v1", "executionDesignation": "LIVE_OPERATION",
                                "requestSha256": observer.canonical_hash(request), "identity": {"account": "001531385091", "arn": self.sts_arn, "region": "us-east-2"},
                                "startedAtUtc": start, "endedAtUtc": end, "runId": request["runId"], "experimentId": exp_id,
                                "source": request["source"], "dataset": request["dataset"]}
        self.req_paths, self.raw_paths = {}, {}
        for label in ("A", "B"):
            self.req_paths[label] = self.root / f"request-{label}.json"
            self.raw_paths[label] = self.root / f"live-raw-{label}.json"
            self.req_paths[label].write_bytes(compact(self.requests[label]))
            self.raw_paths[label].write_bytes(compact(self.raws[label]))

    def tearDown(self):
        self.temp.cleanup()

    def scope(self, *, now=None):
        return observer.validate_live_pair(self.requests["A"], self.req_paths["A"].read_bytes(), self.raws["A"],
            self.requests["B"], self.req_paths["B"].read_bytes(), self.raws["B"],
            self.evidence["A"], self.evidence["B"], now=now)

    def test_actual_contract_join_and_closed_ten_queries(self):
        scope = self.scope(now=datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
        self.assertEqual(scope["clusterId"], self.cluster)
        self.assertEqual(len(scope["cpuInstanceIds"]), 3)
        self.assertLessEqual((observer.utc(scope["endUtc"]) - observer.utc(scope["startUtc"])).total_seconds(), 8100)
        queries = observer.build_queries(scope)
        self.assertEqual(len(queries), 10)
        self.assertTrue(all(q["MetricStat"]["Metric"]["Namespace"] == "AWS/ElasticMapReduce" for q in queries[:7]))
        self.assertEqual(queries[7]["MetricStat"]["Metric"]["MetricName"], "CPUUtilization")

    def test_wrong_request_hash_or_identity_refused(self):
        broken = dict(self.raws["A"]); broken["requestSha256"] = "0" * 64
        with self.assertRaises(observer.Refused):
            observer.validate_live_pair(self.requests["A"], self.req_paths["A"].read_bytes(), broken,
                self.requests["B"], self.req_paths["B"].read_bytes(), self.raws["B"], self.evidence["A"], self.evidence["B"])

    def test_duplicate_or_swapped_ab_pair_refused_before_capture(self):
        cases = [
            (self.req_paths["A"], self.raw_paths["A"], self.req_paths["A"], self.raw_paths["A"]),
            (self.req_paths["B"], self.raw_paths["B"], self.req_paths["B"], self.raw_paths["B"]),
            (self.req_paths["B"], self.raw_paths["B"], self.req_paths["A"], self.raw_paths["A"]),
        ]
        for index, (req_a, raw_a, req_b, raw_b) in enumerate(cases):
            output = self.root / f"invalid-pair-{index}"
            calls = []
            with self.assertRaises(observer.Refused):
                observer.execute(req_a, raw_a, req_b, raw_b, output,
                                 capture=lambda *args: calls.append(args),
                                 now=lambda: datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
            self.assertEqual(calls, [])
            self.assertFalse(output.exists())
        broken = json.loads(json.dumps(self.raws["A"])); broken["identity"]["arn"] = "arn:aws:sts::001531385091:assumed-role/Other/x"
        with self.assertRaises(observer.Refused):
            observer.validate_live_pair(self.requests["A"], self.req_paths["A"].read_bytes(), broken,
                self.requests["B"], self.req_paths["B"].read_bytes(), self.raws["B"], self.evidence["A"], self.evidence["B"])

    def test_request_recipe_cluster_must_be_exact(self):
        bad = json.loads(json.dumps(self.requests["A"])); bad["recipes"][0]["allowPageToken"] = True
        with self.assertRaises(observer.Refused): observer._request_bindings(bad)
        bad = json.loads(json.dumps(self.requests["A"])); bad["recipes"][0]["parameters"]["clusterId"] = "j-wrong"
        with self.assertRaises(observer.Refused): observer._request_bindings(bad)

    def test_pagination_incomplete_omits_cpu_but_keeps_emr_metrics(self):
        receipt = self.evidence["B"] / "aws-raw" / "call-00009" / "receipt.json"
        body = json.loads(receipt.read_text()); body["paginationStatus"] = "TRUNCATED"
        put(receipt, body)
        scope = self.scope(now=datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
        self.assertEqual(scope["cpuInstanceIds"], [])
        self.assertEqual(scope["cpuCoverage"], "UNKNOWN_INCOMPLETE_LIST_INSTANCES")
        self.assertEqual(len(observer.build_queries(scope)), 7)

    def test_missing_list_instances_receipt_means_unknown_cpu_not_zero(self):
        for label in ("A", "B"):
            (self.evidence[label] / "aws-raw" / "call-00009" / "receipt.json").unlink()
        scope = self.scope(now=datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
        self.assertEqual(scope["cpuInstanceIds"], [])
        self.assertEqual(scope["cpuCoverage"], "UNKNOWN_INCOMPLETE_LIST_INSTANCES")
        self.assertEqual(len(observer.build_queries(scope)), 7)

    def test_more_than_three_actual_owned_nodes_omits_cpu(self):
        for label in ("A", "B"):
            evidence = self.evidence[label] / "aws-raw" / "call-00009"
            ids = [f"i-{n:016x}" for n in range(1, 4)] if label == "A" else [f"i-{n:016x}" for n in range(4, 7)]
            response = {"Instances": [{"Ec2InstanceId": x} for x in ids]}
            response_path = evidence / "stdout.redacted.json"
            h = put(response_path, response)
            receipt = json.loads((evidence / "receipt.json").read_text()); receipt["redactedResponseSha256"] = h
            put(evidence / "receipt.json", receipt)
        scope = self.scope(now=datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
        self.assertEqual(scope["cpuInstanceIds"], [])

    def test_next_token_metrics_response_never_followed(self):
        calls = []
        def fake(command, out, err, deadline, cap):
            calls.append(command)
            is_identity = "sts" in command
            value = {"Account": "001531385091", "Arn": self.sts_arn} if is_identity else {"MetricDataResults": [], "NextToken": "opaque"}
            out.write_bytes(json.dumps(value).encode()); err.write_bytes(b"")
            return 0
        outdir = self.root / "capture"
        result = observer.execute(self.req_paths["A"], self.raw_paths["A"], self.req_paths["B"], self.raw_paths["B"], outdir,
            capture=fake, now=lambda: datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
        self.assertEqual(len(calls), 2)
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertFalse(result["nextTokenFollowed"])

    def test_happy_missing_samples_are_unknown_and_raw_calls_persist(self):
        calls = []
        def fake(command, out, err, deadline, cap):
            calls.append(command)
            is_identity = "sts" in command
            value = {"Account": "001531385091", "Arn": self.sts_arn} if is_identity else {"MetricDataResults": [
                {"Id": "emr1", "StatusCode": "PartialData", "Messages": ["partial"], "Timestamps": [], "Values": []}]}
            out.write_bytes(json.dumps(value).encode()); err.write_bytes(b"")
            return 0
        outdir = self.root / "capture"
        result = observer.execute(self.req_paths["A"], self.raw_paths["A"], self.req_paths["B"], self.raw_paths["B"], outdir,
            capture=fake, now=lambda: datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
        self.assertEqual(len(calls), 2)
        self.assertEqual(result["status"], "CAPTURED_WITH_MISSING_AS_UNKNOWN")
        self.assertEqual(result["missingSemantics"], "UNKNOWN_NOT_ZERO")
        self.assertEqual(len(result["missingQueryIds"]), 9)
        self.assertTrue((outdir / "01-identity.stdout.json").exists())
        self.assertTrue((outdir / "02-metrics.stdout.json").exists())
        self.assertEqual(result["metricResults"][0]["statusCode"], "PartialData")
        self.assertEqual(result["hostMemory"], "NOT_AVAILABLE_FROM_THESE_METRICS")

    def test_wrong_sts_stops_before_metrics(self):
        calls = []
        def fake(command, out, err, deadline, cap):
            calls.append(command)
            out.write_bytes(b'{"Account":"000000000000","Arn":"arn:aws:sts::000000000000:assumed-role/Other/x"}')
            err.write_bytes(b"")
            return 0
        result = observer.execute(self.req_paths["A"], self.raw_paths["A"], self.req_paths["B"], self.raw_paths["B"], self.root / "capture",
            capture=fake, now=lambda: datetime(2026, 11, 26, 2, tzinfo=timezone.utc))
        self.assertEqual(len(calls), 1)
        self.assertEqual(result["status"], "INCOMPLETE")

    def test_output_collision_refuses_before_capture(self):
        target = self.root / "present"; target.mkdir()
        calls = []
        with self.assertRaises(observer.Refused):
            observer.execute(self.req_paths["A"], self.raw_paths["A"], self.req_paths["B"], self.raw_paths["B"], target,
                             capture=lambda *args: calls.append(args), now=lambda: datetime(2026,11,26,2,tzinfo=timezone.utc))
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
