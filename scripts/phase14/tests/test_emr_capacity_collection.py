"""Offline boundary tests for EMR capacity page collection; synthetic only."""
from __future__ import annotations

from copy import deepcopy
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest


DEFAULT_SOURCE = Path(__file__).parents[1] / "operations.py"
SOURCE = Path(os.environ.get("EMR_CAPACITY_OPERATIONS_SOURCE", DEFAULT_SOURCE))
if not SOURCE.is_file():
    raise RuntimeError(f"operations module unavailable at {SOURCE}")
sys.path.insert(0, str(SOURCE.parents[2]))
spec = importlib.util.spec_from_file_location("phase14_capacity_operations_under_test", SOURCE)
ops = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = ops
spec.loader.exec_module(ops)


CLUSTER = "j-1234567890ABCDEF0"
TOKEN = "marker-issued-by-response"


def fleet_page(**overrides):
    value = {
        "InstanceFleets": [{
            "Id": "if-CORE12345678901234567890",
            "InstanceFleetType": "CORE",
            "TargetOnDemandCapacity": 2,
            "ProvisionedOnDemandCapacity": 0,
            "InstanceTypeSpecifications": [{"InstanceType": "m5.xlarge", "WeightedCapacity": 1}],
        }]
    }
    value.update(overrides)
    return value


def instances_page(**overrides):
    value = {"Instances": [{
        "Id": "i-0123456789abcdef0", "InstanceFleetId": "if-CORE12345678901234567890",
        "InstanceType": "m5.xlarge", "Ec2InstanceId": "i-0123456789abcdef0",
        "Status": {"State": "RUNNING"},
    }]}
    value.update(overrides)
    return value


class FakeAdapter:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, deepcopy(parameters)))
        if not self.responses:
            raise AssertionError("unexpected fake AWS call")
        return deepcopy(self.responses.pop(0))


class FakeCaptureRunner:
    """Only supplies the temporary capture directory; performs no command."""
    def __init__(self, root, **_kwargs):
        self.root = Path(root)


class FakePublishedRealAdapter(ops.RealAdapter):
    """RealAdapter.aws/_publish_capture with an injected zero-network response."""
    def __init__(self, request, output, responses):
        self.request = request
        self.output = Path(output)
        self.responses = list(responses)
        self._allowed = {f"emr:{r['operation']}" for r in request["recipes"]}
        self._phase15_ab_host = False
        self.identity = request["identity"]
        self.aws_env = {}
        self.clock = lambda: 0.0
        self.integration = SimpleNamespace(BoundedCollectionRunner=FakeCaptureRunner)
        self._sequence_lock = ops.threading.Lock()
        self._sequence = 0
        self.synthetic_calls = 0

    def _aws_read(self, key, parameters, runner):
        self.synthetic_calls += 1
        if not self.responses:
            raise AssertionError("unexpected synthetic adapter call")
        response = deepcopy(self.responses.pop(0))
        runner.root.mkdir(parents=True, exist_ok=True)
        (runner.root / "fake.stdout").write_text(json.dumps(response, sort_keys=True, separators=(",", ":")), encoding="utf-8")
        (runner.root / "fake.stderr").write_bytes(b"")
        return response


def make_session(operation="ListInstanceFleets", responses=None, *, max_pages=3, max_calls=3, max_rows=5):
    temp = tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-")
    output = Path(temp.name) / "evidence"
    output.mkdir()
    params = {"clusterId": CLUSTER}
    recipe = {"action": "collect_emr", "service": "emr", "operation": operation, "parameters": params,
              "maxCalls": max_calls, "maxPages": max_pages, "allowPageToken": True}
    request = {
        "runId": "SYNTHETIC-NOAUTHORITY",
        "identity": {"account": "001531385091", "region": "us-east-2"},
        "deployment": {"resources": {"emrClusterId": CLUSTER}},
        "actions": ["collect_emr"],
        "recipes": [recipe],
        "bounds": {"maxCalls": 10, "maxBytes": 100000, "maxPages": 5, "maxRows": max_rows},
        "cost": {"ledgerSha256": "a" * 64, "cutoffUtc": "2026-11-26T00:00:00Z", "grossCeilingCents": 100,
                 "reconciledGrossCents": 0, "residualReserveCents": 100, "maximumRunCents": 100},
    }
    adapter = FakeAdapter(responses or [])
    session = ops.Session(request, {}, output, adapter, 10**9, {f"emr:{operation}"}, lambda: 0.0, lambda: 0.0)
    session._identity_result = {"verified": True}
    return temp, session, adapter


class EmrCapacityPageTests(unittest.TestCase):
    def test_optional_capacity_fields_remain_absent_or_none_without_defaults(self):
        page = {"InstanceFleets": [
            {"Id": "if-1", "InstanceFleetType": "CORE"},
            {"Id": "if-2", "InstanceFleetType": "TASK", "TargetSpotCapacity": None},
        ]}
        self.assertIsNone(ops._validate_emr_capacity_page("ListInstanceFleets", page, 4))
        self.assertNotIn("ProvisionedOnDemandCapacity", page["InstanceFleets"][0])
        self.assertNotIn("TargetOnDemandCapacity", page["InstanceFleets"][0])
        self.assertIsNone(page["InstanceFleets"][1]["TargetSpotCapacity"])

    def test_instance_pages_allow_optional_status_and_identity_fields_to_be_unknown(self):
        page = {"Instances": [{"Id": "i-1"}, {"Id": "i-2", "Status": None}]}
        self.assertIsNone(ops._validate_emr_capacity_page("ListInstances", page, 4))
        self.assertEqual(set(page["Instances"][0]), {"Id"})
        self.assertIsNone(page["Instances"][1]["Status"])

    def test_describe_cluster_never_infers_capacity_from_fabricated_nested_arrays(self):
        recipe = {"service": "emr", "operation": "DescribeCluster", "parameters": {"clusterId": CLUSTER}}
        fabricated = {"Cluster": {"Id": CLUSTER,
            "InstanceFleets": [{"TargetOnDemandCapacity": 8, "ProvisionedOnDemandCapacity": 8}],
            "InstanceGroups": [{"RequestedInstanceCount": 8, "RunningInstanceCount": 8}]}}
        measurements = ops._native_measurements(recipe, fabricated, None, "2026-11-26T18:00:00Z")
        self.assertEqual(measurements, [])

    def test_invalid_top_level_shape_rows_markers_and_row_caps_are_refused(self):
        invalid = [
            ("ListInstanceFleets", {"Instances": []}, 5),
            ("ListInstances", {"Instances": "not-a-list"}, 5),
            ("ListInstanceFleets", {"InstanceFleets": [{"Id": "if-1"}, {"Id": "if-2"}]}, 1),
            ("ListInstances", {"Instances": [None]}, 5),
            ("ListInstances", {"Instances": [], "Marker": True}, 5),
            ("ListInstances", {"Instances": [], "Marker": "x" * 2049}, 5),
        ]
        for operation, page, cap in invalid:
            with self.subTest(operation=operation, page=page):
                with self.assertRaises(ops.GateError):
                    ops._validate_emr_capacity_page(operation, page, cap)

    def test_duplicate_and_malformed_ids_and_types_are_refused(self):
        pages = [
            ("ListInstanceFleets", {"InstanceFleets": [{"Id": "if-1"}, {"Id": "if-1"}]}),
            ("ListInstanceFleets", {"InstanceFleets": [{"Id": False}]}),
            ("ListInstanceFleets", {"InstanceFleets": [{"InstanceFleetType": "OTHER"}]}),
            ("ListInstances", {"Instances": [{"Id": "i-1", "InstanceType": ""}]}),
            ("ListInstances", {"Instances": [{"Id": "i-1", "Status": {"State": 7}}]}),
        ]
        for operation, page in pages:
            with self.subTest(operation=operation, page=page):
                with self.assertRaises(ops.GateError):
                    ops._validate_emr_capacity_page(operation, page, 10)

    def test_capacity_and_weight_reject_boolean_negative_float_and_nonfinite_values(self):
        for value in (True, -1, 1.5, float("nan"), float("inf")):
            with self.subTest(value=value):
                with self.assertRaises(ops.GateError):
                    ops._validate_emr_capacity_page("ListInstanceFleets", fleet_page(InstanceFleets=[{
                        "Id": "if-1", "TargetOnDemandCapacity": value,
                    }]), 10)
        for value in (True, 0, 1.5, float("nan"), float("inf")):
            with self.subTest(weight=value):
                with self.assertRaises(ops.GateError):
                    ops._validate_emr_capacity_page("ListInstanceFleets", fleet_page(InstanceFleets=[{
                        "Id": "if-1", "InstanceTypeSpecifications": [{"InstanceType": "m5.xlarge", "WeightedCapacity": value}],
                    }]), 10)

    def test_nested_specification_rows_are_bounded_and_types_unique(self):
        page = fleet_page(InstanceFleets=[{"Id": "if-1", "InstanceTypeSpecifications": [
            {"InstanceType": "m5.xlarge", "WeightedCapacity": 1}, {"InstanceType": "m5.2xlarge", "WeightedCapacity": 2},
        ]}])
        with self.assertRaises(ops.GateError):
            ops._validate_emr_capacity_page("ListInstanceFleets", page, 1)
        duplicate = fleet_page(InstanceFleets=[{"Id": "if-1", "InstanceTypeSpecifications": [
            {"InstanceType": "m5.xlarge", "WeightedCapacity": 1}, {"InstanceType": "m5.xlarge", "WeightedCapacity": 2},
        ]}])
        with self.assertRaises(ops.GateError):
            ops._validate_emr_capacity_page("ListInstanceFleets", duplicate, 5)

    def test_custom_argv_uses_exact_json_input_and_response_marker_not_cli_marker(self):
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        for operation, cli_name in (("ListInstanceFleets", "list-instance-fleets"), ("ListInstances", "list-instances")):
            initial = adapter._custom_aws_argv(f"emr:{operation}", {"clusterId": CLUSTER})
            continuation = adapter._custom_aws_argv(f"emr:{operation}", {"clusterId": CLUSTER, "Marker": TOKEN})
            expected_initial = {"ClusterId": CLUSTER}
            expected_next = {"ClusterId": CLUSTER, "Marker": TOKEN}
            for argv, expected in ((initial, expected_initial), (continuation, expected_next)):
                self.assertEqual(argv[:4], ["aws", "emr", cli_name, "--cli-input-json"])
                self.assertEqual(json.loads(argv[4]), expected)
                self.assertIn("--no-paginate", argv)
                self.assertNotIn("--marker", argv)
                self.assertNotIn("--max-items", argv)
                self.assertNotIn("--page-size", argv)
        with self.assertRaises(ops.GateError):
            adapter._custom_aws_argv("emr:ListInstanceFleets", {"clusterId": CLUSTER, "Marker": TOKEN, "pageSize": 2})

    def test_session_consumes_only_response_issued_marker_and_preserves_unknown_fields(self):
        temp, session, adapter = make_session(responses=[fleet_page(Marker=TOKEN),
            {"InstanceFleets": [{"Id": "if-TASK12345678901234567890", "InstanceFleetType": "TASK"}]}])
        self.addCleanup(temp.cleanup)
        first = session.aws("emr", "ListInstanceFleets", {"clusterId": CLUSTER}, recipe_index=0)
        self.assertIn("Marker", first)
        continuation = session.next_page_parameters(first, 0)
        self.assertEqual(continuation, {"clusterId": CLUSTER, "Marker": TOKEN})
        second = session.aws("emr", "ListInstanceFleets", continuation, recipe_index=0)
        self.assertNotIn("ProvisionedOnDemandCapacity", second["InstanceFleets"][0])
        self.assertIsNone(session.next_page_parameters(second, 0))
        self.assertEqual([call[2] for call in adapter.calls], [
            {"clusterId": CLUSTER}, {"clusterId": CLUSTER, "Marker": TOKEN},
        ])
        with self.assertRaises(ops.GateError):
            session.aws("emr", "ListInstanceFleets", {"clusterId": CLUSTER, "Marker": TOKEN}, recipe_index=0)
        self.assertEqual(len(adapter.calls), 2)

    def test_arbitrary_marker_wrong_cluster_and_page_cap_refuse_before_fake_adapter(self):
        temp, session, adapter = make_session(responses=[fleet_page(Marker=TOKEN)])
        self.addCleanup(temp.cleanup)
        with self.assertRaises(ops.GateError):
            session.aws("emr", "ListInstanceFleets", {"clusterId": CLUSTER, "Marker": "caller-chosen"}, recipe_index=0)
        with self.assertRaises(ops.GateError):
            session.aws("emr", "ListInstanceFleets", {"clusterId": "j-OTHER"}, recipe_index=0)
        self.assertEqual(adapter.calls, [])

        temp2, capped, capped_adapter = make_session(responses=[fleet_page(Marker=TOKEN)], max_pages=1)
        self.addCleanup(temp2.cleanup)
        first = capped.aws("emr", "ListInstanceFleets", {"clusterId": CLUSTER}, recipe_index=0)
        with self.assertRaisesRegex(ops.GateError, "aws_page_cap"):
            capped.next_page_parameters(first, 0)
        self.assertEqual(len(capped_adapter.calls), 1)

    def test_list_instances_uses_same_closed_cluster_and_marker_contract(self):
        temp, session, adapter = make_session("ListInstances", responses=[instances_page(Marker=TOKEN), instances_page()])
        self.addCleanup(temp.cleanup)
        first = session.aws("emr", "ListInstances", {"clusterId": CLUSTER}, recipe_index=0)
        continuation = session.next_page_parameters(first, 0)
        self.assertEqual(continuation, {"clusterId": CLUSTER, "Marker": TOKEN})
        second = session.aws("emr", "ListInstances", continuation, recipe_index=0)
        self.assertEqual(len(second["Instances"]), 1)
        self.assertEqual(len(adapter.calls), 2)

    def test_real_capture_and_session_keep_marker_private_and_mark_two_pages_truncated(self):
        for operation, page, second_page in (
            ("ListInstanceFleets", fleet_page(Marker=TOKEN), fleet_page(InstanceFleets=[{"Id":"if-TASK12345678901234567890","InstanceFleetType":"TASK"}])),
            ("ListInstances", instances_page(Marker=TOKEN), instances_page(Instances=[{"Id":"i-abcdef01234567890","InstanceFleetId":"if-CORE12345678901234567890","InstanceType":"m5.xlarge"}])),
        ):
            with self.subTest(operation=operation):
                temp, session, _ = make_session(operation=operation, responses=[])
                self.addCleanup(temp.cleanup)
                output=session.output
                adapter=FakePublishedRealAdapter(session.request,output,[page,second_page])
                session.adapter=adapter
                first=session.aws("emr",operation,{"clusterId":CLUSTER},recipe_index=0)
                self.assertEqual(first["_evidence"]["paginationStatus"],"TRUNCATED")
                self.assertNotIn("Marker",first)
                self.assertNotIn(TOKEN,json.dumps(first,sort_keys=True))
                next_parameters=session.next_page_parameters(first,0)
                self.assertEqual(next_parameters,{"clusterId":CLUSTER,"Marker":TOKEN})
                second=session.aws("emr",operation,next_parameters,recipe_index=0)
                self.assertEqual(second["_evidence"]["paginationStatus"],"COMPLETE_SINGLE_PAGE")
                self.assertNotIn("Marker",second)
                self.assertIsNone(session.next_page_parameters(second,0))
                self.assertEqual(adapter.synthetic_calls,2)
                call_dirs=sorted((output/"aws-raw").glob("call-*"))
                self.assertEqual(len(call_dirs),2)
                receipt1=json.loads((call_dirs[0]/"receipt.json").read_text(encoding="utf-8"))
                receipt2=json.loads((call_dirs[1]/"receipt.json").read_text(encoding="utf-8"))
                self.assertEqual(receipt1["paginationStatus"],"TRUNCATED")
                self.assertEqual(receipt2["paginationStatus"],"COMPLETE_SINGLE_PAGE")
                retained=(call_dirs[0]/"stdout.redacted.json").read_text(encoding="utf-8")
                self.assertNotIn(TOKEN,retained)
                self.assertNotIn('"Marker"',retained)
                self.assertFalse(receipt1["rawResponseRetained"])

    def test_real_capture_and_session_flag_all_malformed_markers_without_continuation(self):
        for operation, page_factory in (("ListInstanceFleets",fleet_page),("ListInstances",instances_page)):
            for marker in ("",None,True,"x"*2049):
                with self.subTest(operation=operation,markerType=type(marker).__name__,markerLength=len(marker) if isinstance(marker,str) else None):
                    temp,session,_=make_session(operation=operation,responses=[])
                    self.addCleanup(temp.cleanup)
                    page=page_factory(**{"Marker":marker})
                    adapter=FakePublishedRealAdapter(session.request,session.output,[page])
                    session.adapter=adapter
                    result=session.aws("emr",operation,{"clusterId":CLUSTER},recipe_index=0)
                    self.assertEqual(result["_evidence"]["paginationStatus"],"MALFORMED_MARKER")
                    self.assertIsNone(session.next_page_parameters(result,0))
                    self.assertEqual(adapter.synthetic_calls,1)
                    call_dirs=list((session.output/"aws-raw").glob("call-*"))
                    self.assertEqual(len(call_dirs),1)
                    receipt=json.loads((call_dirs[0]/"receipt.json").read_text(encoding="utf-8"))
                    self.assertEqual(receipt["paginationStatus"],"MALFORMED_MARKER")
                    public=json.loads((call_dirs[0]/"stdout.redacted.json").read_text(encoding="utf-8"))
                    self.assertNotIn("Marker",public)
                    self.assertEqual(list(adapter.responses),[])

    def test_real_capture_without_marker_is_complete_single_page_for_both_operations(self):
        for operation, page in (("ListInstanceFleets",fleet_page()),("ListInstances",instances_page())):
            with self.subTest(operation=operation):
                temp,session,_=make_session(operation=operation,responses=[])
                self.addCleanup(temp.cleanup)
                adapter=FakePublishedRealAdapter(session.request,session.output,[page])
                session.adapter=adapter
                result=session.aws("emr",operation,{"clusterId":CLUSTER},recipe_index=0)
                self.assertEqual(result["_evidence"]["paginationStatus"],"COMPLETE_SINGLE_PAGE")
                self.assertIsNone(session.next_page_parameters(result,0))
                self.assertEqual(adapter.synthetic_calls,1)
                receipt=json.loads(Path(result["_evidence"]["result"]).read_text(encoding="utf-8"))
                self.assertEqual(receipt["paginationStatus"],"COMPLETE_SINGLE_PAGE")


if __name__ == "__main__":
    unittest.main()
