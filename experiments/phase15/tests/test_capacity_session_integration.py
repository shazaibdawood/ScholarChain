"""Integration of the runner candidate with the separately authored operations Session."""
import importlib.util
import json
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from test_capacity_projection import LIVE, fixture

ROOT = Path(__file__).resolve().parents[3]
OPS_PATH = ROOT / "scripts" / "phase14" / "operations.py"
OPS_SPEC = importlib.util.spec_from_file_location("phase15_v02_actual_operations", OPS_PATH)
OPS = importlib.util.module_from_spec(OPS_SPEC)
OPS_SPEC.loader.exec_module(OPS)
sys.modules["scripts.phase14.operations"] = OPS


class FakeAdapter:
    def __init__(self, responses):
        self.responses = responses
        self.calls = []
    def bind(self, _allowed, _deadline):
        pass
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        return self.responses[operation]


def run_collection(*, marker=False, max_calls=2):
    cluster, fleet_recipe, fleets, instance_recipe, instances = fixture()
    for recipe in (fleet_recipe, instance_recipe):
        recipe.update({"allowPageToken": False, "maxCalls": 1, "maxPages": 1})
    if marker:
        fleets["Marker"] = "opaque-issued-cursor"
        instances["Marker"] = "opaque-issued-cursor-2"
    recipes = [fleet_recipe, instance_recipe]
    request = {"runId": "v02-capacity-test", "actions": ["collect_emr"], "recipes": recipes,
        "identity": {"account": "123456789012", "region": "us-east-2"},
        "deployment": {"resources": {"emrClusterId": cluster}},
        "bounds": {"maxCalls": max_calls, "maxBytes": 100000, "maxRows": 20,
            "maxPages": 2, "maxDurationSeconds": 60, "timeoutSeconds": 1},
        "cost": {"ledgerSha256": "a"*64, "cutoffUtc": "2026-11-26T00:00:00Z",
            "grossCeilingCents": 1, "reconciledGrossCents": 0, "residualReserveCents": 1,
            "maximumRunCents": 1},
        "experiment": {"experimentId": "phase15-A", "plan": {}}}
    fleets["_evidence"] = {"paginationStatus": "TRUNCATED" if marker else "COMPLETE_SINGLE_PAGE"}
    instances["_evidence"] = {"paginationStatus": "TRUNCATED" if marker else "COMPLETE_SINGLE_PAGE"}
    adapter = FakeAdapter({"ListInstanceFleets": fleets, "ListInstances": instances})
    with tempfile.TemporaryDirectory() as directory:
        session = OPS.Session(request, {}, directory, adapter, time.monotonic() + 50,
            {"emr:ListInstanceFleets", "emr:ListInstances"}, time.monotonic,
            lambda: datetime.now(timezone.utc))
        # The integration tests isolate the recipe-index and response path after identity setup.
        session._identity_result = {"account": "123456789012", "region": "us-east-2"}
        runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
        runner.session = session; runner.clock = time.monotonic; runner.sleep = lambda _seconds: None
        runner.request = request; runner._experiment = {"actions": {"telemetry": "collect_emr"},
            "plan": {"metricProjection": {}}}; runner._phase = "A"
        runner._recipes = {}; runner._recipe_calls = {}; runner._http_calls = 0
        runner._rows = []; runner._telemetry = []; runner._lock = threading.Lock()
        runner._started = time.monotonic(); runner._cell_timings = {}
        return runner, adapter


class CapacitySessionIntegrationTests(unittest.TestCase):
    def test_real_session_dispatches_both_indices_and_bounds_calls(self):
        runner, adapter = run_collection()
        row = runner._collect("baseline")
        self.assertEqual([call[1] for call in adapter.calls], ["ListInstanceFleets", "ListInstances"])
        self.assertEqual([call[2] for call in adapter.calls], [{"clusterId": "j-CLUSTER1"}, {"clusterId": "j-CLUSTER1"}])
        self.assertEqual(runner.session.calls, 2)
        self.assertEqual({item["metric"]: item["value"] for item in row["samples"]},
            {"requested_capacity": 2, "desired_capacity": 2, "provisioned_capacity": 2, "running_capacity": 1})

    def test_missing_pagination_status_stays_unknown(self):
        runner, adapter = run_collection()
        adapter.responses["ListInstanceFleets"].pop("_evidence")
        row = runner._collect("baseline")
        self.assertEqual(runner.session.calls, 2)
        self.assertTrue(all(item["value"] is None and item["missingReason"] == "capacity_pagination_coverage_unknown"
                            for item in row["samples"]))

    def test_marker_response_stays_unknown_without_unapproved_page_followup(self):
        runner, adapter = run_collection(marker=True)
        row = runner._collect("baseline")
        self.assertEqual(runner.session.calls, 2)
        self.assertTrue(all(item["value"] is None and item["missingReason"] == "capacity_observation_truncated"
                            for item in row["samples"]))
        self.assertEqual(len(adapter.calls), 2)

    def test_session_and_runner_shared_call_cap_stops_second_recipe(self):
        runner, adapter = run_collection(max_calls=1)
        with self.assertRaisesRegex(LIVE.LiveContractError, "live_call_cap_reached"):
            runner._collect("baseline")
        self.assertEqual(runner.session.calls, 1)
        self.assertEqual(len(adapter.calls), 1)


if __name__ == "__main__":
    unittest.main()
