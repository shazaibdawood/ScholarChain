"""Zero-AWS regression for native capture redaction, receipt coverage, Session, and projection."""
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
OPS_SPEC = importlib.util.spec_from_file_location("phase15_v04_actual_operations", OPS_PATH)
OPS = importlib.util.module_from_spec(OPS_SPEC)
OPS_SPEC.loader.exec_module(OPS)
sys.modules["scripts.phase14.operations"] = OPS


class NativeCaptureAdapter:
    def __init__(self, responses, output):
        self.responses = responses
        self.output = Path(output)
        self.calls = []
        self.publisher = OPS.RealAdapter.__new__(OPS.RealAdapter)
        self.publisher.output = self.output
        self.publisher._sequence_lock = threading.Lock()
        self.publisher._sequence = 0
    def bind(self, _allowed, _deadline):
        pass
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        result = self.responses[operation]
        temporary = self.output / f"capture-{len(self.calls)}"
        capture = temporary / "capture" / "native"
        capture.mkdir(parents=True)
        (capture / "response.stdout").write_bytes(json.dumps(result, separators=(",", ":")).encode())
        (capture / "response.stderr").write_bytes(b"")
        return self.publisher._publish_capture(temporary, f"{service}:{operation}", result, None)


class NativeCaptureCapacityTests(unittest.TestCase):
    def test_native_cursor_redaction_keeps_receipt_coverage_through_session(self):
        expected, fleet_recipe, fleets, instance_recipe, instances = fixture()
        fleets["Marker"] = "opaque-fleet-cursor"
        instances["Marker"] = "opaque-instance-cursor"
        for recipe in (fleet_recipe, instance_recipe):
            recipe.update({"allowPageToken": False, "maxCalls": 1, "maxPages": 1})
        recipes = [fleet_recipe, instance_recipe]
        request = {"runId": "v04-native-capture-test", "actions": ["collect_emr"], "recipes": recipes,
            "identity": {"account": "123456789012", "region": "us-east-2"},
            "deployment": {"resources": {"emrClusterId": expected}},
            "bounds": {"maxCalls": 2, "maxBytes": 100000, "maxRows": 20, "maxPages": 2,
                "maxDurationSeconds": 60, "timeoutSeconds": 1},
            "cost": {"ledgerSha256": "a"*64, "cutoffUtc": "2026-11-26T00:00:00Z",
                "grossCeilingCents": 1, "reconciledGrossCents": 0, "residualReserveCents": 1, "maximumRunCents": 1},
            "experiment": {"experimentId": "phase15-A", "plan": {}}}
        with tempfile.TemporaryDirectory() as directory:
            adapter = NativeCaptureAdapter({"ListInstanceFleets": fleets, "ListInstances": instances}, directory)
            session = OPS.Session(request, {}, directory, adapter, time.monotonic() + 50,
                {"emr:ListInstanceFleets", "emr:ListInstances"}, time.monotonic,
                lambda: datetime.now(timezone.utc))
            session._identity_result = {"account": "123456789012", "region": "us-east-2"}
            runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
            runner.session = session; runner.clock = time.monotonic; runner.sleep = lambda _seconds: None
            runner.request = request; runner._experiment = {"actions": {"telemetry": "collect_emr"}, "plan": {"metricProjection": {}}}
            runner._phase = "A"; runner._recipes = {}; runner._recipe_calls = {}; runner._http_calls = 0
            runner._rows = []; runner._telemetry = []; runner._lock = threading.Lock()
            runner._started = time.monotonic(); runner._cell_timings = {}
            row = runner._collect("baseline")
            self.assertEqual(session.calls, 2)
            self.assertEqual([call[1] for call in adapter.calls], ["ListInstanceFleets", "ListInstances"])
            self.assertTrue(all(item["value"] is None and item["missingReason"] == "capacity_observation_truncated"
                                for item in row["samples"]))
            self.assertTrue(all("Marker" not in str(call) for call in adapter.calls))
            for folder in Path(directory).glob("aws-raw/call-*/receipt.json"):
                receipt = json.loads(folder.read_text())
                self.assertEqual(receipt["paginationStatus"], "TRUNCATED")
            for folder in Path(directory).glob("aws-raw/call-*/stdout.redacted.json"):
                redacted = json.loads(folder.read_text())
                self.assertNotIn("Marker", redacted)


if __name__ == "__main__":
    unittest.main()
