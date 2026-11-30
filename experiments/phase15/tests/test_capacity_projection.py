"""Credential-free tests for the isolated EMR capacity projection candidate."""
import importlib.util
import unittest
from pathlib import Path
import threading
import time

SOURCE = Path(__file__).resolve().parents[1] / "live_runner.py"
spec = importlib.util.spec_from_file_location("candidate_live_runner", SOURCE)
LIVE = importlib.util.module_from_spec(spec)
spec.loader.exec_module(LIVE)
from experiments.phase15 import observations


def fixture():
    expected = "j-CLUSTER1"
    fleet_recipe = {"action": "collect_emr", "service": "emr", "operation": "ListInstanceFleets",
                    "parameters": {"clusterId": expected}}
    instance_recipe = {"action": "collect_emr", "service": "emr", "operation": "ListInstances",
                       "parameters": {"clusterId": expected}}
    fleets = {"_evidence": {"paginationStatus": "COMPLETE_SINGLE_PAGE"}, "InstanceFleets": [{"Id": "if-1", "InstanceFleetType": "CORE",
        "TargetOnDemandCapacity": 2, "TargetSpotCapacity": 0,
        "ProvisionedOnDemandCapacity": 2, "ProvisionedSpotCapacity": 0,
        "InstanceTypeSpecifications": [{"InstanceType": "m5.xlarge", "WeightedCapacity": 1}]}]}
    instances = {"_evidence": {"paginationStatus": "COMPLETE_SINGLE_PAGE"}, "Instances": [{"InstanceFleetId": "if-1", "InstanceType": "m5.xlarge",
                                 "Status": {"State": "RUNNING"}},
                                {"InstanceFleetId": "if-1", "InstanceType": "m5.xlarge",
                                 "Status": {"State": "PROVISIONING"}}]}
    return expected, fleet_recipe, fleets, instance_recipe, instances


class CapacityProjectionTests(unittest.TestCase):
    def test_actual_aws_shaped_pair_projects_fleet_units_and_running_instances(self):
        expected, fr, fleets, ir, instances = fixture()
        rows = LIVE._project_emr_capacity(fr, fleets, ir, instances, expected)
        values = {row["metric"]: row["value"] for row in rows}
        self.assertEqual(values, {"requested_capacity": 2, "desired_capacity": 2,
                                  "provisioned_capacity": 2, "running_capacity": 1})
        self.assertTrue(all(row["unit"] == "count" and row["capacityBasis"] == "fleet_units:m5.xlarge=1"
                            and row["coverage"] == "complete" for row in rows))

    def test_incomplete_or_truncated_or_wrong_identity_never_defaults_to_zero(self):
        expected, fr, fleets, ir, instances = fixture()
        for changed_fleets, changed_instances, changed_expected, reason in (
            ({**fleets, "_evidence": {"paginationStatus": "TRUNCATED"}}, instances, expected, "truncated"),
            (fleets, {**instances, "_evidence": {"paginationStatus": "TRUNCATED"}}, expected, "truncated"),
            ({**fleets, "_evidence": {"paginationStatus": "MALFORMED_MARKER"}}, instances, expected, "marker_malformed"),
            (fleets, {**instances, "_evidence": {"paginationStatus": "MALFORMED_MARKER"}}, expected, "marker_malformed"),
            ({k: v for k, v in fleets.items() if k != "_evidence"}, instances, expected, "coverage_unknown"),
            ({"_evidence": {"paginationStatus": "COMPLETE_SINGLE_PAGE"}, "InstanceFleets": [{}]}, instances, expected, "malformed"),
            (fleets, {"_evidence": {"paginationStatus": "COMPLETE_SINGLE_PAGE"}, "Instances": [{"InstanceFleetId": "elsewhere", "InstanceType": "m5.xlarge",
                                     "Status": {"State": "RUNNING"}}]}, expected, "identity"),
            (fleets, instances, "j-OTHER", "identity"),
        ):
            with self.subTest(reason=reason):
                rows = LIVE._project_emr_capacity(fr, changed_fleets, ir, changed_instances, changed_expected)
                self.assertTrue(all(row["value"] is None for row in rows))
                self.assertTrue(all(reason in row["missingReason"] for row in rows))

    def test_unknown_capacity_samples_pass_existing_observation_contract(self):
        expected, fr, fleets, ir, instances = fixture()
        rows = LIVE._project_emr_capacity(fr, {"_evidence": {"paginationStatus": "COMPLETE_SINGLE_PAGE"}, "InstanceFleets": [{}]}, ir, instances, expected)
        self.assertTrue(all(row["unit"] == "count" and row["value"] is None for row in rows))
        normalized = [{"atUtc": row["atUtc"], "metric": row["metric"], "unit": row["unit"],
            "value": None, "missingReason": "collection_failed", "source": "emr.capacity",
            "resource": "fixture", "sequence": index} for index, row in enumerate(rows)]
        receipt = observations.validate_document({"designation": "SYNTHETIC TEST DATA",
            "source_sha256": "a"*64, "input_sha256": "b"*64, "config_sha256": "c"*64,
            "required_metrics": ["requested_capacity"], "samples": normalized},
            source_sha256="a"*64, input_sha256="b"*64, config_sha256="c"*64)
        self.assertEqual(receipt["missingRequiredMetrics"], ["requested_capacity"])

    def test_unapproved_weights_are_unknown(self):
        expected, fr, fleets, ir, instances = fixture()
        fleets["InstanceFleets"][0]["InstanceTypeSpecifications"][0]["WeightedCapacity"] = 2
        rows = LIVE._project_emr_capacity(fr, fleets, ir, instances, expected)
        self.assertTrue(all(row["value"] is None for row in rows))
        self.assertTrue(all(row["missingReason"] == "capacity_instance_weight_unapproved" for row in rows))

    def test_collection_pairs_duplicate_action_by_recipe_index_without_overwrite(self):
        expected, fr, fleets, ir, instances = fixture()
        fr["maxCalls"] = ir["maxCalls"] = 1
        recipes = [fr, ir]
        class Session:
            clock = staticmethod(time.monotonic)
            budget = type("Budget", (), {"deadline": time.monotonic() + 30})()
            calls = 0
            def aws(self, service, operation, parameters, *, recipe_index):
                self.calls += 1
                return fleets if recipe_index == 0 else instances
        runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
        runner.session = Session(); runner.clock = time.monotonic; runner.sleep = lambda _seconds: None
        runner.request = {"recipes": recipes, "bounds": {"maxCalls": 10, "maxRows": 10,
            "maxBytes": 100000, "maxDurationSeconds": 20}, "deployment": {"resources": {"emrClusterId": expected}}}
        runner._experiment = {"actions": {"telemetry": "collect_emr"}, "plan": {"metricProjection": {}}}
        runner._phase = "A"; runner._recipes = {}; runner._recipe_calls = {}; runner._http_calls = 0
        runner._rows = []; runner._telemetry = []; runner._lock = threading.Lock(); runner._started = time.monotonic()
        runner._cell_timings = {}
        item = runner._collect("baseline")
        self.assertEqual(runner.session.calls, 2)
        self.assertEqual({row["metric"]: row["value"] for row in item["samples"]},
            {"requested_capacity": 2, "desired_capacity": 2, "provisioned_capacity": 2, "running_capacity": 1})

    def test_capacity_decrease_is_released_delta_but_not_scale_in_claim(self):
        base = {"unit": "count", "coverage": "complete", "clusterId": "j-CLUSTER1",
                "capacityBasis": "fleet_units:m5.xlarge=1"}
        def samples(at, provisioned, running):
            return [{**base, "atUtc": at, "metric": metric, "value": value}
                    for metric, value in (("requested_capacity", provisioned), ("desired_capacity", provisioned),
                                          ("provisioned_capacity", provisioned), ("running_capacity", running))]
        result = LIVE._capacity_summary([{"samples": samples("2026-11-26T10:00:00.000Z", 2, 2)},
                                         {"samples": samples("2026-11-26T10:01:00.000Z", 0, 0)}])
        self.assertEqual(result["samples"][1]["released"], 2)
        self.assertEqual(result["samples"][1]["releasedEvidence"], "comparable_snapshot_delta_cause_unknown")
        self.assertIsNone(result["scaleInObserved"])
        self.assertIsNone(result["scaleOutObserved"])
        self.assertTrue(result["capacityDecreaseObserved"])
        self.assertTrue(result["runningDecreaseObserved"])
        self.assertEqual(result["scaleEventEvidenceStatus"], "UNKNOWN_CAUSE_NOT_OBSERVED")
        self.assertEqual(result["capacityDirectionObservationStatus"], "DELTA_OBSERVED")
        self.assertEqual(result["comparableSnapshotPairCount"], 1)

    def test_legacy_count_capacity_samples_remain_in_summary(self):
        def samples(at, count):
            return [{"atUtc": at, "metric": metric, "unit": "count", "value": count,
                     "source": "cloudwatch", "sequence": i}
                    for i, metric in enumerate(("requested_capacity", "desired_capacity",
                        "provisioned_capacity", "running_capacity"))]
        result = LIVE._capacity_summary([{"samples": samples("2026-11-26T10:00:00.000Z", 1)},
                                         {"samples": samples("2026-11-26T10:01:00.000Z", 2)}])
        self.assertEqual(len(result["samples"]), 2)
        self.assertTrue(result["capacityIncreaseObserved"])
        self.assertIsNone(result["scaleOutObserved"])
        self.assertEqual(result["samples"][1]["capacityBasis"], None)
        self.assertEqual(result["capacityDirectionObservationStatus"], "UNKNOWN_INSUFFICIENT_COMPARABLE_SNAPSHOTS")

    def test_no_capacity_observation_keeps_event_causality_unknown(self):
        result = LIVE._capacity_summary([])
        self.assertIsNone(result["scaleOutObserved"])
        self.assertIsNone(result["scaleInObserved"])
        self.assertEqual(result["missingReason"], "capacity_time_series_not_exported_or_incomplete")
        self.assertEqual(result["capacityDirectionObservationStatus"], "UNKNOWN_INSUFFICIENT_COMPARABLE_SNAPSHOTS")

    def test_single_snapshot_does_not_claim_observed_absence_of_capacity_delta(self):
        base = {"unit": "count", "coverage": "complete", "clusterId": "j-CLUSTER1",
                "capacityBasis": "fleet_units:m5.xlarge=1", "atUtc": "2026-11-26T10:00:00.000Z"}
        samples = [{**base, "metric": metric, "value": 1}
                   for metric in ("requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity")]
        result = LIVE._capacity_summary([{"samples": samples}])
        self.assertEqual(result["comparableSnapshotPairCount"], 0)
        self.assertEqual(result["capacityDirectionObservationStatus"], "UNKNOWN_INSUFFICIENT_COMPARABLE_SNAPSHOTS")

    def test_shared_call_bound_counts_two_collect_calls_per_step_poll(self):
        self.assertEqual(LIVE._phase_ab_call_bound(3, 10, paired_capacity=False), 182)
        self.assertEqual(LIVE._phase_ab_call_bound(3, 10, paired_capacity=True), 242)
        self.assertEqual(LIVE._phase_ab_call_bound(1, 10, paired_capacity=True), 122)


if __name__ == "__main__":
    unittest.main()
