"""Request-bound regressions for paired native EMR telemetry and counters."""
import hashlib
import json
import unittest
from pathlib import Path

from experiments.phase15 import live_runner as LIVE

ROOT = Path(__file__).resolve().parents[3]
PACKETS = {
    "A-outer-request-final.json": "1a5377cd5d60f32e47a0e3c619a0b83e434836f4a8bdd1b051c9670e7b1f74a6",
    "B-outer-request-final.json": "b91d515320645f3ceaf1e42ea0f780de17dbd250b25f54b4ea64adaf887895e6",
}


def packet(name):
    path = ROOT / "validation" / name
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != PACKETS[name]:
        raise AssertionError("attributed request packet hash mismatch")
    return json.loads(raw)


def validate(value):
    return LIVE.validate_experiment(value["experiment"], value)


class PairedNativeMetricProjectionTests(unittest.TestCase):
    def test_attributed_a_and_b_outer_requests_validate_with_only_empty_projection(self):
        for name in PACKETS:
            with self.subTest(packet=name):
                value = packet(name)
                value["experiment"]["plan"]["metricProjection"] = {}
                validate(value)

    def test_exact_native_pair_rejects_any_cloudwatch_metric_projection(self):
        for name in PACKETS:
            with self.subTest(packet=name):
                value = packet(name)
                with self.assertRaisesRegex(LIVE.LiveContractError, "A_B_native_emr_metric_projection_must_be_empty"):
                    validate(value)

    def test_partial_native_pair_does_not_receive_empty_projection_exception(self):
        value = packet("A-outer-request-final.json")
        value["experiment"]["plan"]["metricProjection"] = {}
        target = next(row for row in value["recipes"] if row.get("action") == "collect_metrics" and
            row.get("service") == "emr" and row.get("operation") == "ListInstances")
        target["operation"] = "DescribeCluster"
        with self.assertRaises(LIVE.LiveContractError):
            validate(value)

    def test_legacy_cloudwatch_projection_without_approved_queries_still_rejected(self):
        value = packet("A-outer-request-final.json")
        # Exercise the legacy CloudWatch path with the original fake m0.. IDs, but no
        # approved query carrying those IDs. The paired native pair is absent.
        for row in value["recipes"]:
            if (row.get("action") == "collect_metrics" and row.get("service") == "emr" and
                    row.get("operation") in ("ListInstanceFleets", "ListInstances")):
                row["action"] = "collect_emr"
        value["recipes"].append({"action": "collect_metrics", "service": "cloudwatch",
            "operation": "GetMetricData", "parameters": {"metricDataQueries": []},
            "maxCalls": 384, "allowPageToken": False})
        with self.assertRaisesRegex(LIVE.LiveContractError, "metric_projection_query_id_not_in_approved_cloudwatch_recipe"):
            validate(value)

    def test_empty_native_projection_still_emits_fixed_native_counter_samples(self):
        report = {"status": "OBSERVED", "objectSha256": "a"*64, "measurements": {
            "job.1.MAP_INPUT_RECORDS": {"status": "OBSERVED", "value": 7},
            "job.2.REDUCE_OUTPUT_RECORDS": {"status": "OBSERVED", "value": 6},
            "job.1.MAP_TASKS": {"status": "OBSERVED", "value": 2},
            "job.2.REDUCE_TASKS": {"status": "OBSERVED", "value": 1},
            "job.2.SHUFFLE_BYTES": {"status": "OBSERVED", "value": 64}}}
        projected = LIVE._project_native_counter_report(report, {}, native_mode=True)
        self.assertEqual(projected["values"], {"input_records": 7, "output_records": 6, "map_tasks": 2,
            "reduce_tasks": 1, "shuffle_bytes": 64})
        self.assertEqual({row["metric"] for row in projected["samples"]}, set(projected["values"]))
        self.assertEqual(projected["missingMetrics"], [])

    def test_missing_native_counters_remain_unknown_and_legacy_empty_projection_stays_empty(self):
        report = {"status": "OBSERVED", "objectSha256": "b"*64, "measurements": {
            "job.1.MAP_INPUT_RECORDS": {"status": "OBSERVED", "value": 3}}}
        projected = LIVE._project_native_counter_report(report, {}, native_mode=True)
        missing = {row["metric"]: row for row in projected["samples"] if row["value"] is None}
        self.assertEqual(set(missing), {"output_records", "map_tasks", "reduce_tasks", "shuffle_bytes"})
        self.assertTrue(all(row["missingReason"] == "native_counter_not_published" for row in missing.values()))
        legacy = LIVE._project_native_counter_report(report, {})
        self.assertEqual(legacy["samples"], [])
        self.assertEqual(legacy["missingMetrics"], [])


if __name__ == "__main__":
    unittest.main()
