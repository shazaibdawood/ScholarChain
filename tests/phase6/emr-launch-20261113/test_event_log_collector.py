"""Offline synthetic contract tests for the proposed Phase 6 event-log parser.

All fixtures here are generated test data; none came from EMR/YARN or a live run.
"""
from __future__ import annotations

import importlib.util
import sys
sys.dont_write_bytecode = True
import json
from pathlib import Path
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[3] / "experiments" / "phase6" / "event_log_collector.py"
spec = importlib.util.spec_from_file_location("event_log_collector", SOURCE)
collector = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(collector)


def write_events(path: Path, events: list[dict]) -> Path:
    path.write_text("".join(json.dumps(event, separators=(",", ":")) + "\n" for event in events), encoding="utf-8")
    return path


def task(stage: int, idx: int, reason: str, metric: dict | None = None, attempt: int = 0, failed: bool = False) -> dict:
    return {
        "Event": "SparkListenerTaskEnd", "Stage ID": stage, "Stage Attempt ID": attempt,
        "Task Info": {"Index": idx, "Failed": failed}, "Task End Reason": reason,
        "Task Metrics": metric or {},
    }


class EventLogCollectorContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def analyze(self, events: list[dict], **limits):
        return collector.analyze(write_events(self.root / "synthetic-events.jsonl", events), max_bytes=2_000_000, max_events=1000, max_line_bytes=100_000, **limits)

    def test_byte_event_and_line_bounds_fail_closed(self):
        p = write_events(self.root / "bounded.jsonl", [{"Event": "SparkListenerApplicationEnd", "Timestamp": 1}])
        with self.assertRaisesRegex(ValueError, "byte limit"):
            collector.analyze(p, max_bytes=1, max_events=10, max_line_bytes=1000)
        with self.assertRaisesRegex(ValueError, "event count"):
            collector.analyze(p, max_bytes=10000, max_events=0, max_line_bytes=1000)
        with self.assertRaisesRegex(ValueError, "line exceeds limit"):
            collector.analyze(p, max_bytes=10000, max_events=10, max_line_bytes=4)

    def test_missing_application_context_and_metrics_stay_missing(self):
        out = self.analyze([{"Event": "SparkListenerTaskEnd", "Stage ID": 4, "Task Info": {"Index": 0}, "Task End Reason": "Success"}])
        self.assertIn("application.id", out["missingMetricsOrContext"])
        self.assertIn("application.start", out["missingMetricsOrContext"])
        self.assertIsNone(out["application"].get("id"))
        run = out["stages"]["records"][0]["tasks"]["taskMetrics"]["executorRunTimeMs"]
        self.assertIsNone(run["sum"])
        self.assertEqual((run["presentEvents"], run["missingEvents"], run["observations"]), (0, 1, 1))
        self.assertIn("taskMetric.shuffleReadTotalBytes", out["missingMetricsOrContext"])
        self.assertIn("driver peak memory", out["unavailableMeasurements"])
        self.assertIsNone(out["executors"]["resourceTelemetry"]["driverPeakMemoryBytes"])

    def test_stage_dag_attempts_task_retries_shuffle_and_partition_observations(self):
        events = [
            {"Event": "SparkListenerApplicationStart", "App ID": "synthetic-app", "Timestamp": 100},
            {"Event": "SparkListenerEnvironmentUpdate", "Environment Details": {"Spark Properties": [["spark.sql.shuffle.partitions", "8"], ["spark.executor.instances", "2"], ["spark.executor.cores", "1"], ["spark.executor.memory", "2g"], ["spark.driver.memory", "2g"]]}},
            {"Event": "SparkListenerJobStart", "Job ID": 1, "Submission Time": 101, "Stage Infos": [
                {"Stage ID": 10, "Stage Attempt ID": 0, "Stage Name": "source", "Parent IDs": [], "Number of Tasks": 2, "RDD Info": [{"Number of Partitions": 2}]},
                {"Stage ID": 11, "Stage Attempt ID": 0, "Stage Name": "aggregate", "Parent IDs": [10], "Number of Tasks": 1, "RDD Info": [{"Number of Partitions": 1}]},
            ]},
            task(10, 0, "Success", {"Executor Run Time": 7, "Shuffle Read Metrics": {"Remote Bytes Read": 12, "Local Bytes Read": 5, "Records Read": 3}, "Shuffle Write Metrics": {"Shuffle Bytes Written": 9, "Shuffle Records Written": 2}}),
            task(10, 1, "Success", {"Executor Run Time": 5, "Shuffle Read Metrics": {"Remote Bytes Read": 4, "Local Bytes Read": 2, "Records Read": 1}, "Shuffle Write Metrics": {"Shuffle Bytes Written": 3, "Shuffle Records Written": 1}}),
            task(11, 0, "FetchFailed", {"Executor Run Time": 2}, attempt=0, failed=True),
            task(11, 0, "Success", {"Executor Run Time": 11}, attempt=1),
            {"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": 11, "Stage Attempt ID": 1, "Stage Name": "aggregate retry", "Parent IDs": [10], "Number of Tasks": 1, "Failure Reason": None}},
            {"Event": "SparkListenerJobEnd", "Job ID": 1, "Completion Time": 120, "Job Result": {"JobSucceeded": {}}},
            {"Event": "SparkListenerApplicationEnd", "Timestamp": 121},
        ]
        out = self.analyze(events)
        self.assertEqual(out["stages"]["parentChildEdges"], [{"parentStageId": 10, "childStageId": 11}])
        self.assertEqual(out["jobs"]["successful"], 1)
        self.assertEqual(out["stages"]["count"], 3)  # two declared stages plus retry attempt
        retry = next(row for row in out["stages"]["records"] if row["stageId"] == 11 and row["stageAttemptId"] == 1)
        self.assertEqual(retry["tasks"]["successfulAttempts"], 1)
        original = next(row for row in out["stages"]["records"] if row["stageId"] == 11 and row["stageAttemptId"] == 0)
        self.assertEqual((original["tasks"]["failedAttempts"], original["tasks"]["retryIndexes"]), (1, 0))
        self.assertIsNone(out["tasks"]["taskMetrics"]["shuffleReadTotalBytes"]["sum"])
        self.assertEqual(out["tasks"]["taskMetrics"]["shuffleReadTotalBytes"]["observedValueSum"], 23)
        self.assertFalse(out["tasks"]["taskMetrics"]["shuffleReadTotalBytes"]["sumCoverageComplete"])
        self.assertEqual(out["tasks"]["taskMetrics"]["shuffleReadTotalBytes"]["presentEvents"], 2)
        self.assertEqual(out["tasks"]["taskMetrics"]["shuffleReadTotalBytes"]["missingEvents"], 2)
        self.assertEqual(out["partitions"]["configuredShufflePartitions"], "8")
        self.assertEqual(out["partitions"]["rddPartitionCountsFromStageInfo"][0]["counts"], [2])

    def test_failed_synthetic_job_is_reported_as_failed_not_successful(self):
        events = [
            {"Event": "SparkListenerJobStart", "Job ID": 9, "Stage Infos": [{"Stage ID": 90, "Stage Attempt ID": 0, "Parent IDs": [], "Number of Tasks": 1}]},
            task(90, 0, "ExceptionFailure", {"Executor Run Time": 3}, failed=True),
            {"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": 90, "Stage Attempt ID": 0, "Parent IDs": [], "Number of Tasks": 1, "Failure Reason": "synthetic failure"}},
            {"Event": "SparkListenerJobEnd", "Job ID": 9, "Completion Time": 3, "Job Result": {"JobFailed": {"Reason": "synthetic only"}}},
        ]
        out = self.analyze(events)
        self.assertEqual(out["jobs"]["failed"], 1)
        self.assertEqual(out["jobs"]["successful"], 0)
        self.assertEqual(out["stages"]["failedStageAttempts"], 1)
        self.assertEqual(out["tasks"]["failedAttempts"], 1)
        self.assertEqual(out["tasks"]["successfulAttempts"], 0)

    def test_task_end_without_known_outcome_does_not_count_as_successful_attempt(self):
        for label, end_fields in (
            ("missing-reason", {}),
            ("unknown-reason", {"Task End Reason": "SyntheticUnknownOutcome"}),
        ):
            with self.subTest(outcome=label):
                event = {
                    "Event": "SparkListenerTaskEnd",
                    "Stage ID": 91,
                    "Stage Attempt ID": 0,
                    "Task Info": {"Index": 3, "Launch Time": 100, "Finish Time": 125},
                    "Task Metrics": {"Executor Run Time": 20},
                    **end_fields,
                }
                out = self.analyze([event])
                self.assertEqual(out["tasks"]["successfulAttempts"], 0)
                self.assertEqual(out["tasks"]["failedAttempts"], 0)
                self.assertEqual(out["tasks"]["unknownAttempts"], 1)
                stage = out["stages"]["records"][0]
                self.assertEqual(stage["tasks"]["successfulAttempts"], 0)
                self.assertEqual(stage["tasks"]["failedAttempts"], 0)
                self.assertEqual(stage["tasks"]["unknownAttempts"], 1)


    def test_compressed_event_log_declaration_fails_closed(self):
        events = [
            {"Event": "SparkListenerApplicationStart", "App ID": "synthetic", "Timestamp": 1},
            {"Event": "SparkListenerEnvironmentUpdate", "Environment Details": {"Spark Properties": [["spark.eventLog.compress", "true"]]}},
        ]
        with self.assertRaisesRegex(ValueError, "compressed"):
            self.analyze(events)
    def test_malformed_event_json_is_rejected(self):
        p = self.root / "malformed.jsonl"
        p.write_text('{"Event":\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "JSON-lines"):
            collector.analyze(p, max_bytes=1000, max_events=10, max_line_bytes=1000)


if __name__ == "__main__":
    unittest.main(verbosity=2)







