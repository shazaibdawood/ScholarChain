#!/usr/bin/env python3
"""Bounded, streaming summary of an uncompressed Spark listener JSON-lines event log.

This tool reads no Spark outputs and makes no cloud calls. It reports metrics only
when the raw listener events supply them; absent measurements are null with an
explicit coverage count, never silently treated as zero.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import sys
from typing import Any

VERSION = "0.1.0-proposal"
MAX_FILE_BYTES = 2 * 1024 * 1024 * 1024
MAX_EVENT_BYTES = 16 * 1024 * 1024
MAX_EVENTS = 5_000_000

SCALARS = {
    "executorRunTimeMs": ("Executor Run Time",),
    "executorDeserializeTimeMs": ("Executor Deserialize Time",),
    "executorDeserializeCpuTimeNs": ("Executor Deserialize CPU Time",),
    "resultSerializationTimeMs": ("Result Serialization Time",),
    "jvmGcTimeMs": ("JVM GC Time",),
    "memoryBytesSpilled": ("Memory Bytes Spilled",),
    "diskBytesSpilled": ("Disk Bytes Spilled",),
    "peakExecutionMemoryBytes": ("Peak Execution Memory",),
    "resultSizeBytes": ("Result Size",),
}
NESTED = {
    "inputBytes": ("Input Metrics", "Bytes Read"),
    "inputRecords": ("Input Metrics", "Records Read"),
    "outputBytes": ("Output Metrics", "Bytes Written"),
    "outputRecords": ("Output Metrics", "Records Written"),
    "shuffleRemoteBytesRead": ("Shuffle Read Metrics", "Remote Bytes Read"),
    "shuffleReadTotalBytes": ("Shuffle Read Metrics", "Remote Bytes Read", "Local Bytes Read"),
    "shuffleReadRecords": ("Shuffle Read Metrics", "Records Read"),
    "shuffleRemoteBlocksFetched": ("Shuffle Read Metrics", "Remote Blocks Fetched"),
    "shuffleLocalBlocksFetched": ("Shuffle Read Metrics", "Local Blocks Fetched"),
    "shuffleFetchWaitTimeMs": ("Shuffle Read Metrics", "Fetch Wait Time"),
    "shuffleRemoteBytesReadToDisk": ("Shuffle Read Metrics", "Remote Bytes Read To Disk"),
    "shuffleLocalBytesRead": ("Shuffle Read Metrics", "Local Bytes Read"),
    "shuffleWriteBytes": ("Shuffle Write Metrics", "Shuffle Bytes Written"),
    "shuffleWriteTimeNs": ("Shuffle Write Metrics", "Shuffle Write Time"),
    "shuffleWriteRecords": ("Shuffle Write Metrics", "Shuffle Records Written"),
}
METRIC_KEYS = tuple(SCALARS) + tuple(NESTED)
TASK_FAILURE_REASONS = {
    "CommitDenied", "ExceptionFailure", "ExecutorLostFailure", "FetchFailed",
    "TaskKilled", "TaskResultLost",
}


def integer(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, int):
        return value
    if not math.isfinite(value) or int(value) != value:
        return None
    return int(value)


def field(event: dict[str, Any], key: str) -> Any:
    return event.get(key)


def nested_number(metrics: dict[str, Any], path: tuple[str, ...]) -> int | None:
    value: Any = metrics
    for key in path:
        if not isinstance(value, dict):
            return None
        value = value.get(key)
    return integer(value)


def total_shuffle_read_bytes(metrics: dict[str, Any]) -> int | None:
    # Total is derived only when both raw components were present.
    remote = nested_number(metrics, ("Shuffle Read Metrics", "Remote Bytes Read"))
    local = nested_number(metrics, ("Shuffle Read Metrics", "Local Bytes Read"))
    return remote + local if remote is not None and local is not None else None


def add_metric(target: dict[str, Any], name: str, value: int | None) -> None:
    slot = target[name]
    slot["observations"] += 1
    if value is None:
        slot["missing"] += 1
        return
    slot["present"] += 1
    slot["sum"] += value
    slot["max"] = value if slot["max"] is None else max(slot["max"], value)


def metric_map() -> dict[str, dict[str, int | None]]:
    return {name: {"sum": 0, "max": None, "present": 0, "missing": 0, "observations": 0} for name in METRIC_KEYS}


def finish_metrics(metrics: dict[str, dict[str, Any]]) -> dict[str, Any]:
    return {name: {"sum": slot["sum"] if slot["present"] == slot["observations"] and slot["observations"] else None,
                   "observedValueSum": slot["sum"] if slot["present"] else None,
                   "sumCoverageComplete": bool(slot["observations"]) and slot["present"] == slot["observations"],
                   "max": slot["max"], "presentEvents": slot["present"],
                   "missingEvents": slot["missing"], "observations": slot["observations"]}
            for name, slot in metrics.items()}


def stage_info(stage: dict[str, Any]) -> dict[str, Any]:
    rdd = stage.get("RDD Info")
    rdd_partitions = []
    if isinstance(rdd, list):
        for item in rdd:
            count = integer(item.get("Number of Partitions")) if isinstance(item, dict) else None
            if count is not None:
                rdd_partitions.append(count)
    return {
        "stageId": integer(stage.get("Stage ID")),
        "stageAttemptId": integer(stage.get("Stage Attempt ID")) or 0,
        "name": stage.get("Stage Name"),
        "details": stage.get("Details"),
        "parentStageIds": [x for x in stage.get("Parent IDs", []) if integer(x) is not None],
        "configuredTasks": integer(stage.get("Number of Tasks")),
        "rddPartitionCounts": rdd_partitions,
        "submissionTime": stage.get("Submission Time"),
        "completionTime": stage.get("Completion Time"),
        "failureReason": stage.get("Failure Reason"),
    }


def normalize_reason(reason: Any) -> str:
    if isinstance(reason, str):
        return reason
    if isinstance(reason, dict):
        return str(reason.get("Reason", reason.get("Class Name", "unknown")))
    return "unknown"


def analyze(path: Path, max_bytes: int, max_events: int, max_line_bytes: int) -> dict[str, Any]:
    if not path.is_file():
        raise ValueError(f"event log does not exist or is not a file: {path}")
    size = path.stat().st_size
    if size > max_bytes:
        raise ValueError(f"event log exceeds byte limit ({size} > {max_bytes})")
    digest = hashlib.sha256()
    events = 0
    event_types: dict[str, int] = {}
    app: dict[str, Any] = {"start": None, "end": None}
    properties: dict[str, Any] = {}
    jobs: dict[int, dict[str, Any]] = {}
    stages: dict[tuple[int, int], dict[str, Any]] = {}
    task_groups: dict[tuple[int, int], dict[str, Any]] = {}
    executor_events: list[dict[str, Any]] = []
    sql_partition_observations: list[dict[str, Any]] = []
    unknown_metrics = 0

    def get_stage(sid: int, attempt: int) -> dict[str, Any]:
        key = (sid, attempt)
        if key not in stages:
            stages[key] = {"stageId": sid, "stageAttemptId": attempt, "name": None,
                           "parentStageIds": [], "configuredTasks": None,
                           "rddPartitionCounts": [], "submissionTime": None,
                           "completionTime": None, "failureReason": None,
                           "submittedEvents": 0, "completedEvents": 0}
        return stages[key]

    def ingest_stage(info: Any, *, submitted: bool = False, completed: bool = False) -> None:
        if not isinstance(info, dict):
            return
        normalized = stage_info(info)
        sid = normalized["stageId"]
        attempt = normalized["stageAttemptId"]
        if sid is None:
            return
        target = get_stage(sid, attempt)
        for key, value in normalized.items():
            if value is not None and (key != "rddPartitionCounts" or value):
                target[key] = value
        if submitted:
            target["submittedEvents"] += 1
        if completed:
            target["completedEvents"] += 1

    with path.open("rb") as stream:
        while True:
            raw = stream.readline(max_line_bytes + 1)
            if not raw:
                break
            digest.update(raw)
            if len(raw) > max_line_bytes:
                raise ValueError(f"event line exceeds limit ({max_line_bytes} bytes) at record {events + 1}")
            if len(raw.strip()) == 0:
                continue
            if events >= max_events:
                raise ValueError(f"event count exceeds limit ({max_events})")
            try:
                event = json.loads(raw)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError(f"input is not uncompressed UTF-8 Spark listener JSON-lines at record {events + 1}: {exc}") from exc
            if not isinstance(event, dict) or not isinstance(event.get("Event"), str):
                raise ValueError(f"record {events + 1} is not a Spark listener event object")
            events += 1
            name = event["Event"]
            event_types[name] = event_types.get(name, 0) + 1

            if name == "SparkListenerApplicationStart":
                app.update({"id": field(event, "App ID"), "name": field(event, "App Name"),
                            "user": field(event, "User"), "start": field(event, "Timestamp"),
                            "attemptId": field(event, "App Attempt ID")})
            elif name == "SparkListenerApplicationEnd":
                app["end"] = field(event, "Timestamp")
            elif name == "SparkListenerEnvironmentUpdate":
                props = event.get("Environment Details", {}).get("Spark Properties", [])
                if isinstance(props, list):
                    properties.update({str(row[0]): row[1] for row in props
                                      if isinstance(row, list) and len(row) == 2})
            elif name == "SparkListenerJobStart":
                jid = integer(event.get("Job ID"))
                if jid is not None:
                    info = jobs.setdefault(jid, {"jobId": jid, "startTime": None, "endTime": None,
                                                  "result": None, "stageIds": []})
                    info["startTime"] = event.get("Submission Time")
                    ids = [integer(s.get("Stage ID")) for s in event.get("Stage Infos", []) if isinstance(s, dict)]
                    info["stageIds"] = sorted(set(x for x in ids if x is not None))
                    for s in event.get("Stage Infos", []):
                        ingest_stage(s)
            elif name == "SparkListenerJobEnd":
                jid = integer(event.get("Job ID"))
                if jid is not None:
                    info = jobs.setdefault(jid, {"jobId": jid, "startTime": None, "endTime": None,
                                                  "result": None, "stageIds": []})
                    info["endTime"] = event.get("Completion Time")
                    info["result"] = event.get("Job Result")
            elif name == "SparkListenerStageSubmitted":
                ingest_stage(event.get("Stage Info"), submitted=True)
            elif name == "SparkListenerStageCompleted":
                ingest_stage(event.get("Stage Info"), completed=True)
            elif name == "SparkListenerTaskEnd":
                sid = integer(event.get("Stage ID"))
                attempt = integer(event.get("Stage Attempt ID")) or 0
                if sid is None:
                    continue
                group = task_groups.setdefault((sid, attempt), {
                    "attempts": 0, "successes": 0, "failures": 0, "killed": 0, "unknown": 0,
                    "indexes": set(), "attemptsPerIndex": {}, "failureReasons": {},
                    "taskWallMs": {"count": 0, "sum": 0, "min": None, "max": None},
                    "metrics": metric_map(),
                })
                group["attempts"] += 1
                task = event.get("Task Info") if isinstance(event.get("Task Info"), dict) else {}
                index = integer(task.get("Index"))
                if index is not None:
                    group["indexes"].add(index)
                    group["attemptsPerIndex"][index] = group["attemptsPerIndex"].get(index, 0) + 1
                launch = integer(task.get("Launch Time"))
                finish = integer(task.get("Finish Time"))
                if launch is not None and finish is not None and finish >= launch:
                    duration = finish - launch
                    wall = group["taskWallMs"]
                    wall["count"] += 1; wall["sum"] += duration
                    wall["min"] = duration if wall["min"] is None else min(wall["min"], duration)
                    wall["max"] = duration if wall["max"] is None else max(wall["max"], duration)
                reason = normalize_reason(event.get("Task End Reason"))
                failed = task.get("Failed") is True or reason in TASK_FAILURE_REASONS
                if failed:
                    if "Killed" in reason or task.get("Killed") is True:
                        group["killed"] += 1
                    else:
                        group["failures"] += 1
                    group["failureReasons"][reason] = group["failureReasons"].get(reason, 0) + 1
                elif reason == "Success" and task.get("Failed") is not True:
                    group["successes"] += 1
                else:
                    group["unknown"] += 1
                metrics = event.get("Task Metrics") if isinstance(event.get("Task Metrics"), dict) else {}
                for metric, key in SCALARS.items():
                    add_metric(group["metrics"], metric, integer(metrics.get(key[0])))
                for metric, keys in NESTED.items():
                    value = total_shuffle_read_bytes(metrics) if metric == "shuffleReadTotalBytes" else nested_number(metrics, keys)
                    add_metric(group["metrics"], metric, value)
            elif name in ("SparkListenerExecutorAdded", "SparkListenerExecutorRemoved", "SparkListenerBlockManagerAdded", "SparkListenerBlockManagerRemoved"):
                executor_events.append({"event": name, "time": event.get("Timestamp"),
                                        "executorId": event.get("Executor ID"),
                                        "reason": event.get("Removed Reason"),
                                        "totalCores": (event.get("Executor Info") or {}).get("Total Cores") if isinstance(event.get("Executor Info"), dict) else None})
            elif name in ("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate"):
                plan = event.get("sparkPlanInfo") or event.get("Spark Plan Info")
                if isinstance(plan, dict):
                    stack = [plan]
                    while stack:
                        node = stack.pop()
                        metrics = node.get("metrics") or node.get("Metrics")
                        if isinstance(metrics, list):
                            for m in metrics:
                                if isinstance(m, dict) and ("number of partitions" in str(m.get("name", "")).lower() or "partition" == str(m.get("name", "")).lower()):
                                    sql_partition_observations.append({"event": name, "node": node.get("nodeName"), "metric": m.get("name"), "value": m.get("value")})
                        children = node.get("children") or node.get("Children") or []
                        if isinstance(children, list):
                            stack.extend(x for x in children if isinstance(x, dict))

    if events == 0:
        raise ValueError("event log contains no Spark listener records")
    compression = properties.get("spark.eventLog.compress")
    if isinstance(compression, str) and compression.strip().lower() == "true":
        raise ValueError("Spark event log configuration says compressed=true; this collector accepts uncompressed JSON-lines only")
    stage_rows = []
    for key in sorted(set(stages) | set(task_groups)):
        sid, attempt = key
        stage = stages.get(key) or get_stage(sid, attempt)
        tasks = task_groups.get(key)
        if tasks is None:
            tasks_out = {"taskEndEvents": 0, "successfulAttempts": 0, "failedAttempts": 0,
                         "killedAttempts": 0, "unknownAttempts": 0, "uniqueTaskIndexesObserved": None,
                         "retryIndexes": None, "configuredMinusObservedTaskIndexes": None, "failureReasons": {},
                         "taskMetrics": {m: {"sum": None, "max": None, "presentEvents": 0,
                                              "missingEvents": 0, "observations": 0} for m in METRIC_KEYS}}
        else:
            retry_count = sum(1 for n in tasks["attemptsPerIndex"].values() if n > 1)
            tasks_out = {"taskEndEvents": tasks["attempts"], "successfulAttempts": tasks["successes"],
                         "failedAttempts": tasks["failures"], "killedAttempts": tasks["killed"],
                         "unknownAttempts": tasks["unknown"],
                         "uniqueTaskIndexesObserved": len(tasks["indexes"]), "retryIndexes": retry_count,
                         "configuredMinusObservedTaskIndexes": (stage.get("configuredTasks") - len(tasks["indexes"])) if isinstance(stage.get("configuredTasks"), int) else None,
                         "failureReasons": tasks["failureReasons"],
                         "taskWallDurationMsAcrossAttempts": tasks["taskWallMs"],
                         "taskMetrics": finish_metrics(tasks["metrics"])}
        stage_rows.append({**stage, "tasks": tasks_out})

    edge_set = sorted({(parent, row["stageId"]) for row in stage_rows
                       for parent in row.get("parentStageIds", []) if integer(parent) is not None})
    completed = sum(1 for x in jobs.values() if x.get("result") is not None)
    success_jobs = sum(1 for x in jobs.values() if isinstance(x.get("result"), dict) and "JobSucceeded" in json.dumps(x["result"]))
    failed_jobs = sum(1 for x in jobs.values() if isinstance(x.get("result"), dict) and "JobFailed" in json.dumps(x["result"]))
    stages_with_failures = sum(1 for x in stage_rows if x.get("failureReason"))
    all_task_groups = [x for x in task_groups.values()]
    totals = {"taskEndEvents": sum(x["attempts"] for x in all_task_groups),
              "successfulAttempts": sum(x["successes"] for x in all_task_groups),
              "failedAttempts": sum(x["failures"] for x in all_task_groups),
              "killedAttempts": sum(x["killed"] for x in all_task_groups),
              "unknownAttempts": sum(x["unknown"] for x in all_task_groups),
              "retryIndexes": sum(sum(1 for n in x["attemptsPerIndex"].values() if n > 1) for x in all_task_groups)}
    total_metrics = metric_map()
    for group in all_task_groups:
        for name, slot in group["metrics"].items():
            # Aggregates combine raw task-end observations and retain absent measurements.
            total_metrics[name]["observations"] += slot["observations"]
            total_metrics[name]["present"] += slot["present"]
            total_metrics[name]["missing"] += slot["missing"]
            if slot["present"]:
                total_metrics[name]["sum"] += slot["sum"]
                total_metrics[name]["max"] = slot["max"] if total_metrics[name]["max"] is None else max(total_metrics[name]["max"], slot["max"])
    executor_adds = sum(1 for x in executor_events if x["event"] == "SparkListenerExecutorAdded")
    executor_removes = sum(1 for x in executor_events if x["event"] == "SparkListenerExecutorRemoved")
    app_id = app.get("id")
    if app_id is None:
        missing_fields = ["application.id", "application.start", "application.end"]
    else:
        missing_fields = []
    if app.get("start") is None: missing_fields.append("application.start")
    if app.get("end") is None: missing_fields.append("application.end")
    for prop, label in (("spark.eventLog.enabled", "configured.eventLogEnabled"),
                        ("spark.eventLog.dir", "configured.eventLogDirectory"),
                        ("spark.eventLog.compress", "configured.eventLogCompression"),
                        ("spark.eventLog.compression.codec", "configured.eventLogCompressionCodec"),
                        ("spark.sql.shuffle.partitions", "configured.sparkSqlShufflePartitions"),
                        ("spark.executor.instances", "configured.executorInstances"),
                        ("spark.executor.cores", "configured.executorCores"),
                        ("spark.executor.memory", "configured.executorMemory"),
                        ("spark.driver.memory", "configured.driverMemory")):
        if prop not in properties: missing_fields.append(label)

    return {
        "schemaVersion": 1, "collector": {"name": "phase6-event-log-collector", "version": VERSION},
        "source": {"path": str(path.resolve()), "format": "uncompressed UTF-8 Spark listener JSON-lines",
                   "bytes": size, "sha256": digest.hexdigest(), "parsedEvents": events,
                   "limits": {"maxBytes": max_bytes, "maxEvents": max_events, "maxEventLineBytes": max_line_bytes}},
        "application": app,
        "eventTypes": dict(sorted(event_types.items())),
        "eventLogConfiguration": {"enabled": properties.get("spark.eventLog.enabled"),
                                  "directory": properties.get("spark.eventLog.dir"),
                                  "compress": properties.get("spark.eventLog.compress"),
                                  "compressionCodec": properties.get("spark.eventLog.compression.codec"),
                                  "observedSparkProperties": {k: v for k, v in properties.items() if k.startswith("spark.eventLog.")}},
        "jobs": {"count": len(jobs), "completedEvents": completed, "successful": success_jobs if completed else None,
                 "failed": failed_jobs if completed else None,
                 "missingStartEvents": sum(1 for x in jobs.values() if x.get("startTime") is None),
                 "missingEndEvents": sum(1 for x in jobs.values() if x.get("endTime") is None),
                 "missingResultEvents": sum(1 for x in jobs.values() if x.get("result") is None),
                 "records": [jobs[k] for k in sorted(jobs)]},
        "stages": {"count": len(stage_rows), "completedEvents": sum(x["completedEvents"] for x in stages.values()),
                   "missingCompletionEvents": sum(1 for x in stage_rows if x["submittedEvents"] and not x["completedEvents"]),
                   "missingSubmissionEvents": sum(1 for x in stage_rows if x["configuredTasks"] is not None and not x["submittedEvents"]),
                   "failedStageAttempts": stages_with_failures, "parentChildEdges": [{"parentStageId": a, "childStageId": b} for a,b in edge_set],
                   "records": stage_rows},
        "tasks": {**totals, "taskMetrics": finish_metrics(total_metrics)},
        "partitions": {"configuredShufflePartitions": properties.get("spark.sql.shuffle.partitions"),
                       "configuredExecutorInstances": properties.get("spark.executor.instances"),
                       "configuredExecutorCores": properties.get("spark.executor.cores"),
                       "perStageConfiguredTasks": [{"stageId": x["stageId"], "attemptId": x["stageAttemptId"], "numberOfTasks": x["configuredTasks"], "observedUniqueTaskIndexes": x["tasks"]["uniqueTaskIndexesObserved"]} for x in stage_rows],
                       "rddPartitionCountsFromStageInfo": [{"stageId": x["stageId"], "attemptId": x["stageAttemptId"], "counts": x["rddPartitionCounts"]} for x in stage_rows if x["rddPartitionCounts"]],
                       "sqlPlanPartitionMetrics": sql_partition_observations,
                       "note": "Stage task counts, unique task indexes, RDD partition metadata and SQL plan metrics are distinct observations; none is substituted for physical Parquet file counts."},
        "executors": {"addedEvents": executor_adds, "removedEvents": executor_removes,
                      "removedExecutorEvents": [x for x in executor_events if x["event"] == "SparkListenerExecutorRemoved"],
                      "resourceTelemetry": {"taskPeakExecutionMemoryBytes": total_metrics["peakExecutionMemoryBytes"]["max"] if total_metrics["peakExecutionMemoryBytes"]["present"] else None,
                                            "executorJvmGcTimeMsAcrossTaskAttempts": total_metrics["jvmGcTimeMs"]["sum"] if total_metrics["jvmGcTimeMs"]["present"] else None,
                                            "processRssOrHeapPeakBytes": None,
                                            "driverPeakMemoryBytes": None,
                                            "gcCount": None,
                                            "unavailableReason": "Spark listener event records may not expose process/driver peak RSS or GC count; null means not observed, not zero."}},
        "missingMetricsOrContext": sorted(set(missing_fields + ([f"taskMetric.{name}" for name, slot in total_metrics.items() if not slot["present"]]))),
        "unavailableMeasurements": ["executor process RSS/heap peak", "driver peak memory", "GC count"],
        "provenance": {"derivedFrom": "SparkListener event records only", "noInferredZeros": True,
                       "stageTaskCountsAreNotParquetFileCounts": True, "rawEventLogMustBeRetained": True,
                       "taskWallDurationIsAcrossObservedTaskAttemptsNotUniqueSuccessfulTasks": True,
                       "totalShuffleReadBytesDerivedFromRemotePlusLocalOnlyWhenBothPresent": True,
                       "eventLogCompression": "input must already be uncompressed JSON-lines; compressed or unsupported data fails closed"},
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("event_log", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--max-bytes", type=int, default=MAX_FILE_BYTES)
    parser.add_argument("--max-events", type=int, default=MAX_EVENTS)
    parser.add_argument("--max-event-line-bytes", type=int, default=MAX_EVENT_BYTES)
    args = parser.parse_args()
    if min(args.max_bytes, args.max_events, args.max_event_line_bytes) <= 0:
        parser.error("all limits must be positive")
    try:
        result = analyze(args.event_log, args.max_bytes, args.max_events, args.max_event_line_bytes)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8", newline="\n") as out:
            json.dump(result, out, indent=2, sort_keys=True)
            out.write("\n")
        print(json.dumps({"status": "PASS_PARSE", "events": result["source"]["parsedEvents"],
                          "sha256": result["source"]["sha256"], "output": str(args.output)}, sort_keys=True))
        return 0
    except (OSError, ValueError) as exc:
        print(json.dumps({"status": "FAILED_CLOSED", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

