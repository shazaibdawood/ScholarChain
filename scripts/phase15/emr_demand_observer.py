#!/usr/bin/env python3
"""Fixed post-run EMR demand observation. Never retries or paginates."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ACCOUNT, REGION, PROFILE = "001531385091", "us-east-2", "scholarchain-readiness"
MAX_SECONDS, MAX_STDOUT, MAX_STDERR, MAX_POINTS, MAX_QUERIES = 60, 524288, 65536, 1000, 10
AWS = Path(r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe")
AWS_SHA256 = "a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d"
BOUND = Path(r"C:\s6lc261114\scripts\phase12\bounded-command.py")
BOUND_SHA256 = "8042f00a18be6851c7148a5ecdf7bc78d711e7ec8952e49dc730496b94b5d6bb"
CONTEXT = Path(r"C:\s6lc261114\scripts\phase12\windows-runtime-context.py")
CONTEXT_SHA256 = "e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19"
EMR_METRICS = (("AppsPending", "Maximum"), ("ContainerPending", "Maximum"),
               ("ContainerPendingRatio", "Maximum"), ("YARNMemoryAvailablePercentage", "Minimum"),
               ("MemoryAvailableMB", "Minimum"), ("TotalUnitsRequested", "Maximum"),
               ("TotalUnitsRunning", "Maximum"))


class Refused(RuntimeError):
    pass


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pairs(items):
    obj = {}
    for key, value in items:
        if key in obj:
            raise Refused("duplicate JSON key")
        obj[key] = value
    return obj


def _constant(_):
    raise Refused("nonfinite JSON number")


def parse_json(raw: bytes, cap: int) -> dict:
    if not raw or len(raw) > cap:
        raise Refused("bounded nonempty JSON required")
    try:
        value = json.loads(raw.decode("utf-8", "strict"), object_pairs_hook=_pairs, parse_constant=_constant)
    except (UnicodeError, ValueError) as exc:
        raise Refused("invalid strict JSON") from exc
    if type(value) is not dict:
        raise Refused("JSON object required")
    return value


def read_json(path: Path, cap=2_000_000) -> tuple[dict, bytes]:
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise Refused("absolute regular input file required")
    for parent in path.parents:
        if parent.exists() and (parent.is_symlink() or getattr(parent, "is_junction", lambda: False)()):
            raise Refused("reparse input path refused")
    raw = path.read_bytes()
    return parse_json(raw, cap), raw


def canonical_hash(obj: dict) -> str:
    return sha(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def utc(value: str) -> datetime:
    if type(value) is not str:
        raise Refused("timestamp must be text")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise Refused("timestamp malformed") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise Refused("timestamp must include timezone")
    return parsed.astimezone(timezone.utc)


def _request_bindings(request: dict) -> tuple[str, str, Path]:
    identity, deployment, evidence = request.get("identity"), request.get("deployment"), request.get("evidence")
    if type(identity) is not dict or (identity.get("account"), identity.get("region"), identity.get("profile")) != (ACCOUNT, REGION, PROFILE):
        raise Refused("request account/profile/region mismatch")
    role_arn = identity.get("roleArn")
    if not isinstance(role_arn, str) or not re.fullmatch(r"arn:aws:iam::001531385091:role/(?:[^/]+/)*[^/]+", role_arn):
        raise Refused("request role ARN malformed")
    if type(deployment) is not dict or not re.fullmatch(r"[a-f0-9]{64}", str(deployment.get("planSha256", ""))):
        raise Refused("request deployment plan binding malformed")
    resources = deployment.get("resources")
    cluster = resources.get("emrClusterId") if type(resources) is dict else None
    if type(cluster) is not str or not re.fullmatch(r"j-[A-Za-z0-9]+", cluster):
        raise Refused("request cluster binding malformed")
    directory = evidence.get("directory") if type(evidence) is dict else None
    if type(directory) is not str or not Path(directory).is_absolute():
        raise Refused("request evidence root missing")
    recipes = request.get("recipes")
    if type(recipes) is not list or len(recipes) != 1:
        raise Refused("request must contain exactly the single initial ListInstances recipe")
    recipe = recipes[0]
    if (type(recipe) is not dict or recipe.get("action") != "collect_emr" or recipe.get("service") != "emr"
            or recipe.get("operation") != "ListInstances" or recipe.get("parameters") != {"clusterId": cluster}
            or recipe.get("allowPageToken") is not False or recipe.get("maxCalls") != 1 or recipe.get("maxPages") != 1):
        raise Refused("request ListInstances recipe is not the exact bounded initial call")
    experiment = request.get("experiment")
    if type(experiment) is not dict or experiment.get("experimentId") not in {"phase15-A", "phase15-B"}:
        raise Refused("request is not bound to the fixed A/B experiment")
    if type(request.get("runId")) is not str or not request["runId"]:
        raise Refused("request run ID is required")
    source = request.get("source")
    dataset = request.get("dataset")
    if (type(source) is not dict or type(source.get("commit")) is not str or not re.fullmatch(r"[a-f0-9]{40}", source["commit"])
            or type(source.get("tree")) is not str or not re.fullmatch(r"[a-f0-9]{40}", source["tree"])
            or source.get("clean") is not True or type(dataset) is not dict
            or not re.fullmatch(r"[a-f0-9]{64}", str(dataset.get("manifestSha256", "")))):
        raise Refused("request source/dataset identity is incomplete")
    return cluster, role_arn, Path(directory)


def _role_matches_assumed_role(role_arn: str, assumed_arn: str) -> bool:
    m = re.fullmatch(r"arn:aws:sts::001531385091:assumed-role/(.+)/([^/]+)", assumed_arn)
    if not m:
        return False
    role_path = role_arn.split(":role/", 1)[1]
    return m.group(1) == role_path


def _list_instances_evidence(evidence_root: Path, cluster_id: str) -> tuple[set[str], bool, list[dict]]:
    if evidence_root.is_symlink() or not evidence_root.is_dir():
        return set(), False, [{"status": "UNKNOWN_EVIDENCE_ROOT"}]
    for parent in evidence_root.parents:
        if parent.exists() and (parent.is_symlink() or getattr(parent, "is_junction", lambda: False)()):
            raise Refused("request evidence path reparse component refused")
    base = (evidence_root / "aws-raw").resolve()
    if base.parent != evidence_root.resolve() or not base.is_dir():
        return set(), False, [{"status": "UNKNOWN_RECEIPT_DIRECTORY"}]
    found_ids: set[str] = set()
    matching = []
    malformed = False
    for receipt_path in sorted(base.glob("call-*/receipt.json")):
        if not re.fullmatch(r"call-[0-9]{5}", receipt_path.parent.name):
            continue
        try:
            receipt, receipt_raw = read_json(receipt_path, 65536)
        except (Refused, OSError):
            malformed = True
            continue
        if receipt.get("operation") != "emr:ListInstances":
            continue
        entry = {"receiptPath": str(receipt_path), "receiptSha256": sha(receipt_raw),
                 "paginationStatus": receipt.get("paginationStatus")}
        try:
            output_path = receipt_path.parent / "stdout.redacted.json"
            output, output_raw = read_json(output_path, MAX_STDOUT)
            if (receipt.get("schema") != "scholarchain.aws-capture-receipt.v1" or receipt.get("status") != "PASS"
                    or receipt.get("errorType") is not None or receipt.get("rawResponseRetained") is not False
                    or not re.fullmatch(r"[a-f0-9]{64}", str(receipt.get("originalResponseSha256", "")))
                    or receipt.get("redactedResponseSha256") != sha(output_raw)):
                raise Refused("receipt binding mismatch")
            rows = output.get("Instances")
            if type(rows) is not list:
                raise Refused("Instances array missing")
            ids = set()
            for row in rows:
                if type(row) is not dict or not re.fullmatch(r"i-[0-9a-f]{8,17}", str(row.get("Ec2InstanceId", ""))):
                    raise Refused("instance identifier malformed")
                ids.add(row["Ec2InstanceId"])
            complete = receipt.get("paginationStatus") == "COMPLETE_SINGLE_PAGE"
            entry.update({"responsePath": str(output_path), "responseSha256": sha(output_raw),
                          "instanceCount": len(ids), "status": "COMPLETE" if complete else "INCOMPLETE_PAGINATION"})
            if complete:
                found_ids.update(ids)
            else:
                malformed = True
        except (Refused, OSError):
            entry["status"] = "MALFORMED_OR_MISSING"
            malformed = True
        matching.append(entry)
    complete = len(matching) == 1 and not malformed and matching[0].get("status") == "COMPLETE"
    if not matching:
        matching = [{"status": "UNKNOWN_NO_LIST_INSTANCES_RECEIPT"}]
    if len(matching) != 1:
        complete = False
    return (found_ids if complete else set()), complete, matching


def validate_live_pair(request_a: dict, request_a_raw: bytes, raw_a: dict,
                       request_b: dict, request_b_raw: bytes, raw_b: dict,
                       evidence_root_a: Path, evidence_root_b: Path,
                       *, now: datetime | None = None) -> dict:
    cluster_a, role_a, dir_a = _request_bindings(request_a)
    cluster_b, role_b, dir_b = _request_bindings(request_b)
    if cluster_a != cluster_b or role_a != role_b:
        raise Refused("A/B must bind the same approved JobFlow and role for the fixed query cap")
    for label, req, raw_obj, req_raw, role, directory in (
        ("A", request_a, raw_a, request_a_raw, role_a, dir_a),
        ("B", request_b, raw_b, request_b_raw, role_b, dir_b)):
        if raw_obj.get("schema") != "scholarchain.phase15-live-raw.v1" or raw_obj.get("executionDesignation") != "LIVE_OPERATION":
            raise Refused(f"{label} raw record is not a live operation")
        if raw_obj.get("requestSha256") != canonical_hash(req):
            raise Refused(f"{label} raw record does not bind the exact canonical request")
        ident = raw_obj.get("identity")
        if (type(ident) is not dict or ident.get("account") != ACCOUNT or ident.get("region") != REGION
                or not _role_matches_assumed_role(role, str(ident.get("arn", "")))):
            raise Refused(f"{label} actual STS identity does not match approved request role")
        expected_experiment = "phase15-A" if label == "A" else "phase15-B"
        experiment = req.get("experiment")
        if (raw_obj.get("runId") != req["runId"] or raw_obj.get("experimentId") != expected_experiment
                or type(experiment) is not dict or experiment.get("experimentId") != expected_experiment):
            raise Refused(f"{label} raw record run/experiment binding mismatch")
        source, dataset = req["source"], req["dataset"]
        raw_source, raw_dataset = raw_obj.get("source"), raw_obj.get("dataset")
        if (type(raw_source) is not dict or any(raw_source.get(k) != source.get(k) for k in ("commit", "tree", "clean"))
                or type(raw_dataset) is not dict or raw_dataset.get("manifestSha256") != dataset.get("manifestSha256")):
            raise Refused(f"{label} raw record source/dataset does not match its request")
        if Path(req["evidence"]["directory"]).resolve() != directory.resolve():
            raise Refused(f"{label} evidence directory binding changed")
        raw_start, raw_end = utc(raw_obj.get("startedAtUtc")), utc(raw_obj.get("endedAtUtc"))
        if raw_end <= raw_start:
            raise Refused(f"{label} live window timestamps are invalid")
    # Bind the evidence receipts to each exact request's fixed single initial recipe.
    ids_a, complete_a, receipts_a = _list_instances_evidence(dir_a, cluster_a)
    ids_b, complete_b, receipts_b = _list_instances_evidence(dir_b, cluster_b)
    start = min(utc(raw_a["startedAtUtc"]), utc(raw_b["startedAtUtc"]))
    end = max(utc(raw_a["endedAtUtc"]), utc(raw_b["endedAtUtc"]))
    if (end - start).total_seconds() > 8100 or (now is not None and end > now.astimezone(timezone.utc)):
        raise Refused("actual A/B window is future-dated or exceeds 8100 seconds")
    cpu_ids = sorted(ids_a | ids_b) if complete_a and complete_b else []
    if len(cpu_ids) > 3:
        cpu_ids = []
    return {"clusterId": cluster_a, "startUtc": start.isoformat().replace("+00:00", "Z"),
            "endUtc": end.isoformat().replace("+00:00", "Z"), "periodSeconds": 300,
            "cpuInstanceIds": cpu_ids, "cpuCoverage": "COMPLETE_SINGLE_PAGE" if cpu_ids or (complete_a and complete_b and not ids_a and not ids_b) else "UNKNOWN_INCOMPLETE_LIST_INSTANCES",
            "listInstancesReceipts": {"A": receipts_a, "B": receipts_b},
            "requestHashes": {"A": canonical_hash(request_a), "B": canonical_hash(request_b)},
            "rawHashes": {"A": sha(json.dumps(raw_a, sort_keys=True, separators=(",", ":")).encode()),
                          "B": sha(json.dumps(raw_b, sort_keys=True, separators=(",", ":")).encode())}}


def build_queries(scope: dict) -> list[dict]:
    start, end, cluster = scope["startUtc"], scope["endUtc"], scope["clusterId"]
    queries = []
    for i, (name, stat) in enumerate(EMR_METRICS):
        queries.append({"Id": f"emr{i+1}", "MetricStat": {"Metric": {"Namespace": "AWS/ElasticMapReduce", "MetricName": name, "Dimensions": [{"Name": "JobFlowId", "Value": cluster}]}, "Period": 300, "Stat": stat}, "ReturnData": True})
    for i, instance in enumerate(scope["cpuInstanceIds"]):
        queries.append({"Id": f"cpu{i+1}", "MetricStat": {"Metric": {"Namespace": "AWS/EC2", "MetricName": "CPUUtilization", "Dimensions": [{"Name": "InstanceId", "Value": instance}]}, "Period": 300, "Stat": "Average"}, "ReturnData": True})
    if len(queries) > MAX_QUERIES:
        raise Refused("fixed query count exceeded")
    return queries


def aws_argv(kind: str, scope: dict, queries: list[dict], *, aws_path=AWS) -> list[str]:
    common = [str(aws_path), "--profile", PROFILE, "--region", REGION, "--no-cli-pager", "--no-cli-auto-prompt", "--no-paginate", "--output", "json"]
    if kind == "identity":
        return [*common, "sts", "get-caller-identity", "--query", "{Account:Account,Arn:Arn}"]
    if kind != "metrics":
        raise Refused("unsupported fixed observer operation")
    return [*common, "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--max-datapoints", str(MAX_POINTS),
            "cloudwatch", "get-metric-data", "--metric-data-queries", json.dumps(queries, separators=(",", ":")),
            "--start-time", scope["startUtc"], "--end-time", scope["endUtc"]]


def _native_capture():
    if os.name != "nt":
        raise Refused("native observer capture is Windows-only")
    for path, expected in ((AWS, AWS_SHA256), (BOUND, BOUND_SHA256), (CONTEXT, CONTEXT_SHA256)):
        if not path.is_file() or path.is_symlink() or sha(path.read_bytes()) != expected:
            raise Refused("pinned AWS, bounded runner, or Windows context changed")
    spec = importlib.util.spec_from_file_location("phase12_bounded_observer", BOUND)
    if spec is None or spec.loader is None:
        raise Refused("pinned native capture helper unavailable")
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    capture = getattr(helper, "_native_windows_run", None)
    if not callable(capture):
        raise Refused("pinned native capture API unavailable")
    return capture


def execute(request_a_path: Path, raw_a_path: Path, request_b_path: Path, raw_b_path: Path,
            output_dir: Path, *, capture=None, clock=time.monotonic, now=lambda: datetime.now(timezone.utc)) -> dict:
    req_a, req_a_raw = read_json(request_a_path, 2_000_000)
    req_b, req_b_raw = read_json(request_b_path, 2_000_000)
    raw_a, raw_a_bytes = read_json(raw_a_path, 8_000_000)
    raw_b, raw_b_bytes = read_json(raw_b_path, 8_000_000)
    scope = validate_live_pair(req_a, req_a_raw, raw_a, req_b, req_b_raw, raw_b,
                               Path(req_a["evidence"]["directory"]), Path(req_b["evidence"]["directory"]), now=now())
    queries = build_queries(scope)
    if not output_dir.is_absolute() or output_dir.exists() or output_dir.is_symlink():
        raise Refused("fresh absolute observer evidence directory required")
    for parent in output_dir.parents:
        if parent.exists() and (parent.is_symlink() or getattr(parent, "is_junction", lambda: False)()):
            raise Refused("observer output path reparse component refused")
    if capture is None:
        capture = _native_capture()
    output_dir.mkdir(parents=True, exist_ok=False)
    started = clock()
    started_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    deadline = started + MAX_SECONDS
    env = ["env", "-i", f"AWS_PROFILE={PROFILE}", f"AWS_REGION={REGION}", f"AWS_DEFAULT_REGION={REGION}",
           "AWS_MAX_ATTEMPTS=1", "AWS_RETRY_MODE=standard", "AWS_EC2_METADATA_DISABLED=true", "AWS_SDK_LOAD_CONFIG=1",
           "AWS_PAGER=", "AWS_CLI_AUTO_PROMPT=off", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true"]
    records = []
    commands = [("identity", aws_argv("identity", scope, queries)), ("metrics", aws_argv("metrics", scope, queries))]
    for index, (kind, argv) in enumerate(commands, 1):
        if clock() >= deadline:
            break
        out, err = output_dir / f"{index:02d}-{kind}.stdout.json", output_dir / f"{index:02d}-{kind}.stderr.txt"
        command = [*env, *argv]
        code = capture(command, out, err, min(deadline, clock() + (20 if index == 1 else 35)), MAX_STDOUT + MAX_STDERR)
        stdout = out.read_bytes() if out.is_file() and not out.is_symlink() else b""
        stderr = err.read_bytes() if err.is_file() and not err.is_symlink() else b""
        if len(stdout) > MAX_STDOUT or len(stderr) > MAX_STDERR:
            raise Refused("native observer output exceeded stdout/stderr bound")
        records.append({"operation": kind, "argv": command, "exitCode": code, "stdoutPath": str(out), "stdoutSha256": sha(stdout),
                        "stdoutBytes": len(stdout), "stderrPath": str(err), "stderrSha256": sha(stderr), "stderrBytes": len(stderr)})
        if code != 0:
            break
        body = parse_json(stdout, MAX_STDOUT)
        if kind == "identity":
            identity = raw_a.get("identity", {})
            if body.get("Account") != ACCOUNT or body.get("Arn") != identity.get("arn"):
                break
        elif body.get("NextToken"):
            break
    ended = clock()
    ended_utc = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    status = "INCOMPLETE"
    missing = sorted(q["Id"] for q in queries)
    metric_summary = None
    if len(records) == 2 and all(r["exitCode"] == 0 for r in records) and ended - started <= MAX_SECONDS:
        ident = parse_json((output_dir / "01-identity.stdout.json").read_bytes(), MAX_STDOUT)
        response = parse_json((output_dir / "02-metrics.stdout.json").read_bytes(), MAX_STDOUT)
        if ident.get("Account") == ACCOUNT and ident.get("Arn") == raw_a.get("identity", {}).get("arn") and not response.get("NextToken"):
            rows = response.get("MetricDataResults")
            ids = [row.get("Id") for row in rows if type(row) is dict] if type(rows) is list else []
            expected = {q["Id"] for q in queries}
            if type(rows) is list and len(rows) <= MAX_QUERIES and len(ids) == len(set(ids)) and set(ids).issubset(expected):
                missing = sorted(expected - set(ids))
                metric_summary = [{"id": row["Id"], "statusCode": row.get("StatusCode"), "messages": row.get("Messages", []),
                                   "timestamps": row.get("Timestamps", []), "values": row.get("Values", [])} for row in rows]
                status = "CAPTURED_WITH_MISSING_AS_UNKNOWN"
    result = {"schema": "scholarchain.emr-demand-observation-result.v1", "status": status,
              "account": ACCOUNT, "region": REGION, "clusterId": scope["clusterId"], "windowStartUtc": scope["startUtc"],
              "windowEndUtc": scope["endUtc"], "periodSeconds": 300, "scope": scope,
              "scopeInputs": {"requestAPath": str(request_a_path), "requestASha256": canonical_hash(req_a), "rawAPath": str(raw_a_path), "rawASha256": sha(raw_a_bytes),
                              "requestBPath": str(request_b_path), "requestBSha256": canonical_hash(req_b), "rawBPath": str(raw_b_path), "rawBSha256": sha(raw_b_bytes)},
              "queriesSha256": sha(json.dumps(queries, sort_keys=True, separators=(",", ":")).encode()),
              "queryCount": len(queries), "maximumQueries": MAX_QUERIES, "maximumDatapoints": MAX_POINTS,
              "automaticRetries": 0, "automaticPagination": False, "nextTokenFollowed": False,
              "missingQueryIds": missing, "missingSemantics": "UNKNOWN_NOT_ZERO", "hostMemory": "NOT_AVAILABLE_FROM_THESE_METRICS",
              "metricResults": metric_summary, "calls": records, "startedMonotonic": started, "endedMonotonic": ended,
              "startedAtUtc": started_utc, "endedAtUtc": ended_utc, "elapsedSeconds": max(0, ended - started)}
    raw_result = json.dumps(result, sort_keys=True, indent=2, ensure_ascii=True).encode() + b"\n"
    with (output_dir / "result.json").open("xb") as stream:
        stream.write(raw_result)
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    for flag in ("request-a", "raw-a", "request-b", "raw-b", "output-dir"):
        parser.add_argument("--" + flag, required=True)
    args = parser.parse_args(argv)
    try:
        result = execute(Path(args.request_a), Path(args.raw_a), Path(args.request_b), Path(args.raw_b), Path(args.output_dir))
        print(json.dumps({"status": result["status"], "resultPath": str(Path(args.output_dir) / "result.json")}, sort_keys=True))
        return 0 if result["status"].startswith("CAPTURED") else 2
    except (Refused, OSError, ValueError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
