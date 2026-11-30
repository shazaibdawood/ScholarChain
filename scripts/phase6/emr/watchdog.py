"""Bounded EMR watchdog; prints a plan unless explicitly cloud-approved."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Callable, Sequence


TERMINATION_TIMEOUT_SECONDS = 60


def _finite_epoch(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("epoch must be a finite number") from exc
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("epoch must be a finite positive number")
    return parsed


def _deadline(args: argparse.Namespace) -> tuple[float | None, str]:
    if args.absolute_deadline_epoch is not None:
        return args.absolute_deadline_epoch, "absolute-deadline-epoch"
    if args.attempt_start_epoch is not None:
        return args.attempt_start_epoch + args.max_runtime_minutes * 60, "attempt-start-epoch"
    return None, "watchdog-launch-not-recorded"


def _write_manifest(path: Path | None, manifest: dict[str, object]) -> None:
    if path is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    except OSError as exc:
        # Evidence I/O must not interrupt the independent deadline/termination
        # control path; preserve the secondary failure in the in-memory record.
        manifest["manifestWriteError"] = f"{type(exc).__name__}: {exc}"


def _termination_command(args: argparse.Namespace) -> list[str]:
    return ["aws", "emr", "terminate-clusters", "--region", args.region, "--cluster-ids", args.cluster_id]


def _aws_environment() -> dict[str, str]:
    return {**os.environ, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}


def run_cloud_watchdog(
    args: argparse.Namespace,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    clock: Callable[[], float] = time.time,
    sleeper: Callable[[float], None] = time.sleep,
) -> int:
    deadline, deadline_basis = _deadline(args)
    manifest: dict[str, object] = {
        "mode": "cloud-watchdog",
        "region": args.region,
        "clusterId": args.cluster_id,
        "maxRuntimeMinutes": args.max_runtime_minutes,
        "pollSeconds": args.poll_seconds,
        "attemptStartEpoch": args.attempt_start_epoch,
        "absoluteDeadlineEpoch": args.absolute_deadline_epoch,
        "deadlineEpoch": deadline,
        "deadlineBasis": deadline_basis,
        "pollFailures": [],
        "pollCount": 0,
        "observedState": None,
        "termination": {"status": "not-attempted"},
    }
    termination_attempted = False

    def finalize(outcome: str, exit_code: int) -> int:
        manifest["outcome"] = outcome
        manifest["exitCode"] = exit_code
        _write_manifest(args.manifest_path, manifest)
        if exit_code != 0:
            print(json.dumps(manifest, indent=2, sort_keys=True), file=sys.stderr)
        return exit_code

    def terminate(reason: str) -> bool:
        nonlocal termination_attempted
        if termination_attempted:
            record = manifest["termination"]
            return isinstance(record, dict) and record.get("status") == "succeeded"
        termination_attempted = True
        command = _termination_command(args)
        record: dict[str, object] = {"status": "failed", "reason": reason, "command": command}
        try:
            result = runner(
                command,
                check=False,
                capture_output=True,
                text=True,
                timeout=TERMINATION_TIMEOUT_SECONDS,
                env=_aws_environment(),
            )
            record["returnCode"] = result.returncode
            if result.stdout:
                record["stdout"] = result.stdout[-2000:]
            if result.stderr:
                record["stderr"] = result.stderr[-2000:]
            if result.returncode == 0:
                record["status"] = "succeeded"
            else:
                record["error"] = f"AWS termination exited with code {result.returncode}"
        except Exception as exc:  # termination must never escape unreported
            record["error"] = f"termination attempt failed: {type(exc).__name__}: {exc}"
        manifest["termination"] = record
        return record["status"] == "succeeded"

    if deadline is None:
        raise SystemExit(
            "cloud watchdog requires --attempt-start-epoch or --absolute-deadline-epoch "
            "so provisioning and upload time are included"
        )

    if clock() >= deadline:
        terminated = terminate("deadline-expired-before-first-poll")
        return finalize("deadline-expired-before-watchdog", 124 if terminated else 125)

    describe = [
        "aws",
        "emr",
        "describe-cluster",
        "--region",
        args.region,
        "--cluster-id",
        args.cluster_id,
        "--output",
        "json",
    ]
    try:
        while clock() < deadline:
            remaining = deadline - clock()
            timeout = max(1, min(args.poll_seconds, int(math.ceil(remaining))))
            try:
                manifest["pollCount"] = int(manifest["pollCount"]) + 1
                result = runner(
                    describe,
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    env=_aws_environment(),
                )
                state = json.loads(result.stdout)["Cluster"]["Status"]["State"]
                if not isinstance(state, str):
                    raise ValueError("cluster state is not a string")
                manifest["observedState"] = state
                if state in {"TERMINATED", "TERMINATED_WITH_ERRORS", "TERMINATING"}:
                    return finalize("cluster-terminal", 0 if state == "TERMINATED" else 1)
            except Exception as exc:  # one bad poll must not disable the deadline
                failures = manifest["pollFailures"]
                assert isinstance(failures, list)
                failures.append({"type": type(exc).__name__, "message": str(exc)})

            remaining = deadline - clock()
            if remaining <= 0:
                break
            sleeper(min(args.poll_seconds, remaining))
    except BaseException as exc:
        failures = manifest["pollFailures"]
        assert isinstance(failures, list)
        failures.append({"type": type(exc).__name__, "message": str(exc), "fatal": True})
        terminated = terminate("unexpected-watchdog-failure")
        return finalize("unexpected-watchdog-failure", 1 if terminated else 125)

    terminated = terminate("deadline-expired")
    return finalize("deadline-expired", 124 if terminated else 125)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region", required=True)
    parser.add_argument("--cluster-id", required=True)
    parser.add_argument("--max-runtime-minutes", type=int, choices=range(1, 61), required=True)
    parser.add_argument("--poll-seconds", type=int, choices=range(5, 61), default=15)
    timing = parser.add_mutually_exclusive_group()
    timing.add_argument("--attempt-start-epoch", type=_finite_epoch)
    timing.add_argument("--absolute-deadline-epoch", type=_finite_epoch)
    parser.add_argument("--manifest-path", type=Path)
    parser.add_argument("--execute-cloud", action="store_true")
    parser.add_argument("--human-approved", action="store_true")
    args = parser.parse_args(argv)
    deadline, deadline_basis = _deadline(args)
    if not args.execute_cloud:
        print(
            json.dumps(
                {
                    "mode": "offline-watchdog-plan",
                    "region": args.region,
                    "clusterId": args.cluster_id,
                    "deadlineMinutes": args.max_runtime_minutes,
                    "attemptStartEpoch": args.attempt_start_epoch,
                    "absoluteDeadlineEpoch": args.absolute_deadline_epoch,
                    "deadlineEpoch": deadline,
                    "deadlineBasis": deadline_basis,
                    "terminateCommand": _termination_command(args),
                },
                indent=2,
            )
        )
        return 0
    if not args.human_approved or os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
        raise SystemExit("cloud watchdog requires --human-approved and SCHOLARCHAIN_HUMAN_APPROVED=YES")
    if args.manifest_path is None:
        raise SystemExit("cloud watchdog requires --manifest-path for an auditable failure manifest")
    return run_cloud_watchdog(args)


if __name__ == "__main__":
    raise SystemExit(main())
