"""Account-bound wrapper around the established Phase 6 EMR watchdog."""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
from datetime import datetime, timezone
import subprocess
import sys
import time
from typing import Callable, Sequence

HERE = Path(__file__).resolve().parent


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


ACCOUNT_BOUND = _load("phase6_account_bound_cleanup", HERE / "account_bound_cleanup.py")
WATCHDOG = _load("phase6_original_watchdog", HERE.parent / "watchdog.py")
TERMINAL = {"TERMINATED", "TERMINATED_WITH_ERRORS"}
TAIL_SECONDS = 900


class ScopedRunner:
    """Accept only exact target-cluster watchdog reads and one termination call."""
    def __init__(self, cluster_id: str, delegate: Callable):
        self.cluster_id = cluster_id
        self.delegate = delegate
        self.commands: list[list[str]] = []
        self.observed_states: list[str] = []
        self.termination_requested = False
        self.already_terminating = False
        self.rewrite_terminating_for_legacy_watchdog = False
        self.tail_mode = False
        self.pretermination_state: str | None = None

    def __call__(self, command: list[str], **kwargs):
        if command == ACCOUNT_BOUND.aws_argv("sts", "get-caller-identity", "--output", "json"):
            self.commands.append(command)
            result = self.delegate(command, **kwargs)
            return result
        if command == ACCOUNT_BOUND.aws_argv("emr", "describe-cluster", "--cluster-id", self.cluster_id, "--output", "json"):
            self.commands.append(command)
            result = self.delegate(command, **kwargs)
            if result.returncode == 0:
                try:
                    state = json.loads(result.stdout)["Cluster"]["Status"]["State"]
                    self.observed_states.append(state)
                except (ValueError, KeyError, TypeError):
                    pass
            return result
        if len(command) >= 3 and command[0:3] == ["aws", "emr", "describe-cluster"]:
            if command[command.index("--cluster-id") + 1] != self.cluster_id:
                raise ACCOUNT_BOUND.GateError("watchdog describe command cluster mismatch")
            argv = ACCOUNT_BOUND.aws_argv("emr", "describe-cluster", "--cluster-id", self.cluster_id, "--output", "json")
            self.commands.append(argv)
            result = self.delegate(argv, **kwargs)
            if result.returncode == 0:
                try:
                    state = json.loads(result.stdout)["Cluster"]["Status"]["State"]
                    self.pretermination_state = state
                    self.observed_states.append(state)
                    if state == "TERMINATING" and self.rewrite_terminating_for_legacy_watchdog and not self.tail_mode:
                        payload = json.loads(result.stdout)
                        payload["Cluster"]["Status"]["State"] = "WAITING_FOR_TERMINATION"
                        return subprocess.CompletedProcess(command, result.returncode, json.dumps(payload), result.stderr)
                except (ValueError, KeyError, TypeError):
                    pass
            return result
        if len(command) >= 3 and command[0:3] == ["aws", "emr", "terminate-clusters"]:
            if command[command.index("--cluster-ids") + 1] != self.cluster_id:
                raise ACCOUNT_BOUND.GateError("watchdog termination command cluster mismatch")
            if self.termination_requested:
                raise ACCOUNT_BOUND.GateError("duplicate automatic termination request refused")
            if self.observed_states and self.observed_states[-1] == "TERMINATING":
                self.already_terminating = True
                return subprocess.CompletedProcess(command, 0, "", "")
            argv = ACCOUNT_BOUND.aws_argv("emr", "terminate-clusters", "--cluster-ids", self.cluster_id)
            self.commands.append(argv)
            result = self.delegate(argv, **kwargs)
            self.termination_requested = result.returncode == 0
            return result
        raise ACCOUNT_BOUND.GateError("watchdog attempted an unapproved AWS operation")


def wait_for_terminal(cluster_id: str, runner: Callable, *, clock: Callable[[], float] = time.monotonic,
                      sleeper: Callable[[float], None] = time.sleep, timeout_seconds: int = TAIL_SECONDS) -> dict:
    """Observe post-termination state without issuing another mutation."""
    deadline = clock() + timeout_seconds
    record: dict[str, object] = {"pollCount": 0, "observedState": None, "status": "pending", "errors": []}
    while clock() < deadline:
        argv = ACCOUNT_BOUND.aws_argv("emr", "describe-cluster", "--cluster-id", cluster_id, "--output", "json")
        try:
            result = runner(argv, check=False, capture_output=True, text=True, timeout=30)
        except Exception as exc:
            record["errors"].append(f"{type(exc).__name__}: {exc}")
            break
        record["pollCount"] = int(record["pollCount"]) + 1
        if result.returncode != 0:
            record["errors"].append({"returnCode": result.returncode, "stderr": result.stderr[-1000:]})
            break
        try:
            state = json.loads(result.stdout)["Cluster"]["Status"]["State"]
        except (ValueError, KeyError, TypeError) as exc:
            record["errors"].append(f"invalid terminal-state response: {type(exc).__name__}: {exc}")
            break
        record["observedState"] = state
        if state in TERMINAL:
            record["status"] = "terminal" if state == "TERMINATED" else "terminal-with-errors"
            return record
        # TERMINATING is intentionally still pending.
        sleeper(min(15, max(0, deadline - clock())))
    record["status"] = "pending" if not record["errors"] else "state-unconfirmed"
    record["tailExpired"] = clock() >= deadline
    return record


def _write(path: Path, value: dict) -> bool:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return True
    except OSError as exc:
        print(f"watchdog evidence write failed after control decision: {type(exc).__name__}: {exc}", file=sys.stderr)
        return False


def discover_exact_cluster(*, name: str, run_id: str, purpose: str, attempt_start_epoch: float,
                           now_epoch: float, runner: Callable = subprocess.run) -> tuple[str | None, str]:
    """Discover only one cluster with the exact name/tags created in this attempt window."""
    start = datetime.fromtimestamp(attempt_start_epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = datetime.fromtimestamp(now_epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    listing = ACCOUNT_BOUND._json(runner(ACCOUNT_BOUND.aws_argv(
        "emr", "list-clusters", "--created-after", start, "--created-before", end,
        "--cluster-states", "STARTING", "BOOTSTRAPPING", "RUNNING", "WAITING",
        "TERMINATING", "TERMINATED", "TERMINATED_WITH_ERRORS", "--max-items", "2", "--output", "json"),
        capture_output=True, text=True, timeout=20))
    if listing.get("NextToken"):
        return None, "ambiguous-list-truncated"
    candidates = [item for item in listing.get("Clusters", []) if item.get("Name") == name]
    if len(candidates) > 1:
        return None, "ambiguous-exact-name"
    if not candidates:
        return None, "not-yet-visible"
    cluster_id = candidates[0].get("Id")
    if not isinstance(cluster_id, str) or not cluster_id.startswith("j-"):
        return None, "invalid-cluster-id"
    detail = ACCOUNT_BOUND._json(runner(ACCOUNT_BOUND.aws_argv(
        "emr", "describe-cluster", "--cluster-id", cluster_id, "--output", "json"),
        capture_output=True, text=True, timeout=20)).get("Cluster", {})
    tags = ACCOUNT_BOUND._tags(detail.get("Tags", []))
    created = detail.get("Status", {}).get("Timeline", {}).get("CreationDateTime")
    if detail.get("Id") != cluster_id or detail.get("Name") != name:
        return None, "candidate-identity-mismatch"
    if tags.get("RunId") != run_id or tags.get("Purpose") != purpose:
        return None, "candidate-tags-mismatch"
    if not isinstance(created, str):
        return None, "candidate-creation-time-missing"
    try:
        created_epoch = datetime.fromisoformat(created.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None, "candidate-creation-time-invalid"
    if created_epoch < attempt_start_epoch or created_epoch > now_epoch:
        return None, "candidate-outside-attempt-window"
    return cluster_id, "verified"


def main(argv: Sequence[str] | None = None, *, runner: Callable = subprocess.run,
         clock: Callable[[], float] = time.time, sleeper: Callable[[float], None] = time.sleep) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster-id")
    parser.add_argument("--discover-name")
    parser.add_argument("--discover-run-id")
    parser.add_argument("--discover-purpose")
    parser.add_argument("--attempt-start-epoch", type=WATCHDOG._finite_epoch, required=True,
                        help="literal epoch of first billable attempt; never reset for retries")
    parser.add_argument("--attempt-start-monotonic", type=WATCHDOG._finite_epoch,
                        help="optional launcher monotonic anchor; preserves the same epoch deadline across wall-clock changes")
    parser.add_argument("--max-runtime-minutes", type=int, choices=range(1, 61), required=True)
    parser.add_argument("--poll-seconds", type=int, choices=range(5, 61), default=15)
    parser.add_argument("--manifest-path", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--human-approved", action="store_true")
    args = parser.parse_args(argv)
    discovery = (args.discover_name, args.discover_run_id, args.discover_purpose)
    if args.cluster_id is None and not all(discovery):
        raise SystemExit("supply --cluster-id or all exact discovery bindings")
    if args.cluster_id is not None and any(discovery):
        raise SystemExit("exact cluster and discovery bindings are mutually exclusive")
    if not args.execute:
        print(json.dumps({"mode": "offline-account-bound-watchdog-plan", "account": ACCOUNT_BOUND.ACCOUNT,
                          "profile": ACCOUNT_BOUND.PROFILE, "region": ACCOUNT_BOUND.REGION,
                          "clusterId": args.cluster_id, "discoveryName": args.discover_name,
                          "firstBillableAttemptEpoch": args.attempt_start_epoch,
                          "maxRuntimeMinutes": args.max_runtime_minutes,
                          "deadlineEpoch": args.attempt_start_epoch + args.max_runtime_minutes * 60,
                          "automaticWorkloadRetries": 0, "terminationTailSeconds": TAIL_SECONDS,
                          "awsCalls": 0, "watchdog": "scripts/phase6/emr/watchdog.py"}, indent=2, sort_keys=True))
        return 0
    if not args.human_approved or os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
        raise SystemExit("execution requires --human-approved and SCHOLARCHAIN_HUMAN_APPROVED=YES")
    if args.manifest_path is None:
        raise SystemExit("execution requires --manifest-path for an auditable local failure manifest")
    deadline = args.attempt_start_epoch + args.max_runtime_minutes * 60
    discovered_after_deadline = False
    if args.cluster_id is None:
        try:
            identity = ACCOUNT_BOUND._json(runner(ACCOUNT_BOUND.aws_argv("sts", "get-caller-identity", "--output", "json"),
                                                   capture_output=True, text=True, timeout=20))
            if identity.get("Account") != ACCOUNT_BOUND.ACCOUNT:
                raise ACCOUNT_BOUND.GateError("STS account mismatch during bounded discovery")
            cluster_id = None
            discovery_status = "not-yet-visible"
            discovery_clock = clock
            if args.attempt_start_monotonic is not None:
                anchor_mono = args.attempt_start_monotonic
                anchor_epoch = args.attempt_start_epoch
                discovery_clock = lambda: anchor_epoch + (time.monotonic() - anchor_mono)
            discovery_deadline = deadline + TAIL_SECONDS
            while discovery_clock() < discovery_deadline:
                cluster_id, discovery_status = discover_exact_cluster(name=args.discover_name,
                    run_id=args.discover_run_id, purpose=args.discover_purpose,
                    attempt_start_epoch=args.attempt_start_epoch, now_epoch=discovery_clock(), runner=runner)
                if cluster_id is not None or discovery_status.startswith("ambiguous") or discovery_status.endswith("mismatch"):
                    break
                sleeper(min(args.poll_seconds, max(0, discovery_deadline - discovery_clock())))
            if cluster_id is None:
                audit = {"mode": "account-bound-discovery-watchdog", "account": ACCOUNT_BOUND.ACCOUNT,
                         "profile": ACCOUNT_BOUND.PROFILE, "region": ACCOUNT_BOUND.REGION,
                         "clusterName": args.discover_name, "runId": args.discover_run_id,
                         "purpose": args.discover_purpose, "attemptStartEpoch": args.attempt_start_epoch,
                         "deadlineEpoch": deadline, "discoveryTailDeadlineEpoch": discovery_deadline,
                         "discoveryStatus": discovery_status,
                         "outcome": "exact-cluster-not-identified-no-mutation",
                         "residualRisk": "A late or ambiguous cluster cannot be terminated without exact identity proof.",
                         "chargesOffConfirmed": False, "awsCalls": "read-only"}
                _write(args.manifest_path, audit)
                print(json.dumps(audit, sort_keys=True), file=sys.stderr)
                return 2
            args.cluster_id = cluster_id
            if discovery_clock() >= deadline:
                discovered_after_deadline = True
        except Exception as exc:
            audit = {"mode": "account-bound-discovery-watchdog", "account": ACCOUNT_BOUND.ACCOUNT,
                     "profile": ACCOUNT_BOUND.PROFILE, "region": ACCOUNT_BOUND.REGION,
                     "clusterName": args.discover_name, "runId": args.discover_run_id,
                     "purpose": args.discover_purpose, "attemptStartEpoch": args.attempt_start_epoch,
                     "deadlineEpoch": deadline, "outcome": "discovery-failed-no-mutation",
                     "error": f"{type(exc).__name__}: {exc}"}
            _write(args.manifest_path, audit)
            print(json.dumps(audit, sort_keys=True), file=sys.stderr)
            return 2
    audit: dict[str, object] = {"mode": "account-bound-watchdog", "account": ACCOUNT_BOUND.ACCOUNT,
                                "profile": ACCOUNT_BOUND.PROFILE, "region": ACCOUNT_BOUND.REGION,
                                "clusterId": args.cluster_id, "attemptStartEpoch": args.attempt_start_epoch,
                                "deadlineEpoch": deadline, "maxRuntimeMinutes": args.max_runtime_minutes,
                                "awsCommands": [], "scopePreflight": "pending", "watchdogExitCode": None,
                                "firstBillableAttemptEpoch": args.attempt_start_epoch,
                                "automaticWorkloadRetries": 0,
                                "discoveredAfterDeadline": discovered_after_deadline,
                                "terminationTail": {"status": "not-started"}}
    scoped = ScopedRunner(args.cluster_id, runner)
    try:
        ACCOUNT_BOUND.verify_cluster_scope(args.cluster_id, scoped)
        scoped.rewrite_terminating_for_legacy_watchdog = True
        audit["scopePreflight"] = "passed"
    except Exception as exc:
        audit["scopePreflight"] = "failed"
        audit["error"] = f"{type(exc).__name__}: {exc}"
        audit["awsCommands"] = scoped.commands
        audit["outcome"] = "refused-before-termination"
        _write(args.manifest_path, audit)
        print(json.dumps(audit, sort_keys=True), file=sys.stderr)
        return 2

    watchdog_args = argparse.Namespace(region=ACCOUNT_BOUND.REGION, cluster_id=args.cluster_id,
        max_runtime_minutes=args.max_runtime_minutes, poll_seconds=args.poll_seconds,
        attempt_start_epoch=args.attempt_start_epoch, absolute_deadline_epoch=None,
        manifest_path=args.manifest_path)
    watchdog_clock = clock
    if args.attempt_start_monotonic is not None:
        anchor_mono = args.attempt_start_monotonic
        anchor_epoch = args.attempt_start_epoch
        watchdog_clock = lambda: anchor_epoch + (time.monotonic() - anchor_mono)
    result = WATCHDOG.run_cloud_watchdog(watchdog_args, runner=scoped, clock=watchdog_clock, sleeper=sleeper)
    # Existing watchdog writes its base failure/deadline manifest. Extend that
    # same record with exact pinned argv and a bounded post-request state tail.
    try:
        manifest = json.loads(args.manifest_path.read_text(encoding="utf-8"))
    except Exception as exc:
        manifest = {**audit, "outcome": "manifest-read-failed", "manifestError": f"{type(exc).__name__}: {exc}"}
        result = 125
    manifest["awsCommands"] = scoped.commands
    manifest["observedAwsStates"] = scoped.observed_states
    manifest["account"] = ACCOUNT_BOUND.ACCOUNT
    manifest["profile"] = ACCOUNT_BOUND.PROFILE
    manifest["firstBillableAttemptEpoch"] = args.attempt_start_epoch
    manifest["scopePreflight"] = "passed"
    manifest["automaticWorkloadRetries"] = 0
    termination = manifest.get("termination", {})
    if isinstance(termination, dict) and termination.get("command") and scoped.commands:
        termination["command"] = next((c for c in reversed(scoped.commands) if "terminate-clusters" in c), termination["command"])
    manifest["watchdogExitCode"] = result
    if scoped.already_terminating:
        if isinstance(termination, dict):
            termination["status"] = "already-terminating-no-new-request"
            termination["note"] = "observed TERMINATING; no duplicate termination API request was issued"
            termination["watchdogCommandNotExecuted"] = termination.get("command")
            termination["command"] = None
    if scoped.termination_requested or scoped.already_terminating:
        scoped.tail_mode = True
        tail = wait_for_terminal(args.cluster_id, scoped, clock=watchdog_clock, sleeper=sleeper)
        manifest["terminationTail"] = tail
        if tail["status"] == "terminal":
            manifest["outcome"] = "terminated-terminal-confirmed"
            result = 0 if tail["observedState"] == "TERMINATED" else 1
        else:
            manifest["outcome"] = "termination-pending-or-unconfirmed"
            result = 125
    elif manifest.get("observedState") in TERMINAL:
        manifest["terminationTail"] = {"status": "terminal-observed-before-request", "observedState": manifest["observedState"]}
    else:
        manifest["terminationTail"] = {"status": "not-confirmed", "note": "termination was not successfully requested; no charges-off claim"}
        if result == 0:
            result = 125
    manifest["exitCode"] = result
    if scoped.observed_states:
        manifest["observedState"] = scoped.observed_states[-1]
    if not _write(args.manifest_path, manifest):
        manifest["secondaryEvidenceWriteFailure"] = True
        result = 125 if result == 0 else result
    if result != 0:
        print(json.dumps(manifest, indent=2, sort_keys=True), file=sys.stderr)
    return result


if __name__ == "__main__":
    raise SystemExit(main())
