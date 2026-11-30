"""Outer local CLI for the exact approved private-operator one-shot request."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys

from scripts.phase14 import operations as ops


def _write_new(path: Path, value: dict) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw); stream.flush(); os.fsync(stream.fileno())
    if path.read_bytes() != raw:
        raise ops.GateError("operator_launch_receipt_readback_mismatch")
    return hashlib.sha256(raw).hexdigest()


def _safe_launch_result(result: dict) -> dict:
    allowed = {"status", "taskArn", "taskDefinitionArn", "imageDigestObserved", "exitCode", "evidencePrefix", "lastStatus", "reason"}
    if type(result) is not dict or result.get("status") not in {"EXPORTED_VERIFIED", "FAILED_OR_INCOMPLETE", "UNKNOWN"}:
        raise ops.GateError("operator_launch_result_shape_invalid")
    # stoppedReason and raw task/container descriptions are intentionally excluded.
    return {key: result[key] for key in sorted(allowed & set(result))}


def run(request_path: str, approval_path: str, approval_sha256: str, output_path: str) -> tuple[int, dict]:
    session = None
    result = None
    primary_error = None
    try:
        session = ops.open_session(request_path, approval_path, approval_sha256, output_path)
        result = _safe_launch_result(session.launch_private_operator())
        primary_error = None if result["status"] == "EXPORTED_VERIFIED" else RuntimeError("private_operator_outcome_not_complete")
    except Exception as exc:
        primary_error = exc
        result = {"status": "REFUSED_OR_UNCERTAIN", "errorType": type(exc).__name__}
    close_result = None
    if session is not None:
        try:
            close_result = session.close(primary_error=primary_error)
        except Exception as exc:
            close_result = {"status": "CLOSE_FAILED", "errorType": type(exc).__name__}
    if session is not None:
        try:
            run_id = session.request.get("runId")
            if type(run_id) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", run_id):
                raise ops.GateError("operator_run_id_invalid")
            record = {"schema": "scholarchain.private-operator-launch.v1", "runId": run_id,
                "result": result, "sessionClose": close_result}
            digest = _write_new(Path(output_path) / "private-operator-launch.json", record)
            if result.get("status") == "EXPORTED_VERIFIED" and close_result and close_result.get("persistence") == "VERIFIED":
                export_record = session.export({"private-operator-launch.json": record})
                export_status = export_record.get("status")
                export_sha = hashlib.sha256((Path(output_path) / "export" / "manifest.json").read_bytes()).hexdigest()
                return (0 if export_status == "EXPORTED_VERIFIED" else 2), (record | {"sha256": digest, "exportStatus": export_status, "exportManifestSha256": export_sha})
            return 2, record | {"sha256": digest}
        except Exception as exc:
            return 3, {"status": "REFUSED_OR_UNCERTAIN", "errorType": type(exc).__name__}
    return 3, result or {"status": "REFUSED_OR_UNCERTAIN"}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--request", required=True)
    parser.add_argument("--approval", required=True)
    parser.add_argument("--approval-sha256", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    try:
        code, result = run(args.request, args.approval, args.approval_sha256, args.output)
        print(json.dumps({key: result[key] for key in ("status", "runId", "sha256", "errorType") if key in result}, sort_keys=True, separators=(",", ":")))
        return code
    except Exception as exc:
        print(json.dumps({"status": "REFUSED_OR_UNCERTAIN", "errorType": type(exc).__name__}, separators=(",", ":")))
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
