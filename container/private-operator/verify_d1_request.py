#!/usr/bin/env python3
"""Run only Phase 15 D's pure request validator; never opens an AWS session."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys

MAX_BYTES = 1_048_576


def validate(path: Path, expected_sha256: str) -> dict:
    raw = path.read_bytes()
    if len(raw) > MAX_BYTES:
        raise ValueError("d1_validation_request_too_large")
    observed = hashlib.sha256(raw).hexdigest()
    if len(expected_sha256) != 64 or observed != expected_sha256:
        raise ValueError("d1_validation_request_hash_mismatch")
    fixture = json.loads(raw)
    if type(fixture) is not dict or set(fixture) != {"schema", "designation", "request"}:
        raise ValueError("d1_validation_fixture_shape_invalid")
    if (fixture["schema"] != "scholarchain.private-operator-d1-validation-fixture.v1" or
            fixture["designation"] != "SYNTHETIC_ONLY_NO_LIVE_CALLS"):
        raise ValueError("d1_validation_fixture_must_be_synthetic")
    request = fixture["request"]
    if type(request) is not dict or not str(request.get("runId", "")).startswith("synthetic"):
        raise ValueError("d1_validation_request_must_be_synthetic")
    experiment = request.get("experiment") if type(request) is dict else None
    if type(experiment) is not dict or experiment.get("experimentId") != "phase15-D":
        raise ValueError("d1_validation_request_phase_mismatch")
    from experiments.phase15.live_runner import validate_experiment
    validate_experiment(experiment, request)
    return {"status": "D1_PURE_VALIDATION_PASS_NOT_EXECUTED",
            "requestSha256": observed,
            "experimentId": "phase15-D"}


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(64)
    print(json.dumps(validate(Path(sys.argv[1]), sys.argv[2]), sort_keys=True, separators=(",", ":")))
