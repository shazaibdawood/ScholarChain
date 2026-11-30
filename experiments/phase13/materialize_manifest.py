#!/usr/bin/env python3
"""Bind the Phase 13 fixture template to verified candidate source identity."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.phase13 import common  # noqa: E402


def materialize(candidate_manifest: Path, output: Path):
    identity = common.source_info(str(candidate_manifest))
    if identity.get("sourceKind") != "UNCOMMITTED_CANDIDATE":
        common.fail("candidate materialization manifest must verify the complete candidate source inventory")
    output_path = common.new_output(str(output))
    template_path = ROOT / "experiments/phase13/experiment-manifest.template.json"
    input_path = ROOT / "experiments/phase13/fixture-input.json"
    template = common.read_json(template_path, max_bytes=65536)
    expected = {
        "schemaVersion": 1, "designation": "local-test-fixture",
        "fixtureId": "phase13-bounded-collector-v1", "humanApproved": False,
        "modelFree": True, "region": "LOCAL",
    }
    if any(template.get(key) != value for key, value in expected.items()):
        common.fail("fixture template identity does not match pinned local test fixture")
    if template.get("sourceCommit") != "__MATERIALIZE_ACTUAL_GIT_HEAD__" or template.get("candidateContentSha256") != "__MATERIALIZE_VERIFIED_CANDIDATE_CONTENT_SHA256__":
        common.fail("fixture template source identity placeholders were modified")
    limits = {"maxSeconds": 30, "maxOutputBytes": 65536, "maxItems": 10, "cpuCount": 1, "memoryMiB": 64}
    if template.get("resourceLimits") != limits:
        common.fail("fixture template resource limits were modified")
    raw_input = input_path.read_bytes()
    digest = hashlib.sha256(raw_input).hexdigest()
    input_row = template.get("input")
    if type(input_row) is not dict or set(input_row) != {"path", "bytes", "sha256"} or input_row.get("path") != "experiments/phase13/fixture-input.json" or input_row.get("bytes") != "__MATERIALIZE_INPUT_BYTES__" or input_row.get("sha256") != "__MATERIALIZE_INPUT_SHA256__":
        common.fail("fixture template input binding placeholders were modified")
    template["sourceCommit"] = identity["sourceCommit"]
    template["candidateContentSha256"] = identity["candidateContentSha256"]
    template["input"] = {"path": input_row["path"], "bytes": len(raw_input), "sha256": digest}
    encoded = (json.dumps(template, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if len(encoded) > 65536:
        common.fail("materialized fixture manifest exceeds 65536 bytes")
    try:
        fd = __import__("os").open(output_path, __import__("os").O_WRONLY | __import__("os").O_CREAT | __import__("os").O_EXCL, 0o600)
        with __import__("os").fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            __import__("os").fsync(stream.fileno())
    except FileExistsError:
        common.fail("manifest output already exists")
    print(f"MATERIALIZED_UNAPPROVED_TEST_FIXTURE {output_path}")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-manifest", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    return materialize(args.candidate_manifest, args.output)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except common.Failure as exc:
        print(f"ERROR {exc}", file=sys.stderr)
        raise SystemExit(exc.code)
