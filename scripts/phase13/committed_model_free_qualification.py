#!/usr/bin/env python3
"""Committed-only, bounded model-free qualification of a packaged Phase 13 image.

Invoke with --expected-commit, --production-manifest, --output-root, and --output.
The output must be a fresh descendant of the safe output root and outside this
checkout. Candidate mode is deliberately unsupported. The probes reuse the
production smoke refusal and synthetic verification helpers; no provider or
MiniLM inference, downloads, AWS calls, or external service calls are made.

Example (after approval and commit):
  python -B scripts/phase13/committed_model_free_qualification.py \
    --expected-commit <40-hex-commit> --production-manifest <package.json> \
    --output-root <safe-existing-scratch> --output <safe-existing-scratch>/run-01
The monotonic 900-second budget limits helper child-command timeouts and
reserves 90 seconds for termination, active container teardown, and receipt
finalization. Synchronous source checks, hashing, and receipt filesystem
operations have no independent hard OS timeout, so this budget alone does not
prove a strict end-to-end wall-clock cap. Mocked tests do not prove real wall
enforcement. Any future qualification stage remains subject to its separately
required 900-second overall bound. Containers use the established network-none,
read-only, tmpfs, CPU, memory, and PID restrictions in production_smoke. A
failure receipt is retained where possible; receipt failure never replaces the
primary probe failure.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import secrets
import sys
import time
import traceback

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.phase13 import common, production_smoke as smoke  # noqa: E402

if (Path(common.__file__).resolve().parents[2] != ROOT
        or Path(smoke.__file__).resolve().parents[2] != ROOT
        or common.ROOT.resolve() != ROOT or smoke.ROOT.resolve() != ROOT):
    raise RuntimeError("Phase 13 modules did not resolve from this entrypoint's repository root")

MAX_WALL_SECONDS = 900
TEARDOWN_RESERVE_SECONDS = 90
RECEIPT_NAME = "model-free-qualification-receipt.json"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-commit", required=True)
    parser.add_argument("--production-manifest", required=True)
    parser.add_argument("--output-root", required=True,
                        help="existing safe directory outside the checkout")
    parser.add_argument("--output", required=True,
                        help="fresh nonexisting child directory below --output-root")
    # Explicitly declare this legacy knob so it is rejected with a clear CLI
    # error instead of being mistaken for an unrelated syntax problem.
    parser.add_argument("--candidate-manifest", help=argparse.SUPPRESS)
    return parser


def _select_source(expected_commit: str) -> dict:
    if not re.fullmatch(r"[0-9a-f]{40}", expected_commit):
        common.fail("--expected-commit must be a full lowercase 40-hex commit", 2)
    if "PHASE13_CANDIDATE_MANIFEST" in os.environ:
        common.fail("PHASE13_CANDIDATE_MANIFEST is set; committed-only entrypoint refuses candidate mode", 2)
    source = common.source_info(None)
    if source.get("sourceKind") != "COMMITTED":
        common.fail("source identity is not committed", 3)
    if source.get("sourceCommit") != expected_commit:
        common.fail("checked-out HEAD differs from --expected-commit", 3)
    return source


def _output_path(root_value: str, output_value: str) -> tuple[Path, Path]:
    if not Path(root_value).expanduser().is_absolute():
        common.fail("--output-root must be an absolute path", 2)
    root = common._safe_path(Path(root_value), must_exist=True)
    if not root.is_dir():
        common.fail("--output-root must be an existing directory", 2)
    try:
        root.relative_to(ROOT)
    except ValueError:
        pass
    else:
        common.fail("--output-root cannot be inside the source checkout", 2)
    requested = Path(output_value).expanduser()
    if not requested.is_absolute():
        common.fail("--output must be an absolute path", 2)
    output = common._safe_path(requested, must_exist=False)
    try:
        output.relative_to(root)
    except ValueError:
        common.fail("--output must be contained by --output-root", 2)
    if output == root:
        common.fail("--output must be a child of --output-root", 2)
    common.new_output(output)
    return root, output


def _write_receipt(path: Path, receipt: dict) -> None:
    temporary = path.with_name(path.name + ".tmp")
    payload = (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if len(payload) > 256 * 1024:
        raise ValueError("qualification receipt exceeds bounded size")
    common._safe_path(temporary, must_exist=False)
    with temporary.open("xb") as handle:
        handle.write(payload)
    temporary.replace(path)


def _run(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    started = time.monotonic()
    deadline = started + MAX_WALL_SECONDS
    if args.candidate_manifest is not None:
        parser.error("--candidate-manifest is unsupported; this entrypoint is committed-only")
    source = _select_source(args.expected_commit)
    root, output = _output_path(args.output_root, args.output)
    if os.environ.get("PHASE13_PRODUCTION_MANIFEST") and os.path.abspath(
            os.environ["PHASE13_PRODUCTION_MANIFEST"]) != os.path.abspath(args.production_manifest):
        common.fail("PHASE13_PRODUCTION_MANIFEST conflicts with --production-manifest", 2)
    manifest_path, package, image = smoke._load_manifest(args.production_manifest, source, None)
    # Recheck source identity immediately before any output or Docker activity.
    if common.source_info(None) != source:
        common.fail("committed source identity changed during package validation", 3)

    output.mkdir(parents=False, exist_ok=False)
    receipt_path = output / RECEIPT_NAME
    receipt: dict = {
        "kind": "phase13-model-free-committed-image-qualification",
        "status": "PROBES_INCOMPLETE", "source": source,
        "cloud": False, "externalNetwork": False, "modelInference": "NOT_RUN",
        "providerInference": "NOT_RUN", "results": [],
        "wallLimitSeconds": MAX_WALL_SECONDS,
        "limitations": ["network=none is a container setting, not a syscall/network trace",
                         "positive startup covers the synthetic verification path only"],
    }
    primary: BaseException | None = None
    original_run = common.run

    def bounded_run(argv, out_dir, name, timeout=900, **kwargs):
        # Existing helper operations share one monotonic deadline. Keep 90s
        # outside child timeouts for process termination, exact-ID container
        # stop/remove (30s maximum), and final receipt writing.
        remaining = deadline - time.monotonic()
        usable = int(remaining - TEARDOWN_RESERVE_SECONDS)
        if usable < 1:
            raise TimeoutError("900-second qualification budget leaves teardown reserve only")
        return original_run(argv, out_dir, name, timeout=min(timeout, usable), **kwargs)

    common.run = bounded_run
    try:
        receipt["packageManifest"] = {
            "path": str(manifest_path), "sha256": common.file_hash(manifest_path),
            "sourceCommit": package["sourceCommit"],
            "candidateContentSha256": package["candidateContentSha256"],
            "sourceKind": package["sourceKind"]}
        receipt["imageBinding"] = {"tag": image["tag"], "imageId": image["imageId"], "labels": image["labels"]}
        config_path = output / "empty-production-config.json"
        config_path.write_bytes(b"{}\n")
        docker_config = output / "docker-cli-config"
        docker_config.mkdir()
        (docker_config / "config.json").write_text('{"auths":{}}\n', encoding="utf-8")
        docker, context, endpoint = common.local_docker(return_context=True)
        prefix = [docker, "--config", str(docker_config), "--host", endpoint]
        receipt["docker"] = {"context": context, "endpoint": endpoint,
                             "configSha256": common.file_hash(docker_config / "config.json")}
        run_id = secrets.token_hex(16)

        def probe(label: str, fn) -> None:
            # Keep 90 seconds available for the existing exact-ID container
            # cleanup paths and final receipt. Each child remains individually
            # bounded by production_smoke/common.run.
            if time.monotonic() >= deadline - TEARDOWN_RESERVE_SECONDS:
                raise TimeoutError("900-second qualification budget reached before next probe")
            probe_dir = output / ("probe-" + label)
            probe_dir.mkdir()
            row = {"probe": label, "status": "FAIL"}
            receipt["results"].append(row)
            try:
                if common.source_info(None) != source:
                    common.fail("committed source identity changed before probe", 3)
                row["result"] = fn(probe_dir)
                row["status"] = "PASS"
            except BaseException as exc:
                row.update(errorType=type(exc).__name__, error=str(exc)[:1200])
                raise
            finally:
                receipt["elapsedSeconds"] = round(time.monotonic() - started, 3)
                try:
                    _write_receipt(receipt_path, receipt)
                except BaseException as receipt_error:
                    if row["status"] != "PASS":
                        row["receiptError"] = f"{type(receipt_error).__name__}: {receipt_error}"[:1200]
                    else:
                        raise

        probe("image-inspect", lambda d: smoke._inspect_image(prefix, image, image["labels"], d))
        for role in smoke.ROLES:
            probe("role-" + role, lambda d, role=role: smoke._run_entrypoint_probe(
                prefix, image["imageId"], d, run_id, role, config_path))
        probe("role-invalid", lambda d: smoke._run_entrypoint_probe(
            prefix, image["imageId"], d, run_id, "invalid-role", config_path, unknown=True))
        for mode in ("json-only", "both", "neither"):
            probe("config-" + mode, lambda d, mode=mode: smoke._run_entrypoint_probe(
                prefix, image["imageId"], d, run_id, "query", config_path, config_mode=mode))
        probe("positive-verification", lambda d: smoke._run_positive_verification_probe(
            prefix, image["imageId"], d, run_id, source, package))
        if time.monotonic() > deadline:
            raise TimeoutError("qualification exceeded its 900-second wall limit")
        receipt.update(status="MODEL_FREE_PROBES_COMPLETED", elapsedSeconds=round(time.monotonic() - started, 3),
                       meaning="Committed image inspection, refusal/configuration probes, and synthetic verification HTTP behavior only")
    except BaseException as exc:
        primary = exc
        receipt.update(status="PROBE_FAILED", failure={"type": type(exc).__name__, "message": str(exc)[:2000]},
                       elapsedSeconds=round(time.monotonic() - started, 3))
        receipt["traceback"] = traceback.format_exc(limit=8)[-3000:]
    finally:
        common.run = original_run
        try:
            _write_receipt(receipt_path, receipt)
        except BaseException as receipt_error:
            if primary is not None:
                print(f"WARNING failure receipt finalization also failed: {type(receipt_error).__name__}: {receipt_error}", file=sys.stderr)
            else:
                primary = receipt_error
    if primary is not None:
        raise primary
    print(f"RESULT committed model-free probes complete; evidence={receipt_path}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        return _run(args, parser)
    except common.Failure as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return exc.code


if __name__ == "__main__":
    raise SystemExit(main())
