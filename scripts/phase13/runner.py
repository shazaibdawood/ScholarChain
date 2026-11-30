#!/usr/bin/env python3
"""Strict Phase 13 command dispatcher."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.phase13 import common, gates, runtime


def parser():
    root = argparse.ArgumentParser(prog="phase13")
    commands = root.add_subparsers(dest="command", required=True)
    for name, env, fn in (("check", "PHASE13_CHECK_DIR", runtime.check),
                          ("package", "PHASE13_PACKAGE_DIR", runtime.package),
                          ("smoke-test", "PHASE13_SMOKE_DIR", runtime.smoke),
                          ("run-bounded-pipeline", "PHASE13_PIPELINE_DIR", runtime.pipeline)):
        p = commands.add_parser(name)
        p.add_argument("--output", default=__import__("os").environ.get(env))
        p.add_argument("--candidate-manifest", default=__import__("os").environ.get("PHASE13_CANDIDATE_MANIFEST"))
        if name == "package":
            p.add_argument("--production", action="store_true",
                           help="Build the real seven-role local candidate image; missing CPU runtime prerequisites fail closed")
        if name == "smoke-test":
            p.add_argument("--image", default=__import__("os").environ.get("PHASE13_LOCAL_IMAGE"))
            p.add_argument("--endpoint", default=__import__("os").environ.get("PHASE13_LOCAL_ENDPOINT"))
            p.add_argument("--production", action="store_true",
                           help="Verify a built production candidate image with bounded local probes")
            p.add_argument("--production-manifest",
                           default=__import__("os").environ.get("PHASE13_PRODUCTION_MANIFEST"))
            p.add_argument("--direct", action="store_true", help=argparse.SUPPRESS)
        p.set_defaults(handler=fn)
    gates.add_arguments(commands)
    p = commands.add_parser("run-experiment")
    p.add_argument("--manifest", default=__import__("os").environ.get("PHASE13_EXPERIMENT_MANIFEST"))
    p.add_argument("--output", default=__import__("os").environ.get("PHASE13_EXPERIMENT_DIR"))
    p.add_argument("--candidate-manifest", default=__import__("os").environ.get("PHASE13_CANDIDATE_MANIFEST"))
    p.set_defaults(handler="experiment")
    p = commands.add_parser("archive-evidence")
    p.add_argument("--source", default=__import__("os").environ.get("PHASE13_EVIDENCE_SOURCE"))
    p.add_argument("--manifest", default=__import__("os").environ.get("PHASE13_ARCHIVE_MANIFEST"))
    p.add_argument("--output", default=__import__("os").environ.get("PHASE13_ARCHIVE_DIR"))
    p.add_argument("--candidate-manifest", default=__import__("os").environ.get("PHASE13_CANDIDATE_MANIFEST"))
    p.set_defaults(handler="archive")
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        if args.handler in ("experiment", "archive"):
            try:
                from scripts.phase13 import evidence
            except ImportError as exc:
                common.fail(f"Phase 13 evidence owner implementation unavailable: {exc}", 3)
            args.handler = evidence.experiment if args.handler == "experiment" else evidence.archive
        args.handler(args)
        return 0
    except common.Failure as exc:
        print(f"ERROR[{exc.code}]: {exc}", file=sys.stderr, flush=True)
        return exc.code
    except KeyboardInterrupt:
        print("ERROR[130]: interrupted", file=sys.stderr, flush=True)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
