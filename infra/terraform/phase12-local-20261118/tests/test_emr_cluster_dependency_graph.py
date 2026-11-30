"""Offline regression: the planned EMR cluster must wait for its policies and budget."""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

REQUIRED_EDGES = (
    ("aws_emr_cluster.main", "aws_iam_role_policy.emr_service"),
    ("aws_emr_cluster.main", "aws_iam_role_policy.emr_node"),
    ("aws_emr_cluster.main", "aws_budgets_budget.monthly_gross_monitor"),
)
EDGE_RE = re.compile(r'^\s*"(?P<src>(?:[^"\\]|\\.)*)"\s*->\s*"(?P<dst>(?:[^"\\]|\\.)*)"', re.M)


def validate_dot(dot: str) -> list[str]:
    edges = [(m.group("src"), m.group("dst")) for m in EDGE_RE.finditer(dot)]
    missing = []
    for dependent, prerequisite in REQUIRED_EDGES:
        if not any(dependent in src and prerequisite in dst for src, dst in edges):
            missing.append(f"{dependent} -> {prerequisite}")
    return missing


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--terraform", required=True, help="Pinned Terraform executable")
    parser.add_argument("--root", required=True, help="Offline Terraform configuration root")
    parser.add_argument("--dot-output", help="Optional path for the generated DOT (outside source checkout)")
    args = parser.parse_args()
    root = Path(args.root).resolve(strict=True)
    terraform = Path(args.terraform).resolve(strict=True)
    env = os.environ.copy()
    # Graph construction must not inherit AWS credentials or profile selection.
    for key in tuple(env):
        if key.startswith("AWS_") or key.startswith("TF_VAR_"):
            env.pop(key, None)
    env["TF_IN_AUTOMATION"] = "1"
    result = subprocess.run(
        [str(terraform), "graph", "-type=plan"], cwd=root, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60, check=False,
    )
    if result.returncode != 0:
        sys.stderr.buffer.write(result.stderr)
        return result.returncode or 1
    dot = result.stdout.decode("utf-8", errors="strict")
    if args.dot_output:
        Path(args.dot_output).write_text(dot, encoding="utf-8", newline="\n")
    missing = validate_dot(dot)
    if missing:
        print("Missing dependency edges: " + "; ".join(missing), file=sys.stderr)
        return 1
    print("PASS: planned EMR cluster depends on service policy, node policy, and monthly budget monitor")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
