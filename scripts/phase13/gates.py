"""Local evidence gates. Cloud planning, deployment and deletion stay disabled."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys

from . import common

ROOT = common.ROOT
OHIO = re.compile(r"us-east-2\Z")
SHA = re.compile(r"[0-9a-f]{40}\Z")
ENVIRONMENT_TFVARS = {
    "local": "infra/terraform/phase12-local-20261118/environments/local.tfvars.example",
    "course": "infra/terraform/phase12-local-20261118/environments/course.tfvars.example",
    "persistent": "infra/terraform/phase12-local-20261118/environments/persistent.tfvars.example",
}


def _write_output(path, value):
    if not path:
        print(json.dumps(value, indent=2, sort_keys=True))
        return
    target = common.new_output(Path(path))
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _local_only(operation):
    common.fail(f"LOCAL_ONLY: {operation} is disabled; no cloud command was invoked", 20)


def _identity(commit, account, region):
    if not isinstance(commit, str) or not SHA.fullmatch(commit):
        common.fail("expected source commit must be a full lowercase Git SHA")
    if not isinstance(account, str) or not re.fullmatch(r"[0-9]{12}", account):
        common.fail("expected account must be exactly 12 digits")
    if not isinstance(region, str) or not OHIO.fullmatch(region):
        common.fail("region must be the documented Ohio region us-east-2")


def _plan_summary(plan):
    if type(plan) is not dict or type(plan.get("resource_changes")) is not list:
        common.fail("synthetic Terraform JSON requires a resource_changes array")
    summary = {"create": 0, "change": 0, "destroy": 0, "replacement": 0,
               "iamActions": [], "statefulActions": []}
    details = []
    addresses = set()
    for item in plan["resource_changes"]:
        if type(item) is not dict or not isinstance(item.get("address"), str) or type(item.get("change")) is not dict:
            common.fail("malformed resource_changes entry")
        actions = item["change"].get("actions")
        if type(actions) is not list or not actions or any(a not in ("no-op", "create", "update", "delete", "read") for a in actions):
            common.fail("unknown or malformed Terraform action array")
        address = item["address"]
        if not address or address in addresses:
            common.fail("resource addresses must be nonempty and unique")
        addresses.add(address)
        if actions == ["create"]: summary["create"] += 1
        elif actions == ["update"]: summary["change"] += 1
        elif actions == ["delete"]: summary["destroy"] += 1
        elif actions == ["delete", "create"] or actions == ["create", "delete"]:
            summary["replacement"] += 1
            summary["create"] += 1
            summary["destroy"] += 1
        elif actions != ["no-op"] and actions != ["read"]:
            common.fail(f"unsupported Terraform action sequence at {address}")
        kind = item.get("type", "")
        if not isinstance(kind, str) or not kind.strip(): common.fail("resource type must be nonempty text")
        if "iam" in kind.lower() or "policy" in kind.lower() or "role" in kind.lower(): summary["iamActions"].append({"address": address, "actions": actions})
        if any(word in kind.lower() for word in ("bucket", "database", "table", "neptune", "vector", "kms", "snapshot", "efs")):
            summary["statefulActions"].append({"address": address, "actions": actions})
        details.append({"address": address, "type": kind, "actions": actions})
    summary["resources"] = details
    return summary


def plan(args):
    fixture = getattr(args, "synthetic_plan", None)
    if not fixture:
        _local_only("Terraform plan")
    environment = getattr(args, "environment", "local")
    if environment not in ENVIRONMENT_TFVARS:
        common.fail("environment must be local, course, or persistent")
    for attr, label in (("source_sha", "--source-sha"), ("account", "--account"), ("region", "--region")):
        if not getattr(args, attr, None):
            common.fail(f"synthetic plan requires explicit {label} expected identity")
    _identity(args.source_sha, args.account, args.region)
    data = common.read_json(fixture)
    required = {"kind", "sourceCommit", "accountId", "region", "terraformPlan"}
    if type(data) is not dict or set(data) != required or data.get("kind") != "SYNTHETIC_PHASE13_PLAN":
        common.fail("fixture must use exact SYNTHETIC_PHASE13_PLAN schema")
    _identity(data["sourceCommit"], data["accountId"], data["region"])
    for attr, field in (("source_sha", "sourceCommit"), ("account", "accountId"), ("region", "region")):
        expected = getattr(args, attr, None)
        if expected != data[field]:
            common.fail(f"synthetic plan {field} does not match requested identity")
    summary = _plan_summary(data["terraformPlan"])
    tfvars_relative = ENVIRONMENT_TFVARS[environment]
    tfvars_path = ROOT / tfvars_relative
    if tfvars_path.is_symlink() or not tfvars_path.is_file():
        common.fail(f"reviewed environment example is missing or not a regular file: {tfvars_relative}")
    result = {"kind": "SYNTHETIC_PHASE13_PLAN", "sourceCommit": data["sourceCommit"],
              "accountId": data["accountId"], "region": data["region"],
              "selectedEnvironment": environment,
              "environmentTfvarsExample": tfvars_relative,
              "environmentTfvarsExampleSha256": common.file_hash(tfvars_path),
              "fixturePath": str(Path(fixture).resolve()), "fixtureBytes": Path(fixture).stat().st_size,
              "fixtureSha256": common.file_hash(fixture), "terraformPlan": summary,
              "meaning": "offline synthetic fixture only; selected environment identifies future configuration only and is not account authorization, a saved AWS Terraform plan, or account evidence"}
    _write_output(getattr(args, "output", None), result)


def _receipt_verify(args, info):
    module_path = ROOT / "scripts" / "phase12" / "receipts.py"
    spec = importlib.util.spec_from_file_location("scholarchain_phase12_receipts", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    ns = type("ReceiptArgs", (), {})()
    for dest, attr in (("receipt", "receipt"), ("plan", "plan"), ("lock", "lock"),
                       ("tfvars", "tfvars"), ("backend_receipt", "backend_receipt"),
                       ("signoff", "signoff")):
        setattr(ns, dest, getattr(args, attr))
    ns.source_sha = info["sourceCommit"]
    return module.verify_plan(ns)


def deploy(args):
    if getattr(args, "check_source", False):
        info = common.source_info(None)
        expected = getattr(args, "source_sha", None)
        if expected and expected != info["sourceCommit"]:
            common.fail("current clean Git HEAD differs from requested source SHA")
        _write_output(getattr(args, "output", None), {**info, "deployExecuted": False,
                      "meaning": "source identity check only; no deployment attempted"})
        return
    if getattr(args, "offline_check", False):
        info = common.source_info(None)
        expected = getattr(args, "source_sha", None)
        if expected and expected != info["sourceCommit"]:
            common.fail("current clean Git HEAD differs from requested source SHA")
        required = ("receipt", "plan", "lock", "tfvars", "backend_receipt", "signoff")
        if any(not getattr(args, field, None) for field in required):
            common.fail("offline check requires explicit Phase12 receipt, plan, provider lock, tfvars, backend receipt, and human signoff files")
        try:
            binding = _receipt_verify(args, info)
        except Exception as exc:
            common.fail(f"Phase12 exact-plan receipt/signoff verification failed: {exc}")
        result = {**info, "planBinding": binding, "offlineGates": "PASS_SYNTHETIC_OR_SUPPLIED_RECEIPTS_ONLY",
                  "deployExecuted": False, "meaning": "offline verification is not deployment authorization"}
        _write_output(getattr(args, "output", None), result)
        return
    # A dirty source tree must never be allowed to reach a future execution path.
    common.source_info(None)
    _local_only("deployment/apply")


def cleanup(args):
    targets = [f"ECS service {name}" for name in
               ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")]
    targets += ["SQS jobs queue", "SQS DLQ"]
    if getattr(args, "list", False):
        print(json.dumps({"kind": "symbolic future cloud cleanup inventory", "targets": targets,
                          "resourceIds": "unresolved; no account inspection performed", "deletion": False}, indent=2))
        return
    _local_only("cleanup/deletion")


def add_arguments(subparsers):
    """Convenience parser wiring for callers; runner may own its own dispatcher."""
    for name, fn in (("plan", plan), ("deploy", deploy), ("cleanup", cleanup)):
        parser = subparsers.add_parser(name)
        if name == "plan":
            parser.add_argument("--synthetic-plan")
            parser.add_argument("--environment", choices=tuple(ENVIRONMENT_TFVARS), default="local",
                                help="future configuration example to identify in synthetic output; does not authorize account access")
            parser.add_argument("--source-sha")
            parser.add_argument("--account")
            parser.add_argument("--region")
            parser.add_argument("--output")
        elif name == "deploy":
            parser.add_argument("--check-source", action="store_true")
            parser.add_argument("--offline-check", action="store_true")
            for option in ("receipt", "plan", "lock", "tfvars", "backend-receipt", "signoff", "source-sha", "output"):
                parser.add_argument("--" + option)
        else:
            parser.add_argument("--list", action="store_true")
        parser.set_defaults(handler=fn)
