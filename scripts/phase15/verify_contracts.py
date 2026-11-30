"""Read-only source-shape checks for Phase 15 boundaries and policy declarations."""
from __future__ import annotations

import ast
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]


class ContractError(ValueError):
    pass


def _read(relative: str) -> str:
    path = ROOT / relative
    if path.is_symlink() or not path.is_file():
        raise ContractError(f"required regular source file is missing: {relative}")
    return path.read_text(encoding="utf-8")


def _name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def _run_dispatch_refuses(tree: ast.Module) -> bool:
    main = next((n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                 and n.name == "main"), None)
    if main is None:
        return False
    for node in ast.walk(main):
        if not isinstance(node, ast.If):
            continue
        test = node.test
        if not (isinstance(test, ast.Compare) and isinstance(test.left, ast.Attribute)
                and test.left.attr == "cmd" and any(isinstance(op, ast.Eq) for op in test.ops)
                and any(isinstance(value, ast.Constant) and value.value == "run"
                        for value in test.comparators)):
            continue
        calls = [n for n in ast.walk(node) if isinstance(n, ast.Call)
                 and _name(n.func) == "refuse_substantive"]
        if calls:
            return True
    return False


def inspect_contracts() -> dict[str, str]:
    """Inspect authored text only; never import or execute project code."""
    launcher = _read("scripts/run-experiment.sh")
    runner = _read("scripts/phase13/runner.py")
    fixture = _read("scripts/phase13/evidence.py")
    entrypoint = ast.parse(_read("experiments/phase15/phase15.py"))
    proposal = ast.parse(_read("experiments/phase15/proposal.py"))
    schema = json.loads(_read("experiments/phase15/manifest.schema.json"))
    terraform_data = _read("infra/terraform/phase12-local-20261118/data.tf")
    terraform_emr = _read("infra/terraform/phase12-local-20261118/emr.tf")
    terraform_runtime = _read("infra/terraform/phase12-local-20261118/runtime.tf")

    refuse = next((n for n in entrypoint.body if isinstance(n, ast.FunctionDef)
                   and n.name == "refuse_substantive"), None)
    refuse_raises = bool(refuse and any(isinstance(n, ast.Raise) for n in ast.walk(refuse)))
    validator = next((n for n in proposal.body if isinstance(n, ast.FunctionDef)
                      and n.name == "validate_manifest"), None)
    validator_calls_schema = bool(validator and any(
        isinstance(n, ast.Call) and _name(n.func) == "_check" for n in ast.walk(validator)))
    classification = schema.get("properties", {}).get("classification", {})
    approval = schema.get("properties", {}).get("approval", {}).get("properties", {})

    checks = {
        "launcher dispatches only through the phase13 runner":
            '"$ROOT/phase13/runner.py" run-experiment "$@"' in launcher,
        "runner maps experiment command to the fixture handler":
            '"run-experiment"' in runner and "evidence.experiment" in runner,
        "fixture requires local, unapproved model-free designation":
            'm["humanApproved"] is not False' in fixture and
            'm["modelFree"] is not True' in fixture and 'm["region"] != "LOCAL"' in fixture,
        "fixture bounds resources and requires an existing image":
            '_int(limits["maxSeconds"], 1, 30' in fixture and
            'limits["cpuCount"] != 1' in fixture and 'limits["memoryMiB"] != 64' in fixture and
            '["image", "inspect", _FIXTURE_IMAGE]' in fixture and 'pull is disabled' in fixture,
        "Phase15 run dispatch calls unconditional refusal":
            refuse_raises and _run_dispatch_refuses(entrypoint),
        "manifest schema fixes LOCAL and unapproved refusal values":
            classification.get("const") == "LOCAL" and
            approval.get("human", {}).get("const") == "NOT_APPROVED" and
            approval.get("committedManifestRequired", {}).get("const") is True and
            approval.get("substantiveExecution", {}).get("const") == "REFUSE",
        "proposal validator loads schema and applies its checks":
            "SCHEMA_PATH" in _read("experiments/phase15/proposal.py") and validator_calls_schema,
        "dynamodb tables use on-demand billing":
            'billing_mode = "PAY_PER_REQUEST"' in terraform_data,
        "EMR fleet has fixed capacity and spark dynamic allocation disabled":
            "target_on_demand_capacity = 1" in terraform_emr and
            '"spark.dynamicAllocation.enabled" = "false"' in terraform_emr,
        "ECS service desired count remains zero": 'desired_count   = 0' in terraform_runtime,
    }
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise ContractError("source contract mismatch: " + "; ".join(failed))
    return {name: "PASS" for name in checks}


def main() -> int:
    try:
        results = inspect_contracts()
    except (ContractError, OSError, UnicodeError, SyntaxError, json.JSONDecodeError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 2
    for name, status in results.items():
        print(f"{status}: {name}")
    print("SOURCE SHAPE ONLY: no project code or external command executed; not runtime enforcement proof")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
