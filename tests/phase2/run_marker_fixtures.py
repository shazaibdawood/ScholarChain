#!/usr/bin/env python3
"""Exercise Phase 2 marker creation and failure/staleness behavior in isolation.

The fixture is deliberately disposable: it contains only the Phase 2 build inputs,
the acceptance suite, and empty module roots.  No marker is copied from the real
checkout and this script never changes the real checkout.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
TOOLS = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local")) / "ScholarChain" / "phase-02"


def run(command: list[str], cwd: Path, log: Path, env: dict[str, str], *, input_text: str | None = None) -> int:
    result = subprocess.run(
        command,
        cwd=cwd,
        env=env,
        input=input_text,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text(result.stdout, encoding="utf-8")
    return result.returncode


def sbt_command(java: Path, launcher: Path, tools: Path, task: str) -> list[str]:
    properties = [
        f"-Dsbt.global.base={tools / 'global'}",
        f"-Dsbt.boot.directory={tools / 'boot'}",
        f"-Dsbt.ivy.home={tools / 'ivy'}",
        "-Dsbt.override.build.repos=true",
        f"-Dsbt.repository.config={tools / 'repositories'}",
        "-Dsbt.supershell=false",
        "-Dsbt.log.noformat=true",
    ]
    return [str(java), *properties, "-jar", str(launcher), task]


def marker_snapshot(marker: Path) -> dict[str, object]:
    if not marker.exists():
        return {"exists": False, "mtime_ns": None, "bytes_sha256": None}
    data = marker.read_bytes()
    return {"exists": True, "mtime_ns": marker.stat().st_mtime_ns,
            "bytes_sha256": __import__("hashlib").sha256(data).hexdigest()}


def require_expected_failure(log: Path) -> None:
    text = log.read_text(encoding="utf-8", errors="replace").lower()
    if not all(value in text for value in ("deliberatelyfailingsuite", "intentional failure", "assert")):
        raise AssertionError(f"{log.name} was not a deliberate MUnit assertion failure")


def ledger_pins() -> tuple[str, str]:
    ledger = ROOT / "docs" / "dependency-ledger.md"
    table_started = False
    pins: dict[str, str] = {}
    row_pattern = re.compile(r"^\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*$")
    for line in ledger.read_text(encoding="utf-8").splitlines():
        if line.strip() == "| key | value |":
            table_started = True
            continue
        if not table_started:
            continue
        match = row_pattern.match(line)
        if not match:
            break
        key, value = match.groups()
        if key == "---":
            continue
        pins[key] = value
    try:
        return pins["jdk"], pins["sbt"]
    except KeyError as exc:
        raise SystemExit(f"dependency ledger is missing required pin: {exc.args[0]}") from exc


def selected_tools(value: Path | None) -> tuple[Path, Path, Path]:
    tools = (value or TOOLS).resolve()
    jdk, sbt = ledger_pins()
    java_name = "java.exe" if os.name == "nt" else "java"
    java = tools / f"jdk-{jdk}" / "bin" / java_name
    launcher = tools / f"sbt-launch-{sbt}.jar"
    if not java.is_file() or not launcher.is_file():
        raise SystemExit(f"ledger-pinned Java/launcher is not a file: {java}, {launcher}")
    if os.name != "nt":
        version = subprocess.run(
            [str(java), "-version"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, check=False,
        )
        version_number, _, build_number = jdk.partition("+")
        if (
            version.returncode != 0
            or f'"{version_number}"' not in version.stdout
            or (build_number and f"+{build_number}" not in version.stdout)
        ):
            raise SystemExit(
                f"Java runtime at {java} does not report ledger version {jdk}: {version.stdout.strip()}"
            )
    return tools, java, launcher


def bash_executable() -> str:
    git_bash = Path(r"C:/Program Files/Git/bin/bash.exe")
    if os.name == "nt" and git_bash.is_file():
        return str(git_bash)
    found = shutil.which("bash")
    if not found:
        raise SystemExit("Git Bash executable not found")
    return found


def assert_equal(actual: object, expected: object, message: str) -> None:
    if actual != expected:
        raise AssertionError(f"{message}: expected {expected!r}, got {actual!r}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-root", type=Path, required=True)
    parser.add_argument("--tools-dir", type=Path, default=None)
    args = parser.parse_args()
    tools, java, launcher = selected_tools(args.tools_dir)
    task_root = args.task_root.resolve()
    task_root.mkdir(parents=True, exist_ok=True)
    results: dict[str, object] = {"fixture": "marker", "cases": []}
    scratch = Path(tempfile.mkdtemp(prefix="marker-fixture-logs-", dir=task_root))
    if task_root not in scratch.parents:
        raise AssertionError("scratch must be a strict child of task root")
    print(f"fixture logs: {scratch}", flush=True)

    with tempfile.TemporaryDirectory(prefix="marker-fixture-", dir=task_root) as temp:
        fixture = Path(temp)
        copied = [
            Path("build.sbt"),
            Path("project/build.properties"),
            Path("project/plugins.sbt"),
            Path(".scalafmt.conf"),
            Path("docs/dependency-ledger.md"),
            Path("Dockerfile"),
            Path(".dockerignore"),
            Path(".gitignore"),
            Path("tests/phase2/BuildAcceptanceSuite.scala"),
            Path("tests/phase2/verify_marker.py"),
            Path(".claude/hooks/verify-tests-ran.sh"),
            Path("datasets/scripts/validate_manifest.py"),
            Path("datasets/dataset-manifest.yaml"),
            *(Path("datasets/samples/acquired") / name for name in (
                "dblp.metadata", "dblp.metadata.provenance.json",
                "openalex.metadata", "openalex.metadata.provenance.json",
                "orcid.metadata", "orcid.metadata.provenance.json",
                "crossref.metadata", "crossref.metadata.provenance.json",
            )),
        ]
        for relative in copied:
            destination = fixture / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / relative, destination)
        for module in ("core", "hadoop", "entity-resolution", "spark", "storage", "rag", "services"):
            for source_root in ("src/main/scala", "src/test/scala"):
                (fixture / "modules" / module / source_root).mkdir(parents=True)

        env = os.environ.copy()
        for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR"):
            env.pop(key, None)
        env.update(
            {
                "COURSIER_CACHE": str(tools / "coursier"),
                "JAVA_HOME": str(java.parent.parent),
                "PATH": str(java.parent) + os.pathsep + os.environ.get("PATH", ""),
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": os.devnull,
            }
        )

        # Untracked Scala is sufficient for changedScalaPaths; never stage or commit.
        assert_equal(run(["git", "init", "-q"], fixture, scratch / "git-init.log", env), 0, "git init")

        def sbt(task: str, log_name: str) -> int:
            return run(sbt_command(java, launcher, tools, task), fixture, scratch / log_name, env)

        marker = fixture / ".claude" / ".last-test-run"
        failing = fixture / "tests/phase2/DeliberatelyFailingSuite.scala"
        failure_source = """import munit.FunSuite\n\nclass DeliberatelyFailingSuite extends FunSuite:\n  test(\"intentional failure\"):\n    assertEquals(1, 2)\n"""
        suite_bytes = (fixture / "tests/phase2/BuildAcceptanceSuite.scala").read_bytes()

        # A failing required test must not create evidence when no evidence exists.
        failing.write_text(failure_source, encoding="utf-8")
        no_marker_before = marker_snapshot(marker)
        no_marker_rc = sbt("check", "no-marker-check.log")
        assert no_marker_rc != 0, "failing check unexpectedly passed"
        require_expected_failure(scratch / "no-marker-check.log")
        assert not marker.exists(), "failed check created a passing marker"
        results["cases"].append({"name": "failed check with no marker", "exit": no_marker_rc,
                                  "marker_original": no_marker_before, "marker_preserved": marker_snapshot(marker)})
        failing.unlink()

        success_rc = sbt("check", "success-check.log")
        assert_equal(success_rc, 0, "successful fixture check")
        verify_rc = run(
            [sys.executable, "tests/phase2/verify_marker.py", "--repo", str(fixture)],
            fixture,
            scratch / "verify-success.log",
            env,
        )
        assert_equal(verify_rc, 0, "marker verifier after successful check")
        marker_bytes = marker.read_bytes()
        marker_mtime = marker.stat().st_mtime_ns
        successful_marker = marker_snapshot(marker)
        results["cases"].append({"name": "successful check and verifier", "exit": success_rc,
                                  "verify_exit": verify_rc, "marker_original": successful_marker,
                                  "marker_preserved": successful_marker})

        # Both the aggregate check and direct markTestRun must preserve prior evidence.
        failing.write_text(failure_source, encoding="utf-8")
        failed_before = marker_snapshot(marker)
        failed_check_rc = sbt("check", "failed-check.log")
        assert failed_check_rc != 0, "failing check unexpectedly passed after evidence existed"
        require_expected_failure(scratch / "failed-check.log")
        assert_equal(marker.read_bytes(), marker_bytes, "failed check changed marker bytes")
        assert_equal(marker.stat().st_mtime_ns, marker_mtime, "failed check changed marker mtime")
        direct_rc = sbt("markTestRun", "failed-direct-mark.log")
        assert direct_rc != 0, "direct markTestRun unexpectedly passed with failing test"
        require_expected_failure(scratch / "failed-direct-mark.log")
        assert_equal(marker.read_bytes(), marker_bytes, "failed direct mark changed marker bytes")
        assert_equal(marker.stat().st_mtime_ns, marker_mtime, "failed direct mark changed marker mtime")
        results["cases"].append({"name": "failed check and direct mark preserve evidence", "check_exit": failed_check_rc, "mark_exit": direct_rc,
                                  "marker_original": failed_before, "marker_preserved": marker_snapshot(marker)})
        failing.unlink()
        assert_equal((fixture / "tests/phase2/BuildAcceptanceSuite.scala").read_bytes(), suite_bytes, "suite restoration")

        restored_rc = sbt("check", "restored-check.log")
        assert_equal(restored_rc, 0, "successful check after restoring fixture")

        # A post-evidence source edit must be rejected by the unmodified stop hook.
        tested = fixture / "tests/phase2/BuildAcceptanceSuite.scala"
        old_mtime = marker.stat().st_mtime_ns
        tested.write_bytes(suite_bytes + b"\n")
        for _ in range(5):
            if tested.stat().st_mtime_ns > marker.stat().st_mtime_ns:
                break
            time.sleep(0.02)
            actual_now = time.time_ns()
            os.utime(tested, ns=(actual_now, actual_now))
        assert tested.stat().st_mtime_ns > marker.stat().st_mtime_ns, (
            "could not establish source newer than marker"
        )
        hook_rc = run(
            [bash_executable(), ".claude/hooks/verify-tests-ran.sh"],
            fixture,
            scratch / "stale-hook.log",
            env,
            input_text='{"stop_hook_active":false}',
        )
        assert_equal(hook_rc, 2, "stale source hook result")
        tested.write_bytes(suite_bytes)
        final_rc = sbt("check", "final-check.log")
        assert_equal(final_rc, 0, "final successful check")
        results["cases"].append({"name": "stale source rejected and restored", "hook_exit": hook_rc, "final_check": final_rc,
                                  "marker_original_mtime_ns": old_mtime, "marker": marker_snapshot(marker)})

    print(json.dumps(results, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
