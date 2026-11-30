#!/usr/bin/env python3
"""Offline, resource bounded adapter for the pinned cached sbt image."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.phase13.reproduction_fixtures import verify_bundle, _spec as fixture_spec
IMAGE = "scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf"
JDK_SHA = "3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e"
LAUNCHER_SHA1 = "944fd5977882ceee10eeac579ce3571b0b4cbb5e"
CACHE_VOLUME = "scholarchain-p6-cache-source25-1021"
LOG4J_CONFIG_REL = "scripts/phase13/log4j2-local.properties"
MAX_COMMAND_SECONDS = 3600
TERMINATION_GRACE_SECONDS = 30
DOCKER_CLEANUP_SECONDS = 120
PARENT_CLEANUP_SECONDS = 120
TASKS = {"check", "phase4HadoopBundle", "phase6Bundle", "phase13ServiceRuntime",
         "phase13ProductionRuntime", "root/Test/compile",
         "phase13ProductionContractRuntime",
         "root/testOnly edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite",
         "root/testOnly edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite",
         "root/Test/scalafmt",
         "storage/Test/compile", "rag/Test/compile", "services/Test/compile",
         "storage/test", "rag/test", "services/test",
         "storage/Compile/scalafmt", "storage/Test/scalafmt",
         "rag/Compile/scalafmt", "rag/Test/scalafmt",
         "services/Compile/scalafmt", "services/Test/scalafmt",
         "Compile/scalafmtSbt",
         "sparkAnalytics/testOnly edu.uic.scholarchain.spark.Phase6AlgorithmsSuite",
         "hadoop/testOnly edu.uic.scholarchain.hadoop.HadoopFilesSuite",
         "hadoop/testOnly edu.uic.scholarchain.hadoop.DblpInputSuite",
         "sparkAnalytics/testOnly edu.uic.scholarchain.spark.Phase6NativeExecutionSuite",
         "hadoop/Compile/scalafmt", "hadoop/Test/scalafmt",
         "sparkAnalytics/Compile/scalafmt", "sparkAnalytics/Test/scalafmt",
         "hadoop/Compile/scalafmtCheck", "hadoop/Test/scalafmtCheck",
         "sparkAnalytics/Compile/scalafmtCheck", "sparkAnalytics/Test/scalafmtCheck",
         "hadoop/Test/runMain edu.uic.scholarchain.hadoop.Phase4LocalIntegrationMain /phase13-output/phase4-local.conf"}


def _clean_env():
    env = dict(os.environ)
    for key in list(env):
        upper = key.upper()
        if upper.startswith(("AWS_", "TF_VAR_", "TF_CLI_ARGS")) or upper in {
                "AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
                "AWS_SECURITY_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_SHARED_CREDENTIALS_FILE",
                "AWS_CONFIG_FILE", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "DOCKER_HOST", "DOCKER_CONTEXT",
                "BASH_ENV", "ENV", "SHELLOPTS", "BASHOPTS", "PYTHONSTARTUP", "PYTHONPATH", "PYTHONHOME",
                "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "SBT_OPTS", "COURSIER_CREDENTIALS",
                "SCHOLARCHAIN_LOCAL_BEARER_TOKEN"}:
            env.pop(key, None)
    env.update({"SPARK_LOCAL_IP": "127.0.0.1", "SPARK_LOCAL_HOSTNAME": "localhost"})
    return env


def _remaining(deadline, *, reserve=0):
    remaining = deadline - time.monotonic() - reserve
    if remaining <= 0:
        raise subprocess.TimeoutExpired("phase13 local sbt global deadline", 0)
    return remaining


def _docker(exe, args, *, timeout=15, capture=False, deadline=None, reserve=0):
    if deadline is not None:
        timeout = min(timeout, _remaining(deadline, reserve=reserve))
    return subprocess.run([exe, *args], stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                          stderr=subprocess.PIPE if capture else subprocess.DEVNULL,
                          timeout=timeout, check=False, env=_clean_env())


def _safe_owned_id(cidfile, name, exe):
    try:
        raw = cidfile.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        return None
    if not re.fullmatch(r"[0-9a-f]{64}", raw):
        return None
    proc = _docker(exe, ["inspect", "--format", "{{.Id}}|{{.Name}}|{{.Config.Image}}|{{index .Config.Labels \"io.scholarchain.phase\"}}|{{index .Config.Labels \"io.scholarchain.component\"}}|{{index .Config.Labels \"io.scholarchain.run\"}}", raw], capture=True)
    fields = proc.stdout.decode("ascii", "ignore").strip().split("|") if proc.returncode == 0 else []
    if fields != [raw, "/" + name, IMAGE, "13", "local-sbt", name.removeprefix("phase13-sbt-")]:
        return None
    return raw


def validate_tasks(argv):
    return bool(argv) and all(
        isinstance(task, str) and ";" not in task and "\n" not in task and "\r" not in task and task in TASKS
        for task in argv
    )


def _verified_check_bundle(bundle_value, candidate_value, deadline):
    _remaining(deadline, reserve=DOCKER_CLEANUP_SECONDS)
    context = verify_bundle(
        Path(bundle_value), Path(candidate_value) if candidate_value else None
    )
    _remaining(deadline, reserve=DOCKER_CLEANUP_SECONDS)
    return context


def main(argv):
    raw_parent_budget = os.environ.get("PHASE13_LOCAL_SBT_REMAINING_SECONDS")
    try:
        parent_budget = MAX_COMMAND_SECONDS if raw_parent_budget is None else int(raw_parent_budget)
    except (TypeError, ValueError):
        print("ERROR: parent local sbt budget must be an integer from 1 to 3600", file=sys.stderr); return 2
    if not 1 <= parent_budget <= MAX_COMMAND_SECONDS:
        print("ERROR: parent local sbt budget must be an integer from 1 to 3600", file=sys.stderr); return 2
    # Keep a finite outer cleanup tail; the Docker adapter retains its own
    # teardown allowance inside the parent's remaining build budget.
    deadline = time.monotonic() + parent_budget - PARENT_CLEANUP_SECONDS
    if deadline <= time.monotonic():
        print("ERROR: parent local sbt budget leaves no execution time", file=sys.stderr); return 2
    if not validate_tasks(argv):
        print("ERROR: fixed allowlisted sbt tasks required", file=sys.stderr); return 2
    try:
        from scripts.phase13 import common
        exe = common.local_docker()
    except Exception as exc:
        print(f"ERROR: local Docker verification failed: {type(exc).__name__}", file=sys.stderr); return 3
    archive_value = os.environ.get("PHASE13_JDK_ARCHIVE")
    if not archive_value:
        print("ERROR: set PHASE13_JDK_ARCHIVE to the explicit accepted local archive", file=sys.stderr); return 3
    archive = Path(archive_value).resolve(strict=True)
    h = hashlib.sha256()
    with archive.open("rb") as stream:
        while True:
            _remaining(deadline, reserve=DOCKER_CLEANUP_SECONDS)
            block = stream.read(1024 * 1024)
            if not block:
                break
            h.update(block)
    if not archive.is_file() or h.hexdigest() != JDK_SHA:
        print("ERROR: JDK archive SHA256 mismatch", file=sys.stderr); return 3
    if _docker(exe, ["volume", "inspect", CACHE_VOLUME], deadline=deadline, reserve=DOCKER_CLEANUP_SECONDS).returncode:
        print(f"ERROR: accepted cache volume missing; it will not be created: {CACHE_VOLUME}", file=sys.stderr); return 3
    if _docker(exe, ["image", "inspect", IMAGE], deadline=deadline, reserve=DOCKER_CLEANUP_SECONDS).returncode:
        print("ERROR: pinned cached image missing; pull is disabled", file=sys.stderr); return 3
    try:
        from scripts.phase13 import common
        from scripts.phase13.jvm_logging import SLF4J_SIMPLE_JVM_PROPERTIES, slf4j_simple_java_tool_options
        log4j_config = common._safe_path(ROOT / LOG4J_CONFIG_REL, must_exist=True)
        if not log4j_config.is_file():
            raise ValueError("not a regular file")
        log4j_config_sha256 = common.file_hash(log4j_config)
    except Exception as exc:
        print(f"ERROR: local Log4j2 configuration verification failed: {type(exc).__name__}", file=sys.stderr); return 3
    fixture_context = None
    fixture_bundle = None
    if "check" in argv:
        bundle_value = os.environ.get("PHASE13_FIXTURE_BUNDLE")
        candidate_value = os.environ.get("PHASE13_CANDIDATE_MANIFEST")
        if not bundle_value:
            print("ERROR: cached-Docker check requires PHASE13_FIXTURE_BUNDLE; prepare it with scripts/phase13/prepare-fixtures.py", file=sys.stderr); return 3
        try:
            # source_info rejects a dirty checkout without a candidate manifest;
            # a clean checkout is bound directly to its committed inventory.
            fixture_context = _verified_check_bundle(bundle_value, candidate_value, deadline)
            fixture_bundle = Path(fixture_context["path"])
        except Exception as exc:
            print(f"ERROR: accepted fixture bundle verification failed: {type(exc).__name__}: {exc}", file=sys.stderr); return 3
    check = _docker(exe, ["run", "--rm", "--pull=never", "--network=none", "-v", f"{CACHE_VOLUME}:/cache:ro", IMAGE,
                          "/bin/sh", "-c", "sha1sum /cache/sbt-launch-1.11.7.jar"], timeout=30, capture=True,
                    deadline=deadline, reserve=DOCKER_CLEANUP_SECONDS)
    fields = check.stdout.decode("ascii", "replace").split()
    if check.returncode or not fields or fields[0] != LAUNCHER_SHA1:
        print("ERROR: cached sbt launcher missing or digest mismatch", file=sys.stderr); return 3
    root = ROOT / "target/phase13-sbt"
    try:
        common._safe_path(root, must_exist=False)
    except Exception as exc:
        print(f"ERROR: generated owned output path is unsafe: {type(exc).__name__}", file=sys.stderr); return 5
    root.mkdir(parents=True, exist_ok=True)
    try:
        common._safe_path(root, must_exist=True)
    except Exception:
        print("ERROR: generated owned output directory is unsafe", file=sys.stderr); return 5
    if root.is_symlink() or not root.resolve().is_relative_to(ROOT.resolve()):
        print("ERROR: generated owned output directory is unsafe", file=sys.stderr); return 5
    run_id = uuid.uuid4().hex
    run_dir = root / run_id
    run_dir.mkdir()
    try:
        common._safe_path(run_dir, must_exist=True)
    except Exception:
        print("ERROR: generated run directory is unsafe", file=sys.stderr); return 5
    if run_dir.is_symlink():
        print("ERROR: generated run directory is unsafe", file=sys.stderr); return 5
    name = "phase13-sbt-" + run_id[:16]
    cidfile = run_dir / "container.cid"
    pipeline = os.environ.get("PHASE13_PIPELINE_DIR")
    mounts = ["--mount", f"type=bind,source={ROOT},target=/workspace",
              "--mount", f"type=bind,source={ROOT},target=/repo,readonly",
              "--mount", f"type=bind,source={log4j_config},target=/phase13/log4j2-local.properties,readonly",
              "--mount", f"type=volume,source={CACHE_VOLUME},target=/cache",
              "--mount", f"type=bind,source={archive},target=/inputs/jdk.tar.gz,readonly"]
    if fixture_context is not None:
        mount_records = [{"source": str(fixture_bundle), "target": "/phase13-fixtures", "readOnly": True},
                         {"source": str(fixture_bundle / "acquired-output"), "target": "/phase13-fixtures/acquired-output", "readOnly": True}]
        mounts += ["--mount", f"type=bind,source={fixture_bundle},target=/phase13-fixtures,readonly",
                   "--mount", f"type=bind,source={fixture_bundle / 'acquired-output'},target=/phase13-fixtures/acquired-output,readonly"]
        fixture_definition, _ = fixture_spec()
        for row in fixture_definition["gitTextInputs"]:
            rel = row["path"]
            source_path = fixture_bundle / "git-text" / Path(*rel.split("/"))
            mounts += ["--mount", f"type=bind,source={source_path},target=/workspace/{rel},readonly"]
            mount_records.append({"source": str(source_path), "target": f"/workspace/{rel}", "readOnly": True})
        retained = fixture_definition["retainedInputs"]
        synthetic = fixture_bundle / "retained/datasets/phase6/synthetic"
        mounts += ["--mount", f"type=bind,source={synthetic},target=/workspace/datasets/phase6/synthetic,readonly"]
        mount_records.append({"source": str(synthetic), "target": "/workspace/datasets/phase6/synthetic", "readOnly": True})
        retained_source_decisions = (
            "docs/agent-runs/phase-06/continuation-native-20261020/"
            "source-resolution/source-decisions.json"
        )
        retained_paths = {row["path"] for row in retained}
        if retained_source_decisions not in retained_paths:
            print("ERROR: pinned retained source-decisions input is absent from the fixture allowlist", file=sys.stderr)
            return 3
        source_resolution = fixture_bundle / "retained" / Path(*retained_source_decisions.split("/"))
        source_resolution = source_resolution.parent
        source_resolution_target = "/workspace/docs/agent-runs/phase-06/continuation-native-20261020/source-resolution"
        mounts += ["--mount", f"type=bind,source={source_resolution},target={source_resolution_target},readonly"]
        mount_records.append({"source": str(source_resolution), "target": source_resolution_target,
                              "readOnly": True, "inputPath": retained_source_decisions})
        for row in retained:
            rel = row["path"]
            if rel.startswith("datasets/phase6/synthetic/"):
                continue
            if rel == retained_source_decisions:
                continue
            source_path = fixture_bundle / "retained" / Path(*rel.split("/"))
            mounts += ["--mount", f"type=bind,source={source_path},target=/workspace/{rel},readonly"]
            mount_records.append({"source": str(source_path), "target": f"/workspace/{rel}", "readOnly": True})
        fixture_context["mountConfiguration"] = mount_records
    if any(task.startswith("hadoop/Test/runMain ") for task in argv):
        if not pipeline:
            print("ERROR: PHASE13_PIPELINE_DIR required for output mount", file=sys.stderr); return 2
        pipeline_path = Path(pipeline).resolve(strict=True)
        mounts += ["--mount", f"type=bind,source={pipeline_path},target=/phase13-output"]
    labels = [x for label in ("io.scholarchain.phase=13", "io.scholarchain.component=local-sbt", f"io.scholarchain.run={run_id[:16]}") for x in ("--label", label)]
    # The requested wall-clock task budget is one hour. The subprocess adapter
    # retains a separate 120 second Docker teardown allowance.
    task_timeout = max(1, int(_remaining(deadline, reserve=DOCKER_CLEANUP_SECONDS + TERMINATION_GRACE_SECONDS)))
    task_sequence = ";" + ";".join(argv)
    inner = ("set -eu; mkdir -p /tmp/jdk /tmp/home; tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1; "
             "export JAVA_HOME=/tmp/jdk COURSIER_CACHE=/cache/coursier HOME=/tmp/home GIT_CONFIG_GLOBAL=/tmp/home/gitconfig GIT_CONFIG_NOSYSTEM=1 PATH=/tmp/jdk/bin:/usr/local/bin:/usr/bin:/bin; "
             "export JAVA_TOOL_OPTIONS='-XX:InitialRAMPercentage=25 -XX:MaxRAMPercentage=70 -XX:+UseContainerSupport -Dlog4j.configurationFile=file:/phase13/log4j2-local.properties "
             + slf4j_simple_java_tool_options() + "'; "
             "git config --global --add safe.directory /workspace; java -version 2>&1 | grep -F '17.0.20.1+1'; "
             f"exec timeout --signal=TERM --kill-after=30s {task_timeout}s java -Dsbt.global.base=/cache/global "
             "-Dsbt.boot.directory=/cache/boot -Dsbt.ivy.home=/cache/ivy -Dsbt.override.build.repos=true "
             "-Dsbt.repository.config=/cache/repositories -Dsbt.supershell=false -Dsbt.log.noformat=true "
             "-Xmx1g -XX:ActiveProcessorCount=2 -jar /cache/sbt-launch-1.11.7.jar \"$SCHOLARCHAIN_SBT_TASK\"")
    cmd = [exe, "run", "--cidfile", str(cidfile), "--name", name, *labels, "--hostname", "localhost",
           "--add-host", "localhost:127.0.0.1", "--pull=never", "--network=none", "--cpus=2", "--memory=5g",
           "--pids-limit=512", "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,exec,size=1g", *mounts,
           "--env", "SCHOLARCHAIN_SBT_TASK", "-e", "SPARK_LOCAL_IP", "-e", "SPARK_LOCAL_HOSTNAME",
           *( ["-e", "SCHOLARCHAIN_PHASE7_ACQUIRED_FIXTURE_ROOT"] if fixture_context is not None else [] ),
           "-w", "/workspace", IMAGE, "/bin/sh", "-lc", inner]
    env = _clean_env()
    env["SCHOLARCHAIN_SBT_TASK"] = task_sequence
    result = 5
    raw_exit_status = None
    bounded_child = None
    try:
        from scripts.phase13 import common
        try:
            child_result = common.run(
                cmd, run_dir / "docker-child", "sbt-container",
                timeout=_remaining(deadline, reserve=DOCKER_CLEANUP_SECONDS),
                env={"SCHOLARCHAIN_SBT_TASK": task_sequence,
                     "SPARK_LOCAL_IP": "127.0.0.1", "SPARK_LOCAL_HOSTNAME": "localhost",
                     **({"SCHOLARCHAIN_PHASE7_ACQUIRED_FIXTURE_ROOT": "/phase13-fixtures/acquired-output"}
                        if fixture_context is not None else {})},
            )
            result = 0
            bounded_child = child_result
            raw_exit_status = child_result["exitCode"]
        except common.Failure as exc:
            raw_exit_status = exc.raw_exit_status
            result = exc.code
            if exc.code == 4 and raw_exit_status is None:
                print("ERROR: outer sbt container timeout exceeded cleanup grace", file=sys.stderr)
            child_dir = run_dir / "docker-child"
            streams = {}
            for stream in ("stdout", "stderr"):
                log_path = child_dir / f"sbt-container.{stream}.log"
                if log_path.is_file():
                    data = log_path.read_bytes()
                    streams[stream] = {"path": str(log_path), "bytes": len(data),
                                       "sha256": hashlib.sha256(data).hexdigest()}
            bounded_child = {"failureCode": exc.code, "rawChildExitStatus": raw_exit_status,
                             "logs": streams}
    except OSError as exc:
        print(f"ERROR: Docker execution unavailable: {type(exc).__name__}", file=sys.stderr); result = 3
    finally:
        container_id = _safe_owned_id(cidfile, name, exe)
        cleanup = []
        if container_id:
            for action in (["stop", "--time", "10", container_id], ["rm", container_id]):
                try:
                    completed = _docker(exe, action, timeout=45)
                    cleanup.append({"action": action[0], "exitCode": completed.returncode})
                except (OSError, subprocess.TimeoutExpired) as exc:
                    cleanup.append({"action": action[0], "error": type(exc).__name__})
        receipt = {"runId": run_id, "containerName": name, "cidFile": str(cidfile),
                   "containerId": container_id, "image": IMAGE, "tasks": argv,
                   "logConfiguration": {"path": LOG4J_CONFIG_REL, "sha256": log4j_config_sha256,
                                        "rootLevel": "INFO", "levels": {"org.apache.spark": "WARN",
                                        "org.apache.hadoop": "WARN", "org.sparkproject.jetty": "WARN"},
                                        "slf4jSimpleJvmProperties": list(SLF4J_SIMPLE_JVM_PROPERTIES),
                                        },
                   "cleanupEligible": bool(container_id), "cleanup": cleanup,
                   "fixtureBundle": fixture_context,
                   "rawChildExitStatus": raw_exit_status, "exitCode": result,
                   "boundedChild": bounded_child}
        (run_dir / "command-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    return result


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except subprocess.TimeoutExpired:
        print("ERROR: local sbt global command deadline reached", file=sys.stderr)
        raise SystemExit(4)
