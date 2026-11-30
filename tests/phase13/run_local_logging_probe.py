#!/usr/bin/env python3
"""Run a synthetic Log4j2 category probe in the pinned offline JDK container.

This is an operational probe, intentionally not unittest auto-discovery. It
never contacts a cloud service or enables cloud execution.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
import time
import uuid
import subprocess

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.phase13 import common
from scripts.phase13.jvm_logging import SLF4J_SIMPLE_JVM_PROPERTIES

MAX_LOG = 8 * 1024 * 1024
TIMEOUT = 180
INNER_TIMEOUT = 150
STOP_GRACE = 5
IMAGE = "scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf"
CACHE_VOLUME = "scholarchain-p6-cache-source25-1021"
JDK_SHA256 = "3808d1d15e3ec6bd5b84057fb5d84c33d8a1536a258146bcea2e603fc726e08e"

def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def fail(message: str, code: int = 2) -> int:
    print(f"ERROR[{code}]: {message}", file=sys.stderr, flush=True)
    return code


def is_missing_container_error(stderr: bytes | str) -> bool:
    text = stderr.decode("utf-8", "replace") if isinstance(stderr, bytes) else stderr
    text = text.lower()
    return "no such object" in text or "no such container" in text


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-manifest", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--jdk-archive", required=True, type=Path)
    parser.add_argument("--log-config", required=True, type=Path)
    parser.add_argument("--log4j-version", required=True,
                        help="exact API/core version from the pinned runtime classpath")
    parser.add_argument("--slf4j-version", required=True,
                        help="exact API/provider version from the pinned runtime classpath")
    parser.add_argument("--image", default=IMAGE)
    parser.add_argument("--cache-volume", default=CACHE_VOLUME)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?", args.log4j_version):
        return fail("log4j-version must be an explicit numeric pinned version")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?", args.slf4j_version):
        return fail("slf4j-version must be an explicit numeric pinned version")

    manifest_path = args.candidate_manifest.resolve(strict=True)
    archive = args.jdk_archive.resolve(strict=True)
    config = args.log_config.resolve(strict=True)
    java_source = Path(__file__).resolve().with_name("ScholarChainSyntheticLoggingProbe.java")
    if not args.output.is_absolute():
        return fail("output path must be absolute and outside the checkout")
    output = args.output.resolve()
    for path in (manifest_path, archive, config, java_source):
        try:
            common._safe_path(path, must_exist=True)
        except common.Failure as exc:
            return fail(str(exc))
        if not path.is_file():
            return fail(f"input must be a regular non-symlink file: {path}")
    try:
        output.relative_to(ROOT.resolve())
        return fail("output path must be outside the source checkout")
    except ValueError:
        pass
    try:
        common._safe_path(output, must_exist=False)
    except common.Failure as exc:
        return fail(str(exc))
    if manifest_path.stat().st_size > common.MAX_JSON or config.stat().st_size > 1024 * 1024:
        return fail("candidate manifest or Log4j config exceeds its size bound")
    try:
        source = common.source_info(manifest_path)
    except common.Failure as exc:
        return fail(f"candidate source closure validation failed: {exc}", exc.code)
    if digest(archive) != JDK_SHA256:
        return fail("JDK archive does not match the accepted pinned archive SHA-256", 3)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", args.cache_volume):
        return fail("cache-volume must be a simple Docker volume name")
    if args.image != IMAGE:
        return fail("only the accepted digest-pinned offline image is permitted")
    if output.exists() or output.is_symlink():
        return fail("output path must be new; prior evidence is preserved")

    output.mkdir(parents=True)
    try:
        docker, docker_context, docker_endpoint = common.local_docker(return_context=True)
    except common.Failure as exc:
        return fail(str(exc), exc.code)
    docker_config = output / "docker-cli-config"
    docker_config.mkdir()
    (docker_config / "config.json").write_text('{"auths":{}}\n', encoding="utf-8")
    source_sha = digest(java_source)
    config_sha = digest(config)
    logging_helper = ROOT / "scripts" / "phase13" / "jvm_logging.py"
    logging_helper_sha = digest(logging_helper)
    evidence = {
        "kind": "synthetic local logging behavior probe",
        "sourceCommit": source["sourceCommit"],
        "candidateContentSha256": source["candidateContentSha256"],
        "javaFixturePath": str(java_source),
        "javaFixtureSha256": source_sha,
        "logConfigPath": str(config),
        "logConfigSha256": config_sha,
        "slf4jSimpleJvmProperties": list(SLF4J_SIMPLE_JVM_PROPERTIES),
        "slf4jSettingsHelperPath": str(logging_helper),
        "slf4jSettingsHelperSha256": logging_helper_sha,
        "jdkArchiveSha256": JDK_SHA256,
        "log4jApiCoreVersion": args.log4j_version,
        "slf4jApiProviderVersion": args.slf4j_version,
        "dockerImage": IMAGE,
        "cacheVolume": args.cache_volume,
        "timeoutSeconds": TIMEOUT,
        "cloudExecution": "unconditionally disabled",
        "result": "PENDING_PARENT_EXECUTION",
    }
    (output / "probe.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    archive_mount = str(archive).replace("\\", "/")
    config_mount = str(config).replace("\\", "/")
    slf4j = f"/cache/coursier/https/repo.maven.apache.org/maven2/org/slf4j"
    log4j = f"/cache/coursier/https/repo.maven.apache.org/maven2/org/apache/logging/log4j"
    simple_jar = f"{slf4j}/slf4j-simple/{args.slf4j_version}/slf4j-simple-{args.slf4j_version}.jar"
    slf4j_api_jar = f"{slf4j}/slf4j-api/{args.slf4j_version}/slf4j-api-{args.slf4j_version}.jar"
    bridge_jar = f"{log4j}/log4j-slf4j2-impl/{args.log4j_version}/log4j-slf4j2-impl-{args.log4j_version}.jar"
    api_jar = f"{log4j}/log4j-api/{args.log4j_version}/log4j-api-{args.log4j_version}.jar"
    core_jar = f"{log4j}/log4j-core/{args.log4j_version}/log4j-core-{args.log4j_version}.jar"
    runtime_jars = ":".join((simple_jar, slf4j_api_jar, bridge_jar, api_jar, core_jar))
    inner_work = (
        "set -eu; mkdir -p /tmp/jdk /tmp/work/classes; "
        "tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1; "
        "/tmp/jdk/bin/java -version 2>&1 | grep -F '17.0.20.1+1'; "
        f"test -f /cache/coursier/https/repo.maven.apache.org/maven2/org/apache/logging/log4j/log4j-api/{args.log4j_version}/log4j-api-{args.log4j_version}.jar; "
        f"test -f /cache/coursier/https/repo.maven.apache.org/maven2/org/apache/logging/log4j/log4j-core/{args.log4j_version}/log4j-core-{args.log4j_version}.jar; "
        f"test -f {simple_jar}; test -f {slf4j_api_jar}; test -f {bridge_jar}; "
        f"cp /phase13/ScholarChainSyntheticLoggingProbe.java /tmp/work/ScholarChainSyntheticLoggingProbe.java; "
        f"/tmp/jdk/bin/javac -cp '{runtime_jars}' -d /tmp/work/classes /tmp/work/ScholarChainSyntheticLoggingProbe.java; "
        f"/tmp/jdk/bin/java -Dlog4j.configurationFile=/phase13/log4j2-local.properties {' '.join(SLF4J_SIMPLE_JVM_PROPERTIES)} -cp '/tmp/work/classes:{runtime_jars}' ScholarChainSyntheticLoggingProbe {simple_jar} {slf4j_api_jar} {bridge_jar} {api_jar} {core_jar}"
    )
    inner = f"timeout --signal=TERM --kill-after={STOP_GRACE}s {INNER_TIMEOUT}s /bin/sh -c {json.dumps(inner_work)}"
    container_token = uuid.uuid4().hex
    container_name = f"scholarchain-phase13-logging-{container_token}"
    cidfile = output / "container.cid"
    owner_label = "scholarchain.phase13.logging-probe"
    cmd = [
        docker, "--config", str(docker_config), "--host", docker_endpoint,
        "run", "--rm", "--cidfile", str(cidfile), "--name", container_name,
        "--label", f"{owner_label}=true", "--label", f"scholarchain.phase13.run={container_token}",
        "--stop-timeout", str(STOP_GRACE), "--pull=never", "--network=none", "--cpus=1",
        "--memory=512m", "--pids-limit=64", "--read-only", "--hostname", "localhost",
        "--tmpfs", "/tmp:rw,nosuid,nodev,exec,size=1g",
        "--mount", f"type=bind,source={archive_mount},target=/inputs/jdk.tar.gz,readonly",
        "--mount", f"type=bind,source={config_mount},target=/phase13/log4j2-local.properties,readonly",
        "--mount", f"type=bind,source={java_source.as_posix()},target=/phase13/ScholarChainSyntheticLoggingProbe.java,readonly",
        "--mount", f"type=volume,source={args.cache_volume},target=/cache,readonly",
        args.image, "/bin/sh", "-c", inner,
    ]
    (output / "command.json").write_text(json.dumps({"argv": cmd, "dockerContext": docker_context, "dockerEndpoint": docker_endpoint, "timeoutSeconds": TIMEOUT}, indent=2) + "\n", encoding="utf-8")
    print("STEP verify pinned offline image and cached Log4j artifacts", flush=True)
    started = time.monotonic()
    common.MAX_LOG = MAX_LOG // 2
    def cleanup_owned_container():
        cleanup = {"cidFile": str(cidfile), "containerName": container_name,
                   "ownerLabel": owner_label, "status": "NOT_CREATED"}
        if not cidfile.exists():
            return cleanup
        try:
            container_id = cidfile.read_text(encoding="ascii").strip()
        except (OSError, UnicodeError):
            cleanup["status"] = "CIDFILE_UNREADABLE"
            return cleanup
        if not re.fullmatch(r"[0-9a-f]{64}", container_id):
            cleanup["status"] = "CID_INVALID"
            return cleanup
        inspect = [docker, "--config", str(docker_config), "--host", docker_endpoint,
                   "inspect", "--format", "{{.Id}}|{{.Name}}|{{.Config.Image}}|{{index .Config.Labels \"" + owner_label + "\"}}|{{index .Config.Labels \"scholarchain.phase13.run\"}}", container_id]
        try:
            checked = subprocess.run(inspect, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE, timeout=10, check=False,
                                     env=common.child_env())
        except (OSError, subprocess.TimeoutExpired):
            cleanup["status"] = "INSPECT_FAILED"
            return cleanup
        if checked.returncode:
            error = checked.stderr.decode("utf-8", "replace")[:1024]
            cleanup["status"] = "ALREADY_REMOVED" if is_missing_container_error(error) else "INSPECT_FAILED"
            return cleanup
        fields = checked.stdout.decode("utf-8", "replace").strip().split("|", 4)
        if fields != [container_id, "/" + container_name, args.image, "true", container_token]:
            cleanup["status"] = "OWNERSHIP_MISMATCH"
            return cleanup
        cleanup["containerId"] = container_id
        for operation in ("stop", "rm"):
            argv = [docker, "--config", str(docker_config), "--host", docker_endpoint,
                    operation, "--time", str(STOP_GRACE), container_id] if operation == "stop" else [
                    docker, "--config", str(docker_config), "--host", docker_endpoint, operation, container_id]
            try:
                result = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                        stderr=subprocess.DEVNULL, timeout=STOP_GRACE + 5,
                                        check=False, env=common.child_env())
            except (OSError, subprocess.TimeoutExpired):
                cleanup["status"] = operation.upper() + "_FAILED"
                return cleanup
            if result.returncode and operation == "stop":
                # --rm may have removed this exact ID after it exited.
                check = subprocess.run(inspect, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, timeout=10, check=False,
                                       env=common.child_env())
                if check.returncode and is_missing_container_error(check.stderr):
                    cleanup["status"] = "ALREADY_REMOVED"
                    return cleanup
                if check.returncode:
                    cleanup["status"] = "INSPECT_FAILED"
                    return cleanup
            elif result.returncode:
                check = subprocess.run(inspect, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, timeout=10, check=False,
                                       env=common.child_env())
                if check.returncode and is_missing_container_error(check.stderr):
                    cleanup["status"] = "ALREADY_REMOVED"
                    return cleanup
                cleanup["status"] = "RM_FAILED"
                return cleanup
        cleanup["status"] = "REMOVED"
        return cleanup

    try:
        child = common.run(cmd, output, "logging-probe", timeout=TIMEOUT)
        stdout = (output / "logging-probe.stdout.log").read_bytes()
        stderr = (output / "logging-probe.stderr.log").read_bytes()
        status = child["exitCode"]
    except common.Failure as exc:
        stdout_path = output / "logging-probe.stdout.log"
        stderr_path = output / "logging-probe.stderr.log"
        stdout = stdout_path.read_bytes() if stdout_path.exists() else b""
        stderr = stderr_path.read_bytes() if stderr_path.exists() else str(exc).encode("utf-8")[:MAX_LOG]
        status = exc.raw_exit_status if exc.raw_exit_status is not None else exc.code
    except BaseException as exc:
        stdout_path = output / "logging-probe.stdout.log"
        stderr_path = output / "logging-probe.stderr.log"
        stdout = stdout_path.read_bytes() if stdout_path.exists() else b""
        stderr = stderr_path.read_bytes() if stderr_path.exists() else f"interrupted: {type(exc).__name__}".encode("ascii")
        status = 130
    cleanup = cleanup_owned_container()
    combined = stdout + b"\n" + stderr
    expected = {
        "suppressed": (b"PROBE_SPARK_INFO", b"PROBE_HADOOP_INFO",
                       b"PROBE_SLF4J_SPARK_INFO", b"PROBE_SLF4J_HADOOP_INFO"),
        "retained": (b"PROBE_SPARK_WARN", b"PROBE_SPARK_ERROR", b"PROBE_HADOOP_WARN", b"PROBE_APP_INFO",
                     b"PROBE_SLF4J_SPARK_WARN", b"PROBE_SLF4J_SPARK_ERROR",
                     b"PROBE_SLF4J_HADOOP_WARN", b"PROBE_SLF4J_APP_INFO",
                     b"PROBE_SLF4J_FACTORY=org.slf4j.simple.SimpleLoggerFactory"),
    }
    missing = [marker.decode() for marker in expected["retained"] if marker not in combined]
    unexpected = [marker.decode() for marker in expected["suppressed"] if marker in combined]
    passed = status == 0 and not missing and not unexpected
    jar_hashes = re.findall(rb"^PROBE_JAR_SHA256=([^:\r\n]+):([0-9a-f]{64})$", combined, re.MULTILINE)
    expected_jar_names = [
        f"slf4j-simple-{args.slf4j_version}.jar",
        f"slf4j-api-{args.slf4j_version}.jar",
        f"log4j-slf4j2-impl-{args.log4j_version}.jar",
        f"log4j-api-{args.log4j_version}.jar",
        f"log4j-core-{args.log4j_version}.jar",
    ]
    actual_jar_names = [name.decode("ascii") for name, _ in jar_hashes]
    if status == 0 and actual_jar_names != expected_jar_names:
        passed = False
    if cleanup["status"] not in {"ALREADY_REMOVED", "REMOVED", "NOT_CREATED"}:
        passed = False
    evidence.update({
        "result": "PASS" if passed else "FAIL",
        "exitStatus": status,
        "rawChildExitStatus": status,
        "cleanupOutcome": cleanup["status"],
        "durationSeconds": round(time.monotonic() - started, 3),
        "dockerContext": docker_context,
        "expectedRetainedMarkers": [x.decode() for x in expected["retained"]],
        "missingRetainedMarkers": missing,
        "expectedSuppressedMarkers": [x.decode() for x in expected["suppressed"]],
        "unexpectedSuppressedMarkers": unexpected,
        "runtimeJarSha256": {name.decode("ascii"): value.decode("ascii") for name, value in jar_hashes},
        "runtimeJarOrder": actual_jar_names,
        "expectedRuntimeJarOrder": expected_jar_names,
        "stdoutBytes": len(stdout),
        "stderrBytes": len(stderr),
        "stdoutSha256": hashlib.sha256(stdout).hexdigest(),
        "stderrSha256": hashlib.sha256(stderr).hexdigest(),
        "containerCleanup": cleanup,
    })
    (output / "probe.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    if not passed:
        return fail(f"logging behavior probe failed; inspect bounded receipts in {output}", status or 1)
    print("PASS synthetic logging category behavior; no application workload ran", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
