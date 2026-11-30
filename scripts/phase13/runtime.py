"""Bounded local validation and lazy command-module exports."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import stat
import time
from contextlib import contextmanager

from . import common

ROOT = common.ROOT
FIXTURE_BASE = "scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf"
LOCAL_SBT_COMMAND_SECONDS = 3600
LOCAL_SBT_CONTAINER_CLEANUP_SECONDS = 120
LOCAL_OPERATION_CLEANUP_SECONDS = 120
LOCAL_OPERATION_DEADLINE = None


@contextmanager
def _operation_deadline():
    """Bound all preflight, build and packaging children by one monotonic clock."""
    global LOCAL_OPERATION_DEADLINE
    if LOCAL_OPERATION_DEADLINE is not None:
        common.fail("nested local qualification deadline")
    original_run = common.run
    deadline = time.monotonic() + LOCAL_SBT_COMMAND_SECONDS
    LOCAL_OPERATION_DEADLINE = deadline

    def bounded_run(argv, out_dir, name, timeout=900, **kwargs):
        remaining = deadline - time.monotonic() - LOCAL_OPERATION_CLEANUP_SECONDS
        if remaining <= 0:
            common.fail("local qualification deadline exhausted before child launch", 4)
        kwargs["timeout"] = min(timeout, remaining)
        return original_run(argv, out_dir, name, **kwargs)

    common.run = bounded_run
    try:
        yield deadline
    finally:
        common.run = original_run
        LOCAL_OPERATION_DEADLINE = None
EXPECTED_FIXTURE_BASE_IMAGE_ID = "sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf"


def _output(args, env_name):
    value = args.output or os.environ.get(env_name)
    if not value:
        common.fail(f"--output or {env_name} must name a new absolute path")
    return common.new_output(Path(value))


def _source(args):
    return common.source_info(getattr(args, "candidate_manifest", None))


def _sbt(args, out, tasks, timeout=3600, extra_env=None):
    if LOCAL_OPERATION_DEADLINE is not None:
        remaining = LOCAL_OPERATION_DEADLINE - time.monotonic() - LOCAL_OPERATION_CLEANUP_SECONDS
        if remaining <= 0:
            common.fail("local qualification deadline exhausted before sbt launch", 4)
        timeout = min(timeout, remaining)
    mode = os.environ.get("PHASE13_SBT_MODE", "installed")
    if mode == "cached-docker":
        if LOCAL_OPERATION_DEADLINE is not None:
            extra_env = dict(extra_env or {})
            remaining = LOCAL_OPERATION_DEADLINE - time.monotonic() - LOCAL_OPERATION_CLEANUP_SECONDS
            if remaining <= 0:
                common.fail("local qualification deadline exhausted before cached sbt launch", 4)
            extra_env["PHASE13_LOCAL_SBT_REMAINING_SECONDS"] = str(max(1, int(remaining)))
        command = [sys.executable, str(ROOT / "scripts/phase13/local-sbt.py"), *tasks]
    elif mode == "installed":
        exe = shutil.which("sbt")
        if not exe:
            common.fail("sbt missing; prerequisites: installed sbt, or explicitly set PHASE13_SBT_MODE=cached-docker plus accepted cached inputs", 3)
        command = [exe, *tasks]
    else:
        common.fail("PHASE13_SBT_MODE must be installed or cached-docker")
    label = "sbt-" + re.sub(r"[^a-z0-9]+", "-", "-".join(tasks).lower()).strip("-")
    if timeout > LOCAL_SBT_COMMAND_SECONDS:
        common.fail("local sbt command budget exceeds the authorized one-hour bound")
    return common.run(command, out, label,
                      timeout=timeout if mode == "cached-docker" else timeout,
                      env=extra_env)


def _write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


PRODUCTION_ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
PRODUCTION_MAIN = "edu.uic.scholarchain.services.ProductionServiceMain"
PRODUCTION_DOCKER_DIRECTORY_ROOTS = ("classes", "lib", "model", "bin")
MAX_PRODUCTION_COPY_FILES = 50_000
MAX_PRODUCTION_COPY_BYTES = 512 * 1024 * 1024


def _verify_docker_copy_closure(root: Path, manifest_paths: set[str]) -> None:
    """Require every file and directory copied wholesale by Docker to be manifest-bound."""
    expected_files = {relative for relative in manifest_paths
                      if relative.split("/", 1)[0] in PRODUCTION_DOCKER_DIRECTORY_ROOTS}
    expected_dirs = set(PRODUCTION_DOCKER_DIRECTORY_ROOTS)
    for relative in expected_files:
        parts = relative.split("/")
        expected_dirs.update("/".join(parts[:index]) for index in range(1, len(parts)))

    actual_files: set[str] = set()
    actual_dirs: set[str] = set()
    total_bytes = 0
    entry_count = 0

    def walk_error(exc):
        common.fail(f"production Docker-copy stage cannot be enumerated: {type(exc).__name__}", 3)

    for name in PRODUCTION_DOCKER_DIRECTORY_ROOTS:
        base = root / name
        common._safe_path(base, must_exist=True)
        try:
            base_stat = base.lstat()
        except OSError as exc:
            common.fail(f"production Docker-copy stage root is unavailable: {name} ({type(exc).__name__})", 3)
        if not stat.S_ISDIR(base_stat.st_mode):
            common.fail(f"production Docker-copy stage root is not a regular directory: {name}", 3)
        for current, dirs, files in os.walk(base, topdown=True, followlinks=False, onerror=walk_error):
            current_path = Path(current)
            common._safe_path(current_path, must_exist=True)
            relative_current = current_path.relative_to(root).as_posix()
            actual_dirs.add(relative_current)
            for child in dirs:
                path = current_path / child
                common._safe_path(path, must_exist=True)
                try:
                    mode = path.lstat().st_mode
                except OSError as exc:
                    common.fail(f"production Docker-copy directory is unavailable ({type(exc).__name__})", 3)
                if not stat.S_ISDIR(mode):
                    common.fail("production Docker-copy stage contains a symlink or non-directory entry", 3)
                actual_dirs.add(path.relative_to(root).as_posix())
                entry_count += 1
            for child in files:
                path = current_path / child
                common._safe_path(path, must_exist=True)
                try:
                    file_stat = path.lstat()
                except OSError as exc:
                    common.fail(f"production Docker-copy file is unavailable ({type(exc).__name__})", 3)
                if not stat.S_ISREG(file_stat.st_mode):
                    common.fail("production Docker-copy stage contains a symlink or non-regular file", 3)
                relative = path.relative_to(root).as_posix()
                actual_files.add(relative)
                total_bytes += file_stat.st_size
                entry_count += 1
                if (entry_count > 2 * MAX_PRODUCTION_COPY_FILES
                        or len(actual_files) > MAX_PRODUCTION_COPY_FILES
                        or total_bytes > MAX_PRODUCTION_COPY_BYTES):
                    common.fail("production Docker-copy stage exceeds its file or aggregate-byte bound", 3)

    if actual_files != expected_files or actual_dirs != expected_dirs:
        common.fail("production Docker-copy stage has missing or unmanifested files/directories", 3)


def _verify_production_runtime_stage():
    root = common._safe_path(ROOT / "target/phase13-production", must_exist=True)
    if not root.is_dir() or root.is_symlink():
        common.fail("production runtime stage is not a regular directory", 3)
    roles_path = common._safe_path(root / "production-roles.txt", must_exist=True)
    main_path = common._safe_path(root / "production-main.txt", must_exist=True)
    manifest_path = common._safe_path(root / "production-manifest.txt", must_exist=True)
    roles = tuple(roles_path.read_text(encoding="utf-8").splitlines())
    main = main_path.read_text(encoding="utf-8").strip()
    if roles != PRODUCTION_ROLES or main != PRODUCTION_MAIN:
        common.fail("production runtime does not bind the exact seven roles and main", 3)
    manifest_raw = manifest_path.read_bytes()
    if len(manifest_raw) > 8 * 1024 * 1024:
        common.fail("production runtime manifest exceeds its byte bound", 3)
    lines = manifest_raw.decode("utf-8", errors="strict").splitlines()
    if len(lines) < 5 or not lines[0] == "kind=production-service-runtime" or not lines[1] == "main=" + PRODUCTION_MAIN or not lines[2] == "roles=" + ",".join(PRODUCTION_ROLES):
        common.fail("production runtime manifest identity header mismatch", 3)
    identity_line = lines[3]
    match = re.fullmatch(r"identity-sha256=([0-9a-f]{64})", identity_line)
    if not match:
        common.fail("production runtime manifest identity digest is malformed", 3)
    rows = []
    total = 0
    seen = set()
    for line in lines[4:]:
        parts = line.rsplit(" ", 1)
        if len(parts) != 2 or not re.fullmatch(r"[0-9a-f]{64}", parts[1]):
            common.fail("production runtime manifest file row is malformed", 3)
        relative, expected = parts
        if (relative in seen or relative.startswith("/") or "\\" in relative
                or any(part in {"", ".", ".."} for part in relative.split("/"))):
            common.fail("production runtime manifest contains unsafe or duplicate paths", 3)
        seen.add(relative)
        path = common._safe_path(root / Path(*relative.split("/")), must_exist=True)
        if not path.is_file():
            common.fail("production runtime manifest entry is not a regular file", 3)
        size = path.stat().st_size
        total += size
        if len(rows) >= 50000 or total > 512 * 1024 * 1024:
            common.fail("production runtime exceeds its file or aggregate-byte bound", 3)
        actual = common.file_hash(path)
        if actual != expected:
            common.fail("production runtime file differs from its manifest digest", 3)
        rows.append((relative, expected))
    material = "\n".join(f"{relative} {digest}" for relative, digest in rows)
    if hashlib.sha256(material.encode("utf-8")).hexdigest() != match.group(1):
        common.fail("production runtime manifest aggregate identity mismatch", 3)
    classpath_path = common._safe_path(root / "classpath.txt", must_exist=True)
    classpath = classpath_path.read_text(encoding="utf-8").strip()
    entries = classpath.split(":") if classpath else []
    main_class = "edu/uic/scholarchain/services/ProductionServiceMain.class"
    factory_class = "edu/uic/scholarchain/services/ProductionServiceRuntimeFactory.class"
    main_found = factory_found = False
    for entry in entries:
        if not entry or entry.startswith("/") or ".." in Path(entry).parts:
            common.fail("production classpath contains an unsafe entry", 3)
        if entry.startswith("classes/"):
            class_root = common._safe_path(root / Path(*entry.split("/")), must_exist=True)
            main_found |= (class_root / main_class).is_file()
            factory_found |= (class_root / factory_class).is_file()
    if not main_found or not factory_found:
        common.fail("production runtime is missing compiled main or composition factory classes", 3)
    _verify_docker_copy_closure(root, seen)
    return {"root": root, "manifestPath": manifest_path,
            "manifestSha256": hashlib.sha256(manifest_raw).hexdigest(),
            "fileCount": len(rows), "totalBytes": total, "roles": list(PRODUCTION_ROLES),
            "main": PRODUCTION_MAIN}


def _production_base_reference():
    dockerfile = common._safe_path(ROOT / "Dockerfile", must_exist=True)
    source = dockerfile.read_text(encoding="utf-8")
    matches = re.findall(r"(?m)^ARG LOCAL_PRODUCTION_BASE=(\S+)\s*$", source)
    if len(matches) != 1 or "@sha256:" not in matches[0]:
        common.fail("Dockerfile must declare exactly one immutable LOCAL_PRODUCTION_BASE", 3)
    return matches[0]


def _write_production_application_binding(args, source, stage):
    """Bind the image's Main to the selected source and verified runtime manifest."""
    source_now = _source(args)
    if source_now != source:
        common.fail("source identity changed before production application binding")
    manifest_path = common._safe_path(stage["manifestPath"], must_exist=True)
    manifest_stat = manifest_path.stat()
    if manifest_stat.st_size > 8 * 1024 * 1024:
        common.fail("production runtime manifest exceeds its binding byte bound", 3)
    raw = manifest_path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if (len(raw) != manifest_stat.st_size or digest != stage["manifestSha256"]
            or common.file_hash(manifest_path) != digest):
        common.fail("production runtime manifest changed while binding application identity", 3)
    payload = {"schema": "scholarchain.phase13.application-binding.v1",
               "sourceCommit": source["sourceCommit"],
               "candidateContentSha256": source["candidateContentSha256"],
               "sourceKind": source["sourceKind"],
               "productionRuntimeManifestSha256": digest}
    encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    if len(encoded) > 4096:
        common.fail("production application binding exceeds its fixed byte bound", 3)
    target = common._safe_path(stage["root"] / "application-binding.json", must_exist=False)
    fd, temporary_name = tempfile.mkstemp(prefix=".application-binding-", suffix=".tmp", dir=target.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        common._safe_path(temporary, must_exist=True)
        os.replace(temporary, target)
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
    target = common._safe_path(target, must_exist=True)
    reread = common.read_json(target, max_bytes=4096)
    if reread != payload or target.read_bytes() != encoded:
        common.fail("production application binding changed during atomic write", 3)
    if _source(args) != source:
        common.fail("source identity changed after production application binding")
    return {"path": "target/phase13-production/application-binding.json",
            "bytes": len(encoded), "sha256": hashlib.sha256(encoded).hexdigest(), **payload}


def _package_production(args, out, source):
    from .production_runtime import inspect_cpu_runtime
    cpu = inspect_cpu_runtime()
    if cpu["status"] != "READY":
        refusal = {"kind": "phase13-production-package", **source,
                   "status": cpu["status"], "reason": cpu.get("reason"),
                   "missing": cpu.get("missing", []),
                   "requiredCpuRuntimeContract": "scripts/phase13/production-python-runtime-contract.json",
                   "productionRoles": list(PRODUCTION_ROLES), "imageBuilt": False, "pushed": False, "cloud": False}
        _write_json(out / "production-deferred.json", refusal)
        common.fail("production package deferred/refused: pinned local Linux CPU runtime prerequisites are not ready", 3)
    try:
        _sbt(args, out, ["phase4HadoopBundle", "phase6Bundle",
                         "phase13ProductionContractRuntime"], timeout=3600)
        application_artifacts = []
        for relative in ("target/phase4-jobs/hadoop-bundle.jar",
                         "target/phase6-bundle/spark-bundle.jar"):
            artifact = common._safe_path(ROOT / relative, must_exist=True)
            if not artifact.is_file() or artifact.stat().st_size <= 0:
                common.fail(f"required production package artifact is missing or empty: {relative}", 3)
            application_artifacts.append({"path": relative, "bytes": artifact.stat().st_size,
                                          "sha256": common.file_hash(artifact),
                                          "sourceCommit": source["sourceCommit"],
                                          "candidateContentSha256": source["candidateContentSha256"]})
        stage = _verify_production_runtime_stage()
        application_binding = _write_production_application_binding(args, source, stage)
        from .production_runtime import inspect_production_contract_test_stage
        contract_test_binding = inspect_production_contract_test_stage(source, stage["manifestSha256"])
        cpu_after = inspect_cpu_runtime()
        if cpu_after["status"] != "READY" or cpu_after["manifestSha256"] != cpu["manifestSha256"]:
            common.fail("production runtime task changed or removed the staged CPU runtime prerequisite", 3)
    except Exception as exc:
        _write_json(out / "production-refused.json", {"kind": "phase13-production-package", **source,
                    "status": "REFUSED_RUNTIME_BUILD", "errorType": type(exc).__name__,
                    "reason": str(exc), "cpuRuntime": cpu, "imageBuilt": False, "pushed": False, "cloud": False})
        raise
    if _source(args) != source:
        common.fail("source identity changed during production runtime staging")
    affected = ("DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "DOCKER_AUTH_CONFIG", "DOCKER_DEFAULT_PLATFORM")
    present = [name for name in affected if name in os.environ]
    if present:
        common.fail("production Docker packaging refuses ambient CLI-affecting settings: " + ", ".join(present), 3)
    docker, docker_context, docker_endpoint = common.local_docker(return_context=True)
    docker_config_dir = out / "production-docker-cli-config"
    docker_config_dir.mkdir()
    docker_config = docker_config_dir / "config.json"
    config_bytes = b'{"auths":{}}\n'
    docker_config.write_bytes(config_bytes)
    docker_prefix = [docker, "--config", str(docker_config_dir), "--host", docker_endpoint]
    base_reference = _production_base_reference()
    common.run([*docker_prefix, "image", "inspect", base_reference,
                "--format", "{{.Id}}|{{json .RepoDigests}}"], out, "production-base-inspect", timeout=30)
    base_fields = (out / "production-base-inspect.stdout.log").read_text(encoding="utf-8").strip().split("|", 1)
    if len(base_fields) != 2 or not re.fullmatch(r"sha256:[0-9a-f]{64}", base_fields[0]):
        common.fail("pinned production base is not present as a verified local image", 3)
    try:
        base_digests = json.loads(base_fields[1])
    except json.JSONDecodeError:
        common.fail("production base image digest list is malformed", 3)
    expected_digest = base_reference.rsplit("@", 1)[1]
    if not isinstance(base_digests, list) or not any(str(value).endswith("@" + expected_digest) for value in base_digests):
        common.fail("cached production base does not prove the Dockerfile's pinned digest", 3)
    common.run([*docker_prefix, "buildx", "inspect", "default"], out, "production-buildx-inspect", timeout=30)
    builder_text = (out / "production-buildx-inspect.stdout.log").read_text(encoding="utf-8")
    driver = re.search(r"(?m)^Driver:\s*(\S+)\s*$", builder_text)
    nodes = re.search(r"(?m)^Nodes:\s*$", builder_text)
    endpoints = re.findall(r"(?m)^\s*Endpoint:\s*(\S+)\s*$", builder_text[nodes.end():] if nodes else "")
    if driver is None or driver.group(1) != "docker" or not endpoints or any(x not in {"default", docker_endpoint} for x in endpoints):
        common.fail("production packaging requires the verified local Docker Buildx driver", 3)
    roles = ",".join(PRODUCTION_ROLES)
    labels = {"org.opencontainers.image.revision": source["sourceCommit"],
              "io.scholarchain.candidate-content-sha256": source["candidateContentSha256"],
              "io.scholarchain.source-kind": source["sourceKind"],
              "io.scholarchain.runtime-kind": "production-role-candidate",
              "io.scholarchain.production.roles": roles,
              "io.scholarchain.cpu-runtime-manifest-sha256": cpu["manifestSha256"]}
    label_args = [item for key, value in labels.items() for item in ("--label", f"{key}={value}")]
    tag = "scholarchain:phase13-production-" + source["sourceCommit"][:12] + "-" + source["candidateContentSha256"][:12]
    stage_before_build = _verify_production_runtime_stage()
    if stage_before_build["manifestSha256"] != stage["manifestSha256"]:
        common.fail("production runtime stage manifest changed before Docker build", 3)
    common.run([*docker_prefix, "buildx", "build", "--builder", "default", "--load",
                "--target", "production-base", "--pull=false", "--network=none", "--platform", "linux/amd64",
                "--build-arg", "LOCAL_PRODUCTION_BASE=" + base_reference,
                *label_args, "--tag", tag, "."], out, "docker-build-production-role-candidate", timeout=900)
    inspect = "{{.Id}}|{{json .RepoDigests}}|{{json .Config.Labels}}"
    common.run([*docker_prefix, "image", "inspect", "--format", inspect, tag], out,
               "production-image-identity", timeout=30)
    fields = (out / "production-image-identity.stdout.log").read_text(encoding="utf-8").strip().split("|", 2)
    if len(fields) != 3 or not re.fullmatch(r"sha256:[0-9a-f]{64}", fields[0]):
        common.fail("production image identity output is malformed", 3)
    try:
        repo_digests, actual_labels = json.loads(fields[1]), json.loads(fields[2])
    except json.JSONDecodeError:
        common.fail("production image digest or label output is malformed", 3)
    if not isinstance(repo_digests, list) or not isinstance(actual_labels, dict) or any(actual_labels.get(k) != v for k, v in labels.items()):
        common.fail("production image labels do not bind source, candidate and seven roles", 3)
    from .production_runtime import inspect_production_contract_test_stage
    if inspect_production_contract_test_stage(source, stage["manifestSha256"]) != contract_test_binding:
        common.fail("production contract-test stage changed during image packaging", 3)
    if _source(args) != source:
        common.fail("source identity changed during production image packaging")
    _write_json(out / "production-manifest.json", {
        "kind": "phase13-local-production-role-package", **source,
        "status": "BUILT_LOCAL_PRODUCTION_ROLE_CANDIDATE_ONLY", "roles": list(PRODUCTION_ROLES),
        "applicationArtifacts": application_artifacts,
        "applicationBinding": application_binding,
        "contractTestRuntime": contract_test_binding,
        "runtimeStage": {"manifestSha256": stage["manifestSha256"], "fileCount": stage["fileCount"],
                         "totalBytes": stage["totalBytes"], "roles": stage["roles"], "main": stage["main"]},
        "cpuRuntime": cpu, "productionBase": {"reference": base_reference, "imageId": base_fields[0],
                          "repoDigests": base_digests, "pinnedDigest": expected_digest},
        "productionImage": {"tag": tag, "imageId": fields[0], "repoDigests": repo_digests,
                            "labels": labels, "dockerContext": docker_context, "dockerEndpoint": docker_endpoint,
                            "buildNetwork": "none", "pushed": False},
        "smoke": "not_run", "cloud": False})
    print(f"RESULT local production-role candidate built; evidence={out / 'production-manifest.json'}")


def _configuration_json_files():
    files = set()
    excluded_parts = {"history", "runtime", "generated", "target", ".cache", "__pycache__"}

    def add(path):
        common._safe_path(path, must_exist=True)
        if path.is_symlink() or not path.is_file():
            common.fail(f"JSON configuration is not a regular file: {path.relative_to(ROOT)}")
        files.add(path.resolve())

    for path in ROOT.glob("*.json"):
        add(path)

    for root_name in (".claude", "config", "prompts", "modules"):
        base = ROOT / root_name
        if not base.exists():
            continue
        common._safe_path(base, must_exist=True)
        for path in base.rglob("*.json"):
            relative = path.relative_to(base)
            if any(part.lower() in excluded_parts for part in relative.parts[:-1]):
                continue
            if root_name == "modules" and "src" not in relative.parts:
                continue
            if root_name == "modules" and "resources" not in relative.parts:
                continue
            add(path)

    for root_name in ("experiments", "datasets"):
        base = ROOT / root_name
        if not base.exists():
            continue
        common._safe_path(base, must_exist=True)
        for path in base.rglob("*.json"):
            relative = path.relative_to(base)
            parts = {part.lower() for part in relative.parts[:-1]}
            stem = path.stem.lower()
            if parts & {"reports", "raw", "target", ".cache", "__pycache__"}:
                continue
            if any(token in stem for token in ("config", "manifest", "schema")):
                add(path)

    explicit = (
        "experiments/phase13/experiment-manifest.template.json",
        "experiments/phase13/fixture-input.json",
        "tests/phase13/fixtures/synthetic-plan.json",
    )
    for relative in explicit:
        path = ROOT / relative
        if path.exists():
            add(path)

    for root_name in ("datasets/manifests", "datasets/schemas"):
        base = ROOT / root_name
        if not base.exists():
            continue
        common._safe_path(base, must_exist=True)
        for path in base.rglob("*.json"):
            add(path)

    yield from sorted(files, key=lambda path: path.relative_to(ROOT).as_posix())


def check(args):
  with _operation_deadline():
    return _check_with_deadline(args)


def _check_with_deadline(args):
    out = _output(args, "PHASE13_CHECK_DIR")
    out.mkdir(parents=True)
    source = _source(args)
    bash = os.environ.get("PHASE13_BASH") or shutil.which("bash")
    if not bash or not Path(bash).is_absolute():
        common.fail("PHASE13_BASH must name absolute Git Bash on Windows, or bash must be on PATH", 3)
    records = []
    try:
        records.append(common.run([bash, ".claude/hooks/validate-agent-files.sh"], out, "agent-files", timeout=180))
        for path in sorted(_configuration_json_files()):
            try:
                common.read_json(path, max_bytes=8 * 1024 * 1024)
            except common.Failure as exc:
                common.fail(f"invalid JSON {path.relative_to(ROOT)}: {exc}")
        records.append({"gate": "json", "status": "PASS"})
        hook_names = set()
        for path in sorted((ROOT / ".claude/hooks").rglob("*.sh")):
            rel = path.relative_to(ROOT).as_posix()
            name = "hook-syntax-" + hashlib.sha256(rel.encode()).hexdigest()[:16]
            if name in hook_names:
                common.fail("hook log name collision")
            hook_names.add(name)
            records.append(common.run([bash, "-n", str(path)], out, name, timeout=30))
        records.append({"gate": "hook-shell-syntax", "status": "PASS"})
        for path in sorted((ROOT / "scripts").rglob("*.sh")):
            records.append(common.run([bash, "-n", str(path)], out,
                                      "shell-" + hashlib.sha256(path.relative_to(ROOT).as_posix().encode()).hexdigest()[:16], timeout=30))
        records.append({"gate": "shell-syntax", "status": "PASS"})
        tf, cache, workspace = (os.environ.get(x) for x in ("PHASE13_TERRAFORM", "PHASE13_TF_PROVIDER_CACHE", "PHASE13_TF_WORKSPACE"))
        if not all((tf, cache, workspace)):
            common.fail("Terraform offline gate requires PHASE13_TERRAFORM, PHASE13_TF_PROVIDER_CACHE and new absolute PHASE13_TF_WORKSPACE")
        records.append(common.run([sys.executable, "-B", "scripts/phase12/offline-checks.py", "--terraform", tf,
                                   "--bash", bash, "--provider-cache", cache, "--workspace", workspace,
                                   "--max-log-bytes", str(common.MAX_LOG)],
                                  out, "terraform-offline", timeout=1800))
        records.append({"gate": "cross-module-python-tests", "status": "BEGIN"})
        records.append(common.run([sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests/phase13", "-p", "test_*.py", "-v"],
                                  out, "phase13-python-tests", timeout=300))
        check_env = {}
        if getattr(args, "candidate_manifest", None) is not None:
            check_env["PHASE13_CANDIDATE_MANIFEST"] = str(Path(args.candidate_manifest).resolve())
        records.append(_sbt(args, out, ["check"], timeout=3600, extra_env=check_env))
        if _source(args) != source:
            common.fail("source identity changed during check")
        _write_json(out / "receipt.json", {"kind": "phase13-local-check", **source, "sbtCheck": "PASS",
                   "sbtCheckCoverage": ["Scala/sbt formatting", "module compilation and tests", "contracts", "dataset/schema validation"],
                   "gates": records, "cloud": False})
        print(f"RESULT check PASS receipt={out / 'receipt.json'}")
    except Exception as exc:
        _write_json(out / "receipt.json", {"kind": "phase13-local-check", **source, "status": "FAIL",
                   "completedGates": records, "errorType": type(exc).__name__, "error": str(exc), "cloud": False})
        raise


def package(args):
  with _operation_deadline():
    return _package_with_deadline(args)


def _package_with_deadline(args):
    out = _output(args, "PHASE13_PACKAGE_DIR")
    source = _source(args)
    out.mkdir(parents=True)
    if getattr(args, "production", False):
        _package_production(args, out, source)
        return
    _sbt(args, out, ["phase4HadoopBundle", "phase6Bundle", "phase13ServiceRuntime"])
    artifacts = [ROOT / "target/phase4-jobs/hadoop-bundle.jar", ROOT / "target/phase6-bundle/spark-bundle.jar"]
    rows = []
    for path in artifacts:
        if not path.is_file() or path.stat().st_size == 0:
            common.fail(f"required package artifact missing or empty: {path.relative_to(ROOT)}")
        rows.append({"path": path.relative_to(ROOT).as_posix(), "bytes": path.stat().st_size,
                     "sha256": common.file_hash(path), "kind": "local-application-bundle"})
    runtime_manifest = ROOT / "target/phase13-service/manifest.txt"
    if not runtime_manifest.is_file():
        common.fail("phase13ServiceRuntime did not produce target/phase13-service/manifest.txt")
    affected_docker_environment = ("DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "DOCKER_AUTH_CONFIG",
                                   "DOCKER_DEFAULT_PLATFORM")
    present = [name for name in affected_docker_environment if name in os.environ]
    if present:
        common.fail("Docker packaging refuses ambient settings that can affect CLI behavior: " +
                    ", ".join(present), 3)
    docker, docker_context, docker_endpoint = common.local_docker(return_context=True)
    docker_config_dir = out / "docker-cli-config"
    docker_config_dir.mkdir()
    docker_config = docker_config_dir / "config.json"
    docker_config_bytes = b'{"auths":{}}\n'
    docker_config.write_bytes(docker_config_bytes)
    docker_config_sha256 = hashlib.sha256(docker_config_bytes).hexdigest()
    docker_prefix = [docker, "--config", str(docker_config_dir), "--host", docker_endpoint]
    labels = {"org.opencontainers.image.revision": source["sourceCommit"],
              "io.scholarchain.candidate-content-sha256": source["candidateContentSha256"],
              "io.scholarchain.source-kind": source["sourceKind"],
              "io.scholarchain.runtime-kind": "local-fixture"}
    label_args = [item for key, value in labels.items() for item in ("--label", f"{key}={value}")]
    base_inspect_format = "{{.Id}}|{{json .RepoDigests}}"
    common.run([*docker_prefix, "image", "inspect", FIXTURE_BASE,
                "--format", base_inspect_format], out, "fixture-base-inspect", timeout=30)
    base_fields = (out / "fixture-base-inspect.stdout.log").read_text(encoding="utf-8").strip().split("|", 1)
    if len(base_fields) != 2 or not re.fullmatch(r"sha256:[0-9a-f]{64}", base_fields[0]):
        common.fail("cached fixture base inspection did not return a valid local image ID")
    actual_base_id = base_fields[0]
    if actual_base_id != EXPECTED_FIXTURE_BASE_IMAGE_ID:
        common.fail("cached fixture base reference resolved to an unexpected local image ID", 3)
    try:
        base_repo_digests = json.loads(base_fields[1])
    except json.JSONDecodeError:
        common.fail("cached fixture base RepoDigests field was malformed")
    if not isinstance(base_repo_digests, list):
        common.fail("cached fixture base RepoDigests field was not a list")

    # BuildKit treats a RepoDigest-shaped reference as a registry reference. Give
    # the verified cached image a deterministic local tag instead, pinned by ID.
    local_base_alias = "scholarchain-phase13-fixture-base:sha256-" + actual_base_id.removeprefix("sha256:")
    alias_created = False
    alias_inspect = [*docker_prefix, "image", "inspect", "--format", "{{.Id}}", local_base_alias]
    try:
        common.run(alias_inspect, out, "fixture-base-alias-inspect-before", timeout=30)
        existing_alias_id = (out / "fixture-base-alias-inspect-before.stdout.log").read_text(encoding="utf-8").strip()
        if existing_alias_id != actual_base_id:
            common.fail("deterministic local fixture base alias already exists with a different image ID")
    except common.Failure as exc:
        if exc.code != 1:
            raise
        error_log = out / "fixture-base-alias-inspect-before.stderr.log"
        error_text = error_log.read_text(encoding="utf-8", errors="replace") if error_log.is_file() else ""
        if not re.search(r"(?i)(?:no such (?:image|object)|image .* not found)", error_text):
            raise
        common.run([*docker_prefix, "image", "tag", actual_base_id, local_base_alias],
                   out, "fixture-base-alias-create", timeout=30)
        alias_created = True
    common.run([*docker_prefix, "image", "inspect", "--format", "{{.Id}}", local_base_alias],
               out, "fixture-base-alias-identity-before", timeout=30)
    alias_id_before = (out / "fixture-base-alias-identity-before.stdout.log").read_text(encoding="utf-8").strip()
    if alias_id_before != actual_base_id:
        common.fail("local fixture base alias does not resolve to the verified cached image ID")
    common.run([*docker_prefix, "buildx", "inspect", "default"],
               out, "local-buildx-builder-inspect", timeout=30)
    try:
        builder_output = (out / "local-buildx-builder-inspect.stdout.log").read_text(encoding="utf-8")
    except OSError:
        common.fail("selected local Buildx builder inspection could not be read")
    driver = re.search(r"(?m)^Driver:\s*(\S+)\s*$", builder_output)
    nodes_heading = re.search(r"(?m)^Nodes:\s*$", builder_output)
    node_output = builder_output[nodes_heading.end():] if nodes_heading else ""
    endpoints = re.findall(r"(?m)^\s*Endpoint:\s*(\S+)\s*$", node_output)
    if (driver is None or driver.group(1) != "docker" or not endpoints
            or any(endpoint not in {"default", docker_endpoint} for endpoint in endpoints)):
        common.fail("existing default Buildx builder must use the Docker driver and only the verified local endpoint", 3)
    tag = "scholarchain:phase13-fixture-" + source["sourceCommit"][:12] + "-" + source["candidateContentSha256"][:12]
    common.run([*docker_prefix, "buildx", "build", "--builder", "default",
                "--load", "--target", "local-fixture", "--pull=false", "--network=none",
                "--platform", "linux/amd64", "--build-arg", "LOCAL_FIXTURE_BASE=" + local_base_alias,
                *label_args, "--tag", tag, "."],
               out, "docker-build-local-fixture", timeout=600)
    common.run([*docker_prefix, "image", "inspect", "--format", "{{.Id}}", local_base_alias],
               out, "fixture-base-alias-identity-after", timeout=30)
    alias_id_after = (out / "fixture-base-alias-identity-after.stdout.log").read_text(encoding="utf-8").strip()
    if alias_id_after != actual_base_id:
        common.fail("local fixture base alias identity changed during packaging")
    inspect_format = "{{.Id}}|{{json .RepoDigests}}|{{json .Config.Labels}}"
    common.run([*docker_prefix, "image", "inspect", "--format", inspect_format, tag],
               out, "fixture-image-identity", timeout=30)
    fields = (out / "fixture-image-identity.stdout.log").read_text(encoding="utf-8").strip().split("|", 2)
    if len(fields) != 3 or not re.fullmatch(r"sha256:[0-9a-f]{64}", fields[0]):
        common.fail("Docker did not return bounded image ID/digest/label fields")
    try:
        digests, actual_labels = json.loads(fields[1]), json.loads(fields[2])
    except json.JSONDecodeError:
        common.fail("Docker image digest/labels inspection was malformed")
    if not isinstance(digests, list) or not isinstance(actual_labels, dict) or any(actual_labels.get(k) != v for k, v in labels.items()):
        common.fail("built fixture image labels do not bind this source and candidate")
    after = _source(args)
    if after != source:
        common.fail("source identity changed during packaging")
    _write_json(out / "manifest.json", {"kind": "phase13-local-package", **source, "artifacts": rows,
        "serviceRuntimeManifestSha256": common.file_hash(runtime_manifest),
        "serviceImage": {"status": "BUILT_LOCAL_FIXTURE_ONLY", "tag": tag, "imageId": fields[0],
                         "repoDigests": digests, "labels": labels,
                         "expectedBaseReference": FIXTURE_BASE,
                         "actualBaseImageId": actual_base_id,
                         "baseRepoDigests": base_repo_digests,
                         "localBaseAlias": local_base_alias,
                         "localBaseAliasCreated": alias_created,
                         "baseAliasImageIdBeforeBuild": alias_id_before,
                         "baseAliasImageIdAfterBuild": alias_id_after,
                         "builderName": "default", "builderDriver": "docker",
                         "dockerContext": docker_context, "dockerEndpoint": docker_endpoint,
                         "isolatedDockerConfigSha256": docker_config_sha256, "pushed": False},
        "productionRoles": "unavailable", "cloud": False})
    print(f"RESULT local fixture packages built; evidence={out / 'manifest.json'}")


def smoke(args):
    from .smoke import smoke as implementation
    return implementation(args)


def pipeline(args):
    from .pipeline import pipeline as implementation
    return implementation(args)


from .smoke import smoke, _direct_smoke
from .pipeline import pipeline
