#!/usr/bin/env python3
"""Run selected Phase 12 checks without initializing Terraform or contacting AWS."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
TF_SOURCE = ROOT / "infra" / "terraform" / "phase12-local-20261118"
TF_SOURCE_RELATIVE = Path("infra/terraform/phase12-local-20261118")
TEST_SOURCE = ROOT / "tests" / "phase12"
SCRIPT_SOURCE = HERE
POLICY_TEST_DIR = "terraform_policy_branches"
POLICY_TEST_NAME = "terraform_policy_branches.tftest.hcl"
POLICY_FIXTURE_NAME = "verification-base.json"
POLICY_FIXTURE_LIMIT = 65536
BOOTSTRAP_RELATIVE = Path("scripts/phase14/private_loader_bootstrap.py")
BOOTSTRAP_LIMIT = 65536
LOCAL_MODULES = {
    "runtime_secret_metadata": "./modules/secret-metadata",
    "runtime_secret_bootstrap_iam": "./modules/secret-bootstrap-iam",
}
AWS_ENV = re.compile(r"^(AWS_|AMAZON_|TF_CLI_ARGS(?:_.*)?$|TF_CLI_CONFIG_FILE$|TF_PLUGIN_CACHE_DIR$|TF_WORKSPACE$|TF_TOKEN_)", re.I)
FORBIDDEN = re.compile(
    r'(?m)^\s*(?:backend\s+"|provisioner\s+"|connection\s+"|data\s+"external"\s+)', re.I
)


def fail(message: str, code: int = 1) -> "NoReturn":
    print(f"offline-checks: ERROR: {message}", file=sys.stderr)
    raise SystemExit(code if 1 <= code <= 255 else 5)


def absolute_executable(value: str, label: str) -> Path:
    path = Path(value)
    if not path.is_absolute() or not path.is_file() or path.is_symlink():
        fail(f"--{label} must name an existing absolute regular file")
    return path.resolve(strict=True)


def safe_tree(path: Path, label: str) -> Path:
    if not path.is_absolute() or path.is_symlink():
        fail(f"{label} must be an absolute non-symlink path")
    resolved = path.resolve(strict=True)
    if not resolved.is_dir() or resolved != path:
        fail(f"{label} must resolve directly to an existing directory")
    for item in resolved.rglob("*"):
        if item.is_symlink():
            fail(f"symlink in {label}: {item}")
    return resolved


def sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _has_reparse_component(path: Path) -> bool:
    """Reject symlink/junction components without following them."""
    current = path
    while True:
        try:
            info = current.lstat()
        except FileNotFoundError:
            pass
        except OSError:
            return True
        else:
            if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                return True
        if current.parent == current:
            return False
        current = current.parent


def fixed_bootstrap_source() -> Path:
    """Resolve only the one source file explicitly referenced by the loader module."""
    root = ROOT.resolve(strict=True)
    source = root / BOOTSTRAP_RELATIVE
    if (BOOTSTRAP_RELATIVE.is_absolute() or ".." in BOOTSTRAP_RELATIVE.parts or
            source != root / "scripts" / "phase14" / "private_loader_bootstrap.py" or
            _has_reparse_component(source) or not source.is_file() or source.stat().st_size > BOOTSTRAP_LIMIT):
        fail("fixed Phase 14 bootstrap source is missing, unsafe, or exceeds its bound")
    if source.resolve(strict=True) != source or root not in source.resolve(strict=True).parents:
        fail("fixed Phase 14 bootstrap source escaped the checkout")
    return source


def loader_requires_fixed_bootstrap(root: Path) -> bool:
    """Recognize only the exact reviewed task file/path; reject unknown file() routes."""
    task_file = root / "published_loader_task.tf"
    if not task_file.exists():
        return False
    if (_has_reparse_component(task_file) or not task_file.is_file() or
            task_file.stat().st_size > 131072):
        fail("published loader Terraform source is unsafe or exceeds its bound")
    text = task_file.read_text(encoding="utf-8")
    assignment = 'loader_bootstrap_path   = "${path.module}/../../../scripts/phase14/private_loader_bootstrap.py"'
    normalized = "\n".join(line.rstrip() for line in text.splitlines())
    if assignment not in normalized:
        if "private_loader_bootstrap.py" in text or "loader_bootstrap_path" in text:
            fail("published loader bootstrap reference differs from the one reviewed fixed path")
        return False
    if ('command                = [file(local.loader_bootstrap_path)]' not in normalized or
            'loader_bootstrap_sha256 = filesha256(local.loader_bootstrap_path)' not in normalized):
        fail("published loader bootstrap must be command/file and content-hash bound")
    if root.resolve(strict=True) != ROOT.resolve(strict=True) / TF_SOURCE_RELATIVE:
        fail("fixed loader bootstrap is only supported in the reviewed Phase 12 module root")
    return True


def staged_workspace_layout(workspace: Path, with_loader: bool) -> tuple[Path, Path]:
    """Return the task workspace source root and Terraform module at real relative depth."""
    if not workspace.is_absolute() or _has_reparse_component(workspace) or not workspace.is_dir():
        fail("offline workspace must be a canonical non-symlink directory")
    workspace = workspace.resolve(strict=True)
    source_root = workspace / "root"
    module_root = source_root / TF_SOURCE_RELATIVE if with_loader else source_root
    if with_loader:
        fixed_script = source_root / BOOTSTRAP_RELATIVE
        terraform_script = (module_root / "../../../scripts/phase14/private_loader_bootstrap.py").resolve(strict=False)
        if terraform_script != fixed_script.resolve(strict=False):
            fail("copied loader module does not preserve the fixed bootstrap relative path")
        try:
            terraform_script.relative_to(source_root.resolve(strict=False))
        except ValueError:
            fail("copied loader bootstrap path escaped the workspace source root")
    return source_root, module_root


def stage_fixed_bootstrap(workspace: Path, expected_sha256: str) -> Path:
    """Copy only the fixed bootstrap at the preserved workspace-relative path."""
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        fail("fixed Phase 14 bootstrap digest is invalid")
    if (not workspace.is_absolute() or _has_reparse_component(workspace) or
            not workspace.is_dir() or workspace.resolve(strict=True) != workspace):
        fail("bootstrap workspace must be a canonical non-symlink directory")
    source = fixed_bootstrap_source()
    if sha(source) != expected_sha256:
        fail("fixed Phase 14 bootstrap changed after source preflight")
    destination = workspace / BOOTSTRAP_RELATIVE
    resolved_workspace = workspace.resolve(strict=True)
    resolved_destination = destination.resolve(strict=False)
    try:
        resolved_destination.relative_to(resolved_workspace)
    except ValueError:
        fail("fixed Phase 14 bootstrap destination escaped the workspace")
    if resolved_destination != destination or _has_reparse_component(destination):
        fail("fixed Phase 14 bootstrap destination has an unsafe path component")
    if destination.exists() or destination.is_symlink():
        fail("fixed Phase 14 bootstrap destination already exists")
    destination.parent.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(source, destination)
    if (_has_reparse_component(destination) or not destination.is_file() or
            destination.stat().st_size > BOOTSTRAP_LIMIT or sha(destination) != expected_sha256):
        fail("fixed Phase 14 bootstrap staging readback failed")
    return destination


def policy_test_inputs() -> tuple[Path, Path] | None:
    """Return the narrowly selected policy test and its required JSON fixture."""
    policy_source = TEST_SOURCE.parent / "aws_integration" / POLICY_TEST_DIR
    if not policy_source.exists():
        return None
    test_file = policy_source / POLICY_TEST_NAME
    fixture = policy_source / "fixtures" / POLICY_FIXTURE_NAME
    for path in (test_file, fixture):
        if path.is_symlink() or not path.is_file():
            fail(f"selected policy input is not a regular non-symlink file: {path}")
    if fixture.stat().st_size > POLICY_FIXTURE_LIMIT:
        fail(f"policy verification fixture exceeds {POLICY_FIXTURE_LIMIT} bytes")
    return test_file, fixture


def local_module_sources(root: Path) -> dict[str, str]:
    """Resolve only the two reviewed in-tree modules used by the activation candidate."""
    blocks: dict[str, str] = {}
    for path in sorted(root.glob("*.tf")):
        if path.is_symlink() or not path.is_file():
            fail(f"Terraform root file is not regular: {path}")
        text = path.read_text(encoding="utf-8")
        for match in re.finditer(r'(?ms)^\s*module\s+"([A-Za-z0-9_-]+)"\s*\{(.*?)^\s*\}', text):
            name, body = match.groups()
            if name in blocks or name not in LOCAL_MODULES:
                fail("only the reviewed secret metadata and bootstrap IAM modules are permitted")
            source_match = re.search(r'(?m)^\s*source\s*=\s*"([^"$]+)"\s*$', body)
            if source_match is None or source_match.group(1) != LOCAL_MODULES[name]:
                fail("approved module must use its exact in-tree relative source path")
            blocks[name] = source_match.group(1)
    if blocks and set(blocks) != set(LOCAL_MODULES):
        fail("the reviewed local module pair must be present together")
    for name, source in blocks.items():
        module_root = root / source
        if module_root.is_symlink() or not module_root.is_dir():
            fail(f"approved local module directory missing or symlinked: {name}")
        resolved = module_root.resolve(strict=True)
        if root.resolve(strict=True) not in resolved.parents:
            fail("local module source escapes the Terraform root")
        for item in resolved.rglob("*"):
            if item.is_symlink():
                fail(f"symlink in approved local module: {item}")
        files = sorted(resolved.glob("*.tf"))
        if [item.name for item in files] != ["main.tf"]:
            fail(f"approved local module must contain only its reviewed main.tf: {name}")
        if sorted(resolved.rglob("*.tf")) != files:
            fail(f"nested Terraform files are not permitted in local module: {name}")
    return blocks


def local_module_inputs(root: Path) -> list[Path]:
    selected: list[Path] = []
    for name, source in local_module_sources(root).items():
        path = root / source / "main.tf"
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 2_000_000:
            fail(f"approved local module source is not a bounded regular file: {name}")
        selected.append(path)
    return selected


def inputs() -> list[Path]:
    selected: list[Path] = []
    selected.extend(sorted(TF_SOURCE.glob("*.tf")))
    selected.extend(local_module_inputs(TF_SOURCE))
    selected.extend(sorted((TF_SOURCE / "tests").glob("*.tftest.hcl")))
    selected.extend(sorted((TF_SOURCE / "environments").glob("*.tfvars.example")))
    selected.extend(sorted(TF_SOURCE.glob("*.md")))
    selected.extend(sorted(TEST_SOURCE.glob("test_*.py")))
    selected.extend(sorted(TEST_SOURCE.glob("*.tftest.hcl")))
    policy_files = policy_test_inputs()
    if policy_files is not None:
        selected.extend(policy_files)
    selected.extend(sorted(SCRIPT_SOURCE.glob("*.sh")))
    selected.extend(sorted(SCRIPT_SOURCE.glob("*.py")))
    selected.append(SCRIPT_SOURCE / "README.md")
    if loader_requires_fixed_bootstrap(TF_SOURCE):
        selected.append(fixed_bootstrap_source())
    selected.append(ROOT / "docs" / "agent-runs" / "phase-12" / "local-20261118" /
                   "accepted-local-model-binding.json")
    for path in selected:
        if path.is_symlink() or not path.is_file():
            fail(f"selected input is not a regular non-symlink file: {path}")
    lockfiles = list(TF_SOURCE.glob(".terraform.lock.hcl"))
    if len(lockfiles) != 1:
        fail("Terraform root must contain exactly one reviewed .terraform.lock.hcl")
    selected.append(lockfiles[0])
    return selected


def validate_static(root: Path) -> None:
    hcl_files = sorted(root.glob("*.tf"))
    joined = "\n".join(path.read_text(encoding="utf-8") for path in hcl_files)
    if FORBIDDEN.search(joined):
        fail("Terraform contains backend, provisioner, connection, or external data block")
    data_types = re.findall(r'(?m)^\s*data\s+"([^"]+)"', joined)
    if any(kind != "aws_partition" for kind in data_types):
        fail("only aws_partition metadata data sources are permitted")
    providers = re.findall(r'(?m)^\s*provider\s+"([^"]+)"\s*(?:\{([^}]*)\})?', joined)
    if len(providers) != 1 or providers[0][0] != "aws" or re.search(
            r'(?m)^\s*(?:alias|assume_role|profile|shared_credentials_files|token|access_key|secret_key)\s*=',
            providers[0][1] or ""):
        fail("root must contain exactly one default, non-credential AWS provider configuration")
    modules = local_module_sources(root)
    for source in modules.values():
        module_root = root / source
        module_files = sorted(module_root.glob("*.tf"))
        module_joined = "\n".join(path.read_text(encoding="utf-8") for path in module_files)
        if FORBIDDEN.search(module_joined):
            fail("local module contains backend, provisioner, connection, or external data block")
        module_data = re.findall(r'(?m)^\s*data\s+"([^"]+)"', module_joined)
        if any(kind != "aws_partition" for kind in module_data):
            fail("local modules may use only aws_partition metadata data sources")
        if re.search(r'(?m)^\s*(?:provider|module)\s+"', module_joined):
            fail("local modules cannot declare providers or nested modules")
    tests = sorted((root / "tftests").glob("*.tftest.hcl"))
    if not tests:
        fail("no Terraform mock tests were copied")
    for path in tests:
        source = path.read_text(encoding="utf-8")
        if not re.search(r'(?m)^\s*mock_provider\s+"aws"', source):
            fail(f"Terraform test lacks mock_provider aws: {path.name}")
        commands = re.findall(r'(?m)^\s*command\s*=\s*(\w+)', source)
        if not commands or any(command != "plan" for command in commands):
            fail(f"Terraform test commands must all be plan: {path.name}")
        if re.search(r'(?m)^\s*provider\s+"', source):
            fail(f"Terraform test contains a real provider block: {path.name}")
        mock_types = re.findall(r'(?m)^\s*mock_provider\s+"([^"]+)"', source)
        if any(kind != "aws" for kind in mock_types):
            fail(f"Terraform test contains an unexpected mock provider: {path.name}")


def run_local_module_init(command: list[str], logs: Path, name: str, *, timeout: int, cwd: Path,
                          env: dict[str, str]) -> dict[str, int]:
    """Bounded local-module/provider-mirror initialization with no backend or network fallback."""
    from scripts.phase13 import common as bounded
    stdout_path, stderr_path = logs / f"{name}.stdout.log", logs / f"{name}.stderr.log"
    max_bytes = 8 * 1024 * 1024
    try:
        result = subprocess.run(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout,
                                check=False, shell=False)
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout or b""
        stderr = exc.stderr or b""
        stdout_path.write_bytes(stdout[:max_bytes])
        stderr_path.write_bytes(stderr[:max_bytes])
        raise bounded.Failure("local-only Terraform init timed out", 4) from None
    stdout = result.stdout or b""
    stderr = result.stderr or b""
    stdout_path.write_bytes(stdout[:max_bytes])
    stderr_path.write_bytes(stderr[:max_bytes])
    if len(stdout) > max_bytes or len(stderr) > max_bytes:
        raise bounded.Failure("local-only Terraform init output exceeded bound", 1, raw_exit_status=result.returncode)
    if result.returncode != 0:
        raise bounded.Failure("local-only Terraform init failed", 1, raw_exit_status=result.returncode)
    return {"exitCode": 0}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--terraform", required=True, help="absolute Terraform executable")
    parser.add_argument("--bash", required=True, help="absolute Bash executable")
    parser.add_argument("--provider-cache", required=True, help="existing backend-free TF_DATA_DIR provider cache")
    parser.add_argument("--workspace", required=True, help="new, absent, absolute directory outside checkout; created after preflight")
    parser.add_argument("--max-log-bytes", type=int, default=8 * 1024 * 1024,
                        help="maximum bytes captured from each child output stream")
    args = parser.parse_args()

    if not 1 <= args.max_log_bytes <= 8 * 1024 * 1024:
        fail("--max-log-bytes must be between 1 and 8388608")
    sys.path.insert(0, str(ROOT))
    from scripts.phase13 import common as bounded
    bounded.MAX_LOG = args.max_log_bytes

    terraform = absolute_executable(args.terraform, "terraform")
    bash = absolute_executable(args.bash, "bash")
    cache = safe_tree(Path(args.provider_cache), "provider cache")
    workspace = Path(args.workspace)
    if not workspace.is_absolute() or workspace.exists() or workspace.is_symlink():
        fail("--workspace must be an absent absolute path")
    workspace = workspace.parent.resolve(strict=True) / workspace.name
    if workspace == ROOT or ROOT in workspace.parents or workspace in ROOT.parents:
        fail("workspace must be outside the checkout")
    if cache == ROOT or ROOT in cache.parents:
        fail("provider cache must be outside the checkout")
    forbidden_cache = ("terraform.tfstate", "terraform.tfstate.backup", "terraform.tfstate.d",
                       "terraform.tfstate.lock.info", "terraform.tfstate.lock")
    if any((cache / name).exists() for name in forbidden_cache):
        fail("provider cache contains state material")
    metadata = cache / "terraform.tfstate"
    if metadata.exists():
        fail("provider cache contains backend/state metadata")

    source_files = inputs()
    lock = next(path for path in source_files if path.name == ".terraform.lock.hcl")
    cached_lock = cache / ".terraform.lock.hcl"
    if not cached_lock.is_file() or cached_lock.is_symlink() or sha(cached_lock) != sha(lock):
        fail("provider cache must contain the byte-identical reviewed lockfile")
    hashes = {str(path.relative_to(ROOT)).replace("\\", "/"): sha(path) for path in source_files}
    with_loader = loader_requires_fixed_bootstrap(TF_SOURCE)
    bootstrap_relative = BOOTSTRAP_RELATIVE.as_posix()
    if with_loader and bootstrap_relative not in hashes:
        fail("fixed Phase 14 bootstrap was not included in selected source hashes")

    # Create the supplied new workspace only after all preflight checks; never remove it.
    try:
        workspace.mkdir()
    except OSError as exc:
        fail(f"cannot create requested fresh workspace: {exc}")
    source_root, tfroot = staged_workspace_layout(workspace, with_loader)
    source_root.mkdir(parents=True)
    (tfroot / "tftests").mkdir(parents=True)
    logs = workspace / "logs"
    logs.mkdir()
    for path in sorted(TF_SOURCE.glob("*.tf")):
        shutil.copyfile(path, tfroot / path.name)
    for name, source in local_module_sources(TF_SOURCE).items():
        module_dest = tfroot / source
        module_dest.mkdir(parents=True)
        for path in sorted((TF_SOURCE / source).glob("*.tf")):
            shutil.copyfile(path, module_dest / path.name)
    shutil.copyfile(lock, tfroot / ".terraform.lock.hcl")
    if with_loader:
        stage_fixed_bootstrap(source_root, hashes[bootstrap_relative])
    for path in sorted(TEST_SOURCE.glob("*.tftest.hcl")):
        shutil.copyfile(path, tfroot / "tftests" / path.name)
    for path in sorted((TF_SOURCE / "tests").glob("*.tftest.hcl")):
        shutil.copyfile(path, tfroot / "tftests" / path.name)
    policy_files = policy_test_inputs()
    if policy_files is not None:
        policy_test, policy_fixture = policy_files
        shutil.copyfile(policy_test, tfroot / "tftests" / policy_test.name)
        fixture_dir = tfroot / "test-fixtures"
        fixture_dir.mkdir()
        shutil.copyfile(policy_fixture, fixture_dir / POLICY_FIXTURE_NAME)
    validate_static(tfroot)

    isolated_home = workspace / "home"
    isolated_home.mkdir()
    tf_data_dir = workspace / "terraform-data"
    tf_data_dir.mkdir()
    awsdir = isolated_home / ".aws"
    awsdir.mkdir()
    (awsdir / "config").write_text("", encoding="utf-8")
    (awsdir / "credentials").write_text("", encoding="utf-8")
    os_allowlist = {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "PATHEXT", "COMSPEC"}
    env = {key: value for key, value in os.environ.items() if key.upper() in os_allowlist}
    env.update({
        "HOME": str(isolated_home), "USERPROFILE": str(isolated_home),
        "AWS_CONFIG_FILE": str(awsdir / "config"),
        "AWS_SHARED_CREDENTIALS_FILE": str(awsdir / "credentials"),
        "AWS_EC2_METADATA_DISABLED": "true", "AWS_METADATA_SERVICE_TIMEOUT": "1",
        "AWS_METADATA_SERVICE_NUM_ATTEMPTS": "1", "AWS_ACCESS_KEY_ID": "",
        "AWS_SECRET_ACCESS_KEY": "", "AWS_SESSION_TOKEN": "",
        "AWS_PROFILE": "", "AWS_DEFAULT_PROFILE": "", "AWS_ROLE_ARN": "",
        "AWS_WEB_IDENTITY_TOKEN_FILE": "", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI": "", "AWS_SDK_LOAD_CONFIG": "0",
        "TF_DATA_DIR": str(tf_data_dir), "TF_INPUT": "0", "TF_IN_AUTOMATION": "1",
        "TF_CLI_ARGS": "", "TF_CLI_ARGS_init": "", "TF_CLI_ARGS_validate": "",
        "TF_CLI_ARGS_fmt": "", "TF_CLI_ARGS_test": "", "TF_LOG": "off",
        "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPYCACHEPREFIX": str(workspace / "pycache-disabled"),
        "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "NUL",
        "GIT_TERMINAL_PROMPT": "0", "CHECKPOINT_DISABLE": "1",
    })
    # The only provider source is the pinned, pre-existing local mirror. No
    # direct registry fallback is configured; module sources are local-only.
    cli_config = isolated_home / "terraform.tfrc"
    mirror = str(cache / "providers").replace("\\", "\\\\").replace('"', '\\"')
    cli_config.write_text(
        'disable_checkpoint = true\nprovider_installation {\n'
        f'  filesystem_mirror {{ path = "{mirror}" include = ["registry.terraform.io/hashicorp/aws"] }}\n'
        '}\n', encoding="utf-8")
    env["TF_CLI_CONFIG_FILE"] = str(cli_config)
    # Ensure empty interpreter cache location exists without sharing checkout artifacts.
    (workspace / "pycache-disabled").mkdir()
    records = []
    expected_names = ["init-local-only", "fmt", "validate"] + [f"syntax-{script.stem}" for script in sorted(SCRIPT_SOURCE.glob("*.sh"))] + ["python-tests", "mock-tests"]
    failure_code = 1
    failure_seen = False

    def run(name: str, command: list[str], cwd: Path, timeout: int = 240) -> None:
        nonlocal failure_code, failure_seen
        stdout_path, stderr_path = logs / f"{name}.stdout.log", logs / f"{name}.stderr.log"
        print(f"[offline-checks] BEGIN {name}", flush=True)
        launch_error = None
        timed_out = False
        output_overflow = False
        raw_exit = None
        try:
            bounded_env = {key: value for key, value in env.items()
                           if not key.upper().startswith(("AWS_", "TF_CLI_ARGS"))}
            if name == "init-local-only":
                result = run_local_module_init(command, logs, name, timeout=timeout, cwd=cwd, env=bounded_env)
            else:
                result = bounded.run(command, logs, name, timeout=timeout, cwd=cwd, env=bounded_env)
            raw_exit = result["exitCode"]
        except bounded.Failure as exc:
            failure_seen = True
            raw_exit = exc.raw_exit_status
            timed_out = exc.code == 4
            output_overflow = "output exceeded" in str(exc)
            launch_error = str(exc)
            failure_code = exc.code
        except OSError as exc:
            failure_seen = True
            launch_error = f"{type(exc).__name__}: {exc}"
            failure_code = 3
        def stream_record(path):
            digest = hashlib.sha256()
            size = 0
            if path.exists():
                with path.open("rb") as stream:
                    for block in iter(lambda: stream.read(1024 * 1024), b""):
                        size += len(block)
                        digest.update(block)
            return {"path": str(path), "bytes": size, "sha256": digest.hexdigest()}
        record = {"name": name, "argv": command, "cwd": str(cwd),
                  "exitCode": raw_exit, "timedOut": timed_out,
                  "outputOverflow": output_overflow, "launchError": launch_error,
                  "stdout": stream_record(stdout_path), "stderr": stream_record(stderr_path)}
        records.append(record)
        print(f"[offline-checks] END {name} exit={record['exitCode']} timeout={record['timedOut']} error={launch_error} "
              f"overflow={output_overflow} stdoutBytes={record['stdout']['bytes']} stderrBytes={record['stderr']['bytes']} "
              f"stdoutSha256={record['stdout']['sha256']} stderrSha256={record['stderr']['sha256']}", flush=True)
        if launch_error or raw_exit != 0 or timed_out or output_overflow:
            failure_seen = True
            fail(f"{name} failed; preserved logs: {stdout_path} and {stderr_path}", failure_code)

    try:
        run("init-local-only", [str(terraform), "init", "-backend=false", "-get=true", "-input=false",
                                "-lockfile=readonly", "-no-color"], tfroot)
        run("fmt", [str(terraform), "fmt", "-check", "-recursive", "-no-color"], tfroot)
        run("validate", [str(terraform), "validate", "-no-color"], tfroot)
        for script in sorted(SCRIPT_SOURCE.glob("*.sh")):
            run(f"syntax-{script.stem}", [str(bash), "-n", str(script)], ROOT)
        run("python-tests", [sys.executable, "-B", "-m", "unittest", "discover", "-s",
                             str(TEST_SOURCE), "-p", "test_*.py", "-v"], ROOT)
        run("mock-tests", [str(terraform), "test", "-test-directory=tftests", "-json",
                           "-no-color", "-parallelism=2"], tfroot, timeout=600)
    finally:
        changed = [key for key, digest in hashes.items() if sha(ROOT / Path(key)) != digest]
        complete = [x["name"] for x in records] == expected_names
        successful = complete and all(x["exitCode"] == 0 and not x["timedOut"] and not x["launchError"] for x in records)
        receipt = {"status": "PASS" if successful and not changed else "FAIL",
                   "createdUtc": dt.datetime.now(dt.timezone.utc).isoformat(),
                   "baseline": "local offline checks; no AWS/account plan",
                   "terraform": str(terraform), "bash": str(bash), "providerCache": str(cache),
                   "workspace": str(workspace), "sourceHashes": hashes, "sourceChanged": changed,
                   "backendInitialized": False, "downloadsPermitted": False,
                   "cloudCommandsPermitted": False, "expectedCommands": expected_names,
                   "commandSequenceComplete": complete, "commands": records}
        (workspace / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
        if changed:
            fail("source inputs changed during verification; preserved workspace and receipt",
                 failure_code if failure_seen else 5)
        if not successful:
            fail("command sequence incomplete or one or more commands failed; preserved workspace and receipt", failure_code)
    print(f"[offline-checks] PASS receipt={workspace / 'receipt.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
