"""Materialize one exact Phase 6 loader request for the fixed loader container.

This file is embedded literally into the fixed ECS task command with Terraform
``file()`` and runs under the existing source-verified operator image. Its bytes
are pinned by the task definition/source manifest and the external launch gate;
it is not imported as an installed runtime module. It accepts only scalar task-
definition bindings; request JSON is fetched from one S3 VersionId and is never logged.
The task has one ECS task role shared by both containers, so its policy must be
the narrow union of this request read and the loader's required storage actions.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import sys
from pathlib import Path
from typing import Callable

request_api = None
operations = None
private_linux = None


def _load_runtime_modules() -> None:
    """Import source-bound helpers only after the process has dropped privileges."""
    global request_api, operations, private_linux
    if request_api is not None and operations is not None and private_linux is not None:
        return
    try:
        from scripts.phase14 import exact_artifact_request as request_module
        from scripts.phase14 import operations as operations_module
        from scripts.phase14 import private_linux as linux_module
    except Exception:
        raise BootstrapRefused("operator_runtime_modules_unavailable") from None
    request_api, operations, private_linux = request_module, operations_module, linux_module

REQUEST_PATH = Path("/opt/scholarchain/production/loader/input/request.json")
SHARED_DIRECTORY = REQUEST_PATH.parent
LOADER_UID = 10001
LOADER_GID = 10001
_SHA = re.compile(r"[0-9a-f]{64}")
_ACCOUNT = re.compile(r"[0-9]{12}")
_ARN = re.compile(r"arn:aws:ecs:([a-z0-9-]+):([0-9]{12}):cluster/([A-Za-z0-9_-]{1,255})")
_TASK_DEF = re.compile(r"arn:aws:ecs:([a-z0-9-]+):([0-9]{12}):task-definition/([A-Za-z0-9_-]{1,255}):([0-9]{1,10})")
_VERSION = re.compile(r"[A-Za-z0-9+=/_.-]{1,1024}")


class BootstrapRefused(ValueError):
    """A safe refusal whose message contains no task or request contents."""


def _required(env: dict[str, str], key: str) -> str:
    value = env.get(key)
    if type(value) is not str or not value or any(ord(ch) < 32 for ch in value):
        raise BootstrapRefused("task_binding_missing_or_invalid")
    return value


def _bindings(env: dict[str, str]) -> tuple[dict, dict, Path]:
    account = _required(env, "SC_LOADER_ACCOUNT")
    region = _required(env, "SC_LOADER_REGION")
    cluster = _required(env, "SC_LOADER_CLUSTER_ARN")
    task_definition = _required(env, "SC_LOADER_TASK_DEFINITION_ARN")
    container = _required(env, "SC_LOADER_BOOTSTRAP_CONTAINER")
    image_digest = _required(env, "SC_LOADER_BOOTSTRAP_IMAGE_DIGEST")
    cli_path = _required(env, "SC_LOADER_AWS_CLI_PATH")
    cli_sha = _required(env, "SC_LOADER_AWS_CLI_SHA256")
    source_manifest_sha = _required(env, "SC_LOADER_OPERATOR_SOURCE_CONTENT_SHA256")
    application_source_revision = _required(env, "SC_LOADER_APPLICATION_SOURCE_REVISION")
    bootstrap_source_sha = _required(env, "SC_LOADER_BOOTSTRAP_SOURCE_SHA256")
    bootstrap_source_commit = _required(env, "SC_LOADER_BOOTSTRAP_SOURCE_COMMIT")
    bootstrap_source_tree = _required(env, "SC_LOADER_BOOTSTRAP_SOURCE_TREE")
    if not _ACCOUNT.fullmatch(account) or region != "us-east-2":
        raise BootstrapRefused("task_account_or_region_invalid")
    cluster_match = _ARN.fullmatch(cluster)
    task_match = _TASK_DEF.fullmatch(task_definition)
    if (not cluster_match or cluster_match.group(1) != region or cluster_match.group(2) != account or
            not task_match or task_match.group(1) != region or task_match.group(2) != account):
        raise BootstrapRefused("task_arn_binding_invalid")
    if (type(container) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{1,255}", container) or
            not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest) or
            not _SHA.fullmatch(cli_sha) or not _SHA.fullmatch(source_manifest_sha) or
            not re.fullmatch(r"[0-9a-f]{40}", application_source_revision) or
            not _SHA.fullmatch(bootstrap_source_sha) or
            not re.fullmatch(r"[0-9a-f]{40}", bootstrap_source_commit) or
            not re.fullmatch(r"[0-9a-f]{40}", bootstrap_source_tree)):
        raise BootstrapRefused("task_image_or_source_binding_invalid")
    # Executed with Python -c from the task definition, there is no file path
    # whose bytes can honestly be rehashed from inside this process. The exact
    # command bytes are instead bound by Terraform file() in the immutable task
    # definition revision and checked by the external source/plan launcher.

    request_bytes = _required(env, "SC_LOADER_REQUEST_BYTES")
    if not re.fullmatch(r"[1-9][0-9]{0,6}", request_bytes) or int(request_bytes) > request_api.MAX_REQUEST_BYTES:
        raise BootstrapRefused("request_byte_bound_invalid")
    version = _required(env, "SC_LOADER_REQUEST_VERSION_ID")
    digest = _required(env, "SC_LOADER_REQUEST_SHA256")
    if version == "null" or not _VERSION.fullmatch(version) or not _SHA.fullmatch(digest):
        raise BootstrapRefused("request_version_or_hash_invalid")
    request_key = _required(env, "SC_LOADER_REQUEST_KEY")
    request_prefix = _required(env, "SC_LOADER_REQUEST_PREFIX")
    if (request_prefix.startswith("/") or not request_prefix.endswith("/") or "\\" in request_prefix or
            any(part in ("", ".", "..") for part in request_prefix[:-1].split("/")) or
            not request_key.startswith(request_prefix)):
        raise BootstrapRefused("request_key_scope_invalid")
    binding = {
        "bucket": _required(env, "SC_LOADER_REQUEST_BUCKET"),
        "key": request_key,
        "versionId": version,
        "sha256": digest,
        "byteLength": int(request_bytes),
    }
    artifact_bucket = _required(env, "SC_LOADER_ARTIFACT_BUCKET")
    artifact_prefix = _required(env, "SC_LOADER_ARTIFACT_PREFIX")
    if (not artifact_prefix.endswith("/") or artifact_prefix.startswith("/") or "\\" in artifact_prefix or
            any(part in ("", ".", "..") for part in artifact_prefix[:-1].split("/"))):
        raise BootstrapRefused("artifact_scope_invalid")
    expected_task = {
        "account": account,
        "region": region,
        "clusterArn": cluster,
        "taskDefinitionFamily": task_match.group(3),
        "taskDefinitionRevision": task_match.group(4),
        "containerName": container,
        "imageDigest": image_digest,
    }
    return binding, {
        "account": account,
        "region": region,
        "task": expected_task,
        "cliPath": cli_path,
        "cliSha": cli_sha,
        "sourceManifestSha": source_manifest_sha,
        "applicationSourceRevision": application_source_revision,
        "bootstrapSourceCommit": bootstrap_source_commit,
        "bootstrapSourceTree": bootstrap_source_tree,
        "bootstrapSourceSha": bootstrap_source_sha,
        "artifactBucket": artifact_bucket,
        "artifactPrefix": artifact_prefix,
    }, Path(cli_path)


def _check_shared_volume(directory: Path, *, is_mount: Callable[[Path], bool]) -> None:
    try:
        info = directory.lstat()
    except OSError:
        raise BootstrapRefused("shared_input_volume_missing") from None
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode) or not is_mount(directory):
        raise BootstrapRefused("shared_input_volume_mount_invalid")
    try:
        if any(directory.iterdir()):
            raise BootstrapRefused("shared_input_volume_not_empty")
    except BootstrapRefused:
        raise
    except OSError:
        raise BootstrapRefused("shared_input_volume_unreadable") from None


def _copy_write_once(source: Path, target: Path, *, expected_sha: str, expected_bytes: int,
                     permission_setup: Callable[[Path, Path], None]) -> None:
    try:
        source_info = source.lstat()
    except OSError:
        raise BootstrapRefused("materialized_request_missing") from None
    if not stat.S_ISREG(source_info.st_mode) or source.is_symlink() or source_info.st_size != expected_bytes:
        raise BootstrapRefused("materialized_request_type_or_size_invalid")
    if target.exists() or target.is_symlink():
        raise BootstrapRefused("loader_request_destination_exists")
    digest = hashlib.sha256()
    copied = 0
    fd = None
    try:
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with source.open("rb") as src, os.fdopen(fd, "wb") as dst:
            fd = None
            for block in iter(lambda: src.read(65536), b""):
                copied += len(block)
                if copied > expected_bytes:
                    raise BootstrapRefused("materialized_request_grew")
                digest.update(block)
                dst.write(block)
            dst.flush()
            os.fsync(dst.fileno())
        if copied != expected_bytes or digest.hexdigest() != expected_sha:
            raise BootstrapRefused("materialized_request_hash_or_size_mismatch")
        permission_setup(target, target.parent)
        result = target.lstat()
        if (not stat.S_ISREG(result.st_mode) or target.is_symlink() or result.st_size != expected_bytes or
                hashlib.sha256(target.read_bytes()).hexdigest() != expected_sha):
            raise BootstrapRefused("loader_request_readback_mismatch")
    except FileExistsError:
        raise BootstrapRefused("loader_request_destination_exists") from None
    except BootstrapRefused:
        try:
            target.unlink()
        except OSError:
            pass
        raise
    except Exception:
        try:
            target.unlink()
        except OSError:
            pass
        raise BootstrapRefused("loader_request_copy_failed") from None
    finally:
        if fd is not None:
            os.close(fd)


def _permissions(target: Path, directory: Path) -> None:
    if os.geteuid() != LOADER_UID or os.getegid() != LOADER_GID:
        raise BootstrapRefused("request_file_writer_identity_mismatch")
    os.chmod(target, 0o400, follow_symlinks=False)


def _prepare_volume_and_drop(*, directory: Path, is_mount: Callable[[Path], bool],
                             drop_privileges: Callable[[int, int], None] | None = None) -> None:
    """Root may touch only the fixed task volume, then drops before source checks."""
    try:
        info = directory.lstat()
    except OSError:
        raise BootstrapRefused("shared_input_volume_missing") from None
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode) or not is_mount(directory):
        raise BootstrapRefused("shared_input_volume_mount_invalid")
    try:
        if any(directory.iterdir()):
            raise BootstrapRefused("shared_input_volume_not_empty")
    except BootstrapRefused:
        raise
    except OSError:
        raise BootstrapRefused("shared_input_volume_unreadable") from None
    try:
        os.chown(directory, LOADER_UID, LOADER_GID, follow_symlinks=False)
        os.chmod(directory, 0o700, follow_symlinks=False)
        (drop_privileges or _drop_privileges)(LOADER_UID, LOADER_GID)
    except BootstrapRefused:
        raise
    except Exception:
        raise BootstrapRefused("bootstrap_privilege_drop_failed") from None


def _drop_privileges(uid: int, gid: int) -> None:
    if os.name != "posix" or os.geteuid() != 0:
        raise BootstrapRefused("bootstrap_must_start_root")
    os.setgroups([gid])
    os.setgid(gid)
    os.setuid(uid)
    if os.geteuid() != uid or os.getegid() != gid:
        raise BootstrapRefused("bootstrap_privilege_drop_unverified")


def materialize(*, inherited: dict[str, str] | None = None,
                identity_bootstrap: Callable | None = None,
                request_materializer: Callable | None = None,
                is_mount: Callable[[Path], bool] | None = None,
                drop_privileges: Callable[[int, int], None] | None = None,
                permission_setup: Callable[[Path, Path], None] | None = None,
                shared_directory: Path = SHARED_DIRECTORY,
                source_root: Path | None = None) -> dict:
    """Verify source/task identity, materialize exact S3 bytes, then bridge to fixed path."""
    # No source or Git identity is examined until root has prepared only this
    # fixed mount and the process has verifiably dropped to the loader UID/GID.
    if is_mount is None:
        is_mount = lambda path: os.path.ismount(path)
    _prepare_volume_and_drop(directory=shared_directory, is_mount=is_mount,
                             drop_privileges=drop_privileges)
    _load_runtime_modules()
    env = dict(os.environ if inherited is None else inherited)
    binding, task, cli_path = _bindings(env)
    root = (source_root or Path(operations.__file__).resolve().parents[2]).resolve(strict=True)
    try:
        source_identity = operations._default_source_reader(root)
        if (source_identity.get("commit") != task["bootstrapSourceCommit"] or
                source_identity.get("tree") != task["bootstrapSourceTree"] or
                source_identity.get("clean") is not True):
            raise BootstrapRefused("bootstrap_source_identity_mismatch")
        inventory = operations.verify_private_operator_build_inventory(
            root, task["sourceManifestSha"],
            expected_application_source_revision=task["applicationSourceRevision"])
    except Exception:
        raise BootstrapRefused("operator_source_manifest_refused") from None
    if (type(inventory) is not dict or
            inventory.get("status") != "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED" or
            inventory.get("inventorySha256") != task["sourceManifestSha"] or
            inventory.get("applicationBaseSourceRevision") != task["applicationSourceRevision"] or
            inventory.get("fileCount") != 10):
        raise BootstrapRefused("operator_source_inventory_result_mismatch")

    identity = identity_bootstrap or private_linux.bootstrap_identity
    try:
        aws_env, observed = identity(env, expected=task["task"], expected_region=task["region"],
                                     aws_cli_path=str(cli_path), aws_cli_sha256=task["cliSha"])
    except Exception:
        raise BootstrapRefused("ecs_task_identity_refused") from None
    if type(observed) is not dict or observed.get("status") != "VERIFIED":
        raise BootstrapRefused("ecs_task_identity_refused")

    materializer = request_materializer or request_api.materialize_exact_request
    with tempfile.TemporaryDirectory(prefix="scholarchain-loader-request-") as temporary:
        private_dir = Path(temporary)
        private_dir.chmod(0o700)
        try:
            result = materializer(
                binding=binding,
                expected_request_bucket=binding["bucket"],
                expected_request_prefix=env["SC_LOADER_REQUEST_PREFIX"],
                expected_artifact_bucket=task["artifactBucket"],
                expected_artifact_prefix=task["artifactPrefix"],
                expected_account=task["account"],
                task_identity=observed,
                inherited_env=env,
                aws_env=aws_env,
                aws_cli_path=str(cli_path),
                aws_cli_sha256=task["cliSha"],
                output_dir=private_dir,
                git_root=root,
            )
        except Exception:
            raise BootstrapRefused("exact_request_materialization_refused") from None
        source = private_dir / request_api.FIXED_FILENAME
        if (type(result) is not dict or result.get("status") != "MATERIALIZED_EXACT_REQUEST" or
                result.get("path") != str(source) or result.get("versionId") != binding["versionId"] or
                result.get("sha256") != binding["sha256"] or result.get("bytes") != binding["byteLength"]):
            raise BootstrapRefused("exact_request_materializer_result_mismatch")
        _copy_write_once(source, shared_directory / "request.json", expected_sha=binding["sha256"],
                         expected_bytes=binding["byteLength"], permission_setup=permission_setup or _permissions)
    return {"status": "MATERIALIZED_EXACT_REQUEST", "path": str(shared_directory / "request.json"),
            "versionId": binding["versionId"], "bytes": binding["byteLength"], "sha256": binding["sha256"]}


def main() -> int:
    try:
        result = materialize()
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except Exception as exc:
        # Never print exception text, task environment, request bytes, or secret material.
        print(json.dumps({"status": "REFUSED_OR_UNCERTAIN", "errorType": type(exc).__name__},
                         sort_keys=True, separators=(",", ":")))
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
