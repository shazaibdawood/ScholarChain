"""Source-bound D/E Fargate entrypoint; delegates gate, AWS transport and S3 IO.

All inner request and approval bytes come from the exact versioned three-object
launch manifest. Phase 15 execution uses the unchanged live_runner and shared
Phase 14 gate; this module only binds the container, launches that runner, and
publishes its already-verified local evidence through private_linux helpers.
"""
from __future__ import annotations

import contextlib
from typing import Callable
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
import stat
import tempfile
import time
import zipfile

from scripts.phase14 import operations as ops
from scripts.phase14 import private_linux as linux


class WorkerError(ValueError):
    pass


MAX_EXPORT_FILES = 256
MAX_EXPORT_CHUNKS = 64
MAX_EVIDENCE_ARCHIVE_BYTES = 50_262_144
SERVICE_CA_ROOT = Path("/tmp/scholarchain-private-operator-ca")


def _service_ca_path(run_id: str, root: Path | None = None) -> Path:
    return (root or SERVICE_CA_ROOT) / hashlib.sha256(run_id.encode("utf-8")).hexdigest() / "service-ca.pem"


@contextlib.contextmanager
def _materialize_approved_service_ca(request: dict, *, root: Path | None = None):
    """Materialize the exact request-bound public CA with private task-local permissions."""
    root_created = False
    try:
        run_id = request["runId"]
        resources = request["deployment"]["resources"]
        pem = ops._service_metrics_ca_pem(resources, run_id)
        ca_path = _service_ca_path(run_id, root)
        if resources.get("serviceMetricsCaFile") != str(ca_path):
            raise WorkerError("service_metrics_ca_path_not_request_bound")
        root_path = ca_path.parent.parent
        if root_path.exists() or root_path.is_symlink():
            info = root_path.lstat()
            if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
                raise WorkerError("service_metrics_ca_root_not_private_directory")
            if os.name == "posix" and (info.st_uid != os.geteuid() or info.st_mode & 0o077):
                raise WorkerError("service_metrics_ca_root_permissions_invalid")
        else:
            root_path.mkdir(parents=True, mode=0o700, exist_ok=False)
            root_created = True
        run_dir = ca_path.parent
        run_dir.mkdir(mode=0o700, exist_ok=False)
        dir_info = run_dir.lstat()
        if (not stat.S_ISDIR(dir_info.st_mode) or stat.S_ISLNK(dir_info.st_mode)
                or (os.name == "posix" and (dir_info.st_uid != os.geteuid() or dir_info.st_mode & 0o077))):
            raise WorkerError("service_metrics_ca_run_directory_invalid")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(ca_path, flags, 0o600)
        try:
            if hasattr(os, "fchmod"):
                os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb", closefd=False) as stream:
                view = memoryview(pem)
                while view:
                    written = stream.write(view)
                    if written is None or written <= 0:
                        raise WorkerError("service_metrics_ca_write_incomplete")
                    view = view[written:]
                stream.flush()
                os.fsync(stream.fileno())
        finally:
            os.close(fd)
        file_info = ca_path.lstat()
        if not stat.S_ISREG(file_info.st_mode) or stat.S_ISLNK(file_info.st_mode) or file_info.st_size != len(pem):
            raise WorkerError("service_metrics_ca_file_shape_invalid")
        if os.name == "posix" and file_info.st_mode & 0o077:
            raise WorkerError("service_metrics_ca_file_permissions_invalid")
        readback = ca_path.read_bytes()
        if readback != pem or hashlib.sha256(readback).hexdigest() != resources["serviceMetricsCaSha256"]:
            raise WorkerError("service_metrics_ca_file_readback_mismatch")
        yield ca_path
    except WorkerError:
        raise
    except Exception:
        raise WorkerError("service_metrics_ca_materialization_failed") from None
    finally:
        if "ca_path" in locals() and ca_path.exists() and not ca_path.is_symlink():
            try:
                ca_path.unlink()
                ca_path.parent.rmdir()
                if ca_path.parent.parent.exists() and not any(ca_path.parent.parent.iterdir()):
                    ca_path.parent.parent.rmdir()
            except Exception:
                raise WorkerError("service_metrics_ca_cleanup_failed") from None
        elif root_created and "root_path" in locals() and root_path.exists():
            try:
                root_path.rmdir()
            except Exception:
                raise WorkerError("service_metrics_ca_cleanup_failed") from None


def _read_gate_document(path: Path, max_bytes: int = 1_048_576) -> dict:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > max_bytes:
        raise WorkerError("inner_gate_file_bound_or_type_invalid")
    try:
        value = json.loads(path.read_text("utf-8"), object_pairs_hook=ops._unique_pairs, parse_constant=ops._bad_constant)
    except Exception:
        raise WorkerError("inner_gate_document_invalid") from None
    if type(value) is not dict:
        raise WorkerError("inner_gate_document_not_object")
    return value


def _preflight_inner_approval(request: dict, approval: dict, request_path: Path,
                              approval_path: Path, gate: dict, source_root: Path) -> None:
    """Run the same read-only Phase14 gate before creating the approved CA file."""
    try:
        request_raw = request_path.read_bytes()
        approval_raw = approval_path.read_bytes()
        request_sha = hashlib.sha256(request_raw).hexdigest()
        approval_sha = hashlib.sha256(approval_raw).hexdigest()
        if request_sha != gate.get("requestSha256") or approval_sha != gate.get("approvalSha256"):
            raise WorkerError("inner_gate_bundle_hash_mismatch")
        actual_source = ops._default_source_reader(source_root)
        ops._validate(request, approval, approval_sha, gate["approvalSha256"], actual_source, time.time())
        # Reading request bytes above is intentional; the approved source file is never rewritten.
        if not request_raw:
            raise WorkerError("inner_request_empty")
    except WorkerError:
        raise
    except Exception:
        raise WorkerError("inner_phase14_preflight_refused") from None


def _expected_task(request: dict, environment: dict[str, str]) -> dict:
    """Bind the separate, hash-pinned inner D/E request to the outer task inputs."""
    identity = request.get("identity")
    deployment = request.get("deployment")
    resources = deployment.get("resources") if type(deployment) is dict else None
    if type(identity) is not dict or type(resources) is not dict:
        raise WorkerError("inner_task_bindings_missing")
    taskdef = environment.get("SC_OPERATOR_TASK_DEFINITION_ARN", "")
    match = re.fullmatch(r"arn:aws:ecs:([a-z0-9-]+):(\d{12}):task-definition/([A-Za-z0-9_-]{1,255}):(\d{1,10})", taskdef)
    if not match:
        raise WorkerError("outer_task_definition_arn_invalid")
    expected = {"account": environment.get("SC_OPERATOR_ACCOUNT"), "region": environment.get("SC_OPERATOR_REGION"),
        "clusterArn": environment.get("SC_OPERATOR_TASK_CLUSTER_ARN"), "taskDefinitionFamily": match.group(3),
        "taskDefinitionRevision": match.group(4), "containerName": environment.get("SC_OPERATOR_CONTAINER_NAME"),
        "imageDigest": environment.get("SC_OPERATOR_TASK_IMAGE_PLATFORM_DIGEST")}
    env_pairs = {
        "SC_OPERATOR_TASK_ROLE_ARN": environment.get("SC_OPERATOR_TASK_ROLE_ARN"),
        "SC_OPERATOR_SOURCE_COMMIT": request.get("source", {}).get("commit"),
        "SC_OPERATOR_SOURCE_TREE": request.get("source", {}).get("tree"),
        "SC_OPERATOR_SOURCE_CONTENT_SHA256": environment.get("SC_OPERATOR_SOURCE_CONTENT_SHA256"),
        "SC_OPERATOR_MAX_BUNDLE_BYTES": environment.get("SC_OPERATOR_INPUT_TOTAL_BYTES"),
        "SC_OPERATOR_AWS_CLI_PATH": environment.get("SC_OPERATOR_AWS_CLI_PATH"),
        "SC_OPERATOR_AWS_CLI_SHA256": environment.get("SC_OPERATOR_AWS_CLI_SHA256"),
    }
    if any(type(environment.get(key)) is not str or environment.get(key) != value for key, value in env_pairs.items()):
        raise WorkerError("outer_task_tool_or_source_binding_invalid")
    if (identity.get("account") != expected["account"] or identity.get("region") != expected["region"]
        or resources.get("ecsClusterArn") != expected["clusterArn"] or request.get("runId") != environment.get("SC_OPERATOR_RUN_ID")):
        raise WorkerError("inner_account_region_or_cluster_mismatch")
    resource_env = {
        "SC_OPERATOR_AUTH_SECRET_ARN": "privateOperatorAuthSecretArn",
        "SC_OPERATOR_AUTH_SECRET_VERSION_ID": "privateOperatorAuthSecretVersionId",
        "SC_OPERATOR_EVIDENCE_BUCKET": "privateOperatorEvidenceBucket",
        "SC_OPERATOR_EVIDENCE_PREFIX": "privateOperatorEvidencePrefix",
        "SC_OPERATOR_EVIDENCE_KMS_KEY_ARN": "privateOperatorEvidenceKmsKeyArn",
    }
    if any(type(environment.get(env_key)) is not str or resources.get(resource_key) != environment[env_key]
           for env_key, resource_key in resource_env.items()):
        raise WorkerError("outer_runtime_binding_not_inner_approval_bound")
    experiment = request.get("experiment")
    if type(experiment) is not dict or experiment.get("experimentId") not in ("phase15-D", "phase15-E"):
        raise WorkerError("private_operator_only_supports_d_e")
    origin = request.get("http", {}).get("origin") if type(request.get("http")) is dict else None
    if type(origin) is not str or not origin.startswith("https://"):
        raise WorkerError("private_operator_requires_approved_https_origin")
    if (type(request.get("source")) is not dict or
        request["source"].get("commit") != environment.get("SC_OPERATOR_SOURCE_COMMIT") or
        request["source"].get("tree") != environment.get("SC_OPERATOR_SOURCE_TREE")):
        raise WorkerError("operator_checkout_not_inner_request_bound")
    return expected


def _read_verified_export(output: Path, request: dict, maximum: int) -> tuple[list[tuple[str, bytes]], dict]:
    root = output / "export"
    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file() or manifest_path.stat().st_size > 1_048_576:
        raise WorkerError("phase14_export_manifest_missing_or_unbounded")
    try:
        manifest = json.loads(manifest_path.read_text("utf-8"), object_pairs_hook=ops._unique_pairs,
                              parse_constant=ops._bad_constant)
    except Exception:
        raise WorkerError("phase14_export_manifest_invalid") from None
    if type(manifest) is not dict or manifest.get("verified") is not True or manifest.get("status") != "EXPORTED_VERIFIED":
        raise WorkerError("phase14_export_not_verified")
    artifacts = manifest.get("artifacts")
    required = request.get("evidence", {}).get("requiredArtifacts")
    if type(artifacts) is not list or type(required) is not list or not 1 <= len(required) <= 32 or len(artifacts) > MAX_EXPORT_FILES:
        raise WorkerError("phase14_export_artifact_matrix_invalid")
    rows_by_path = {}
    required_found = set()
    files = []; total = 0
    for row in artifacts:
        if type(row) is not dict or set(row) != {"name", "path", "sha256", "bytes"}:
            raise WorkerError("phase14_export_row_invalid")
        name, relative = row["name"], row["path"]
        if (type(name) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", name) or
            type(relative) is not str or "\\" in relative or relative.startswith("/") or
            any(part in ("", ".", "..") or not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", part) for part in relative.split("/"))):
            raise WorkerError("phase14_export_path_invalid")
        if relative in rows_by_path:
            raise WorkerError("phase14_export_duplicate_path")
        if relative.startswith("export/"):
            if relative != "export/" + name or name not in required:
                raise WorkerError("phase14_export_required_artifact_path_invalid")
            required_found.add(name)
        elif not relative.startswith("aws-raw/"):
            raise WorkerError("phase14_export_unapproved_extra_path")
        rows_by_path[relative] = row
        path = output.joinpath(*relative.split("/"))
        if path.is_symlink() or not path.is_file():
            raise WorkerError("phase14_export_artifact_missing")
        raw = path.read_bytes()
        if type(row["bytes"]) is not int or len(raw) != row["bytes"] or hashlib.sha256(raw).hexdigest() != row["sha256"]:
            raise WorkerError("phase14_export_artifact_hash_mismatch")
        total += len(raw)
        if total > maximum:
            raise WorkerError("phase14_export_total_byte_cap")
        files.append((relative, raw))
    if required_found != set(required):
        raise WorkerError("phase14_export_required_artifact_matrix_mismatch")
    return files, manifest


def execute(*, inherited: dict[str, str] | None = None, bundle_fetch: Callable | None = None,
            runner: Callable | None = None, uploader: Callable | None = None,
            identity_bootstrap: Callable | None = None) -> dict:
    """Run the approved Phase 15 D/E live runner in the exact private task."""
    inherited = dict(os.environ if inherited is None else inherited)
    root = Path(__file__).resolve().parents[2]
    ops.verify_private_operator_source_manifest(root, inherited.get("SC_OPERATOR_SOURCE_CONTENT_SHA256"))
    with tempfile.TemporaryDirectory(prefix="scholarchain-private-operator-") as work:
        workdir = Path(work)
        region = inherited.get("SC_OPERATOR_REGION", "")
        aws_cli = inherited.get("SC_OPERATOR_AWS_CLI_PATH", "")
        aws_cli_sha = inherited.get("SC_OPERATOR_AWS_CLI_SHA256", "")
        if identity_bootstrap is None:
            clean_env, observed_task = linux.bootstrap_identity(inherited, expected={
                "account": inherited.get("SC_OPERATOR_ACCOUNT"), "region": region,
                "clusterArn": inherited.get("SC_OPERATOR_TASK_CLUSTER_ARN"),
                "taskDefinitionFamily": inherited.get("SC_OPERATOR_TASK_DEFINITION_ARN", "").rsplit("/", 1)[-1].rsplit(":", 1)[0],
                "taskDefinitionRevision": inherited.get("SC_OPERATOR_TASK_DEFINITION_ARN", "").rsplit(":", 1)[-1],
                "containerName": inherited.get("SC_OPERATOR_CONTAINER_NAME"),
                "imageDigest": inherited.get("SC_OPERATOR_TASK_IMAGE_PLATFORM_DIGEST")},
                expected_region=region, aws_cli_path=aws_cli, aws_cli_sha256=aws_cli_sha)
        else:
            clean_env, observed_task = identity_bootstrap(inherited, expected_region=region,
                aws_cli_path=aws_cli, aws_cli_sha256=aws_cli_sha)
        binding = {"bucket": inherited.get("SC_OPERATOR_BUNDLE_BUCKET"),
            "key": inherited.get("SC_OPERATOR_BUNDLE_KEY"), "versionId": inherited.get("SC_OPERATOR_BUNDLE_VERSION_ID"),
            "sha256": inherited.get("SC_OPERATOR_BUNDLE_SHA256"),
            "requestSha256": inherited.get("SC_OPERATOR_REQUEST_SHA256"),
            "approvalSha256": inherited.get("SC_OPERATOR_APPROVAL_SHA256"),
            "expectedAccount": inherited.get("SC_OPERATOR_ACCOUNT")}
        load = bundle_fetch or linux.fetch_bundle
        gate = load(binding=binding, cli_path=aws_cli, env=clean_env, output_dir=workdir, git_root=root)
        request_path = Path(gate["requestPath"]); approval_path = Path(gate["approvalPath"])
        request = _read_gate_document(request_path); approval = _read_gate_document(approval_path)
        expected = _expected_task(request, inherited)
        _preflight_inner_approval(request, approval, request_path, approval_path, gate, root)
        # The fixed ECS metadata endpoint was checked before any S3 read; the
        # inner approval is now independently checked against that fixed task identity.
        if gate.get("bytesFetched") is None or type(gate["bytesFetched"]) is not int:
            raise WorkerError("three_object_bundle_byte_count_missing")
        max_total = int(inherited.get("SC_OPERATOR_INPUT_TOTAL_BYTES", "0"))
        if not 1 <= max_total <= 3_145_728 or gate["bytesFetched"] > max_total:
            raise WorkerError("three_object_bundle_aggregate_cap_exceeded")
        request_resources = request["deployment"]["resources"]
        if (request_resources.get("privateOperatorEvidenceBucket") != inherited.get("SC_OPERATOR_EVIDENCE_BUCKET")
            or request_resources.get("privateOperatorEvidencePrefix") != inherited.get("SC_OPERATOR_EVIDENCE_PREFIX")
            or request_resources.get("privateOperatorEvidenceKmsKeyArn") != inherited.get("SC_OPERATOR_EVIDENCE_KMS_KEY_ARN")):
            raise WorkerError("outer_evidence_override_not_inner_plan_bound")
        output_value = request.get("evidence", {}).get("directory")
        if type(output_value) is not str:
            raise WorkerError("inner_evidence_directory_missing")
        output = Path(output_value)
        if output.resolve(strict=False) == root or root in output.resolve(strict=False).parents:
            raise WorkerError("phase15_evidence_directory_inside_clean_source")
        with _materialize_approved_service_ca(request):
            def shared_open_session(req, approval_doc, approval_sha, session_output):
                return ops.open_session(req, approval_doc, approval_sha, session_output,
                    adapter_factory=lambda inner_request, inner_output, clock: ops.RealAdapter(
                        inner_request, inner_output, clock, aws_environment=clean_env))
            run = runner or linux.run_approved_phase15
            stdout, stderr = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                code = run(request_path=str(request_path), approval_path=str(approval_path),
                    approval_sha256=gate["approvalSha256"], output_path=str(output), open_session=shared_open_session)
        if code not in (0, 2):
            raise WorkerError("shared_phase15_runner_exit_code_invalid")
        files, local_manifest = _read_verified_export(output, request, request["bounds"]["maxBytes"])
        evidence_prefix = inherited["SC_OPERATOR_EVIDENCE_PREFIX"]
        bucket = inherited["SC_OPERATOR_EVIDENCE_BUCKET"]
        if not re.fullmatch(r"phase15/operator-evidence/[A-Za-z0-9._=-]{1,128}", evidence_prefix):
            raise WorkerError("evidence_prefix_not_run_scoped")
        account = inherited["SC_OPERATOR_ACCOUNT"]
        export = uploader or linux.export_versioned_evidence
        receipts = []
        archive_path = workdir / "phase15-export.zip"
        archive_size = 0
        with archive_path.open("xb") as archive_file:
            with zipfile.ZipFile(archive_file, mode="w", compression=zipfile.ZIP_STORED, allowZip64=False) as archive:
                for relative, payload in files:
                    archive.writestr(relative, payload)
            archive_file.flush()
            os.fsync(archive_file.fileno())
        archive_size = archive_path.stat().st_size
        if archive_size > min(MAX_EVIDENCE_ARCHIVE_BYTES, request["bounds"]["maxBytes"] + 262_144):
            raise WorkerError("phase14_export_archive_byte_cap")
        archive_payload = archive_path.read_bytes()
        archive_sha = hashlib.sha256(archive_payload).hexdigest()
        archive_chunks = []
        receipts = []
        for part_number, offset in enumerate(range(0, len(archive_payload), 1_048_576)):
            part = archive_payload[offset:offset + 1_048_576]
            part_sha = hashlib.sha256(part).hexdigest()
            key = evidence_prefix + f"/phase15-export.zip/part-{part_number:04d}.bin"
            part_receipt = export(cli_path=aws_cli, env=clean_env, bucket=bucket,
                key=key, version_prefix=evidence_prefix, expected_sha256=part_sha,
                payload=part, output_dir=workdir, git_root=root,
                expected_bucket_owner=account, kms_key_arn=inherited["SC_OPERATOR_EVIDENCE_KMS_KEY_ARN"],
                expected_region=region)
            receipts.append(part_receipt)
            archive_chunks.append({"key": key, "versionId": part_receipt.get("versionId"),
                "bytes": len(part), "sha256": part_sha})
        if not archive_chunks or len(archive_chunks) > MAX_EXPORT_CHUNKS:
            raise WorkerError("phase14_export_chunk_count_cap")
        run_status = "PASS_MEASUREMENTS" if code == 0 else "FAILED_OR_INCOMPLETE"
        result_manifest = {"schema": "scholarchain.private-operator-results.v1", "status": run_status,
            "runId": request["runId"], "requestSha256": gate["requestSha256"],
            "approvalSha256": gate["approvalSha256"], "archive": {"key": "phase15-export.zip",
                "bytes": archive_size, "sha256": archive_sha, "uncompressedBytes": sum(len(payload) for _name, payload in files),
                "exportManifestSha256": hashlib.sha256(json.dumps(local_manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                "files": len(files), "chunks": archive_chunks}}
        result_manifest_raw = json.dumps(result_manifest, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        if len(result_manifest_raw) > 1_048_576:
            raise WorkerError("phase14_result_manifest_byte_cap")
        result_manifest_sha = hashlib.sha256(result_manifest_raw).hexdigest()
        manifest_export = export(cli_path=aws_cli, env=clean_env, bucket=bucket,
            key=evidence_prefix + "/private-operator-results.json", version_prefix=evidence_prefix,
            expected_sha256=result_manifest_sha, payload=result_manifest_raw,
            output_dir=workdir, git_root=root, expected_bucket_owner=account,
            kms_key_arn=inherited["SC_OPERATOR_EVIDENCE_KMS_KEY_ARN"], expected_region=region)
        receipt = {"schema": "scholarchain.private-operator-receipt.v1", "status": run_status,
            "runId": request["runId"], "requestSha256": gate["requestSha256"],
            "approvalSha256": gate["approvalSha256"], "task": observed_task,
            "localExportManifestSha256": hashlib.sha256(json.dumps(local_manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
            "resultsManifest": manifest_export, "objects": receipts}
        receipt_raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        receipt_sha = hashlib.sha256(receipt_raw).hexdigest()
        receipt_result = export(cli_path=aws_cli, env=clean_env, bucket=bucket,
            key=evidence_prefix + "/private-operator-receipt.json", version_prefix=evidence_prefix,
            expected_sha256=receipt_sha, payload=receipt_raw, output_dir=workdir,
            git_root=root, expected_bucket_owner=account, kms_key_arn=inherited["SC_OPERATOR_EVIDENCE_KMS_KEY_ARN"],
            expected_region=region)
        return {"status": "EXPORTED_VERIFIED" if code == 0 else "FAILED_OR_INCOMPLETE",
            "runId": request["runId"], "runnerExitCode": code, "task": observed_task,
            "artifacts": receipts, "receipt": receipt_result}


def main() -> int:
    try:
        result = execute()
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0 if result["status"] == "EXPORTED_VERIFIED" else 2
    except Exception as exc:
        # Do not print exception text, request/approval content, CLI output or env.
        print(json.dumps({"status": "REFUSED_OR_UNCERTAIN", "errorType": type(exc).__name__}, separators=(",", ":")))
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
