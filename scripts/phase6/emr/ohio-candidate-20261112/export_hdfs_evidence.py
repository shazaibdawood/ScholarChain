"""Export exact HDFS evidence to the approved run output prefix before termination.

Default mode is a no-cloud plan. A successful export is not final closure until
an outside operator verifies cluster terminal state and all uploaded bytes.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import tempfile
from urllib.parse import urlparse

MAX_BYTES = 2 * 1024 * 1024 * 1024
MAX_FILES = 10000
MAX_FIND_ENTRIES = 20000
MAX_FIND_BYTES = 8 * 1024 * 1024


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def aws_env() -> dict[str, str]:
    env = {**os.environ, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}
    for key in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE", "AWS_EC2_METADATA_DISABLED", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME"):
        env.pop(key, None)
    return env


def run(command: list[str], *, cloud: bool = False, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(command, check=False, capture_output=True, text=True, env=aws_env() if cloud else None, timeout=300)
    if check and result.returncode:
        raise SystemExit(f"command failed ({result.returncode}): {command[0]} {command[1]} …")
    return result


def find_hdfs_entries(path: str) -> list[str]:
    """Bound Hadoop 3.4.2 find output; do not rely on its unsupported -type predicate."""
    command = ["hdfs", "dfs", "-find", path, "-print"]
    entries: list[str] = []; output_bytes = 0
    with tempfile.TemporaryFile() as errors:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=errors, text=True, env=aws_env())
        assert process.stdout is not None
        try:
            for line in process.stdout:
                output_bytes += len(line.encode("utf-8"))
                if output_bytes > MAX_FIND_BYTES or len(entries) >= MAX_FIND_ENTRIES:
                    process.kill(); process.wait()
                    raise SystemExit("HDFS find output exceeded entry/byte bound")
                value = line.rstrip("\r\n")
                if not value:
                    raise SystemExit("HDFS find emitted an empty path")
                entries.append(value)
        finally:
            process.stdout.close()
        if process.wait(timeout=30) != 0:
            raise SystemExit("HDFS find failed")
    return entries


def root_relative_path(raw: str, hdfs_root: str) -> tuple[str, str] | None:
    root = urlparse(hdfs_root); found = urlparse(raw)
    if found.scheme:
        if found.scheme not in {"hdfs", "viewfs"} or (root.netloc and found.netloc != root.netloc):
            raise SystemExit("HDFS finder returned an unexpected filesystem URI")
        path = found.path
    else:
        path = raw
    root_path = root.path.rstrip("/")
    if path == root_path:
        return None
    if not path.startswith(root_path + "/"):
        raise SystemExit("HDFS finder returned an out-of-root path")
    relative = PurePosixPath(path[len(root_path) + 1:])
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise SystemExit("HDFS evidence path is unsafe")
    return path, relative.as_posix()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region", required=True)
    parser.add_argument("--expected-account", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--hdfs-root", required=True)
    parser.add_argument("--local-log", type=Path, action="append", default=[])
    parser.add_argument("--execute-upload", action="store_true")
    args = parser.parse_args()
    if len(args.expected_account) != 12 or not args.expected_account.isdigit():
        raise SystemExit("expected-account must be 12 digits")
    if not args.run_id or any(c not in "abcdefghijklmnopqrstuvwxyz0123456789-" for c in args.run_id):
        raise SystemExit("run-id is invalid")
    root = urlparse(args.hdfs_root)
    if root.scheme not in {"hdfs", "viewfs"} or not root.path.startswith("/") or ".." in root.path.split("/"):
        raise SystemExit("hdfs-root is invalid")
    base = root.path.rstrip("/")
    prefix = f"runs/{args.run_id}/output/evidence/{args.run_id}"
    s3_uri = f"s3://{args.bucket}/{prefix}"
    sources = [
        "input", "input-manifest.json", "source-manifest.json", "resolution.json",
        "policy.json", "code", "build-manifest.json", "run-manifest.json",
        "output", "checkpoints", "events",
    ]
    if not args.execute_upload:
        print(json.dumps({"mode": "offline-pretermination-evidence-plan", "region": args.region, "expectedAccount": args.expected_account, "bucket": args.bucket, "runId": args.run_id, "hdfsSources": [f"{args.hdfs_root.rstrip('/')}/{x}" for x in sources], "s3Destination": s3_uri, "maxFiles": MAX_FILES, "maxBytes": MAX_BYTES, "cloudExecution": False, "termination": "not requested"}, indent=2))
        return 0
    identity = run(["aws", "sts", "get-caller-identity", "--region", args.region, "--no-cli-pager", "--output", "json"], cloud=True)
    if json.loads(identity.stdout).get("Account") != args.expected_account:
        raise SystemExit("runtime AWS account does not match expected-account")
    versioning = run(["aws", "s3api", "get-bucket-versioning", "--bucket", args.bucket, "--expected-bucket-owner", args.expected_account, "--region", args.region, "--no-cli-pager", "--output", "json"], cloud=True)
    if json.loads(versioning.stdout).get("Status") != "Enabled":
        raise SystemExit("S3 bucket versioning is not Enabled")
    with tempfile.TemporaryDirectory(prefix="scholarchain-evidence-") as temp:
        spool = Path(temp); files: list[dict[str, object]] = []; missing: list[str] = []; total = 0
        for rel in sources:
            hdfs_path = f"{args.hdfs_root.rstrip('/')}/{rel}"
            exists = run(["hdfs", "dfs", "-test", "-e", hdfs_path], check=False)
            if exists.returncode != 0:
                missing.append(hdfs_path); continue
            for raw in find_hdfs_entries(hdfs_path):
                located = root_relative_path(raw, args.hdfs_root)
                if located is None:
                    continue
                source_path, relative_text = located
                is_file = run(["hdfs", "dfs", "-test", "-f", source_path], check=False)
                if is_file.returncode != 0:
                    continue
                relative = PurePosixPath(relative_text)
                if len(files) >= MAX_FILES:
                    raise SystemExit("evidence export exceeded 10,000-file bound")
                stat = run(["hdfs", "dfs", "-stat", "%b", source_path])
                try:
                    planned_size = int(stat.stdout.strip())
                except ValueError as exc:
                    raise SystemExit("HDFS stat returned an invalid byte count") from exc
                if planned_size < 0 or total + planned_size > MAX_BYTES:
                    raise SystemExit("evidence export exceeded 2-GiB bound before download")
                local = spool / Path(*relative.parts)
                local.parent.mkdir(parents=True, exist_ok=True)
                run(["hdfs", "dfs", "-get", source_path, str(local)])
                size = local.stat().st_size; total += size
                if size != planned_size or total > MAX_BYTES:
                    raise SystemExit("evidence export exceeded file or byte bound")
                files.append({"sourceHdfsPath": args.hdfs_root.rstrip("/") + "/" + relative.as_posix(), "relativePath": relative.as_posix(), "localPath": str(local), "bytes": size, "sha256": digest(local)})
        for index, local in enumerate(args.local_log):
            if not local.is_file():
                missing.append(f"local-log:{local}"); continue
            size = local.stat().st_size
            if len(files) >= MAX_FILES or total + size > MAX_BYTES:
                raise SystemExit("evidence export exceeded file or byte bound")
            total += size
            if len(files) >= MAX_FILES or total > MAX_BYTES:
                raise SystemExit("evidence export exceeded file or byte bound")
            dest = spool / "local-logs" / f"{index:04d}-{local.name}"
            dest.parent.mkdir(parents=True, exist_ok=True); dest.write_bytes(local.read_bytes())
            files.append({"sourceLocalPath": str(local), "relativePath": f"local-logs/{dest.name}", "localPath": str(dest), "bytes": size, "sha256": digest(dest)})
        if not files:
            raise SystemExit("no evidence files available; refusing empty closure")
        uploaded = []
        for item in files:
            key = f"{prefix}/{item['relativePath']}"
            command = ["aws", "s3api", "put-object", "--bucket", args.bucket, "--key", key, "--body", str(item["localPath"]), "--expected-bucket-owner", args.expected_account, "--checksum-algorithm", "SHA256", "--if-none-match", "*", "--region", args.region, "--no-cli-pager", "--output", "json"]
            result = run(command, cloud=True)
            response = json.loads(result.stdout)
            version_id = response.get("VersionId")
            if not isinstance(version_id, str) or not version_id or version_id == "null":
                raise SystemExit(f"S3 returned no non-null VersionId for {key}")
            uploaded.append({"key": key, "uri": f"s3://{args.bucket}/{key}", "versionId": version_id, "relativePath": item["relativePath"], "sourceHdfsPath": item.get("sourceHdfsPath"), "bytes": item["bytes"], "sha256": item["sha256"]})
        manifest = {"mode": "pretermination-hdfs-evidence-export", "account": args.expected_account, "region": args.region, "bucket": args.bucket, "runId": args.run_id, "hdfsRoot": args.hdfs_root, "destinationPrefix": prefix, "files": uploaded, "missingSources": missing, "totalBytes": total, "limits": {"maxFiles": MAX_FILES, "maxBytes": MAX_BYTES}, "completeEvidenceClosure": False, "terminalClusterState": "not checked; cluster is expected to be active"}
        manifest_path = spool / "evidence-export-manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        manifest_key = f"{prefix}/evidence-export-manifest.json"
        result = run(["aws", "s3api", "put-object", "--bucket", args.bucket, "--key", manifest_key, "--body", str(manifest_path), "--expected-bucket-owner", args.expected_account, "--checksum-algorithm", "SHA256", "--if-none-match", "*", "--region", args.region, "--no-cli-pager", "--output", "json"], cloud=True)
        manifest_version = json.loads(result.stdout).get("VersionId")
        print(json.dumps({"mode": manifest["mode"], "uploadedFiles": len(uploaded), "missingSources": len(missing), "totalBytes": total, "manifestUri": f"s3://{args.bucket}/{manifest_key}", "manifestVersionId": manifest_version, "completeEvidenceClosure": False, "next": "independently read back every complete S3 object, verify SHA-256/size/version, then confirm actual EMR terminal state before cleanup"}))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
