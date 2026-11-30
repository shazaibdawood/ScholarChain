"""Plan or execute exact-version, hash-verified S3-to-HDFS staging for EMR.

Default mode is offline. Execution requires an already approved EMR cluster context.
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

MAX_OBJECTS = 10000


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def aws_env() -> dict[str, str]:
    env = {**os.environ, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}
    for key in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE", "AWS_EC2_METADATA_DISABLED", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME"):
        env.pop(key, None)
    return env


def run(command: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(command, check=False, capture_output=True, text=True, env=aws_env(), timeout=300)
    if check and result.returncode:
        raise SystemExit(f"command failed ({result.returncode}): {command[0]} {command[1]} …")
    return result


def validate_manifest(manifest: dict[str, object]) -> list[dict[str, object]]:
    if manifest.get("schemaVersion") != 1:
        raise SystemExit("unsupported stage manifest version")
    account = manifest.get("account"); region = manifest.get("region"); bucket = manifest.get("bucket")
    if not isinstance(account, str) or len(account) != 12 or not account.isdigit():
        raise SystemExit("stage manifest account must be 12 digits")
    if not isinstance(region, str) or not region or not isinstance(bucket, str) or not bucket:
        raise SystemExit("stage manifest region/bucket is missing")
    root = manifest.get("hdfsRoot")
    if not isinstance(root, str) or not root.startswith(("hdfs://", "viewfs://")):
        raise SystemExit("stage manifest HDFS root is invalid")
    objects = manifest.get("objects")
    if not isinstance(objects, list) or not objects:
        raise SystemExit("stage manifest objects must be non-empty")
    if len(objects) > MAX_OBJECTS:
        raise SystemExit("stage manifest exceeds 10,000-object request bound")
    total = 0; seen: set[str] = set()
    for item in objects:
        if not isinstance(item, dict): raise SystemExit("invalid stage record")
        uri = urlparse(str(item.get("uri", "")))
        destination = str(item.get("destination", ""))
        relative = PurePosixPath(str(item.get("relativePath", "")))
        sha = str(item.get("sha256", "")); size = item.get("bytes"); version = item.get("versionId")
        if uri.scheme != "s3" or uri.netloc != bucket or not uri.path.startswith("/") or "/../" in uri.path:
            raise SystemExit("stage object URI is outside the bound bucket")
        if not destination.startswith(root.rstrip("/") + "/") or ".." in destination.split("/"):
            raise SystemExit("stage destination escapes the HDFS root")
        if relative.is_absolute() or ".." in relative.parts or not relative.parts:
            raise SystemExit("stage relativePath is unsafe")
        if len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha) or not isinstance(size, int) or size < 0:
            raise SystemExit("stage hash/size is invalid")
        if not isinstance(version, str) or not version or version == "null":
            raise SystemExit("exact S3 VersionId is required for every staged object")
        if destination in seen:
            raise SystemExit("duplicate HDFS destination")
        seen.add(destination); total += size
    limit = manifest.get("maxTotalBytes")
    if not isinstance(limit, int) or total > limit or limit > 2 * 1024 * 1024 * 1024:
        raise SystemExit("stage payload exceeds the bound")
    return objects


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--execute-stage", action="store_true")
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    objects = validate_manifest(manifest)
    commands = []
    for item in objects:
        parsed = urlparse(str(item["uri"]))
        commands.append({"role": item["role"], "uri": item["uri"], "versionId": item["versionId"], "destination": item["destination"], "sha256": item["sha256"], "bytes": item["bytes"], "argvTemplate": ["aws", "s3api", "get-object", "--bucket", parsed.netloc, "--key", parsed.path.lstrip("/"), "--version-id", str(item["versionId"]), "--expected-bucket-owner", manifest["account"], "--region", manifest["region"]]})
    if not args.execute_stage:
        print(json.dumps({"mode": "offline-hdfs-stage-plan", "account": manifest["account"], "region": manifest["region"], "objects": commands, "totalBytes": sum(int(x["bytes"]) for x in objects), "cloudExecution": False}, indent=2))
        return 0
    identity = run(["aws", "sts", "get-caller-identity", "--region", str(manifest["region"]), "--no-cli-pager", "--output", "json"])
    if json.loads(identity.stdout).get("Account") != manifest["account"]:
        raise SystemExit("runtime AWS account does not match stage manifest")
    versioning = run(["aws", "s3api", "get-bucket-versioning", "--bucket", str(manifest["bucket"]), "--expected-bucket-owner", str(manifest["account"]), "--region", str(manifest["region"]), "--no-cli-pager", "--output", "json"])
    if json.loads(versioning.stdout).get("Status") != "Enabled":
        raise SystemExit("S3 bucket versioning is not Enabled")
    completed = []
    with tempfile.TemporaryDirectory(prefix="scholarchain-stage-") as temp:
        base = Path(temp)
        for index, item in enumerate(objects):
            uri = urlparse(str(item["uri"])); downloaded = base / f"{index:06d}.object"; verify_copy = base / f"{index:06d}.readback"
            command = ["aws", "s3api", "get-object", "--bucket", uri.netloc, "--key", uri.path.lstrip("/"), "--version-id", str(item["versionId"]), "--expected-bucket-owner", str(manifest["account"]), "--region", str(manifest["region"]), "--no-cli-pager", "--output", "json", str(downloaded)]
            run(command)
            if downloaded.stat().st_size != item["bytes"] or sha256(downloaded) != item["sha256"]:
                raise SystemExit(f"S3 byte/hash mismatch for role {item['role']}")
            destination = str(item["destination"]); parent = destination.rsplit("/", 1)[0]
            exists = run(["hdfs", "dfs", "-test", "-e", destination], check=False)
            if exists.returncode == 0:
                raise SystemExit(f"refusing to overwrite HDFS destination {destination}")
            run(["hdfs", "dfs", "-mkdir", "-p", parent])
            run(["hdfs", "dfs", "-put", str(downloaded), destination])
            run(["hdfs", "dfs", "-get", destination, str(verify_copy)])
            if verify_copy.stat().st_size != item["bytes"] or sha256(verify_copy) != item["sha256"]:
                raise SystemExit(f"HDFS byte/hash readback mismatch for role {item['role']}")
            completed.append({"role": item["role"], "uri": item["uri"], "versionId": item["versionId"], "destination": destination, "sha256": item["sha256"], "bytes": item["bytes"], "s3ToLocal": "PASS", "hdfsReadback": "PASS"})
    receipt = {"mode": "hdfs-stage-complete", "account": manifest["account"], "region": manifest["region"], "runId": manifest["runId"], "objects": completed, "totalBytes": sum(int(x["bytes"]) for x in objects)}
    args.receipt.parent.mkdir(parents=True, exist_ok=True); args.receipt.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"mode": receipt["mode"], "objects": len(completed), "totalBytes": receipt["totalBytes"], "receipt": str(args.receipt)}))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
