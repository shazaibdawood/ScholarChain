"""Build a version-bound HDFS stage manifest from the accepted offline stage plan.

This is local-only. It reads no credentials and performs no S3/HDFS operations.
The generated manifest must itself be independently reviewed, sealed and frozen.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
from urllib.parse import urlparse

SHA256 = re.compile(r"^[0-9a-f]{64}$")


def file_hash(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
            size += len(block)
    return digest.hexdigest(), size


def directory_hash(path: Path) -> tuple[str, list[dict[str, object]]]:
    digest = hashlib.sha256()
    files: list[dict[str, object]] = []
    for child in sorted(path.rglob("*"), key=lambda p: p.relative_to(path).as_posix()):
        if child.is_symlink():
            raise SystemExit(f"symlink in staged code tree: {child}")
        if not child.is_file():
            continue
        relative = child.relative_to(path).as_posix()
        sha, size = file_hash(child)
        digest.update(relative.encode("utf-8")); digest.update(b"\0")
        with child.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        files.append({"relativePath": relative, "localPath": str(child), "sha256": sha, "bytes": size})
    return digest.hexdigest(), files


def safe_relative(value: str) -> str:
    path = PurePosixPath(value)
    if path.is_absolute() or not path.parts or ".." in path.parts or "\\" in value or ":" in value:
        raise SystemExit(f"unsafe relative path: {value}")
    return path.as_posix()


def join_hdfs(root: str, relative: str) -> str:
    parsed = urlparse(root)
    if parsed.scheme not in {"hdfs", "viewfs"}:
        raise SystemExit("HDFS root must use hdfs:// or viewfs://")
    return root.rstrip("/") + "/" + safe_relative(relative)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage-plan", type=Path, required=True)
    parser.add_argument("--runtime-manifest", type=Path, required=True)
    parser.add_argument("--publication-manifest", type=Path, required=True)
    parser.add_argument("--source-prefix", required=True)
    parser.add_argument("--expected-account", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--code-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]{12}", args.expected_account):
        raise SystemExit("expected-account must be 12 digits")
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", args.run_id):
        raise SystemExit("run-id is invalid")
    source = urlparse(args.source_prefix)
    if source.scheme != "s3" or not source.netloc or ".." in source.path.split("/"):
        raise SystemExit("source-prefix must be a concrete s3://bucket/prefix")
    plan = json.loads(args.stage_plan.read_text(encoding="utf-8"))
    runtime = json.loads(args.runtime_manifest.read_text(encoding="utf-8"))
    publication = json.loads(args.publication_manifest.read_text(encoding="utf-8"))
    if publication.get("account") != args.expected_account or publication.get("region") != args.region or publication.get("runId") != args.run_id:
        raise SystemExit("publication account/region/run binding mismatch")
    if publication.get("bucket") != source.netloc:
        raise SystemExit("source prefix must use the publication bucket authorized by the candidate EC2 role")
    runtime_prefix = runtime.get("runtimePrefix")
    runtime = urlparse(runtime_prefix) if isinstance(runtime_prefix, str) else None
    if runtime is None or runtime.scheme != "s3" or runtime.netloc != source.netloc or not runtime.path.strip("/") or runtime.query or runtime.fragment:
        raise SystemExit("runtimePrefix must be a concrete prefix in the publication bucket")
    source_prefix = args.source_prefix.rstrip("/")
    if not plan.get("hdfsPlan") or not isinstance(plan.get("inputSelection", {}).get("files"), list):
        raise SystemExit("stage plan is missing HDFS or input-selection closure")
    hdfs = plan["hdfsPlan"]
    root = hdfs["nativeGraphRoot"] if "nativeGraphRoot" in hdfs else hdfs.get("primaryStaging", {}).get("to", "")
    if not root:
        # The stage plan's config template is the authoritative path binding.
        root = hdfs.get("configTemplate", {}).get("nativeGraphRoot", "")
    if not root.startswith(("hdfs://", "viewfs://")):
        raise SystemExit("stage plan lacks a concrete HDFS input root")
    hdfs_root = root.rsplit("/input", 1)[0]
    published: dict[str, dict[str, object]] = {}
    for item in publication.get("objects", []):
        uri = item.get("uri")
        if isinstance(uri, str):
            published[uri] = item
    objects: list[dict[str, object]] = []

    def add(uri: str, destination: str, role: str, sha: str, size: int, relative: str) -> None:
        record = published.get(uri)
        if not record:
            raise SystemExit(f"publication does not contain required {role}: {uri}")
        if record.get("sha256", "").lower() != sha.lower() or record.get("bytes") != size:
            raise SystemExit(f"publication binding mismatch for {role}: {uri}")
        version_id = record.get("versionId")
        if not isinstance(version_id, str) or not version_id or version_id == "null":
            raise SystemExit(f"publication has no versionId for {uri}")
        objects.append({"role": role, "uri": uri, "versionId": version_id, "destination": destination, "relativePath": relative, "sha256": sha, "bytes": size})

    selection = plan["inputSelection"]
    input_manifest = Path(selection["manifest"])
    input_sha, input_size = file_hash(input_manifest)
    add(f"{source_prefix}/input-manifest.json", f"{hdfs_root}/input-manifest.json", "input-manifest", input_sha, input_size, "input-manifest.json")
    source_root = Path(selection["sourceRoot"])
    for item in selection["files"]:
        rel = safe_relative(item["path"])
        path = source_root / Path(rel)
        sha, size = file_hash(path)
        if sha != item["sha256"] or size != item["bytes"]:
            raise SystemExit(f"input selection changed after planning: {rel}")
        add(f"{source_prefix}/{rel}", join_hdfs(hdfs_root, f"input/{rel}"), "input-file", sha, size, f"input/{rel}")
    deployment_path = Path(plan["manifest"]["path"])
    deployment = json.loads(deployment_path.read_text(encoding="utf-8"))
    selected = hdfs.get("selectedEvidenceStaging", [])
    named = {item.get("name"): item for item in selected}
    for name, role, local_path, relative in [
        ("sourceManifest", "source-manifest", Path(deployment["sourceManifestPath"]), "source-manifest.json"),
        ("resolution", "resolution-manifest", Path(deployment["resolutionPath"]), "resolution.json"),
        ("policy", "policy-manifest", Path(deployment["policyPath"]), "policy.json"),
        ("buildManifest", "build-manifest", Path(deployment["buildManifestPath"]), "build-manifest.json"),
    ]:
        entry = named.get(name)
        if not entry:
            raise SystemExit(f"stage plan lacks {name} binding")
        sha, size = file_hash(local_path)
        add(entry["from"], join_hdfs(hdfs_root, relative), role, sha, size, relative)
    code_hash, code_files = directory_hash(args.code_root)
    if code_hash != deployment["codeRoot"]["sha256"]:
        raise SystemExit("code root changed after offline stage plan")
    for item in code_files:
        rel = item["relativePath"]
        add(f"{source_prefix}/code/{rel}", join_hdfs(hdfs_root, f"code/{rel}"), "code-file", item["sha256"], item["bytes"], f"code/{rel}")
    yarn = [item for item in runtime.get("artifacts", []) if item.get("kind") == "yarnArchive"]
    if len(yarn) != 1:
        raise SystemExit("runtime manifest must bind exactly one YARN archive")
    yarn_item = yarn[0]
    local_yarn = Path(yarn_item["localPath"])
    yarn_sha, yarn_size = file_hash(local_yarn)
    if yarn_sha != yarn_item["sha256"]:
        raise SystemExit("YARN archive changed after runtime sealing")
    yarn_uri = hdfs["runtimeYarnArchiveStaging"]["from"]
    if yarn_uri != yarn_item.get("uri"):
        raise SystemExit("YARN S3 URI differs between the runtime manifest and HDFS plan")
    add(yarn_uri, hdfs["runtimeYarnArchiveStaging"]["to"], "yarn-archive", yarn_sha, yarn_size, "spark-yarn-archive.zip")
    if not objects:
        raise SystemExit("empty HDFS staging closure")
    result = {
        "schemaVersion": 1,
        "mode": "hdfs-stage-manifest-candidate",
        "account": args.expected_account,
        "region": args.region,
        "bucket": source.netloc,
        "runId": args.run_id,
        "sourcePrefix": args.source_prefix,
        "runtimePrefix": runtime_prefix,
        "hdfsRoot": hdfs_root,
        "maxTotalBytes": 2 * 1024 * 1024 * 1024,
        "objects": objects,
        "requiredRoles": ["input-manifest", "input-file", "source-manifest", "resolution-manifest", "policy-manifest", "build-manifest", "code-file", "yarn-archive"],
        "hashAlgorithm": "sha256",
        "immutabilityRequirement": "every input/runtime URI must be byte-read-back and frozen before EMR staging; VersionId is exact per object",
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"mode": result["mode"], "objects": len(objects), "bytes": sum(int(x["bytes"]) for x in objects), "output": str(args.output)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
