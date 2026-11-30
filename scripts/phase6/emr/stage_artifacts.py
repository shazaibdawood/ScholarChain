"""Offline custom-runtime staging plan; never uploads."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from pathlib import Path


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def sha256_directory(path: Path) -> tuple[str, int, int]:
    if not path.is_dir():
        raise SystemExit(f"code root is not a directory: {path}")
    digest = hashlib.sha256()
    file_count = 0
    total_bytes = 0
    for child in sorted(path.rglob("*"), key=lambda item: item.relative_to(path).as_posix()):
        if child.is_symlink():
            raise SystemExit(f"code root contains a symlink: {child}")
        if not child.is_file():
            continue
        relative = child.relative_to(path).as_posix().encode("utf-8")
        digest.update(relative)
        digest.update(b"\0")
        with child.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
                total_bytes += len(block)
        file_count += 1
    return digest.hexdigest(), file_count, total_bytes


def actual_record_count(path: Path) -> tuple[int | None, str]:
    name = path.name.lower()
    if name.endswith((".jsonl", ".ndjson", ".jsonl.gz", ".ndjson.gz", ".gz")):
        opener = gzip.open if name.endswith(".gz") else open
        with opener(path, "rt", encoding="utf-8") as stream:
            return sum(1 for line in stream if line.strip()), "actual-jsonl-lines"
    if name.endswith(".json"):
        with path.open("r", encoding="utf-8") as stream:
            value = json.load(stream)
        if isinstance(value, list):
            return len(value), "actual-json-array"
        if isinstance(value, dict):
            decision_keys = ("accepted", "rejected", "unresolved", "conflicts", "humanQueue")
            decision_lists = [value[key] for key in decision_keys if isinstance(value.get(key), list)]
            if decision_lists:
                return sum(len(candidate) for candidate in decision_lists), "actual-json-decision-arrays"
            for key in ("records", "rows", "items", "decisions", "events"):
                candidate = value.get(key)
                if isinstance(candidate, list):
                    return len(candidate), f"actual-json-{key}"
    return None, "attested-manifest"


def verify_input_manifest(path: Path, source_root: Path, max_bytes: int, max_records: int) -> dict[str, object]:
    manifest = json.loads(path.read_text(encoding="utf-8"))
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise SystemExit("input manifest must contain a non-empty files list")
    total_bytes = 0
    total_records = 0
    verified = []
    for item in files:
        relative = item.get("path")
        expected_bytes = item.get("bytes")
        expected_sha = item.get("sha256")
        rows = item.get("rows")
        if not isinstance(relative, str) or not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise SystemExit(f"invalid input manifest path: {relative}")
        if (
            not isinstance(expected_bytes, int)
            or isinstance(expected_bytes, bool)
            or expected_bytes < 0
            or not isinstance(rows, int)
            or isinstance(rows, bool)
            or rows < 0
            or not isinstance(expected_sha, str)
            or len(expected_sha) != 64
        ):
            raise SystemExit(f"invalid input manifest record: {relative}")
        actual = source_root / relative
        if not actual.is_file() or actual.stat().st_size != expected_bytes or sha256(actual) != expected_sha:
            raise SystemExit(f"input file hash/size mismatch: {relative}")
        total_bytes += expected_bytes
        actual_rows, row_count_mode = actual_record_count(actual)
        if actual_rows is not None and actual_rows != rows:
            raise SystemExit(f"input row count mismatch: {relative}: manifest={rows}, actual={actual_rows}")
        total_records += rows
        verified.append({"path": relative, "bytes": expected_bytes, "rows": rows, "actualRows": actual_rows, "rowCountMode": row_count_mode, "attestedRowCount": actual_rows is None, "sha256": expected_sha})
    if total_bytes > max_bytes:
        raise SystemExit(f"input byte bound exceeded: {total_bytes} > {max_bytes}")
    if total_records > max_records:
        raise SystemExit(f"input record bound exceeded: {total_records} > {max_records}")
    return {"manifest": str(path), "manifestSha256": sha256(path), "sourceRoot": str(source_root), "files": verified, "totalBytes": total_bytes, "totalRecords": total_records, "bounds": {"maxBytes": max_bytes, "maxRecords": max_records}}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--runtime-prefix", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--input-manifest", type=Path, required=True)
    parser.add_argument("--source-root", type=Path)
    parser.add_argument("--source-manifest", type=Path, required=True)
    parser.add_argument("--resolution", type=Path, required=True)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--code-root", type=Path, required=True)
    parser.add_argument("--build-manifest", type=Path, required=True)
    parser.add_argument("--deployment-manifest", type=Path)
    parser.add_argument("--s3-input-prefix")
    parser.add_argument("--hdfs-root", default="hdfs:///tmp/scholarchain-phase6")
    parser.add_argument("--max-input-bytes", type=int, default=1000000)
    parser.add_argument("--max-records", type=int, default=1000)
    parser.add_argument("--execute-upload", action="store_true")
    args = parser.parse_args()
    if args.execute_upload:
        raise SystemExit("cloud upload is intentionally disabled in this offline planning tool")
    if not args.runtime_prefix.startswith("s3://"):
        raise SystemExit("--runtime-prefix must be an s3:// URI")
    for path in (args.manifest, args.bundle, args.config, args.input_manifest, args.source_manifest, args.resolution, args.policy, args.build_manifest):
        if not path.is_file():
            raise SystemExit(f"missing artifact: {path}")
    if args.source_root is None:
        raise SystemExit("--source-root is required with --input-manifest")
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise SystemExit("runtime manifest must contain a non-empty artifacts list")
    for item in artifacts:
        local = Path(item.get("localPath", ""))
        if not local.is_file() or sha256(local) != item.get("sha256"):
            raise SystemExit(f"runtime artifact hash mismatch: {local}")
    input_selection = verify_input_manifest(args.input_manifest, args.source_root, args.max_input_bytes, args.max_records)
    code_root_sha, code_file_count, code_total_bytes = sha256_directory(args.code_root)
    selected_hashes = {
        "bundleSha256": sha256(args.bundle),
        "configSha256": sha256(args.config),
        "inputManifestSha256": sha256(args.input_manifest),
        "sourceManifestSha256": sha256(args.source_manifest),
        "resolutionSha256": sha256(args.resolution),
        "policySha256": sha256(args.policy),
        "buildManifestSha256": sha256(args.build_manifest),
        "codeRootSha256": code_root_sha,
    }
    if not args.hdfs_root.startswith(("hdfs://", "viewfs://")):
        raise SystemExit("--hdfs-root must be an hdfs:// or viewfs:// URI")
    if args.s3_input_prefix and not args.s3_input_prefix.startswith("s3://"):
        raise SystemExit("--s3-input-prefix must be an s3:// URI")
    hdfs_root = args.hdfs_root.rstrip("/")
    source_prefix = args.s3_input_prefix or "s3://REQUIRED_INPUT_BUCKET/REQUIRED_INPUT_PREFIX"
    hdfs_plan = {
        "source": {"uri": source_prefix, "scheme": "s3", "access": "approved-primary-staging-only"},
        "primaryStaging": {"from": source_prefix, "to": f"{hdfs_root}/input", "scheme": "hdfs", "requiresHumanApproval": True},
        "runtimeYarnArchiveStaging": {"from": f"{args.runtime_prefix.rstrip('/')}/spark-yarn-jars-3.5.7-scala2.13.zip", "to": f"{hdfs_root}/spark-yarn-archive.zip", "scheme": "hdfs", "requiresHumanApproval": True, "layout": "159 jar files at archive root"},
        "resolutionPath": f"{hdfs_root}/resolution.json",
        "policyPath": f"{hdfs_root}/policy.json",
        "codeRoot": f"{hdfs_root}/code",
        "sourceManifestPath": f"{hdfs_root}/source-manifest.json",
        "buildPath": f"{hdfs_root}/build-manifest.json",
        "outputRoot": f"{hdfs_root}/output",
        "checkpointDir": f"{hdfs_root}/checkpoints",
        "localConfig": {"sparkSubmitFiles": "phase6-config.json", "applicationArg": "--config phase6-config.json"},
        "configTemplate": {
            "nativeGraphRoot": f"{hdfs_root}/input",
            "resolutionPath": f"{hdfs_root}/resolution.json",
            "policyPath": f"{hdfs_root}/policy.json",
            "codeRoot": f"{hdfs_root}/code",
            "buildPath": f"{hdfs_root}/build-manifest.json",
            "outputRoot": f"{hdfs_root}/output",
            "checkpointDir": f"{hdfs_root}/checkpoints",
            "providedHashes": "omit-or-unavailable; Phase6Main computes observed HDFS hashes",
            "configDistribution": "--files only for phase6-config.json; data/code/build paths remain HDFS",
        },
        "observedHdfsHashes": {
            "algorithm": "Phase6IO.sha256Path",
            "sourceHash": "unavailable",
            "resolutionHash": "unavailable",
            "policyHash": "unavailable",
            "codeHash": "unavailable",
            "buildHash": "unavailable",
            "recordedBy": "Phase6Main run manifest",
        },
        "observedHdfsRunManifestPath": f"{hdfs_root}/run-manifest.json",
        "forbiddenSchemes": ["s3a", "s3n"],
        "uploadIntegrity": {
            "algorithm": "sha256-raw-file-bytes-v1",
            "sealedInputManifest": {"path": str(args.input_manifest), "sha256": selected_hashes["inputManifestSha256"]},
            "rawSelectedFileHashes": selected_hashes,
            "stagingCodeRootHashAlgorithm": "sha256-relative-path-nul-bytes-v1",
            "stagingCodeRootFileCount": code_file_count,
            "stagingCodeRootBytes": code_total_bytes,
            "notInterchangeableWithPhase6IO": True,
        },
    }
    hdfs_plan["inputManifestSha256"] = input_selection["manifestSha256"]
    hdfs_plan["inputManifestPath"] = f"{hdfs_root}/input-manifest.json"
    hdfs_plan["selectedEvidenceStaging"] = [
        {"name": "inputManifest", "from": f"{source_prefix}/input-manifest.json", "to": hdfs_plan["inputManifestPath"], "sha256": selected_hashes["inputManifestSha256"], "kind": "file"},
        {"name": "sourceManifest", "from": f"{source_prefix}/source-manifest.json", "to": hdfs_plan["sourceManifestPath"], "sha256": selected_hashes["sourceManifestSha256"], "kind": "file"},
        {"name": "resolution", "from": f"{source_prefix}/resolution.json", "to": hdfs_plan["resolutionPath"], "sha256": selected_hashes["resolutionSha256"], "kind": "file"},
        {"name": "policy", "from": f"{source_prefix}/policy.json", "to": hdfs_plan["policyPath"], "sha256": selected_hashes["policySha256"], "kind": "file"},
        {"name": "codeRoot", "from": f"{source_prefix}/code/", "to": hdfs_plan["codeRoot"], "sha256": selected_hashes["codeRootSha256"], "hashAlgorithm": "sha256-path-nul-bytes-v1", "kind": "directory"},
        {"name": "buildManifest", "from": f"{source_prefix}/build-manifest.json", "to": hdfs_plan["buildPath"], "sha256": selected_hashes["buildManifestSha256"], "kind": "file"},
    ]
    deployment_manifest = dict(manifest)
    deployment_manifest.update(selected_hashes)
    deployment_manifest.update({
        "sealedDeploymentManifest": True,
        "runtimeClosureManifestSha256": sha256(args.manifest),
        "hashSemantics": {
            "rawFileSha256": "upload-integrity attestation over selected local bytes",
            "stagingCodeRootSha256": "sha256-relative-path-nul-bytes-v1; not Phase6IO codeHash",
            "phase6IOHash": "Phase6IO.sha256Path over observed HDFS paths; computed by Phase6Main",
            "configProvidedHashes": "omitted from phase6-config.json or set unavailable so Phase6Main computes actual HDFS hashes",
        },
        "inputManifestPath": str(args.input_manifest),
        "sourceManifestPath": str(args.source_manifest),
        "resolutionPath": str(args.resolution),
        "policyPath": str(args.policy),
        "codeRoot": {"path": str(args.code_root), "sha256": code_root_sha, "hashAlgorithm": "sha256-path-nul-bytes-v1", "fileCount": code_file_count, "totalBytes": code_total_bytes},
        "buildManifestPath": str(args.build_manifest),
    })
    deployment_manifest_path = args.deployment_manifest or args.output.parent / "deployment-manifest.json"
    deployment_manifest_path.parent.mkdir(parents=True, exist_ok=True)
    deployment_manifest_path.write_text(json.dumps(deployment_manifest, indent=2) + "\n", encoding="utf-8")
    plan = {
        "mode": "offline-stage-plan",
        "runtimePrefix": args.runtime_prefix,
        "manifest": {"path": str(deployment_manifest_path), "sha256": sha256(deployment_manifest_path)},
        "runtimeClosureManifest": {"path": str(args.manifest), "sha256": sha256(args.manifest)},
        "sealedDeploymentManifest": {"path": str(deployment_manifest_path), "sha256": sha256(deployment_manifest_path)},
        "bundle": {"path": str(args.bundle), "sha256": selected_hashes["bundleSha256"]},
        "config": {"path": str(args.config), "sha256": selected_hashes["configSha256"]},
        "selectedHashes": selected_hashes,
        "artifacts": artifacts,
        "cloudExecution": False,
        "inputSelection": input_selection,
        "hdfsPlan": hdfs_plan,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"mode": plan["mode"], "output": str(args.output), "cloudExecution": False}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
