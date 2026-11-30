"""Create an exact-version Ohio HDFS staging manifest from frozen local plans.

Offline only. Requires the final publication receipt, including exact S3
VersionIds; never queries cloud state or creates missing bindings.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from urllib.parse import urlparse


def digest(path: Path) -> tuple[str, int]:
    h = hashlib.sha256(); size = 0
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            size += len(block); h.update(block)
    return h.hexdigest(), size


def build(plan: dict, publication: dict) -> dict:
    account, region, bucket, run_id = (plan.get("accountId"), plan.get("region"), plan.get("bucket"), plan.get("runId"))
    if (publication.get("account"), publication.get("region"), publication.get("bucket"), publication.get("runId")) != (account, region, bucket, run_id):
        raise ValueError("publication identity differs from Ohio staging plan")
    hdfs_root = plan["hdfsRoot"].rstrip("/")
    if not hdfs_root.startswith("hdfs://"):
        raise ValueError("Ohio HDFS root must be hdfs://")
    by_uri = {o.get("uri"): o for o in publication.get("objects", []) if isinstance(o, dict)}
    seen: set[str] = set(); items = []
    repository_root = Path(__file__).resolve().parents[4]

    def add(uri: str, destination: str, local_path: str, sha: str, size: int, role: str) -> None:
        if uri in seen:
            raise ValueError(f"duplicate staged URI: {uri}")
        local = Path(local_path)
        if not local.is_absolute():
            local = repository_root / local
        local_sha, local_size = digest(local)
        if (local_sha, local_size) != (sha, size):
            raise ValueError(f"local artifact changed: {local_path}")
        published = by_uri.get(uri)
        if not published or (published.get("sha256"), published.get("bytes")) != (sha, size):
            raise ValueError(f"publication lacks exact byte binding for {role}: {uri}")
        version = published.get("versionId")
        if not isinstance(version, str) or not version or version == "null":
            raise ValueError(f"publication lacks exact VersionId for {role}: {uri}")
        parsed = urlparse(uri)
        if parsed.scheme != "s3" or parsed.netloc != bucket or not parsed.path.startswith("/runs/" + run_id + "/"):
            raise ValueError(f"object outside exact run prefix: {uri}")
        if not destination.startswith(hdfs_root + "/") or ".." in destination.split("/"):
            raise ValueError(f"unsafe HDFS destination: {destination}")
        items.append({"role": role, "uri": uri, "versionId": version, "destination": destination,
                      "relativePath": destination[len(hdfs_root) + 1:], "sha256": sha, "bytes": size})
        seen.add(uri)

    inp = plan["input"]
    binding_path = Path(inp["inputBindingManifestPath"])
    if not binding_path.is_absolute():
        binding_path = repository_root / binding_path
    binding_sha, _ = digest(binding_path)
    if binding_sha != inp["inputBindingManifestSha256"]:
        raise ValueError("input-binding manifest changed after planning")
    binding = json.loads(binding_path.read_text(encoding="utf-8"))
    selected = binding.get("selection", {}).get("files", [])
    planned_data = {x.get("sourceRelativePath"): x for x in inp["objects"] if "sourceRelativePath" in x}
    if len(selected) != 23 or set(planned_data) != {x.get("sourceRelativePath") for x in selected}:
        raise ValueError("staging plan data selection differs from the exact 23-object input-binding manifest")
    for selected_item in selected:
        obj = planned_data[selected_item["sourceRelativePath"]]
        expected = {
            "sourceLocalPath": selected_item["sourceLocalPath"],
            "destinationS3Uri": selected_item["destinationObjectUri"],
            "sha256": selected_item["sha256"],
            "bytes": selected_item["bytes"],
        }
        for key, value in expected.items():
            if obj[key] != value:
                raise ValueError(f"staging plan differs from input-binding manifest at {obj['sourceRelativePath']}: {key}")
        rel = obj["sourceRelativePath"]
        add(obj["destinationS3Uri"], obj["hdfsPath"], obj["sourceLocalPath"], obj["sha256"], obj["bytes"], "input-file")
    for obj in inp["runtimeConfigArtifacts"]:
        name = obj["destinationObjectUri"].rsplit("/", 1)[1]
        dest = f"{hdfs_root}/input/runtime-config/{name}"
        role = "resolution-manifest" if name == "source-decisions.json" else "policy-manifest"
        add(obj["destinationObjectUri"], dest, obj["path"], obj["sha256"], obj["bytes"], role)
    for obj in inp["supportingManifestAndConfigArtifacts"]:
        dest = obj["hdfsPath"]
        if dest.startswith("localized by "):
            dest = f"{hdfs_root}/input/phase6-config-hdfs.json"
        role = {"source provenance manifest": "source-manifest",
                "immutable input object manifest": "input-manifest",
                "Phase6Main runtime configuration": "config-file"}[obj["role"]]
        add(obj["destinationS3Uri"], dest, obj["sourceLocalPath"], obj["sha256"], obj["bytes"], role)
    rt = plan["runtime"]
    for obj in rt["artifacts"]:
        if obj["purpose"] == "Phase6Main buildHash input":
            add(obj["destinationS3Uri"], plan["hdfs"]["buildManifest"], obj["sourceLocalPath"], obj["sha256"], obj["bytes"], "build-manifest")
        elif obj["purpose"].startswith("YARN Spark archive"):
            add(obj["destinationS3Uri"], plan["hdfs"]["yarnArchive"], obj["sourceLocalPath"], obj["sha256"], obj["bytes"], "yarn-archive")
    code = rt["codeArchive"]
    add(code["destinationS3Uri"], f"{hdfs_root}/runtime/code-root.zip", code["sourceLocalPath"], code["sha256"], code["bytes"], "code-file")
    if len(planned_data) != 23:
        raise ValueError("expected the exact 23 manifest-selected data objects")
    if len(items) > 10000 or sum(x["bytes"] for x in items) > 2 * 1024**3:
        raise ValueError("staged closure exceeds helper bounds")
    return {"schemaVersion": 1, "mode": "ohio-source25-exact-version-hdfs-stage", "account": account,
            "region": region, "bucket": bucket, "runId": run_id, "hdfsRoot": hdfs_root,
            "maxTotalBytes": 2 * 1024**3, "objects": items,
            "requiredRoles": ["input-manifest", "input-file", "source-manifest", "resolution-manifest",
                              "policy-manifest", "build-manifest", "code-file", "yarn-archive", "config-file"],
            "immutabilityRequirement": "all staged source keys must have complete byte-readback and effective freeze before cluster launch"}


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--staging-plan", type=Path, required=True)
    p.add_argument("--publication-manifest", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    result = build(json.loads(a.staging_plan.read_text(encoding="utf-8")),
                   json.loads(a.publication_manifest.read_text(encoding="utf-8")))
    a.output.parent.mkdir(parents=True, exist_ok=True)
    a.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"mode": result["mode"], "objects": len(result["objects"]),
                      "totalBytes": sum(x["bytes"] for x in result["objects"]), "output": str(a.output)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
