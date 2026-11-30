from __future__ import annotations
import argparse
import hashlib
import json
import re
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

RAW_ROLES = ("dblp-input", "openalex-input", "crossref-input", "orcid-input")
SIDECAR_ROLES = ("dblp-sidecar", "openalex-sidecar", "crossref-sidecar", "orcid-sidecar")
MANIFEST_ROLE = "input-manifest"
JAR_ROLES = ("phase4-hadoop-jar", "phase6-spark-jar")
REQUIRED_ROLES = RAW_ROLES + SIDECAR_ROLES + (MANIFEST_ROLE,) + JAR_ROLES
MAX_OBJECT_BYTES = 2 * 1024**3
MAX_TOTAL_STAGE_BYTES = 2 * 1024**3
MAX_JSON_OBJECT_BYTES = 2 * 1024**2

class StageInputError(ValueError):
    pass

def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()

def local_object_path(receipt_path: Path, item: dict, *, retain: bool = False) -> Path:
    local = item.get("localPath")
    if not isinstance(local, str) or not local or "\\" in local:
        fail("publication record lacks a safe relative localPath")
    rel = PurePosixPath(local)
    if rel.is_absolute() or any(p in ("", ".", "..") for p in rel.parts):
        fail("publication localPath escapes its receipt directory")
    base = receipt_path.resolve().parent
    path = (base / Path(*rel.parts)).resolve()
    if base not in path.parents or path.is_symlink() or not path.is_file():
        fail("publication local object is missing or escapes the receipt directory")
    expected_size = item["bytes"]
    actual_size = path.stat().st_size
    if actual_size != expected_size:
        fail("local object file size differs from its published byte count")
    if actual_size > MAX_OBJECT_BYTES:
        fail("local object exceeds the per-object byte limit")
    if retain and actual_size > MAX_JSON_OBJECT_BYTES:
        fail("metadata object exceeds the bounded JSON object limit")
    return path

def hash_local_object(path: Path, item: dict, *, retain: bool = False,
                      max_bytes: int = MAX_TOTAL_STAGE_BYTES) -> tuple[str, int, bytes | None]:
    expected_size = item["bytes"]
    digest = hashlib.sha256()
    chunks: list[bytes] | None = [] if retain else None
    total = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            total += len(chunk)
            if total > MAX_OBJECT_BYTES or total > max_bytes:
                fail("local object exceeds the remaining bounded aggregate read allowance")
            if retain and total > MAX_JSON_OBJECT_BYTES:
                fail("metadata object exceeds the bounded JSON object limit")
            digest.update(chunk)
            if chunks is not None:
                chunks.append(chunk)
    if total != expected_size or digest.hexdigest() != item["sha256"]:
        fail("local object bytes differ from published size/hash")
    return digest.hexdigest(), total, b"".join(chunks) if chunks is not None else None

def fail(message: str) -> None:
    raise StageInputError(message)

def parse_uri(value: object, *, bucket: str, prefix: str | None = None) -> tuple[str, str]:
    if not isinstance(value, str) or "%" in value:
        fail("object URI is not a canonical S3 URI")
    parsed = urlsplit(value)
    if parsed.scheme != "s3" or parsed.netloc != bucket or parsed.query or parsed.fragment or parsed.username or parsed.password:
        fail("object URI bucket or shape differs from reviewed binding")
    key = parsed.path.lstrip("/")
    if not key or "//" in key or any(p in ("", ".", "..") for p in key.split("/")) or "*" in key or "?" in key:
        fail("object key is not a concrete safe key")
    if prefix is not None and not key.startswith(prefix):
        fail("object key is outside the approved role prefix")
    if value != f"s3://{bucket}/{key}":
        fail("object URI is not canonical")
    return bucket, key

def bounded_read(path: Path, maximum: int, label: str) -> bytes:
    size = path.stat().st_size
    if size <= 0 or size > maximum:
        fail(f"{label} is empty or exceeds its {maximum}-byte limit")
    with path.open("rb") as stream:
        raw = stream.read(maximum + 1)
    if len(raw) != size or len(raw) > maximum:
        fail(f"{label} changed or exceeded its byte limit while being read")
    return raw

def build(config_path: Path, receipt_path: Path, *, run_id: str, account: str,
          region: str, raw_bucket: str, artifact_bucket: str, hdfs_root: str) -> dict:
    if not re.fullmatch(r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", run_id):
        fail("run id must be run- followed by a lowercase UUIDv4")
    if not re.fullmatch(r"[0-9]{12}", account) or region != "us-east-2":
        fail("account and Ohio region must be explicit reviewed inputs")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", raw_bucket) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", artifact_bucket) or raw_bucket == artifact_bucket:
        fail("distinct concrete raw and artifact bucket names are required")
    if not hdfs_root.startswith("hdfs:///") or ".." in hdfs_root.split("/"):
        fail("HDFS root must be an absolute HDFS path")
    config_raw = bounded_read(config_path, 1024 * 1024, "configuration")
    try:
        config = json.loads(config_raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        fail("configuration must be UTF-8 JSON")
    if not isinstance(config, dict) or config.get("runId") != run_id:
        fail("configuration runId must equal the explicit run-UUIDv4")
    config_fields = {
        "dblp-input": "dblpInput", "openalex-input": "openAlexInput",
        "crossref-input": "crossrefInput", "orcid-input": "orcidInput",
        "dblp-sidecar": "dblpSidecar", "openalex-sidecar": "openAlexSidecar",
        "crossref-sidecar": "crossrefSidecar", "orcid-sidecar": "orcidSidecar",
        "input-manifest": "inputManifest",
    }
    if any(not isinstance(config.get(field), str) or not config[field] for field in config_fields.values()):
        fail("configuration lacks one or more required source, sidecar, or manifest fields")
    receipt_raw = bounded_read(receipt_path, 2 * 1024 * 1024, "publication receipt")
    try:
        receipt = json.loads(receipt_raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        fail("publication receipt must be UTF-8 JSON")
    if not isinstance(receipt, dict) or (receipt.get("account"), receipt.get("region"), receipt.get("runId")) != (account, region, run_id):
        fail("publication receipt account/region/run binding mismatch")
    objects = receipt.get("objects")
    if not isinstance(objects, list) or len(objects) != len(REQUIRED_ROLES):
        fail("publication receipt must contain exactly the 11 required role records")
    by_role: dict[str, dict] = {}
    for item in objects:
        if not isinstance(item, dict) or item.get("role") not in REQUIRED_ROLES or item["role"] in by_role:
            fail("publication receipt contains an unknown or duplicate role")
        uri, version, digest, size = item.get("uri"), item.get("versionId"), item.get("sha256"), item.get("bytes")
        if not isinstance(version, str) or not version or version == "null": fail("exact published VersionId is required")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest): fail("lowercase SHA-256 is required")
        if not isinstance(size, int) or isinstance(size, bool) or size < 0 or size > MAX_OBJECT_BYTES: fail("bounded object byte count is required")
        by_role[item["role"]] = item
    if set(by_role) != set(REQUIRED_ROLES):
        fail("publication receipt omits one or more required roles")
    declared_total = sum(by_role[role]["bytes"] for role in REQUIRED_ROLES)
    if declared_total > MAX_TOTAL_STAGE_BYTES:
        fail("all 11 published objects exceed the 2 GiB aggregate bound")
    for role in RAW_ROLES:
        parse_uri(by_role[role]["uri"], bucket=raw_bucket)
    for role in SIDECAR_ROLES + (MANIFEST_ROLE,) + JAR_ROLES:
        parse_uri(by_role[role]["uri"], bucket=artifact_bucket, prefix="artifacts/")
    # Validate and stream-hash every object before retaining only small JSON metadata.
    verified: dict[str, tuple[str, int, bytes | None]] = {}
    json_roles = set(SIDECAR_ROLES + (MANIFEST_ROLE,))
    object_paths = {role: local_object_path(receipt_path, by_role[role], retain=role in json_roles)
                    for role in REQUIRED_ROLES}
    actual_total = sum(object_paths[role].stat().st_size for role in REQUIRED_ROLES)
    if actual_total > MAX_TOTAL_STAGE_BYTES:
        fail("all 11 local objects exceed the 2 GiB aggregate read bound")
    remaining = MAX_TOTAL_STAGE_BYTES
    for role in REQUIRED_ROLES:
        item = by_role[role]
        verified[role] = hash_local_object(object_paths[role], item, retain=role in json_roles,
                                           max_bytes=remaining)
        remaining -= verified[role][1]
    raw_objects = {role: verified[role][2] for role in json_roles}
    for data_role, side_role in zip(RAW_ROLES, SIDECAR_ROLES):
        try:
            side = json.loads(raw_objects[side_role].decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            fail(f"{side_role} is not UTF-8 JSON")
        source_digest, source_size, _ = verified[data_role]
        if (side.get("output_sha256"), side.get("output_bytes")) != (source_digest, source_size):
            fail(f"{side_role} does not hash-bind its corresponding exact input bytes")
        if not isinstance(side.get("retrieved_at"), str) or not isinstance(side.get("source_url"), str) or not (side.get("runId") or side.get("source_run_id")):
            fail(f"{side_role} lacks source provenance fields")
    try:
        run_manifest = json.loads(raw_objects[MANIFEST_ROLE].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        fail("input-manifest object is not UTF-8 JSON")
    if (not isinstance(run_manifest, dict) or set(run_manifest) != {"schemaVersion", "recordType", "runId", "sourceSelection", "inputs"} or
        run_manifest.get("schemaVersion") != 1 or run_manifest.get("recordType") != "scholarchain-phase4-input-closure-v1" or
        run_manifest.get("runId") != run_id or not isinstance(run_manifest.get("sourceSelection"), str) or not run_manifest["sourceSelection"].strip()):
        fail("input manifest must be the exact per-run Phase4 closure schema, not the historical dataset catalog")
    inputs = run_manifest.get("inputs")
    if not isinstance(inputs, list) or len(inputs) != len(RAW_ROLES):
        fail("input manifest must bind exactly the four Phase4 source roles")
    by_input_role = {item.get("role"): item for item in inputs if isinstance(item, dict)}
    if set(by_input_role) != set(RAW_ROLES) or len(by_input_role) != len(inputs):
        fail("input manifest source roles are incomplete, duplicate, or unexpected")
    for source_role, sidecar_role in zip(RAW_ROLES, SIDECAR_ROLES):
        src = by_role[source_role]; side = by_role[sidecar_role]; record = by_input_role[source_role]
        expected = {"role": source_role, "uri": src["uri"], "versionId": src["versionId"],
                    "sha256": src["sha256"], "bytes": src["bytes"], "sidecarUri": side["uri"],
                    "sidecarVersionId": side["versionId"], "sidecarSha256": side["sha256"],
                    "sidecarBytes": side["bytes"]}
        if set(record) != set(expected) or record != expected:
            fail(f"input manifest source/sidecar binding mismatch for {source_role}")
    hdfs_root = hdfs_root.rstrip("/") + "/" + run_id
    raw_prefix = f"{hdfs_root}/input/source/"
    artifact_prefix = f"{hdfs_root}/input/provenance/"
    destinations: dict[str, str] = {}
    plans = []
    grand_total = sum(by_role[r]["bytes"] for r in RAW_ROLES + SIDECAR_ROLES + (MANIFEST_ROLE,))
    if grand_total > MAX_TOTAL_STAGE_BYTES: fail("all staged objects exceed the 2 GiB total bound")
    for bucket, roles, prefix in ((raw_bucket, RAW_ROLES, raw_prefix), (artifact_bucket, SIDECAR_ROLES + (MANIFEST_ROLE,), artifact_prefix)):
        staged = []
        total = 0
        for role in roles:
            item = by_role[role]
            parsed_key = urlsplit(item["uri"]).path.lstrip("/")
            suffix = role + "." + parsed_key.rsplit("/", 1)[-1]
            destination = prefix + suffix
            destinations[role] = destination
            total += item["bytes"]
            staged.append({"role": role, "uri": item["uri"], "versionId": item["versionId"], "destination": destination,
                           "relativePath": destination[len((hdfs_root + "/")):], "sha256": item["sha256"], "bytes": item["bytes"]})
        if total > MAX_TOTAL_STAGE_BYTES: fail("staged objects exceed the 2 GiB total bound")
        plans.append({"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage", "account": account,
                      "region": region, "bucket": bucket, "runId": run_id,
                      "hdfsRoot": hdfs_root, "maxTotalBytes": MAX_TOTAL_STAGE_BYTES, "objects": staged})
    rendered_config = dict(config)
    for role, field in config_fields.items():
        rendered_config[field] = destinations[role]
    rendered_config_raw = (json.dumps(rendered_config, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    return {"mode": "phase4-hdfs-stage-plan", "cloudExecution": False, "runId": run_id,
            "configTemplateSha256": sha256_bytes(config_raw), "configTemplateBytes": len(config_raw),
            "publicationReceiptSha256": sha256_bytes(receipt_raw),
            "renderedConfigBytes": rendered_config_raw,
            "hadoopStepBinding": {"jarRole": "phase4-hadoop-jar", "mainClass": "edu.uic.scholarchain.hadoop.Phase4Main",
                                  "configObjectUriPendingPublication": True},
            "stager": "existing scripts/phase6/emr/ohio-candidate-20261112/stage_hdfs_bundle.py",
            "stagerInvocations": [],
            "stagingManifests": plans,
            "rawObjectArns": [f"arn:aws:s3:::{raw_bucket}/{urlsplit(by_role[r]['uri']).path.lstrip('/')}" for r in RAW_ROLES],
            "jarBindings": [{"role": r, "uri": by_role[r]["uri"], "versionId": by_role[r]["versionId"], "sha256": by_role[r]["sha256"], "bytes": by_role[r]["bytes"]} for r in JAR_ROLES]}

def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--publication-receipt", type=Path, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--account", required=True)
    p.add_argument("--region", required=True)
    p.add_argument("--raw-bucket", required=True)
    p.add_argument("--artifact-bucket", required=True)
    p.add_argument("--hdfs-root", required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    result = build(a.config, a.publication_receipt, run_id=a.run_id, account=a.account, region=a.region,
                   raw_bucket=a.raw_bucket, artifact_bucket=a.artifact_bucket, hdfs_root=a.hdfs_root)
    output_dir = a.output.parent
    raw_manifest = output_dir / f"{a.run_id}-raw-stage-manifest.json"
    artifact_manifest = output_dir / f"{a.run_id}-artifact-stage-manifest.json"
    raw_receipt = output_dir / f"{a.run_id}-raw-stage-receipt.json"
    artifact_receipt = output_dir / f"{a.run_id}-artifact-stage-receipt.json"
    rendered_config_path = output_dir / f"{a.run_id}-hadoop-config.json"
    paths = [a.output, raw_manifest, artifact_manifest, raw_receipt, artifact_receipt, rendered_config_path]
    if any(path.exists() or path.is_symlink() for path in paths):
        fail("output plan, stage manifest, or receipt path already exists")
    output_dir.mkdir(parents=True, exist_ok=True)
    stage_manifest_paths = (raw_manifest, artifact_manifest)
    receipt_paths = (raw_receipt, artifact_receipt)
    rendered_config_raw = result.pop("renderedConfigBytes")
    with rendered_config_path.open("xb") as stream:
        stream.write(rendered_config_raw)
    config_digest = sha256_bytes(rendered_config_raw)
    result["renderedConfig"] = {"path": str(rendered_config_path), "sha256": config_digest,
                                "bytes": len(rendered_config_raw), "publicationRequiredBeforeSubmit": True}
    result["hadoopStepBinding"].update({"configSha256": config_digest,
                                        "configBytes": len(rendered_config_raw),
                                        "argsAfterConfigPublication": ["<exact-published-config-uri>", config_digest,
                                                                         str(len(rendered_config_raw))]})
    result["stagerInvocations"] = [{
        "argv": ["python3", "scripts/phase6/emr/ohio-candidate-20261112/stage_hdfs_bundle.py",
                 "--manifest", str(stage_manifest_paths[i]), "--receipt", str(receipt_paths[i]), "--execute-stage"],
        "bucket": plan["bucket"], "objects": len(plan["objects"]), "preparedOnly": True
    } for i, plan in enumerate(result["stagingManifests"])]
    for path, manifest in zip(stage_manifest_paths, result["stagingManifests"]):
        with path.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(manifest, stream, indent=2)
            stream.write("\n")
    result["cloudExecution"] = False
    with a.output.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")
    print(json.dumps({"mode": result["mode"], "objects": sum(len(x["objects"]) for x in result["stagingManifests"]),
                      "buckets": len(result["stagingManifests"]), "configSha256": result["renderedConfig"]["sha256"],
                      "cloudExecution": False, "stagingInvocationsPrepared": len(result["stagerInvocations"])}))
    return 0
if __name__ == "__main__": raise SystemExit(main())


