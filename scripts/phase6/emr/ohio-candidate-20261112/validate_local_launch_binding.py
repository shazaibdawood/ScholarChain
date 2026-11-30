"""Offline verification of the already-read-back Ohio Phase 6 launch seal."""
from __future__ import annotations

import hashlib
import json
import os
import re
from collections import Counter
from pathlib import Path

ACCOUNT = "001531385091"
REGION = "us-east-2"
PROFILE = "scholarchain-readiness"
BUCKET = "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001"
RUN_ID = "p6s25-ohio-1112"
EXPECTED_VERSIONS = {
    "hdfs-stage-manifest": ("xKLeg4D0q9HqHR3lH8Et5K1jdWikQgkr", "425d7954504a6c2c4e57464e4b0e323cca4b9078a9802fa34d6bae3257b38e65"),
    "runtime-closure-manifest": (".Ay7RbcqyWCPE3RntpdTIiVOXQLBeZtV", "bf3774269e9a338ec426c0fe8ab895acfd1efad59343b1189ef3890a0a38641d"),
    "sealed-deployment-manifest": ("Rwc5BphDEvKT90xW_Gy6gwwqG998f6Cw", "7a320150a777fc3bf7089f28e30b8e314f15721d72fdf3f4d48344ae2fc15576"),
}
EXPECTED_RECEIPT_SHA256 = "aaf4135a4156d34b2890547fa01c2b9ebe174c9db e0d620512a0399a0d5942a6".replace(" ", "")


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def load_repair_extension(publication: dict, proposal_input: str | None = None,
                          proposal_sha_input: str | None = None,
                          binding_input: str | None = None,
                          binding_sha_input: str | None = None,
                          source_commit_input: str | None = None) -> dict | None:
    """Verify the optional append-only repair bootstrap proof.

    The existing 48-object publication and receipt checks remain authoritative
    and unchanged. This extension supplies one separately sealed replacement
    bootstrap object; it does not mutate or reinterpret the base publication.
    """
    proposal_env = ("SCHOLARCHAIN_BOOTSTRAP_REPAIR_PROPOSAL_PATH",
                    "SCHOLARCHAIN_BOOTSTRAP_REPAIR_PROPOSAL_SHA256")
    binding_env = ("SCHOLARCHAIN_BOOTSTRAP_REPAIR_BINDING_PATH",
                   "SCHOLARCHAIN_BOOTSTRAP_REPAIR_BINDING_SHA256")
    values = (proposal_input or os.environ.get(proposal_env[0]),
              proposal_sha_input or os.environ.get(proposal_env[1]),
              binding_input or os.environ.get(binding_env[0]),
              binding_sha_input or os.environ.get(binding_env[1]))
    present = [value is not None for value in values]
    if not any(present):
        return None
    require(all(present), "repair publication requires all proposal/binding path and hash inputs")
    proposal_path = Path(values[0]).resolve(strict=True)
    binding_path = Path(values[2]).resolve(strict=True)
    proposal_hash = values[1].lower()
    binding_hash = values[3].lower()
    project_root = proposal_path.parents[4]
    require(proposal_path == (project_root / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json").resolve(strict=True),
            "repair proposal must use the exact source-controlled approved proposal path")
    require(proposal_hash == "db02ef4ad4ca2b5617046688333e9902202fcee403752c61a02f0b2f07085f3a" and
            re.fullmatch(r"[0-9a-f]{64}", proposal_hash) is not None and
            digest(proposal_path) == proposal_hash, "repair proposal SHA-256 mismatch")
    require(re.fullmatch(r"[0-9a-f]{64}", binding_hash) is not None and
            digest(binding_path) == binding_hash, "repair publication binding SHA-256 mismatch")
    proposal = json.loads(proposal_path.read_text(encoding="utf-8"))
    binding = json.loads(binding_path.read_text(encoding="utf-8"))
    source_commit = (source_commit_input or os.environ.get("SCHOLARCHAIN_BOOTSTRAP_REPAIR_SOURCE_COMMIT", "")).lower()
    require(re.fullmatch(r"[0-9a-f]{40}", source_commit) is not None,
            "exact approved repair source commit is required")
    fixed = {"schemaVersion": 1, "kind": "phase6-bootstrap-repair-publication",
             "account": ACCOUNT, "region": REGION, "profile": PROFILE, "bucket": BUCKET,
             "runId": RUN_ID, "basePublicationSha256": "7fd454ea41618bf445da8fec2ae8cc252c874c5658b7b19e681eb0361affa470",
             "baseReceiptSha256": EXPECTED_RECEIPT_SHA256,
             "previousFreezeCanonicalSha256": "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693",
             "effectiveFreezeCanonicalSha256": "79196b2cf4a795d10b13d18e0eb69d9ac752cf4700549b9a087ae7225c417a1d",
             "encryptionRecipePath": "docs/agent-runs/phase-06/emr-repair-20261113/encryption-recipe.json",
             "encryptionRecipeSha256": "3986035b0ba251f55142ad25e4e47e5bda2a1924ccda629cc0242d4f5a3872fb"}
    for key, expected in fixed.items():
        require(proposal.get(key) == expected, f"repair proposal {key} binding mismatch")
    obj = proposal.get("object")
    require(re.fullmatch(r"[0-9a-f]{64}", str(proposal.get("previousFreezeCanonicalSha256", ""))) is not None and
            re.fullmatch(r"[0-9a-f]{64}", str(proposal.get("effectiveFreezeCanonicalSha256", ""))) is not None,
            "repair proposal freeze hashes are invalid")
    require(isinstance(obj, dict) and obj.get("role") == "bootstrap-repair" and
            obj.get("key", "").startswith(f"runs/{RUN_ID}/repairs/bootstrap-") and
            obj.get("uri") == f"s3://{BUCKET}/{obj.get('key', '')}" and
            re.fullmatch(r"[0-9a-f]{64}", str(obj.get("sha256", ""))) is not None and
            obj.get("key", "").endswith(obj.get("sha256", "") + ".sh") and
            isinstance(obj.get("bytes"), int) and obj["bytes"] > 0 and
            obj.get("localPath") == "scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh",
            "repair proposal object identity is invalid")
    recipe_path = project_root / proposal["encryptionRecipePath"]
    require(recipe_path.is_file() and not recipe_path.is_symlink() and
            digest(recipe_path) == proposal["encryptionRecipeSha256"],
            "source-controlled encryption recipe differs from the approved proposal hash")
    local_path = project_root / obj["localPath"]
    require(local_path.is_file() and not local_path.is_symlink(), "repair bootstrap source is missing or symlinked")
    local_bytes = local_path.resolve(strict=True).read_bytes()
    require(len(local_bytes) == obj["bytes"] and hashlib.sha256(local_bytes).hexdigest() == obj["sha256"],
            "repair bootstrap local bytes differ from the approved content-addressed proposal")
    require(binding.get("schemaVersion") == 1 and binding.get("kind") == "phase6-bootstrap-repair" and
            binding.get("proposalSha256") == proposal_hash and
            binding.get("sourceCommit") == source_commit and
            re.fullmatch(r"[0-9a-f]{40}", str(binding.get("sourceTree", ""))) is not None and
            re.fullmatch(r"[0-9a-f]{64}", str(binding.get("commitManifestSha256", ""))) is not None and
            re.fullmatch(r"[0-9a-f]{64}", str(binding.get("completeSourceBindingSha256", ""))) is not None,
            "repair readback binding does not bind the exact proposal/source")
    actual_obj = binding.get("object", {})
    require(isinstance(actual_obj, dict) and all(actual_obj.get(k) == obj.get(k) for k in ("role", "key", "uri", "sha256", "bytes")),
            "repair readback object static identity differs from approved proposal")
    put = binding.get("putResponse", {})
    readback = binding.get("readback", {})
    version_id = put.get("VersionId")
    require(isinstance(put.get("ETag"), str) and bool(put["ETag"]),
            "repair bootstrap PUT response lacks its ETag")
    require(isinstance(version_id, str) and version_id and version_id.lower() != "null" and
            actual_obj.get("versionId") == version_id and readback.get("versionId") == version_id and
            readback.get("sha256") == obj["sha256"] and
            readback.get("bytes") == obj["bytes"] and readback.get("status") == "PASS" and
            isinstance(readback.get("localPath"), str) and Path(readback["localPath"]).is_absolute() and
            Path(readback["localPath"]).name == "readback.bin",
            "repair bootstrap exact-VersionId full-byte readback is incomplete")
    readback_path = Path(readback["localPath"])
    require(readback_path.is_file() and not readback_path.is_symlink(), "repair readback bytes are missing or symlinked")
    readback_resolved = readback_path.resolve(strict=True)
    require(not readback_resolved.is_relative_to(project_root), "repair readback bytes must remain in the external publisher workroot")
    readback_bytes = readback_resolved.read_bytes()
    require(len(readback_bytes) == obj["bytes"] and hashlib.sha256(readback_bytes).hexdigest() == obj["sha256"],
            "external repair readback bytes differ from approved hash/size")
    require(binding.get("effectiveFreezeCanonicalSha256") == proposal.get("effectiveFreezeCanonicalSha256"),
            "repair readback does not bind the approved append-only effective freeze")
    require(binding.get("previousFreezeCanonicalSha256") == proposal.get("previousFreezeCanonicalSha256"),
            "repair readback does not bind the immutable prior freeze")
    expected_identity = (ACCOUNT, REGION, PROFILE, BUCKET, RUN_ID)
    require((binding.get("account"), binding.get("region"), binding.get("profile"),
             binding.get("bucket"), binding.get("runId")) == expected_identity,
            "repair readback account/profile/region/bucket/run binding mismatch")
    return {"proposal": proposal, "binding": binding, "proposalSha256": proposal_hash,
            "bindingSha256": binding_hash, "object": obj, "versionId": version_id}


def main() -> int:
    publication_path = Path(os.environ["SCHOLARCHAIN_PUBLICATION_PATH"]).resolve(strict=True)
    receipt_path = Path(os.environ["SCHOLARCHAIN_PUBLICATION_RECEIPT_PATH"]).resolve(strict=True)
    publication_hash = os.environ["SCHOLARCHAIN_PUBLICATION_HASH"].lower()
    receipt_hash = os.environ["SCHOLARCHAIN_PUBLICATION_RECEIPT_SHA256"].lower()
    require(re.fullmatch(r"[0-9a-f]{64}", publication_hash) is not None, "invalid publication SHA-256")
    require(re.fullmatch(r"[0-9a-f]{64}", receipt_hash) is not None, "invalid receipt SHA-256")
    require(digest(publication_path) == publication_hash, "local publication bytes changed")
    require(digest(receipt_path) == receipt_hash, "accepted publication receipt bytes changed")
    publication = json.loads(publication_path.read_text(encoding="utf-8"))
    require((publication.get("account"), publication.get("region"), publication.get("profile"),
             publication.get("bucket"), publication.get("runId")) ==
            (ACCOUNT, REGION, PROFILE, BUCKET, RUN_ID), "publication account/profile/region/bucket/run binding mismatch")
    rows = publication.get("objects")
    require(isinstance(rows, list) and len(rows) == 48, "publication object count is not the approved 48-object closure")
    role_counts = Counter(item.get("role") for item in rows)
    expected_counts = {"input-file": 23, "code-file": 6, "runtime-artifact": 4}
    expected_counts.update({role: 1 for role in (
        "application-bundle", "bootstrap", "build-manifest", "code-manifest",
        "config", "hdfs-evidence-exporter", "hdfs-stage-manifest", "hdfs-stage-tool",
        "hdfs-submit-wrapper", "input-manifest", "policy-manifest", "resolver-manifest",
        "runtime-closure-manifest", "sealed-deployment-manifest", "source-manifest")})
    require(dict(role_counts) == expected_counts, "publication role counts differ from the approved 48-object closure")
    require(len({item.get("key") for item in rows}) == 48 and
            len({item.get("versionId") for item in rows}) == 48,
            "publication object keys and VersionIds must each be unique")
    by_role = {}
    for item in rows:
        role = item.get("role")
        by_role.setdefault(role, []).append(item)
    for role, (version_id, sha256) in EXPECTED_VERSIONS.items():
        items = by_role.get(role, [])
        require(len(items) == 1, f"sealed role must occur exactly once: {role}")
        item = items[0]
        require(isinstance(item, dict), f"required sealed role missing: {role}")
        require(item.get("versionId") == version_id and item.get("sha256") == sha256,
                f"exact approved VersionId/hash mismatch for {role}")
        require(item.get("uri") == f"s3://{BUCKET}/runs/{RUN_ID}/runtime/{item.get('key', '').split('/')[-1]}",
                f"sealed object URI/prefix mismatch for {role}")
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if isinstance(receipt.get("stdout"), str):
        summary = json.loads(receipt["stdout"])
    else:
        summary = receipt
    require(receipt_hash == EXPECTED_RECEIPT_SHA256, "receipt is not the accepted complete publication receipt")
    require(receipt.get("status") == "COMPLETE_FULL_BYTE_READBACK" and
            receipt.get("publicationSha256", "").lower() == publication_hash and
            Path(receipt.get("publicationPath", "")).resolve(strict=True) == publication_path,
            "saved readback receipt does not bind the exact publication bytes/path")
    readback_rows = receipt.get("objects")
    require(receipt.get("objectCount") == 48 and isinstance(readback_rows, list) and len(readback_rows) == 48,
            "saved readback closure count differs from approved publication")
    receipt_by_version = {item.get("versionId"): item for item in readback_rows}
    require(len(receipt_by_version) == 48, "saved readback receipt contains duplicate versions")
    total_bytes = 0
    for item in rows:
        readback = receipt_by_version.get(item.get("versionId"))
        require(isinstance(readback, dict) and readback.get("key") == item.get("key") and
                readback.get("sha256") == item.get("sha256") and
                readback.get("bytes") == item.get("bytes") and
                readback.get("readbackStatus") == "PASS" and
                readback.get("readbackSha256") == item.get("sha256") and
                readback.get("readbackBytes") == item.get("bytes"),
                f"exact-version full-byte receipt mismatch for {item.get('key')}")
        total_bytes += item["bytes"]
    require(total_bytes == 652636170, "saved readback closure byte count differs from approved publication")
    require(os.environ["SCHOLARCHAIN_PUBLICATION_ACCOUNT"] == ACCOUNT and
            os.environ["SCHOLARCHAIN_PUBLICATION_PROFILE"] == PROFILE and
            os.environ["SCHOLARCHAIN_PUBLICATION_REGION"] == REGION and
            os.environ["SCHOLARCHAIN_PUBLICATION_BUCKET"] == BUCKET and
            os.environ["SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER"] == ACCOUNT and
            os.environ["SCHOLARCHAIN_PUBLICATION_RUNID"] == RUN_ID,
            "Terraform launch variables differ from approved publication bindings")
    repair = load_repair_extension(publication)
    expected_bootstrap_uri = repair["object"]["uri"] if repair else by_role["bootstrap"][0]["uri"]
    for env_key, role in (("SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_URI", "sealed-deployment-manifest"),
                          ("SCHOLARCHAIN_PUBLICATION_BUNDLE_URI", "application-bundle"),
                          ("SCHOLARCHAIN_PUBLICATION_CONFIG_URI", "config")):
        require(os.environ[env_key] == by_role[role][0]["uri"], f"Terraform URI does not match publication role {role}")
    require(os.environ["SCHOLARCHAIN_PUBLICATION_RUNTIME_BOOTSTRAP_URI"] == expected_bootstrap_uri,
            "Terraform bootstrap URI does not match the sealed base publication or repair extension")
    require(os.environ["SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_SHA256"] == by_role["sealed-deployment-manifest"][0]["sha256"],
            "deployment manifest SHA-256 differs from publication")
    require(os.environ["SCHOLARCHAIN_PUBLICATION_BUNDLE_SHA256"] == by_role["application-bundle"][0]["sha256"],
            "application bundle SHA-256 differs from publication")
    print(json.dumps({"status": "PASS_LOCAL_BINDING_ONLY", "account": ACCOUNT, "region": REGION,
                      "bucket": BUCKET, "runId": RUN_ID, "publicationSha256": publication_hash,
                      "receiptSha256": receipt_hash, "objects": 48,
                      "readbackBytes": total_bytes, "versionIdsChecked": EXPECTED_VERSIONS,
                      "bootstrapRepair": ({"proposalSha256": repair["proposalSha256"],
                                           "bindingSha256": repair["bindingSha256"],
                                           "versionId": repair["versionId"]} if repair else None)},
                     sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
