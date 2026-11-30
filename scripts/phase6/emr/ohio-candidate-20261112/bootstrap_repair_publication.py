#!/usr/bin/env python3
"""Offline plan and one-shot publication/readback/freeze for the repaired bootstrap."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Mapping

ACCOUNT = "001531385091"
REGION = "us-east-2"
PROFILE = "scholarchain-readiness"
BUCKET = "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001"
RUN_ID = "p6s25-ohio-1112"
HISTORICAL_BASE_COMMIT = "3f6a1bd512d61f9e48f3d08169ec995aa538e958"
BASE_COMMIT = "6263198cdfdb3acfbe6e8893c485f36e514ed102"
BASE_TREE = "ce7b141868fb9f5efcf59fff1023ebfff34dcffd"
HISTORICAL_MANIFEST_SHA256 = "517f2e496e8f566ad266179509deae32c9246693e207b77e2aefe30ed455f66e"
HISTORICAL_BINDING_SHA256 = "d79f35fd5cbecca43dc27929b227797d95174155582c6ee0112eab4f8c043464"
HISTORICAL_MANIFEST_REL = "docs/agent-runs/phase-06/emr-repair-20261113/commit-manifest.json"
SUCCESSOR_MANIFEST_REL = "docs/agent-runs/phase-06/publisher-provenance-20261113/commit-manifest.json"
SUCCESSOR_BRANCH = "codex/phase6-publisher-provenance-prep"
SUCCESSOR_MESSAGE = "Prepare strict Phase 6 publisher provenance"
PUBLISHER_REL = "scripts/phase6/emr/ohio-candidate-20261112/bootstrap_repair_publication.py"
SUCCESSOR_FILE_OWNERS = {
    PUBLISHER_REL: "infra-engineer",
    "scripts/phase6/emr/ohio-candidate-20261112/test_bootstrap_repair_publication.py": "infra-engineer",
    "tests/phase6/publisher-provenance-20261113/test_publisher_provenance_integration.py": "test-engineer",
    "docs/agent-runs/phase-06/publisher-provenance-20261113/execution-source-binding.json": "orchestrator",
    "docs/agent-runs/phase-06/publisher-provenance-20261113/repair-summary.md": "orchestrator",
}
SUCCESSOR_PAYLOAD_PATHS = set(SUCCESSOR_FILE_OWNERS)
SUCCESSOR_FILE_CHANGES = {
    PUBLISHER_REL: "modify",
    "scripts/phase6/emr/ohio-candidate-20261112/test_bootstrap_repair_publication.py": "modify",
    "tests/phase6/publisher-provenance-20261113/test_publisher_provenance_integration.py": "add",
    "docs/agent-runs/phase-06/publisher-provenance-20261113/execution-source-binding.json": "add",
    "docs/agent-runs/phase-06/publisher-provenance-20261113/repair-summary.md": "add",
}
PROPOSAL_SHA256 = "db02ef4ad4ca2b5617046688333e9902202fcee403752c61a02f0b2f07085f3a"
BASE_PUBLICATION_SHA256 = "7fd454ea41618bf445da8fec2ae8cc252c874c5658b7b19e681eb0361affa470"
BASE_RECEIPT_SHA256 = "aaf4135a4156d34b2890547fa01c2b9ebe174c9dbe0d620512a0399a0d5942a6"
BASE_LEDGER_SHA256 = "cdae1be7b31ddecf371b8cee51b46ca0abb433f5ae9c9eb7e35fe22061cd51e7"
BEFORE_POLICY_SHA256 = "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693"
AFTER_POLICY_SHA256 = "79196b2cf4a795d10b13d18e0eb69d9ac752cf4700549b9a087ae7225c417a1d"
OBJECT_SHA256 = "6fb9f16ee568d37e9cccd4c89036f0064236f077df8f879a72dbcfbc1e515da2"
OBJECT_BYTES = 15207
ROLE_ARN = "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole"
TOOL_PINS = {
    "python": (r"C:\Program Files\Python314\python.exe", "03168c01b7b7491423350e82c26fee71f35b43694d1319d3c668bda6903a0c38"),
    "aws": (r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe", "a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d"),
    "git": (r"C:\Program Files\Git\cmd\git.EXE", "7b7971dd13f0c3a284e538601f2f9770b3a87dfaccb5fb52d68141c67ed22364"),
}
OBJECT_MUTATIONS = ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:AbortMultipartUpload", "s3:PutObjectAcl", "s3:PutObjectTagging"]
SHA = re.compile(r"^[0-9a-f]{64}$")
HEX40 = re.compile(r"^[0-9a-f]{40}$")


class GateError(ValueError):
    """Fail-closed validation or remote-response error."""


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def sha256_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            size += len(block)
            digest.update(block)
    return digest.hexdigest(), size


def strict_json_bytes(raw: bytes, label: str) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise GateError(f"duplicate JSON field {key!r} in {label}")
            result[key] = value
        return result
    try:
        return json.loads(raw.decode("utf-8", errors="strict"), object_pairs_hook=pairs,
                          parse_constant=lambda x: (_ for _ in ()).throw(GateError(f"invalid numeric constant {x}")))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise GateError(f"invalid UTF-8 JSON {label}: {exc}") from exc


def read_json(path: Path, label: str | None = None) -> tuple[Any, bytes]:
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise GateError(f"cannot read {label or path}: {exc}") from exc
    return strict_json_bytes(raw, label or str(path)), raw


def canonical_policy(policy: Mapping[str, Any]) -> bytes:
    return (json.dumps(policy, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


def validate_bootstrap_bytes(raw: bytes, expected_sha: str = OBJECT_SHA256, expected_size: int = OBJECT_BYTES) -> None:
    if b"\r" in raw:
        raise GateError("bootstrap object must be LF-only")
    if len(raw) != expected_size or sha256_bytes(raw) != expected_sha:
        raise GateError("bootstrap source bytes differ from the content-addressed proposal")
    if not raw.startswith(b"#!/usr/bin/env bash\n"):
        raise GateError("bootstrap source lacks the approved Bash entrypoint")


def load_static_inputs(root: Path, proposal_path: Path | None = None) -> dict[str, Any]:
    proposal_path = proposal_path or root / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json"
    proposal, proposal_raw = read_json(proposal_path, "publication proposal")
    if not isinstance(proposal, dict) or sha256_bytes(proposal_raw) != PROPOSAL_SHA256:
        raise GateError("static proposal bytes/hash differ from the approved proposal")
    top = {"account", "basePublicationSha256", "baseReceiptSha256", "bucket", "effectiveFreezeCanonicalSha256",
           "encryptionRecipePath", "encryptionRecipeSha256", "kind", "object", "previousFreezeCanonicalSha256",
           "profile", "region", "runId", "schemaVersion"}
    if set(proposal) != top:
        raise GateError("proposal fields differ from exact schemaVersion 1")
    expected = {"account": ACCOUNT, "basePublicationSha256": BASE_PUBLICATION_SHA256, "baseReceiptSha256": BASE_RECEIPT_SHA256,
                "bucket": BUCKET, "effectiveFreezeCanonicalSha256": AFTER_POLICY_SHA256,
                "kind": "phase6-bootstrap-repair-publication", "previousFreezeCanonicalSha256": BEFORE_POLICY_SHA256,
                "profile": PROFILE, "region": REGION, "runId": RUN_ID, "schemaVersion": 1}
    if any(proposal.get(key) != value for key, value in expected.items()):
        raise GateError("proposal identity/prior publication/freeze bindings differ from approved constants")
    key = f"runs/{RUN_ID}/repairs/bootstrap-{OBJECT_SHA256}.sh"
    obj = proposal.get("object")
    expected_obj = {"bytes": OBJECT_BYTES, "key": key,
                    "localPath": "scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh",
                    "role": "bootstrap-repair", "sha256": OBJECT_SHA256, "uri": f"s3://{BUCKET}/{key}"}
    if obj != expected_obj:
        raise GateError("proposal must bind exactly the single content-addressed repair object")
    source_path = root / obj["localPath"]
    source_bytes = source_path.read_bytes()
    validate_bootstrap_bytes(source_bytes)

    recipe_path = root / proposal["encryptionRecipePath"]
    recipe, recipe_raw = read_json(recipe_path, "pinned encryption recipe")
    if sha256_bytes(recipe_raw) != proposal["encryptionRecipeSha256"]:
        raise GateError("encryption recipe bytes differ from static proposal")
    encryption = recipe.get("EncryptionConfiguration", {}) if isinstance(recipe, dict) else {}
    at_rest = encryption.get("AtRestEncryptionConfiguration", {})
    local_disk = at_rest.get("LocalDiskEncryptionConfiguration", {})
    kms = local_disk.get("AwsKmsKey", {})
    if encryption.get("EnableAtRestEncryption") is not True or local_disk.get("EnableEbsEncryption") is not True or kms.get("terraformOutput") != "ebs_encryption_kms_key_arn":
        raise GateError("pinned recipe no longer binds EBS at-rest encryption and its approved KMS output")

    repair_dir = root / "docs/agent-runs/phase-06/emr-repair-20261113"
    before, before_raw = read_json(repair_dir / "freeze-policy-before.json", "original freeze policy")
    after, after_raw = read_json(repair_dir / "freeze-policy-after.json", "append-only freeze policy")
    before_bytes, after_bytes = canonical_policy(before), canonical_policy(after)
    if before_raw != before_bytes or after_raw != after_bytes:
        raise GateError("policy source files must be exact canonical LF JSON bytes with no leading whitespace or CR characters")
    if sha256_bytes(before_bytes) != BEFORE_POLICY_SHA256 or sha256_bytes(after_bytes) != AFTER_POLICY_SHA256:
        raise GateError("canonical before/after policy SHA-256 differs from approved bindings")
    old, new = before.get("Statement"), after.get("Statement")
    if not isinstance(old, list) or len(old) != 2 or not isinstance(new, list) or len(new) != 3 or new[:2] != old:
        raise GateError("freeze policy must preserve the original two statements exactly and append one")
    appended = {"Action": OBJECT_MUTATIONS, "Effect": "Deny", "Principal": "*",
                "Resource": [f"arn:aws:s3:::{BUCKET}/{key}"], "Sid": "DenyMutationOfExactRepairedBootstrap"}
    if new[2] != appended or any(s.get("Effect") == "Allow" for s in new):
        raise GateError("appended policy statement is not exact deny-only mutation protection for the repaired object")
    return {"root": root, "proposal": proposal, "proposalRaw": proposal_raw, "proposalSha256": sha256_bytes(proposal_raw),
            "object": obj, "sourcePath": source_path, "sourceBytes": source_bytes, "sourceSha256": OBJECT_SHA256,
            "beforePolicy": before, "beforePolicyBytes": before_bytes, "afterPolicy": after, "afterPolicyBytes": after_bytes}


def offline_plan(inputs: Mapping[str, Any]) -> dict[str, Any]:
    proposal, obj = inputs["proposal"], inputs["object"]
    return {"mode": "offline-plan", "status": "PREPARED_NOT_EXECUTED", "proposalSha256": inputs["proposalSha256"],
            "account": ACCOUNT, "region": REGION, "profile": PROFILE, "bucket": BUCKET, "runId": RUN_ID,
            "source": {"path": obj["localPath"], "sha256": inputs["sourceSha256"], "bytes": OBJECT_BYTES},
            "object": {"role": obj["role"], "key": obj["key"], "uri": obj["uri"], "sha256": OBJECT_SHA256, "bytes": OBJECT_BYTES},
            "basePublicationSha256": proposal["basePublicationSha256"], "baseReceiptSha256": proposal["baseReceiptSha256"],
            "beforeFreezeCanonicalSha256": BEFORE_POLICY_SHA256, "afterFreezeCanonicalSha256": AFTER_POLICY_SHA256,
            "plannedMutations": [{"operation": "s3api put-object", "count": 1, "condition": "If-None-Match: *", "key": obj["key"]},
                                  {"operation": "s3api put-bucket-policy", "count": 1, "appendOnly": True}],
            "requiredReadbacks": ["exact VersionId full GET, compare version/size/SHA/source bytes", "canonical three-statement freeze policy SHA-256"],
            "limits": {"maxObjectPutCalls": 1, "maxPolicyPutCalls": 1, "automaticRetry": False, "deleteOrCleanup": False,
                       "frozenRuntimeInputPrefixesModified": False}}


def check_approval(args: argparse.Namespace, inputs: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Path]]:
    if not args.approval or not args.approval_sha256:
        raise GateError("--execute requires a separate --approval JSON and exact --approval-sha256")
    approval, raw = read_json(Path(args.approval), "human approval")
    if not isinstance(approval, dict) or sha256_bytes(raw) != args.approval_sha256.lower():
        raise GateError("approval is malformed or does not match its separately supplied exact SHA-256")
    required = {"operation", "humanApproved", "proposalSha256", "sourceCommit", "sourceTree", "commitManifestSha256",
                "completeSourceBindingSha256", "tools", "objectKey", "objectSha256", "previousFreezeCanonicalSha256",
                "effectiveFreezeCanonicalSha256", "account", "profile", "region", "bucket", "executionPrincipalArn"}
    if set(approval) != required:
        raise GateError("approval fields differ from the exact phase6-bootstrap-repair-publication schema")
    expected = {"operation": "phase6-bootstrap-repair-publication", "humanApproved": True,
                "proposalSha256": inputs["proposalSha256"], "objectKey": inputs["object"]["key"], "objectSha256": OBJECT_SHA256,
                "previousFreezeCanonicalSha256": BEFORE_POLICY_SHA256, "effectiveFreezeCanonicalSha256": AFTER_POLICY_SHA256,
                "account": ACCOUNT, "profile": PROFILE, "region": REGION, "bucket": BUCKET, "executionPrincipalArn": ROLE_ARN}
    if any(approval.get(k) != v for k, v in expected.items()):
        raise GateError("approval does not bind exact proposal/object/policy/account/profile/operator scope")
    if not HEX40.fullmatch(str(approval.get("sourceCommit", ""))) or not HEX40.fullmatch(str(approval.get("sourceTree", ""))):
        raise GateError("approval must bind concrete 40-hex commit and tree IDs")
    names = ("commit_manifest", "source_binding", "historical_binding", "historical_binding_sha256", "base_publication", "base_receipt", "base_ledger")
    if any(not getattr(args, name, None) for name in names):
        raise GateError("--execute requires commit manifest, complete source binding, base publication, base receipt, and base ledger paths")
    paths = {"commitManifest": Path(args.commit_manifest), "sourceBinding": Path(args.source_binding),
             "historicalBinding": Path(args.historical_binding), "basePublication": Path(args.base_publication),
             "baseReceipt": Path(args.base_receipt), "baseLedger": Path(args.base_ledger)}
    if args.historical_binding_sha256.lower() != HISTORICAL_BINDING_SHA256:
        raise GateError("historical binding SHA-256 differs from the exact approved raw binding")
    for name, expected_hash in (("basePublication", BASE_PUBLICATION_SHA256), ("baseReceipt", BASE_RECEIPT_SHA256), ("baseLedger", BASE_LEDGER_SHA256)):
        if sha256_file(paths[name])[0] != expected_hash:
            raise GateError(f"{name} bytes differ from the externally accepted immutable evidence")
    if sha256_file(paths["commitManifest"])[0] != approval["commitManifestSha256"].lower() or sha256_file(paths["sourceBinding"])[0] != approval["completeSourceBindingSha256"].lower():
        raise GateError("commit manifest/complete source binding bytes do not match approval")
    tools = approval.get("tools")
    if not isinstance(tools, dict) or set(tools) != {"python", "aws", "git"}:
        raise GateError("approval must pin exactly Python, AWS CLI, and Git executables")
    for name in ("python", "aws", "git"):
        row = tools[name]
        if not isinstance(row, dict) or set(row) != {"path", "sha256"} or not Path(row["path"]).is_absolute() or not SHA.fullmatch(str(row["sha256"])):
            raise GateError(f"invalid approved {name} executable binding")
        expected_path, expected_sha = TOOL_PINS[name]
        if os.path.normcase(os.path.abspath(row["path"])) != os.path.normcase(os.path.abspath(expected_path)) or row["sha256"] != expected_sha:
            raise GateError(f"approved {name} executable differs from the previously bound tool pin")
        if sha256_file(Path(row["path"]))[0] != row["sha256"]:
            raise GateError(f"approved {name} executable hash differs")
    tool_paths = {f"tool_{k}": Path(tools[k]["path"]) for k in tools}
    if Path(sys.executable).resolve() != tool_paths["tool_python"].resolve():
        raise GateError("running interpreter does not match approved Python executable")
    return approval, {**paths, **tool_paths}


def git_output(git: Path, root: Path, env: Mapping[str, str], *args: str) -> str:
    result = subprocess.run([str(git), "-C", str(root), *args], check=True, capture_output=True, text=True, env=dict(env))
    return result.stdout.strip()


def _proof_rows(binding: Any, label: str) -> dict[str, dict[str, Any]]:
    if not isinstance(binding, dict) or set(binding) != {"baseCommit", "changedPathCount", "files"}:
        raise GateError(f"{label} top-level schema differs")
    files = binding["files"]
    if (not isinstance(files, list) or not isinstance(binding["changedPathCount"], int)
            or isinstance(binding["changedPathCount"], bool) or binding["changedPathCount"] != len(files)):
        raise GateError(f"{label} count differs")
    rows: dict[str, dict[str, Any]] = {}
    required = {"path", "change", "baseSha256", "bytes", "gitObjectId", "mode", "owner", "sha256"}
    for row in files:
        if not isinstance(row, dict) or set(row) != required:
            raise GateError(f"{label} row schema differs")
        rel = row["path"]
        if not isinstance(rel, str) or "\\" in rel or rel.startswith("/") or ".." in Path(rel).parts or rel in rows:
            raise GateError(f"{label} has unsafe or duplicate path")
        if (row["change"] not in ("add", "modify") or row["mode"] not in ("100644", "100755")
                or not isinstance(row["bytes"], int) or isinstance(row["bytes"], bool) or row["bytes"] <= 0
                or not HEX40.fullmatch(str(row["gitObjectId"])) or not SHA.fullmatch(str(row["sha256"]))
                or not isinstance(row["owner"], str) or not row["owner"]
                or (row["change"] == "add" and row["baseSha256"] is not None)
                or (row["change"] == "modify" and not SHA.fullmatch(str(row["baseSha256"])) )):
            raise GateError(f"{label} has invalid metadata: {rel}")
        rows[rel] = row
    return rows


def _verify_bound_commit(root: Path, git: Path, env: Mapping[str, str], commit: str, parent: str,
                         binding: Any, expected_paths: set[str] | None = None) -> dict[str, dict[str, Any]]:
    parents = git_output(git, root, env, "rev-list", "--parents", "-n", "1", commit).split()
    if len(parents) != 2 or parents[0] != commit or parents[1] != parent:
        raise GateError(f"bound commit {commit} has wrong parent")
    rows = _proof_rows(binding, "complete binding")
    if binding.get("baseCommit") != parent:
        raise GateError("complete binding baseCommit differs from actual parent")
    if expected_paths is not None and set(rows) != expected_paths:
        raise GateError("complete binding path set differs from exact approved path set")
    changed = set(git_output(git, root, env, "diff-tree", "--no-renames", "--no-commit-id", "--name-only", "-r", f"{parent}..{commit}").splitlines())
    if changed != set(rows):
        raise GateError(f"actual commit path set differs from complete binding for {parent}..{commit}; missing={sorted(set(rows)-changed)[:3]}, extra={sorted(changed-set(rows))[:3]}")
    tree_rows: dict[str, tuple[str, str]] = {}
    for line in git_output(git, root, env, "ls-tree", "-r", "--full-tree", commit).splitlines():
        try:
            meta, rel = line.split("\t", 1); mode, kind, oid = meta.split()
        except ValueError as exc:
            raise GateError("malformed git ls-tree output") from exc
        if kind == "blob": tree_rows[rel] = (mode, oid)
    for rel, proof in rows.items():
        raw = subprocess.run([str(git), "-C", str(root), "show", f"{commit}:{rel}"], check=True, capture_output=True, env=dict(env)).stdout
        blob = hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
        if (len(raw) != proof["bytes"] or sha256_bytes(raw) != proof["sha256"] or blob != proof["gitObjectId"]
                or tree_rows.get(rel) != (proof["mode"], proof["gitObjectId"])):
            raise GateError(f"bound commit bytes/Git mode/blob differ: {rel}; bytes={len(raw)}/{proof['bytes']} sha={sha256_bytes(raw)}/{proof['sha256']} oid={blob}/{proof['gitObjectId']} tree={tree_rows.get(rel)} expectedMode={proof['mode']}")
    return rows


def _verify_worktree_proofs(root: Path, git: Path, env: Mapping[str, str],
                            rows: Mapping[str, Mapping[str, Any]]) -> None:
    # Git's clean status can omit worktree changes after update-index flags;
    # fail closed if any tracked path is assume-unchanged or skip-worktree.
    flagged = subprocess.run([str(git), "-C", str(root), "ls-files", "-v", "-z"],
                             check=True, capture_output=True, env=dict(env)).stdout
    for entry in flagged.split(b"\0"):
        if entry and (entry[:1].islower() or entry[:1] == b"S"):
            raise GateError("source index contains assume-unchanged or skip-worktree paths")
    staged = subprocess.run([str(git), "-C", str(root), "ls-files", "--stage", "-z", "--", *rows.keys()],
                            check=True, capture_output=True, env=dict(env)).stdout
    staged_rows: dict[str, tuple[str, str, str]] = {}
    for entry in staged.split(b"\0"):
        if not entry:
            continue
        try:
            meta, raw_path = entry.split(b"\t", 1)
            mode, oid, stage = meta.decode("ascii").split()
            rel = raw_path.decode("utf-8", errors="strict")
        except (ValueError, UnicodeError) as exc:
            raise GateError("malformed Git index stage entry") from exc
        staged_rows[rel] = (mode, oid, stage)
    for rel, proof in rows.items():
        if staged_rows.get(rel) != (proof["mode"], proof["gitObjectId"], "0"):
            raise GateError(f"Git index stage/mode/blob differs from bound successor: {rel}")
        file = root / rel
        if file.is_symlink() or not file.is_file():
            raise GateError(f"bound successor worktree file missing or symlinked: {rel}")
        raw = file.read_bytes()
        blob = hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
        if len(raw) != proof["bytes"] or sha256_bytes(raw) != proof["sha256"] or blob != proof["gitObjectId"]:
            raise GateError(f"bound successor worktree bytes differ from approved Git HEAD: {rel}")


def validate_historical_predecessor(root: Path, paths: Mapping[str, Path], env: Mapping[str, str]) -> None:
    hist_manifest_raw = subprocess.run([str(paths["tool_git"]), "-C", str(root), "show",
                                        f"{BASE_COMMIT}:{HISTORICAL_MANIFEST_REL}"],
                                       check=True, capture_output=True, env=dict(env)).stdout
    if sha256_bytes(hist_manifest_raw) != HISTORICAL_MANIFEST_SHA256:
        raise GateError("historical manifest bytes differ from the exact approved legacy manifest")
    manifest = strict_json_bytes(hist_manifest_raw, "historical legacy manifest")
    if not isinstance(manifest, dict) or "schemaVersion" in manifest:
        raise GateError("historical manifest is not the exact schemaVersion-absent approved legacy record")
    binding_path = paths.get("historicalBinding")
    if binding_path is None or sha256_file(binding_path)[0] != HISTORICAL_BINDING_SHA256:
        raise GateError("external historical complete binding is missing or differs from approved raw SHA-256")
    binding, _ = read_json(binding_path, "external historical complete binding")
    if git_output(paths["tool_git"], root, env, "rev-parse", f"{BASE_COMMIT}^{{tree}}") != BASE_TREE:
        raise GateError("historical predecessor tree differs from accepted tree")
    hist_rows = _verify_bound_commit(root, paths["tool_git"], env, BASE_COMMIT, HISTORICAL_BASE_COMMIT, binding)
    if HISTORICAL_MANIFEST_REL not in hist_rows or hist_rows[HISTORICAL_MANIFEST_REL]["sha256"] != HISTORICAL_MANIFEST_SHA256:
        raise GateError("historical binding does not bind exact legacy manifest")


def validate_source_commit(root: Path, approval: Mapping[str, Any], paths: Mapping[str, Path], env: Mapping[str, str]) -> dict[str, Any]:
    head = git_output(paths["tool_git"], root, env, "rev-parse", "HEAD")
    tree = git_output(paths["tool_git"], root, env, "rev-parse", "HEAD^{tree}")
    parent = git_output(paths["tool_git"], root, env, "rev-parse", "HEAD^")
    dirty = git_output(paths["tool_git"], root, env, "status", "--porcelain=v1", "--untracked-files=all", "--ignored=matching")
    if head != approval["sourceCommit"] or tree != approval["sourceTree"] or parent != BASE_COMMIT or dirty:
        raise GateError("actual source HEAD/tree/base parent or clean including ignored status differs from approval")
    if Path(__file__).resolve() != (root / PUBLISHER_REL).resolve():
        raise GateError("executing publisher path is not the publisher inside the approved source root")
    if Path(paths["commitManifest"]).resolve() != (root / SUCCESSOR_MANIFEST_REL).resolve():
        raise GateError("successor manifest path is not the exact approved manifest inside the source root")
    validate_historical_predecessor(root, paths, env)
    manifest, _ = read_json(paths["commitManifest"], "committed source manifest")
    binding, _ = read_json(paths["sourceBinding"], "complete source binding")
    commit_rel = SUCCESSOR_MANIFEST_REL
    if not isinstance(manifest, dict) or not isinstance(binding, dict) or manifest.get("baseCommit") != BASE_COMMIT or binding.get("baseCommit") != BASE_COMMIT:
        raise GateError("source manifest/binding must extend the approved raw source commit")
    payload, complete = manifest.get("files"), binding.get("files")
    if not isinstance(payload, list) or not payload or not isinstance(complete, list) or len(complete) != len(payload) + 1:
        raise GateError("complete source binding must include every payload file and its manifest")
    if (set(manifest) != {"schemaVersion", "baseCommit", "branch", "commitMessage", "changedPathCountIncludingManifest", "files", "exclusions"}
            or manifest.get("branch") != SUCCESSOR_BRANCH or manifest.get("commitMessage") != SUCCESSOR_MESSAGE
            or manifest.get("schemaVersion") != 1
            or not isinstance(manifest.get("exclusions"), list)
            or manifest.get("changedPathCountIncludingManifest") != len(complete)):
        raise GateError("commit manifest branch/message/exclusions/count differ from committed source contract")
    if set(binding) != {"baseCommit", "changedPathCount", "files"} or binding.get("changedPathCount") != len(complete):
        raise GateError("complete source binding top-level schema/count differs")
    payload_by_path = {row.get("path"): row for row in payload if isinstance(row, dict)}
    complete_by_path = _proof_rows(binding, "complete source binding")
    if (len(payload_by_path) != len(payload) or set(complete_by_path) != set(payload_by_path) | {commit_rel}
            or set(payload_by_path) != SUCCESSOR_PAYLOAD_PATHS):
        raise GateError("complete source binding path set must exactly match payload plus manifest")
    if any(set(row) != {"path", "change", "baseSha256", "bytes", "sha256", "gitObjectId", "mode", "owner"}
           for row in payload_by_path.values()):
        raise GateError("successor manifest file row schema differs")
    for rel, row in payload_by_path.items():
        if row["owner"] != SUCCESSOR_FILE_OWNERS[rel] or row["change"] != SUCCESSOR_FILE_CHANGES[rel]:
            raise GateError(f"successor path owner or change type differs from exact contract: {rel}")
    if complete_by_path[commit_rel]["owner"] != "orchestrator" or complete_by_path[commit_rel]["change"] != "add":
        raise GateError("successor manifest binding owner/change differs from exact contract")
    if complete_by_path[commit_rel]["sha256"] != sha256_file(paths["commitManifest"])[0]:
        raise GateError("complete source binding does not bind commit manifest bytes")
    row_fields = ("change", "baseSha256", "bytes", "gitObjectId", "mode", "owner", "sha256")
    for rel, row in payload_by_path.items():
        for field in row_fields:
            if row.get(field) != complete_by_path[rel].get(field):
                raise GateError(f"payload/complete-source-binding mismatch at {rel}:{field}")
    if git_output(paths["tool_git"], root, env, "branch", "--show-current") != manifest["branch"]:
        raise GateError("checked-out branch differs from committed manifest")
    if git_output(paths["tool_git"], root, env, "log", "-1", "--format=%B").strip() != manifest["commitMessage"].strip():
        raise GateError("actual commit message differs from committed manifest")
    _verify_bound_commit(root, paths["tool_git"], env, head, BASE_COMMIT, binding, set(complete_by_path))
    for rel, proof in complete_by_path.items():
        if (proof["sha256"] != (payload_by_path.get(rel, {}).get("sha256") if rel != commit_rel else sha256_file(paths["commitManifest"])[0])):
            raise GateError(f"successor payload differs from complete binding: {rel}")
        base_probe = subprocess.run([str(paths["tool_git"]), "-C", str(root), "ls-tree", "-r", "--full-tree",
                                     "--name-only", BASE_COMMIT, "--", rel],
                                    capture_output=True, text=True, env=dict(env), check=True)
        exists_at_base = bool(base_probe.stdout.strip())
        if proof["change"] == "add":
            if exists_at_base:
                raise GateError(f"successor marks an existing base path as add: {rel}")
        else:
            if not exists_at_base:
                raise GateError(f"successor marks an absent base path as modify: {rel}")
            base_raw = subprocess.run([str(paths["tool_git"]), "-C", str(root), "show", f"{BASE_COMMIT}:{rel}"],
                                      check=True, capture_output=True, env=dict(env)).stdout
            if sha256_bytes(base_raw) != proof["baseSha256"]:
                raise GateError(f"successor baseSha256 differs from accepted predecessor blob: {rel}")
    _verify_worktree_proofs(root, paths["tool_git"], env, complete_by_path)
    return {"sourceCommit": head, "sourceTree": tree, "commitManifestSha256": sha256_file(paths["commitManifest"])[0],
            "completeSourceBindingSha256": sha256_file(paths["sourceBinding"])[0], "changedPathCount": len(complete_by_path)}


def canonical_journal(path: Path, data: Mapping[str, Any]) -> None:
    raw = (json.dumps(data, ensure_ascii=True, allow_nan=False, sort_keys=True, indent=2) + "\n").encode()
    with path.open("r+b") as stream:
        stream.seek(0); stream.write(raw); stream.truncate(); stream.flush(); os.fsync(stream.fileno())


def reserve_workroot(path: Path, source_root: Path) -> dict[str, Path]:
    unresolved = path.absolute()
    if unresolved.exists() or unresolved.is_symlink(): raise GateError("external workroot must be fresh and absent")
    parent = unresolved.parent.resolve(strict=True)
    src = source_root.resolve()
    if parent == src or src in parent.parents: raise GateError("external workroot must be outside source tree")
    unresolved.mkdir(mode=0o700)
    reserved: dict[str, Path] = {}
    for name in ("receipt.json", "put-response.json", "policy-put-response.json", "policy-readback.json",
                 "readback.bin", "freeze-policy.json", "final-binding.json"):
        target = unresolved / name
        fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.fsync(fd); os.close(fd); reserved[name] = target
    # Windows does not support opening/fsyncing directories this way; regular
    # reserved files are flushed, and directory-entry durability is not claimed.
    if os.name == "posix":
        dfd = os.open(unresolved, os.O_RDONLY)
        try: os.fsync(dfd)
        finally: os.close(dfd)
    return reserved


def aws_env() -> dict[str, str]:
    env = dict(os.environ)
    for name in tuple(env):
        if name.startswith("AWS_"):
            env.pop(name, None)
    env.update({"AWS_PROFILE": PROFILE, "AWS_DEFAULT_REGION": REGION, "AWS_REGION": REGION, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": "", "AWS_EC2_METADATA_DISABLED": "true", "PYTHONDONTWRITEBYTECODE": "1"})
    return env


def aws_call(exe: Path, env: Mapping[str, str], *argv: str, timeout: int = 120,
             deadline: float | None = None) -> subprocess.CompletedProcess[str]:
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise GateError("bounded publication deadline expired; stop without retry")
        timeout = min(float(timeout), remaining)
    command = [str(exe), *argv, "--profile", PROFILE, "--region", REGION, "--no-cli-pager", "--output", "json"]
    try:
        return subprocess.run(command, capture_output=True, text=True, env=dict(env), timeout=timeout, check=False)
    except subprocess.TimeoutExpired as exc:
        def as_text(value: str | bytes | None) -> str:
            if value is None: return ""
            return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value
        return subprocess.CompletedProcess(command, 124, as_text(exc.stdout), as_text(exc.stderr) + "\nAWS subprocess deadline expired; remote outcome may be ambiguous.")


def aws_json(exe: Path, env: Mapping[str, str], *argv: str, deadline: float | None = None) -> dict[str, Any]:
    result = aws_call(exe, env, *argv, deadline=deadline)
    if result.returncode:
        raise GateError(f"AWS read-only command failed {argv[:2]}: {result.stderr.strip()}")
    value = strict_json_bytes(result.stdout.encode(), "AWS response")
    if not isinstance(value, dict): raise GateError("AWS response must be a JSON object")
    return value


def assert_live_ledger(rows: list[dict[str, Any]], markers: list[dict[str, Any]], ledger: Mapping[str, Any]) -> None:
    expected = ledger.get("Versions")
    if not isinstance(expected, list) or len(expected) != 51 or len(rows) != 51 or markers or ledger.get("DeleteMarkers") not in (None, []) or ledger.get("IsTruncated") is True:
        raise GateError("live runtime/input ledger must have exactly 51 versions, no markers")
    def shape(items: list[dict[str, Any]]) -> list[tuple[str, str, int, bool]]:
        return sorted((x["Key"], x["VersionId"], x["Size"], x["IsLatest"]) for x in items)
    if len({x[0] for x in shape(expected)}) != 48 or shape(rows) != shape(expected):
        raise GateError("live key/version/size/latest tuples differ from exact 51-version/48-key ledger")


def prechecks(inputs: Mapping[str, Any], paths: Mapping[str, Path], env: Mapping[str, str], policy_path: Path, ledger: Mapping[str, Any]) -> dict[str, Any]:
    aws = paths["tool_aws"]
    identity = aws_json(aws, env, "sts", "get-caller-identity")
    prefix = f"arn:aws:sts::{ACCOUNT}:assumed-role/AccountFullAccessRole/"
    if identity.get("Account") != ACCOUNT or not str(identity.get("Arn", "")).startswith(prefix): raise GateError("STS account/operator role differs")
    role = aws_json(aws, env, "iam", "get-role", "--role-name", "AccountFullAccessRole").get("Role", {})
    if role.get("Arn") != ROLE_ARN or not role.get("RoleId") or not str(identity.get("UserId", "")).startswith(role["RoleId"] + ":"):
        raise GateError("IAM role ARN/RoleId does not bind exact STS assumed role")
    location = aws_json(aws, env, "s3api", "get-bucket-location", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT)
    if location.get("LocationConstraint") != REGION: raise GateError("bucket location is not us-east-2")
    versioning = aws_json(aws, env, "s3api", "get-bucket-versioning", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT)
    if versioning.get("Status") != "Enabled": raise GateError("bucket versioning is not enabled")
    encryption = aws_json(aws, env, "s3api", "get-bucket-encryption", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT).get("ServerSideEncryptionConfiguration", {}).get("Rules", [])
    defaults = [r.get("ApplyServerSideEncryptionByDefault", {}) for r in encryption if isinstance(r, dict)]
    if len(defaults) != 1 or defaults[0].get("SSEAlgorithm") != "AES256": raise GateError("bucket default encryption must be AES256")
    block = aws_json(aws, env, "s3api", "get-public-access-block", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT).get("PublicAccessBlockConfiguration", {})
    if block != {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True}:
        raise GateError("all four bucket public access blocks must be enabled")
    lifecycle = aws_call(aws, env, "s3api", "get-bucket-lifecycle-configuration", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT)
    if lifecycle.returncode == 0 or ("NoSuchLifecycleConfiguration" not in lifecycle.stderr and "does not exist" not in lifecycle.stderr):
        raise GateError("bucket must have no lifecycle rules; unknown lifecycle responses fail closed")
    live_policy = aws_json(aws, env, "s3api", "get-bucket-policy", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT)
    policy_text = live_policy.get("Policy")
    if not isinstance(policy_text, str) or canonical_policy(strict_json_bytes(policy_text.encode(), "live policy")) != inputs["beforePolicyBytes"]:
        raise GateError("live policy differs from exact canonical two-statement policy")
    repair = aws_json(aws, env, "s3api", "list-object-versions", "--bucket", BUCKET, "--prefix", f"runs/{RUN_ID}/repairs/", "--max-keys", "1000", "--expected-bucket-owner", ACCOUNT)
    if repair.get("IsTruncated") is True or repair.get("Versions") or repair.get("DeleteMarkers"):
        raise GateError("repair prefix is not provably empty in one bounded page")
    rows: list[dict[str, Any]] = []
    markers: list[dict[str, Any]] = []
    for prefix in (f"runs/{RUN_ID}/runtime/", f"runs/{RUN_ID}/input/"):
        result = aws_json(aws, env, "s3api", "list-object-versions", "--bucket", BUCKET, "--prefix", prefix, "--max-keys", "1000", "--expected-bucket-owner", ACCOUNT)
        if result.get("IsTruncated") is True: raise GateError("frozen-prefix ledger exceeded bounded one-page read")
        rows.extend(result.get("Versions", [])); markers.extend(result.get("DeleteMarkers", []))
    assert_live_ledger(rows, markers, ledger)
    policy_path.write_bytes(inputs["afterPolicyBytes"])
    with policy_path.open("rb+") as stream:
        stream.flush()
        os.fsync(stream.fileno())
    return {"account": identity["Account"], "principalArn": identity["Arn"], "roleId": role["RoleId"], "bucketLocation": REGION,
            "versioning": "Enabled", "defaultEncryption": "AES256", "publicAccessBlock": block, "repairPrefixEmpty": True,
            "baselineLedgerVersions": 51, "beforePolicySha256": BEFORE_POLICY_SHA256}


def execute_transaction(args: argparse.Namespace, inputs: Mapping[str, Any], approval: Mapping[str, Any], paths: Mapping[str, Path], source: Mapping[str, Any]) -> dict[str, Any]:
    root = Path(args.source_root).resolve(strict=True)
    env = aws_env()
    reserved = reserve_workroot(Path(args.workroot), root)
    journal: dict[str, Any] = {"status": "RESERVED", "proposalSha256": inputs["proposalSha256"], "objectKey": inputs["object"]["key"], "sourceCommit": source["sourceCommit"], "sourceTree": source["sourceTree"]}
    canonical_journal(reserved["receipt.json"], journal)
    checks = prechecks(inputs, paths, env, reserved["freeze-policy.json"], read_json(paths["baseLedger"], "base ledger")[0])
    journal.update({"status": "PRECHECKS_PASSED", "prechecks": checks, "sourceSha256": OBJECT_SHA256, "sourceBytes": OBJECT_BYTES})
    canonical_journal(reserved["receipt.json"], journal)
    journal["status"] = "PUT_ATTEMPT_STARTED"
    canonical_journal(reserved["receipt.json"], journal)
    deadline = time.monotonic() + 300
    put = aws_call(paths["tool_aws"], env, "s3api", "put-object", "--bucket", BUCKET, "--key", inputs["object"]["key"],
                   "--body", str(inputs["sourcePath"]), "--expected-bucket-owner", ACCOUNT, "--checksum-algorithm", "SHA256", "--if-none-match", "*", deadline=deadline)
    if put.returncode:
        try:
            canonical_journal(reserved["put-response.json"], {"returnCode": put.returncode, "stdout": put.stdout[-4000:], "stderr": put.stderr[-4000:]})
        except OSError as exc:
            journal.update({"status": "PUT_FAILURE_RESPONSE_RECEIPT_FAILED", "putReturnCode": put.returncode, "responseReceiptError": str(exc)})
            try: canonical_journal(reserved["receipt.json"], journal)
            except OSError: pass
            raise GateError("conditional PUT failed/ambiguous and its response receipt could not be durably recorded; stop") from exc
        journal.update({"status": "PUT_FAILED_OR_AMBIGUOUS", "putReturnCode": put.returncode, "putStderr": put.stderr[-4000:]})
        canonical_journal(reserved["receipt.json"], journal)
        raise GateError("one conditional PUT failed/ambiguous; no retry, delete, or cleanup")
    try:
        response = strict_json_bytes(put.stdout.encode(), "PutObject response")
        version_id = response.get("VersionId")
        if not isinstance(version_id, str) or not version_id or version_id == "null" or not isinstance(response.get("ETag"), str) or not response["ETag"]:
            raise GateError("PutObject response lacks concrete VersionId or ETag")
    except Exception as exc:
        canonical_journal(reserved["put-response.json"], {"stdout": put.stdout[-4000:], "stderr": put.stderr[-4000:]})
        journal.update({"status": "PUT_SUCCEEDED_RESPONSE_UNBOUND", "putStdout": put.stdout[-4000:], "putStderr": put.stderr[-4000:]})
        canonical_journal(reserved["receipt.json"], journal)
        raise GateError("PUT may have succeeded but VersionId is unavailable; no retry") from exc
    durable_put = {"VersionId": version_id, "ETag": response.get("ETag"), "stdout": put.stdout[-4000:]}
    try:
        canonical_journal(reserved["put-response.json"], durable_put)
    except OSError as exc:
        journal.update({"status": "PUT_RESPONSE_RECEIPT_FAILED", "putResponse": durable_put, "responseReceiptError": str(exc)})
        try: canonical_journal(reserved["receipt.json"], journal)
        except OSError: pass
        raise GateError("PUT returned successfully but response receipt write failed; preserve partial journal and stop") from exc
    journal.update({"status": "PUT_VERSION_RECORDED", "putCount": 1, "putResponse": {"VersionId": version_id, "ETag": response.get("ETag")}, "object": inputs["object"]})
    canonical_journal(reserved["receipt.json"], journal)
    get = aws_call(paths["tool_aws"], env, "s3api", "get-object", "--bucket", BUCKET, "--key", inputs["object"]["key"],
                   "--version-id", version_id, "--expected-bucket-owner", ACCOUNT, str(reserved["readback.bin"]), deadline=deadline)
    if get.returncode:
        journal.update({"status": "READBACK_FAILED", "getReturnCode": get.returncode, "getStderr": get.stderr[-4000:]})
        canonical_journal(reserved["receipt.json"], journal)
        raise GateError("version-pinned GET failed; preserve receipt and stop")
    metadata = strict_json_bytes(get.stdout.encode(), "GetObject response")
    digest, size = sha256_file(reserved["readback.bin"])
    if metadata.get("VersionId") != version_id or digest != OBJECT_SHA256 or size != OBJECT_BYTES or reserved["readback.bin"].read_bytes() != inputs["sourceBytes"]:
        journal.update({"status": "READBACK_MISMATCH", "readbackVersionId": metadata.get("VersionId"), "readbackSha256": digest, "readbackBytes": size})
        canonical_journal(reserved["receipt.json"], journal)
        raise GateError("exact-version full-byte readback mismatch; do not retry or update freeze policy")
    readback = {"versionId": version_id, "sha256": digest, "bytes": size, "status": "PASS", "localPath": str(reserved["readback.bin"])}
    journal.update({"status": "READBACK_VERIFIED", "readback": readback})
    canonical_journal(reserved["receipt.json"], journal)
    policy_put = aws_call(paths["tool_aws"], env, "s3api", "put-bucket-policy", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT, "--policy", "file://" + str(reserved["freeze-policy.json"]), deadline=deadline)
    if policy_put.returncode:
        try:
            canonical_journal(reserved["policy-put-response.json"], {"returnCode": policy_put.returncode, "stdout": policy_put.stdout[-4000:], "stderr": policy_put.stderr[-4000:]})
        except OSError as exc:
            journal.update({"status": "POLICY_FAILURE_RESPONSE_RECEIPT_FAILED", "policyPutReturnCode": policy_put.returncode, "responseReceiptError": str(exc)})
            try: canonical_journal(reserved["receipt.json"], journal)
            except OSError: pass
            raise GateError("policy PUT failed/ambiguous and its response receipt could not be recorded; stop") from exc
        journal.update({"status": "POLICY_PUT_FAILED_OR_AMBIGUOUS", "policyPutReturnCode": policy_put.returncode, "policyPutStderr": policy_put.stderr[-4000:]})
        canonical_journal(reserved["receipt.json"], journal)
        raise GateError("single policy append failed/ambiguous; do not retry or cleanup")
    try:
        canonical_journal(reserved["policy-put-response.json"], {"returnCode": policy_put.returncode, "stdout": policy_put.stdout[-4000:], "stderr": policy_put.stderr[-4000:]})
    except OSError as exc:
        journal.update({"status": "POLICY_RESPONSE_RECEIPT_FAILED", "policyPutCount": 1, "responseReceiptError": str(exc)})
        try: canonical_journal(reserved["receipt.json"], journal)
        except OSError: pass
        raise GateError("policy PUT returned successfully but response receipt write failed; preserve partial journal and stop") from exc
    journal.update({"status": "POLICY_PUT_RECORDED", "policyPutCount": 1})
    canonical_journal(reserved["receipt.json"], journal)
    read = aws_json(paths["tool_aws"], env, "s3api", "get-bucket-policy", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT, deadline=deadline)
    canonical_journal(reserved["policy-readback.json"], read)
    effective = strict_json_bytes(read["Policy"].encode(), "effective policy readback")
    if effective != inputs["afterPolicy"] or sha256_bytes(canonical_policy(effective)) != AFTER_POLICY_SHA256:
        journal.update({"status": "POLICY_READBACK_MISMATCH", "effectiveFreezeCanonicalSha256": sha256_bytes(canonical_policy(effective))})
        canonical_journal(reserved["receipt.json"], journal)
        raise GateError("policy readback differs from exact approved canonical append")
    final = {"schemaVersion": 1, "kind": "phase6-bootstrap-repair", "account": ACCOUNT, "region": REGION, "profile": PROFILE,
             "bucket": BUCKET, "runId": RUN_ID, "basePublicationSha256": BASE_PUBLICATION_SHA256, "baseReceiptSha256": BASE_RECEIPT_SHA256,
             "previousFreezeCanonicalSha256": BEFORE_POLICY_SHA256, "sourceCommit": source["sourceCommit"], "sourceTree": source["sourceTree"],
             "commitManifestSha256": source["commitManifestSha256"], "completeSourceBindingSha256": source["completeSourceBindingSha256"],
             "proposalSha256": inputs["proposalSha256"], "object": {"role": inputs["object"]["role"], "key": inputs["object"]["key"],
             "uri": inputs["object"]["uri"], "sha256": OBJECT_SHA256, "bytes": OBJECT_BYTES, "versionId": version_id},
             "putResponse": {"VersionId": version_id, "ETag": response.get("ETag")}, "readback": readback,
             "effectiveFreezeCanonicalSha256": AFTER_POLICY_SHA256}
    canonical_journal(reserved["final-binding.json"], final)
    journal.update({"status": "COMPLETE", "effectiveFreezeCanonicalSha256": AFTER_POLICY_SHA256,
                    "finalBindingSha256": sha256_file(reserved["final-binding.json"])[0]})
    canonical_journal(reserved["receipt.json"], journal)
    return final


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", default=str(Path(__file__).resolve().parents[4]))
    parser.add_argument("--proposal")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--validate-source-only", action="store_true", help="validate exact source provenance locally; never calls AWS")
    parser.add_argument("--source-commit")
    parser.add_argument("--source-tree")
    parser.add_argument("--approval")
    parser.add_argument("--approval-sha256")
    parser.add_argument("--commit-manifest")
    parser.add_argument("--source-binding")
    parser.add_argument("--historical-binding")
    parser.add_argument("--historical-binding-sha256")
    parser.add_argument("--source-binding-sha256", help="exact separately approved successor binding SHA-256 for source-only validation")
    parser.add_argument("--commit-manifest-sha256", help="exact separately approved successor manifest SHA-256 for source-only validation")
    parser.add_argument("--base-publication")
    parser.add_argument("--base-receipt")
    parser.add_argument("--base-ledger")
    parser.add_argument("--workroot")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        root = Path(args.source_root).resolve(strict=True)
        if args.validate_source_only:
            if args.execute or not all((args.source_commit, args.source_tree, args.commit_manifest,
                                        args.source_binding, args.source_binding_sha256,
                                        args.commit_manifest_sha256,
                                        args.historical_binding, args.historical_binding_sha256)):
                raise GateError("--validate-source-only requires source commit/tree, successor manifest/binding+hash, and historical binding+hash; it cannot combine with --execute")
            if not HEX40.fullmatch(args.source_commit) or not HEX40.fullmatch(args.source_tree):
                raise GateError("source-only expected commit/tree must be concrete 40-hex IDs")
            if sha256_file(Path(args.source_binding))[0] != args.source_binding_sha256.lower():
                raise GateError("successor binding bytes differ from separately supplied exact SHA-256")
            if sha256_file(Path(args.commit_manifest))[0] != args.commit_manifest_sha256.lower():
                raise GateError("successor manifest bytes differ from separately supplied exact SHA-256")
            py_path, py_sha = TOOL_PINS["python"]
            git_path, git_sha = TOOL_PINS["git"]
            if (os.path.normcase(os.path.abspath(sys.executable)) != os.path.normcase(os.path.abspath(py_path))
                    or sha256_file(Path(py_path))[0] != py_sha or sha256_file(Path(git_path))[0] != git_sha):
                raise GateError("source-only runtime Python/Git differs from exact pinned executable paths or hashes")
            if args.historical_binding_sha256.lower() != HISTORICAL_BINDING_SHA256:
                raise GateError("historical binding SHA-256 differs from exact approved raw binding")
            paths = {"tool_git": Path(git_path), "commitManifest": Path(args.commit_manifest),
                     "sourceBinding": Path(args.source_binding), "historicalBinding": Path(args.historical_binding)}
            expected = {"sourceCommit": args.source_commit.lower(), "sourceTree": args.source_tree.lower()}
            source = validate_source_commit(root, expected, paths, {**os.environ, "GIT_OPTIONAL_LOCKS": "0"})
            print(json.dumps({"mode": "validate-source-only", "status": "OFFLINE_SOURCE_VALIDATED_NOT_EXECUTION_APPROVAL", **source,
                              "awsCalls": 0, "awsExecutableCheckedOrInvoked": False}, sort_keys=True, indent=2))
            return 0
        proposal = Path(args.proposal).resolve(strict=True) if args.proposal else None
        inputs = load_static_inputs(root, proposal)
        if not args.execute:
            print(json.dumps(offline_plan(inputs), sort_keys=True, indent=2))
            return 0
        if not args.workroot: raise GateError("--execute requires a fresh external --workroot")
        approval, paths = check_approval(args, inputs)
        source = validate_source_commit(root, approval, paths, aws_env())
        final = execute_transaction(args, inputs, approval, paths, source)
        print(json.dumps(final, sort_keys=True, indent=2))
        return 0
    except (GateError, OSError, subprocess.SubprocessError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
