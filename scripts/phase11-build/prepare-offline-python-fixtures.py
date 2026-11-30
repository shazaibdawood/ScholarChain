#!/usr/bin/env python3
"""Create a byte-verified, isolated Python fixture mirror for Phase 11."""
# Usage: python scripts/phase11-build/prepare-offline-python-fixtures.py --repo . --label local-python-mirror
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import subprocess
import sys

BASE = "24cd0554a98652fa0886673c61c7bb12a7c07945"
PROOF = "docs/agent-runs/phase-11/local-20261117/canonical-python-fixture-proof.json"
SUPPORT = {
    "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-binding.json": (31708, "1f95cf7076de8dcf5b0ecafef25befc89aaf87a619a0795a9d588ac541662004"),
    "docs/agent-runs/phase-06/seal-recovery-20261113/post-stage-helper-pins.json": (1323, "108c677861bb1371fcd007b699331ce40c7f91b06292e5d142c3c12d5e4d33b9"),
}
ACCEPTED_INPUTS = {
    "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json": (1326, "db02ef4ad4ca2b5617046688333e9902202fcee403752c61a02f0b2f07085f3a"),
    "docs/agent-runs/phase-06/emr-repair-20261113/encryption-recipe.json": (460, "3986035b0ba251f55142ad25e4e47e5bda2a1924ccda629cc0242d4f5a3872fb"),
    "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-before.json": (933, "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693"),
    "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-after.json": (1346, "79196b2cf4a795d10b13d18e0eb69d9ac752cf4700549b9a087ae7225c417a1d"),
    "docs/agent-runs/phase-06/emr-repair-20261113/commit-manifest.json": (14196, "517f2e496e8f566ad266179509deae32c9246693e207b77e2aefe30ed455f66e"),
    "infra/terraform/phase6-ohio-candidate-20261112/foundation-plan-binding-20261112-current.json": (6207, "bdad560d85edce58a94d8dc926fa3764999d72b7a4243a60b4b3dcda68c831dd"),
}
GIT_JSON_DEPENDENCIES = {
    "experiments/phase6/ohio-candidate-20261112/staging-plan.json": (31217, "18db47c70350a889b8733f1965240da3d9a3b5b0c39906e79fc1848e240c9465"),
    "experiments/phase6/ohio-candidate-20261112/yarn-submit-plan.json": (3551, "7d729a09c3b7693de78ef3e58d9f0f2624d9cea38c75862771793607a85d5248"),
}
ACCEPTED_INPUTS_MANIFEST = "docs/agent-runs/phase-11/local-20261117/infra09-accepted-inputs.json"
ACCEPTED_INPUTS_ROOT = "target/phase11-build/infra09-accepted-inputs"
TERRAFORM_CONFIG = "infra/terraform/phase6-ohio-candidate-20261112/terraform-aws-login.config"
TERRAFORM_FILES = {
    "infra/terraform/phase6-ohio-candidate-20261112/.terraform.lock.hcl",
}
ORACLE = "datasets/phase6/synthetic/expected-hand-checks.json"
ORACLE_SOURCE = r"C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\datasets\phase6\synthetic\expected-hand-checks.json"
MANIFEST_SOURCE = r"C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\docs\agent-runs\phase-06\source25-20261021\evidence\accepted-r3\source-4bbf31c286\manifest.json"
ORACLE_BYTES = 2472
ORACLE_SHA = "1b3f7b741885bb9914ec22d2329ee588e5cd775da9f0683cde133e7d829c74c1"
TESTS = {
    "tests/phase6/test_seal_recovery_guard.py",
    "tests/phase6/test_seal_recovery_controls.py",
    "tests/phase6/test_seal_recovery_control_gates.py",
    "tests/phase6/test_verify_native_outputs.py",
    "tests/phase6/verify_native_outputs.py",
    "tests/phase6/test_seal_recovery_verifier_integration.py",
}
LEGACY_GRAPH = {
    "datasets/phase6/synthetic/graph-export/schema_version=1/kind=author-mention/part-00000.jsonl": (2892, "98a89da0bca6030992a1b17e07cd0d2504b475a7551e697a4a8ae333f363452b"),
    "datasets/phase6/synthetic/graph-export/schema_version=1/kind=author-paper/part-00000.jsonl": (7556, "9ac0cdff6eb76d50b8b7ed9fa599d3f6cdcb821258f05ef9ae2852a3d45f124c"),
    "datasets/phase6/synthetic/graph-export/schema_version=1/kind=pair-candidate/part-00000.jsonl": (3696, "08cd96eb6144758d2d1bd4cded9eba18999ddb5717a2469c0ece345cb9f8ed2a"),
    "datasets/phase6/synthetic/graph-export/schema_version=1/kind=work/part-00000.jsonl": (5546, "ed2af6c37173f517c1c031a758b532708069fcc2056714e45e8779f024d5407c"),
}
LEGACY_GRAPH_ROOT = r"C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain"
TEXT_EXTENSIONS = {".py", ".json", ".tf", ".md", ".txt", ".sh"}
MAX_FILES = 200
MAX_BYTES = 8 * 1024 * 1024


class FixtureError(Exception):
    pass


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def git(root, *args, binary=False):
    p = subprocess.run(["git", *args], cwd=root, stdout=subprocess.PIPE,
                       stderr=subprocess.PIPE, check=False)
    if p.returncode:
        raise FixtureError("Git guard failed: " + p.stderr.decode("utf-8", "replace").strip())
    return p.stdout if binary else p.stdout.decode("utf-8").strip()


def safe_relative(value):
    p = PurePosixPath(value)
    if p.is_absolute() or ".." in p.parts or "\\" in value or not p.parts:
        raise FixtureError(f"Unsafe repository-relative path: {value!r}")
    return p


def no_symlink_components(root, relative):
    cursor = root
    for part in safe_relative(relative).parts:
        cursor = cursor / part
        if cursor.is_symlink():
            raise FixtureError(f"Symlink is not allowed in fixture input path: {relative}")


def accepted_oracle_row(root):
    proof_path = root / PROOF
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    retained = proof.get("retainedOracle", {})
    if retained.get("sourcePath") != ORACLE_SOURCE or retained.get("acceptedManifest") != MANIFEST_SOURCE:
        raise FixtureError("Retained oracle proof paths differ from the approved absolute paths")
    oracle_path = Path(ORACLE_SOURCE)
    manifest_path = Path(MANIFEST_SOURCE)
    for approved in (oracle_path, manifest_path):
        resolved = approved.resolve(strict=True)
        if str(resolved).casefold() != str(approved).casefold():
            raise FixtureError(f"Approved retained input resolves through a symlink or path alias: {approved}")
    if not manifest_path.is_file():
        raise FixtureError(f"Required accepted Source25 manifest is missing: {MANIFEST_SOURCE}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise FixtureError(f"Cannot read accepted Source25 manifest: {exc}") from exc
    rows = manifest.get("files", []) if isinstance(manifest, dict) else []
    matches = [row for row in rows if isinstance(row, dict) and
               ORACLE in (row.get("path"), row.get("sourcePath"), row.get("relativePath"))]
    if len(matches) != 1:
        raise FixtureError("Accepted Source25 manifest must contain exactly one expected-hand-checks.json row")
    row = matches[0]
    row_bytes = row.get("bytes", row.get("size"))
    row_sha = row.get("sha256", row.get("rawSha256"))
    if row_bytes != ORACLE_BYTES or row_sha != ORACLE_SHA:
        raise FixtureError("Accepted Source25 manifest row does not match the reviewed oracle length/hash")
    return row


def selected_paths(root):
    listed = git(root, "ls-tree", "-r", "--name-only", "-z", BASE, binary=True)
    paths = {item.decode("utf-8") for item in listed.split(b"\0") if item}
    selected = set(TESTS)
    prefixes = ("scripts/phase6/",)
    for name in paths:
        suffix = PurePosixPath(name).suffix.lower()
        if name.startswith("tests/phase6/") and suffix == ".py":
            selected.add(name)
        if name.startswith(prefixes) and suffix == ".py":
            selected.add(name)
        if name.startswith("scripts/phase6/") and suffix == ".sh":
            selected.add(name)
        if name.startswith("infra/terraform/phase6-ohio-candidate-20261112/") and suffix in {".tf", ".hcl", ".md"}:
            selected.add(name)
        if name.startswith("infra/terraform/phase6-ohio-candidate-20261112/") and suffix == ".tfvars":
            selected.add(name)
    selected.add("scripts/phase6/emr/verify_publication.py")
    selected.update(TERRAFORM_FILES)
    selected.add(TERRAFORM_CONFIG)
    selected.add("infra/terraform/phase6-ohio-candidate-20261112/foundation-plan-binding-20261112-current.json")
    missing = TESTS - paths
    if missing:
        raise FixtureError("Required accepted test/support source paths are absent: " + ", ".join(sorted(missing)))
    return sorted(selected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--label", required=True)
    args = parser.parse_args()
    if not args.label or args.label in {".", ".."} or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-" for c in args.label):
        raise FixtureError("Label must contain only letters, digits, dot, underscore, or dash")
    root = args.repo.resolve(strict=True)
    if not (root / ".git").exists():
        raise FixtureError("--repo must name the accepted repository root")
    if git(root, "rev-parse", "HEAD") != BASE:
        raise FixtureError(f"Unexpected HEAD; expected accepted base {BASE}")
    staged = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=root, check=False)
    if staged.returncode != 0:
        raise FixtureError("Staged diff must be empty")
    output_root = root / "target" / "phase11-build"
    if (root / "target").is_symlink() or output_root.is_symlink():
        raise FixtureError("Fixture output path must not contain symlinks")
    output_root = output_root.resolve()
    output_root.mkdir(parents=True, exist_ok=True)
    if output_root.is_symlink() or not output_root.is_relative_to(root):
        raise FixtureError("Fixture output root must remain under repository target/phase11-build")
    profile = output_root / args.label
    if profile.exists() or profile.is_symlink():
        raise FixtureError(f"Refusing existing fixture profile: {profile}")

    proof_path = root / PROOF
    if not proof_path.is_file() or proof_path.is_symlink():
        raise FixtureError(f"Canonical fixture proof is missing: {PROOF}")
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    if proof.get("base") != BASE:
        raise FixtureError("Canonical fixture proof base differs from accepted HEAD")
    oracle_source = Path(ORACLE_SOURCE)
    if not oracle_source.is_file():
        raise FixtureError(f"Required retained oracle input is missing: {ORACLE_SOURCE}")
    oracle_raw = oracle_source.read_bytes()
    if len(oracle_raw) != ORACLE_BYTES or digest(oracle_raw) != ORACLE_SHA:
        raise FixtureError("Retained expected-hand-checks oracle does not match reviewed raw bytes")
    if proof.get("retainedOracle", {}).get("rootFreshlyVerified") is not True:
        raise FixtureError("Retained oracle proof lacks root verification")
    oracle_row = accepted_oracle_row(root)

    changed = set(git(root, "diff", "--name-only", "HEAD").splitlines())
    selected = selected_paths(root)
    entries = []
    total = 0
    pending = []
    for rel in selected:
        no_symlink_components(root, rel)
        source = root / rel
        if not source.is_file():
            raise FixtureError(f"Selected source is missing or not a regular file: {rel}")
        current = source.read_bytes()
        base_raw = git(root, "show", f"{BASE}:{rel}", binary=True)
        is_test = rel.startswith("tests/phase6/") and rel.endswith(".py")
        is_working_test = (is_test or (rel.startswith("scripts/phase6/") and "/test_" in rel and rel.endswith(".py")))
        if current != base_raw and current.replace(b"\r\n", b"\n") != base_raw and not is_working_test:
            raise FixtureError(f"Unexpected dirty production/fixture input in scope: {rel}")
        if rel in changed and not is_working_test:
            raise FixtureError(f"Dirty non-test input in selected scope: {rel}")
        raw = current if is_working_test else base_raw
        total += len(raw)
        if len(selected) > MAX_FILES or total > MAX_BYTES:
            raise FixtureError(f"Selected fixture exceeds limits ({MAX_FILES} files, {MAX_BYTES} bytes)")
        pending.append((rel, raw, current, base_raw, "working-tree-test" if is_working_test and current != base_raw else "accepted-git-blob"))

    for rel, raw, current, base_raw, origin in pending:
        dest_rel = safe_relative(rel)
        destination = profile.joinpath(*dest_rel.parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(raw)
        copied = destination.read_bytes()
        if copied != raw:
            raise FixtureError(f"Post-copy bytes differ: {rel}")
        entries.append({
            "path": rel, "origin": origin, "bytes": len(raw), "rawSha256": digest(raw),
            "acceptedGitBlobSha256": digest(base_raw), "workingSourceSha256": digest(current),
            "originalSourceSha256Preserved": digest(current) == digest((root / rel).read_bytes()),
            "copiedBytes": len(copied), "copiedSha256": digest(copied),
        })

    for rel, (expected_bytes, expected_sha) in SUPPORT.items():
        raw = git(root, "show", f"{BASE}:{rel}", binary=True)
        if len(raw) != expected_bytes or digest(raw) != expected_sha:
            raise FixtureError(f"Canonical support blob mismatch: {rel}")
        working = root / rel
        no_symlink_components(root, rel)
        working_raw = working.read_bytes()
        proof_item = next((x for x in proof.get("canonicalSupportInputs", []) if x.get("path") == rel), None)
        if not proof_item or proof_item.get("expectedSha256") != expected_sha:
            raise FixtureError(f"Support proof binding mismatch: {rel}")
        destination = profile.joinpath(*safe_relative(rel).parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(raw)
        copied = destination.read_bytes()
        entries.append({"path": rel, "origin": "accepted-git-blob; working checkout may be CRLF", "bytes": len(raw),
                        "rawSha256": digest(raw), "workingSourceSha256": digest(working_raw),
                        "acceptedGitBlobSha256": digest(raw), "originalSourceSha256Preserved": digest(working_raw) == digest(working.read_bytes()),
                        "copiedBytes": len(copied), "copiedSha256": digest(copied)})

    for rel, (expected_bytes, expected_sha) in GIT_JSON_DEPENDENCIES.items():
        raw = git(root, "show", f"{BASE}:{rel}", binary=True)
        if len(raw) != expected_bytes or digest(raw) != expected_sha:
            raise FixtureError(f"Accepted Git JSON dependency mismatch: {rel}")
        try:
            json.loads(raw)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise FixtureError(f"Accepted Git JSON dependency is invalid: {rel}") from exc
        destination = profile.joinpath(*safe_relative(rel).parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(raw)
        copied = destination.read_bytes()
        entries.append({"path": rel, "origin": "accepted Git blob", "bytes": len(raw),
                        "rawSha256": digest(raw), "acceptedGitBlobSha256": digest(raw),
                        "copiedBytes": len(copied), "copiedSha256": digest(copied)})

    accepted_manifest_path = root / ACCEPTED_INPUTS_MANIFEST
    accepted_manifest = json.loads(accepted_manifest_path.read_text(encoding="utf-8"))
    if accepted_manifest.get("base") != BASE:
        raise FixtureError("Parent-verified accepted-input snapshot has a different base")
    accepted_rows = {row.get("path"): row for row in accepted_manifest.get("rows", []) if isinstance(row, dict)}
    for rel, (expected_bytes, expected_sha) in ACCEPTED_INPUTS.items():
        row = accepted_rows.get(rel)
        if not row or row.get("bytes") != expected_bytes or row.get("sha256") != expected_sha:
            raise FixtureError(f"Parent snapshot manifest binding mismatch: {rel}")
        source = root / ACCEPTED_INPUTS_ROOT / rel
        no_symlink_components(root, f"{ACCEPTED_INPUTS_ROOT}/{rel}")
        raw = source.read_bytes()
        if len(raw) != expected_bytes or digest(raw) != expected_sha:
            raise FixtureError(f"Parent-verified accepted blob mismatch: {rel}")
        destination = profile.joinpath(*safe_relative(rel).parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(raw)
        copied = destination.read_bytes()
        entries.append({"path": rel, "origin": "parent-verified accepted Git blob", "bytes": len(raw),
                        "rawSha256": digest(raw), "acceptedGitBlobSha256": digest(raw),
                        "copiedBytes": len(copied), "copiedSha256": digest(copied)})

    graph_proof = proof.get("legacyGraphInputs", {})
    if graph_proof.get("acceptedManifestSha256") != "835d27332c82285d7939905c20111a154d3bc7bdfe0c019ecf408fecf13bfc04":
        raise FixtureError("Legacy graph accepted-manifest binding differs from approved proof")
    legacy_root = Path(LEGACY_GRAPH_ROOT)
    manifest_path = legacy_root / "docs/agent-runs/phase-06/source25-20261021/evidence/accepted-r3/source-4bbf31c286/manifest.json"
    if str(legacy_root.resolve(strict=True)).casefold() != LEGACY_GRAPH_ROOT.casefold():
        raise FixtureError("Retained Source25 repository root resolves through a symlink or path alias")
    if str(manifest_path.resolve(strict=True)).casefold() != str(manifest_path).casefold():
        raise FixtureError("Accepted Source25 manifest resolves through a symlink or path alias")
    manifest_raw = manifest_path.read_bytes()
    if digest(manifest_raw) != graph_proof["acceptedManifestSha256"]:
        raise FixtureError("Retained accepted Source25 manifest differs from the proof binding")
    try:
        retained_manifest = json.loads(manifest_raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise FixtureError(f"Cannot parse retained accepted Source25 manifest: {exc}") from exc
    retained_rows = retained_manifest.get("files", []) if isinstance(retained_manifest, dict) else []
    for rel, (expected_bytes, expected_sha) in LEGACY_GRAPH.items():
        item = next((x for x in graph_proof.get("files", []) if x.get("path") == rel), None)
        source_path = item.get("sourcePath") if item else None
        expected_source = legacy_root / PurePosixPath(rel)
        if (not item or item.get("bytes") != expected_bytes or item.get("sha256") != expected_sha
                or source_path != str(expected_source)):
            raise FixtureError(f"Legacy graph input differs from accepted proof: {rel}")
        source = Path(source_path)
        if str(source.resolve(strict=True)).casefold() != source_path.casefold():
            raise FixtureError(f"Retained legacy graph input resolves through a symlink or path alias: {rel}")
        rows = [row for row in retained_rows if isinstance(row, dict) and
                rel in (row.get("path"), row.get("sourcePath"), row.get("relativePath"))]
        if len(rows) != 1:
            raise FixtureError(f"Accepted Source25 manifest must bind exactly one legacy graph input: {rel}")
        row = rows[0]
        row_bytes = row.get("bytes", row.get("size"))
        row_sha = row.get("sha256", row.get("rawSha256"))
        if row_bytes != expected_bytes or row_sha != expected_sha:
            raise FixtureError(f"Accepted Source25 manifest binding mismatch: {rel}")
        raw = source.read_bytes()
        if len(raw) != expected_bytes or digest(raw) != expected_sha:
            raise FixtureError(f"Retained legacy graph input differs from accepted proof: {rel}")
        destination = profile.joinpath(*safe_relative(rel).parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(raw)
        copied = destination.read_bytes()
        entries.append({"path": rel, "origin": "retained exact Source25 input; accepted manifest and canonical proof",
                        "bytes": len(raw), "rawSha256": digest(raw), "acceptedManifestRow": row,
                        "copiedBytes": len(copied), "copiedSha256": digest(copied)})

    classification = json.loads((root / "docs/agent-runs/phase-11/local-20261117/human-file-classification.json").read_text(encoding="utf-8"))
    if classification.get("verbatimHumanAnswer") != "Non-secret project configuration" or classification.get("scope", "").find("offline checksum fixture use are authorized") < 0:
        raise FixtureError("Terraform login config lacks exact human non-secret classification")
    config_raw = git(root, "show", f"{BASE}:{TERRAFORM_CONFIG}", binary=True)
    config_current = (root / TERRAFORM_CONFIG).read_bytes()
    if config_current != config_raw and config_current.replace(b"\r\n", b"\n") != config_raw:
        raise FixtureError("Unexpected dirty Terraform login config")
    if TERRAFORM_CONFIG not in selected:
        raise FixtureError("Terraform login config is not in selected fixture closure")

    oracle_dest = profile.joinpath(*safe_relative(ORACLE).parts)
    oracle_dest.parent.mkdir(parents=True, exist_ok=True)
    oracle_dest.write_bytes(oracle_raw)
    copied_oracle = oracle_dest.read_bytes()
    entries.append({"path": ORACLE, "origin": "retained exact repository oracle; accepted Source25 manifest row",
                    "bytes": len(oracle_raw), "rawSha256": digest(oracle_raw), "acceptedManifestRow": oracle_row,
                    "copiedBytes": len(copied_oracle), "copiedSha256": digest(copied_oracle)})
    manifest = {"acceptedHead": BASE, "label": args.label, "fileCount": len(entries),
                "totalInputBytes": sum(row["bytes"] for row in entries), "inputs": entries}
    if manifest["fileCount"] > MAX_FILES or manifest["totalInputBytes"] > MAX_BYTES:
        raise FixtureError("Complete fixture profile exceeds configured file/byte limit")
    receipt = profile / "fixture-manifest.json"
    receipt.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps({"profile": str(profile), "manifest": str(receipt), "fileCount": manifest["fileCount"],
                      "totalInputBytes": manifest["totalInputBytes"]}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (FixtureError, OSError, UnicodeError, json.JSONDecodeError) as exc:
        print(f"fixture preparation refused: {exc}", file=sys.stderr)
        raise SystemExit(2)
