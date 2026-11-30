"""Prepare and verify the pinned, local-only Phase 13 reproduction inputs."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import time

from scripts.phase13 import common

ROOT = common.ROOT
SPEC = ROOT / "tests/phase13/fixtures/accepted-reproduction-inputs.json"
MAX_FILES, MAX_TOTAL, MAX_FILE = 300, 8 * 1024 * 1024, 2 * 1024 * 1024
MANIFEST = "bundle-manifest.json"
EXPECTED_GIT_TEXT = {
    "tests/phase7/fixtures/acquired-connected-phase6.json",
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-artifact-hash-inventory.json",
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-relation-schema-inventory.json",
    "docs/agent-runs/phase-06/local-closure-20261114-v2/phase7-storage-contract-audit.json",
}


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _relative(value, label):
    if (not isinstance(value, str) or not value or "\\" in value or "\x00" in value
            or ":" in value):
        common.fail(f"unsafe {label} path")
    path = PurePosixPath(value)
    if (path.is_absolute() or re.match(r"^[A-Za-z]:", value)
            or any(part in ("", ".", "..") for part in value.split("/"))):
        common.fail(f"unsafe {label} path")
    return path


def _read_bounded(path: Path, expected_bytes: int, expected_sha: str, *, label: str):
    safe = common._safe_path(path, must_exist=True)
    st = safe.stat()
    if not stat.S_ISREG(st.st_mode) or st.st_size != expected_bytes or st.st_size > MAX_FILE:
        common.fail(f"{label} size/type mismatch: {path}", 3)
    data = safe.read_bytes()
    if len(data) != expected_bytes or _digest(data) != expected_sha:
        common.fail(f"{label} SHA256 mismatch: {path}", 3)
    return data


def _spec():
    common._safe_path(SPEC, must_exist=True)
    raw = SPEC.read_bytes()
    data = common.read_json(SPEC)
    if (data.get("schemaVersion") != 1 or data.get("designation") != "accepted-local-reproduction-fixtures"
            or data.get("acceptedSourceCommit") != "1dffad321f2aa1203db198e044fcec7488bd2270"
            or data.get("resourceBounds") != {"maxFiles": MAX_FILES, "maxTotalBytes": MAX_TOTAL,
                                               "maxFileBytes": MAX_FILE}):
        common.fail("accepted fixture specification identity/bounds mismatch")
    if {row.get("path") for row in data.get("gitTextInputs", [])} != EXPECTED_GIT_TEXT:
        common.fail("accepted fixture Git text input paths mismatch")
    if len(data.get("gitTextInputs", [])) != 4 or len(data.get("retainedInputs", [])) != 6:
        common.fail("accepted fixture input counts mismatch")
    acquired = data.get("acquiredOutput", {})
    if len(acquired.get("files", [])) != 235 or acquired.get("rootRelative") != "target/phase6-source25-experiment/acquired-connected/output":
        common.fail("accepted acquired-output inventory identity mismatch")
    return data, _digest(raw)


def _source_identity(candidate_manifest):
    return common.source_info(candidate_manifest)


def _prepare_git_text(data: bytes, row: dict) -> bytes:
    """Bind candidate bytes to canonical HEAD and the accepted raw fixture."""
    canonical = data.replace(b"\r\n", b"\n")
    if (len(canonical) != row["canonicalBytes"]
            or _digest(canonical) != row["canonicalSha256"]):
        common.fail("candidate Git text canonical binding mismatch", 3)

    rule = row["reproductionRule"]
    if rule == "identity":
        if (len(data) != row["headBytes"] or len(data) != row["bytes"]
                or _digest(data) != row["headSha256"] or _digest(data) != row["sha256"]
                or hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
                != row["baseGitBlobSha1"]):
            common.fail("identity Git text source binding mismatch", 3)
        return data

    if rule == "git-lf-to-accepted-crlf":
        canonical_blob = hashlib.sha1(
            b"blob " + str(len(canonical)).encode() + b"\0" + canonical
        ).hexdigest()
        if (len(canonical) != row["headBytes"]
                or _digest(canonical) != row["headSha256"]
                or canonical_blob != row["baseGitBlobSha1"]):
            common.fail("normalized Git text HEAD binding mismatch", 3)
        if data == canonical:
            prepared = data.replace(b"\n", b"\r\n")
        else:
            prepared = data
        if len(prepared) != row["bytes"] or _digest(prepared) != row["sha256"]:
            common.fail("prepared historical Git text bytes mismatch", 3)
        return prepared

    common.fail("unsupported Git text reproduction rule")


def _copy_verified(source: Path, destination: Path, size: int, sha: str, label: str):
    data = _read_bounded(source, size, sha, label=label)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("xb") as stream:
        stream.write(data)
    return {"path": destination.relative_to(destination.parents[2]).as_posix(),
            "bytes": len(data), "sha256": _digest(data)}


def _acquired_inventory_rows(parsed, acquired_spec):
    """Project the accepted run's archived rows onto the fixture pin schema."""
    if type(parsed) is not dict or set(parsed) != {"bindingFileSha256", "runs"}:
        common.fail("acquired output inventory schema mismatch")
    runs = parsed["runs"]
    if type(runs) is not list:
        common.fail("acquired output inventory runs schema mismatch")
    selected = [row for row in runs if type(row) is dict and row.get("run") == "acquired-connected"]
    if len(selected) != 1 or selected[0].get("runId") != acquired_spec["runId"]:
        common.fail("acquired output inventory run identity mismatch", 3)
    archived = selected[0].get("files")
    if type(archived) is not list:
        common.fail("acquired output inventory file rows schema mismatch")
    rows = []
    seen = set()
    for row in archived:
        if (type(row) is not dict or not isinstance(row.get("path"), str)
                or type(row.get("bytes")) is not int
                or not isinstance(row.get("sha256"), str)):
            common.fail("acquired output inventory file row schema mismatch")
        if "matches" in row and row["matches"] is not True:
            common.fail("acquired output inventory row reports integrity mismatch", 3)
        if "actualSha256" in row and row["actualSha256"] != row["sha256"]:
            common.fail("acquired output inventory row checksum mismatch", 3)
        projected = {key: row[key] for key in ("path", "bytes", "sha256")}
        if projected["path"] in seen:
            common.fail("duplicate acquired output inventory path", 3)
        seen.add(projected["path"])
        rows.append(projected)
    rows.sort(key=lambda row: row["path"])
    expected = acquired_spec["files"]
    if len(rows) != len(expected) or rows != sorted(expected, key=lambda row: row["path"]):
        common.fail("acquired output inventory rows differ from accepted specification", 3)
    return rows


def prepare(args):
    started = time.monotonic()
    spec, spec_sha = _spec()
    source = _source_identity(args.candidate_manifest)
    retained_root = common._safe_path(Path(args.retained_root), must_exist=True)
    if not retained_root.is_dir():
        common.fail("--retained-root must be an existing directory", 3)
    output = common.new_output(Path(args.output))
    if output == retained_root or output.is_relative_to(retained_root) or retained_root.is_relative_to(output):
        common.fail("output must be separate from retained source data")

    entries = []
    payloads = []
    total = 0
    git_rows = {row["path"]: row for row in spec["gitTextInputs"]}
    for rel, row in git_rows.items():
        src = common._safe_path(ROOT / rel, must_exist=True)
        source_stat = src.stat()
        if (not stat.S_ISREG(source_stat.st_mode)
                or source_stat.st_size not in {row["headBytes"], row["bytes"]}
                or source_stat.st_size > MAX_FILE):
            common.fail(f"candidate Git text input size/type mismatch: {rel}", 3)
        data = src.read_bytes()
        if len(data) != source_stat.st_size:
            common.fail(f"candidate Git text input changed while reading: {rel}", 3)
        prepared = _prepare_git_text(data, row)
        if len(prepared) != row["bytes"] or _digest(prepared) != row["sha256"]:
            common.fail(f"prepared historical Git text bytes mismatch: {rel}", 3)
        entries.append({"group": "git-text", "path": rel, "bytes": len(prepared), "sha256": _digest(prepared)})
        payloads.append(("git-text", rel, prepared))
        total += len(prepared)
        if len(entries) > MAX_FILES or total > MAX_TOTAL:
            common.fail("fixture bundle exceeds accepted aggregate bounds")

    for row in spec["retainedInputs"]:
        rel = _relative(row["path"], "retained input")
        src = common._safe_path(retained_root.joinpath(*rel.parts), must_exist=True)
        data = _read_bounded(src, row["bytes"], row["sha256"], label="retained input")
        entries.append({"group": "retained", "path": rel.as_posix(), "bytes": len(data), "sha256": _digest(data)})
        payloads.append(("retained", rel.as_posix(), data))
        total += len(data)
        if len(entries) > MAX_FILES or total > MAX_TOTAL:
            common.fail("fixture bundle exceeds accepted aggregate bounds")

    acquired = spec["acquiredOutput"]
    inventory_rel = _relative(acquired["inventorySourcePath"], "inventory source")
    inventory_path = common._safe_path(ROOT.joinpath(*inventory_rel.parts), must_exist=True)
    inventory = _read_bounded(inventory_path, inventory_path.stat().st_size,
                               acquired["inventoryRawSha256"], label="acquired output inventory")
    parsed = common.read_json(inventory_path)
    rows = _acquired_inventory_rows(parsed, acquired)
    acquired_root_rel = _relative(acquired["rootRelative"], "acquired output root")
    for row in rows:
        rel = _relative(row["path"], "acquired output file")
        size = row["bytes"]
        sha = row["sha256"]
        if type(size) is not int or size < 0 or size > MAX_FILE or not re.fullmatch(r"[0-9a-f]{64}", sha):
            common.fail("invalid acquired output size/hash row")
        src = common._safe_path(retained_root.joinpath(*acquired_root_rel.parts, *rel.parts), must_exist=True)
        data = _read_bounded(src, size, sha, label="acquired output file")
        entries.append({"group": "acquired-output", "path": rel.as_posix(), "bytes": len(data), "sha256": _digest(data)})
        payloads.append(("acquired-output", rel.as_posix(), data))
        total += len(data)
        if len(entries) > MAX_FILES or total > MAX_TOTAL:
            common.fail("fixture bundle exceeds accepted aggregate bounds")

    if len(entries) != 245 or total > MAX_TOTAL:
        common.fail("prepared fixture count/size differs from fixed resource bounds")
    if time.monotonic() - started > 30:
        common.fail("fixture preparation exceeded 30 second bound", 4)
    output.mkdir(parents=False)
    for group, rel, data in payloads:
        destination = output / group / Path(*_relative(rel, "prepared fixture").parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("xb") as stream:
            stream.write(data)
    manifest = {"schemaVersion": 1, "designation": "accepted-local-reproduction-fixtures",
                "source": source, "acceptedFixtureSourceCommit": spec["acceptedSourceCommit"],
                "specificationSha256": spec_sha, "inputCount": len(entries),
                "inputBytes": total, "inputs": entries, "cloud": False,
                "fixtureResponses": "accepted retained bytes; no generation or human evaluation"}
    (output / MANIFEST).write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    for path in output.rglob("*"):
        path.chmod(stat.S_IREAD if path.is_file() else stat.S_IREAD | stat.S_IEXEC)
    output.chmod(stat.S_IREAD | stat.S_IEXEC)
    print(f"RESULT fixtures PREPARED files={len(entries)} bytes={total} bundle={output}")


def verify_bundle(bundle: Path, candidate_manifest=None):
    started = time.monotonic()
    spec, spec_sha = _spec()
    bundle = common._safe_path(bundle, must_exist=True)
    if not bundle.is_dir():
        common.fail("fixture bundle must be a directory", 3)
    try:
        bundle.relative_to(ROOT)
    except ValueError:
        pass
    else:
        common.fail("fixture bundle must be outside the source checkout", 3)
    try:
        ROOT.relative_to(bundle)
    except ValueError:
        pass
    else:
        common.fail("fixture bundle cannot contain the source checkout", 3)
    manifest_path = bundle / MANIFEST
    manifest = common.read_json(manifest_path)
    current_source = _source_identity(candidate_manifest)
    if (type(manifest) is not dict or set(manifest) != {
                "schemaVersion", "designation", "source", "acceptedFixtureSourceCommit",
                "specificationSha256", "inputCount",
                "inputBytes", "inputs", "cloud", "fixtureResponses"}
            or manifest.get("schemaVersion") != 1
            or manifest.get("designation") != "accepted-local-reproduction-fixtures"
            or manifest.get("source") != current_source
            or manifest.get("acceptedFixtureSourceCommit") != spec["acceptedSourceCommit"]
            or manifest.get("specificationSha256") != spec_sha
            or manifest.get("cloud") is not False
            or manifest.get("fixtureResponses") != "accepted retained bytes; no generation or human evaluation"):
        common.fail("fixture bundle source/specification binding mismatch", 3)
    expected = []
    for row in spec["gitTextInputs"]:
        expected.append(("git-text", row["path"], row["bytes"], row["sha256"]))
    for row in spec["retainedInputs"]:
        expected.append(("retained", row["path"], row["bytes"], row["sha256"]))
    for row in spec["acquiredOutput"]["files"]:
        expected.append(("acquired-output", row["path"], row["bytes"], row["sha256"]))
    if len(expected) != 245 or manifest.get("inputCount") != len(expected):
        common.fail("fixture bundle expected input count mismatch", 3)
    actual_rows = manifest.get("inputs")
    if type(actual_rows) is not list or len(actual_rows) != len(expected):
        common.fail("fixture bundle manifest inputs mismatch", 3)
    actual = {(x.get("group"), x.get("path")): x for x in actual_rows if type(x) is dict}
    if len(actual) != len(expected):
        common.fail("fixture bundle has duplicate or malformed inventory rows", 3)
    total = 0
    for group, rel, size, sha in expected:
        row = actual.get((group, rel))
        if row != {"group": group, "path": rel, "bytes": size, "sha256": sha}:
            common.fail(f"fixture manifest pin mismatch: {group}/{rel}", 3)
        file_path = common._safe_path(bundle / group / Path(*_relative(rel, "bundle").parts), must_exist=True)
        _read_bounded(file_path, size, sha, label="prepared fixture")
        total += size
    allowed = {MANIFEST}
    allowed.update(f"{group}/{rel}" for group, rel, _, _ in expected)
    observed = set()
    for current, directories, files in os.walk(bundle, followlinks=False):
        base = Path(current)
        for name in directories:
            item = base / name
            if item.is_symlink() or getattr(item.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
                common.fail("fixture bundle contains a symlink/reparse directory", 3)
        for name in files:
            item = base / name
            if item.is_symlink() or getattr(item.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
                common.fail("fixture bundle contains a symlink/reparse file", 3)
            observed.add(item.relative_to(bundle).as_posix())
    if observed != allowed:
        common.fail("fixture bundle contains missing or unlisted files", 3)
    if total != manifest.get("inputBytes") or total > MAX_TOTAL or time.monotonic() - started > 30:
        common.fail("fixture bundle aggregate/validation bound mismatch", 3)
    return {"path": str(bundle), "files": len(expected), "bytes": total,
            "source": current_source, "specificationSha256": spec_sha,
            "manifestSha256": _digest(manifest_path.read_bytes()), "inputs": actual_rows}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-manifest", type=Path)
    parser.add_argument("--retained-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        prepare(args)
        return 0
    except common.Failure as exc:
        print(f"ERROR[{exc.code}]: {exc}", file=os.sys.stderr)
        return exc.code


if __name__ == "__main__":
    raise SystemExit(main())
