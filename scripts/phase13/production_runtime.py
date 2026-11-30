"""Offline verification and local packaging support for the Phase 13 runtime."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import stat
import urllib.parse

from . import common

ROOT = common.ROOT
STAGE = ROOT / "target/phase13-production/python-runtime"
CONTRACT_PATH = ROOT / "scripts/phase13/production-python-runtime-contract.json"
LEDGER_PATH = ROOT / "docs/dependency-ledger.md"
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
MAX_LOCK_BYTES = 1024 * 1024
MAX_WHEELHOUSE_BYTES = 134217728
CONTRACT_TEST_STAGE_RELATIVE = "target/phase13-production-contract-tests"
CONTRACT_TEST_MAIN = "edu.uic.scholarchain.tests.phase13.ProductionImageTestRunner"
CONTRACT_TEST_SUITES = (
    "edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite",
    "edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite",
)
CONTRACT_TEST_PREFIXES = (
    "edu/uic/scholarchain/tests/phase13/ProductionImageTestRunner",
    "edu/uic/scholarchain/services/ProductionHttpRagRpcBoundarySuite",
    "edu/uic/scholarchain/storage/ProductionDurableHttpWorkerIntegrationSuite",
)
MAX_CONTRACT_TEST_FILES = 128
MAX_CONTRACT_TEST_BYTES = 128 * 1024 * 1024
MAX_CONTRACT_TEST_MANIFEST = 1024 * 1024
CPU_RUNTIME_MANIFEST_FIELDS = {
    "schema", "platform", "python", "directPackages", "pinsSource", "runtimeLimits",
    "pinSelection", "completePinnedTransitiveClosure", "closureSource", "hostMetadataObservations",
    "requirementsLock", "offlineInstallation", "acquisitionLog", "totalWheelBytes", "wheelLimitBytes", "wheels",
}


def _contract() -> dict:
    contract = common.read_json(CONTRACT_PATH, max_bytes=256 * 1024)
    expected = {"schema", "authority", "stageRelativePath", "manifestSchema", "wheelhouseDirectory",
                "requirementsLockPath", "offlineInstallManifestPath", "installationMethod", "networkPolicy"}
    if not isinstance(contract, dict) or set(contract) != expected:
        raise ValueError("CPU runtime contract has an unknown or incomplete schema")
    if contract["schema"] != "scholarchain.phase13.local-cpu-runtime-stage.v1":
        raise ValueError("unsupported CPU runtime stage contract")
    if contract["authority"] != {
        "path": "docs/dependency-ledger.md",
        "sectionSchema": "scholarchain.phase13.production-runtime-pins.v1",
        "beginMarker": "<!-- BEGIN SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->",
        "endMarker": "<!-- END SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->",
    }:
        raise ValueError("CPU runtime contract ledger authority reference mismatch")
    if (contract["stageRelativePath"] != "target/phase13-production/python-runtime"
            or contract["manifestSchema"] != "scholarchain.phase13.local-cpu-runtime-manifest.v1"
            or contract["wheelhouseDirectory"] != "wheels"
            or contract["requirementsLockPath"] != "requirements.lock"
            or contract["offlineInstallManifestPath"] != "offline-install-manifest.json"
            or contract["installationMethod"] != "stdlib-zipfile-unpack-no-code-execution"):
        raise ValueError("unsupported local CPU runtime staging contract")
    return contract


def load_ledger_pins(ledger_path: Path | None = None, *, verify_worker_source: bool = True) -> tuple[dict, str]:
    contract = _contract()
    path = common._safe_path(Path(ledger_path) if ledger_path is not None else LEDGER_PATH, must_exist=True)
    if path.stat().st_size > 8 * 1024 * 1024:
        raise ValueError("dependency ledger exceeds the 8 MiB bound")
    raw = path.read_bytes()
    text = raw.decode("utf-8", errors="strict")
    begin = contract["authority"]["beginMarker"]
    end = contract["authority"]["endMarker"]
    if text.count(begin) != 1 or text.count(end) != 1:
        raise ValueError("dependency ledger production-runtime markers must each occur exactly once")
    start = text.index(begin) + len(begin)
    finish = text.index(end)
    if finish <= start:
        raise ValueError("dependency ledger runtime section markers are misordered")
    section = text[start:finish]
    match = re.fullmatch(r"\s*```json\s*\n(.*?)\n```\s*", section, flags=re.DOTALL)
    if match is None:
        raise ValueError("dependency ledger runtime pin section must contain exactly one fenced JSON object")
    encoded = match.group(1).encode("utf-8")

    def no_duplicate_keys(rows):
        result = {}
        for key, value in rows:
            if key in result:
                raise ValueError("dependency ledger runtime pin JSON contains a duplicate key")
            result[key] = value
        return result

    pins = json.loads(encoded.decode("utf-8", errors="strict"), object_pairs_hook=no_duplicate_keys)
    expected_keys = {"schema", "targetPlatform", "python", "runtimeLimits", "directPackages",
                     "pinnedWheelClosure", "closureCounts", "acceptedMiniLm", "pythonWorker"}
    if not isinstance(pins, dict) or set(pins) != expected_keys or pins.get("schema") != contract["authority"]["sectionSchema"]:
        raise ValueError("dependency ledger CPU runtime pin section schema mismatch")
    if pins["targetPlatform"] != "linux/amd64":
        raise ValueError("dependency ledger CPU runtime platform must be Linux amd64")
    python = pins["python"]
    if (not isinstance(python, dict) or set(python) != {"implementation", "version", "sourceImage"}
            or python["implementation"] != "CPython" or python["version"] != "3.12.3"
            or not isinstance(python["sourceImage"], str) or not re.fullmatch(
                r"[A-Za-z0-9._/-]+@sha256:[0-9a-f]{64}", python["sourceImage"])):
        raise ValueError("dependency ledger Python runtime identity is malformed")
    limits = pins["runtimeLimits"]
    limit_keys = {"maximumWheelhouseBytes", "maximumArtifactBytes", "maximumExpandedRuntimeBytes",
                  "maximumRuntimeFiles", "maximumMetadataBytes", "maximumDownloadSeconds"}
    if (not isinstance(limits, dict) or set(limits) != limit_keys
            or any(type(limits[key]) is not int or limits[key] <= 0 for key in limit_keys)
            or limits["maximumWheelhouseBytes"] > MAX_WHEELHOUSE_BYTES
            or limits["maximumArtifactBytes"] > MAX_WHEELHOUSE_BYTES
            or limits["maximumExpandedRuntimeBytes"] > 536870912
            or limits["maximumRuntimeFiles"] > 50000
            or limits["maximumMetadataBytes"] > MAX_MANIFEST_BYTES
            or limits["maximumDownloadSeconds"] > 300):
        raise ValueError("dependency ledger runtime limits exceed supported local bounds")
    direct = pins["directPackages"]
    closure = pins["pinnedWheelClosure"]
    if (not isinstance(direct, list) or len(direct) != 3 or not isinstance(closure, list) or len(closure) != 29
            or pins["closureCounts"] != {"total": 29, "direct": 3, "additionalMetadataObservations": 26}):
        raise ValueError("dependency ledger wheel closure counts do not match the approved 29-pin set")
    package_map = {}
    for row in closure:
        if (not isinstance(row, dict) or set(row) != {"name", "version"}
                or not isinstance(row["name"], str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", row["name"])
                or not isinstance(row["version"], str) or not re.fullmatch(r"[A-Za-z0-9.+!-]+", row["version"])):
            raise ValueError("dependency ledger contains a malformed wheel pin")
        name = re.sub(r"[-_.]+", "-", row["name"]).lower()
        if name in package_map:
            raise ValueError("dependency ledger wheel pins have duplicate normalized names")
        package_map[name] = row["version"]
    direct_map = {}
    for row in direct:
        if not isinstance(row, dict) or set(row) != {"name", "version"}:
            raise ValueError("dependency ledger direct package pin is malformed")
        name = re.sub(r"[-_.]+", "-", row["name"]).lower()
        if name in direct_map or package_map.get(name) != row["version"]:
            raise ValueError("direct package pin is duplicated or absent from the complete wheel closure")
        direct_map[name] = row["version"]
    if set(direct_map) != {"numpy", "onnxruntime", "tokenizers"}:
        raise ValueError("dependency ledger direct CPU package set differs from accepted model runtime")
    model = pins["acceptedMiniLm"]
    model_keys = {"modelId", "revision", "artifactSha256", "dimension", "licenseId", "settingsHash", "assets"}
    if (not isinstance(model, dict) or set(model) != model_keys
            or model["modelId"] != "sentence-transformers/all-MiniLM-L6-v2"
            or model["revision"] != "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
            or model["artifactSha256"] != "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
            or model["dimension"] != 384 or model["licenseId"] != "Apache-2.0"
            or model["settingsHash"] != "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"):
        raise ValueError("dependency ledger accepted MiniLM binding differs from Phase 8")
    worker = pins["pythonWorker"]
    if not isinstance(worker, dict) or set(worker) != {"path", "sha256"} or worker["path"] != "scripts/phase13/local_minilm_worker.py" or not re.fullmatch(r"[0-9a-f]{64}", str(worker["sha256"])):
        raise ValueError("dependency ledger worker source binding is malformed")
    worker_path = common._safe_path(ROOT / worker["path"], must_exist=True)
    if verify_worker_source and common.file_hash(worker_path) != worker["sha256"]:
        raise ValueError("local CPU worker differs from the source hash in the dependency ledger")
    spec = importlib.util.spec_from_file_location("phase13_pinned_minilm_worker", worker_path)
    if spec is None or spec.loader is None:
        raise ValueError("ledger-bound local CPU worker cannot be inspected")
    worker_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker_module)
    if (worker_module.MODEL_ID != model["modelId"] or worker_module.REVISION != model["revision"]
            or worker_module.MODEL_SHA256 != model["artifactSha256"]
            or worker_module.DIMENSION != model["dimension"]
            or worker_module.LICENSE_ID != model["licenseId"]
            or worker_module.ACCEPTED_SETTINGS_HASH != model["settingsHash"]):
        raise ValueError("ledger accepted MiniLM identity differs from the CPU worker implementation")
    expected_assets = {row["path"]: row for row in model["assets"] if isinstance(row, dict)}
    worker_assets = {row[0]: {"bytes": row[1], "digestKind": row[2], "expectedDigest": row[3]}
                     for row in worker_module.ASSETS}
    if len(expected_assets) != 6 or set(expected_assets) != set(worker_assets):
        raise ValueError("dependency ledger and CPU worker must bind the same six model assets")
    for rel, item in expected_assets.items():
        worker_item = worker_assets[rel]
        if (item.get("digestKind") != worker_item["digestKind"] or item.get("expectedDigest") != worker_item["expectedDigest"]
                or type(item.get("bytes")) is not int or item["bytes"] != worker_item["bytes"]
                or not re.fullmatch(r"[0-9a-f]{64}", str(item.get("sha256", "")))):
            raise ValueError("dependency ledger model asset size or digest differs from the CPU worker")
    return pins, hashlib.sha256(section.encode("utf-8")).hexdigest()


def inspect_production_contract_test_stage(source: dict, production_runtime_manifest_sha256: str) -> dict:
    """Verify the exact source-owned, test-only class and framework mount closure."""
    stage = common._safe_path(ROOT / CONTRACT_TEST_STAGE_RELATIVE, must_exist=True)
    if not stage.is_dir():
        raise ValueError("production contract-test stage is not a directory")
    manifest_path = common._safe_path(stage / "manifest.json", must_exist=True)
    manifest_stat = manifest_path.stat()
    if manifest_stat.st_size > MAX_CONTRACT_TEST_MANIFEST:
        raise ValueError("production contract-test manifest exceeds its 1 MiB bound")
    manifest_raw = manifest_path.read_bytes()
    if len(manifest_raw) != manifest_stat.st_size:
        raise ValueError("production contract-test manifest changed while reading")

    def no_duplicate_keys(rows):
        result = {}
        for key, value in rows:
            if key in result:
                raise ValueError("production contract-test manifest contains duplicate keys")
            result[key] = value
        return result

    manifest = json.loads(manifest_raw.decode("utf-8", errors="strict"), object_pairs_hook=no_duplicate_keys)
    required = {"kind", "main", "suites", "classpath", "files", "fileCount", "totalBytes", "frameworkJars"}
    if not isinstance(manifest, dict) or set(manifest) != required:
        raise ValueError("production contract-test manifest schema mismatch")
    if (manifest["kind"] != "phase13-production-contract-test-runtime" or manifest["main"] != CONTRACT_TEST_MAIN
            or manifest["suites"] != list(CONTRACT_TEST_SUITES) or manifest["classpath"] != "classes:lib/*"):
        raise ValueError("production contract-test manifest main, suites, or classpath mismatch")
    files = manifest["files"]
    jars = manifest["frameworkJars"]
    if (not isinstance(files, list) or not files or len(files) > MAX_CONTRACT_TEST_FILES
            or not isinstance(jars, list) or not 2 <= len(jars) <= 16):
        raise ValueError("production contract-test class or framework closure is out of bounds")
    file_map = {}
    total = 0
    class_prefix_counts = {prefix: 0 for prefix in CONTRACT_TEST_PREFIXES}
    for row in files:
        if not isinstance(row, dict) or set(row) != {"path", "bytes", "sha256"}:
            raise ValueError("production contract-test file row schema mismatch")
        relative, size, digest = row["path"], row["bytes"], row["sha256"]
        if (not isinstance(relative, str) or "\\" in relative or relative.startswith("/")
                or any(part in {"", ".", ".."} for part in relative.split("/"))
                or relative in file_map or type(size) is not int or size <= 0
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
            raise ValueError("production contract-test file path, size, or hash is malformed")
        if relative.startswith("classes/") and relative.endswith(".class"):
            class_name = relative[len("classes/"):-len(".class")]
            match = next((prefix for prefix in CONTRACT_TEST_PREFIXES
                          if class_name == prefix or class_name.startswith(prefix + "$")), None)
            if match is None:
                raise ValueError("production contract-test stage contains a class outside fixed suite prefixes")
            class_prefix_counts[match] += 1
        elif not relative.startswith("lib/") or not relative.endswith(".jar"):
            raise ValueError("production contract-test stage contains an unexpected file type or root")
        path = common._safe_path(stage / Path(*relative.split("/")), must_exist=True)
        before = path.stat()
        if not path.is_file() or before.st_size != size or total + size > MAX_CONTRACT_TEST_BYTES:
            raise ValueError("production contract-test file size differs from manifest")
        actual = common.file_hash(path)
        after = path.stat()
        if actual != digest or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError("production contract-test file changed or checksum mismatch")
        file_map[relative] = {"path": relative, "bytes": size, "sha256": digest}
        total += size
        if total > MAX_CONTRACT_TEST_BYTES:
            raise ValueError("production contract-test closure exceeds 128 MiB")
    if any(count == 0 for count in class_prefix_counts.values()):
        raise ValueError("production contract-test stage is missing a required runner or suite class")
    if type(manifest["fileCount"]) is not int or manifest["fileCount"] != len(files) or type(manifest["totalBytes"]) is not int or manifest["totalBytes"] != total:
        raise ValueError("production contract-test aggregate count or byte total mismatch")
    jar_paths = set()
    allowed_jar_name = re.compile(r"(?:munit_3|munit-diff_3|junit-interface|test-interface|junit|hamcrest|hamcrest-core)-[A-Za-z0-9.+_-]+\.jar")
    for index, row in enumerate(jars):
        if not isinstance(row, dict) or set(row) != {"name", "path", "bytes", "sha256"}:
            raise ValueError("production contract-test framework JAR row schema mismatch")
        name, relative, size, digest = row["name"], row["path"], row["bytes"], row["sha256"]
        expected_path = f"lib/{index:04d}-{digest}.jar" if isinstance(digest, str) else ""
        if (not isinstance(name, str) or not allowed_jar_name.fullmatch(name) or Path(name).name != name
                or relative != expected_path or relative in jar_paths
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or type(size) is not int or size <= 0):
            raise ValueError("production contract-test framework JAR identity is malformed")
        staged = file_map.get(relative)
        if staged != {"path": relative, "bytes": size, "sha256": digest}:
            raise ValueError("production contract-test framework JAR differs from its file row")
        if Path(relative).name.split("-", 1)[1] != digest + ".jar":
            raise ValueError("production contract-test framework JAR filename is not content addressed")
        jar_paths.add(relative)
    jar_names = [row["name"] for row in jars]
    if (not any(name.startswith("munit_3-") for name in jar_names)
            or not any(name.startswith("test-interface-") for name in jar_names)):
        raise ValueError("production contract-test framework closure is missing MUnit or test-interface")
    all_lib_paths = {relative for relative in file_map if relative.startswith("lib/")}
    if jar_paths != all_lib_paths:
        raise ValueError("production contract-test stage has unbound or missing framework JARs")
    actual_files = set()
    actual_dirs = {""}
    for current, dirs, names in os.walk(stage, followlinks=False):
        current_path = Path(current)
        relative_dir = current_path.relative_to(stage).as_posix() if current_path != stage else ""
        for name in list(dirs):
            path = current_path / name
            common._safe_path(path, must_exist=True)
            actual_dirs.add((Path(relative_dir) / name).as_posix() if relative_dir else name)
        for name in names:
            path = current_path / name
            common._safe_path(path, must_exist=True)
            relative = path.relative_to(stage).as_posix()
            if relative != "manifest.json":
                actual_files.add(relative)
    if actual_files != set(file_map):
        raise ValueError("production contract-test stage has missing or extra files")
    permitted_dirs = {"", "classes", "lib"}
    for relative in file_map:
        parent = Path(relative).parent
        while str(parent) != ".":
            permitted_dirs.add(parent.as_posix())
            parent = parent.parent
    if actual_dirs != permitted_dirs:
        raise ValueError("production contract-test stage directory closure mismatch: "
                         + repr((sorted(actual_dirs - permitted_dirs), sorted(permitted_dirs - actual_dirs))))
    with manifest_path.open("rb") as handle:
        manifest_after = handle.read(MAX_CONTRACT_TEST_MANIFEST + 1)
    if manifest_after != manifest_raw:
        raise ValueError("production contract-test manifest changed during verification")
    if (not isinstance(source, dict) or not re.fullmatch(r"[0-9a-f]{40}", str(source.get("sourceCommit", "")))
            or not re.fullmatch(r"[0-9a-f]{64}", str(source.get("candidateContentSha256", "")))
            or source.get("sourceKind") not in {"COMMITTED", "UNCOMMITTED_CANDIDATE"}
            or not re.fullmatch(r"[0-9a-f]{64}", production_runtime_manifest_sha256)):
        raise ValueError("source or production runtime identity is invalid for contract-test binding")
    rows = [file_map[key] for key in sorted(file_map)]
    return {"schema": "scholarchain.phase13.production-contract-test-binding.v1",
            **source, "productionRuntimeManifestSha256": production_runtime_manifest_sha256,
            "stageRelativePath": CONTRACT_TEST_STAGE_RELATIVE,
            "manifestSha256": hashlib.sha256(manifest_raw).hexdigest(),
            "main": CONTRACT_TEST_MAIN, "suites": list(CONTRACT_TEST_SUITES),
            "classpath": manifest["classpath"], "fileCount": len(rows), "totalBytes": total,
            "files": rows, "frameworkJars": jars}


def _verify_installed_runtime_closure(root: Path, installed_paths: set[str], limits: dict) -> None:
    """Reject files or directories in copied Python runtime roots outside the install receipt."""
    roots = ("site-packages", "bin", "share", "include")
    expected_dirs = set(roots)
    for relative in installed_paths:
        parts = relative.split("/")
        expected_dirs.update("/".join(parts[:index]) for index in range(1, len(parts)))

    actual_files: set[str] = set()
    actual_dirs: set[str] = set()
    total_bytes = 0
    entries = 0
    for name in roots:
        base = root / name
        common._safe_path(base, must_exist=True)
        if not stat.S_ISDIR(base.lstat().st_mode):
            raise ValueError("installed runtime root is not a regular directory")
        for current, dirs, files in os.walk(base, topdown=True, followlinks=False):
            current_path = Path(current)
            common._safe_path(current_path, must_exist=True)
            actual_dirs.add(current_path.relative_to(root).as_posix())
            for child in dirs:
                path = current_path / child
                common._safe_path(path, must_exist=True)
                if not stat.S_ISDIR(path.lstat().st_mode):
                    raise ValueError("installed runtime contains a symlink or non-directory entry")
                actual_dirs.add(path.relative_to(root).as_posix())
                entries += 1
            for child in files:
                path = current_path / child
                common._safe_path(path, must_exist=True)
                file_stat = path.lstat()
                if not stat.S_ISREG(file_stat.st_mode):
                    raise ValueError("installed runtime contains a symlink or non-regular file")
                relative = path.relative_to(root).as_posix()
                actual_files.add(relative)
                total_bytes += file_stat.st_size
                entries += 1
                if (len(actual_files) > limits["maximumRuntimeFiles"]
                        or total_bytes > limits["maximumExpandedRuntimeBytes"]
                        or entries > 2 * limits["maximumRuntimeFiles"]):
                    raise ValueError("installed runtime closure exceeds its file or byte bounds")
    if actual_files != installed_paths or actual_dirs != expected_dirs:
        raise ValueError("installed runtime contains missing or unmanifested files/directories")


def _runtime_tree_inventory(stage: Path, pins: dict) -> tuple[dict[str, dict], int, str]:
    """Hash a bounded, link-free CPU stage for copy-preservation evidence."""
    limits = pins["runtimeLimits"]
    maximum_files = limits["maximumRuntimeFiles"] + len(pins["pinnedWheelClosure"]) + 8
    maximum_bytes = (limits["maximumWheelhouseBytes"] + limits["maximumExpandedRuntimeBytes"]
                     + limits["maximumMetadataBytes"] * 2 + MAX_LOCK_BYTES + MAX_MANIFEST_BYTES)
    rows = {}
    total = 0

    def walk_error(exc):
        raise ValueError(f"runtime stage inventory walk failed: {type(exc).__name__}") from exc

    for current, dirs, files in os.walk(stage, topdown=True, followlinks=False, onerror=walk_error):
        current_path = Path(current)
        common._safe_path(current_path, must_exist=True)
        for child in dirs:
            path = current_path / child
            common._safe_path(path, must_exist=True)
            if not stat.S_ISDIR(path.lstat().st_mode):
                raise ValueError("runtime stage contains a symlink or non-directory entry")
        for child in files:
            path = current_path / child
            common._safe_path(path, must_exist=True)
            before = path.lstat()
            if not stat.S_ISREG(before.st_mode):
                raise ValueError("runtime stage contains a symlink or non-regular file")
            digest = common.file_hash(path)
            after = path.lstat()
            if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                raise ValueError("runtime stage file changed during inventory")
            relative = path.relative_to(stage).as_posix()
            rows[relative] = {"bytes": before.st_size, "sha256": digest}
            total += before.st_size
            if len(rows) > maximum_files or total > maximum_bytes:
                raise ValueError("runtime stage inventory exceeds its file or byte bound")
    if not rows:
        raise ValueError("runtime stage inventory is empty")
    identity_rows = [{"path": path, **rows[path]} for path in sorted(rows)]
    identity = hashlib.sha256(json.dumps(identity_rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return rows, total, identity


def _require_disjoint_paths(source: Path, destination: Path, receipt: Path) -> None:
    source_resolved = source.resolve(strict=True)
    destination_resolved = destination.resolve(strict=False)
    receipt_resolved = receipt.resolve(strict=False)
    if (source_resolved == destination_resolved or source_resolved in destination_resolved.parents
            or destination_resolved in source_resolved.parents):
        raise ValueError("source and derived runtime stage paths must be disjoint")
    if (receipt_resolved == source_resolved or source_resolved in receipt_resolved.parents
            or receipt_resolved in source_resolved.parents or receipt_resolved == destination_resolved
            or destination_resolved in receipt_resolved.parents or receipt_resolved in destination_resolved.parents):
        raise ValueError("derivation receipt must be outside source and derived stage trees")


def rebind_cpu_runtime_stage(old_stage: Path, old_ledger: Path, output_stage: Path,
                             receipt_path: Path, current_ledger: Path | None = None) -> dict:
    """Copy a verified offline stage and change only its source-section metadata binding."""
    old_stage, old_ledger = Path(old_stage), Path(old_ledger)
    output_stage, receipt_path = Path(output_stage), Path(receipt_path)
    current_ledger = Path(current_ledger) if current_ledger is not None else LEDGER_PATH
    for label, path in (("old stage", old_stage), ("old ledger", old_ledger),
                        ("derived stage", output_stage), ("receipt", receipt_path),
                        ("current ledger", current_ledger)):
        if not path.is_absolute():
            raise ValueError(f"{label} path must be absolute")
    old_stage = common._safe_path(old_stage, must_exist=True)
    old_ledger = common._safe_path(old_ledger, must_exist=True)
    output_stage = common._safe_path(output_stage, must_exist=False)
    receipt_path = common._safe_path(receipt_path, must_exist=False)
    current_ledger = common._safe_path(current_ledger, must_exist=True)
    if output_stage.exists() or output_stage.is_symlink() or receipt_path.exists() or receipt_path.is_symlink():
        raise ValueError("derived stage and receipt paths must not already exist")
    repo_root = common._safe_path(ROOT, must_exist=True).resolve(strict=True)
    target_root = common._safe_path(repo_root / "target", must_exist=True)
    if not target_root.is_dir():
        raise ValueError("current source target root is not a directory")
    expected_output = repo_root / "target/phase13-production/python-runtime"
    if output_stage.resolve(strict=False) != expected_output.resolve(strict=False):
        raise ValueError("derived stage must be the current source's canonical target runtime path")
    expected_current_ledger = repo_root / "docs/dependency-ledger.md"
    if current_ledger.resolve(strict=True) != expected_current_ledger.resolve(strict=True):
        raise ValueError("current ledger path must be the selected source checkout ledger")
    if (old_stage.resolve(strict=True).is_relative_to(repo_root)
            or old_ledger.resolve(strict=True).is_relative_to(repo_root)
            or receipt_path.resolve(strict=False).is_relative_to(repo_root)):
        raise ValueError("old source inputs and derivation receipt must be outside the current source checkout")
    if not receipt_path.parent.is_dir():
        raise ValueError("derivation receipt parent directory must already exist")
    production_parent = repo_root / "target/phase13-production"
    common._safe_path(production_parent, must_exist=False)
    if production_parent.exists():
        if not production_parent.is_dir():
            raise ValueError("production stage parent is not a directory")

    common._safe_path(receipt_path.parent, must_exist=True)
    _require_disjoint_paths(old_stage, output_stage, receipt_path)

    old_pins, old_section_sha = load_ledger_pins(old_ledger, verify_worker_source=False)
    new_pins, new_section_sha = load_ledger_pins(current_ledger, verify_worker_source=True)
    if old_section_sha == new_section_sha:
        raise ValueError("old and current ledger sections are identical; metadata rebind is unnecessary")
    old_worker = old_pins["pythonWorker"]
    new_worker = new_pins["pythonWorker"]
    if old_worker["path"] != new_worker["path"] or old_worker["path"] != "scripts/phase13/local_minilm_worker.py":
        raise ValueError("worker source path changed; offline runtime rebind only supports the existing worker path")
    old_without_worker_digest = json.loads(json.dumps(old_pins))
    new_without_worker_digest = json.loads(json.dumps(new_pins))
    old_without_worker_digest["pythonWorker"]["sha256"] = "<worker-sha256>"
    new_without_worker_digest["pythonWorker"]["sha256"] = "<worker-sha256>"
    if old_without_worker_digest != new_without_worker_digest:
        raise ValueError("old/current CPU runtime pins differ outside pythonWorker.sha256")
    if old_worker["sha256"] == new_worker["sha256"]:
        derivation_kind = "LEDGER_SECTION_REPRESENTATION_ONLY"
    else:
        derivation_kind = "WORKER_SOURCE_HASH_ONLY"

    old_check = inspect_cpu_runtime(old_stage, ledger_path=old_ledger, verify_worker_source=False)
    if old_check.get("status") != "READY" or old_check.get("pinsSectionSha256") != old_section_sha:
        raise ValueError("old CPU stage did not validate against the exact old ledger snapshot")
    old_manifest_path = common._safe_path(old_stage / "manifest.json", must_exist=True)
    old_manifest = common.read_json(old_manifest_path, max_bytes=MAX_MANIFEST_BYTES)
    if set(old_manifest) != CPU_RUNTIME_MANIFEST_FIELDS:
        raise ValueError("old CPU runtime manifest has unknown or missing fields")
    if old_manifest.get("pinsSource") != {
        "path": "docs/dependency-ledger.md", "sectionSchema": old_pins["schema"],
        "sectionSha256": old_section_sha,
    }:
        raise ValueError("old CPU runtime manifest does not bind the exact old ledger section")

    old_inventory, old_total, old_inventory_sha = _runtime_tree_inventory(old_stage, old_pins)
    if not production_parent.exists():
        production_parent.mkdir()
    common._safe_path(output_stage.parent, must_exist=True)
    try:
        shutil.copytree(old_stage, output_stage, symlinks=True)
    except Exception:
        # Preserve a partial owned output as evidence; callers must choose a new path to retry.
        raise
    output_inventory, copied_total, copied_sha = _runtime_tree_inventory(output_stage, old_pins)
    if output_inventory != old_inventory or copied_total != old_total or copied_sha != old_inventory_sha:
        raise ValueError("offline CPU stage copy differs from the verified source bytes")

    derived_manifest = json.loads(json.dumps(old_manifest))
    derived_manifest["pinsSource"]["sectionSha256"] = new_section_sha
    derived_manifest_bytes = (json.dumps(derived_manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if len(derived_manifest_bytes) > MAX_MANIFEST_BYTES:
        raise ValueError("derived CPU runtime manifest exceeds its byte bound")
    destination_manifest = common._safe_path(output_stage / "manifest.json", must_exist=True)
    temporary_manifest = common._safe_path(output_stage / ".derived-manifest.tmp", must_exist=False)
    if temporary_manifest.exists():
        raise ValueError("derived CPU runtime manifest temporary path already exists")
    with temporary_manifest.open("xb") as handle:
        handle.write(derived_manifest_bytes)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary_manifest, destination_manifest)

    new_inventory, new_total, new_inventory_sha = _runtime_tree_inventory(output_stage, new_pins)
    preserved_old = {key: value for key, value in old_inventory.items() if key != "manifest.json"}
    preserved_new = {key: value for key, value in new_inventory.items() if key != "manifest.json"}
    if preserved_old != preserved_new or new_total - new_inventory["manifest.json"]["bytes"] != old_total - old_inventory["manifest.json"]["bytes"]:
        raise ValueError("derived CPU runtime changed files other than manifest.json")
    new_check = inspect_cpu_runtime(output_stage, ledger_path=current_ledger, verify_worker_source=True)
    if new_check.get("status") != "READY" or new_check.get("pinsSectionSha256") != new_section_sha:
        raise ValueError("derived CPU stage did not validate against the current source ledger")

    preserved_metadata = {}
    for relative in ("requirements.lock", "offline-install-manifest.json", "acquisition.log"):
        preserved_metadata[relative] = old_inventory[relative]
    receipt = {
        "schema": "scholarchain.phase13.offline-cpu-runtime-metadata-rebind.v1",
        "status": "DERIVED_CURRENT_SOURCE_METADATA_ONLY",
        "derivationKind": derivation_kind,
        "oldLedgerPath": str(old_ledger), "newLedgerPath": str(current_ledger),
        "oldLedgerSectionSha256": old_section_sha, "newLedgerSectionSha256": new_section_sha,
        "oldWorkerSha256": old_worker["sha256"], "newWorkerSha256": new_worker["sha256"],
        "oldStagePath": str(old_stage), "derivedStagePath": str(output_stage),
        "oldManifestSha256": old_inventory["manifest.json"]["sha256"],
        "derivedManifestSha256": new_inventory["manifest.json"]["sha256"],
        "changedStagePath": "manifest.json",
        "preservedClosure": {"fileCount": len(preserved_old),
                             "totalBytes": sum(item["bytes"] for item in preserved_old.values()),
                             "identitySha256": hashlib.sha256(json.dumps(
                                 [{"path": path, **preserved_old[path]} for path in sorted(preserved_old)],
                                 sort_keys=True, separators=(",", ":")).encode()).hexdigest()},
        "preservedAcquisitionMetadata": preserved_metadata,
        "oldValidation": {"status": old_check["status"], "manifestSha256": old_check["manifestSha256"],
                          "wheelCount": old_check["wheelCount"], "wheelBytes": old_check["wheelBytes"],
                          "expandedBytes": old_check["expandedBytes"]},
        "newValidation": {"status": new_check["status"], "manifestSha256": new_check["manifestSha256"],
                          "wheelCount": new_check["wheelCount"], "wheelBytes": new_check["wheelBytes"],
                          "expandedBytes": new_check["expandedBytes"]},
        "downloads": 0, "installations": 0, "cloud": False,
    }
    receipt_bytes = (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if len(receipt_bytes) > 64 * 1024:
        raise ValueError("offline CPU runtime rebind receipt exceeds its byte bound")
    with receipt_path.open("xb") as handle:
        handle.write(receipt_bytes)
        handle.flush()
        os.fsync(handle.fileno())
    return receipt


def inspect_cpu_runtime(stage: Path = STAGE, *, ledger_path: Path | None = None,
                        verify_worker_source: bool = True) -> dict:
    """Verify a fully local, hash-bound runtime stage without network or installation."""
    stage = Path(stage)
    manifest_path = stage / "manifest.json"
    if not stage.exists() or not manifest_path.exists():
        return {"status": "DEFERRED_MISSING_PREREQUISITE", "stage": str(stage),
                "missing": ["manifest.json", "requirements.lock", "python source runtime CPython 3.12.3 Linux/amd64",
                            "complete pinned Linux/amd64 CPython 3.12 wheel closure"]}
    try:
        contract = _contract()
        pins, pins_section_sha = load_ledger_pins(ledger_path, verify_worker_source=verify_worker_source)
        limits = pins["runtimeLimits"]
        safe_stage = common._safe_path(stage, must_exist=True)
        root = safe_stage.resolve(strict=True)
        if not root.is_dir() or safe_stage.is_symlink():
            raise ValueError("runtime stage is not a real directory")
        raw_manifest = common._safe_path(manifest_path, must_exist=True)
        if raw_manifest.stat().st_size > MAX_MANIFEST_BYTES:
            raise ValueError("runtime manifest exceeds 4 MiB")
        manifest = common.read_json(raw_manifest, max_bytes=MAX_MANIFEST_BYTES)
        if not isinstance(manifest, dict) or manifest.get("schema") != contract["manifestSchema"]:
            raise ValueError("runtime manifest schema mismatch")
        expected_pins_source = {"path": contract["authority"]["path"],
                                "sectionSchema": contract["authority"]["sectionSchema"],
                                "sectionSha256": pins_section_sha}
        if manifest.get("pinsSource") != expected_pins_source:
            raise ValueError("runtime manifest is not bound to the current dependency-ledger section")
        if manifest.get("platform") != pins["targetPlatform"]:
            raise ValueError("runtime manifest platform mismatch")
        if manifest.get("python") != pins["python"]:
            raise ValueError("runtime Python source image/version identity mismatch")
        if manifest.get("runtimeLimits") != limits:
            raise ValueError("runtime acquisition limits differ from the dependency ledger")
        if manifest.get("directPackages") != pins["directPackages"]:
            raise ValueError("runtime direct package pins differ from the accepted contract")
        if manifest.get("completePinnedTransitiveClosure") is not True:
            raise ValueError("runtime manifest does not attest a complete pinned closure")
        expected_packages = {re.sub(r"[-_.]+", "-", row["name"]).lower(): row["version"]
                             for row in pins["pinnedWheelClosure"]}
        wheel_rows = manifest.get("wheels")
        if not isinstance(wheel_rows, list) or not wheel_rows or len(wheel_rows) > 128:
            raise ValueError("runtime manifest wheel list is missing or out of bounds")
        closure = {}
        total = 0
        expected_files = set()
        for row in wheel_rows:
            if not isinstance(row, dict):
                raise ValueError("runtime wheel entry is malformed")
            name, version = row.get("name"), row.get("version")
            filename, relative = row.get("filename"), row.get("path")
            size, digest = row.get("bytes"), row.get("sha256")
            if (not isinstance(name, str) or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", name)
                    or name in closure or not isinstance(version, str) or not re.fullmatch(r"[A-Za-z0-9.+!-]+", version)
                    or not isinstance(filename, str) or not filename.endswith(".whl")
                    or Path(filename).name != filename or relative != "wheels/" + filename
                    or type(size) is not int or size <= 0 or size > limits["maximumArtifactBytes"]
                    or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
                raise ValueError("runtime wheel row has malformed identity, path, or size/hash pins")
            parts = filename.split("-")
            if len(parts) < 5 or re.sub(r"[-_.]+", "-", parts[0]).lower() != name or parts[1] != version:
                raise ValueError("wheel filename package/version differs from manifest pins")
            for url_field, host in (("url", "files.pythonhosted.org"), ("pypiJsonUrl", "pypi.org")):
                parsed = urllib.parse.urlsplit(str(row.get(url_field, "")))
                if (parsed.scheme != "https" or parsed.hostname != host or parsed.username is not None
                        or parsed.password is not None or parsed.port not in (None, 443)):
                    raise ValueError("wheel provenance URL is outside the approved public host")
            metadata_sha = row.get("pypiMetadataSha256")
            if not isinstance(metadata_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", metadata_sha):
                raise ValueError("wheel public metadata digest is missing")
            deps = row.get("requiresDistForLinuxPython312")
            if not isinstance(deps, list):
                raise ValueError("wheel active dependency metadata is missing")
            for dep in deps:
                if (not isinstance(dep, dict) or dep.get("name") not in expected_packages
                        or dep.get("version") != expected_packages.get(dep.get("name"))
                        or not isinstance(dep.get("requirement"), str)):
                    raise ValueError("active wheel dependency is outside the pinned closure")
            path = common._safe_path(root / Path(*relative.split("/")), must_exist=True)
            before = path.stat()
            if not path.is_file() or before.st_size != size:
                raise ValueError("wheel byte size differs from its manifest pin")
            actual_sha = common.file_hash(path)
            after = path.stat()
            if actual_sha != digest or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                raise ValueError("wheel changed or SHA-256 differs from its manifest pin")
            closure[name] = version
            expected_files.add(filename)
            total += size
            if total > limits["maximumWheelhouseBytes"]:
                raise ValueError("wheelhouse exceeds the 128 MiB aggregate bound")

        if closure != expected_packages:
            raise ValueError("wheelhouse does not contain exactly the contracted complete closure")
        direct = {row["name"]: row["version"] for row in pins["directPackages"]}
        if any(closure.get(name) != version for name, version in direct.items()):
            raise ValueError("one or more accepted direct inference packages are missing")

        lock_meta = manifest.get("requirementsLock")
        if not isinstance(lock_meta, dict) or lock_meta.get("path") != "requirements.lock":
            raise ValueError("requirements lock identity is missing")
        lock_path = common._safe_path(root / "requirements.lock", must_exist=True)
        lock_stat = lock_path.stat()
        if (lock_stat.st_size > MAX_LOCK_BYTES or lock_stat.st_size != lock_meta.get("bytes")
                or common.file_hash(lock_path) != lock_meta.get("sha256")):
            raise ValueError("requirements lock size or SHA-256 mismatch")
        lock_lines = lock_path.read_text(encoding="utf-8").splitlines()
        expected_lines = [f"{name}=={version} --hash=sha256:{row['sha256']}"
                          for name, version, row in sorted(
                              ((row["name"], row["version"], row) for row in wheel_rows), key=lambda item: item[0])]
        if lock_lines != expected_lines or len(lock_lines) != len(closure):
            raise ValueError("requirements lock does not exactly pin every staged wheel")
        wheel_dir = common._safe_path(root / "wheels", must_exist=True)
        actual_files = {path.name for path in wheel_dir.iterdir()}
        if actual_files != expected_files:
            raise ValueError("wheelhouse contains missing, extra, or partial files")
        acquisition_meta = manifest.get("acquisitionLog")
        if (not isinstance(acquisition_meta, dict) or acquisition_meta.get("path") != "acquisition.log"):
            raise ValueError("public wheel acquisition log identity is missing")
        acquisition_path = common._safe_path(root / "acquisition.log", must_exist=True)
        if (acquisition_path.stat().st_size != acquisition_meta.get("bytes")
                or common.file_hash(acquisition_path) != acquisition_meta.get("sha256")):
            raise ValueError("public wheel acquisition log size or hash mismatch")
        log_rows = [json.loads(line) for line in acquisition_path.read_text(encoding="utf-8").splitlines()]
        if len(log_rows) != len(wheel_rows):
            raise ValueError("public wheel acquisition log count differs from the locked wheel closure")
        wheel_log = {(row.get("name"), row.get("version"), row.get("sha256"), row.get("bytes"))
                     for row in log_rows if isinstance(row, dict) and row.get("kind") == "wheel"}
        expected_log = {(row["name"], row["version"], row["sha256"], row["bytes"]) for row in wheel_rows}
        if wheel_log != expected_log:
            raise ValueError("public wheel acquisition log does not match the staged wheel pins")
        expected_root = {"manifest.json", "requirements.lock", "offline-install-manifest.json", "acquisition.log",
                         "wheels", "site-packages", "bin", "share", "include"}
        if {path.name for path in root.iterdir()} != expected_root:
            raise ValueError("runtime stage contains missing or extra top-level artifacts")
        if manifest.get("totalWheelBytes") != total or manifest.get("wheelLimitBytes") != limits["maximumWheelhouseBytes"]:
            raise ValueError("runtime manifest aggregate wheel size receipt mismatch")
        install_meta = manifest.get("offlineInstallation")
        if (not isinstance(install_meta, dict)
                or install_meta.get("path") != contract["offlineInstallManifestPath"]):
            raise ValueError("offline extraction manifest identity is missing")
        install_path = common._safe_path(root / contract["offlineInstallManifestPath"], must_exist=True)
        if (install_path.stat().st_size != install_meta.get("bytes")
                or common.file_hash(install_path) != install_meta.get("sha256")):
            raise ValueError("offline extraction manifest size or hash mismatch")
        install = common.read_json(install_path, max_bytes=MAX_MANIFEST_BYTES)
        if (install.get("schema") != "scholarchain.phase13.offline-wheel-install.v1"
                or install.get("method") != contract["installationMethod"]
                or install.get("pythonVersion") != pins["python"]["version"]):
            raise ValueError("offline wheel extraction manifest schema or method mismatch")
        installed_files = install.get("files")
        if (not isinstance(installed_files, list) or len(installed_files) != install.get("fileCount")
                or len(installed_files) > limits["maximumRuntimeFiles"]):
            raise ValueError("offline installation file list is missing or out of bounds")
        installed_total = 0
        installed_seen = set()
        for row in installed_files:
            if not isinstance(row, dict) or set(row) != {"path", "bytes", "sha256", "sourceWheel"}:
                raise ValueError("offline installation file row is malformed")
            rel, size, digest = row["path"], row["bytes"], row["sha256"]
            if (not isinstance(rel, str) or rel.startswith("/") or "\\" in rel
                    or not rel.startswith(("site-packages/", "bin/", "share/", "include/"))
                    or any(part in {"", ".", ".."} for part in rel.split("/"))
                    or rel in installed_seen or type(size) is not int or size < 0
                    or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                    or row["sourceWheel"] not in expected_files):
                raise ValueError("offline installed file path, source wheel, size, or digest pin is invalid")
            installed_seen.add(rel)
            file_path = common._safe_path(root / Path(*rel.split("/")), must_exist=True)
            if file_path.stat().st_size != size or common.file_hash(file_path) != digest:
                raise ValueError("offline installed file differs from its extraction digest")
            installed_total += size
            if installed_total > limits["maximumExpandedRuntimeBytes"]:
                raise ValueError("expanded CPU runtime exceeds the ledger byte limit")
        install_material = "\n".join(f"{row['path']} {row['bytes']} {row['sha256']}" for row in installed_files)
        if (installed_total != install.get("expandedBytes")
                or hashlib.sha256(install_material.encode("utf-8")).hexdigest() != install.get("identitySha256")
                or installed_total != install_meta.get("expandedBytes")):
            raise ValueError("offline installed tree aggregate identity mismatch")
        _verify_installed_runtime_closure(root, installed_seen, limits)
        actual_top = {path.name for path in root.iterdir()}
        expected_top = {"manifest.json", "requirements.lock", "offline-install-manifest.json", "acquisition.log", "wheels",
                        "site-packages", "bin", "share", "include"}
        if actual_top != expected_top:
            raise ValueError("runtime stage has missing or extra top-level artifacts")
        return {"status": "READY", "stage": str(root), "manifestSha256": common.file_hash(raw_manifest),
                "pinsSectionSha256": pins_section_sha, "wheelCount": len(wheel_rows), "wheelBytes": total,
                "expandedBytes": installed_total, "closure": closure,
                "pythonVersion": pins["python"]["version"], "platform": pins["targetPlatform"]}
    except Exception as exc:
        return {"status": "REFUSED_INVALID_PREREQUISITE", "stage": str(stage),
                "reason": f"{type(exc).__name__}: {exc}"}


