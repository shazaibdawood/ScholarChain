#!/usr/bin/env python3
"""Acquire only the approved, hash-bound CPython 3.12 Linux CPU wheel closure.

This script never invokes pip, reads proxy/package-manager configuration, imports
the model runtime, installs packages, or executes downloaded code. Versions come
from the checked-in contract, whose transitive pins were collected by named
``importlib.metadata.distribution`` lookups for the three accepted host packages.
It queries public PyPI JSON and fetches only compatible binary wheels from
files.pythonhosted.org, with redirects disabled except for those exact hosts.
"""
from __future__ import annotations

import base64
import argparse
import csv
from email.parser import BytesParser
import hashlib
import importlib.metadata
import io
import json
import os
from pathlib import Path
from pathlib import PurePosixPath
import re
import stat
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile

from packaging.markers import default_environment
from packaging.requirements import Requirement
from packaging.tags import compatible_tags, cpython_tags
from packaging.utils import parse_wheel_filename

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DESTINATION = ROOT / "target/phase13-production/python-runtime"
CONTRACT = ROOT / "scripts/phase13/production-python-runtime-contract.json"
PYPI_HOST = "pypi.org"
FILES_HOST = "files.pythonhosted.org"
MAX_DOWNLOAD_SECONDS = 300
MAX_METADATA_BYTES = 4 * 1024 * 1024
MAX_WHEEL_BYTES = 128 * 1024 * 1024
MAX_TOTAL_WHEEL_BYTES = 128 * 1024 * 1024
BLOCK_BYTES = 64 * 1024
PYPI_JSON = "https://pypi.org/pypi/{name}/{version}/json"
BASELINE_RECEIPT = "cpu-runtime-budget-baseline.json"
RESERVATION_DIR = "cpu-runtime-budget-reservations"
_LAST_STAGE_REUSED = False


class AcquisitionError(RuntimeError):
    pass


def _wheel_inventory(production_root: Path) -> dict[str, int]:
    """Count all retained wheel/partial bytes in canonical and failed owned stages."""
    found: dict[str, int] = {}
    if not production_root.exists():
        return found
    if production_root.is_symlink() or getattr(production_root, "is_junction", lambda: False)():
        raise AcquisitionError("production target root is linked; cumulative wheel usage cannot be trusted")
    for root in production_root.iterdir():
        if root.name != "python-runtime" and not root.name.startswith(".cpu-runtime-stage-"):
            continue
        if root.is_symlink() or getattr(root, "is_junction", lambda: False)() or not root.is_dir():
            raise AcquisitionError("a retained CPU runtime attempt is not a real directory")
        wheels = root / "wheels"
        if not wheels.exists():
            continue
        if wheels.is_symlink() or getattr(wheels, "is_junction", lambda: False)() or not wheels.is_dir():
            raise AcquisitionError("a retained wheelhouse is linked or not a directory")
        total = 0
        for path in wheels.iterdir():
            if path.is_symlink() or getattr(path, "is_junction", lambda: False)() or not path.is_file():
                raise AcquisitionError("a retained wheelhouse contains a linked or non-file entry")
            # Unknown wheelhouse files and partials count too, conservatively.
            total += path.stat().st_size
        found[root.name] = total
    return found


def _read_budget_state(production_root: Path, maximum: int) -> tuple[dict, int]:
    """Create an immutable baseline once and calculate retained plus reserved bytes."""
    production_root.mkdir(parents=True, exist_ok=True)
    baseline_path = production_root / BASELINE_RECEIPT
    current = _wheel_inventory(production_root)
    if not baseline_path.exists():
        baseline = {"schema": "scholarchain.phase13.cpu-wheel-budget-baseline.v1",
                    "maximumAggregateWheelBytes": maximum,
                    "historicalStatus": ("OVER_BUDGET_HISTORICAL_DEVIATION"
                                         if sum(current.values()) > maximum else "WITHIN_LIMIT_AT_BASELINE"),
                    "retainedAttempts": [{"path": name, "wheelBytes": size} for name, size in sorted(current.items())]}
        payload = (json.dumps(baseline, sort_keys=True, indent=2) + "\n").encode("utf-8")
        try:
            fd = os.open(baseline_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
        except FileExistsError:
            pass
    if (baseline_path.is_symlink() or getattr(baseline_path, "is_junction", lambda: False)()
            or not baseline_path.is_file() or baseline_path.stat().st_size > 1024 * 1024):
        raise AcquisitionError("persistent cumulative wheel budget baseline is linked, missing, or oversized")
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    if (not isinstance(baseline, dict) or baseline.get("schema") != "scholarchain.phase13.cpu-wheel-budget-baseline.v1"
            or baseline.get("maximumAggregateWheelBytes") != maximum
            or not isinstance(baseline.get("retainedAttempts"), list)):
        raise AcquisitionError("persistent cumulative wheel budget receipt is malformed or changed")
    baseline_map = {}
    for row in baseline["retainedAttempts"]:
        if (not isinstance(row, dict) or set(row) != {"path", "wheelBytes"}
                or not isinstance(row["path"], str) or type(row["wheelBytes"]) is not int or row["wheelBytes"] < 0
                or row["path"] in baseline_map):
            raise AcquisitionError("persistent cumulative wheel budget baseline entry is malformed")
        baseline_map[row["path"]] = row["wheelBytes"]
    for name, size in baseline_map.items():
        if name not in current or current[name] < size:
            raise AcquisitionError("retained wheel bytes fell below immutable baseline; budget reset refused")
    usage = sum(current.values())
    reservation_root = production_root / RESERVATION_DIR
    if reservation_root.exists():
        if reservation_root.is_symlink() or not reservation_root.is_dir():
            raise AcquisitionError("cumulative wheel reservation directory is unsafe")
        reservation_paths = list(reservation_root.iterdir())
        if len(reservation_paths) > 1024:
            raise AcquisitionError("cumulative wheel reservation count exceeds 1,024")
        for path in reservation_paths:
            if path.is_symlink() or not path.is_file() or path.suffix != ".json":
                raise AcquisitionError("cumulative wheel reservation contains an unsafe entry")
            if path.stat().st_size > 16 * 1024:
                raise AcquisitionError("cumulative wheel reservation exceeds 16 KiB")
            receipt = json.loads(path.read_text(encoding="utf-8"))
            if (not isinstance(receipt, dict) or receipt.get("schema") != "scholarchain.phase13.cpu-wheel-budget-reservation.v1"
                    or type(receipt.get("reservedWheelBytes")) is not int or receipt["reservedWheelBytes"] <= 0
                    or not isinstance(receipt.get("attemptPaths"), list)):
                raise AcquisitionError("persistent cumulative wheel reservation is malformed")
            aliases = receipt["attemptPaths"]
            if (len(aliases) != 2 or "python-runtime" not in aliases
                    or sum(isinstance(alias, str) and alias.startswith(".cpu-runtime-stage-") for alias in aliases) != 1
                    or any(not isinstance(alias, str) or Path(alias).is_absolute() or ".." in Path(alias).parts for alias in aliases)):
                raise AcquisitionError("persistent cumulative wheel reservation path is unsafe")
            actual_alias_bytes = sum(current.get(Path(alias).name, 0) for alias in aliases)
            usage += max(0, receipt["reservedWheelBytes"] - actual_alias_bytes)
    return baseline, usage


def _reserve_wheel_budget(production_root: Path, maximum: int, amount: int, attempt_name: str) -> None:
    baseline, usage = _read_budget_state(production_root, maximum)
    if amount <= 0 or usage + amount > maximum:
        raise AcquisitionError(f"cumulative retained/reserved wheel bytes {usage} plus next acquisition {amount} exceed {maximum}")
    reservation_root = production_root / RESERVATION_DIR
    reservation_root.mkdir(exist_ok=True)
    receipt = {"schema": "scholarchain.phase13.cpu-wheel-budget-reservation.v1",
               "reservedWheelBytes": amount,
               "attemptPaths": [attempt_name, "python-runtime"],
               "baselineReceiptSha256": hashlib.sha256((json.dumps(baseline, sort_keys=True, indent=2) + "\n").encode("utf-8")).hexdigest()}
    path = reservation_root / (uuid.uuid4().hex + ".json")
    payload = (json.dumps(receipt, sort_keys=True, indent=2) + "\n").encode("utf-8")
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())


def _require_room_for_network(production_root: Path, maximum: int) -> None:
    _baseline, used = _read_budget_state(production_root, maximum)
    if used >= maximum:
        raise AcquisitionError(f"cumulative retained/reserved wheel bytes {used} meet or exceed {maximum}; public acquisition refused before request")


def _reuse_validated_stage(destination: Path, inspect_fn, production_root: Path, maximum: int) -> Path | None:
    if not destination.exists():
        return None
    receipt = inspect_fn(destination)
    if receipt.get("status") != "READY":
        raise AcquisitionError("existing CPU runtime stage is invalid; it will not be replaced or redownloaded")
    _read_budget_state(production_root, maximum)
    return destination / "manifest.json"


def normalized_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


class PublicRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        parsed = urllib.parse.urlsplit(newurl)
        if (parsed.scheme != "https" or parsed.hostname not in {PYPI_HOST, FILES_HOST}
                or parsed.username is not None or parsed.password is not None
                or parsed.port not in (None, 443)):
            raise AcquisitionError("public package redirect left the pinned HTTPS host allowlist")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _opener():
    # Empty ProxyHandler ignores all ambient proxy settings; no credential handler is installed.
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), PublicRedirects())


def _read_bounded(response, maximum: int, deadline: float) -> bytes:
    data = bytearray()
    while len(data) <= maximum:
        if time.monotonic() >= deadline:
            raise TimeoutError("public package acquisition exceeded its 300 second deadline")
        chunk = response.read(min(BLOCK_BYTES, maximum + 1 - len(data)))
        if not chunk:
            break
        data.extend(chunk)
        if len(data) > maximum:
            raise AcquisitionError("public package response exceeds its byte bound")
    return bytes(data)


def _fetch_metadata(opener, url: str, deadline: float) -> tuple[dict, str]:
    parsed = urllib.parse.urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname != PYPI_HOST or parsed.username is not None
            or parsed.password is not None or parsed.port not in (None, 443)):
        raise AcquisitionError("metadata URL is outside public PyPI")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("public package acquisition deadline exceeded")
    request = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "ScholarChain-local-cpu-runtime/1"})
    with opener.open(request, timeout=min(20, remaining)) as response:
        if urllib.parse.urlsplit(response.geturl()).hostname != PYPI_HOST:
            raise AcquisitionError("PyPI metadata response ended on an unexpected host")
        raw = _read_bounded(response, MAX_METADATA_BYTES, deadline)
    try:
        value = json.loads(raw.decode("utf-8", errors="strict"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise AcquisitionError("public PyPI metadata is not bounded UTF-8 JSON") from exc
    return value, hashlib.sha256(raw).hexdigest()


def _target_tags(python_minor=(3, 12)):
    platforms = [f"manylinux_2_{minor}_x86_64" for minor in range(35, 16, -1)]
    platforms.append("manylinux2014_x86_64")
    interpreter = "cp" + "".join(str(x) for x in python_minor)
    tags = set(cpython_tags(python_minor, abis=[interpreter, "abi3", "none"], platforms=platforms))
    tags.update(compatible_tags(python_version=python_minor, interpreter=interpreter, platforms=platforms))
    return tags


def _compatible_wheel(filename: str, package: dict, target_tags: set) -> bool:
    try:
        project, version, _build, tags = parse_wheel_filename(filename)
    except (TypeError, ValueError):
        return False
    return normalized_name(str(project)) == normalized_name(package["name"]) and str(version) == package["version"] and bool(tags & target_tags)


def _requirements_for_metadata(metadata_bytes: bytes) -> tuple[str, str, list[Requirement]]:
    message = BytesParser().parsebytes(metadata_bytes)
    names = message.get_all("Name") or []
    versions = message.get_all("Version") or []
    if len(names) != 1 or len(versions) != 1:
        raise AcquisitionError("wheel METADATA must have exactly one Name and Version")
    requirements = []
    for value in message.get_all("Requires-Dist") or []:
        try:
            requirements.append(Requirement(value))
        except Exception as exc:
            raise AcquisitionError("wheel contains an invalid Requires-Dist declaration") from exc
    return names[0], versions[0], requirements


def _target_environment(python_version: str) -> dict:
    major, minor, patch = (int(part) for part in python_version.split("."))
    env = default_environment()
    env.update({"implementation_name": "cpython", "implementation_version": python_version,
                "platform_python_implementation": "CPython", "platform_machine": "x86_64",
                "platform_system": "Linux", "python_full_version": python_version,
                "python_version": f"{major}.{minor}", "sys_platform": "linux", "os_name": "posix", "extra": ""})
    return env


def _named_host_observations(pinned_closure: list[dict]) -> list[dict]:
    observations = []
    for pin in pinned_closure:
        try:
            version = importlib.metadata.distribution(pin["name"]).version
        except importlib.metadata.PackageNotFoundError:
            version = None
        observations.append({"name": pin["name"], "ledgerVersion": pin["version"],
                             "hostInstalledVersion": version,
                             "match": version == pin["version"]})
    return observations


def _verify_retained_model_assets(model: dict) -> None:
    root = ROOT / "target/phase8-model"
    if root.is_symlink() or not root.is_dir():
        raise AcquisitionError("the retained Phase 8 model asset root is missing or not a real directory")
    resolved_root = root.resolve(strict=True)
    for item in model["assets"]:
        path = root / Path(*PurePosixPath(item["path"]).parts)
        current = root
        for part in PurePosixPath(item["path"]).parts:
            current = current / part
            if (current.is_symlink() or getattr(current, "is_junction", lambda: False)()
                    or (current.exists() and not current.resolve(strict=True).is_relative_to(resolved_root))):
                raise AcquisitionError("a retained model asset path contains a link or escapes its asset root")
        if not path.is_file() or not path.resolve(strict=True).is_relative_to(resolved_root):
            raise AcquisitionError("a pinned retained model asset is missing or is a link")
        before = path.stat()
        if before.st_size != item["bytes"]:
            raise AcquisitionError("a retained model asset size differs from the accepted pin")
        digest = hashlib.sha256() if item["digestKind"] == "sha256" else hashlib.sha1()
        if item["digestKind"] == "git":
            digest.update(b"blob " + str(before.st_size).encode("ascii") + b"\0")
        read = 0
        with path.open("rb") as source:
            while True:
                block = source.read(BLOCK_BYTES)
                if not block:
                    break
                read += len(block)
                if read > before.st_size:
                    raise AcquisitionError("retained model asset grew beyond its pinned size")
                digest.update(block)
        after = path.stat()
        if (read != before.st_size or before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns
                or digest.hexdigest() != item["expectedDigest"]):
            raise AcquisitionError("a retained model asset changed or differs from its accepted digest")


def _select_release_file(opener, package: dict, target_tags: set, deadline: float) -> tuple[dict, str]:
    url = PYPI_JSON.format(name=urllib.parse.quote(package["name"], safe="-_."), version=urllib.parse.quote(package["version"], safe="."))
    data, metadata_sha = _fetch_metadata(opener, url, deadline)
    info = data.get("info") if isinstance(data, dict) else None
    if not isinstance(info, dict) or normalized_name(str(info.get("name", ""))) != normalized_name(package["name"]) or info.get("version") != package["version"]:
        raise AcquisitionError("public PyPI release identity did not match the exact pinned package")
    rows = data.get("urls")
    if not isinstance(rows, list):
        raise AcquisitionError("public PyPI release has no bounded artifact list")
    candidates = []
    for row in rows:
        if not isinstance(row, dict) or row.get("packagetype") != "bdist_wheel" or row.get("yanked"):
            continue
        filename, url_value = row.get("filename"), row.get("url")
        size, digest = row.get("size"), (row.get("digests") or {}).get("sha256")
        if (not isinstance(filename, str) or not isinstance(url_value, str)
                or not isinstance(size, int) or size <= 0 or size > MAX_WHEEL_BYTES
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or not _compatible_wheel(filename, package, target_tags)):
            continue
        parsed = urllib.parse.urlsplit(url_value)
        if (parsed.scheme != "https" or parsed.hostname != FILES_HOST or parsed.username is not None
                or parsed.password is not None or parsed.port not in (None, 443)):
            raise AcquisitionError("PyPI wheel URL was outside files.pythonhosted.org")
        candidates.append({"filename": filename, "url": url_value, "bytes": size, "sha256": digest})
    if not candidates:
        raise AcquisitionError(f"no compatible Linux CPython 3.12 x86_64 binary wheel for pinned package {package['name']}=={package['version']}")
    candidates.sort(key=lambda row: (row["bytes"], row["filename"]))
    return candidates[0], metadata_sha


def _download_wheel(opener, row: dict, destination: Path, deadline: float) -> str:
    if destination.exists() or destination.is_symlink():
        raise AcquisitionError("refusing to overwrite a staged wheel or temporary file")
    parsed = urllib.parse.urlsplit(row["url"])
    if (parsed.scheme != "https" or parsed.hostname != FILES_HOST or parsed.username is not None
            or parsed.password is not None or parsed.port not in (None, 443)):
        raise AcquisitionError("wheel URL is outside files.pythonhosted.org")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("public package acquisition deadline exceeded")
    request = urllib.request.Request(row["url"], headers={"User-Agent": "ScholarChain-local-cpu-runtime/1"})
    digest = hashlib.sha256()
    read = 0
    try:
        with opener.open(request, timeout=min(20, remaining)) as response, destination.open("xb") as output:
            final = urllib.parse.urlsplit(response.geturl())
            if final.scheme != "https" or final.hostname != FILES_HOST:
                raise AcquisitionError("wheel redirect left files.pythonhosted.org")
            length = response.headers.get("Content-Length")
            if length is not None and (not length.isdigit() or int(length) != row["bytes"]):
                raise AcquisitionError("wheel Content-Length differs from PyPI metadata")
            while read <= row["bytes"]:
                if time.monotonic() >= deadline:
                    raise TimeoutError("public wheel download exceeded its 300 second deadline")
                block = response.read(min(BLOCK_BYTES, row["bytes"] + 1 - read))
                if not block:
                    break
                read += len(block)
                if read > row["bytes"]:
                    raise AcquisitionError("wheel content exceeded its exact metadata size")
                digest.update(block)
                output.write(block)
            output.flush()
            os.fsync(output.fileno())
    except Exception:
        # Preserve the partial .part artifact and its exact path for diagnosis.
        raise
    actual = digest.hexdigest()
    if read != row["bytes"] or actual != row["sha256"]:
        raise AcquisitionError("downloaded wheel size or SHA-256 differed from public PyPI metadata")
    return actual


def _verify_wheel_metadata(path: Path, package: dict, closure: dict[str, str], target_env: dict) -> list[dict]:
    try:
        with zipfile.ZipFile(path) as archive:
            rows = [name for name in archive.namelist() if name.endswith(".dist-info/METADATA")]
            if len(rows) != 1:
                raise AcquisitionError("wheel must contain exactly one METADATA file")
            metadata_info = archive.getinfo(rows[0])
            if metadata_info.file_size > MAX_METADATA_BYTES:
                raise AcquisitionError("wheel METADATA exceeds the 4 MiB bound")
            raw = archive.read(metadata_info)
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
        raise AcquisitionError("staged wheel is not a bounded readable wheel archive") from exc
    name, version, requirements = _requirements_for_metadata(raw)
    if normalized_name(name) != normalized_name(package["name"]) or version != package["version"]:
        raise AcquisitionError("wheel METADATA identity differs from the selected exact pin")
    active = []
    for requirement in requirements:
        if requirement.marker is not None and not requirement.marker.evaluate(environment=target_env):
            continue
        if requirement.extras:
            raise AcquisitionError("active dependency extras are outside the approved base runtime closure")
        dep = normalized_name(requirement.name)
        pinned = closure.get(dep)
        if pinned is None or not requirement.specifier.contains(pinned, prereleases=True):
            raise AcquisitionError(f"pinned CPU wheel closure does not satisfy {name}'s active dependency on {dep}")
        active.append({"name": dep, "version": pinned, "requirement": str(requirement)})
    return active


def _wheel_record(archive: zipfile.ZipFile, infos: list[zipfile.ZipInfo]) -> None:
    metadata_paths = [item.filename for item in infos if item.filename.endswith(".dist-info/RECORD")]
    if len(metadata_paths) != 1:
        raise AcquisitionError("wheel must contain exactly one dist-info RECORD")
    record_path = metadata_paths[0]
    record_info = archive.getinfo(record_path)
    if record_info.file_size > MAX_METADATA_BYTES:
        raise AcquisitionError("wheel RECORD exceeds the 4 MiB metadata limit")
    try:
        rows = list(csv.reader(io.StringIO(archive.read(record_info).decode("utf-8", errors="strict"))))
    except (UnicodeError, csv.Error) as exc:
        raise AcquisitionError("wheel RECORD is not valid bounded UTF-8 CSV") from exc
    listed = {}
    for row in rows:
        if len(row) != 3:
            raise AcquisitionError("wheel RECORD row must have path, hash, and size")
        path, hash_value, size_value = row
        if (not path or "\\" in path or path.startswith("/")
                or any(part in {"", ".", ".."} for part in path.split("/")) or path in listed):
            raise AcquisitionError("wheel RECORD contains an unsafe or duplicate path")
        if path == record_path:
            if hash_value or size_value:
                raise AcquisitionError("wheel RECORD self-row must have empty hash and size")
        else:
            if not hash_value.startswith("sha256=") or not size_value.isdigit():
                raise AcquisitionError("wheel RECORD entries must pin SHA-256 and byte size")
            encoded = hash_value.removeprefix("sha256=")
            try:
                decoded = base64.urlsafe_b64decode(encoded + "=" * ((4 - len(encoded) % 4) % 4))
            except Exception as exc:
                raise AcquisitionError("wheel RECORD contains an invalid SHA-256 encoding") from exc
            if len(decoded) != 32 or base64.urlsafe_b64encode(decoded).decode("ascii").rstrip("=") != encoded:
                raise AcquisitionError("wheel RECORD contains a noncanonical SHA-256 encoding")
            listed[path] = (decoded.hex(), int(size_value))
    files = {item.filename: item for item in infos if not item.is_dir()}
    if set(listed) | {record_path} != set(files):
        raise AcquisitionError("wheel RECORD does not enumerate the exact archive file set")
    for path, (expected_sha, expected_size) in listed.items():
        info = files[path]
        if info.file_size != expected_size or expected_size > MAX_WHEEL_BYTES * 4:
            raise AcquisitionError("wheel RECORD size differs from archive metadata or exceeds expanded file bound")
        digest = hashlib.sha256()
        total = 0
        with archive.open(info, "r") as stream:
            while True:
                block = stream.read(BLOCK_BYTES)
                if not block:
                    break
                total += len(block)
                if total > expected_size:
                    raise AcquisitionError("wheel file inflated beyond RECORD size")
                digest.update(block)
        if total != expected_size or digest.hexdigest() != expected_sha:
            raise AcquisitionError("wheel RECORD digest does not match archived bytes")


def _install_wheelhouse(destination: Path, rows: list[dict], limits: dict, python_version: str) -> dict:
    """Boundedly map validated wheel entries into purelib/platlib without running code."""
    install_root = destination / "site-packages"
    bin_root = destination / "bin"
    share_root = destination / "share"
    include_root = destination / "include"
    for directory in (install_root, bin_root, share_root, include_root):
        directory.mkdir(parents=True, exist_ok=True)
    seen: dict[str, str] = {}
    files = []
    total = 0
    for row in rows:
        wheel_path = destination / "wheels" / row["filename"]
        with zipfile.ZipFile(wheel_path) as archive:
            infos = archive.infolist()
            if not infos or len(infos) > limits["maximumRuntimeFiles"]:
                raise AcquisitionError("wheel archive file count is missing or exceeds 50,000")
            expanded = sum(info.file_size for info in infos if not info.is_dir())
            if expanded <= 0 or expanded > limits["maximumExpandedRuntimeBytes"] or total + expanded > limits["maximumExpandedRuntimeBytes"]:
                raise AcquisitionError("expanded CPU runtime exceeds the 512 MiB bound")
            names = [info.filename for info in infos]
            if len(set(names)) != len(names):
                raise AcquisitionError("wheel contains duplicate archive paths")
            for info in infos:
                name = info.filename
                raw_parts = name.rstrip("/").split("/")
                if (not name or "\\" in name or name.startswith("/") or ":" in name
                        or any(part in {"", ".", ".."} for part in raw_parts)
                        or len(name) > 240):
                    raise AcquisitionError("wheel contains an unsafe archive path")
                mode = (info.external_attr >> 16) & 0o170000
                if mode == stat.S_IFLNK or (mode not in (0, stat.S_IFREG, stat.S_IFDIR)):
                    raise AcquisitionError("wheel contains a symlink or special filesystem entry")
            _wheel_record(archive, infos)
            for info in infos:
                if info.is_dir():
                    continue
                name = info.filename
                parts = PurePosixPath(name).parts
                destination_root = install_root
                relative_parts = parts
                if len(parts) >= 3 and parts[0].endswith(".data"):
                    scheme = parts[1]
                    relative_parts = parts[2:]
                    if scheme in {"purelib", "platlib"}:
                        destination_root = install_root
                    elif scheme == "scripts":
                        destination_root = bin_root
                    elif scheme == "data":
                        destination_root = share_root
                    elif scheme == "headers":
                        destination_root = include_root
                    else:
                        raise AcquisitionError("wheel uses an unsupported .data installation scheme")
                if not relative_parts or relative_parts[-1].lower().endswith(".pth") or relative_parts[-1].lower() in {
                    "sitecustomize.py", "usercustomize.py"
                }:
                    raise AcquisitionError("wheel contains an implicit Python startup hook")
                relative = PurePosixPath(*relative_parts)
                target = destination_root.joinpath(*relative.parts)
                if not target.resolve(strict=False).is_relative_to(destination.resolve()):
                    raise AcquisitionError("wheel installation target escapes the owned runtime stage")
                collision_key = target.relative_to(destination).as_posix().casefold()
                if collision_key in seen:
                    raise AcquisitionError("two wheels target the same case-insensitive installed path")
                seen[collision_key] = row["name"]
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.exists() or target.is_symlink():
                    raise AcquisitionError("refusing to overwrite an installed wheel path")
                digest = hashlib.sha256()
                written = 0
                with archive.open(info, "r") as source, target.open("xb") as output:
                    while True:
                        block = source.read(BLOCK_BYTES)
                        if not block:
                            break
                        written += len(block)
                        if written > info.file_size:
                            raise AcquisitionError("wheel content exceeded its archive byte bound")
                        output.write(block)
                        digest.update(block)
                if written != info.file_size:
                    raise AcquisitionError("wheel entry was truncated during staged extraction")
                mode = (info.external_attr >> 16) & 0o777
                os.chmod(target, 0o755 if mode & 0o111 else 0o644)
                files.append({"path": target.relative_to(destination).as_posix(), "bytes": written,
                              "sha256": digest.hexdigest(), "sourceWheel": row["filename"]})
                total += written
                if len(files) > limits["maximumRuntimeFiles"] or total > limits["maximumExpandedRuntimeBytes"]:
                    raise AcquisitionError("installed CPU runtime exceeds file or byte bound")
    files.sort(key=lambda item: item["path"])
    material = "\n".join(f"{item['path']} {item['bytes']} {item['sha256']}" for item in files)
    install_receipt = {"schema": "scholarchain.phase13.offline-wheel-install.v1",
                       "method": "stdlib-zipfile-unpack-no-code-execution",
                       "purelibAndPlatlib": "site-packages", "pythonVersion": python_version,
                       "files": files, "fileCount": len(files), "expandedBytes": total,
                       "identitySha256": hashlib.sha256(material.encode("utf-8")).hexdigest()}
    path = destination / "offline-install-manifest.json"
    if path.exists() or path.is_symlink():
        raise AcquisitionError("refusing to overwrite offline wheel install manifest")
    path.write_text(json.dumps(install_receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {"path": "offline-install-manifest.json", "bytes": path.stat().st_size,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "fileCount": len(files), "expandedBytes": total,
            "identitySha256": install_receipt["identitySha256"]}


def _load_contract() -> dict:
    from scripts.phase13.production_runtime import _contract
    try:
        return _contract()
    except Exception as exc:
        raise AcquisitionError("checked-in CPU runtime stage contract failed validation") from exc


def _acquire_new_stage(contract: dict, pins: dict, section_sha: str, observations: list[dict],
                       production_root: Path) -> Path:
    limits = pins["runtimeLimits"]
    _require_room_for_network(production_root, limits["maximumWheelhouseBytes"])
    deadline = time.monotonic() + limits["maximumDownloadSeconds"]
    opener = _opener()
    packages = pins["pinnedWheelClosure"]
    closure = {normalized_name(row["name"]): row["version"] for row in packages}
    if len(closure) != len(packages):
        raise AcquisitionError("dependency ledger contains duplicate normalized distribution names")
    target_env = _target_environment(pins["python"]["version"])
    major, minor, _patch = (int(part) for part in pins["python"]["version"].split("."))
    target_tags = _target_tags((major, minor))
    selected: list[dict] = []
    total_size = 0
    for package in packages:
        wheel, pypi_metadata_sha = _select_release_file(opener, package, target_tags, deadline)
        total_size += wheel["bytes"]
        if total_size > limits["maximumWheelhouseBytes"]:
            raise AcquisitionError("selected Linux wheel closure exceeds the 128 MiB total size limit")
        selected.append({**package, **wheel, "pypiJsonUrl": PYPI_JSON.format(
            name=urllib.parse.quote(package["name"], safe="-_."), version=urllib.parse.quote(package["version"], safe=".")),
            "pypiMetadataSha256": pypi_metadata_sha})
    if time.monotonic() >= deadline:
        raise TimeoutError("wheel metadata selection exceeded the acquisition deadline")

    attempt = production_root / (".cpu-runtime-stage-" + uuid.uuid4().hex)
    _reserve_wheel_budget(production_root, limits["maximumWheelhouseBytes"], total_size, attempt.name)
    attempt.mkdir()
    wheel_root = attempt / "wheels"
    wheel_root.mkdir()
    rows = []
    for item in selected:
        part = wheel_root / (item["filename"] + ".part")
        actual_sha = _download_wheel(opener, item, part, deadline)
        active_deps = _verify_wheel_metadata(part, item, closure, target_env)
        final = wheel_root / item["filename"]
        if final.exists() or final.is_symlink():
            raise AcquisitionError("refusing to overwrite a final wheel artifact")
        part.rename(final)
        rows.append({"name": normalized_name(item["name"]), "version": item["version"],
                     "filename": item["filename"], "path": "wheels/" + item["filename"],
                     "bytes": item["bytes"], "sha256": actual_sha, "url": item["url"],
                     "pypiJsonUrl": item["pypiJsonUrl"], "pypiMetadataSha256": item["pypiMetadataSha256"],
                     "requiresDistForLinuxPython312": active_deps})
    if sum(row["bytes"] for row in rows) > limits["maximumWheelhouseBytes"]:
        raise AcquisitionError("final wheelhouse exceeded the 128 MiB aggregate limit")

    lock = "".join(f"{row['name']}=={row['version']} --hash=sha256:{row['sha256']}\n"
                   for row in sorted(rows, key=lambda value: value["name"]))
    lock_path = attempt / "requirements.lock"
    lock_path.write_text(lock, encoding="utf-8", newline="\n")
    lock_bytes = lock_path.read_bytes()
    offline_install = _install_wheelhouse(attempt, rows, limits, pins["python"]["version"])
    acquisition_log = attempt / "acquisition.log"
    acquisition_records = [
        {"kind": "wheel", "name": row["name"], "version": row["version"], "url": row["url"],
         "bytes": row["bytes"], "sha256": row["sha256"], "pypiJsonUrl": row["pypiJsonUrl"],
         "pypiMetadataSha256": row["pypiMetadataSha256"]}
        for row in rows
    ]
    acquisition_log.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in acquisition_records),
                               encoding="utf-8", newline="\n")
    manifest = {
        "schema": contract["manifestSchema"], "platform": pins["targetPlatform"],
        "python": pins["python"], "directPackages": pins["directPackages"],
        "pinsSource": {"path": "docs/dependency-ledger.md", "sectionSchema": pins["schema"], "sectionSha256": section_sha},
        "runtimeLimits": limits,
        "pinSelection": "Exact dependency-ledger pins; Requires-Dist edges evaluated for the target CPython Linux environment.",
        "completePinnedTransitiveClosure": True,
        "closureSource": "Complete pinned dependency-ledger closure independently checked against each downloaded wheel METADATA for the target environment.",
        "hostMetadataObservations": observations,
        "requirementsLock": {"path": "requirements.lock", "bytes": len(lock_bytes),
                             "sha256": hashlib.sha256(lock_bytes).hexdigest()},
        "offlineInstallation": offline_install,
        "acquisitionLog": {"path": "acquisition.log", "bytes": acquisition_log.stat().st_size,
                           "sha256": hashlib.sha256(acquisition_log.read_bytes()).hexdigest()},
        "totalWheelBytes": sum(row["bytes"] for row in rows), "wheelLimitBytes": limits["maximumWheelhouseBytes"],
        "wheels": rows,
    }
    manifest_path = attempt / "manifest.json"
    if manifest_path.exists() or manifest_path.is_symlink():
        raise AcquisitionError("refusing to overwrite an existing CPU runtime manifest")
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if DESTINATION.exists() or DESTINATION.is_symlink():
        raise AcquisitionError("refusing to replace a CPU runtime stage created during acquisition")
    attempt.rename(DESTINATION)
    return DESTINATION / "manifest.json"


def stage() -> Path:
    global _LAST_STAGE_REUSED
    _LAST_STAGE_REUSED = False
    from scripts.phase13.production_runtime import load_ledger_pins, inspect_cpu_runtime
    contract = _load_contract()
    pins, section_sha = load_ledger_pins()
    _verify_retained_model_assets(pins["acceptedMiniLm"])
    observations = _named_host_observations(pins["pinnedWheelClosure"])
    target = ROOT / "target"
    production_root = ROOT / "target/phase13-production"
    if (target.is_symlink() or getattr(target, "is_junction", lambda: False)() or not target.is_dir()
            or (production_root.exists() and (production_root.is_symlink()
                                               or getattr(production_root, "is_junction", lambda: False)()))):
        raise AcquisitionError("CPU runtime target must be beneath the real checkout target")
    reused = _reuse_validated_stage(DESTINATION, inspect_cpu_runtime, production_root,
                                    pins["runtimeLimits"]["maximumWheelhouseBytes"])
    if reused is not None:
        _LAST_STAGE_REUSED = True
        print(f"REUSED_LOCAL_CPU_RUNTIME manifest={reused} sha256={hashlib.sha256(reused.read_bytes()).hexdigest()}")
        return reused
    production_root.mkdir(exist_ok=True)
    lock_path = production_root / ".cpu-runtime-acquisition.lock"
    try:
        fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError as exc:
        raise AcquisitionError("another CPU runtime acquisition is active or left a retained lock; public request refused") from exc
    try:
        with os.fdopen(fd, "w", encoding="ascii") as lock:
            lock.write("phase13-local-cpu-runtime\n")
            lock.flush()
            os.fsync(lock.fileno())
        _require_room_for_network(production_root, pins["runtimeLimits"]["maximumWheelhouseBytes"])
        return _acquire_new_stage(contract, pins, section_sha, observations, production_root)
    finally:
        try:
            lock_path.unlink()
        except FileNotFoundError:
            pass


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Stage or locally rebind the bounded Phase 13 CPU runtime")
    parser.add_argument("--rebind-verified-stage", type=Path,
                        help="copy an already verified offline CPU stage from this absolute source path")
    parser.add_argument("--old-ledger-snapshot", type=Path,
                        help="exact old dependency-ledger file that authenticated the source stage")
    parser.add_argument("--derived-stage", type=Path,
                        help="new current-checkout target/phase13-production/python-runtime directory")
    parser.add_argument("--derived-receipt", type=Path,
                        help="new external receipt path for the metadata-only derived stage")
    args = parser.parse_args(argv)
    rebind_args = (args.rebind_verified_stage, args.old_ledger_snapshot, args.derived_stage, args.derived_receipt)
    if any(value is not None for value in rebind_args):
        if not all(value is not None for value in rebind_args):
            print("ERROR offline CPU runtime rebind requires all four explicit source/ledger/destination/receipt paths",
                  file=sys.stderr)
            return 3
        try:
            from scripts.phase13.production_runtime import rebind_cpu_runtime_stage
            receipt = rebind_cpu_runtime_stage(args.rebind_verified_stage, args.old_ledger_snapshot,
                                               args.derived_stage, args.derived_receipt)
            print(f"DERIVED_OFFLINE_CPU_RUNTIME stage={args.derived_stage} receipt={args.derived_receipt} "
                  f"oldManifestSha256={receipt['oldManifestSha256']} "
                  f"derivedManifestSha256={receipt['derivedManifestSha256']}")
            return 0
        except Exception as exc:
            print(f"ERROR offline CPU runtime metadata rebind failed: {type(exc).__name__}: {exc}",
                  file=sys.stderr)
            return 3
    try:
        result = stage()
        if not _LAST_STAGE_REUSED:
            print(f"STAGED_LOCAL_CPU_RUNTIME manifest={result}")
        return 0
    except Exception as exc:
        print(f"ERROR local CPU runtime acquisition failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
