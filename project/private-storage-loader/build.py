#!/usr/bin/env python3
"""Offline, parameterized build for the private storage loader auxiliary image."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

CARRIER = Path(__file__).resolve().parent
PROFILE = json.loads((CARRIER / "build-profile.json").read_text(encoding="utf-8-sig"))
HEX40 = re.compile(r"^[0-9a-f]{40}$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
CACHE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
IMAGE_REF = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,254}$")


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def canonical_lf_sha256(path: Path) -> str:
    data = path.read_bytes().replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    return sha256_bytes(data)


def run_capture(command: list[str], timeout: int, log_path: Path | None = None) -> str:
    try:
        result = subprocess.run(command, text=True, capture_output=True, timeout=timeout, check=False)
    except subprocess.TimeoutExpired as exc:
        combined = (exc.stdout or "") + (exc.stderr or "")
        if isinstance(combined, bytes):
            combined = combined.decode("utf-8", errors="replace")
        if log_path is not None:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            log_path.write_text(combined + "\nCOMMAND_TIMEOUT\n", encoding="utf-8")
        raise RuntimeError(f"bounded command timed out after {timeout}s: {command[0]}") from exc
    combined = result.stdout + result.stderr
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(combined, encoding="utf-8")
    if result.returncode != 0:
        raise RuntimeError(
            f"command exited {result.returncode}: {command[0]}\n"
            + combined[-4000:]
        )
    return result.stdout.strip()


def path_is_within(child: Path, parent: Path) -> bool:
    try:
        return os.path.commonpath([str(child), str(parent)]) == str(parent)
    except ValueError:
        return False


def require_disjoint_output(repo_root: Path, output_dir: Path) -> None:
    if path_is_within(output_dir, repo_root) or path_is_within(repo_root, output_dir):
        raise ValueError("output directory and repository root must be disjoint")


def validate_arguments(args: argparse.Namespace) -> tuple[Path, Path, dict[str, str]]:
    repo_root = args.repo_root.resolve()
    output_dir = args.output_dir.resolve()
    if not repo_root.is_dir():
        raise ValueError(f"repository root is not a directory: {repo_root}")
    require_disjoint_output(repo_root, output_dir)

    expected = PROFILE["sourceAssociation"]["selectedComponentSourceCommit"]
    if args.component_source_commit != expected or not HEX40.fullmatch(args.component_source_commit):
        raise ValueError("component source commit must match the selected source profile")
    base_commit = PROFILE["baseApplication"]["commit"]
    if args.base_app_commit != base_commit or not HEX40.fullmatch(args.base_app_commit):
        raise ValueError("base app commit must match the qualified base profile")
    if args.expected_base_image_id != PROFILE["baseApplication"]["expectedLocalImageId"]:
        raise ValueError("expected base image ID does not match the qualified local profile")
    if args.expected_builder_image_id != PROFILE["toolchain"]["builderImageId"]:
        raise ValueError("expected builder image ID does not match the pinned toolchain")
    if not IMAGE_REF.fullmatch(args.base_image) or not IMAGE_REF.fullmatch(args.builder_image):
        raise ValueError("base and builder references must be simple Docker image references")
    if not IMAGE_REF.fullmatch(args.image_tag) or "@" in args.image_tag:
        raise ValueError("image tag must be a local Docker tag, not a digest reference")
    if not CACHE_NAME.fullmatch(args.cache_volume):
        raise ValueError("owned cache volume name contains unsupported characters")
    if args.cache_seed_volume is not None:
        if not CACHE_NAME.fullmatch(args.cache_seed_volume):
            raise ValueError("cache seed volume name contains unsupported characters")
        if args.cache_seed_volume == args.cache_volume:
            raise ValueError("owned cache must be distinct from its optional seed volume")
    if not HEX40.fullmatch(args.expected_checkout_head):
        raise ValueError("expected checkout HEAD must be a 40-character commit ID")
    if not HEX40.fullmatch(args.expected_checkout_tree):
        raise ValueError("expected checkout tree must be a 40-character tree ID")
    if args.compile_timeout_seconds < 1 or args.compile_timeout_seconds > 900:
        raise ValueError("compile timeout must be between 1 and 900 seconds")

    source_hashes: dict[str, str] = {}
    for item in PROFILE["sourceAssociation"]["files"]:
        path = repo_root / item["path"]
        if not path.is_file():
            raise FileNotFoundError(f"required source is missing: {item['path']}")
        digest = canonical_lf_sha256(path)
        if digest != item["sha256"]:
            raise ValueError(f"canonical source hash mismatch: {item['path']} ({digest})")
        source_hashes[item["path"]] = digest
    return repo_root, output_dir, source_hashes


def checkout_identity(repo_root: Path, expected_head: str, expected_tree: str) -> dict[str, str]:
    head = run_capture(["git", "-C", str(repo_root), "rev-parse", "HEAD"], 30).lower()
    tree = run_capture(["git", "-C", str(repo_root), "rev-parse", "HEAD^{tree}"], 30).lower()
    status = run_capture(["git", "-C", str(repo_root), "status", "--porcelain=v1", "--untracked-files=all"], 30)
    if head != expected_head.lower():
        raise ValueError(f"checkout HEAD mismatch: expected {expected_head.lower()}, found {head}")
    if tree != expected_tree.lower():
        raise ValueError(f"checkout tree mismatch: expected {expected_tree.lower()}, found {tree}")
    if status:
        raise ValueError("build-source checkout is not clean (tracked or untracked changes found)")
    return {"head": head, "tree": tree, "clean": "true"}


def plan(args: argparse.Namespace, repo_root: Path, output_dir: Path, source_hashes: dict[str, str]) -> dict[str, Any]:
    profile = PROFILE
    return {
        "mode": "plan-only" if args.plan_only else "build",
        "repoRoot": str(repo_root),
        "outputDir": str(output_dir),
        "sourceAssociation": {
            "selectedComponentSourceCommit": args.component_source_commit,
            "scope": "listed source files and hashes only; no whole-checkout qualification claim",
            "files": source_hashes,
        },
        "actualBuildSource": {
            "expectedHead": args.expected_checkout_head,
            "expectedTree": args.expected_checkout_tree,
            "identityCheck": "not-performed-in-plan-only-mode",
        },
        "baseApplication": {
            "commit": args.base_app_commit,
            "imageRef": args.base_image,
            "expectedLocalImageId": args.expected_base_image_id,
        },
        "builder": {
            "imageRef": args.builder_image,
            "expectedLocalImageId": args.expected_builder_image_id,
            "jdkArchive": str(args.jdk_archive.resolve()),
            "jdkArchiveSha256": profile["toolchain"]["jdkArchiveSha256"],
            "ownedCacheVolume": args.cache_volume,
            "cacheSeedVolume": args.cache_seed_volume,
        },
        "classOutputRoots": {
            "awsContract": profile["toolchain"]["classOutputDirs"]["awsContract"],
            "main": profile["toolchain"]["classOutputDirs"]["main"],
        },
        "compile": {
            "command": profile["toolchain"]["compileCommand"],
            "timeoutSeconds": args.compile_timeout_seconds,
            "network": "none",
            "testsRun": False,
        },
        "output": {
            "imageTag": args.image_tag,
            "driverJarReferenceSha256": profile["driverJar"]["referenceSha256"],
            "classInventory": str((CARRIER / profile["driverJar"]["classInventoryPath"]).resolve()),
            "runtimeEntrypointSha256": profile["driverJar"]["entrypointSha256"],
        },
        "externalEffects": {"aws": False, "dependencyDownloads": False, "imagePush": False},
    }


def docker_id(image_ref: str) -> str:
    return run_capture(["docker", "image", "inspect", image_ref, "--format", "{{.Id}}"], 30)


def docker_label(image_ref: str, label: str) -> str:
    fmt = '{{index .Config.Labels "' + label + '"}}'
    return run_capture(["docker", "image", "inspect", image_ref, "--format", fmt], 30)


def classpath_sha256(image_ref: str) -> str:
    output = run_capture([
        "docker", "run", "--rm", "--network", "none", "--entrypoint", "sh",
        image_ref, "-c", "sha256sum /opt/scholarchain/production/classpath.txt",
    ], 30)
    return output.split()[0].lower()


def inspect_volume(name: str) -> tuple[int, str, str]:
    result = subprocess.run(
        ["docker", "volume", "inspect", name, "--format", "{{json .Labels}}"],
        text=True, capture_output=True, timeout=30, check=False,
    )
    return result.returncode, result.stdout.strip(), result.stderr.strip()


def create_owned_cache(cache_name: str, image_tag: str, seed_name: str | None, builder_image: str, receipt_path: Path) -> dict[str, Any]:
    code, stdout, stderr = inspect_volume(cache_name)
    if code == 0:
        raise ValueError("owned cache volume already exists; choose a fresh task-owned name")
    if "no such volume" not in (stdout + " " + stderr).lower():
        raise RuntimeError("could not establish that the requested owned cache volume is absent")

    labels = {
        "org.scholarchain.private-loader.owner": "build-engineer",
        "org.scholarchain.private-loader.output-tag": image_tag,
        "org.scholarchain.private-loader.purpose": "private-offline-build-cache",
    }
    command = ["docker", "volume", "create", "--name", cache_name]
    for key, value in labels.items():
        command.extend(["--label", f"{key}={value}"])
    created = run_capture(command, 30)
    if created != cache_name:
        raise RuntimeError("Docker did not create the requested task-owned cache name")
    receipt: dict[str, Any] = {
        "ownedVolume": cache_name, "labels": labels,
        "freshlyCreatedByThisRun": True, "ownershipLabelsValidated": False,
        "seedVolume": seed_name, "seedMountReadOnly": seed_name is not None,
        "seeded": False, "sharedSeedModified": False, "ownedVolumeDeleted": False,
    }
    receipt_path.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    code, actual_labels, stderr = inspect_volume(cache_name)
    if code != 0:
        raise RuntimeError("could not inspect the newly created task-owned cache volume: " + stderr)
    try:
        parsed_labels = json.loads(actual_labels)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Docker returned invalid labels for the owned cache volume") from exc
    if any(parsed_labels.get(key) != value for key, value in labels.items()):
        raise RuntimeError("new cache volume ownership/output labels do not match the requested task")
    receipt["ownershipLabelsValidated"] = True
    receipt_path.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")

    seeded = False
    if seed_name is not None:
        code, _, stderr = inspect_volume(seed_name)
        if code != 0:
            raise RuntimeError("read-only cache seed volume is unavailable: " + stderr)
        seed_command = [
            "docker", "run", "--rm", "--network", "none", "--user", "0:0",
            "--mount", f"type=volume,source={seed_name},target=/seed,readonly",
            "--mount", f"type=volume,source={cache_name},target=/cache",
            builder_image, "bash", "-lc", "set -eu; cp -a /seed/. /cache/",
        ]
        run_capture(seed_command, 180)
        seeded = True
        receipt["seeded"] = True
        receipt_path.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    return receipt


def require_image_tag_is_free(image_tag: str) -> None:
    result = subprocess.run(
        ["docker", "image", "inspect", image_tag, "--format", "{{.Id}}"],
        text=True, capture_output=True, timeout=30, check=False,
    )
    if result.returncode == 0:
        raise ValueError(f"output image tag already exists; choose a fresh tag: {image_tag}")
    if "No such image" not in result.stderr and "not found" not in result.stderr.lower():
        raise RuntimeError("could not determine whether output image tag is free: " + result.stderr.strip())


def class_inventory() -> list[dict[str, str]]:
    path = CARRIER / PROFILE["driverJar"]["classInventoryPath"]
    with path.open(newline="", encoding="utf-8-sig") as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != 20:
        raise ValueError(f"class inventory must enumerate exactly 20 files, found {len(rows)}")
    names: set[str] = set()
    for row in rows:
        if row["sourceSet"] not in PROFILE["toolchain"]["classOutputDirs"]:
            raise ValueError(f"unknown source set: {row['sourceSet']}")
        if not re.fullmatch(r"[A-Za-z0-9_$]+\.class", row["filename"]):
            raise ValueError(f"invalid class filename: {row['filename']}")
        if not HEX64.fullmatch(row["sha256"].lower()):
            raise ValueError(f"invalid class SHA-256: {row['filename']}")
        if row["filename"] in names:
            raise ValueError(f"duplicate class filename: {row['filename']}")
        names.add(row["filename"])
    if any(re.search(r"Suite|Fixture|SyntheticStoragePlan|AwsContractEntrypoint|Credential", n) for n in names):
        raise ValueError("forbidden test/fixture/credential class found in driver inventory")
    return rows


def build(args: argparse.Namespace, repo_root: Path, output_dir: Path, source_hashes: dict[str, str]) -> dict[str, Any]:
    if args.cache_seed_volume is None:
        raise ValueError("offline build requires an existing read-only cache seed volume")
    if output_dir.exists() and any(output_dir.iterdir()):
        raise ValueError(f"output directory must be new or empty: {output_dir}")
    output_dir.mkdir(parents=True, exist_ok=True)
    logs = output_dir / "logs"
    logs.mkdir(exist_ok=True)

    source_identity = checkout_identity(repo_root, args.expected_checkout_head, args.expected_checkout_tree)
    (output_dir / "checkout-identity-before.json").write_text(json.dumps(source_identity, indent=2) + "\n", encoding="utf-8")

    if not args.jdk_archive.is_file():
        raise FileNotFoundError(f"pinned JDK archive is missing: {args.jdk_archive}")
    jdk_hash = sha256_file(args.jdk_archive)
    if jdk_hash != PROFILE["toolchain"]["jdkArchiveSha256"]:
        raise ValueError(f"pinned JDK archive SHA-256 mismatch: {jdk_hash}")

    if docker_id(args.base_image) != args.expected_base_image_id:
        raise ValueError("base image reference does not resolve to the expected local image ID")
    if docker_label(args.base_image, "org.opencontainers.image.revision") != args.base_app_commit:
        raise ValueError("base image revision label does not match the base app commit")
    if docker_id(args.builder_image) != args.expected_builder_image_id:
        raise ValueError("builder image reference does not resolve to the expected local image ID")
    base_classpath_hash = classpath_sha256(args.base_image)
    if base_classpath_hash != PROFILE["baseApplication"]["classpathSha256"]:
        raise ValueError("base classpath hash does not match the qualified local profile")
    require_image_tag_is_free(args.image_tag)
    if sha256_file(CARRIER / "entrypoint.sh") != PROFILE["driverJar"]["entrypointSha256"]:
        raise ValueError("runtime entrypoint bytes differ from the qualified 03 entrypoint")

    cache_receipt = create_owned_cache(args.cache_volume, args.image_tag, args.cache_seed_volume, args.builder_image, output_dir / "cache-ownership.json")
    profile = PROFILE["toolchain"]
    launcher_probe = [
        "docker", "run", "--rm", "--network", "none", "--user", "0:0",
        "--mount", f"type=volume,source={args.cache_volume},target=/cache,readonly",
        args.builder_image, "bash", "-lc", "sha256sum /cache/sbt-launch-1.11.7.jar",
    ]
    launcher_output = run_capture(launcher_probe, 60)
    launcher_hash = launcher_output.split()[0].lower()
    if launcher_hash != profile["sbtLauncherSha256"]:
        raise ValueError("cached SBT launcher SHA-256 mismatch")

    bash_script = "\n".join([
        "set -eu",
        "mkdir -p /tmp/jdk",
        "tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1",
        "export JAVA_HOME=/tmp/jdk COURSIER_CACHE=/cache/coursier PATH=/tmp/jdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "timeout " + str(args.compile_timeout_seconds) + " java "
        "-Dsbt.global.base=/cache/global -Dsbt.boot.directory=/cache/boot "
        "-Dsbt.ivy.home=/cache/ivy -Dsbt.override.build.repos=true "
        "-Dsbt.repository.config=/cache/repositories -Dsbt.supershell=false "
        "-Dsbt.log.noformat=true -Xmx1g -XX:ActiveProcessorCount=2 "
        "-jar /cache/sbt-launch-1.11.7.jar \"storage/StorageAwsContract/compile\"",
    ])
    compile_command = [
        "docker", "run", "--rm", "--network", "none", "--user", "0:0",
        "--mount", f"type=bind,source={repo_root},target=/workspace",
        "--mount", f"type=volume,source={args.cache_volume},target=/cache",
        "--mount", f"type=bind,source={args.jdk_archive.resolve()},target=/inputs/jdk.tar.gz,readonly",
        "--workdir", "/workspace", args.builder_image, "bash", "-lc", bash_script,
    ]
    started = time.monotonic()
    run_capture(compile_command, args.compile_timeout_seconds + 60, logs / "compile.log")
    elapsed = round(time.monotonic() - started, 3)
    for item in PROFILE["sourceAssociation"]["files"]:
        digest = canonical_lf_sha256(repo_root / item["path"])
        if digest != item["sha256"]:
            raise ValueError(f"compile changed a selected source or hash drifted: {item['path']}")
    source_identity_after = checkout_identity(repo_root, args.expected_checkout_head, args.expected_checkout_tree)
    (output_dir / "checkout-identity-after.json").write_text(json.dumps(source_identity_after, indent=2) + "\n", encoding="utf-8")
    if source_identity_after != source_identity:
        raise ValueError("build-source checkout identity or cleanliness changed during compile")

    rows = class_inventory()
    class_dirs = {
        key: (repo_root / value).resolve()
        for key, value in profile["classOutputDirs"].items()
    }
    for path in class_dirs.values():
        if not path_is_within(path, repo_root):
            raise ValueError("class output directory escaped repository root")
    stage = output_dir / "stage" / "edu" / "uic" / "scholarchain" / "storage"
    stage.mkdir(parents=True)
    actual_class_hashes: dict[str, str] = {}
    for row in rows:
        source = class_dirs[row["sourceSet"]] / row["filename"]
        if not source.is_file():
            raise FileNotFoundError(f"expected production class is missing: {source}")
        digest = sha256_file(source)
        if digest != row["sha256"].lower():
            raise ValueError(f"compiled class hash mismatch: {row['filename']} ({digest})")
        shutil.copy2(source, stage / row["filename"])
        actual_class_hashes[row["filename"]] = digest

    context = output_dir / "context"
    artifacts = context / "artifacts"
    artifacts.mkdir(parents=True)
    shutil.copy2(CARRIER / "Dockerfile", context / "Dockerfile")
    shutil.copy2(CARRIER / "entrypoint.sh", context / "entrypoint.sh")
    driver_jar = artifacts / "private-storage-loader-driver.jar"
    jar_script = "\n".join([
        "set -eu",
        "mkdir -p /tmp/jdk",
        "tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1",
        "/tmp/jdk/bin/jar --create --file /artifacts/private-storage-loader-driver.jar -C /stage .",
    ])
    stage_root = stage.parents[3]
    jar_command = [
        "docker", "run", "--rm", "--network", "none", "--user", "0:0",
        "--mount", f"type=bind,source={stage_root},target=/stage,readonly",
        "--mount", f"type=bind,source={artifacts},target=/artifacts",
        "--mount", f"type=bind,source={args.jdk_archive.resolve()},target=/inputs/jdk.tar.gz,readonly",
        args.builder_image, "bash", "-lc", jar_script,
    ]
    run_capture(jar_command, 300, logs / "jar-assembly.log")
    jar_hash = sha256_file(driver_jar)

    jar_list_script = "set -eu; mkdir -p /tmp/jdk; tar -xzf /inputs/jdk.tar.gz -C /tmp/jdk --strip-components=1; /tmp/jdk/bin/jar tf /artifacts/private-storage-loader-driver.jar"
    jar_list_command = [
        "docker", "run", "--rm", "--network", "none", "--user", "0:0",
        "--mount", f"type=bind,source={artifacts},target=/artifacts,readonly",
        "--mount", f"type=bind,source={args.jdk_archive.resolve()},target=/inputs/jdk.tar.gz,readonly",
        args.builder_image, "bash", "-lc", jar_list_script,
    ]
    jar_entries = run_capture(jar_list_command, 300).splitlines()
    class_entries = {entry.rsplit("/", 1)[-1] for entry in jar_entries if entry.endswith(".class")}
    if class_entries != {row["filename"] for row in rows}:
        raise ValueError("assembled JAR entries do not match the finite production class inventory")
    (logs / "jar-entries.txt").write_text("\n".join(jar_entries) + "\n", encoding="utf-8")

    build_command = [
        "docker", "build", "--network", "none", "--pull=false",
        "--build-arg", f"BASE_IMAGE={args.base_image}",
        "--build-arg", f"AUX_SOURCE_COMMIT={args.component_source_commit}",
        "--build-arg", f"BASE_APP_COMMIT={args.base_app_commit}",
        "--tag", args.image_tag, "--file", str(context / "Dockerfile"), str(context),
    ]
    run_capture(build_command, 300, logs / "image-build.log")
    image_id = docker_id(args.image_tag)
    user = run_capture(["docker", "image", "inspect", args.image_tag, "--format", "{{.Config.User}}"], 30)
    entrypoint = run_capture(["docker", "image", "inspect", args.image_tag, "--format", "{{json .Config.Entrypoint}}"], 30)
    aux_label = docker_label(args.image_tag, "org.scholarchain.aux-source-commit")
    base_label = docker_label(args.image_tag, "org.scholarchain.base-app-commit")
    if user != "10001:10001" or aux_label != args.component_source_commit or base_label != args.base_app_commit:
        raise ValueError("derivative image metadata did not preserve the expected runtime/source bindings")
    derivative_classpath_hash = classpath_sha256(args.image_tag)
    if derivative_classpath_hash != base_classpath_hash:
        raise ValueError("derivative image changed the inherited app classpath")
    runtime_jar_hash = run_capture([
        "docker", "run", "--rm", "--network", "none", "--entrypoint", "sh",
        args.image_tag, "-c", "sha256sum /opt/scholarchain/production/loader/private-storage-loader-driver.jar",
    ], 30).split()[0].lower()
    runtime_entrypoint_hash = run_capture([
        "docker", "run", "--rm", "--network", "none", "--entrypoint", "sh",
        args.image_tag, "-c", "sha256sum /usr/local/bin/private-storage-loader-entrypoint",
    ], 30).split()[0].lower()
    if runtime_jar_hash != jar_hash:
        raise ValueError("runtime driver JAR differs from the assembled artifact")
    if runtime_entrypoint_hash != PROFILE["driverJar"]["entrypointSha256"]:
        raise ValueError("runtime entrypoint differs from the verified source-controlled script")

    base_layers = json.loads(run_capture(["docker", "image", "inspect", args.base_image, "--format", "{{json .RootFS.Layers}}"], 30))
    image_layers = json.loads(run_capture(["docker", "image", "inspect", args.image_tag, "--format", "{{json .RootFS.Layers}}"], 30))
    if image_layers[: len(base_layers)] != base_layers:
        raise ValueError("derivative image does not preserve the full base rootfs layer prefix")

    manifest = {
        "schema": "scholarchain.private-loader-parameterized-build.v1",
        "status": "LOCAL_AUXILIARY_CANDIDATE_ONLY",
        "sourceAssociation": {
            "componentSourceCommit": args.component_source_commit,
            "scope": "listed source files and hashes only; no whole-checkout qualification claim",
            "files": source_hashes,
        },
        "actualBuildSource": {"beforeCompile": source_identity, "afterCompile": source_identity_after},
        "baseApplication": {
            "commit": args.base_app_commit,
            "imageRef": args.base_image,
            "localImageId": args.expected_base_image_id,
            "classpathSha256": base_classpath_hash,
        },
        "toolchain": {
            "builderImage": args.builder_image,
            "builderImageId": args.expected_builder_image_id,
            "jdkArchiveSha256": jdk_hash,
            "sbtLauncherSha256": launcher_hash,
            "ownedCacheVolume": args.cache_volume,
            "cacheSeedVolume": args.cache_seed_volume,
            "cacheOwnershipReceipt": cache_receipt,
            "compileCommand": PROFILE["toolchain"]["compileCommand"],
            "compileElapsedSeconds": elapsed,
            "compileNetwork": "none",
            "testsRun": False,
        },
        "driverJar": {
            "sha256": jar_hash,
            "reference03Sha256": PROFILE["driverJar"]["referenceSha256"],
            "binaryIdenticalToReference03": jar_hash == PROFILE["driverJar"]["referenceSha256"],
            "runtimeImageSha256": runtime_jar_hash,
            "runtimeEntrypointSha256": runtime_entrypoint_hash,
            "classCount": len(rows),
            "classHashes": actual_class_hashes,
            "classpathOrder": "driver.jar precedes inherited app classpath in entrypoint",
        },
        "derivativeImage": {
            "tag": args.image_tag,
            "localImageId": image_id,
            "localRepoDigests": json.loads(run_capture(["docker", "image", "inspect", args.image_tag, "--format", "{{json .RepoDigests}}"], 30)),
            "repoDigestsAreEcrDigests": False,
            "remoteEcrDigest": None,
            "user": user,
            "entrypoint": json.loads(entrypoint),
            "baseRootfsLayerCount": len(base_layers),
            "rootfsLayerPrefixPreserved": True,
            "baseClasspathUnchanged": derivative_classpath_hash == base_classpath_hash,
            "network": "none",
            "published": False,
        },
        "externalEffects": {"aws": False, "imagePush": False, "dependencyDownloads": False},
    }
    (output_dir / "build-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--component-source-commit", required=True)
    parser.add_argument("--base-app-commit", required=True)
    parser.add_argument("--base-image", required=True)
    parser.add_argument("--expected-base-image-id", required=True)
    parser.add_argument("--builder-image", required=True)
    parser.add_argument("--expected-builder-image-id", required=True)
    parser.add_argument("--jdk-archive", type=Path, required=True)
    parser.add_argument("--owned-cache-volume", dest="cache_volume", required=True, help="fresh, absent task-owned destination Docker volume name")
    parser.add_argument("--cache-seed-volume", help="existing cache volume, required for full offline builds; mounted read-only and copied to the new owned volume")
    parser.add_argument("--expected-checkout-head", required=True, help="expected actual build-source checkout HEAD, distinct from component source commit")
    parser.add_argument("--expected-checkout-tree", required=True, help="expected actual build-source checkout tree ID")
    parser.add_argument("--image-tag", required=True)
    parser.add_argument("--aws-classes", default=PROFILE["toolchain"]["classOutputDirs"]["awsContract"])
    parser.add_argument("--main-classes", default=PROFILE["toolchain"]["classOutputDirs"]["main"])
    parser.add_argument("--compile-timeout-seconds", type=int, default=900)
    parser.add_argument("--plan-only", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        PROFILE["toolchain"]["classOutputDirs"]["awsContract"] = args.aws_classes
        PROFILE["toolchain"]["classOutputDirs"]["main"] = args.main_classes
        rows = class_inventory()
        repo_root, output_dir, source_hashes = validate_arguments(args)
        if args.plan_only:
            print(json.dumps(plan(args, repo_root, output_dir, source_hashes), indent=2))
            return 0
        result = build(args, repo_root, output_dir, source_hashes)
        print(json.dumps(result, indent=2))
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"private-loader build refused: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
