"""Build a local, hash-bound Spark 3.5.7 Scala 2.13 runtime layout.

This replaces the official distribution's default jars with the exact
materialized dependency set and explicit Spark YARN jars. It never uploads or
contacts AWS.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tarfile
import zipfile


SPARK_JAVA17_MODULE_OPTIONS = [
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
    "-Djdk.reflect.useDirectMethodHandle=false",
]


def digest(path: Path, algorithm: str = "sha256") -> str:
    h = hashlib.new(algorithm)
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def tar_mode(tar_info: tarfile.TarInfo) -> tarfile.TarInfo:
    if tar_info.isdir():
        tar_info.mode = 0o755
    elif "/bin/" in f"/{tar_info.name}" or "/sbin/" in f"/{tar_info.name}":
        tar_info.mode = 0o755
    else:
        tar_info.mode = 0o644
    return tar_info


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spark-archive", type=Path, required=True)
    parser.add_argument("--spark-sha512", required=True)
    parser.add_argument("--materialized-jars", type=Path, required=True)
    parser.add_argument("--yarn-jars", type=Path, nargs=2, required=True)
    parser.add_argument("--jdk-archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--runtime-uri-prefix", default="s3://REQUIRED_BUCKET/REQUIRED_RUNTIME_PREFIX")
    args = parser.parse_args()
    if not args.spark_archive.is_file() or digest(args.spark_archive, "sha512") != args.spark_sha512.lower():
        raise SystemExit("official Spark archive SHA-512 mismatch")
    if not args.materialized_jars.is_dir() or not all(args.yarn_jars[i].is_file() for i in range(2)) or not args.jdk_archive.is_file():
        raise SystemExit("missing exact materialized or YARN jars")
    with tarfile.open(args.jdk_archive, "r:gz") as jdk_archive:
        release_files = [member for member in jdk_archive.getmembers() if member.name.endswith("/release") and member.isfile()]
        if len(release_files) != 1 or b'JAVA_RUNTIME_VERSION="17.0.20.1+1"' not in jdk_archive.extractfile(release_files[0]).read():
            raise SystemExit("JDK archive is not exact release 17.0.20.1+1")
    if args.output.exists():
        raise SystemExit(f"refusing to overwrite runtime layout: {args.output}")
    args.output.mkdir(parents=True)
    with tarfile.open(args.spark_archive, "r:gz") as archive:
        for member in archive.getmembers():
            parts = Path(member.name).parts
            if len(parts) < 2 or parts[1] not in {"bin", "sbin", "conf"}:
                continue
            target = args.output / Path(member.name)
            target.parent.mkdir(parents=True, exist_ok=True)
            archive.extract(member, args.output, filter="data")
    roots = [path for path in args.output.iterdir() if path.is_dir()]
    if len(roots) != 1:
        raise SystemExit(f"expected one Spark distribution root, found {len(roots)}")
    extracted_root = roots[0]
    spark_root = args.output / "spark"
    if extracted_root.name != "spark":
        extracted_root.rename(spark_root)
    jars = spark_root / "jars"
    jars.mkdir(parents=True, exist_ok=True)
    for child in jars.iterdir():
        if child.is_file():
            child.unlink()
    selected = sorted(path for path in args.materialized_jars.iterdir() if path.is_file() and path.suffix == ".jar")
    selected += list(args.yarn_jars)
    if len(selected) != 159:
        raise SystemExit(f"expected 157 materialized jars plus 2 YARN jars, found {len(selected)}")
    copied = []
    for index, source in enumerate(selected):
        target = jars / f"{index:04d}-{source.name}"
        shutil.copy2(source, target)
        copied.append({"path": str(target.relative_to(args.output)).replace("\\", "/"), "localPath": str(target), "uri": f"{args.runtime_uri_prefix}/{target.name}", "bytes": target.stat().st_size, "sha256": digest(target), "kind": "jar"})
    sanitized_archive = args.output / "custom-spark-3.5.7-scala2.13-yarn.tgz"
    with tarfile.open(sanitized_archive, "w:gz") as archive:
        archive.add(spark_root, arcname="spark", recursive=True, filter=tar_mode)
    copied.append({"path": sanitized_archive.name, "localPath": str(sanitized_archive), "uri": f"{args.runtime_uri_prefix}/{sanitized_archive.name}", "bytes": sanitized_archive.stat().st_size, "sha256": digest(sanitized_archive), "kind": "archive", "extractTo": "spark", "stripComponents": 1})
    yarn_archive = args.output / "spark-yarn-jars-3.5.7-scala2.13.zip"
    with zipfile.ZipFile(yarn_archive, "w", compression=zipfile.ZIP_STORED) as archive:
        for jar in sorted(jars.glob("*.jar"), key=lambda path: path.name):
            info = zipfile.ZipInfo(jar.name, date_time=(1980, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.create_version = 20
            info.extract_version = 20
            info.compress_type = zipfile.ZIP_STORED
            info.external_attr = 0o644 << 16
            info.extra = b""
            info.comment = b""
            archive.writestr(info, jar.read_bytes())
    copied.append({"path": yarn_archive.name, "localPath": str(yarn_archive), "uri": f"{args.runtime_uri_prefix}/{yarn_archive.name}", "bytes": yarn_archive.stat().st_size, "sha256": digest(yarn_archive), "kind": "yarnArchive", "format": "zip", "jarRoot": True, "jarCount": len(selected), "hdfsFileName": "spark-yarn-archive.zip"})
    jdk_target = args.output / "jdk" / args.jdk_archive.name
    jdk_target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(args.jdk_archive, jdk_target)
    copied.append({"path": str(jdk_target.relative_to(args.output)).replace("\\", "/"), "localPath": str(jdk_target), "uri": f"{args.runtime_uri_prefix}/{jdk_target.name}", "bytes": jdk_target.stat().st_size, "sha256": digest(jdk_target), "kind": "archive", "extractTo": "jdk", "stripComponents": 1})
    scripts = []
    for base in (spark_root / "bin", spark_root / "sbin"):
        for path in sorted(base.rglob("*")):
            if path.is_file():
                scripts.append({"path": str(path.relative_to(args.output)).replace("\\", "/"), "bytes": path.stat().st_size, "sha256": digest(path)})
    jar_inventory = [item for item in copied if item["kind"] == "jar"]
    runtime_artifacts = [item for item in copied if item["kind"] in {"archive", "yarnArchive"}]
    manifest = {
        "runtimePins": {"spark": "3.5.7", "scalaBinary": "2.13", "hadoop": "3.4.2", "jdk": "17.0.20.1"},
        "jdkRelease": "17.0.20.1+1",
        "jdkSha256": digest(jdk_target),
        "officialSparkArchiveSha512": args.spark_sha512.lower(),
        "customSparkArchiveSha256": next(item["sha256"] for item in runtime_artifacts if item["path"] == sanitized_archive.name),
        "yarnArchiveSha256": next(item["sha256"] for item in runtime_artifacts if item["path"] == yarn_archive.name),
        "javaModuleOptions": SPARK_JAVA17_MODULE_OPTIONS,
        "artifacts": runtime_artifacts,
        "scripts": scripts,
        "layoutRoot": str(spark_root.relative_to(args.output)).replace("\\", "/"),
        "artifactCount": len(runtime_artifacts),
        "jarCount": len(selected),
        "jarInventory": jar_inventory,
    }
    (args.output / "runtime-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"layout": str(spark_root), "jarCount": manifest["jarCount"], "artifactCount": manifest["artifactCount"], "manifest": str(args.output / 'runtime-manifest.json')}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
