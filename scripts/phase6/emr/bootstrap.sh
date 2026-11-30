#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 6 ]]; then
  echo "usage: bootstrap.sh MANIFEST_SHA256 MANIFEST_URI BUNDLE_URI CONFIG_URI EVENT_LOG_URI YARN_ARCHIVE_URI" >&2
  exit 64
fi

manifest_sha="$1"
manifest_uri="$2"
bundle_uri="$3"
config_uri="$4"
event_log_uri="$5"
yarn_archive_uri="$6"
case "$yarn_archive_uri" in
  hdfs://*|viewfs://*) ;;
  *) echo "YARN_ARCHIVE_URI must be an hdfs:// or viewfs:// URI" >&2; exit 64 ;;
esac
root=/opt/scholarchain-phase6
runtime="$root/runtime"
mkdir -p "$root" "$runtime" "$root/bin" "$root/evidence"

command -v aws >/dev/null
command -v sha256sum >/dev/null
command -v tar >/dev/null

aws s3 cp --only-show-errors "$manifest_uri" "$root/runtime-manifest.json"
printf '%s  %s\n' "$manifest_sha" "$root/runtime-manifest.json" | sha256sum -c -

python3 - "$root/runtime-manifest.json" "$runtime" <<'PY'
import hashlib, json, pathlib, subprocess, sys, zipfile
manifest_path = pathlib.Path(sys.argv[1])
destination = pathlib.Path(sys.argv[2])
manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
if manifest.get("sealedDeploymentManifest") is not True:
    raise SystemExit("bootstrap requires a sealed deployment manifest")
if not isinstance(manifest.get("artifacts"), list) or not manifest["artifacts"]:
    raise SystemExit("runtime manifest artifacts must be a non-empty list")
if manifest.get("jdkRelease") != "17.0.20.1+1":
    raise SystemExit("runtime manifest must pin JDK release 17.0.20.1+1")
jdk_items = [item for item in manifest["artifacts"] if "OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz" in str(item.get("path", ""))]
if len(jdk_items) != 1 or manifest.get("jdkSha256") != jdk_items[0].get("sha256"):
    raise SystemExit("runtime manifest JDK archive hash is not bound")
spark_items = [item for item in manifest["artifacts"] if item.get("path") == "custom-spark-3.5.7-scala2.13-yarn.tgz"]
if len(spark_items) != 1 or manifest.get("customSparkArchiveSha256") != spark_items[0].get("sha256"):
    raise SystemExit("runtime manifest custom Spark archive hash is not bound")
yarn_items = [item for item in manifest["artifacts"] if item.get("kind") == "yarnArchive"]
if len(yarn_items) != 1 or manifest.get("yarnArchiveSha256") != yarn_items[0].get("sha256") or not yarn_items[0].get("jarRoot"):
    raise SystemExit("runtime manifest root-level YARN archive hash is not bound")
for item in manifest.get("artifacts", []):
    raw_path = item.get("path")
    uri = item.get("uri")
    expected = item.get("sha256")
    if not isinstance(raw_path, str) or not raw_path or pathlib.PurePosixPath(raw_path).is_absolute() or ".." in pathlib.PurePosixPath(raw_path).parts:
        raise SystemExit(f"invalid runtime path: {raw_path}")
    if not isinstance(uri, str) or not uri.startswith("s3://") or not isinstance(expected, str) or len(expected) != 64 or any(c not in "0123456789abcdefABCDEF" for c in expected):
        raise SystemExit(f"invalid runtime artifact metadata: {raw_path}")
    target = destination / pathlib.PurePosixPath(raw_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["aws", "s3", "cp", "--only-show-errors", uri, str(target)], check=True)
    if hashlib.sha256(target.read_bytes()).hexdigest().lower() != expected.lower():
        raise SystemExit(f"runtime hash mismatch: {target}")
    if item.get("kind") == "archive":
        extract_raw = item.get("extractTo", target.stem)
        extract_path = pathlib.PurePosixPath(extract_raw)
        if not isinstance(extract_raw, str) or not extract_raw or extract_path.is_absolute() or ".." in extract_path.parts:
            raise SystemExit(f"invalid extractTo: {extract_raw}")
        extract = destination / extract_path
        extract.mkdir(parents=True, exist_ok=True)
        strip = item.get("stripComponents", 0)
        if not isinstance(strip, int) or strip < 0 or strip > 8:
            raise SystemExit(f"invalid stripComponents: {raw_path}")
        subprocess.run(["tar", "-xzf", str(target), "-C", str(extract), "--strip-components", str(strip)], check=True)
    elif item.get("kind") == "yarnArchive":
        if item.get("format") != "zip" or item.get("jarRoot") is not True or not isinstance(item.get("jarCount"), int):
            raise SystemExit(f"invalid YARN archive metadata: {raw_path}")
        with zipfile.ZipFile(target) as yarn_archive:
            names = yarn_archive.namelist()
        if len(names) != item["jarCount"] or len(set(names)) != len(names) or any("/" in name or not name.endswith(".jar") for name in names):
            raise SystemExit(f"YARN archive must contain exactly root-level jars: {raw_path}")
    else:
        raise SystemExit(f"unsupported runtime artifact kind: {item.get('kind')}")
PY

aws s3 cp --only-show-errors "$bundle_uri" "$root/phase6-bundle.jar"
aws s3 cp --only-show-errors "$config_uri" "$root/phase6-config.json"
sha256sum "$root/phase6-bundle.jar" "$root/phase6-config.json" > "$root/evidence/bootstrap-input-sha256.txt"
python3 - "$root/runtime-manifest.json" "$root/phase6-bundle.jar" "$root/phase6-config.json" <<'PY'
import hashlib, json, pathlib, sys
manifest = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
for key, raw in (("bundleSha256", sys.argv[2]), ("configSha256", sys.argv[3])):
    expected = manifest.get(key)
    if not isinstance(expected, str) or len(expected) != 64:
        raise SystemExit(f"manifest hash is required: {key}")
    if hashlib.sha256(pathlib.Path(raw).read_bytes()).hexdigest() != expected:
        raise SystemExit(f"manifest hash mismatch: {key}")
for key in ("inputManifestSha256", "sourceManifestSha256", "resolutionSha256", "policySha256", "buildManifestSha256", "codeRootSha256"):
    expected = manifest.get(key)
    if not isinstance(expected, str) or len(expected) != 64:
        raise SystemExit(f"manifest hash is required: {key}")
PY

test -x "$runtime/spark/bin/spark-submit"
test -x "$runtime/jdk/bin/java"
java_version="$($runtime/jdk/bin/java -version 2>&1 | head -n 1)"
case "$java_version" in *17.0.20.1*) ;; *) echo "expected JDK 17.0.20.1+1, got $java_version" >&2; exit 1 ;; esac
java_module_options="$(python3 - "$root/runtime-manifest.json" <<'PY'
import json, pathlib, sys
m=json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
options=m.get("javaModuleOptions")
if not isinstance(options,list) or not options or not all(isinstance(x,str) and x for x in options):
    raise SystemExit("runtime manifest javaModuleOptions must be non-empty")
print(" ".join(options))
PY
)"
config_sha="$(sha256sum "$root/phase6-config.json" | awk '{print $1}')"
{
  printf 'export JAVA_HOME=%q\n' "$runtime/jdk"
  printf 'export PATH="$JAVA_HOME/bin:%s:$PATH"\n' "$runtime/spark/bin"
  printf 'export PHASE6_CONFIG_SHA256=%q\n' "$config_sha"
  printf 'export PHASE6_EVENT_LOG_URI=%q\n' "$event_log_uri"
  printf 'export PHASE6_YARN_ARCHIVE_URI=%q\n' "$yarn_archive_uri"
  printf 'export PHASE6_JAVA_MODULE_OPTIONS=%q\n' "$java_module_options"
  printf 'export SPARK_SUBMIT_OPTS=%q\n' "$java_module_options"
  printf 'export HADOOP_CONF_DIR=/etc/hadoop/conf\n'
  printf 'unset SPARK_LOCAL_IP SPARK_LOCAL_HOSTNAME\n'
} > "$root/runtime-env.sh"

cat > "$root/bin/submit-yarn-smoke.sh" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
root=/opt/scholarchain-phase6
source "$root/runtime-env.sh"
spark_submit="$root/runtime/spark/bin/spark-submit"
test -x "$spark_submit"
test -d "$HADOOP_CONF_DIR"
test "${PHASE6_CONFIG_SHA256:-}" = "$(sha256sum "$root/phase6-config.json" | awk '{print $1}')"
exec "$spark_submit" --master yarn --deploy-mode cluster --class edu.uic.scholarchain.spark.Phase6Main \
  --files "$root/phase6-config.json" \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g \
  --conf spark.executor.memoryOverhead=512m \
  --conf spark.yarn.am.cores=1 \
  --conf spark.yarn.am.memory=2g \
  --conf spark.yarn.am.memoryOverhead=512m \
  --conf spark.driver.cores=1 \
  --conf spark.driver.memory=2g \
  --conf spark.driver.memoryOverhead=512m \
  --conf spark.yarn.populateHadoopClasspath=false \
  --conf spark.yarn.archive="$PHASE6_YARN_ARCHIVE_URI" \
  --conf spark.yarn.am.extraJavaOptions="$PHASE6_JAVA_MODULE_OPTIONS" \
  --conf spark.driver.extraJavaOptions="$PHASE6_JAVA_MODULE_OPTIONS" \
  --conf spark.executor.extraJavaOptions="$PHASE6_JAVA_MODULE_OPTIONS" \
  --conf spark.yarn.appMasterEnv.JAVA_HOME="$JAVA_HOME" \
  --conf spark.executorEnv.JAVA_HOME="$JAVA_HOME" \
  --conf spark.yarn.appMasterEnv.HADOOP_CONF_DIR="$HADOOP_CONF_DIR" \
  --conf spark.executorEnv.HADOOP_CONF_DIR="$HADOOP_CONF_DIR" \
  --conf spark.yarn.appMasterEnv.PATH="$PATH" \
  --conf spark.executorEnv.PATH="$PATH" \
  --conf spark.yarn.submit.waitAppCompletion=true --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir="${PHASE6_EVENT_LOG_URI:?}" "$root/phase6-bundle.jar" --config phase6-config.json
SH
chmod 0755 "$root/bin/submit-yarn-smoke.sh"
