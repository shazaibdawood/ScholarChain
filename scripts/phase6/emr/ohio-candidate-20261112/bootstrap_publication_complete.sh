#!/usr/bin/env bash
set -euo pipefail
unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_CONFIG_FILE AWS_SHARED_CREDENTIALS_FILE AWS_EC2_METADATA_DISABLED
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_WEB_IDENTITY_TOKEN_FILE AWS_ROLE_ARN AWS_ROLE_SESSION_NAME
export AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER=""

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
sudo -n install -d -o hadoop -g hadoop -m 0755 "$root" "$runtime" "$root/bin" "$root/evidence"

command -v aws >/dev/null
command -v sha256sum >/dev/null
command -v tar >/dev/null
bootstrap_account="$(aws sts get-caller-identity --region us-east-2 --no-cli-pager --output json | python3 -c 'import json,sys; print(json.load(sys.stdin).get("Account", ""))')"
test "$bootstrap_account" = "001531385091"

download_bound_object() {
  local uri="$1" target="$2" remainder bucket key
  case "$uri" in s3://*/*) ;; *) echo "expected a concrete S3 object URI" >&2; return 64 ;; esac
  remainder="${uri#s3://}"; bucket="${remainder%%/*}"; key="${remainder#*/}"
  test -n "$bucket" && test -n "$key" && ! grep -q '\.\.' <<<"$key"
  aws s3api get-object --bucket "$bucket" --key "$key" --expected-bucket-owner 001531385091 \
    --region us-east-2 --no-cli-pager --output json "$target" >/dev/null
}
download_bound_object "$manifest_uri" "$root/runtime-manifest.json"
printf '%s  %s\n' "$manifest_sha" "$root/runtime-manifest.json" | sha256sum -c -

python3 - "$root/runtime-manifest.json" "$runtime" <<'PY'
import hashlib, json, pathlib, subprocess, sys, zipfile
from urllib.parse import urlparse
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
spark_items = [item for item in manifest["artifacts"] if pathlib.PurePosixPath(str(item.get("path", ""))).name == "custom-spark-3.5.7-scala2.13-yarn.tgz"]
if len(spark_items) != 1 or manifest.get("customSparkArchiveSha256") != spark_items[0].get("sha256"):
    raise SystemExit("runtime manifest custom Spark archive hash is not bound")
yarn_items = [item for item in manifest["artifacts"] if item.get("kind") == "yarnArchive"]
if len(yarn_items) != 1 or manifest.get("yarnArchiveSha256") != yarn_items[0].get("sha256") or not yarn_items[0].get("jarRoot"):
    raise SystemExit("runtime manifest root-level YARN archive hash is not bound")
file_entries = [item for item in manifest.get("artifacts", []) if isinstance(item, dict) and item.get("kind") == "file"]
if len(file_entries) != 1:
    raise SystemExit("runtime manifest requires exactly one kind=file Ohio code-root archive")
allowed_runtime_paths = {
    "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz",
    "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip",
    "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz",
    "experiments/phase6/ohio-candidate-20261112/runtime-code-root.zip",
}
for item in manifest.get("artifacts", []):
    raw_path = item.get("path")
    if raw_path not in allowed_runtime_paths:
        raise SystemExit(f"runtime manifest contains a non-allowlisted artifact path: {raw_path}")
    uri = item.get("uri")
    expected = item.get("sha256")
    if not isinstance(raw_path, str) or not raw_path or pathlib.PurePosixPath(raw_path).is_absolute() or ".." in pathlib.PurePosixPath(raw_path).parts:
        raise SystemExit(f"invalid runtime path: {raw_path}")
    if not isinstance(uri, str) or not uri.startswith("s3://") or not isinstance(expected, str) or len(expected) != 64 or any(c not in "0123456789abcdefABCDEF" for c in expected):
        raise SystemExit(f"invalid runtime artifact metadata: {raw_path}")
    target = destination / pathlib.PurePosixPath(raw_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    parsed = urlparse(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.startswith("/") or ".." in parsed.path.split("/"):
        raise SystemExit(f"invalid S3 runtime artifact URI: {raw_path}")
    version = item.get("versionId")
    if not isinstance(version, str) or not version or version == "null":
        raise SystemExit(f"runtime object lacks exact immutable VersionId: {raw_path}")
    subprocess.run(["aws", "s3api", "get-object", "--bucket", parsed.netloc, "--key", parsed.path.lstrip("/"), "--version-id", version, "--expected-bucket-owner", "001531385091", "--region", "us-east-2", "--no-cli-pager", "--output", "json", str(target)], check=True, stdout=subprocess.DEVNULL)
    if hashlib.sha256(target.read_bytes()).hexdigest().lower() != expected.lower():
        raise SystemExit(f"runtime hash mismatch: {target}")
    declared_bytes = item.get("bytes")
    if not isinstance(declared_bytes, int) or isinstance(declared_bytes, bool) or target.stat().st_size != declared_bytes:
        raise SystemExit(f"runtime byte-count mismatch: {target}")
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
    elif item.get("kind") == "file":
        if (raw_path != "experiments/phase6/ohio-candidate-20261112/runtime-code-root.zip"
                or expected.lower() != "fd369b68ae0073e1250d0a484e0d5f8c4127b026483b243e0e9651f669b4066d"
                or declared_bytes != 25938):
            raise SystemExit("kind=file is allowed only for the exact pinned Ohio code-root.zip bytes")
        if item.get("extractTo") is not None or item.get("stripComponents") is not None or item.get("jarRoot") is not None:
            raise SystemExit("code-root.zip kind=file must not request extraction or archive metadata")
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

# Ohio candidate operational package is an additional fail-closed binding in
# the sealed runtime manifest. The old six-argument bootstrap contract remains.
package_tsv="$root/evidence/ohio-operational-package.tsv"
python3 - "$root/runtime-manifest.json" "$package_tsv" <<'PY'
import json, pathlib, re, sys
from urllib.parse import urlparse
m=json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
p=m.get("phase6OperationalPackage")
roles=("stageManifest", "stageTool", "evidenceExporter", "submitWrapper")
if not isinstance(p,dict) or any(not isinstance(p.get(r),dict) for r in roles):
    raise SystemExit("sealed runtime manifest lacks complete Ohio operational package")
if m.get("account")!="001531385091" or m.get("region")!="us-east-2":
    raise SystemExit("sealed runtime manifest account/region differs from Ohio candidate binding")
runtime_prefix=m.get("runtimePrefix")
prefix=urlparse(runtime_prefix) if isinstance(runtime_prefix,str) else None
if prefix is None or prefix.scheme!="s3" or not prefix.netloc or not prefix.path.strip("/") or prefix.query or prefix.fragment:
    raise SystemExit("sealed runtime manifest lacks runtimePrefix")
if prefix.netloc!=m.get("bucket"):
    raise SystemExit("sealed runtime manifest bucket differs from runtimePrefix")
with pathlib.Path(sys.argv[2]).open("w",encoding="utf-8",newline="\n") as out:
    for role in roles:
        x=p[role]; uri=x.get("uri"); version=x.get("versionId"); sha=x.get("sha256")
        if not isinstance(uri,str) or not re.fullmatch(r"s3://[a-z0-9.-]+/[A-Za-z0-9!_.*'()/+=,@$%:-]+",uri):
            raise SystemExit(f"invalid operational URI: {role}")
        if prefix.netloc != m.get("bucket") or not uri.startswith(runtime_prefix.rstrip("/")+"/"):
            raise SystemExit(f"operational package object is outside the sealed runtime prefix: {role}")
        if not isinstance(version,str) or not version or version=="null" or not isinstance(sha,str) or not re.fullmatch(r"[0-9a-f]{64}",sha):
            raise SystemExit(f"missing immutable version/hash: {role}")
        out.write("\t".join((role,uri,version,sha))+"\n")
PY
while IFS=$'\t' read -r role uri version sha; do
  bucket="${uri#s3://}"; bucket="${bucket%%/*}"; key="${uri#s3://$bucket/}"
  case "$role" in
    stageManifest) target="$root/phase6-stage-manifest.json" ;;
    stageTool) target="$root/bin/stage_hdfs_bundle.py" ;;
    evidenceExporter) target="$root/bin/export_hdfs_evidence.py" ;;
    submitWrapper) target="$root/bin/submit_yarn_smoke_with_evidence.sh" ;;
    *) echo "unexpected operational package role" >&2; exit 1 ;;
  esac
  aws s3api get-object --bucket "$bucket" --key "$key" --version-id "$version" \
    --expected-bucket-owner "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["account"])' "$root/runtime-manifest.json")" \
    --region "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["region"])' "$root/runtime-manifest.json")" \
    --no-cli-pager --output json "$target" >/dev/null
  actual="$(sha256sum "$target" | awk '{print $1}')"
  test "$actual" = "$sha"
  chmod 0755 "$target"
done < "$package_tsv"
rm -f "$package_tsv"
python3 - "$root/phase6-stage-manifest.json" "$root/runtime-manifest.json" "$root/ohio-operational-env.sh" <<'PY'
import json,pathlib,re,sys
s=json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")); r=json.loads(pathlib.Path(sys.argv[2]).read_text(encoding="utf-8"))
for key in ("account","region","bucket","runId","hdfsRoot"):
    if not isinstance(s.get(key),str) or not s[key]: raise SystemExit(f"stage manifest missing {key}")
if s["account"]!=r.get("account") or s["region"]!=r.get("region") or s["bucket"]!=r.get("bucket") or s.get("runtimePrefix")!=r.get("runtimePrefix"): raise SystemExit("stage/runtime account, region, bucket, or prefix mismatch")
for k,v in (("PHASE6_EXPECTED_ACCOUNT",s["account"]),("PHASE6_REGION",s["region"]),("PHASE6_BUCKET",s["bucket"]),("PHASE6_RUN_ID",s["runId"]),("PHASE6_HDFS_ROOT",s["hdfsRoot"])):
    if not re.fullmatch(r"[A-Za-z0-9._:/-]+",v): raise SystemExit(f"unsafe environment binding: {k}")
with pathlib.Path(sys.argv[3]).open("w",encoding="utf-8",newline="\n") as out:
    for k,v in (("PHASE6_EXPECTED_ACCOUNT",s["account"]),("PHASE6_REGION",s["region"]),("PHASE6_BUCKET",s["bucket"]),("PHASE6_RUN_ID",s["runId"]),("PHASE6_HDFS_ROOT",s["hdfsRoot"])):
        out.write(f"export {k}={v}\n")
PY

download_bound_object "$bundle_uri" "$root/phase6-bundle.jar"
download_bound_object "$config_uri" "$root/phase6-config.json"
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
if "phase6ExecutionContract" not in manifest:
    # Preserve the previously accepted manifest field contract byte-for-byte.
    for key in ("inputManifestSha256", "sourceManifestSha256", "resolutionSha256", "policySha256", "buildManifestSha256", "codeRootSha256"):
        expected = manifest.get(key)
        if not isinstance(expected, str) or len(expected) != 64:
            raise SystemExit(f"manifest hash is required: {key}")
else:
    contract = manifest["phase6ExecutionContract"]
    if contract != "scholarchain.phase6-stage-submit-export.v10":
        raise SystemExit("unsupported phase6ExecutionContract")
    forbidden_legacy = ("resolutionSha256", "sourceManifestSha256", "buildManifestSha256")
    if any(key in manifest for key in forbidden_legacy):
        raise SystemExit("native runtime manifest contains forbidden legacy hash labels")
    known_hashes = ("inputManifestSha256", "policySha256", "codeRootSha256",
                    "codeSourceTreeSha256", "buildFileSha256")
    for key in ("bundleSha256", "configSha256") + known_hashes:
        value = manifest.get(key)
        if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
            raise SystemExit(f"native runtime manifest hash is missing or invalid: {key}")
    if manifest["codeRootSha256"] != "fd369b68ae0073e1250d0a484e0d5f8c4127b026483b243e0e9651f669b4066d":
        raise SystemExit("native code-root archive pin differs from the qualified archive bytes")
    if manifest["codeSourceTreeSha256"] != "395f6bfb0e93c8d7e70e201ef10a5da821613269009b4d441aee443dc7d4b6a8":
        raise SystemExit("native code-source tree pin differs from the qualified source tree")
    if manifest.get("applicationSourceCommit") != "8edcd46c5dde47e29226bbf38a9de9515f5ffea1":
        raise SystemExit("native application source commit is not the qualified Phase6 source")
    if manifest.get("candidateSha256") != "49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d":
        raise SystemExit("native application candidate digest is not the qualified Phase6 candidate")
    if manifest.get("runtimeDerivedHashes") != ["sourceHash", "resolutionHash"]:
        raise SystemExit("native runtime-derived hash list differs from the closed contract")
    config = json.loads(pathlib.Path(sys.argv[3]).read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise SystemExit("native Phase6 config must be a JSON object")
    if config.get("selectedQueries") != []:
        raise SystemExit("native Phase6 config selectedQueries must be empty")
    for key in ("sourceHash", "resolutionHash"):
        if config.get(key) != "unavailable":
            raise SystemExit(f"native Phase6 config {key} must be runtime-derived")
    for config_key, manifest_key in (("policyHash", "policySha256"),
                                     ("codeHash", "codeSourceTreeSha256"),
                                     ("buildHash", "buildFileSha256")):
        if config.get(config_key) != manifest.get(manifest_key):
            raise SystemExit(f"native Phase6 config hash does not match {manifest_key}")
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
exec "$root/bin/submit_yarn_smoke_with_evidence.sh" "$@"
SH
chmod 0755 "$root/bin/submit-yarn-smoke.sh"
