#!/usr/bin/env bash
set -euo pipefail
script=/src/scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh
accepted_code_root=/accepted-code-root.zip
test -f "$script" && test -f "$accepted_code_root"
grep -Fq 'sudo -n install -d -o hadoop -g hadoop -m 0755 "$root" "$runtime" "$root/bin" "$root/evidence"' "$script"
grep -Fq 'if [[ $# -ne 6 ]]; then' "$script"
bash -n "$script"
test "$(stat -c '%s' "$accepted_code_root")" -eq 25307
test "$(sha256sum "$accepted_code_root" | awk '{print $1}')" = ee86751422de7a153dd9479da5cedbeb19d9fec7ad562954ec20379be84b0cb8

scratch="$(mktemp -d /tmp/bootstrap-permissions.XXXXXX)"
trap 'rm -rf "$scratch"' EXIT
chmod 0755 "$scratch"
groupadd --system hadoop >/dev/null 2>&1 || true
useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --gid hadoop hadoop >/dev/null 2>&1 || true
root=/opt/scholarchain-phase6

python3 - "$scratch" "$accepted_code_root" <<'PY'
import hashlib, io, json, pathlib, shutil, sys, tarfile, zipfile
scratch = pathlib.Path(sys.argv[1])
fixtures = scratch / "objects"
fixtures.mkdir()
def artifact(path, file, kind, **extra):
    raw=file.read_bytes()
    return {"path":path,"uri":"s3://fixture/"+pathlib.PurePosixPath(path).name,"versionId":"fixture-version","sha256":hashlib.sha256(raw).hexdigest(),"bytes":len(raw),"kind":kind,**extra}
def make_tar(filename, members):
    path=fixtures/filename
    with tarfile.open(path,"w:gz") as archive:
        for name, body, mode in members:
            data=body.encode(); info=tarfile.TarInfo(name); info.size=len(data); info.mode=mode
            archive.addfile(info,io.BytesIO(data))
    return path
jdk_path="target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz"
spark_path="target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz"
yarn_path="target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip"
code_path="experiments/phase6/ohio-candidate-20261112/runtime-code-root.zip"
jdk=make_tar(pathlib.PurePosixPath(jdk_path).name,[("jdk/bin/java","#!/bin/sh\necho 'openjdk version 17.0.20.1 2025-04-15' >&2\n",0o755)])
spark=make_tar(pathlib.PurePosixPath(spark_path).name,[("bin/spark-submit","#!/bin/sh\necho 'Spark 3.5.7 fixture'\n",0o755)])
yarn=fixtures/pathlib.PurePosixPath(yarn_path).name
with zipfile.ZipFile(yarn,"w") as zf: zf.writestr("fixture.jar",b"fixture")
code=fixtures/pathlib.PurePosixPath(code_path).name
shutil.copyfile(sys.argv[2],code)
artifacts=[artifact(jdk_path,jdk,"archive",extractTo="jdk",stripComponents=1),artifact(spark_path,spark,"archive",extractTo="spark",stripComponents=0),artifact(yarn_path,yarn,"yarnArchive",format="zip",jarRoot=True,jarCount=1),artifact(code_path,code,"file")]
runtime_prefix="s3://fixture/runs/test-run/runtime"
stage={"account":"001531385091","region":"us-east-2","bucket":"fixture","runId":"test-run","hdfsRoot":"/tmp/scholarchain-phase6/test-run","runtimePrefix":runtime_prefix}
stage_file=fixtures/"stage-manifest.json"; stage_file.write_text(json.dumps(stage),encoding="utf-8")
stage_tool=fixtures/"stage-tool.py"; stage_tool.write_text("#!/usr/bin/env python3\nfrom pathlib import Path\np=Path('/opt/scholarchain-phase6/evidence/staging-fixture.txt')\np.write_text('staging ran as hadoop\\n')\n",encoding="utf-8")
exporter=fixtures/"evidence-exporter.py"; exporter.write_text("#!/usr/bin/env python3\nfrom pathlib import Path\nPath('/opt/scholarchain-phase6/evidence/export-fixture.txt').write_text('export ran as hadoop\\n')\n",encoding="utf-8")
submit=fixtures/"submit-wrapper.sh"; submit.write_text("#!/usr/bin/env bash\nset -euo pipefail\ntest \"$PHASE6_EVENT_LOG_URI\" = hdfs:///events\ntest \"$PHASE6_YARN_ARCHIVE_URI\" = hdfs:///archive\n/opt/scholarchain-phase6/runtime/spark/bin/spark-submit --version >/dev/null\nprintf 'submission ran as hadoop\\n' > /opt/scholarchain-phase6/evidence/submission-fixture.txt\n",encoding="utf-8")
roles={}
for role,uri,file in (("stageManifest",runtime_prefix+"/stage-manifest.json",stage_file),("stageTool",runtime_prefix+"/stage-tool.py",stage_tool),("evidenceExporter",runtime_prefix+"/evidence-exporter.py",exporter),("submitWrapper",runtime_prefix+"/submit-wrapper.sh",submit)):
    roles[role]={"uri":uri,"versionId":"fixture-version","sha256":hashlib.sha256(file.read_bytes()).hexdigest()}
for name,data in (("bundle","fixture application bundle"),("config",'{"fixture":true}\n')):
    (fixtures/name).write_text(data,encoding="utf-8")
manifest={"sealedDeploymentManifest":True,"jdkRelease":"17.0.20.1+1","jdkSha256":artifacts[0]["sha256"],"customSparkArchiveSha256":artifacts[1]["sha256"],"yarnArchiveSha256":artifacts[2]["sha256"],"artifacts":artifacts,"account":"001531385091","region":"us-east-2","bucket":"fixture","runtimePrefix":runtime_prefix,"phase6OperationalPackage":roles,"bundleSha256":hashlib.sha256((fixtures/"bundle").read_bytes()).hexdigest(),"configSha256":hashlib.sha256((fixtures/"config").read_bytes()).hexdigest(),"javaModuleOptions":["--add-opens=java.base/java.lang=ALL-UNNAMED"]}
for key in ("inputManifestSha256","sourceManifestSha256","resolutionSha256","policySha256","buildManifestSha256","codeRootSha256"): manifest[key]="0"*64
manifest["codeRootSha256"]=artifacts[3]["sha256"]
manifest_file=scratch/"runtime-manifest.json"; manifest_file.write_text(json.dumps(manifest),encoding="utf-8"); shutil.copyfile(manifest_file,scratch/"good-manifest.json")
(scratch/"manifest.sha256").write_text(hashlib.sha256(manifest_file.read_bytes()).hexdigest(),encoding="ascii")
shutil.copyfile(manifest_file,fixtures/"manifest")
PY

# Run the pre-fix six-argument script against root-owned /opt; only its first setup line differs.
sed 's#sudo -n install -d -o hadoop -g hadoop -m 0755 "$root" "$runtime" "$root/bin" "$root/evidence"#mkdir -p "$root" "$runtime" "$root/bin" "$root/evidence"#' "$script" > "$scratch/bootstrap-before.sh"
chmod 0755 "$scratch/bootstrap-before.sh"
if runuser -u hadoop -- /bin/bash "$scratch/bootstrap-before.sh" "$(cat "$scratch/manifest.sha256")" s3://fixture/manifest s3://fixture/bundle s3://fixture/config hdfs:///events hdfs:///archive >"$scratch/before.log" 2>&1; then echo 'FAIL: pre-fix bootstrap unexpectedly succeeded' >&2; exit 1; fi
test ! -e "$root"
echo 'PASS: pre-fix actual six-argument bootstrap is denied creating /opt paths as hadoop'

mkdir -p "$scratch/mockbin"
cat > "$scratch/mockbin/sudo" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" > "$BOOTSTRAP_REQUEST_FIFO"
IFS= read -r reply < "$BOOTSTRAP_REPLY_FIFO"
test "$reply" = ok
SH
cat > "$scratch/mockbin/aws" <<'PY'
#!/usr/bin/env python3
import json, os, pathlib, shutil, sys
args=sys.argv[1:]
if args[:2]==["sts","get-caller-identity"]: print(json.dumps({"Account":"001531385091"})); raise SystemExit(0)
if args[:2]!=["s3api","get-object"]: raise SystemExit("unexpected mocked AWS request")
key=args[args.index("--key")+1]
shutil.copyfile(pathlib.Path(os.environ["BOOTSTRAP_FIXTURE_DIR"])/pathlib.PurePosixPath(key).name,args[-1])
print("{}")
PY
chmod 0755 "$scratch/mockbin/sudo" "$scratch/mockbin/aws"
run_bootstrap() {
  local label="$1" request="$scratch/$1.request.fifo" reply="$scratch/$1.reply.fifo" output="$scratch/$1.log" status
  mkfifo "$request" "$reply"
  chmod 0666 "$request" "$reply"
  (
    mapfile -t argv < "$request"
    expected=(-n install -d -o hadoop -g hadoop -m 0755 "$root" "$root/runtime" "$root/bin" "$root/evidence")
    test "${#argv[@]}" -eq "${#expected[@]}"
    for i in "${!expected[@]}"; do test "${argv[$i]}" = "${expected[$i]}"; done
    install "${argv[@]:1}"
    printf 'ok\n' > "$reply"
  ) &
  local broker_pid=$!
  set +e
  runuser -u hadoop -- env PATH="$scratch/mockbin:$PATH" BOOTSTRAP_FIXTURE_DIR="$scratch/objects" BOOTSTRAP_REQUEST_FIFO="$request" BOOTSTRAP_REPLY_FIFO="$reply" /bin/bash "$script" "$(cat "$scratch/manifest.sha256")" s3://fixture/manifest s3://fixture/bundle s3://fixture/config hdfs:///events hdfs:///archive >"$output" 2>&1
  status=$?
  set -e
  wait "$broker_pid"
  return "$status"
}

# Present but wrong-hash JDK bytes must fail at the checksum verifier before extraction.
python3 - "$scratch/runtime-manifest.json" "$scratch/objects/manifest" <<'PY'
import json, pathlib, sys
p=pathlib.Path(sys.argv[1]); data=json.loads(p.read_text()); data["artifacts"][0]["sha256"]="0"*64; data["jdkSha256"]="0"*64
p.write_text(json.dumps(data),encoding="utf-8"); pathlib.Path(sys.argv[2]).write_text(json.dumps(data),encoding="utf-8")
PY
sha256sum "$scratch/runtime-manifest.json" | awk '{print $1}' > "$scratch/manifest.sha256"
if run_bootstrap hash; then echo 'FAIL: present artifact with a wrong hash unexpectedly passed' >&2; exit 1; else status=$?; fi
grep -Fq 'runtime hash mismatch:' "$scratch/hash.log"
test -s "$root/runtime/target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz"
test ! -e "$root/runtime/jdk/bin/java"
echo 'PASS: actual bootstrap rejects present but tampered runtime bytes before extraction'

cp "$scratch/good-manifest.json" "$scratch/runtime-manifest.json"
cp "$scratch/good-manifest.json" "$scratch/objects/manifest"
sha256sum "$scratch/runtime-manifest.json" | awk '{print $1}' > "$scratch/manifest.sha256"
if run_bootstrap complete; then :; else status=$?; cat "$scratch/complete.log" >&2; exit "$status"; fi
for path in "$root" "$root/runtime" "$root/bin" "$root/evidence"; do test "$(stat -c '%U:%G:%a' "$path")" = 'hadoop:hadoop:755'; done
test -x "$root/runtime/jdk/bin/java" && test -x "$root/runtime/spark/bin/spark-submit"
test -x "$root/bin/stage_hdfs_bundle.py" && test -x "$root/bin/export_hdfs_evidence.py" && test -x "$root/bin/submit_yarn_smoke_with_evidence.sh"
runuser -u hadoop -- bash -euc 'source "$1/runtime-env.sh"; source "$1/ohio-operational-env.sh"; "$1/bin/stage_hdfs_bundle.py"; "$1/bin/export_hdfs_evidence.py"; "$1/bin/submit-yarn-smoke.sh"; test -s "$1/evidence/bootstrap-input-sha256.txt"; test -s "$1/evidence/staging-fixture.txt"; test -s "$1/evidence/export-fixture.txt"; test -s "$1/evidence/submission-fixture.txt"' _ "$root"
echo 'PASS: repaired six-argument bootstrap completed with exact pinned code-root bytes and local controlled AWS/runtime fixtures'
echo 'PASS: unprivileged extraction, executables, environment, evidence, staging, exporter, and submission fixtures all work as hadoop'
echo 'LIMITATION: sudo behavior is tested through a root broker that accepts only the exact requested install -d command; it is not a validation of EMR sudo policy or live Hadoop/HDFS/YARN/AWS behavior'

bad="$scratch/bad.sha256"
printf '%064d  %s\n' 0 "$scratch/missing" > "$bad"
if sha256sum -c "$bad" >/dev/null 2>&1; then echo 'FAIL: bad hash passed' >&2; exit 1; fi
echo 'PASS: SHA-256 verification propagates a bad input failure'
echo 'LIMITATION: sudo behavior is tested through a root broker that accepts only the exact requested install -d command; it is not a validation of EMR sudo policy or live Hadoop/HDFS/YARN/AWS behavior'