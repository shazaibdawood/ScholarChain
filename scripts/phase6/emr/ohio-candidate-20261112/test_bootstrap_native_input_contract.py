"""Offline tests for the optional Phase6 native input contract."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile
import io

HERE = Path(__file__).resolve().parent
BOOTSTRAP = HERE / "bootstrap_publication_complete.sh"
CODE_ROOT_SHA = "fd369b68ae0073e1250d0a484e0d5f8c4127b026483b243e0e9651f669b4066d"
CODE_TREE_SHA = "395f6bfb0e93c8d7e70e201ef10a5da821613269009b4d441aee443dc7d4b6a8"
APP_COMMIT = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
CANDIDATE_SHA = "49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d"
CODE_ROOT = os.environ.get("PHASE6_QUALIFIED_CODE_ROOT_ZIP")
GIT_BASH = os.environ.get("PHASE6_TEST_GIT_BASH")


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def extract_final_hash_validator(source: str) -> str:
    start = 'python3 - "$root/runtime-manifest.json" "$root/phase6-bundle.jar" "$root/phase6-config.json" <<\'PY\'\n'
    left = source.index(start) + len(start)
    right = source.index("\nPY\n", left)
    return source[left:right]


class NativeManifestValidatorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = BOOTSTRAP.read_text(encoding="utf-8")
        cls.validator = extract_final_hash_validator(cls.source)

    def native_inputs(self):
        bundle, config = b"synthetic-bundle", {
            "selectedQueries": [], "sourceHash": "unavailable", "resolutionHash": "unavailable",
            "policyHash": "a" * 64, "codeHash": CODE_TREE_SHA, "buildHash": "b" * 64}
        config_raw = json.dumps(config, sort_keys=True).encode()
        manifest = {"phase6ExecutionContract": "scholarchain.phase6-stage-submit-export.v10",
            "bundleSha256": sha(bundle), "configSha256": sha(config_raw),
            "inputManifestSha256": "c" * 64, "policySha256": "a" * 64,
            "codeRootSha256": CODE_ROOT_SHA, "codeSourceTreeSha256": CODE_TREE_SHA,
            "buildFileSha256": "b" * 64, "applicationSourceCommit": APP_COMMIT,
            "candidateSha256": CANDIDATE_SHA,
            "runtimeDerivedHashes": ["sourceHash", "resolutionHash"]}
        return manifest, bundle, config_raw

    def run_embedded_validator(self, manifest, bundle, config):
        with tempfile.TemporaryDirectory(prefix="native-bootstrap-validator-") as temp_text:
            temp = Path(temp_text)
            manifest_path, bundle_path, config_path = temp / "manifest.json", temp / "bundle.jar", temp / "config.json"
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            bundle_path.write_bytes(bundle); config_path.write_bytes(config)
            validator = temp / "validator.py"; validator.write_text(self.validator, encoding="utf-8")
            return subprocess.run([__import__("sys").executable, str(validator), str(manifest_path),
                str(bundle_path), str(config_path)], capture_output=True, text=True, timeout=10)

    def legacy_inputs(self):
        bundle, config = b"legacy-bundle", b'{"legacy":true}\n'
        manifest = {"bundleSha256": sha(bundle), "configSha256": sha(config),
            "inputManifestSha256": "1" * 64, "sourceManifestSha256": "2" * 64,
            "resolutionSha256": "3" * 64, "policySha256": "4" * 64,
            "buildManifestSha256": "5" * 64, "codeRootSha256": "6" * 64}
        return manifest, bundle, config

    def test_legacy_absent_marker_keeps_original_eight_hash_contract(self):
        result = self.run_embedded_validator(*self.legacy_inputs())
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_native_closed_hash_contract_accepts_matching_config(self):
        result = self.run_embedded_validator(*self.native_inputs())
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_unknown_marker_does_not_fall_back_to_legacy(self):
        manifest, bundle, config = self.native_inputs(); manifest["phase6ExecutionContract"] = "unknown"
        result = self.run_embedded_validator(manifest, bundle, config)
        self.assertNotEqual(result.returncode, 0); self.assertIn("unsupported phase6ExecutionContract", result.stderr)

    def test_native_rejects_legacy_alias_even_when_null(self):
        for key in ("resolutionSha256", "sourceManifestSha256", "buildManifestSha256"):
            manifest, bundle, config = self.native_inputs(); manifest[key] = None
            result = self.run_embedded_validator(manifest, bundle, config)
            self.assertNotEqual(result.returncode, 0, key)
            self.assertIn("forbidden legacy hash labels", result.stderr, key)

    def test_native_requires_every_known_hash(self):
        for key in ("bundleSha256", "configSha256", "inputManifestSha256", "policySha256",
                    "codeRootSha256", "codeSourceTreeSha256", "buildFileSha256"):
            manifest, bundle, config = self.native_inputs(); manifest.pop(key)
            result = self.run_embedded_validator(manifest, bundle, config)
            self.assertNotEqual(result.returncode, 0, key)

    def test_native_requires_fixed_qualified_source_tree_pin(self):
        manifest, bundle, config = self.native_inputs(); manifest["codeSourceTreeSha256"] = "d" * 64
        result = self.run_embedded_validator(manifest, bundle, config)
        self.assertNotEqual(result.returncode, 0); self.assertIn("qualified source tree", result.stderr)

    def test_native_rejects_derived_hash_list_drift(self):
        manifest, bundle, config = self.native_inputs(); manifest["runtimeDerivedHashes"] = ["sourceHash"]
        result = self.run_embedded_validator(manifest, bundle, config)
        self.assertNotEqual(result.returncode, 0); self.assertIn("runtime-derived hash list", result.stderr)

    def test_native_config_must_keep_runtime_derived_hashes_unavailable(self):
        manifest, bundle, config = self.native_inputs()
        altered = json.dumps({"selectedQueries": [], "sourceHash": "0" * 64,
            "resolutionHash": "unavailable", "policyHash": "a" * 64,
            "codeHash": CODE_TREE_SHA, "buildHash": "b" * 64}, sort_keys=True).encode()
        manifest["configSha256"] = sha(altered)
        result = self.run_embedded_validator(manifest, bundle, altered)
        self.assertNotEqual(result.returncode, 0); self.assertIn("sourceHash must be runtime-derived", result.stderr)

    def test_native_config_queries_must_be_empty(self):
        manifest, bundle, _ = self.native_inputs()
        altered = json.dumps({"selectedQueries": [{"query": "not-approved"}],
            "sourceHash": "unavailable", "resolutionHash": "unavailable",
            "policyHash": "a" * 64, "codeHash": CODE_TREE_SHA, "buildHash": "b" * 64}, sort_keys=True).encode()
        manifest["configSha256"] = sha(altered)
        result = self.run_embedded_validator(manifest, bundle, altered)
        self.assertNotEqual(result.returncode, 0); self.assertIn("selectedQueries must be empty", result.stderr)

    @unittest.skipUnless(GIT_BASH and CODE_ROOT, "set PHASE6_TEST_GIT_BASH and PHASE6_QUALIFIED_CODE_ROOT_ZIP for whole-entrypoint tests")
    def test_public_bash_entry_native_profile_completes_with_local_fake_aws(self):
        result = self.run_public_entry(native=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    @unittest.skipUnless(GIT_BASH and CODE_ROOT, "set PHASE6_TEST_GIT_BASH and PHASE6_QUALIFIED_CODE_ROOT_ZIP for whole-entrypoint tests")
    def test_public_bash_entry_legacy_profile_remains_accepted(self):
        result = self.run_public_entry(native=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def run_public_entry(self, *, native: bool):
        bash = Path(GIT_BASH)
        cygpath = bash.parent.parent / "usr" / "bin" / "cygpath.exe"
        def posix(path):
            return subprocess.check_output([str(cygpath), "-u", str(path)], text=True).strip()
        with tempfile.TemporaryDirectory(prefix="native-bootstrap-public-") as temp_text:
            work = Path(temp_text); payload = work / "payload"; payload.mkdir()
            shims = work / "shims"; shims.mkdir()
            bundle = b"public-entry-synthetic-bundle"
            policy_sha, build_sha = "a" * 64, "b" * 64
            config_doc = {"selectedQueries": [], "sourceHash": "unavailable", "resolutionHash": "unavailable",
                "policyHash": policy_sha, "codeHash": CODE_TREE_SHA, "buildHash": build_sha}
            config_raw = json.dumps(config_doc, sort_keys=True).encode()
            code_root = Path(CODE_ROOT).read_bytes()
            self.assertEqual(sha(code_root), CODE_ROOT_SHA, "qualified code-root fixture bytes differ from the fixed pin")
            payloads = {"manifest": b"", "bundle": bundle, "config": config_raw,
                "jdk": b"synthetic-jdk-archive", "spark": b"synthetic-spark-archive",
                "code": code_root, "stage": b'{"schemaVersion":1}\n',
                "stageTool": b"# fake stage tool\n", "exporter": b"# fake exporter\n", "wrapper": b"#!/usr/bin/env bash\nexit 0\n"}
            yarn_out = io.BytesIO()
            with zipfile.ZipFile(yarn_out, "w", zipfile.ZIP_DEFLATED) as zf:
                zf.writestr("one.jar", b"synthetic-yarn-jar")
            payloads["yarn"] = yarn_out.getvalue()
            bucket = "synthetic-phase6-bucket"
            prefix = f"s3://{bucket}/runtime/test-run"
            paths = {
                "jdk": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz",
                "spark": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz",
                "yarn": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip",
                "code": "experiments/phase6/ohio-candidate-20261112/runtime-code-root.zip"}
            artifacts = []
            for role, kind in (("jdk", "archive"), ("spark", "archive"), ("yarn", "yarnArchive"), ("code", "file")):
                artifact_name = {"jdk":"jdk.tgz", "spark":"spark.tgz", "yarn":"yarn.zip", "code":"code-root.zip"}[role]
                row = {"path": paths[role], "uri": f"s3://{bucket}/runtime/assets/{artifact_name}",
                    "versionId": "synthetic-v1", "sha256": sha(payloads[role]), "bytes": len(payloads[role]), "kind": kind}
                if role == "jdk": row.update({"extractTo":"jdk","stripComponents":0})
                elif role == "spark": row.update({"extractTo":"spark","stripComponents":0})
                elif role == "yarn": row.update({"format":"zip","jarRoot":True,"jarCount":1})
                artifacts.append(row)
            manifest = {"sealedDeploymentManifest":True,"jdkRelease":"17.0.20.1+1","artifacts":artifacts,
                "jdkSha256":artifacts[0]["sha256"],"customSparkArchiveSha256":artifacts[1]["sha256"],
                "yarnArchiveSha256":artifacts[2]["sha256"],"account":"001531385091","region":"us-east-2",
                "bucket":bucket,"runtimePrefix":prefix,"runId":"run-synthetic-native-contract",
                "hdfsRoot":"hdfs:///scholarchain/phase6/run-synthetic-native-contract",
                "javaModuleOptions":["--add-opens=java.base/java.lang=ALL-UNNAMED"],
                "phase6OperationalPackage":{}}
            package={}
            for role, key, pkey in (("stageManifest","phase6-stage-manifest.json","stage"),
                ("stageTool","stage_hdfs_bundle.py","stageTool"),("evidenceExporter","export_hdfs_evidence.py","exporter"),
                ("submitWrapper","submit_yarn_smoke_with_evidence.sh","wrapper")):
                package[role]={"uri":f"{prefix}/{key}","versionId":"pkg-v1","sha256":sha(payloads[pkey])}
            manifest["phase6OperationalPackage"]=package
            if native:
                manifest.update({"phase6ExecutionContract":"scholarchain.phase6-stage-submit-export.v10",
                    "bundleSha256":sha(bundle),"configSha256":sha(config_raw),"inputManifestSha256":"c"*64,
                    "policySha256":policy_sha,"codeRootSha256":CODE_ROOT_SHA,"codeSourceTreeSha256":CODE_TREE_SHA,
                    "buildFileSha256":build_sha,"applicationSourceCommit":APP_COMMIT,"candidateSha256":CANDIDATE_SHA,
                    "runtimeDerivedHashes":["sourceHash","resolutionHash"]})
            else:
                manifest.update({"bundleSha256":sha(bundle),"configSha256":sha(config_raw),"inputManifestSha256":"1"*64,
                    "sourceManifestSha256":"2"*64,"resolutionSha256":"3"*64,"policySha256":"4"*64,
                    "buildManifestSha256":"5"*64,"codeRootSha256":"6"*64})
            stage_manifest={"account":manifest["account"],"region":manifest["region"],"bucket":bucket,
                "runtimePrefix":prefix,"runId":manifest["runId"],"hdfsRoot":manifest["hdfsRoot"]}
            payloads["stage"] = json.dumps(stage_manifest).encode()
            package["stageManifest"]["sha256"] = sha(payloads["stage"])
            payloads["manifest"]=json.dumps(manifest,sort_keys=True).encode()
            (payload / "runtime-manifest.json").write_bytes(payloads["manifest"])
            (payload / "phase6-stage-manifest.json").write_bytes(json.dumps(stage_manifest).encode())
            for role,name in (("bundle","bundle.jar"),("config","phase6-config.json"),("jdk","jdk.tgz"),
                ("spark","spark.tgz"),("yarn","yarn.zip"),("code","code-root.zip"),
                ("stageTool","stage_hdfs_bundle.py"),("exporter","evidence-exporter.py"),("wrapper","submit-wrapper.sh")):
                (payload/name).write_bytes(payloads[role])
            script_text=self.source.replace("root=/opt/scholarchain-phase6",f"root={posix(work / 'installed')}",1)
            self.assertNotEqual(script_text,self.source)
            script=work/"bootstrap-test.sh"; script.write_text(script_text,encoding="utf-8")
            shims.joinpath("sudo").write_text("#!/usr/bin/env bash\nshift\nfor p in \"$@\"; do case \"$p\" in -*|install|hadoop) ;; *) mkdir -p \"$p\";; esac; done\n",encoding="utf-8")
            shims.joinpath("aws").write_text("""#!/usr/bin/env bash
set -euo pipefail
if [[ "$1 $2" == "sts get-caller-identity" ]]; then echo '{"Account":"001531385091"}'; exit 0; fi
if [[ "$1 $2" == "s3api get-object" ]]; then
  key=""; for ((i=1;i<=$#;i++)); do if [[ "${!i}" == "--key" ]]; then j=$((i+1)); key="${!j}"; fi; done
  target="${!#}"
  case "$key" in
    */runtime-manifest.json|*/run-manifest.json) source="$PHASE6_TEST_PAYLOAD/runtime-manifest.json" ;;
    */bundle.jar) source="$PHASE6_TEST_PAYLOAD/bundle.jar" ;;
    */phase6-config.json) source="$PHASE6_TEST_PAYLOAD/phase6-config.json" ;;
    */jdk.tgz) source="$PHASE6_TEST_PAYLOAD/jdk.tgz" ;;
    */spark.tgz) source="$PHASE6_TEST_PAYLOAD/spark.tgz" ;;
    */yarn.zip) source="$PHASE6_TEST_PAYLOAD/yarn.zip" ;;
    */code-root.zip) source="$PHASE6_TEST_PAYLOAD/code-root.zip" ;;
    */phase6-stage-manifest.json) source="$PHASE6_TEST_PAYLOAD/phase6-stage-manifest.json" ;;
    */stage_hdfs_bundle.py) source="$PHASE6_TEST_PAYLOAD/stage_hdfs_bundle.py" ;;
    */export_hdfs_evidence.py) source="$PHASE6_TEST_PAYLOAD/evidence-exporter.py" ;;
    */submit_yarn_smoke_with_evidence.sh) source="$PHASE6_TEST_PAYLOAD/submit-wrapper.sh" ;;
    *) echo "unmapped fake S3 key: $key" >&2; exit 90 ;;
  esac
  cp "$source" "$target"; echo '{}'; exit 0
fi
echo 'unexpected fake AWS call' >&2; exit 91
""",encoding="utf-8")
            shims.joinpath("sitecustomize.py").write_text("""import os, pathlib, shutil, subprocess
_real_run = subprocess.run
def _offline_run(args, *pos, **kw):
    if args and args[0] == "aws":
        key = args[args.index("--key") + 1]
        name = key.rsplit("/", 1)[-1]
        roles = {"jdk.tgz":"jdk.tgz", "spark.tgz":"spark.tgz", "yarn.zip":"yarn.zip", "code-root.zip":"code-root.zip"}
        if name not in roles:
            raise AssertionError("unmapped Python AWS call: " + key)
        shutil.copyfile(pathlib.Path(os.environ["PHASE6_TEST_PAYLOAD_WIN"]) / roles[name], args[-1])
        return subprocess.CompletedProcess(args, 0)
    if args and args[0] == "tar":
        dest = pathlib.Path(args[args.index("-C") + 1])
        if dest.name == "jdk":
            target = dest / "bin" / "java"; target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("#!/usr/bin/env bash\\necho 'openjdk version \\\"17.0.20.1\\\"' >&2\\n", encoding="utf-8")
        elif dest.name == "spark":
            target = dest / "bin" / "spark-submit"; target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text('#!/usr/bin/env bash\\nexit 0\\n', encoding="utf-8")
        else:
            raise AssertionError("unexpected tar extraction target: " + str(dest))
        return subprocess.CompletedProcess(args, 0)
    return _real_run(args, *pos, **kw)
subprocess.run = _offline_run
""",encoding="utf-8")
            shims.joinpath("python3").write_text(f"#!/usr/bin/env bash\nexec \"{posix(Path(__import__('sys').executable))}\" \"$@\"\n",encoding="utf-8")
            shims.joinpath("tar").write_text("""#!/usr/bin/env bash
set -euo pipefail
dest=""; for ((i=1;i<=$#;i++)); do if [[ "${!i}" == "-C" ]]; then j=$((i+1)); dest="${!j}"; fi; done
case "$dest" in
  */jdk) mkdir -p "$dest/bin"; printf '#!/usr/bin/env bash\\necho \'openjdk version "17.0.20.1"\' >&2\\n' > "$dest/bin/java"; chmod +x "$dest/bin/java" ;;
  */spark) mkdir -p "$dest/bin"; printf '#!/usr/bin/env bash\\nexit 0\\n' > "$dest/bin/spark-submit"; chmod +x "$dest/bin/spark-submit" ;;
  *) echo "unexpected synthetic tar destination $dest" >&2; exit 92 ;;
esac
""",encoding="utf-8")
            for name in ("sudo","aws","python3","tar"):
                os.chmod(shims/name,0o755)
            argv=[str(bash),str(script),sha(payloads["manifest"]),f"s3://{bucket}/runtime/test/run-manifest.json",
                f"s3://{bucket}/runtime/test/bundle.jar",f"s3://{bucket}/runtime/test/phase6-config.json",
                "s3://synthetic-logs/events/run/eventlog", "hdfs:///tmp/synthetic-yarn.zip"]
            env=os.environ.copy(); env.update({"PATH":posix(shims)+":/usr/bin:/bin",
                "PHASE6_TEST_PAYLOAD":posix(payload),"PHASE6_TEST_PAYLOAD_WIN":str(payload),
                "PYTHONPATH":str(shims),"PYTHONNOUSERSITE":"1"})
            completed=subprocess.run(argv,capture_output=True,text=True,env=env,timeout=60,check=False)
            completed.work_root=work/"installed"
            return completed


if __name__ == "__main__":
    unittest.main(verbosity=2)
