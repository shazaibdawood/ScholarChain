import hashlib
import importlib.util
import atexit
import gzip
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
MAINTAINED_EMR = REPO_ROOT / "scripts" / "phase6" / "emr"
PRIVATE_LAYOUT = Path(tempfile.mkdtemp(prefix="phase6-maintained-test-bin-"))
atexit.register(shutil.rmtree, PRIVATE_LAYOUT, ignore_errors=True)
for _name in ("phase6_stage_submit_export.py", "phase6_step_bootstrap.py"):
    shutil.copyfile(MAINTAINED_EMR / _name, PRIVATE_LAYOUT / _name)
shutil.copyfile(MAINTAINED_EMR / "phase6_pair_selector.py",
                PRIVATE_LAYOUT / "phase6_pair_selector_pinned.py")
HERE = PRIVATE_LAYOUT
spec = importlib.util.spec_from_file_location("phase6_helper", HERE / "phase6_stage_submit_export.py")
helper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helper)
bootstrap_spec = importlib.util.spec_from_file_location("phase6_step_bootstrap", HERE / "phase6_step_bootstrap.py")
bootstrap = importlib.util.module_from_spec(bootstrap_spec)
bootstrap_spec.loader.exec_module(bootstrap)


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode()


def fake_find_entries(data, root):
    base = root.rstrip("/")
    nodes = {base}
    for file_path in data:
        if file_path == base or file_path.startswith(base + "/"):
            current = file_path
            nodes.add(current)
            while current != base:
                current = current.rsplit("/", 1)[0]
                nodes.add(current)
    return sorted(nodes)


class FakeRunner:
    def __init__(self, data, downloads):
        self.data = data
        self.downloads = downloads
        self.commands = []

    def capture(self, argv, *, timeout, effect, max_bytes=65536):
        self.commands.append((effect, argv))
        if "-find" in argv:
            root = argv[3]
            if argv != ["hdfs", "dfs", "-find", root, "-print"]:
                raise AssertionError(f"unsupported Hadoop find expression: {argv}")
            paths = fake_find_entries(self.data, root)
            return ("\n".join(paths) + ("\n" if paths else "")).encode()
        if "-stat" in argv:
            path = argv[-1]
            if argv[3] == "%F":
                if path in self.data:
                    return b"regular file\n"
                if any(item.startswith(path.rstrip("/") + "/") for item in self.data):
                    return b"directory\n"
                raise helper.RequestError("fake HDFS stat target missing")
            if argv[3] == "%b":
                return str(len(self.data[path])).encode()
        raise AssertionError(f"unexpected fake capture effect: {effect}")

    def run(self, argv, *, timeout, effect):
        self.commands.append((effect, argv))
        if len(argv) >= 5 and argv[0:3] == ["hdfs", "dfs", "-get"]:
            Path(argv[4]).write_bytes(self.data[argv[3]])
            return b""
        raise AssertionError(f"unexpected fake run effect: {effect}")

    def download(self, ref, effect, max_bytes):
        raw = self.downloads[ref["uri"]]
        if len(raw) > max_bytes:
            raise helper.RequestError("fake download bound")
        return raw

    def download_to_path(self, ref, dest, effect, max_bytes):
        if dest.exists():
            raise helper.RequestError("fake destination already exists")
        raw = self.download(ref, effect, max_bytes)
        if len(raw) != ref["bytes"] or hashlib.sha256(raw).hexdigest() != ref["sha256"]:
            raise helper.RequestError("fake exact-version mismatch")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)


class FakeExecutionRunner:
    """Synthetic transport boundary for execute_request control-flow tests."""
    def __init__(self, hdfs, objects, manifests, *, fail_spark=False):
        self.hdfs = hdfs
        self.objects = objects
        self.manifests = manifests
        self.events = []
        self.uploads = {}
        self.upload_count = 0
        self.fail_spark = fail_spark
        self.spark_argv = None

    def capture(self, argv, *, timeout, effect, max_bytes=65536):
        self.events.append(effect)
        if "-find" in argv:
            root = argv[3]
            if argv != ["hdfs", "dfs", "-find", root, "-print"]:
                raise AssertionError(f"unsupported Hadoop find expression: {argv}")
            found = fake_find_entries(self.hdfs, root)
            return ("\n".join(found) + ("\n" if found else "")).encode()
        if "-stat" in argv:
            path = argv[-1]
            if argv[3] == "%F":
                if path in self.hdfs:
                    return b"regular file\n"
                if any(item.startswith(path.rstrip("/") + "/") for item in self.hdfs):
                    return b"directory\n"
                raise helper.RequestError("synthetic HDFS stat target missing")
            if argv[3] == "%b":
                value = self.hdfs[path]
                return str(value.stat().st_size if isinstance(value, Path) else len(value)).encode()
        raise AssertionError(f"unexpected fake capture: {argv}")

    def run(self, argv, *, timeout, effect):
        self.events.append(effect)
        if argv and str(argv[0]).replace("\\", "/").endswith("/runtime/jdk/bin/java"):
            self.resolver_argv = list(argv)
            if getattr(self, "fail_resolver", False):
                raise helper.RequestError("synthetic Phase5 resolver failure")
            input_dir = Path(argv[argv.index("--input") + 1])
            for kind in helper.RESOLVER_INPUT_KINDS:
                if not (input_dir / "schema_version=1" / f"kind={kind}").is_dir():
                    raise helper.RequestError("synthetic resolver input relation missing")
            output = Path(argv[argv.index("--output") + 1])
            run_id = argv[argv.index("--run-id") + 1]
            raw = canonical({"accepted": [], "rejected": [], "unresolved": [], "conflicts": [],
                "humanQueue": [], "duplicateOccurrences": 0, "retainedCandidates": [],
                "policyVersion": "synthetic-test-policy", "runId": run_id,
                "originalCandidates": [], "candidateAliases": {}, "auditTrace": []})
            if not getattr(self, "resolver_no_output", False):
                if getattr(self, "resolver_oversize", False):
                    raw = b" " * (helper.RESOLVER_MAX_OUTPUT_BYTES + 1)
                output.write_bytes(raw)
            return (f"PHASE5_RESOLUTION_COMPLETE runId={run_id} records=1 inputBytes=1 "
                    f"outputBytes={len(raw)} sha256={hashlib.sha256(raw).hexdigest()}").encode()
        if argv[:3] == ["hdfs", "dfs", "-get"]:
            source, target = argv[3], Path(argv[4])
            if source not in self.hdfs:
                raise helper.RequestError("synthetic HDFS object missing")
            body = self.hdfs[source]
            if isinstance(body, Path):
                shutil.copyfile(body, target)
            else:
                target.write_bytes(body)
            return b""
        if argv[:3] == ["hdfs", "dfs", "-put"]:
            local, target = Path(argv[3]), argv[4]
            if target in self.hdfs:
                raise helper.RequestError("synthetic HDFS destination already exists")
            self.hdfs[target] = local.read_bytes()
            return b""
        if argv[:4] == ["hdfs", "dfs", "-mkdir", "-p"]:
            return b""
        if "stage_hdfs_bundle.py" in argv[1]:
            manifest_path = Path(argv[argv.index("--manifest") + 1])
            receipt_path = Path(argv[argv.index("--receipt") + 1])
            manifest = json.loads(manifest_path.read_bytes())
            rows = []
            for row in manifest["objects"]:
                self.hdfs[row["destination"]] = self.objects[row["uri"]]
                rows.append({**row, "s3ToLocal": "PASS", "hdfsReadback": "PASS"})
            receipt_path.write_bytes(canonical({"mode": "hdfs-stage-complete", "runId": manifest["runId"],
                                                "account": manifest["account"], "region": manifest["region"], "objects": rows}))
            return b""
        if argv and argv[0] == "spark-submit":
            self.spark_argv = list(argv)
            if self.fail_spark:
                root = f"hdfs:///scholarchain/phase6/{self.manifests['run_id']}"
                self.hdfs[root + "/events/failure-event.log"] = b"synthetic failure event"
                self.events.append("spark_failed")
                raise helper.RequestError("synthetic spark failure")
            for relation in helper.NATIVE_RELATIONS:
                self.hdfs[f"hdfs:///scholarchain/phase6/{self.manifests['run_id']}/output/{relation}/part-00000.json"] = b"{}\n"
            root = f"hdfs:///scholarchain/phase6/{self.manifests['run_id']}"
            self.hdfs[root + "/output/manifests/run.json"] = b"{}\n"
            self.hdfs[root + "/output/manifests/native-execution.json"] = b"{}\n"
            self.hdfs[root + "/checkpoints/checkpoint.bin"] = b"checkpoint"
            self.hdfs[root + "/events/eventlog.bin"] = b"eventlog"
            return b"synthetic spark submission success"
        raise AssertionError(f"unexpected fake command {argv}")

    def download(self, ref, effect, max_bytes):
        self.events.append(effect)
        raw = self.objects[ref["uri"]]
        size = raw.stat().st_size if isinstance(raw, Path) else len(raw)
        if size > max_bytes:
            raise helper.RequestError("synthetic S3 object exceeds limit")
        return raw.read_bytes() if isinstance(raw, Path) else raw

    def download_to_path(self, ref, dest, effect, max_bytes):
        self.events.append(effect)
        raw = self.objects[ref["uri"]]
        size = raw.stat().st_size if isinstance(raw, Path) else len(raw)
        if size > max_bytes:
            raise helper.RequestError("synthetic S3 object exceeds limit")
        dest.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(raw, Path):
            shutil.copyfile(raw, dest)
        else:
            dest.write_bytes(raw)
        if isinstance(raw, Path) and (dest.stat().st_size != ref["bytes"] or helper.sha256_file(dest) != ref["sha256"]):
            raise helper.RequestError("synthetic exact-version object mismatch")

    def assert_absent_hdfs(self, uri):
        self.events.append("assert_absent")
        if any(path == uri or path.startswith(uri.rstrip("/") + "/") for path in self.hdfs):
            raise helper.RequestError("synthetic destination is not absent")

    def put_file(self, bucket, key, source, effect):
        self.events.append(effect)
        self.upload_count += 1
        version = f"fake-version-{self.upload_count}"
        self.uploads[(bucket, key, version)] = Path(source).read_bytes()
        return version

    def get_version_to_path(self, bucket, key, version_id, dest, limit, effect):
        self.events.append(effect)
        raw = self.uploads[(bucket, key, version_id)]
        if len(raw) > limit:
            raise helper.RequestError("synthetic export exceeds limit")
        Path(dest).write_bytes(raw)


class Phase6SourceBoundTests(unittest.TestCase):
    def test_cold_private_layout_uses_maintained_repo_sources(self):
        self.assertEqual(Path(helper.__file__).resolve().parent, PRIVATE_LAYOUT.resolve())
        self.assertEqual(Path(bootstrap.__file__).resolve().parent, PRIVATE_LAYOUT.resolve())
        for name in ("phase6_stage_submit_export.py", "phase6_step_bootstrap.py"):
            self.assertEqual((PRIVATE_LAYOUT / name).read_bytes(), (MAINTAINED_EMR / name).read_bytes())
        selector = (PRIVATE_LAYOUT / "phase6_pair_selector_pinned.py").read_bytes()
        self.assertEqual(selector, (MAINTAINED_EMR / "phase6_pair_selector.py").read_bytes())
        self.assertEqual(hashlib.sha256(selector).hexdigest(), helper.SELECTOR_SOURCE_SHA256)

    def setUp(self):
        self.run_id = "run-12345678-1234-4234-8234-123456789abc"
        cfg = {"runId": self.run_id, "windows": [{"label": "10K", "startYear": 2000, "endYear": 2024}], "selectedQueries": []}
        cfg_raw = canonical(cfg)
        binding = {"schema": "scholarchain.native-execution-binding.v1", "runId": self.run_id, "configSha256": hashlib.sha256(cfg_raw).hexdigest()}
        binding_raw = canonical(binding)
        self.config_ref = {"uri": "s3://scholarchain-course-artifacts-001531385091/artifacts/config.json", "versionId": "cfg-v1", "sha256": hashlib.sha256(cfg_raw).hexdigest(), "bytes": len(cfg_raw)}
        self.binding_ref = {"uri": "s3://scholarchain-course-artifacts-001531385091/artifacts/binding.json", "versionId": "bind-v1", "sha256": hashlib.sha256(binding_raw).hexdigest(), "bytes": len(binding_raw)}
        self.config_raw, self.binding_raw = cfg_raw, binding_raw
        self.authors = [
            {"mentionId": "m-a", "workId": "w-1", "provenance": {"runId": self.run_id, "sourceRecordId": "auth-a"}},
            {"mentionId": "m-b", "workId": "w-1", "provenance": {"runId": self.run_id, "sourceRecordId": "auth-b"}},
        ]
        self.works = [{"workId": "w-1", "year": 2020, "provenance": {"runId": self.run_id, "sourceRecordId": "work-1"}}]
        self.pairs = [{"mentionA": "m-a", "mentionB": "m-b", "workId": "w-1", "year": 2020, "provenance": {"runId": self.run_id, "sourceRecordId": "pair-1"}}]
        self.resolution = {"accepted": []}
        phase4 = f"hdfs:///phase4/{self.run_id}"
        hadoop_root = "hdfs:///phase4/run=" + self.run_id + "/snapshot=snap-10k"
        input_rows = {name: {"path": f"s3://raw/{name}.xml", "sha256": "1" * 64, "sidecarPath": f"s3://raw/{name}.json", "sidecarSha256": "2" * 64} for name in ("dblp", "openalex", "crossref", "orcid")}
        jobs = [{"name": name, "jobId": f"job_{index}", "status": "SUCCEEDED", "counters": {}} for index, name in enumerate(helper.PHASE4_REQUIRED_JOBS)]
        native_binding = {"schemaVersion": 1, "sourceCommit": helper.APPLICATION_SOURCE, "candidateSha256": "c" * 64, "inputManifestSha256": "3" * 64, "configSha256": "4" * 64, "executionId": "execution-1", "runId": self.run_id, "inputs": input_rows, "jobs": jobs, "counters": {}, "status": "SUCCEEDED"}
        self.summary = {"schemaVersion": 1, "runId": self.run_id, "snapshot": "snap-10k", "status": "SUCCEEDED", "output": hadoop_root, "jobs": jobs, "counters": {}, "nativeBinding": native_binding}
        self.req = {
            "phase4Outputs": {"producerRunId": self.run_id, "snapshot": "snap-10k", "hadoopOutputRoot": hadoop_root, "hadoopConfigSha256": "4" * 64, "inputManifestSha256": "3" * 64, "executionId": "execution-1", "nativeGraphRoot": hadoop_root + "/graph-export/schema_version=1", "resolutionPath": phase4 + "/phase5/resolution.json"},
            "phase6ConfigTemplate": self.config_ref,
            "executionBindingTemplate": self.binding_ref,
            "sourceCommit": "1" * 40,
            "applicationSourceCommit": helper.APPLICATION_SOURCE,
            "candidateSha256": "c" * 64,
            "runId": self.run_id,
            "clusterId": "j-ABCDEFGH12345678",
            "planSha256": "c" * 64,
            "operationId": "op-test",
            "pairSelection": {"windowLabel": "10K"},
        }

    def runner(self, *, work_rows=None):
        rows = {"author-paper": self.authors, "work": self.works if work_rows is None else work_rows, "pair-candidate": self.pairs}
        root = self.req["phase4Outputs"]["nativeGraphRoot"]
        files = {}
        for kind, content in rows.items():
            raw = b"\n".join(canonical(x)[:-1] for x in content) + (b"\n" if content else b"")
            if raw:
                files[root + f"/kind={kind}/part-00000.jsonl"] = raw
        files[self.req["phase4Outputs"]["hadoopOutputRoot"] + "/summary.json"] = canonical(self.summary)
        files[self.req["phase4Outputs"]["resolutionPath"]] = canonical(self.resolution)
        return FakeRunner(files, {self.config_ref["uri"]: self.config_raw, self.binding_ref["uri"]: self.binding_raw})


    def test_fixed_request_schema_accepts_exact_known_shape(self):
        art = "scholarchain-course-artifacts-001531385091"
        root = f"hdfs:///scholarchain/phase6/{self.run_id}"
        hadoop_root = root + f"/run={self.run_id}/snapshot=snap-10k"
        def ref(key, data=b"x", **extra):
            return {"uri": f"s3://{art}/artifacts/{key}", "versionId": "version-1", "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data), **extra}
        req = {
            "schema": helper.REQUEST_SCHEMA, "account": "001531385091", "region": "us-east-2", "clusterId": "j-ABCDEFGH12345678",
            "runId": self.run_id, "operationId": "op-test", "sourceCommit": "1" * 40,
            "applicationSourceCommit": helper.APPLICATION_SOURCE, "candidateSha256": "c" * 64, "planSha256": "d" * 64,
            "expiresAtUtc": "2099-01-01T00:00:00Z", "sparkBundle": {**ref("phase6.jar"), "sha256": helper.SPARK_JAR_SHA256, "bytes": helper.SPARK_JAR_BYTES},
            "phase6ConfigTemplate": self.config_ref, "executionBindingTemplate": self.binding_ref,
            "pairSelection": {"procedureSha256": helper.SELECTOR_SOURCE_SHA256, "minimumSelectedPairs": 1, "maximumSelectedPairs": 1, "windowLabel": "10K"},
            "inputManifest": ref("input.json", hdfsUri=root + "/input/input-manifest.json"),
            "policyFile": ref("policy.conf", hdfsUri=root + "/input/phase5-policy.conf", localAlias="phase5-policy.conf"),
            "resolverArtifact": {"uri": f"s3://{art}/artifacts/phase15/campaign-preparation/sha256/{helper.RESOLVER_JAR_SHA256}/phase5-resolver.jar",
                "versionId": "resolver-v03-version", "sha256": helper.RESOLVER_JAR_SHA256, "bytes": helper.RESOLVER_JAR_BYTES},
            "resolverLimits": {"maxUncompressedBytes": 512 * 1024 * 1024, "maxRecords": 1_000_000,
                "maxFiles": 4096, "maxOutputBytes": 16 * 1024 * 1024},
            "buildFile": ref("build.sbt", hdfsUri=root + "/input/build.sbt", localAlias="build.sbt"),
            "codeRootArchive": {**ref("code.zip"), "subtreePath": "scala", "treeSha256": "e" * 64},
            "runtimeYarnArchive": {**ref("yarn.zip", data=b"y"), "sha256": helper.YARN_ARCHIVE_SHA256, "bytes": helper.YARN_ARCHIVE_BYTES, "hdfsUri": helper.YARN_ARCHIVE_HDFS},
            "runtimeManifest": ref("runtime-manifest.json"),
            "sparkResources": {"profile": "A", "executorCores": 1, "executorMemoryMiB": 2048,
                "executorMemoryOverheadMiB": 512, "driverCores": 1, "driverMemoryMiB": 2048,
                "driverMemoryOverheadMiB": 512, "dynamicAllocation": False, "executorInstances": 2,
                "defaultParallelism": 8, "sqlShufflePartitions": 8},
            "phase4Outputs": {"producerRunId": self.run_id, "snapshot": "snap-10k", "hadoopOutputRoot": hadoop_root, "hadoopConfigSha256": "4" * 64, "inputManifestSha256": "3" * 64, "executionId": "execution-1", "nativeGraphRoot": hadoop_root + "/graph-export/schema_version=1", "resolutionPath": root + "/phase5/resolution.json"},
            "selectorModule": {**ref("phase15/phase6-pair-selector.py"), "sha256": helper.SELECTOR_SOURCE_SHA256, "bytes": Path(helper.SELECTOR_SOURCE).stat().st_size},
            "stageManifests": [{"bucket": art, "manifest": ref("stage.json")}],
            "paths": {"nativeGraphRoot": hadoop_root + "/graph-export/schema_version=1", "resolutionPath": root + "/phase5/resolution.json", "outputRoot": root + "/output", "checkpointDir": root + "/checkpoints", "eventLogDir": root + "/events", "inputManifestPath": root + "/input/input-manifest.json", "derivationReceiptPath": root + "/input/phase6-derivation.json", "phase4GraphInventoryPath": root + "/input/phase4-graph-inventory.json"},
            "export": {"bucket": helper.LOGS_BUCKET, "hdfsRoot": root, "destinationPrefix": f"emr/{self.run_id}/phase15-native-ab-20261126-01"},
            "toolPins": {"helperSha256": "b" * 64, "stagerSha256": "c" * 64, "runtimeEnvSha256": "d" * 64},
        }
        checked = helper.validate_request(req, now=0)
        self.assertIs(checked, req)
        bad_overrides = json.loads(json.dumps(req))
        bad_overrides["sparkConfOverrides"] = {"spark.authenticate": "false"}
        with self.assertRaises(helper.RequestError):
            helper.validate_request(bad_overrides, now=0)
        bad_profile = json.loads(json.dumps(req))
        bad_profile["sparkResources"]["spark.authenticate"] = False
        with self.assertRaises(helper.RequestError):
            helper.validate_request(bad_profile, now=0)
        for field, value in (("maxFiles", 0), ("maxFiles", helper.RESOLVER_MAX_FILES + 1),
                             ("maxOutputBytes", helper.RESOLVER_MAX_OUTPUT_BYTES + 1)):
            bad = json.loads(json.dumps(req))
            bad["resolverLimits"][field] = value
            with self.assertRaises(helper.RequestError):
                helper.validate_request(bad, now=0)
        bad_resolver = json.loads(json.dumps(req))
        bad_resolver["resolverArtifact"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(helper.RequestError, "resolver FATJAR"):
            helper.validate_request(bad_resolver, now=0)
        raw = helper.canonical_json(req)
        with tempfile.TemporaryDirectory() as temp:
            request_path = Path(temp) / "request.json"
            request_path.write_bytes(raw)
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(helper.main(["--request", str(request_path), "--request-sha256", hashlib.sha256(raw).hexdigest()]), 0)
            self.assertIn('"status": "PLAN_ONLY"', output.getvalue())
        req["sparkBundle"]["sha256"] = "0" * 64
        with self.assertRaises(helper.RequestError):
            helper.validate_request(req, now=0)

    def test_spark_profiles_are_closed_and_eventlog_is_explicit(self):
        profile_a = {"profile": "A", "executorCores": 1, "executorMemoryMiB": 2048,
                     "executorMemoryOverheadMiB": 512, "driverCores": 1, "driverMemoryMiB": 2048,
                     "driverMemoryOverheadMiB": 512, "dynamicAllocation": False, "executorInstances": 2,
                     "defaultParallelism": 8, "sqlShufflePartitions": 8}
        profile_b = {**profile_a, "profile": "B", "dynamicAllocation": True,
                     "defaultParallelism": 20, "sqlShufflePartitions": 20}
        self.assertEqual(helper.validate_spark_resources(profile_a), profile_a)
        self.assertEqual(helper.validate_spark_resources(profile_b), profile_b)
        conf = helper.spark_resource_conf(profile_a, "hdfs:///scholarchain/phase6/run-example/events")
        self.assertIn("spark.executor.instances=2", conf)
        self.assertIn("spark.dynamicAllocation.enabled=false", conf)
        self.assertIn("spark.eventLog.enabled=true", conf)
        self.assertIn("spark.eventLog.dir=hdfs:///scholarchain/phase6/run-example/events", conf)
        security = {
            "spark.authenticate": "true",
            "spark.network.crypto.enabled": "true",
            "spark.network.crypto.saslFallback": "false",
            "spark.network.crypto.authEngineVersion": "2",
            "spark.network.crypto.cipher": "AES/GCM/NoPadding",
        }
        parsed_a = helper.command_spark_configuration(["spark-submit", *helper.spark_resource_conf(profile_a, "hdfs:///events")])
        parsed_b = helper.command_spark_configuration(["spark-submit", *helper.spark_resource_conf(profile_b, "hdfs:///events")])
        self.assertTrue(all(parsed_a.get(key) == value for key, value in security.items()))
        self.assertTrue(all(parsed_b.get(key) == value for key, value in security.items()))
        self.assertEqual(parsed_a["spark.dynamicAllocation.enabled"], "false")
        self.assertEqual(parsed_b["spark.dynamicAllocation.enabled"], "true")
        self.assertEqual(parsed_b["spark.dynamicAllocation.initialExecutors"], "2")
        self.assertEqual(parsed_b["spark.dynamicAllocation.minExecutors"], "2")
        self.assertEqual(parsed_b["spark.dynamicAllocation.maxExecutors"], "5")
        self.assertEqual(parsed_b["spark.dynamicAllocation.shuffleTracking.enabled"], "true")
        self.assertEqual(parsed_a["spark.shuffle.service.enabled"], "false")
        self.assertEqual(parsed_b["spark.shuffle.service.enabled"], "false")
        with self.assertRaisesRegex(helper.RequestError, "duplicate Spark --conf key"):
            helper.command_spark_configuration(["spark-submit", "--conf", "spark.authenticate=true",
                                                "--conf", "spark.authenticate=false"])
        for key, value in (("executorInstances", 3), ("defaultParallelism", 20),
                           ("sqlShufflePartitions", 20), ("dynamicAllocation", True),
                           ("executorCores", True), ("profile", [])):
            bad = dict(profile_a); bad[key] = value
            with self.assertRaises(helper.RequestError):
                helper.validate_spark_resources(bad)

    def test_phase4_summary_requires_all_real_successful_jobs_and_native_binding(self):
        raw = canonical(self.summary)
        self.assertIsNotNone(helper._validate_phase4_summary(raw, self.req))
        bad = json.loads(raw)
        bad["jobs"][3]["status"] = "FAILED"
        with self.assertRaises(helper.RequestError):
            helper._validate_phase4_summary(canonical(bad), self.req)

    def test_runner_stops_child_when_stdout_exceeds_streaming_cap(self):
        original_env = helper.child_environment
        helper.child_environment = lambda: dict(os.environ)
        try:
            runner = helper.Runner(time.monotonic() + 10, execute=True, account="001531385091", export_prefix="emr/test")
            with self.assertRaisesRegex(helper.RequestError, "output exceeded bound"):
                runner._call([sys.executable, "-c", "import sys; sys.stdout.write('x'*2000000)"], 5, "bounded_test_child", output_limit=128)
        finally:
            helper.child_environment = original_env

    def test_runner_run_uses_same_bounded_process_path(self):
        original_env = helper.child_environment
        helper.child_environment = lambda: dict(os.environ)
        try:
            runner = helper.Runner(time.monotonic() + 10, execute=True, account="001531385091", export_prefix="emr/test")
            self.assertEqual(runner.run([sys.executable, "-c", "print('ok', end='')"], timeout=5, effect="bounded_test_run"), b"ok")
        finally:
            helper.child_environment = original_env

    def test_child_environment_is_fixed_to_reviewed_runtime_paths(self):
        original_expanduser = helper.os.path.expanduser
        helper.os.path.expanduser = lambda _value: "/home/hadoop"
        try:
            env = helper.child_environment()
        finally:
            helper.os.path.expanduser = original_expanduser
        self.assertEqual(env["JAVA_HOME"], "/opt/scholarchain-phase6/runtime/jdk")
        self.assertEqual(env["HADOOP_CONF_DIR"], "/etc/hadoop/conf")
        self.assertEqual(env["PATH"], "/opt/scholarchain-phase6/runtime/jdk/bin:/opt/scholarchain-phase6/runtime/spark/bin:/usr/local/bin:/usr/bin:/bin")
        self.assertNotIn("AWS_ACCESS_KEY_ID", env)
        self.assertNotIn("AWS_SECRET_ACCESS_KEY", env)
        self.assertNotIn("SPARK_LOCAL_IP", env)

    def test_graph_inventory_uses_all_thirteen_fixed_kind_directories(self):
        root = self.req["phase4Outputs"]["nativeGraphRoot"]
        data = {f"{root}/kind={kind}/part-00000.jsonl": b"{}\n" for kind in helper.PHASE4_EXPORT_KINDS}
        runner = FakeRunner(data, {})
        with tempfile.TemporaryDirectory() as temp:
            inventory, paths, locals_by_kind = helper._phase4_graph_inventory(runner, root, Path(temp))
        self.assertEqual(len(inventory["document"]["files"]), 13)
        self.assertEqual([x["kind"] for x in inventory["document"]["kinds"]], list(helper.PHASE4_EXPORT_KINDS))
        self.assertEqual(set(paths), set(helper.PHASE4_EXPORT_KINDS))
        self.assertTrue(all(len(locals_by_kind[kind]) == 1 for kind in helper.PHASE4_EXPORT_KINDS))
        self.assertEqual(inventory["raw"], helper.canonical_json(inventory["document"]))
        self.assertEqual(inventory["sha256"], hashlib.sha256(inventory["raw"]).hexdigest())

    def test_hdfs_discovery_uses_supported_find_print_and_bounded_file_type_stats(self):
        root = "hdfs:///phase4/graph-export/schema_version=1"
        file_path = root + "/kind=work/part-r-00000.gz"
        runner = FakeRunner({file_path: b"part bytes"}, {})
        self.assertEqual(helper._hdfs_files(runner, root), [file_path])
        find_argv = [argv for _effect, argv in runner.commands if "-find" in argv]
        self.assertEqual(find_argv, [["hdfs", "dfs", "-find", root, "-print"]])
        type_argv = [argv for _effect, argv in runner.commands if "-stat" in argv and argv[3] == "%F"]
        self.assertIn(["hdfs", "dfs", "-stat", "%F", root + "/kind=work"], type_argv)
        self.assertIn(["hdfs", "dfs", "-stat", "%F", file_path], type_argv)

        class SymlinkRunner(FakeRunner):
            def capture(self, argv, *, timeout, effect, max_bytes=65536):
                if "-stat" in argv and argv[3] == "%F" and argv[-1] == file_path:
                    self.commands.append((effect, argv))
                    return b"symlink\n"
                return super().capture(argv, timeout=timeout, effect=effect, max_bytes=max_bytes)

        with self.assertRaisesRegex(helper.RequestError, "unsupported entry type"):
            helper._hdfs_files(SymlinkRunner({file_path: b"part bytes"}, {}), root)

        class OversizedFindRunner:
            def __init__(self):
                self.stat_calls = 0

            def capture(self, argv, *, timeout, effect, max_bytes=65536):
                if "-find" in argv:
                    return ("\n".join(root + f"/node-{index:05d}"
                                       for index in range(helper.MAX_DISCOVERED_HDFS_NODES + 1)) + "\n").encode()
                self.stat_calls += 1
                return b"directory\n"

        oversized = OversizedFindRunner()
        with self.assertRaisesRegex(helper.RequestError, "discovered node count bound"):
            helper._hdfs_files(oversized, root)
        self.assertEqual(oversized.stat_calls, 0)

    def test_graph_inventory_accepts_absent_zero_row_kinds_but_not_find_failure(self):
        root = self.req["phase4Outputs"]["nativeGraphRoot"]
        omitted = {"reject", "topic", "match-candidate", "profile"}
        data = {f"{root}/kind={kind}/part-r-00000.jsonl.gz": gzip.compress(b"{}\n")
                for kind in helper.PHASE4_EXPORT_KINDS if kind not in omitted}
        runner = FakeRunner(data, {})
        with tempfile.TemporaryDirectory() as temp:
            inventory, paths, local_by_kind = helper._phase4_graph_inventory(runner, root, Path(temp))
        self.assertEqual(len([1 for effect, argv in runner.commands if "-find" in argv]), 1)
        self.assertEqual(set(paths), set(helper.PHASE4_EXPORT_KINDS))
        self.assertTrue(all(paths[kind] == [] and local_by_kind[kind] == [] for kind in omitted))
        by_kind = {item["kind"]: item for item in inventory["document"]["kinds"]}
        self.assertTrue(all(by_kind[kind] == {"kind": kind, "files": 0, "bytes": 0, "rows": 0}
                            for kind in omitted))
        self.assertTrue(paths["work"] and paths["author-paper"] and paths["pair-candidate"])

        class PerKindFindFailsOnAbsentDirectory(FakeRunner):
            def capture(self, argv, *, timeout, effect, max_bytes=65536):
                if "-find" in argv and "/kind=" in argv[3]:
                    raise helper.RequestError("HDFS find absent kind directory exit 1")
                return super().capture(argv, timeout=timeout, effect=effect, max_bytes=max_bytes)

        with tempfile.TemporaryDirectory() as temp:
            _, _, _ = helper._phase4_graph_inventory(
                PerKindFindFailsOnAbsentDirectory(data, {}), root, Path(temp))

        class FailedFindRunner(FakeRunner):
            def capture(self, argv, *, timeout, effect, max_bytes=65536):
                if "-find" in argv:
                    raise helper.RequestError("synthetic HDFS find failure")
                return super().capture(argv, timeout=timeout, effect=effect, max_bytes=max_bytes)

        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(helper.RequestError, "synthetic HDFS find failure"):
                helper._phase4_graph_inventory(FailedFindRunner(data, {}), root, Path(temp))

    def test_resolver_graph_copy_preserves_required_kind_ancestry_and_refuses_bad_inputs(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            files_by_kind = {kind: [] for kind in helper.PHASE4_EXPORT_KINDS}
            local_by_kind = {kind: [] for kind in helper.PHASE4_EXPORT_KINDS}
            for index, kind in enumerate(helper.RESOLVER_INPUT_KINDS):
                local = root / f"source-{index}.jsonl.gz"
                local.write_bytes(f"payload-{kind}".encode())
                files_by_kind[kind] = [f"hdfs:///phase4/graph/schema_version=1/kind={kind}/part-00000.jsonl.gz"]
                local_by_kind[kind] = [local]
            second = root / "second.jsonl.gz"
            second.write_bytes(b"whole second partition")
            files_by_kind["work"].append("hdfs:///phase4/graph/schema_version=1/kind=work/part-00001.jsonl.gz")
            local_by_kind["work"].append(second)
            destination = root / "input"
            proof = helper._materialize_resolver_graph("hdfs:///phase4/graph-export", files_by_kind, local_by_kind, destination)
            self.assertEqual(proof["fileCount"], len(helper.RESOLVER_INPUT_KINDS) + 1)
            copied = destination / "schema_version=1" / "kind=work" / "part-00001.jsonl.gz"
            self.assertEqual(copied.read_bytes(), second.read_bytes())
            self.assertTrue((destination / "schema_version=1" / "kind=match-candidate").is_dir())

            incomplete = dict(files_by_kind)
            incomplete.pop("profile")
            incomplete_locals = dict(local_by_kind)
            incomplete_locals.pop("profile")
            with self.assertRaisesRegex(helper.RequestError, "complete Phase4 graph inventory"):
                helper._materialize_resolver_graph("hdfs:///phase4/graph-export", incomplete, incomplete_locals, root / "missing")

            empty_optional = dict(files_by_kind)
            empty_optional["profile"] = []
            empty_optional_locals = dict(local_by_kind)
            empty_optional_locals["profile"] = []
            empty_proof = helper._materialize_resolver_graph("hdfs:///phase4/graph-export", empty_optional,
                                                              empty_optional_locals, root / "empty-optional")
            self.assertTrue((root / "empty-optional" / "schema_version=1" / "kind=profile").is_dir())
            self.assertEqual(empty_proof["fileCount"], proof["fileCount"] - 1)

            unsupported = dict(files_by_kind)
            unsupported["metadata"] = ["hdfs:///phase4/graph/schema_version=1/kind=metadata/part-r-00000"]
            with self.assertRaisesRegex(helper.RequestError, "filename unsupported"):
                helper._materialize_resolver_graph("hdfs:///phase4/graph-export", unsupported, local_by_kind, root / "unsupported")

    def test_stage_manifest_role_and_hdfs_target_are_exact(self):
        art = "scholarchain-course-artifacts-001531385091"
        ref = {"uri": f"s3://{art}/artifacts/input.json", "versionId": "v1", "sha256": "a" * 64, "bytes": 12, "hdfsUri": f"hdfs:///scholarchain/phase6/{self.run_id}/input/input-manifest.json"}
        self.req.update({"account": "001531385091", "region": "us-east-2"})
        item = {"bucket": art}
        doc = {"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage", "account": "001531385091", "region": "us-east-2", "bucket": art, "runId": self.run_id, "hdfsRoot": f"hdfs:///scholarchain/phase6/{self.run_id}", "maxTotalBytes": 12, "objects": [{"role": "phase6-input-manifest", "uri": ref["uri"], "versionId": "v1", "destination": ref["hdfsUri"], "relativePath": "input/input-manifest.json", "sha256": "a" * 64, "bytes": 12}]}
        self.req["inputManifest"] = ref
        self.req["policyFile"] = {**ref, "uri": f"s3://{art}/artifacts/policy.conf", "hdfsUri": f"hdfs:///scholarchain/phase6/{self.run_id}/input/phase5-policy.conf", "localAlias": "phase5-policy.conf"}
        self.req["buildFile"] = {**ref, "uri": f"s3://{art}/artifacts/build.sbt", "hdfsUri": f"hdfs:///scholarchain/phase6/{self.run_id}/input/build.sbt", "localAlias": "build.sbt"}
        parsed = helper.validate_manifest_objects(self.req, item, canonical(doc))
        self.assertEqual(parsed["objects"][0]["destination"], ref["hdfsUri"])
        doc["objects"][0]["role"] = "unapproved-role"
        with self.assertRaises(helper.RequestError):
            helper.validate_manifest_objects(self.req, item, canonical(doc))

    def test_large_verified_objects_materialize_to_file_with_exact_digest(self):
        raw = b"artifact-bytes"
        ref = {"uri": "s3://scholarchain-course-artifacts-001531385091/artifacts/phase6/test.zip", "versionId": "v1", "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
        runner = helper.Runner(time.monotonic() + 10, execute=True, account="001531385091", export_prefix="emr/test")
        def fake_call(argv, timeout, effect, **kwargs):
            Path(argv[-1]).write_bytes(raw)
            return b"{}"
        runner._call = fake_call
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp) / "object.zip"
            helper.materialize_exact(runner, ref, target, 1024)
            self.assertEqual(target.read_bytes(), raw)
            self.assertEqual(hashlib.sha256(target.read_bytes()).hexdigest(), ref["sha256"])
            with self.assertRaises(helper.RequestError):
                helper.materialize_exact(runner, ref, target, 1024)

    def test_owner_selector_receipt_is_nested_and_exact(self):
        runner = self.runner()
        module = helper.load_selector(HERE / "phase6_pair_selector_pinned.py")
        receipt, inventory = helper.derive_actual_inputs(self.req, runner, selector_module=module, scratch=Path(tempfile.mkdtemp()))
        self.assertEqual(receipt["schema"], "scholarchain.phase6-derived-inputs.v1")
        self.assertEqual(receipt["actualConfig"]["sha256"], receipt["actualExecutionBinding"]["rawUtf8"] and json.loads(receipt["actualExecutionBinding"]["rawUtf8"])["configSha256"])
        self.assertEqual(receipt["actualConfig"]["rawUtf8"], json.dumps(json.loads(receipt["actualConfig"]["rawUtf8"]), sort_keys=True, separators=(",", ":"), ensure_ascii=True))
        self.assertEqual([x[0] for x in runner.commands].count("download_phase4_inventory"), 3)
        self.assertEqual([x[0] for x in runner.commands].count("download_phase4_graph_part"), 0)
        self.assertIn("download_phase5_resolution", [x[0] for x in runner.commands])
        self.assertEqual(hashlib.sha256(helper.canonical_json(inventory["document"])).hexdigest(), inventory["sha256"])
        self.assertIn("workId", receipt["selectedPair"])

    def test_missing_independent_work_relation_refuses(self):
        runner = self.runner(work_rows=[])
        module = helper.load_selector(HERE / "phase6_pair_selector_pinned.py")
        with self.assertRaises((helper.RequestError, ValueError)):
            helper.derive_actual_inputs(self.req, runner, selector_module=module, scratch=Path(tempfile.mkdtemp()))

    def test_wrong_relation_record_shape_refuses(self):
        raw = canonical({"id": "not-a-work-row"})[:-1] + b"\n"
        runner = self.runner()
        runner.data[self.req["phase4Outputs"]["nativeGraphRoot"] + "/kind=work/part-00000.jsonl"] = raw
        with self.assertRaises((helper.RequestError, ValueError)):
            helper.derive_actual_inputs(self.req, runner, selector_module=helper.load_selector(HERE / "phase6_pair_selector_pinned.py"), scratch=Path(tempfile.mkdtemp()))

    def test_gzip_jsonl_is_streamed_from_file_with_fixed_directory_kind(self):
        work = {"workId": "w-2", "year": 2021, "provenance": {"runId": self.run_id, "sourceRecordId": "work-2"}}
        root = self.req["phase4Outputs"]["nativeGraphRoot"] + "/kind=work"
        runner = FakeRunner({root + "/part-00000.jsonl.gz": __import__("gzip").compress(canonical(work)[:-1] + b"\n")}, {})
        rows = helper._iter_relation_rows(runner, root, expected_kind="work", max_bytes=1024, max_rows=10, scratch=Path(tempfile.mkdtemp()))
        self.assertEqual(list(rows), [work])

    def test_jsonl_line_cap_refuses_before_selector(self):
        root = self.req["phase4Outputs"]["nativeGraphRoot"] + "/kind=work"
        huge = b"{\"workId\":\"" + b"x" * (helper.MAX_GRAPH_ROW_BYTES + 10) + b"\"}\n"
        runner = FakeRunner({root + "/part-00000.jsonl": huge}, {})
        rows = helper._iter_relation_rows(runner, root, expected_kind="work", max_bytes=len(huge), max_rows=10, scratch=Path(tempfile.mkdtemp()))
        with self.assertRaises(helper.RequestError):
            list(rows)

    def test_evidence_export_uses_logs_emr_prefix_and_version_readback(self):
        run = self.run_id
        p4 = f"hdfs:///phase4/{run}"
        root = f"hdfs:///scholarchain/phase6/{run}"
        p4_output = p4 + f"/run={run}/snapshot=snap-test"
        files = {
            p4 + "/graph/kind=author-paper/part-00000.jsonl": b"{}\n",
            p4 + "/graph/kind=work/part-00000.jsonl": b"{}\n",
            p4 + "/graph/kind=pair-candidate/part-00000.jsonl": b"{}\n",
            p4 + "/resolution.json": b"{\"accepted\":[]}\n",
            root + "/input/phase6-derivation.json": b"{}\n",
            root + "/input/phase4-graph-inventory.json": b"{}\n",
            root + "/input/input-manifest.json": b"{}\n",
            root + "/output/manifests/run.json": b"{}\n",
            root + "/output/manifests/native-execution.json": b"{}\n",
            root + "/checkpoints/checkpoint.bin": b"checkpoint",
            root + "/events/eventlog.bin": b"event",
            p4_output + "/summary.json": b"summary",
        }
        for relation in helper.NATIVE_RELATIONS:
            files[root + "/output/" + relation + "/part-00000.json"] = b"{}\n"
        class ExportFake(FakeRunner):
            def __init__(self, data):
                super().__init__(data, {})
                self.uploaded = {}
                self.counter = 0
            def capture(self, argv, *, timeout, effect, max_bytes=65536):
                self.commands.append((effect, argv))
                if "-find" in argv:
                    base = argv[3]
                    if argv != ["hdfs", "dfs", "-find", base, "-print"]:
                        raise AssertionError(f"unsupported Hadoop find expression: {argv}")
                    matches = fake_find_entries(self.data, base)
                    return ("\n".join(matches) + ("\n" if matches else "")).encode()
                if "-stat" in argv:
                    path = argv[-1]
                    if argv[3] == "%F":
                        if path in self.data:
                            return b"regular file\n"
                        if any(item.startswith(path.rstrip("/") + "/") for item in self.data):
                            return b"directory\n"
                        raise helper.RequestError("fake HDFS stat target missing")
                    if argv[3] == "%b":
                        return str(len(self.data[path])).encode()
                raise AssertionError(effect)
            def run(self, argv, *, timeout, effect):
                self.commands.append((effect, argv))
                if argv[:3] == ["hdfs", "dfs", "-get"]:
                    Path(argv[4]).write_bytes(self.data[argv[3]])
                    return b""
                raise AssertionError(effect)
            def put_file(self, bucket, key, source, effect):
                self.assert_prefix(bucket, key)
                self.counter += 1
                version = f"v{self.counter}"
                self.uploaded[(bucket, key, version)] = Path(source).read_bytes()
                self.commands.append((effect, ["put-object", bucket, key]))
                return version
            def get_version_to_path(self, bucket, key, version_id, dest, limit, effect):
                self.assert_prefix(bucket, key)
                Path(dest).write_bytes(self.uploaded[(bucket, key, version_id)])
                self.commands.append((effect, ["get-object", bucket, key, version_id]))
            def assert_prefix(self, bucket, key):
                assert bucket == helper.LOGS_BUCKET
                assert key.startswith(f"emr/{run}/phase15-native-ab-20261126-01/")
        fake = ExportFake(files)
        req = {"runId": run, "account": "001531385091", "applicationSourceCommit": helper.APPLICATION_SOURCE,
               "clusterId": "j-ABCDEFGH12345678", "phase4Outputs": {"producerRunId": run, "snapshot": "snap-test", "hadoopOutputRoot": p4_output, "nativeGraphRoot": p4 + "/graph", "resolutionPath": p4 + "/resolution.json"},
               "paths": {"derivationReceiptPath": root + "/input/phase6-derivation.json", "inputManifestPath": root + "/input/input-manifest.json", "outputRoot": root + "/output", "checkpointDir": root + "/checkpoints", "eventLogDir": root + "/events"},
               "export": {"bucket": helper.LOGS_BUCKET, "destinationPrefix": f"emr/{run}/phase15-native-ab-20261126-01"}}
        with tempfile.TemporaryDirectory() as temp:
            result = helper.export_phase6_evidence(req, fake, Path(temp), spark_log=b"ok", phase4_summary_sha256=hashlib.sha256(b"summary").hexdigest())
        self.assertFalse(result["completeEvidenceClosure"])
        self.assertGreater(result["uploadedFiles"], len(helper.NATIVE_RELATIONS))
        self.assertTrue(any(key.endswith("/input/phase4-graph-inventory.json") for _bucket, key, _version in fake.uploaded))
        self.assertTrue(any(key.endswith(f"/phase4-summary/run={run}/snapshot=snap-test/summary.json") for _bucket, key, _version in fake.uploaded))
        self.assertTrue(all("get-bucket-versioning" not in " ".join(argv) for _, argv in fake.commands))
        self.assertTrue(all(row[1][2].startswith("emr/") for row in fake.commands if row[1] and row[1][0] in {"put-object", "get-object"}))
        wrong_summary = ExportFake(files)
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaises(helper.RequestError):
                helper.export_phase6_evidence(req, wrong_summary, Path(temp), spark_log=b"ok", phase4_summary_sha256="0" * 64)
        self.assertEqual(wrong_summary.uploaded, {})

    def test_selector_module_digest_mismatch_refuses(self):
        with tempfile.TemporaryDirectory() as temp:
            bad = Path(temp) / "selector.py"
            bad.write_bytes((HERE / "phase6_pair_selector_pinned.py").read_bytes() + b"\n# changed\n")
            with self.assertRaises(helper.RequestError):
                helper.load_selector(bad)

    def test_actualconfig_sha_is_exact_binding_value(self):
        module = helper.load_selector(HERE / "phase6_pair_selector_pinned.py")
        receipt, _inventory = helper.derive_actual_inputs(self.req, self.runner(), selector_module=module, scratch=Path(tempfile.mkdtemp()))
        actual_config = receipt["actualConfig"]["rawUtf8"].encode()
        self.assertEqual(hashlib.sha256(actual_config).hexdigest(), receipt["actualConfig"]["sha256"])
        self.assertEqual(receipt["actualExecutionBinding"]["sha256"], hashlib.sha256(receipt["actualExecutionBinding"]["rawUtf8"].encode()).hexdigest())

    def test_config_checkpoint_path_must_match_approved_phase6_path(self):
        run_id = self.run_id
        root = f"hdfs:///scholarchain/phase6/{run_id}"
        paths = {"nativeGraphRoot": "hdfs:///phase4/graph-export/schema_version=1",
                 "resolutionPath": "hdfs:///phase4/resolution.json", "outputRoot": root + "/output",
                 "checkpointDir": root + "/checkpoints", "inputManifestPath": root + "/input/input-manifest.json"}
        config = {"runId": run_id, "nativeGraphRoot": paths["nativeGraphRoot"],
                  "resolutionPath": paths["resolutionPath"], "outputRoot": paths["outputRoot"],
                  "checkpointDir": paths["checkpointDir"], "policyPath": "phase5-policy.conf",
                  "buildPath": "build.sbt", "codeRoot": "code/scala", "sourceHash": "unavailable",
                  "resolutionHash": "unavailable", "partitions": 8}
        config_raw = canonical(config)
        binding = {"runId": run_id, "configSha256": hashlib.sha256(config_raw).hexdigest(),
                   "inputManifestPath": paths["inputManifestPath"], "sourceCommit": helper.APPLICATION_SOURCE,
                   "candidateSha256": bootstrap.APP_CANDIDATE}
        req = {"runId": run_id, "paths": paths, "candidateSha256": bootstrap.APP_CANDIDATE,
               "codeRootArchive": {"subtreePath": "scala"},
               "sparkResources": {"sqlShufflePartitions": 8}}
        helper.verify_phase6_config(config_raw, canonical(binding), req)
        config["checkpointDir"] = root + "/other-checkpoints"
        changed_raw = canonical(config)
        binding["configSha256"] = hashlib.sha256(changed_raw).hexdigest()
        with self.assertRaisesRegex(helper.RequestError, "checkpoint path mismatch"):
            helper.verify_phase6_config(changed_raw, canonical(binding), req)
        config["checkpointDir"] = paths["checkpointDir"]
        config["partitions"] = 20
        changed_raw = canonical(config)
        binding["configSha256"] = hashlib.sha256(changed_raw).hexdigest()
        with self.assertRaisesRegex(helper.RequestError, "partitions differ"):
            helper.verify_phase6_config(changed_raw, canonical(binding), req)
        req["sparkResources"] = {"profile": "B", "executorCores": 1, "executorMemoryMiB": 2048,
            "executorMemoryOverheadMiB": 512, "driverCores": 1, "driverMemoryMiB": 2048,
            "driverMemoryOverheadMiB": 512, "dynamicAllocation": True, "executorInstances": 2,
            "defaultParallelism": 20, "sqlShufflePartitions": 20}
        helper.validate_spark_resources(req["sparkResources"])
        config["partitions"] = 20
        changed_raw = canonical(config)
        binding["configSha256"] = hashlib.sha256(changed_raw).hexdigest()
        helper.verify_phase6_config(changed_raw, canonical(binding), req)
        req["sparkResources"]["sqlShufflePartitions"] = 8
        with self.assertRaisesRegex(helper.RequestError, "partitions differ"):
            helper.verify_phase6_config(changed_raw, canonical(binding), req)

    def test_public_materializer_fetches_exact_refs_then_runs_fixed_child(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "objects"
            source.mkdir()
            child_bytes = b"import json\nprint(json.dumps({'status':'FAKE_CHILD_OK'}))\n"
            stager_bytes = b"# approved stager test payload\n"
            selector_bytes = (HERE / "phase6_pair_selector_pinned.py").read_bytes()
            account = "001531385091"
            version_files = {}

            def ref(name, payload, version):
                path = source / name
                path.write_bytes(payload)
                version_files[version] = str(path)
                return {"uri": f"s3://scholarchain-course-artifacts-{account}/artifacts/phase15/fake/{name}",
                        "versionId": version, "sha256": hashlib.sha256(payload).hexdigest(), "bytes": len(payload)}

            helper_ref = ref("helper.py", child_bytes, "helper-v1")
            stager_ref = ref("stager.py", stager_bytes, "stager-v1")
            selector_ref = ref("selector.py", selector_bytes, "selector-v1")
            request = {
                "schema": helper.REQUEST_SCHEMA, "account": account, "region": "us-east-2",
                "clusterId": "j-ABCDEFGH12345678", "runId": self.run_id, "operationId": "op-materializer-test",
                "sourceCommit": "1" * 40, "applicationSourceCommit": helper.APPLICATION_SOURCE,
                "candidateSha256": bootstrap.APP_CANDIDATE, "planSha256": "a" * 64,
                "expiresAtUtc": "2099-01-01T00:00:00Z",
                "toolPins": {"helperSha256": helper_ref["sha256"], "stagerSha256": stager_ref["sha256"], "runtimeEnvSha256": "b" * 64},
                "selectorModule": selector_ref,
                "resolverArtifact": {"uri": f"s3://scholarchain-course-artifacts-{account}/artifacts/phase15/campaign-preparation/sha256/{helper.RESOLVER_JAR_SHA256}/phase5-resolver.jar",
                    "versionId": "resolver-v03-version", "sha256": helper.RESOLVER_JAR_SHA256, "bytes": helper.RESOLVER_JAR_BYTES},
                "resolverLimits": {"maxUncompressedBytes": 512 * 1024 * 1024, "maxRecords": 1_000_000,
                    "maxFiles": 4096, "maxOutputBytes": 16 * 1024 * 1024},
            }
            request_raw = json.dumps(request, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
            request_ref = ref("request.json", request_raw, "request-v1")
            binding = {
                "schema": bootstrap.SCHEMA, "account": account, "region": "us-east-2",
                "clusterId": request["clusterId"], "runId": self.run_id, "operationId": request["operationId"],
                "sourceCommit": request["sourceCommit"], "applicationSourceCommit": helper.APPLICATION_SOURCE,
                "candidateSha256": bootstrap.APP_CANDIDATE, "planSha256": request["planSha256"],
                "expiresAtUtc": request["expiresAtUtc"], "helperRef": helper_ref,
                "stagerRef": stager_ref, "requestRef": request_ref,
            }
            binding_raw = json.dumps(binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
            command_args = bootstrap.packed_python_c_args(binding_raw)
            self.assertEqual(command_args[:2], ["python3", "-c"])
            self.assertLessEqual(len("command-runner.jar") + sum(len(arg.encode()) + 1 for arg in command_args), bootstrap.MAX_STEP_COMMAND_BYTES)
            too_long = json.loads(binding_raw)
            for index, field in enumerate(("helperRef", "stagerRef", "requestRef")):
                too_long[field]["uri"] = too_long[field]["uri"].split("/artifacts/")[0] + "/artifacts/" + ("x" * 1700) + str(index)
            too_long_raw = json.dumps(too_long, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
            with self.assertRaisesRegex(bootstrap.Refused, "packed_command_exceeds"):
                bootstrap.packed_python_c_args(too_long_raw)
            binding_text = binding_raw.decode("utf-8")
            calls = []
            child_argv = []

            def fake_fetch(ref, _account, _region, path):
                payload = Path(version_files[ref["versionId"]]).read_bytes()
                calls.append(ref["versionId"])
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)
                self.assertEqual(len(payload), ref["bytes"])
                self.assertEqual(hashlib.sha256(payload).hexdigest(), ref["sha256"])

            def fake_child(argv, timeout, **kwargs):
                self.assertGreater(timeout, 0)
                child_argv.extend(argv)
                child = Path(argv[1])
                request_path = Path(argv[argv.index("--request") + 1])
                self.assertTrue(child.is_file())
                self.assertTrue((child.parent / "stage_hdfs_bundle.py").is_file())
                self.assertTrue((child.parent / "phase6_pair_selector_pinned.py").is_file())
                self.assertEqual(hashlib.sha256(request_path.read_bytes()).hexdigest(), request_ref["sha256"])
                return subprocess.CompletedProcess(argv, 0, b"", b"")

            error = io.StringIO()
            with redirect_stderr(error):
                result = bootstrap.main(["--binding-json", binding_text], fetcher=fake_fetch, child_runner=fake_child)
            self.assertEqual(result, 0, error.getvalue())
            self.assertEqual(set(calls), {"helper-v1", "stager-v1", "request-v1", "selector-v1"})
            self.assertEqual(child_argv[-1], "--execute")

    def test_public_materializer_rejects_outer_binding_before_download(self):
        bad = {"schema": bootstrap.SCHEMA, "account": "001531385091", "region": "us-east-2",
               "clusterId": "j-ABCDEFGH12345678", "runId": self.run_id, "operationId": "op-test",
               "sourceCommit": "1" * 40, "applicationSourceCommit": helper.APPLICATION_SOURCE,
               "candidateSha256": bootstrap.APP_CANDIDATE, "planSha256": "a" * 64,
               "expiresAtUtc": "2099-01-01T00:00:00Z", "helperRef": {}, "stagerRef": {}, "requestRef": {},
               "unexpected": True}
        with self.assertRaises(bootstrap.Refused):
            bootstrap.validate_binding(bad, now=0)

    def test_external_fixture_api_returns_exact_request_and_in_memory_effects(self):
        fixture = build_fake_execute_fixture()
        self.assertEqual(hashlib.sha256(fixture["rawRequest"]).hexdigest(), fixture["requestSha256"])
        self.assertEqual(helper.canonical_json(fixture["request"]), fixture["rawRequest"])
        self.assertEqual(set(fixture["rawTemplates"]), {"phase6ConfigTemplate", "executionBindingTemplate"})
        for name, raw in fixture["rawTemplates"].items():
            self.assertIsInstance(raw, bytes, name)
            self.assertGreater(len(raw), 0, name)
        self.assertTrue(fixture["hdfsSeed"])
        self.assertTrue(fixture["objects"])
        self.assertTrue(fixture["uploads"])
        self.assertEqual(fixture["executeResult"]["status"], "PHASE6_SUBMITTED_AND_EVIDENCE_EXPORTED")
        self.assertEqual(fixture["runner"].events.count("phase6_spark_submit"), 1)
        self.assertTrue(all(type(body) is bytes for body in fixture["uploads"].values()))

    def test_execute_request_fake_transport_runs_pinned_resolver_before_spark_and_stops_on_failure(self):
        run_id = self.run_id
        account = "001531385091"
        root = f"hdfs:///scholarchain/phase6/{run_id}"
        art = f"scholarchain-course-artifacts-{account}"
        p4_base = f"hdfs:///phase4/{run_id}"
        p4_root = p4_base + f"/run={run_id}/snapshot=snap-test"
        graph_root = p4_root + "/graph-export/schema_version=1"
        resolution_path = p4_base + "/phase5/resolution.json"
        output_root = root + "/output"

        def s3ref(key, raw, **extra):
            return {"uri": f"s3://{art}/artifacts/phase15/fake/{key}", "versionId": "fixture-ver-1",
                    "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw), **extra}

        config = {"runId": run_id, "windows": [{"label": "10K", "startYear": 2000, "endYear": 2024}],
                  "selectedQueries": [], "nativeGraphRoot": graph_root, "resolutionPath": resolution_path,
                  "outputRoot": output_root, "checkpointDir": root + "/checkpoints",
                  "policyPath": "phase5-policy.conf", "buildPath": "build.sbt",
                  "codeRoot": "code/scala", "sourceHash": "unavailable", "resolutionHash": "unavailable",
                  "partitions": 8}
        config_raw = canonical(config)
        binding = {"schema": "scholarchain.native-execution-binding.v1", "runId": run_id,
                   "configSha256": hashlib.sha256(config_raw).hexdigest(), "inputManifestPath": root + "/input/input-manifest.json",
                   "sourceCommit": helper.APPLICATION_SOURCE, "candidateSha256": bootstrap.APP_CANDIDATE}
        binding_raw = canonical(binding)
        phase4_summary = json.loads(canonical(self.summary))
        phase4_summary["runId"] = run_id
        phase4_summary["snapshot"] = "snap-test"
        phase4_summary["output"] = p4_root
        phase4_summary["nativeBinding"]["candidateSha256"] = bootstrap.APP_CANDIDATE
        phase4_summary["nativeBinding"]["runId"] = run_id
        phase4_summary["nativeBinding"]["configSha256"] = "4" * 64
        phase4_summary_raw = canonical(phase4_summary)
        fake_stager_raw = b"# fake stager\n"
        fake_runtime_env_raw = b"# fake runtime environment\n"

        refs = {}
        objects = {}
        input_manifest_raw = b'{"schema":"fixture"}\n'
        policy_raw = b"fixture policy bytes\n"
        build_raw = b"fixture build file\n"
        refs["inputManifest"] = s3ref("input-manifest.json", input_manifest_raw, hdfsUri=root + "/input/input-manifest.json")
        refs["policyFile"] = s3ref("phase5-policy.conf", policy_raw, hdfsUri=root + "/input/phase5-policy.conf", localAlias="phase5-policy.conf")
        refs["buildFile"] = s3ref("build.sbt", build_raw, hdfsUri=root + "/input/build.sbt", localAlias="build.sbt")
        for key, raw in (("inputManifest", input_manifest_raw), ("policyFile", policy_raw), ("buildFile", build_raw)):
            objects[refs[key]["uri"]] = raw
        stage_rows = []
        for key, role, relative in (("inputManifest", "phase6-input-manifest", "input/input-manifest.json"),
                                    ("policyFile", "phase6-policy-file", "input/phase5-policy.conf"),
                                    ("buildFile", "phase6-build-file", "input/build.sbt")):
            ref = refs[key]
            stage_rows.append({"role": role, "uri": ref["uri"], "versionId": ref["versionId"],
                               "destination": ref["hdfsUri"], "relativePath": relative,
                               "sha256": ref["sha256"], "bytes": ref["bytes"]})
        stage_doc = {"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage", "account": account,
                     "region": "us-east-2", "bucket": art, "runId": run_id, "hdfsRoot": root,
                     "maxTotalBytes": 1024, "objects": stage_rows}
        stage_raw = canonical(stage_doc)
        stage_ref = s3ref("stage.json", stage_raw)
        objects[stage_ref["uri"]] = stage_raw
        objects["s3://" + art + "/artifacts/phase15/fake/config.json"] = config_raw
        objects["s3://" + art + "/artifacts/phase15/fake/binding.json"] = binding_raw
        config_ref = s3ref("config.json", config_raw)
        binding_ref = s3ref("binding.json", binding_raw)
        objects[config_ref["uri"]] = config_raw
        objects[binding_ref["uri"]] = binding_raw

        resolver_raw = b"synthetic candidate JAR transport; fake runner only"
        resolver_sha = hashlib.sha256(resolver_raw).hexdigest()
        resolver_ref = {"uri": f"s3://{art}/artifacts/phase15/campaign-preparation/sha256/{resolver_sha}/phase5-resolver.jar",
                        "versionId": "synthetic-resolver-version", "sha256": resolver_sha, "bytes": len(resolver_raw)}
        objects[resolver_ref["uri"]] = resolver_raw

        selector_raw = (HERE / "phase6_pair_selector_pinned.py").read_bytes()
        selector_ref = s3ref("phase15/phase6-pair-selector.py", selector_raw)
        objects[selector_ref["uri"]] = selector_raw
        jar_ref = {"uri": f"s3://{art}/artifacts/phase15/phase6.jar", "versionId": "jar-v1",
                   "sha256": helper.SPARK_JAR_SHA256, "bytes": helper.SPARK_JAR_BYTES}
        objects[jar_ref["uri"]] = b"synthetic jar transport payload"
        archive = __import__("io").BytesIO()
        import zipfile
        with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("scala/source.txt", b"source fixture")
        zip_raw = archive.getvalue()
        tree_digest = hashlib.sha256(b"source.txt" + b"source fixture").hexdigest()
        code_ref = {**s3ref("phase15/code.zip", zip_raw), "subtreePath": "scala", "treeSha256": tree_digest}
        objects[code_ref["uri"]] = zip_raw
        for key in ("runtime.json",):
            r = s3ref(key, b"{}\n"); objects[r["uri"]] = b"{}\n"
        runtime_ref = s3ref("runtime-yarn.zip", b"fixture", hdfsUri=helper.YARN_ARCHIVE_HDFS)

        req = {
            "schema": helper.REQUEST_SCHEMA, "account": account, "region": "us-east-2", "clusterId": "j-ABCDEFGH12345678",
            "runId": run_id, "operationId": "op-fake-execute", "sourceCommit": "1" * 40,
            "applicationSourceCommit": helper.APPLICATION_SOURCE, "candidateSha256": bootstrap.APP_CANDIDATE,
            "planSha256": "d" * 64, "expiresAtUtc": "2099-01-01T00:00:00Z", "sparkBundle": jar_ref,
            "phase6ConfigTemplate": config_ref, "executionBindingTemplate": binding_ref,
            "pairSelection": {"procedureSha256": helper.SELECTOR_SOURCE_SHA256, "minimumSelectedPairs": 1,
                              "maximumSelectedPairs": 1, "windowLabel": "10K"},
            "inputManifest": refs["inputManifest"], "policyFile": refs["policyFile"], "buildFile": refs["buildFile"],
            "resolverArtifact": resolver_ref,
            "resolverLimits": {"maxUncompressedBytes": 512 * 1024 * 1024, "maxRecords": 1_000_000,
                "maxFiles": 4096, "maxOutputBytes": 16 * 1024 * 1024},
            "codeRootArchive": code_ref, "runtimeYarnArchive": {**runtime_ref, "sha256": helper.YARN_ARCHIVE_SHA256,
                "bytes": helper.YARN_ARCHIVE_BYTES, "hdfsUri": helper.YARN_ARCHIVE_HDFS},
            "runtimeManifest": {"uri": f"s3://{art}/artifacts/phase15/fake/runtime.json", "versionId": "runtime-v1",
                "sha256": hashlib.sha256(b"{}\n").hexdigest(), "bytes": 3},
            "sparkResources": {"profile": "A", "executorCores": 1, "executorMemoryMiB": 2048,
                "executorMemoryOverheadMiB": 512, "driverCores": 1, "driverMemoryMiB": 2048,
                "driverMemoryOverheadMiB": 512, "dynamicAllocation": False, "executorInstances": 2,
                "defaultParallelism": 8, "sqlShufflePartitions": 8},
            "phase4Outputs": {"producerRunId": run_id, "snapshot": "snap-test", "hadoopOutputRoot": p4_root,
                "hadoopConfigSha256": "4" * 64, "inputManifestSha256": "3" * 64, "executionId": "execution-1",
                "nativeGraphRoot": graph_root, "resolutionPath": resolution_path},
            "stageManifests": [{"bucket": art, "manifest": stage_ref}],
            "paths": {"nativeGraphRoot": graph_root, "resolutionPath": resolution_path, "outputRoot": output_root,
                "checkpointDir": root + "/checkpoints", "eventLogDir": root + "/events",
                "inputManifestPath": refs["inputManifest"]["hdfsUri"], "derivationReceiptPath": root + "/input/phase6-derivation.json",
                "phase4GraphInventoryPath": root + "/input/phase4-graph-inventory.json"},
            "export": {"bucket": helper.LOGS_BUCKET, "hdfsRoot": root,
                "destinationPrefix": f"emr/{run_id}/phase15-native-ab-20261126-01"},
            "toolPins": {"helperSha256": hashlib.sha256(Path(helper.__file__).read_bytes()).hexdigest(),
                "stagerSha256": hashlib.sha256(fake_stager_raw).hexdigest(),
                "runtimeEnvSha256": hashlib.sha256(fake_runtime_env_raw).hexdigest()},
            "selectorModule": selector_ref,
        }
        helper.validate_request(req, now=0, resolver_sha256=resolver_sha, resolver_bytes=len(resolver_raw))
        raw_req = helper.canonical_json(req)
        def jsonl(rows):
            return b"".join(json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode() + b"\n" for row in rows)
        hdfs = {
            p4_root + "/summary.json": phase4_summary_raw,
            graph_root + "/kind=author-paper/part-00000.jsonl": jsonl(self.authors),
            graph_root + "/kind=work/part-00000.jsonl": jsonl(self.works),
            graph_root + "/kind=pair-candidate/part-00000.jsonl": jsonl(self.pairs),
            graph_root + "/kind=match-candidate/part-00000.jsonl": jsonl([{"candidateId":"c-1"}]),
            graph_root + "/kind=author-mention/part-00000.jsonl": jsonl([{"mentionId":"m-a"}]),
            graph_root + "/kind=profile/part-00000.jsonl": jsonl([{"profileId":"p-1"}]),
            graph_root + "/kind=metadata/part-00000.jsonl": jsonl([{"recordId":"md-1"}]),
            graph_root + "/kind=exact-index/part-00000.jsonl": jsonl([{"recordId":"idx-1"}]),
        }
        hdfs_seed = dict(hdfs)
        events = []
        fake = FakeExecutionRunner(dict(hdfs_seed), objects, {"run_id": run_id})
        with tempfile.TemporaryDirectory() as temp:
            temp = Path(temp)
            stager_file = temp / "stage_hdfs_bundle.py"; stager_file.write_bytes(fake_stager_raw)
            env_file = temp / "runtime-env.sh"; env_file.write_bytes(fake_runtime_env_raw)
            def factory(*args, **kwargs):
                events.append("runner_constructed")
                return fake
            result = helper.execute_request(req, hashlib.sha256(raw_req).hexdigest(), helper_path=Path(helper.__file__),
                stager_path=stager_file, runtime_env_path=env_file, selector_source=HERE / "phase6_pair_selector_pinned.py",
                runner_factory=factory, yarn_verifier=lambda _req, _runner, _work: {"verification": "SYNTHETIC_FAKE_TRANSPORT"},
                resolver_sha256=resolver_sha, resolver_bytes=len(resolver_raw))
        self.integration_fixture = {
            "request": json.loads(raw_req),
            "rawRequest": raw_req,
            "requestSha256": hashlib.sha256(raw_req).hexdigest(),
            "rawTemplates": {"phase6ConfigTemplate": config_raw, "executionBindingTemplate": binding_raw},
            "hdfsSeed": dict(hdfs_seed),
            "objects": dict(objects),
            "runner": fake,
            "executeResult": dict(result),
            "uploads": dict(fake.uploads),
        }
        self.assertEqual(result["status"], "PHASE6_SUBMITTED_AND_EVIDENCE_EXPORTED")
        self.assertFalse(result["completeEvidenceClosure"])
        self.assertEqual(fake.events.count("phase6_spark_submit"), 1)
        self.assertEqual(fake.events.count("phase5_bounded_resolver"), 1)
        self.assertLess(fake.events.index("download_phase5_resolution"), fake.events.index("phase6_spark_submit"))
        self.assertLess(fake.events.index("phase5_bounded_resolver"), fake.events.index("publish_phase5_resolution_create_only"))
        self.assertLess(fake.events.index("readback_phase5_resolution"), fake.events.index("phase6_spark_submit"))
        self.assertIn("-Xmx4g", fake.resolver_argv)
        self.assertEqual(fake.resolver_argv[1:3], ["-Xmx4g", "-jar"])
        self.assertEqual(Path(fake.resolver_argv[3]).name, "phase5-resolver.jar")
        self.assertEqual(result["resolver"]["readback"], "PASS")
        effective = result["effectiveSparkConfiguration"]
        self.assertEqual(effective["source"], "actual spark-submit --conf argv")
        self.assertEqual(effective["values"], helper.command_spark_configuration(fake.spark_argv))
        self.assertEqual(effective["sha256"], hashlib.sha256(helper.canonical_json(effective["values"])).hexdigest())
        self.assertEqual(effective["values"]["spark.network.crypto.cipher"], "AES/GCM/NoPadding")
        self.assertIn("spark.executor.instances=2", fake.spark_argv)
        self.assertIn("spark.eventLog.enabled=true", fake.spark_argv)
        self.assertIn("spark.eventLog.dir=" + req["paths"]["eventLogDir"], fake.spark_argv)
        self.assertTrue(result["selectedPair"]["workId"].startswith("work:scholarchain:phase6:"))

        missing = FakeExecutionRunner(dict(hdfs_seed), objects, {"run_id": run_id})
        missing.fail_resolver = True
        with tempfile.TemporaryDirectory() as temp:
            temp = Path(temp)
            stager_file = temp / "stage_hdfs_bundle.py"; stager_file.write_bytes(fake_stager_raw)
            env_file = temp / "runtime-env.sh"; env_file.write_bytes(fake_runtime_env_raw)
            with self.assertRaisesRegex(helper.RequestError, "synthetic Phase5 resolver failure"):
                helper.execute_request(req, hashlib.sha256(raw_req).hexdigest(), helper_path=Path(helper.__file__),
                    stager_path=stager_file, runtime_env_path=env_file, selector_source=HERE / "phase6_pair_selector_pinned.py",
                    runner_factory=lambda *args, **kwargs: missing,
                    yarn_verifier=lambda _req, _runner, _work: {"verification": "SYNTHETIC_FAKE_TRANSPORT"},
                    resolver_sha256=resolver_sha, resolver_bytes=len(resolver_raw))
        self.assertNotIn("phase6_spark_submit", missing.events)

        # A zero-byte/missing resolver output and an output one byte above the
        # declared cap both stop before the selector or Spark submission.
        for failure_flag, expected in (("resolver_no_output", "did not create its new output"),
                                       ("resolver_oversize", "fixed input file size outside bound")):
            rejected = FakeExecutionRunner(dict(hdfs_seed), objects, {"run_id": run_id})
            setattr(rejected, failure_flag, True)
            with tempfile.TemporaryDirectory() as temp:
                temp = Path(temp)
                stager_file = temp / "stage_hdfs_bundle.py"; stager_file.write_bytes(fake_stager_raw)
                env_file = temp / "runtime-env.sh"; env_file.write_bytes(fake_runtime_env_raw)
                with self.assertRaisesRegex(helper.RequestError, expected):
                    helper.execute_request(req, hashlib.sha256(raw_req).hexdigest(), helper_path=Path(helper.__file__),
                        stager_path=stager_file, runtime_env_path=env_file, selector_source=HERE / "phase6_pair_selector_pinned.py",
                        runner_factory=lambda *args, **kwargs: rejected,
                        yarn_verifier=lambda _req, _runner, _work: {"verification": "SYNTHETIC_FAKE_TRANSPORT"},
                        resolver_sha256=resolver_sha, resolver_bytes=len(resolver_raw))
            self.assertNotIn("phase6_spark_submit", rejected.events)
            self.assertNotIn("phase6_spark_submit_complete", rejected.events)

        failed = FakeExecutionRunner(dict(hdfs_seed), objects, {"run_id": run_id}, fail_spark=True)
        with tempfile.TemporaryDirectory() as temp:
            temp = Path(temp)
            stager_file = temp / "stage_hdfs_bundle.py"; stager_file.write_bytes(fake_stager_raw)
            env_file = temp / "runtime-env.sh"; env_file.write_bytes(fake_runtime_env_raw)
            with self.assertRaisesRegex(helper.RequestError, "bounded diagnostics exported"):
                helper.execute_request(req, hashlib.sha256(raw_req).hexdigest(), helper_path=Path(helper.__file__),
                    stager_path=stager_file, runtime_env_path=env_file, selector_source=HERE / "phase6_pair_selector_pinned.py",
                    runner_factory=lambda *args, **kwargs: failed,
                    yarn_verifier=lambda _req, _runner, _work: {"verification": "SYNTHETIC_FAKE_TRANSPORT"},
                    resolver_sha256=resolver_sha, resolver_bytes=len(resolver_raw))
        self.assertNotIn("phase6_spark_submit_complete", failed.events)
        self.assertTrue(any("failure-diagnostics" in key for _bucket, key, _version in failed.uploads))


def build_fake_execute_fixture():
    """Return the exact inputs and in-memory outputs from the existing fake execute path.

    The request is not reconstructed or edited after hashing. All returned object
    and upload bodies are copied as bytes, so callers do not depend on temp paths.
    This is synthetic control-flow evidence, not deployment/runtime evidence.
    """
    case = Phase6SourceBoundTests(
        "test_execute_request_fake_transport_runs_pinned_resolver_before_spark_and_stops_on_failure"
    )
    outcome = unittest.TestResult()
    case.run(outcome)
    if outcome.errors or outcome.failures:
        raise AssertionError("fake execute fixture construction failed")
    fixture = case.integration_fixture
    if hashlib.sha256(fixture["rawRequest"]).hexdigest() != fixture["requestSha256"]:
        raise AssertionError("fixture request digest mismatch")
    if helper.canonical_json(fixture["request"]) != fixture["rawRequest"]:
        raise AssertionError("fixture request bytes changed")
    return fixture


def _fixture_payload_metadata(payload):
    if isinstance(payload, Path):
        if payload.is_symlink() or not payload.is_file():
            raise ValueError("artifact fixture path must be a regular non-symlink file")
        digest = hashlib.sha256()
        with payload.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        return payload.stat().st_size, digest.hexdigest()
    if type(payload) is bytes:
        return len(payload), hashlib.sha256(payload).hexdigest()
    raise TypeError("artifact fixture body must be bytes or a file-backed Path")


def _fixture_payload_bytes(payload, max_bytes):
    size, digest = _fixture_payload_metadata(payload)
    if size > max_bytes:
        raise ValueError("synthetic fixture payload exceeds its fixed limit")
    return payload.read_bytes() if isinstance(payload, Path) else payload


def build_accepted_host_fake_execute_fixture(*, accepted_request_raw, config_template_raw,
        execution_binding_template_raw, artifact_files, stager_bytes, runtime_env_bytes):
    """Build and execute a fake fixture from a HOST-projected request before digesting it.

    All input artifacts are synthetic/local test inputs except the explicitly
    file-backed qualified archives supplied by the caller. The function updates
    reference hashes/sizes and the execution-binding template before serializing
    the final request. It never edits request bytes after computing their digest.
    """
    if type(accepted_request_raw) is not bytes or type(config_template_raw) is not bytes or type(execution_binding_template_raw) is not bytes:
        raise TypeError("accepted request and templates must be bytes")
    if type(stager_bytes) is not bytes or type(runtime_env_bytes) is not bytes:
        raise TypeError("local stager and runtime environment fixtures must be bytes")
    required_artifacts = {"sparkBundle", "codeRootArchive", "resolverArtifact", "runtimeYarnArchive",
                          "selectorModule", "policyFile", "buildFile"}
    if type(artifact_files) is not dict or set(artifact_files) != required_artifacts:
        raise ValueError("accepted fixture artifact file roles differ from the fixed set")
    req = helper.parse_json(accepted_request_raw, helper.MAX_REQUEST_BYTES, "accepted fixture request")
    if helper.canonical_json(req) != accepted_request_raw:
        raise ValueError("accepted fixture request must be canonical before transformation")
    req["schema"] = helper.REQUEST_SCHEMA
    expected_helper_sha = hashlib.sha256(Path(helper.__file__).read_bytes()).hexdigest()
    stager_sha = hashlib.sha256(stager_bytes).hexdigest()
    runtime_env_sha = hashlib.sha256(runtime_env_bytes).hexdigest()
    original_authority = {key: req[key] for key in (
        "account", "region", "clusterId", "runId", "operationId", "sourceCommit",
        "applicationSourceCommit", "candidateSha256", "planSha256", "expiresAtUtc")}
    objects = {}

    def replace_ref(field, payload, *, extra=None, limit=helper.MAX_OBJECT_BYTES):
        ref = dict(req[field])
        size, digest = _fixture_payload_metadata(payload)
        if not 0 < size <= limit:
            raise ValueError(f"fixture {field} has invalid size")
        ref.update({"sha256": digest, "bytes": size})
        if extra:
            ref.update(extra)
        req[field] = ref
        objects[ref["uri"]] = payload
        return ref

    config_raw = config_template_raw
    if len(config_raw) > helper.MAX_CONFIG_BYTES:
        raise ValueError("config template fixture exceeds size bound")
    config = helper.parse_json(config_raw, helper.MAX_CONFIG_BYTES, "config template fixture")
    if "runId" in config and config["runId"] != req["runId"]:
        raise ValueError("config template run ID differs from request")
    config["runId"] = req["runId"]
    expected_partitions = req["sparkResources"]["sqlShufflePartitions"]
    if "partitions" in config and (type(config["partitions"]) is not int or config["partitions"] != expected_partitions):
        raise ValueError("config template partitions differ from the approved Spark profile")
    config["partitions"] = expected_partitions
    config_raw = helper.canonical_json(config)
    replace_ref("phase6ConfigTemplate", config_raw, limit=helper.MAX_CONFIG_BYTES)

    # The three runtime metadata inputs live in the owned artifacts bucket.
    # The logs bucket is output-only for this workflow.
    for field, filename in (("inputManifest", "input-manifest.json"),
                            ("policyFile", "phase5-policy.conf"),
                            ("buildFile", "build.sbt")):
        req[field]["uri"] = (f"s3://{helper.ARTIFACT_BUCKET}/artifacts/phase15/"
                              f"{req['runId']}/{filename}")

    input_families = {
        role: {"path": f"SYNTHETIC_NOAUTHORITY/{role}.xml", "sha256": hashlib.sha256((role + "-source").encode()).hexdigest(),
               "sidecarPath": f"SYNTHETIC_NOAUTHORITY/{role}.json", "sidecarSha256": hashlib.sha256((role + "-sidecar").encode()).hexdigest()}
        for role in ("dblp", "openalex", "crossref", "orcid")
    }
    input_raw = helper.canonical_json({"schema": "synthetic-input-manifest.v1", "classification": "SYNTHETIC_NOAUTHORITY",
                                       "runId": req["runId"], "inputs": input_families})
    input_ref = replace_ref("inputManifest", input_raw, limit=helper.MAX_CONFIG_BYTES)
    binding = helper.parse_json(execution_binding_template_raw, helper.MAX_BINDING_BYTES, "execution binding template fixture")
    binding.update({"runId": req["runId"], "sourceCommit": req["applicationSourceCommit"],
                    "candidateSha256": req["candidateSha256"], "inputManifestPath": input_ref["hdfsUri"],
                    "inputManifestSha256": input_ref["sha256"], "configSha256": hashlib.sha256(config_raw).hexdigest()})
    binding_raw = helper.canonical_json(binding)
    replace_ref("executionBindingTemplate", binding_raw, limit=helper.MAX_BINDING_BYTES)
    req["phase4Outputs"]["inputManifestSha256"] = input_ref["sha256"]

    for field, limit in (("sparkBundle", helper.SPARK_JAR_BYTES),
                         ("codeRootArchive", helper.MAX_CODE_ARCHIVE_BYTES),
                         ("resolverArtifact", helper.RESOLVER_JAR_BYTES),
                         ("runtimeYarnArchive", helper.YARN_ARCHIVE_BYTES),
                         ("selectorModule", 256 * 1024),
                         ("policyFile", 64 * 1024), ("buildFile", helper.MAX_SMALL_BYTES)):
        payload = artifact_files[field]
        extra = {}
        if field == "codeRootArchive":
            tree = hashlib.sha256()
            archive_source = payload if isinstance(payload, Path) else __import__("io").BytesIO(payload)
            with zipfile.ZipFile(archive_source) as archive:
                subtree = req[field]["subtreePath"].strip("/") + "/"
                for info in sorted(archive.infolist(), key=lambda row: row.filename):
                    if info.is_dir() or not info.filename.startswith(subtree):
                        continue
                    tree.update(info.filename[len(subtree):].encode("utf-8"))
                    with archive.open(info) as stream:
                        for block in iter(lambda: stream.read(1024 * 1024), b""):
                            tree.update(block)
            extra["treeSha256"] = tree.hexdigest()
        replace_ref(field, payload, extra=extra, limit=limit)

    runtime_manifest_raw = helper.canonical_json({"schema": "synthetic-runtime-manifest.v1",
        "classification": "SYNTHETIC_NOAUTHORITY", "runId": req["runId"],
        "sparkJarSha256": req["sparkBundle"]["sha256"], "resolverJarSha256": req["resolverArtifact"]["sha256"]})
    replace_ref("runtimeManifest", runtime_manifest_raw, limit=helper.MAX_SMALL_BYTES)
    req["toolPins"] = {"helperSha256": expected_helper_sha, "stagerSha256": stager_sha,
                        "runtimeEnvSha256": runtime_env_sha}

    role_for = {"inputManifest": "phase6-input-manifest", "policyFile": "phase6-policy-file",
                "buildFile": "phase6-build-file"}
    relative_for = {"inputManifest": "input/input-manifest.json", "policyFile": "input/phase5-policy.conf",
                    "buildFile": "input/build.sbt"}
    artifact_stage = next((dict(item) for item in req["stageManifests"]
                           if item["bucket"] == helper.ARTIFACT_BUCKET), None)
    if artifact_stage is None:
        raise ValueError("accepted fixture lacks its approved artifacts-bucket stage manifest")
    req["stageManifests"] = [artifact_stage]
    for item in req["stageManifests"]:
        bucket = item["bucket"]
        rows = []
        for field in ("inputManifest", "policyFile", "buildFile"):
            ref = req[field]
            if ref["uri"].split("/")[2] != bucket:
                continue
            rows.append({"role": role_for[field], "uri": ref["uri"], "versionId": ref["versionId"],
                         "destination": ref["hdfsUri"], "relativePath": relative_for[field],
                         "sha256": ref["sha256"], "bytes": ref["bytes"]})
        if not rows:
            raise ValueError("stage-manifest bucket has no fixed required object")
        stage_doc = {"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage", "account": req["account"],
                     "region": req["region"], "bucket": bucket, "runId": req["runId"],
                     "hdfsRoot": f"hdfs:///scholarchain/phase6/{req['runId']}",
                     "maxTotalBytes": sum(row["bytes"] for row in rows), "objects": rows}
        stage_raw = helper.canonical_json(stage_doc)
        stage_ref = dict(item["manifest"])
        stage_ref.update({"sha256": hashlib.sha256(stage_raw).hexdigest(), "bytes": len(stage_raw)})
        item["manifest"] = stage_ref
        objects[stage_ref["uri"]] = stage_raw

    helper.validate_request(req, now=0)
    raw_request = helper.canonical_json(req)
    request_sha = hashlib.sha256(raw_request).hexdigest()
    if {key: req[key] for key in original_authority} != original_authority:
        raise AssertionError("accepted authority projection changed during fixture materialization")
    for item in req["stageManifests"]:
        helper.validate_manifest_objects(req, item, objects[item["manifest"]["uri"]])
    for field in ("inputManifest", "policyFile", "buildFile", "runtimeManifest", "phase6ConfigTemplate", "executionBindingTemplate"):
        ref = req[field]
        body = objects[ref["uri"]]
        body_size, body_sha = _fixture_payload_metadata(body)
        if body_size != ref["bytes"] or body_sha != ref["sha256"]:
            raise AssertionError(f"fixture body/ref mismatch for {field}")

    phase4 = req["phase4Outputs"]
    jobs = [{"name": name, "jobId": f"synthetic-job-{index}", "status": "SUCCEEDED", "counters": {}}
            for index, name in enumerate(helper.PHASE4_REQUIRED_JOBS)]
    native_binding = {"schemaVersion": 1, "sourceCommit": req["applicationSourceCommit"],
        "candidateSha256": req["candidateSha256"], "inputManifestSha256": phase4["inputManifestSha256"],
        "configSha256": phase4["hadoopConfigSha256"], "executionId": phase4["executionId"],
        "runId": phase4["producerRunId"], "inputs": input_families, "jobs": jobs,
        "counters": {}, "status": "SUCCEEDED"}
    summary = {"schemaVersion": 1, "runId": phase4["producerRunId"], "snapshot": phase4["snapshot"],
        "status": "SUCCEEDED", "output": phase4["hadoopOutputRoot"], "jobs": jobs,
        "counters": {}, "nativeBinding": native_binding}
    summary_raw = helper.canonical_json(summary)
    config_window = next((row for row in config.get("windows", []) if row.get("label") == req["pairSelection"]["windowLabel"]), None)
    if type(config_window) is not dict:
        raise ValueError("approved config template has no selector window")
    year = config_window["startYear"]
    if type(year) is not int or year > config_window["endYear"]:
        raise ValueError("approved config template window is invalid")
    run_id = req["runId"]
    authors = [{"mentionId": "fixture-mention-a", "workId": "fixture-work-1",
                "provenance": {"runId": phase4["producerRunId"], "sourceRecordId": "fixture-author-a"}},
               {"mentionId": "fixture-mention-b", "workId": "fixture-work-1",
                "provenance": {"runId": phase4["producerRunId"], "sourceRecordId": "fixture-author-b"}}]
    works = [{"workId": "fixture-work-1", "year": year,
              "provenance": {"runId": phase4["producerRunId"], "sourceRecordId": "fixture-work"}}]
    pairs = [{"mentionA": "fixture-mention-a", "mentionB": "fixture-mention-b", "workId": "fixture-work-1", "year": year,
              "provenance": {"runId": phase4["producerRunId"], "sourceRecordId": "fixture-pair"}}]
    def jsonl(rows):
        return b"".join(helper.canonical_json(row) + b"\n" for row in rows)
    graph = phase4["nativeGraphRoot"]
    hdfs = {phase4["hadoopOutputRoot"].rstrip("/") + "/summary.json": summary_raw,
            graph + "/kind=author-paper/part-00000.jsonl": jsonl(authors),
            graph + "/kind=work/part-00000.jsonl": jsonl(works),
            graph + "/kind=pair-candidate/part-00000.jsonl": jsonl(pairs),
            req["runtimeYarnArchive"]["hdfsUri"]: artifact_files["runtimeYarnArchive"]}
    fake = FakeExecutionRunner(dict(hdfs), objects, {"run_id": run_id})
    with tempfile.TemporaryDirectory(prefix="phase6-accepted-host-fixture-") as temp_text:
        temp = Path(temp_text)
        stager_path = temp / "stage_hdfs_bundle.py"
        stager_path.write_bytes(stager_bytes)
        runtime_env_path = temp / "runtime-env.sh"
        runtime_env_path.write_bytes(runtime_env_bytes)
        result = helper.execute_request(req, request_sha, helper_path=Path(helper.__file__),
            stager_path=stager_path, runtime_env_path=runtime_env_path,
            selector_source=HERE / "phase6_pair_selector_pinned.py",
            runner_factory=lambda *args, **kwargs: fake,
            resolver_sha256=helper.RESOLVER_JAR_SHA256, resolver_bytes=helper.RESOLVER_JAR_BYTES)
    fixture = {"request": json.loads(raw_request), "rawRequest": raw_request, "requestSha256": request_sha,
        "rawTemplates": {"phase6ConfigTemplate": config_raw, "executionBindingTemplate": binding_raw},
        "hdfsSeed": dict(hdfs), "objects": dict(objects), "runner": fake,
        "executeResult": dict(result), "uploads": dict(fake.uploads),
        "sourceAuthorityProjection": original_authority,
        "classification": "SYNTHETIC_NOAUTHORITY; accepted source request transformed before the final digest"}
    if helper.canonical_json(fixture["request"]) != fixture["rawRequest"]:
        raise AssertionError("final request bytes differ from executed request")
    return fixture


if __name__ == "__main__":
    unittest.main()



