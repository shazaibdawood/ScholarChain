"""Bounded local verification using the accepted Hadoop and Spark fixtures."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import re
import stat
import time
import uuid
import xml.etree.ElementTree as ET

from . import common

ROOT = common.ROOT
HADOOP_RUN_ID = "run-12345678-1234-4234-8234-123456789abc"
SNAPSHOT = "synthetic-phase4-v1"
HADOOP_TASK = (
    "hadoop/Test/runMain edu.uic.scholarchain.hadoop.Phase4LocalIntegrationMain "
    "/phase13-output/phase4-local.conf"
)
SPARK_TASK = "sparkAnalytics/testOnly edu.uic.scholarchain.spark.Phase6AlgorithmsSuite"
FIXTURE_NAMES = (
    "phase4.conf", "input-manifest.json", "dblp.xml", "dblp.sidecar.json",
    "openalex.json", "openalex.sidecar.json", "crossref.json", "crossref.sidecar.json",
    "orcid.json", "orcid.sidecar.json",
)
SPARK_SUITE = ROOT / "modules/spark/src/test/scala/edu/uic/scholarchain/spark/Phase6AlgorithmsSuite.scala"


def _utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _regular_hash(path: Path):
    common._safe_path(path, must_exist=True)
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode):
        common.fail(f"expected regular file: {path}")
    return common.file_hash(path)


def _validate_fixture(config_path: Path, manifest_path: Path):
    config_raw = config_path.read_bytes()
    manifest_raw = manifest_path.read_bytes()
    config = config_raw.decode("utf-8")
    manifest = common.read_json(manifest_path)
    expected_config = {
        "runId": HADOOP_RUN_ID,
        "snapshot": SNAPSHOT,
        "observedAt": "2026-01-01T00:00:00Z",
        "inputManifest": "/repo/tests/phase4/fixtures/input-manifest.json",
        "policyVersion": "phase4-bounded-v1",
    }
    for key, value in expected_config.items():
        match = re.search(rf'(?m)^{re.escape(key)}\s*=\s*"([^"]*)"\s*$', config)
        if not match or match.group(1) != value:
            common.fail(f"accepted Hadoop fixture configuration identity mismatch: {key}")
    if type(manifest) is not dict or manifest.get("runId") != HADOOP_RUN_ID or manifest.get("snapshot") != SNAPSHOT or manifest.get("observedAt") != "2026-01-01T00:00:00Z":
        common.fail("accepted Hadoop input manifest identity mismatch")
    return {
        "manifestSha256": hashlib.sha256(manifest_raw).hexdigest(),
        "runId": manifest["runId"], "snapshot": manifest["snapshot"],
        "observedAt": manifest["observedAt"], "sources": manifest.get("sources"),
    }


def _tree_inventory(root: Path):
    common._safe_path(root, must_exist=True)
    rows = []
    total = 0
    for base, dirs, names in os.walk(root, topdown=True, followlinks=False):
        base_path = Path(base)
        for name in list(dirs):
            child = base_path / name
            common._safe_path(child, must_exist=True)
            if child.is_symlink() or getattr(child.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
                common.fail("Hadoop output contains a symlink or junction")
        for name in names:
            path = base_path / name
            common._safe_path(path, must_exist=True)
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                common.fail("Hadoop output contains a non-regular file")
            total += info.st_size
            if len(rows) >= 10000 or total > 512 * 1024 * 1024:
                common.fail("Hadoop output exceeds 10000 files or 512 MiB")
            rows.append({"path": path.relative_to(root.parent).as_posix(), "bytes": info.st_size,
                         "sha256": common.file_hash(path)})
    if not rows:
        common.fail("Hadoop integration succeeded without output files")
    return sorted(rows, key=lambda row: row["path"]), total


def _failure_logs(out: Path, task: str):
    stem = "sbt-" + re.sub(r"[^a-z0-9]+", "-", task.lower()).strip("-")
    rows = []
    for stream in ("stdout", "stderr"):
        path = out / f"{stem}.{stream}.log"
        if path.is_file() and not path.is_symlink():
            rows.append({"path": path.name, "bytes": path.stat().st_size, "sha256": common.file_hash(path)})
    return rows


def _verify_spark_report(start_ns: int, before_reports):
    report_root = ROOT / "modules/spark/target/test-reports"
    common._safe_path(report_root, must_exist=True)
    candidates = []
    for path in report_root.rglob("*.xml"):
        common._safe_path(path, must_exist=True)
        if (path.is_file() and "Phase6AlgorithmsSuite" in path.name
                and path.stat().st_mtime_ns > start_ns
                and path.stat().st_mtime_ns > before_reports.get(path, -1)):
            candidates.append(path)
    if not candidates:
        common.fail("Spark task produced no fresh Phase6AlgorithmsSuite JUnit XML report")
    valid = []
    for path in candidates:
        try:
            root = ET.parse(path).getroot()
        except (ET.ParseError, OSError) as exc:
            common.fail(f"Spark JUnit report is unreadable: {exc}")
        suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
        tests = failures = errors = 0
        for suite in suites:
            tests += int(suite.attrib.get("tests", "0"))
            failures += int(suite.attrib.get("failures", "0"))
            errors += int(suite.attrib.get("errors", "0"))
        if tests > 0 and failures == 0 and errors == 0:
            valid.append((path, tests))
    if not valid:
        common.fail("fresh Spark JUnit report has no passing tests, or reports failures/errors")
    path, tests = max(valid, key=lambda item: item[0].stat().st_mtime_ns)
    return {"path": path.relative_to(ROOT).as_posix(), "bytes": path.stat().st_size,
            "sha256": common.file_hash(path), "tests": tests,
            "mtimeNs": path.stat().st_mtime_ns}


def pipeline(args):
    # Imported here because runtime imports its sibling command modules.
    from . import runtime

    out = runtime._output(args, "PHASE13_PIPELINE_DIR")
    if os.environ.get("PHASE13_SBT_MODE", "installed") != "cached-docker":
        common.fail("bounded pipeline requires PHASE13_SBT_MODE=cached-docker; installed sbt has no enforced CPU/memory boundary", 3)
    source = runtime._source(args)
    out.mkdir(parents=True)
    automation_run_id = str(uuid.uuid4())
    started_at = _utc_now()
    started_ns = time.time_ns()
    fixture_dir = ROOT / "tests/phase4/fixtures"
    config_path = fixture_dir / "phase4.conf"
    manifest_path = fixture_dir / "input-manifest.json"
    fixture_hashes = {
        f"tests/phase4/fixtures/{name}": _regular_hash(fixture_dir / name)
        for name in FIXTURE_NAMES
    }
    manifest_identity = _validate_fixture(config_path, manifest_path)
    original_config = config_path.read_bytes()
    text_config = original_config.decode("utf-8")
    output_pattern = re.compile(r'(?m)^outputRoot\s*=\s*"[^"]*"\s*$')
    if len(output_pattern.findall(text_config)) != 1:
        common.fail("expected exactly one outputRoot setting in accepted Hadoop fixture")
    runtime_config = output_pattern.sub('outputRoot = "/phase13-output/adversarial"', text_config)
    config_path_out = out / "phase4-local.conf"
    config_path_out.write_text(runtime_config, encoding="utf-8", newline="\n")
    config_raw = config_path_out.read_bytes()
    config_identity = _validate_fixture(config_path_out, manifest_path)
    if config_identity != manifest_identity:
        common.fail("runtime Hadoop config changed a bound input manifest identity")
    allowed_config = {
        "sourceConfigSha256": hashlib.sha256(original_config).hexdigest(),
        "runtimeConfigSha256": hashlib.sha256(config_raw).hexdigest(),
        "override": {"key": "outputRoot", "value": "/phase13-output/adversarial"},
    }
    receipt = {
        "kind": "phase13-bounded-local-fixture-verification",
        **source,
        "automationRunId": automation_run_id,
        "acceptedHadoopRunId": HADOOP_RUN_ID,
        "snapshot": SNAPSHOT,
        "hadoopInputManifest": manifest_identity,
        "fixtureHashes": fixture_hashes,
        "configurationBindings": allowed_config,
        "hadoopHarnessSha256": _regular_hash(ROOT / "modules/hadoop/src/test/scala/edu/uic/scholarchain/hadoop/Phase4LocalIntegrationMain.scala"),
        "model": {"kind": "none; deterministic local algorithms only"},
        "policy": {"hadoop": "phase4-bounded-v1", "spark": "accepted Phase6AlgorithmsSuite"},
        "outputRoot": str(out),
        "startedAt": started_at,
        "commands": [],
        "hadoopStatus": "NOT_RUN", "sparkStatus": "NOT_RUN",
        "cloud": False, "emr": "UNCONDITIONALLY_DISABLED", "deployment": False,
        "interpretation": "Two independent bounded local synthetic fixture verifications; not a chained production or acquired-data pipeline.",
    }

    def save(status):
        receipt["status"] = status
        receipt["endedAt"] = _utc_now()
        runtime._write_json(out / "pipeline-receipt.json", receipt)

    stage = "hadoop"
    try:
        common.step("PHASE13 HADOOP ACCEPTED LOCAL FIXTURE")
        try:
            hadoop_result = runtime._sbt(
                args, out, [HADOOP_TASK], timeout=1200,
                extra_env={"PHASE13_PIPELINE_DIR": str(out)},
            )
            receipt["commands"].append({"task": HADOOP_TASK, "status": "PASS", "result": hadoop_result})
        except common.Failure as exc:
            receipt["hadoopStatus"] = "FAIL"
            receipt["commands"].append({"task": HADOOP_TASK, "status": "FAIL", "failure": str(exc),
                                         "exitCode": exc.code, "logs": _failure_logs(out, HADOOP_TASK)})
            raise
        hadoop_root = out / "adversarial" / f"run={HADOOP_RUN_ID}" / f"snapshot={SNAPSHOT}"
        if not (hadoop_root / "graph-export").is_dir() or not (hadoop_root / "summary.json").is_file():
            common.fail("Hadoop result is missing graph-export or summary.json")
        output_rows, output_bytes = _tree_inventory(hadoop_root)
        receipt["hadoopOutput"] = {"root": hadoop_root.relative_to(out).as_posix(), "files": output_rows,
                                   "fileCount": len(output_rows), "bytes": output_bytes}
        receipt["hadoopStatus"] = "PASS"

        stage = "spark"
        common.step("PHASE13 SPARK ACCEPTED ALGORITHMS SUITE")
        suite_hash = _regular_hash(SPARK_SUITE)
        before_reports = {p: p.stat().st_mtime_ns for p in (ROOT / "modules/spark/target/test-reports").glob("*.xml")} if (ROOT / "modules/spark/target/test-reports").is_dir() else {}
        spark_started_ns = time.time_ns()
        if runtime._source(args) != source:
            common.fail("source identity changed between independent fixture runs")
        try:
            spark_result = runtime._sbt(args, out, [SPARK_TASK], timeout=1200)
            receipt["commands"].append({"task": SPARK_TASK, "status": "PASS", "result": spark_result})
        except common.Failure as exc:
            receipt["sparkStatus"] = "FAIL"
            receipt["commands"].append({"task": SPARK_TASK, "status": "FAIL", "failure": str(exc),
                                         "exitCode": exc.code, "logs": _failure_logs(out, SPARK_TASK)})
            raise
        spark_report = _verify_spark_report(spark_started_ns, before_reports)
        receipt["spark"] = {
            "status": "PASS", "suite": "edu.uic.scholarchain.spark.Phase6AlgorithmsSuite",
            "suiteSourceSha256": suite_hash,
            "snapshotLabel": "accepted Phase6AlgorithmsSuite synthetic fixtures",
            "task": SPARK_TASK, "resourceBounds": {"cpus": 2, "memory": "5g", "sparkMaster": "local[2]"},
            "junitReport": spark_report,
            "priorReportMtimesNs": {str(p.relative_to(ROOT)).replace("\\", "/"): value for p, value in before_reports.items()},
        }
        receipt["sparkStatus"] = "PASS"
        if runtime._source(args) != source:
            common.fail("source identity changed during pipeline execution")
        save("PASS")
        common.step(f"PHASE13 PIPELINE PASS receipt={out / 'pipeline-receipt.json'}")
    except BaseException as exc:
        if stage == "hadoop" and receipt["hadoopStatus"] == "NOT_RUN":
            receipt["hadoopStatus"] = "FAIL"
        elif stage == "spark" and receipt["sparkStatus"] == "NOT_RUN":
            receipt["sparkStatus"] = "FAIL"
        receipt.setdefault("failure", {"type": type(exc).__name__, "message": str(exc),
                                        "exitCode": getattr(exc, "code", 5)})
        try:
            save("FAIL")
        except OSError:
            pass
        raise
