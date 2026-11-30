"""Offline YARN smoke command/evidence plan; cloud execution is disabled."""
from __future__ import annotations

import argparse
import json
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bundle-uri", required=True)
    parser.add_argument("--config-uri", required=True)
    parser.add_argument("--event-log-uri", required=True)
    parser.add_argument("--yarn-archive-uri", required=True)
    parser.add_argument("--config-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--execute-cloud", action="store_true")
    args = parser.parse_args()
    if args.execute_cloud:
        raise SystemExit("cloud submission is human-gated and disabled in this planning tool")
    command = [
        "spark-submit",
        "--master", "yarn",
        "--deploy-mode", "cluster",
        "--class", "edu.uic.scholarchain.spark.Phase6Main",
        "--files", args.config_uri,
        "--conf", "spark.dynamicAllocation.enabled=false",
        "--conf", "spark.executor.instances=2",
        "--conf", "spark.executor.cores=1",
        "--conf", "spark.executor.memory=2g",
        "--conf", "spark.executor.memoryOverhead=512m",
        "--conf", "spark.yarn.am.cores=1",
        "--conf", "spark.yarn.am.memory=2g",
        "--conf", "spark.yarn.am.memoryOverhead=512m",
        "--conf", "spark.driver.cores=1",
        "--conf", "spark.driver.memory=2g",
        "--conf", "spark.driver.memoryOverhead=512m",
        "--conf", "spark.yarn.populateHadoopClasspath=false",
        "--conf", f"spark.yarn.archive={args.yarn_archive_uri}",
        "--conf", "spark.yarn.submit.waitAppCompletion=true",
        "--conf", "spark.eventLog.enabled=true",
        "--conf", f"spark.eventLog.dir={args.event_log_uri}",
        args.bundle_uri,
        "--config", "phase6-config.json",
    ]
    plan = {
        "mode": "offline-yarn-smoke-plan",
        "cloudExecution": False,
        "command": command,
        "configSha256": args.config_sha256,
        "containerGeometry": {
            "driverCores": 1,
            "driverMemory": "2g",
            "driverMemoryOverhead": "512m",
            "executorInstances": 2,
            "executorCores": 1,
            "executorMemory": "2g",
            "executorMemoryOverhead": "512m",
        },
        "requiredEvidence": ["applicationId", "yarnState", "stepState", "runtimeClasspath", "eventLog", "outputManifest"],
        "javaModuleOptions": ["--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "-Djdk.reflect.useDirectMethodHandle=false"],
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"mode": plan["mode"], "output": str(args.output), "cloudExecution": False}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
