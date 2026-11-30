"""Offline evidence closure for a completed, human-approved run."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-prefix", required=True)
    parser.add_argument("--cluster-id", required=True)
    parser.add_argument("--cluster-state", choices=("TERMINATED", "TERMINATED_WITH_ERRORS"), required=True)
    parser.add_argument("paths", nargs="+")
    args = parser.parse_args()
    if not re.fullmatch(r"runs/[a-z0-9][a-z0-9-]{0,31}", args.run_prefix):
        raise SystemExit("--run-prefix must be the exact canonical root prefix runs/<run-id>")
    if not re.fullmatch(r"j-[A-Za-z0-9]+", args.cluster_id):
        raise SystemExit("--cluster-id must be an EMR cluster id")
    records = []
    for raw in args.paths:
        path = args.run_root / raw
        if not path.is_file():
            raise SystemExit(f"missing evidence file: {path}")
        records.append({"path": raw.replace("\\", "/"), "bytes": path.stat().st_size, "sha256": digest(path)})
    required_evidence = [
        "hdfs-input-manifest.json",
        "parquet-file-manifest.json",
        "run-manifest.json",
        "output-manifest.json",
        "spark-event-log-manifest.json",
    ]
    provided_names = {Path(record["path"]).name for record in records}
    missing = [name for name in required_evidence if name not in provided_names]
    if missing:
        raise SystemExit("missing required evidence: " + ", ".join(missing))
    result = {
        "mode": "offline-evidence-closure",
        "evidenceCollected": True,
        "clusterTerminated": True,
        "clusterState": args.cluster_state,
        "clusterId": args.cluster_id,
        "bucket": args.bucket,
        "runPrefix": args.run_prefix,
        "runRoot": str(args.run_root),
        "hashAlgorithm": "sha256",
        "hashPolicy": "hash every supplied manifest and every supplied physical Parquet, run, output, and Spark event-log artifact by bytes",
        "rawUploadIntegrity": "raw per-file SHA-256 plus sealed input manifest; these hashes are not Phase6IO HDFS hashes",
        "observedHdfsHashPolicy": "retain Phase6IO.sha256Path values from the run manifest separately; do not substitute raw upload hashes",
        "requiredEvidence": required_evidence,
        "preservesOriginalHdfsManifest": any(path["path"].endswith("hdfs-input-manifest.json") for path in records),
        "files": records,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"files": len(records), "output": str(args.output)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
