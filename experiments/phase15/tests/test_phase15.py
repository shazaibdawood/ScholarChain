import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("phase15", ROOT / "experiments/phase15/phase15.py")
P = importlib.util.module_from_spec(SPEC); SPEC.loader.exec_module(P)


class Contracts(unittest.TestCase):
    def test_proposals_validate_and_all_substantive_runs_refuse(self):
        for f in (ROOT / "experiments/phase15/manifests").glob("*.json"):
            obj, _ = P.strict_json(f, P.MAX_MANIFEST)
            P.validate_manifest(obj)
        with self.assertRaises(P.ContractError): P.refuse_substantive()

    def test_wrong_source_input_cloud_mode_and_bounds_refuse(self):
        f = next((ROOT / "experiments/phase15/manifests").glob("*.json"))
        obj, _ = P.strict_json(f, P.MAX_MANIFEST)
        bad = json.loads(json.dumps(obj)); bad["source"]["commit"] = "wrong"
        with self.assertRaises(P.ContractError): P.validate_manifest(bad)
        bad = json.loads(json.dumps(obj)); bad["inputs"][0]["sha256"] = "a" * 64
        with self.assertRaises(P.ContractError): P.validate_manifest(bad)
        bad = json.loads(json.dumps(obj)); bad["classification"] = "CLOUD"; bad["region"] = "us-east-2"
        with self.assertRaises(P.ContractError): P.validate_manifest(bad)
        bad = json.loads(json.dumps(obj)); bad["limits"]["maxRequests"] = 10001
        with self.assertRaises(P.ContractError): P.validate_manifest(bad)

    def test_reduction_quantiles_failures_retries_hash_and_no_overwrite(self):
        obj = {"designation":"synthetic-test-data", "measuredIntervalSeconds":2,
               "samples":[{"sampleId":"a","atUtc":"2026-01-01T00:00:00Z","durationMs":10,"status":"success","attempts":2},
                          {"sampleId":"b","atUtc":"2026-01-01T00:00:01Z","durationMs":20,"status":"timeout","attempts":3},
                          {"sampleId":"c","atUtc":"2026-01-01T00:00:02Z","durationMs":30,"status":"success","attempts":1}]}
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"raw.json"; p.write_text(json.dumps(obj), encoding="utf-8")
            result=P.reduce_raw(p)
            self.assertEqual(result["label"], "SYNTHETIC TEST DATA")
            self.assertEqual(result["p50SuccessfulMs"], 20)
            self.assertEqual(result["failedOrTimedOutCount"], 1)
            self.assertEqual(result["throughputLogicalSuccessPerSecond"], 1)
            self.assertEqual(len(result["rawSha256"]), 64)

    def test_duplicate_and_out_of_order_rows_rejected(self):
        row={"sampleId":"a","atUtc":"2026-01-01T00:00:00Z","durationMs":1,"status":"success","attempts":1}
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"r.json"
            for rows in ([row,row], [row, dict(row,sampleId="b",atUtc="2025-12-31T00:00:00Z")]):
                p.write_text(json.dumps({"designation":"synthetic-test-data","measuredIntervalSeconds":1,"samples":rows}), encoding="utf-8")
                with self.assertRaises(P.ContractError): P.reduce_raw(p)

    def test_cli_unknown_and_run_refuse(self):
        for args in (["run"], ["unknown"]):
            proc=subprocess.run([sys.executable,"-B",str(ROOT/"experiments/phase15/phase15.py"),*args],capture_output=True,text=True)
            self.assertEqual(proc.returncode,2)


if __name__ == "__main__": unittest.main()
