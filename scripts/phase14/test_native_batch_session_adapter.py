"""Synthetic Session-to-native-archive integration; no cloud or corpus inputs."""
from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts" / "phase12"))
from scripts.phase14 import operations as ops
from experiments.phase15 import native_batch_archive as archive
import native_batch_receipt as producer


def _fixture_case():
    path = ROOT / "tests" / "aws_qualification_repair" / "test_native_batch_producer_adversarial.py"
    spec = importlib.util.spec_from_file_location("native_adapter_fixture", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    case = module.NativeBatchProducerAdversarialTests("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
    case.setUp()
    return case


class FakeS3:
    def __init__(self, objects):
        self.objects = objects
        self.calls = []

    def bind(self, _allowed, _deadline):
        pass

    def aws(self, service, operation, params):
        self.calls.append((service, operation, dict(params)))
        if operation == "GetBucketLocation":
            return ops.AdapterResponse({"LocationConstraint": "us-east-2"})
        if operation == "ListObjectVersions":
            root_id = next(rid for rid, root in self.roots.items()
                           if root["bucket"] == params["bucket"] and root["prefix"] == params["prefix"])
            rows = sorted(self.objects[root_id].items())
            start = 0
            token = params.get("nextToken")
            if token:
                marker = json.loads(base64.urlsafe_b64decode(token.encode() + b"=" * ((4 - len(token) % 4) % 4)))
                start = next(i for i, (key, _item) in enumerate(rows) if key == marker["keyMarker"]) + 1
            page = rows[start:start + params["maxKeys"]]
            truncated = start + len(page) < len(rows)
            versions = [{"Key": key, "VersionId": version, "Size": len(data), "IsLatest": True,
                         "ChecksumSHA256": base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")}
                        for key, (version, data) in page]
            control = {}
            if truncated:
                marker_bytes = json.dumps({"keyMarker": page[-1][0], "versionIdMarker": page[-1][1][0]},
                                          sort_keys=True, separators=(",", ":")).encode()
                control = {"pageToken": base64.urlsafe_b64encode(marker_bytes).decode().rstrip("="),
                           "pageInputKey": "nextToken", "pageOutputKey": "NextToken"}
            return ops.AdapterResponse({"Versions": versions, "DeleteMarkers": [], "IsTruncated": truncated}, native_control=control)
        if operation == "GetObject":
            root_id = next(rid for rid, root in self.roots.items()
                           if root["bucket"] == params["bucket"] and params["key"].startswith(root["prefix"]))
            version, body = self.objects[root_id][params["key"]]
            if version != params["versionId"]:
                raise AssertionError("fake transport received an unlisted version")
            return ops.AdapterResponse({"_ephemeralBytes": body})
        raise AssertionError("unexpected synthetic AWS operation")


class NativeSessionAdapterTests(unittest.TestCase):
    def test_actual_session_adapter_materializes_eleven_contracts_from_fake_versioned_s3(self):
        case = _fixture_case()
        try:
            roots = [
                {"rootId": "source", "bucket": "source-fixture-bucket", "prefix": "fixture/source/", "pathPrefix": "source",
                 "maxObjects": 10, "maxBytes": 250_000, "maxPages": 10, "pageSize": 3, "maxSeconds": 180,
                 "listRecipeIndex": 0, "getRecipeIndex": 1},
                {"rootId": "hadoop", "bucket": "output-fixture-bucket", "prefix": "fixture/hadoop/", "pathPrefix": "hadoop",
                 "maxObjects": 100, "maxBytes": 500_000, "maxPages": 100, "pageSize": 3, "maxSeconds": 180,
                 "listRecipeIndex": 2, "getRecipeIndex": 3},
                {"rootId": "spark", "bucket": "output-fixture-bucket", "prefix": "fixture/spark/", "pathPrefix": "spark",
                 "maxObjects": 100, "maxBytes": 500_000, "maxPages": 100, "pageSize": 3, "maxSeconds": 180,
                 "listRecipeIndex": 4, "getRecipeIndex": 5},
                {"rootId": "steps", "bucket": "output-fixture-bucket", "prefix": "fixture/steps/", "pathPrefix": "steps",
                 "maxObjects": 20, "maxBytes": 500_000, "maxPages": 20, "pageSize": 3, "maxSeconds": 180,
                 "listRecipeIndex": 6, "getRecipeIndex": 7},
            ]
            objects = {root["rootId"]: {} for root in roots}
            refs = []
            for file in case.native.rglob("*"):
                if not file.is_file():
                    continue
                rel = file.relative_to(case.native).as_posix()
                role = "source" if rel in {"hadoop/input-manifest", "configs/hadoop.conf", "configs/spark.json"} else rel.split("/", 1)[0]
                root = next(item for item in roots if item["pathPrefix"] == role)
                key = root["prefix"] + (rel if role == "source" else rel.split("/", 1)[1])
                body = file.read_bytes(); version = "v-" + hashlib.sha256((role + key).encode()).hexdigest()[:16]
                objects[role][key] = (version, body)
                if role == "source":
                    refs.append({"rootId": role, "path": rel, "key": key, "versionId": version,
                                 "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()})
            bounds = {"maxObjects": 300, "maxBytes": 2_000_000, "maxPages": 300, "maxSeconds": 180, "pageSize": 3}
            spec = {"schema": "scholarchain.native-roots-collection.v1", "runId": case.run,
                    "executionId": case.execution, "sourceCommit": case.source["commit"],
                    "candidateSha256": case.source["candidateSha256"], "inputManifestSha256": case.input_hash,
                    "selectedRecordCount": 7, "roots": roots, "directFiles": refs, "bounds": bounds,
                    "planPath": str(case.plan_path), "planSha256": hashlib.sha256(case.plan_path.read_bytes()).hexdigest()}
            recipes = []
            for root in roots:
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "ListObjectVersions",
                    "parameters": {"bucket": root["bucket"], "prefix": root["prefix"], "maxKeys": root["pageSize"]},
                    "maxCalls": root["maxPages"], "maxPages": root["maxPages"], "allowPageToken": True})
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "GetObject",
                    "parameters": {"bucket": root["bucket"], "key": "$nativeBatch:" + root["rootId"]},
                    "maxCalls": root["maxObjects"], "maxPages": 1, "allowPageToken": False})
            for bucket in sorted({root["bucket"] for root in roots}):
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "GetBucketLocation",
                    "parameters": {"bucket": bucket}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
            # Keep the actual list/get recipe positions in the native root descriptors.
            for index, root in enumerate(roots):
                root["listRecipeIndex"], root["getRecipeIndex"] = 2 * index, 2 * index + 1
            row = {"runId": case.run, "executionId": case.execution, "sourceCommit": case.source["commit"],
                   "candidateSha256": case.source["candidateSha256"], "inputManifestSha256": case.input_hash,
                   "hadoopSubmitRecipeIndex": 20, "sparkSubmitRecipeIndex": 21}
            plan = {"jobRuns": [dict(row) for _ in range(3)], "nativeBatches": [spec, spec, spec]}
            request = {"runId": case.run, "cost": {"ledgerSha256": "a" * 64, "cutoffUtc": "2026-11-25T00:00:00Z",
                "grossCeilingCents": 10, "reconciledGrossCents": 0, "residualReserveCents": 10, "maximumRunCents": 10},
                "bounds": {"maxCalls": 1000, "maxBytes": 3_000_000, "maxPages": 500, "maxRows": 300,
                           "maxConcurrency": 1, "maxPolls": 100, "timeoutSeconds": 180},
                "recipes": recipes, "actions": ["collect_emr"], "identity": {"account": "123456789012", "region": "us-east-2"},
                "deployment": {"resources": {"emrClusterId": "j-SYNTHETIC"}},
                "experiment": {"plan": plan}, "dataset": {"snapshotIds": []}}
            roots_by_role = {root["pathPrefix"]: root for root in roots}
            fake = FakeS3(objects); fake.roots = {root["rootId"]: root for root in roots}
            with tempfile.TemporaryDirectory() as temporary:
                output = Path(temporary) / "session"; output.mkdir()
                session = ops.Session(request, {}, output, fake, time.monotonic() + 180,
                    {"s3:GetBucketLocation", "s3:ListObjectVersions", "s3:GetObject"}, time.monotonic, lambda: 0)
                session._identity_result = {"Account": "123456789012", "Arn": "arn:aws:iam::123456789012:role/synthetic", "UserId": "SYNTHETIC"}
                cluster = request["deployment"]["resources"]["emrClusterId"]
                for step, recipe_index in (("s-AAAA", 20), ("s-BBBB", 21)):
                    session._submitted_steps[(cluster, step)] = (recipe_index, 0)
                    session.derived_ids.setdefault(("emr:AddJobFlowSteps", cluster), set()).add(step)
                    session._completed_steps.add((cluster, step))
                result = archive.collect_completed_batch_run(session, spec, job_run_index=0,
                    hadoop_step_id="s-AAAA", spark_step_id="s-BBBB", run_id=case.run,
                    execution_id=case.execution, source_commit=case.source["commit"],
                    candidate_sha256=case.source["candidateSha256"], native_root=Path(temporary) / "joined",
                    archive=Path(temporary) / "archive.zip", receipt=Path(temporary) / "receipt.json", producer=producer)
                self.assertEqual(result["status"], "COMPLETE_LOCAL_ARCHIVE")
                self.assertEqual(result["logicalJobCount"], 11)
                self.assertEqual(len([call for call in fake.calls if call[1] == "GetObject"]), len(objects["source"]) + sum(len(v) for k, v in objects.items() if k != "source"))
                source = next(item for item in roots if item["rootId"] == "source")
                source_key = next(iter(objects["source"]))
                with self.assertRaisesRegex(ops.GateError, "native_batch_get_not_listed_exact_latest_version"):
                    session._native_batch_get(source, source_key, "forged-version")
                with self.assertRaisesRegex(ops.GateError, "native_batch_get_requires_listed_root_version"):
                    session.aws("s3", "GetObject", {"bucket": source["bucket"], "key": source_key,
                        "versionId": next(iter(objects["source"].values()))[0]}, recipe_index=source["getRecipeIndex"])
                with self.assertRaisesRegex(ops.GateError, "native_batch_step_not_exact_submitted_row"):
                    session.native_batch_adapter(job_run_index=0, hadoop_step_id="s-OTHER", spark_step_id="s-BBBB",
                        run_id=case.run, execution_id=case.execution, source_commit=case.source["commit"],
                        candidate_sha256=case.source["candidateSha256"], roots=roots, bounds=bounds)
                with self.assertRaisesRegex(ops.GateError, "native_batch_roots_not_request_bound"):
                    session.native_batch_adapter(job_run_index=0, hadoop_step_id="s-AAAA", spark_step_id="s-BBBB",
                        run_id=case.run, execution_id=case.execution, source_commit=case.source["commit"],
                        candidate_sha256=case.source["candidateSha256"], roots=[dict(roots[0], prefix="outside/")]+roots[1:], bounds=bounds)
                with self.assertRaisesRegex(ops.GateError, "native_batch_listing_requires_registered_root"):
                    session.aws("s3", "ListObjectVersions", {"bucket": source["bucket"], "prefix": "outside/", "maxKeys": 3},
                        recipe_index=source["listRecipeIndex"])
        finally:
            case.tearDown()


if __name__ == "__main__":
    unittest.main()
