from __future__ import annotations

import base64
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import sys
from pathlib import Path
import tempfile
import time
from contextlib import redirect_stdout
from io import StringIO
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
SOURCE = HERE / "campaign_artifact_publish.py"
SPEC = importlib.util.spec_from_file_location("campaign_artifact_publish", SOURCE)
MOD = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(MOD)


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.put_calls = []
        self.get_calls = []
        self.policy_calls = 0
        self.policy_by_bucket = {}
        self.fail_put = False
        self.corrupt_current = False
        self.change_current_version = False
        self.api_calls = []

    def get_bucket_versioning(self, **kwargs):
        self.api_calls.append("get_bucket_versioning")
        return {"Status": "Enabled"}

    def get_bucket_encryption(self, **kwargs):
        self.api_calls.append("get_bucket_encryption")
        return {"ServerSideEncryptionConfiguration": {"Rules": [{"ApplyServerSideEncryptionByDefault": {
            "SSEAlgorithm": "aws:kms", "KMSMasterKeyID": MOD.S3_KMS_ARN}}]}}

    def get_bucket_lifecycle_configuration(self, **kwargs):
        self.api_calls.append("get_bucket_lifecycle_configuration")
        return {"Rules": [{"ID": "expire-disposable-intermediate-only", "Status": "Enabled",
                            "Filter": {"Prefix": "intermediate/"}, "Expiration": {"Days": 14}}]}

    def put_object(self, **kwargs):
        self.api_calls.append("put_object")
        self.put_calls.append(kwargs)
        if self.fail_put:
            raise RuntimeError("simulated single PUT failure")
        key = (kwargs["Bucket"], kwargs["Key"])
        if key in self.objects:
            raise RuntimeError("PreconditionFailed")
        version = f"version-{len(self.put_calls)}"
        raw = kwargs["Body"]
        self.objects[key] = {"VersionId": version, "Body": raw,
                              "ServerSideEncryption": kwargs["ServerSideEncryption"],
                              "SSEKMSKeyId": kwargs["SSEKMSKeyId"]}
        return {"VersionId": version, "ServerSideEncryption": kwargs["ServerSideEncryption"],
                "SSEKMSKeyId": kwargs["SSEKMSKeyId"]}

    def get_object(self, **kwargs):
        self.api_calls.append("get_object")
        self.get_calls.append(kwargs)
        value = self.objects[(kwargs["Bucket"], kwargs["Key"])]
        version = kwargs.get("VersionId", value["VersionId"])
        raw = value["Body"]
        if "VersionId" not in kwargs and self.corrupt_current:
            raw = raw + b"changed"
        if "VersionId" not in kwargs and self.change_current_version:
            version = "unapproved-current"
        return {"VersionId": version, "Body": io.BytesIO(raw),
                "ContentLength": len(raw),
                "ServerSideEncryption": value["ServerSideEncryption"], "SSEKMSKeyId": value["SSEKMSKeyId"]}

    def get_bucket_policy(self, **kwargs):
        self.policy_calls += 1
        return {"Policy": self.policy_by_bucket[kwargs["Bucket"]]}


class FakeSTS:
    def __init__(self, account=MOD.ACCOUNT, arn=MOD.ROLE_PREFIX + "fake-session"):
        self.account, self.arn = account, arn
        self.calls = 0

    def get_caller_identity(self):
        self.calls += 1
        return {"Account": self.account, "Arn": self.arn, "UserId": "AROAFAKE:fake-session"}


class FakeSession:
    def __init__(self, s3=None, sts=None):
        self.s3 = s3 or FakeS3()
        self.sts = sts or FakeSTS()
        self.client_calls = []

    def client(self, name, **kwargs):
        self.client_calls.append((name, kwargs))
        return self.sts if name == "sts" else self.s3


def canonical_policy(document):
    return (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()


class CampaignArtifactPublicationTests(unittest.TestCase):
    def setUp(self):
        self.scope = MOD.build_scope()
        self.scope["status"] = "COORDINATOR_APPROVED_EXACT_PUBLICATION"
        self.scope_raw = json.dumps(self.scope, sort_keys=True, indent=2).encode() + b"\n"
        now = datetime.now(timezone.utc)
        self.approval = {"schema": "scholarchain.phase15-campaign-publication-decision.v1",
                         "decision": "COORDINATOR_APPROVED_ONE_ATTEMPT",
                         "scopeSha256": hashlib.sha256(self.scope_raw).hexdigest(),
                         "account": MOD.ACCOUNT, "region": MOD.REGION, "profile": MOD.PROFILE,
                         "issuedUtc": now.isoformat(), "expiresAtUtc": (now + timedelta(minutes=30)).isoformat(),
                         "maxApiCalls": MOD.MAX_API_CALLS, "maxElapsedSeconds": MOD.MAX_ELAPSED_SECONDS}
        self.approval_raw = json.dumps(self.approval, sort_keys=True).encode()
        self.temp = tempfile.TemporaryDirectory(dir=MOD.OWNER_ROOT)
        self.synthetic_tempdirs = []
        self.receipt = Path(self.temp.name) / "attempt" / "receipt.json"
        self.session = FakeSession()

    def tearDown(self):
        self.temp.cleanup()
        for tempdir in self.synthetic_tempdirs:
            tempdir.cleanup()

    def run_publish(self, session=None):
        with patch.dict(os.environ, {"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED": "YES"}):
            return MOD.execute(self.scope, self.approval, self.scope_raw, self.approval_raw,
                               self.receipt, session or self.session)

    def make_runtime_ops_prefix_binding(self, module=MOD):
        path = Path(self.temp.name) / "runtime-prefix-binding.actual-copy-test-only.json"
        actual = module.RUNTIME_OPS_PREFIX_BINDING_PATH.read_bytes()
        path.write_bytes(actual)
        binding = json.loads(actual)
        return path,binding


    def make_bootstrap_metadata_fixture(self, module=MOD):
        """Explicitly synthetic consumer-shape fixtures; never publication authority."""
        prefix_path, planned = self.make_runtime_ops_prefix_binding(module)
        bucket = planned["bucket"]
        prefix = planned["runtimePrefix"]
        fake = "1" * 64
        artifacts = [
            {"path":module.RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeJdk"],"uri":f"s3://{bucket}/archives/jdk",
             "versionId":"SYNTHETIC-TEST-ONLY-jdk","sha256":fake,"bytes":123,"kind":"archive"},
            {"path":module.RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeSpark"],"uri":f"s3://{bucket}/archives/spark",
             "versionId":"SYNTHETIC-TEST-ONLY-spark","sha256":"2"*64,"bytes":234,"kind":"archive"},
            {"path":module.RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeYarn"],"uri":f"s3://{bucket}/archives/yarn",
             "versionId":"SYNTHETIC-TEST-ONLY-yarn","sha256":"3"*64,"bytes":345,
             "kind":"yarnArchive","format":"zip","jarRoot":True,"jarCount":41},
            {"path":module.RUNTIME_MANIFEST_ARTIFACT_PATHS["runtimeCodeRoot"],
             "uri":f"s3://{bucket}/archives/code-root","versionId":"SYNTHETIC-TEST-ONLY-code-root",
             "sha256":module.PRECLUSTER_CODE_ROOT_SHA256,"bytes":module.PRECLUSTER_CODE_ROOT_BYTES,"kind":"file"},
        ]
        package_specs = {
            "stageManifest": (fake,"phase6-stage-manifest.json"),
            "stageTool": (module.RUNTIME_OPS_TOOLS[0]["sha256"],"stage_hdfs_bundle.py"),
            "evidenceExporter": (module.RUNTIME_OPS_TOOLS[1]["sha256"],"export_hdfs_evidence.py"),
            "submitWrapper": (module.RUNTIME_OPS_TOOLS[2]["sha256"],"submit_yarn_smoke_with_evidence.sh"),
        }
        package = {role:{"uri":f"{prefix}/sha256/{digest}/{name}",
                         "versionId":f"SYNTHETIC-TEST-ONLY-{role}","sha256":digest}
                   for role,(digest,name) in package_specs.items()}
        runtime = {"sealedDeploymentManifest":True,"account":module.ACCOUNT,"region":module.REGION,
                   "bucket":bucket,"runtimePrefix":prefix,"artifacts":artifacts,
                   "jdkRelease":"17.0.20.1+1","jdkSha256":fake,"customSparkArchiveSha256":"2"*64,
                   "yarnArchiveSha256":"3"*64,"bundleSha256":fake,"configSha256":fake,
                   "inputManifestSha256":fake,"sourceManifestSha256":fake,"resolutionSha256":fake,
                   "policySha256":fake,"buildManifestSha256":fake,"codeRootSha256":module.PRECLUSTER_CODE_ROOT_SHA256,
                   "javaModuleOptions":["--add-opens=java.base/java.lang=ALL-UNNAMED"],
                   "phase6OperationalPackage":package}
        stage = {"account":module.ACCOUNT,"region":module.REGION,"bucket":bucket,
                 "runId":planned["bootstrapRunId"],"hdfsRoot":"hdfs:///data/SYNTHETIC-TEST-ONLY",
                 "runtimePrefix":prefix,"objects":[{"role":"synthetic-test-only"}]}
        refs = {
            "runtime-jdk": {"uri":artifacts[0]["uri"],"versionId":artifacts[0]["versionId"],"sha256":artifacts[0]["sha256"],"bytes":artifacts[0]["bytes"]},
            "runtime-spark-yarn": {"uri":artifacts[1]["uri"],"versionId":artifacts[1]["versionId"],"sha256":artifacts[1]["sha256"],"bytes":artifacts[1]["bytes"]},
            "runtime-yarn-jars": {"uri":artifacts[2]["uri"],"versionId":artifacts[2]["versionId"],"sha256":artifacts[2]["sha256"],"bytes":artifacts[2]["bytes"]},
            "qualified-runtime-code-root-zip": {"uri":artifacts[3]["uri"],"versionId":artifacts[3]["versionId"],"sha256":artifacts[3]["sha256"],"bytes":artifacts[3]["bytes"]},
        }
        return prefix_path, planned, runtime, stage, refs


    def load_actual_preplan_role_fixture(self,module,label):
        fixture_root=HERE/"fixtures"/"actual-preplan-bundles-encoded"
        decoded_root=Path(tempfile.mkdtemp(prefix=f"actual-preplan-{label}-decoded-test-only-",dir=self.temp.name))
        def decode(relative):
            text=(fixture_root/relative).read_text(encoding="ascii")
            raw=base64.b64decode(text.strip(),validate=True)
            target=decoded_root/relative.with_suffix("");target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(raw)
            return raw
        manifest_raw=decode(Path("MANIFEST.json.b64"))
        self.assertEqual(hashlib.sha256(manifest_raw).hexdigest(),"dff5286a484be4857ec2d2a5fcfe23eac1d9bf0aa252dbe3e6275fab7c18efb2")
        manifest=json.loads(manifest_raw)
        self.assertEqual(manifest.get("schema"),"scholarchain.real-preplan-seven-role-test-inputs.v1")
        self.assertEqual(manifest.get("status"),"BYTE_IDENTICAL_REAL_PRODUCER_FIXTURES_NOT_PUBLIC_PREPARE_PASS_OR_EXECUTION_AUTHORITY")
        case=next((x for x in manifest["cases"] if x.get("label")==label),None)
        self.assertIsNotNone(case)
        payloads={}
        for record in case["files"]:
            role=record["role"]
            filename=module.PHASE6_METADATA_ROLE_FILES[role]
            self.assertEqual(Path(record["path"]).name,filename)
            raw=decode(Path(label)/(filename+".b64"))
            self.assertEqual(len(raw),record["bytes"],role)
            self.assertEqual(hashlib.sha256(raw).hexdigest(),record["sha256"],role)
            payloads[role]=raw
        self.assertEqual(tuple(payloads),module.PHASE6_METADATA_PROFILES["phase6-preplan-inputs"])
        return case["runId"],payloads

    def make_metadata_inventory_fixture(self,module=MOD,profile="phase6-preplan-inputs",run_id=None,input_manifest_payload=None,role_payloads=None):
        metadata_tmp=tempfile.TemporaryDirectory(prefix="canonical-metadata-owner-synthetic-test-only-")
        self.synthetic_tempdirs.append(metadata_tmp)
        metadata_root=Path(metadata_tmp.name)
        module.PHASE6_METADATA_INVENTORY_ROOT=metadata_root
        inventory_path=None
        planned,_=module._phase6_planned_binding()
        run_id=run_id or planned["bootstrapRunId"]
        materialized_tmp=tempfile.TemporaryDirectory(prefix="materialized-synthetic-test-only-")
        self.synthetic_tempdirs.append(materialized_tmp)
        profile_root=Path(materialized_tmp.name)/profile/run_id
        profile_root.mkdir(parents=True)
        objects=[]
        role_payloads=role_payloads or {}
        static_tool_by_role={"stageTool":module.RUNTIME_OPS_TOOLS[0],"evidenceExporter":module.RUNTIME_OPS_TOOLS[1],"submitWrapper":module.RUNTIME_OPS_TOOLS[2]}
        for role in module.PHASE6_METADATA_PROFILES[profile]:
            if profile=="phase6-operational-tools" and role in static_tool_by_role:
                spec=static_tool_by_role[role];objects.append({"role":role,"sha256":spec["sha256"],"bytes":spec["bytes"]});continue
            if role in role_payloads:
                payload=role_payloads[role]
            elif role=="inputManifest":
                if input_manifest_payload is not None:
                    payload=input_manifest_payload
                else:
                    records=[]
                    for source_role in ("dblp-input","openalex-input","crossref-input","orcid-input"):
                        records.append({"role":source_role,"uri":f"s3://synthetic-source/{source_role}","versionId":"SYNTHETIC-TEST-ONLY",
                            "sha256":"a"*64,"bytes":17,"sidecarUri":f"s3://synthetic-sidecar/{source_role}",
                            "sidecarVersionId":"SYNTHETIC-TEST-ONLY","sidecarSha256":"b"*64,"sidecarBytes":19})
                    payload=json.dumps({"schemaVersion":1,"recordType":"scholarchain-phase4-input-closure-v1","runId":run_id,
                        "sourceSelection":"synthetic maintained Phase4 closure fixture","inputs":records},sort_keys=True).encode()+b"\n"
            elif role=="pairSelector": payload=b"SYNTHETIC-TEST-ONLY-UNACCEPTED-SELECTOR\n"
            elif role=="sparkConfigTemplate":
                run_prefix=f"hdfs:///scholarchain/phase6/{run_id}"
                policy_digest=hashlib.sha256((profile_root/module.PHASE6_METADATA_ROLE_FILES["policyFile"]).read_bytes()).hexdigest()
                build_digest=hashlib.sha256((profile_root/module.PHASE6_METADATA_ROLE_FILES["buildFile"]).read_bytes()).hexdigest()
                payload=json.dumps({"buildHash":build_digest,"buildPath":"build.sbt","checkpointDir":run_prefix+"/checkpoints",
                    "codeHash":"395f6bfb0e93c8d7e70e201ef10a5da821613269009b4d441aee443dc7d4b6a8","codeRoot":"code/scala",
                    "endYear":2027,"eventLogDir":run_prefix+"/events","inputManifestPath":run_prefix+"/input/input-manifest.json",
                    "maxCommunityIterations":20,"maxComponentIterations":100,"maxEvidencePerEdge":32,"maxFrontierRows":1000000,
                    "maxKCoreIterations":100,"maxPathHops":8,"missingYearPolicy":"exclude-temporal-retain-lineage",
                    "nativeGraphRoot":f"hdfs:///scholarchain/phase4/outputs/run={run_id}/snapshot=dblp-prefix-2026-11-01-compatible-selection/graph-export/schema_version=1",
                    "outputRoot":run_prefix+"/output","partitions":8 if run_id==module._phase6_planned_binding()[0]["bootstrapRunId"] else 20,
                    "policyHash":policy_digest,"policyPath":"phase5-policy.conf","policyVersion":"phase5-provisional-v4",
                    "resolutionHash":"unavailable","resolutionPath":run_prefix+"/input/resolution.json","runId":run_id,
                    "selectedQueries":[],"sourceHash":"unavailable","sourceSnapshot":"dblp-prefix-2026-11-01-compatible-selection",
                    "startYear":1900,"windows":[{"label":"full-input-years","startYear":1900,"endYear":2027}]},sort_keys=True).encode()+b"\n"
            elif role=="hadoopConfig": payload=json.dumps({"runId":"synthetic-test-only","snapshot":"synthetic","dblpInput":"s3://synthetic","outputRoot":"s3://synthetic","schemaVersion":1,"featureVersion":"synthetic","policyVersion":"synthetic","maxBlockSize":1,"maxTeamSize":1,"partitions":1,"compression":False,"openAlexInput":"s3://synthetic","crossrefInput":"s3://synthetic","orcidInput":"s3://synthetic","maxInputBytes":1,"maxRecords":1,"maxRecordBytes":1,"splitBytes":1,"observedAt":"synthetic","inputManifest":"synthetic","dblpSidecar":"synthetic","openAlexSidecar":"synthetic","crossrefSidecar":"synthetic","orcidSidecar":"synthetic"},sort_keys=True).encode()+b"\n"
            elif role=="executionBindingTemplate": payload=b"{}\n"
            elif role in module.PHASE6_METADATA_JSON_ROLES: payload=json.dumps({"schema":"synthetic-test-only.v1","role":role},sort_keys=True).encode()+b"\n"
            else: payload=("SYNTHETIC-TEST-ONLY\n"+role).encode()
            target=profile_root/module.PHASE6_METADATA_ROLE_FILES[role]
            if role!="pairSelector": target.write_bytes(payload)
            objects.append({"role":role,"sha256":hashlib.sha256(payload).hexdigest(),"bytes":len(payload)})
        inventory={"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
            "profile":profile,"account":module.ACCOUNT,"region":module.REGION,
            "bucket":f"scholarchain-course-artifacts-{module.ACCOUNT}","runtimePrefix":planned["runtimePrefix"],
            "runId":run_id,"sourceCommit":"a"*40,"clusterId":None,"planSha256":None,"objects":objects}
        if any(row["role"]=="executionBindingTemplate" for row in objects) and "executionBindingTemplate" not in role_payloads:
            input_row=next(row for row in objects if row["role"]=="inputManifest")
            config_path=profile_root/module.PHASE6_METADATA_ROLE_FILES["sparkConfigTemplate"]
            binding={"schema":"scholarchain.native-execution-binding.v1","sourceCommit":module.PHASE6_APP_SOURCE_COMMIT,
                "candidateSha256":module.PHASE6_APP_CANDIDATE_SHA256,"inputManifestSha256":input_row["sha256"],
                "configSha256":hashlib.sha256(config_path.read_bytes()).hexdigest(),"executionId":"synthetic-test-only",
                "runId":run_id,"inputManifestPath":"synthetic-test-only/input-manifest.json"}
            payload=json.dumps(binding,sort_keys=True).encode()+b"\n"
            binding_path=profile_root/module.PHASE6_METADATA_ROLE_FILES["executionBindingTemplate"]
            binding_path.write_bytes(payload)
            next(row for row in objects if row["role"]=="executionBindingTemplate").update(sha256=hashlib.sha256(payload).hexdigest(),bytes=len(payload))
        metadata_root.mkdir(parents=True,exist_ok=True)
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n"
        digest=hashlib.sha256(raw).hexdigest()
        inventory_path=metadata_root/f"{profile}.{digest}.json"
        inventory_path.write_bytes(raw)
        return inventory_path,profile_root,hashlib.sha256(raw).hexdigest(),inventory


    def make_native_stage_manifest_fixture(self,module,run_id):
        label="A3" if run_id==module._phase6_planned_binding()[0]["bootstrapRunId"] else "B3"
        fixture_run_id,role_payloads=self.load_actual_preplan_role_fixture(module,label)
        self.assertEqual(fixture_run_id,run_id)
        preplan_path,preplan_materialized,preplan_sha,preplan_inventory=self.make_metadata_inventory_fixture(
            module,"phase6-preplan-inputs",run_id,role_payloads=role_payloads)
        with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",preplan_path.parent),\
             patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",preplan_materialized.parents[1]):
            preplan_scope=module.build_phase6_metadata_scope(preplan_path,preplan_sha,"phase6-preplan-inputs")
        preplan_objects=preplan_scope["objects"]
        stage_tmp=tempfile.TemporaryDirectory(prefix=f"native-stage-{label}-test-only-")
        self.synthetic_tempdirs.append(stage_tmp);root=Path(stage_tmp.name)
        receipt_root=root/"receipts";receipt_root.mkdir()
        object_root=root/"materialized"
        profile_root=object_root/"phase6-native-stage-manifest"/run_id;profile_root.mkdir(parents=True)
        bucket=f"scholarchain-course-artifacts-{module.ACCOUNT}"
        receipt_rows=[]
        for item in preplan_objects:
            version="SYNTHETIC-TEST-ONLY-"+item["role"]
            receipt_rows.append({"role":item["role"],"uri":item["uri"],"versionId":version,"currentVersionId":version,
                "sha256":item["sha256"],"currentSha256":item["sha256"],"readbackSha256":item["sha256"],
                "bytes":item["bytes"],"currentBytes":item["bytes"],"readbackBytes":item["bytes"],
                "putStatus":"SUCCEEDED","readbackStatus":"PASS"})
        receipt={"schema":module.RUNTIME_BATCH_RECEIPT_SCHEMA,"status":"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN",
            "batchKind":module.PHASE6_METADATA_BATCH_KIND,"metadataProfile":"phase6-preplan-inputs",
            "account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,"objects":receipt_rows}
        receipt_raw=json.dumps(receipt,sort_keys=True,indent=2).encode()+b"\n"
        receipt_path=receipt_root/f"phase6-preplan-inputs.{run_id}.receipt.actual.json";receipt_path.write_bytes(receipt_raw)
        preplan_by_role={row["role"]:row for row in receipt_rows}
        root_hdfs=f"hdfs:///scholarchain/phase6/{run_id}"
        stage_spec=(("phase6-input-manifest","inputManifest","input/input-manifest.json"),
                    ("phase6-policy-file","policyFile","input/phase5-policy.conf"),
                    ("phase6-build-file","buildFile","input/build.sbt"))
        staged=[]
        for stage_role,preplan_role,relative in stage_spec:
            row=preplan_by_role[preplan_role]
            staged.append({"role":stage_role,"uri":row["uri"],"versionId":row["versionId"],
                "destination":root_hdfs+"/"+relative,"relativePath":relative,"sha256":row["sha256"],"bytes":row["bytes"]})
        document={"schemaVersion":1,"mode":"phase4-exact-version-hdfs-stage","account":module.ACCOUNT,
            "region":module.REGION,"bucket":bucket,"runId":run_id,"hdfsRoot":root_hdfs,
            "maxTotalBytes":2*1024**3,"objects":staged}
        payload=json.dumps(document,sort_keys=True,indent=2).encode()+b"\n"
        target=profile_root/module.PHASE6_METADATA_ROLE_FILES["nativeStageManifest"];target.write_bytes(payload)
        inventory={"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
            "profile":"phase6-native-stage-manifest","account":module.ACCOUNT,"region":module.REGION,
            "bucket":bucket,"runtimePrefix":module._phase6_planned_binding()[0]["runtimePrefix"],"runId":run_id,
            "sourceCommit":"a"*40,"clusterId":None,"planSha256":None,
            "receiptBindings":{"preplanInputsReceiptSha256":hashlib.sha256(receipt_raw).hexdigest()},
            "objects":[{"role":"nativeStageManifest","sha256":hashlib.sha256(payload).hexdigest(),"bytes":len(payload)}]}
        inventory_raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n"
        inventory_root=root/"inventories";inventory_root.mkdir()
        digest=hashlib.sha256(inventory_raw).hexdigest()
        inventory_path=inventory_root/f"phase6-native-stage-manifest.{digest}.json";inventory_path.write_bytes(inventory_raw)
        return inventory_path,digest,receipt_root,object_root,profile_root,document,inventory

    def make_dblp_sidecar_inventory_fixture(self,module,run_id,sidecar_path=None,sidecar_spec=None):
        inv_tmp=tempfile.TemporaryDirectory(prefix="dblp-sidecar-inventory-synthetic-test-only-")
        self.synthetic_tempdirs.append(inv_tmp)
        inv_root=Path(inv_tmp.name)
        module.PHASE6_METADATA_INVENTORY_ROOT=inv_root
        spec=sidecar_spec or module.PHASE4_DBLP_SIDECAR_BY_RUN[run_id]
        source=sidecar_path or (module.PHASE4_DBLP_SIDECAR_SOURCE_ROOT/f"dblp-{spec['count']}.metadata.provenance.json")
        inventory={"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
            "profile":"phase4-dblp-sidecar","account":module.ACCOUNT,"region":module.REGION,
            "bucket":f"scholarchain-course-artifacts-{module.ACCOUNT}","runtimePrefix":module._phase6_planned_binding()[0]["runtimePrefix"],
            "runId":run_id,"sourceCommit":"575152fc62f576889cc2e0fbfdc876830c6ca5f0","clusterId":None,"planSha256":None,
            "objects":[{"role":"dblpSidecar","sha256":hashlib.sha256(source.read_bytes()).hexdigest(),"bytes":source.stat().st_size}]}
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";digest=hashlib.sha256(raw).hexdigest()
        path=inv_root/f"phase4-dblp-sidecar.{digest}.json";path.write_bytes(raw)
        return path,digest,inventory,inv_root

    def make_bootstrap_pair_inventory_fixture(self,module=MOD):
        """Synthetic two-round stage then runtime metadata receipt DAG."""
        _,planned,runtime,stage,_=self.make_bootstrap_metadata_fixture(module)
        refs=module.load_current_bootstrap_archive_refs()
        name_to_role={module.RUNTIME_MANIFEST_ARTIFACT_NAMES["runtimeJdk"]:"runtime-jdk",module.RUNTIME_MANIFEST_ARTIFACT_NAMES["runtimeSpark"]:"runtime-spark-yarn",module.RUNTIME_MANIFEST_ARTIFACT_NAMES["runtimeYarn"]:"runtime-yarn-jars",module.RUNTIME_MANIFEST_ARTIFACT_NAMES["runtimeCodeRoot"]:"qualified-runtime-code-root-zip"}
        for row in runtime["artifacts"]: row.update(refs[name_to_role[Path(row["path"]).name]])
        runtime["jdkSha256"]=refs["runtime-jdk"]["sha256"]; runtime["customSparkArchiveSha256"]=refs["runtime-spark-yarn"]["sha256"]
        runtime["yarnArchiveSha256"]=refs["runtime-yarn-jars"]["sha256"]; runtime["codeRootSha256"]=refs["qualified-runtime-code-root-zip"]["sha256"]
        root=Path(tempfile.mkdtemp(prefix="bootstrap-docs-synthetic-two-rounds-",dir=self.temp.name))
        bucket=f"scholarchain-course-artifacts-{module.ACCOUNT}"; prefix=planned["runtimePrefix"]
        def inv(profile,rows,role,doc):
            path=None; raw=json.dumps({"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED","profile":profile,"account":module.ACCOUNT,"region":module.REGION,"bucket":bucket,"runtimePrefix":prefix,"runId":planned["bootstrapRunId"],"sourceCommit":"a"*40,"clusterId":None,"planSha256":None,"objects":rows},sort_keys=True,indent=2).encode()+b"\n"; path=root/f"{profile}.{hashlib.sha256(raw).hexdigest()}.json"; path.write_bytes(raw); return path,hashlib.sha256(raw).hexdigest()
        def receipt(role,sha,size,uri): return {"role":role,"sha256":sha,"bytes":size,"uri":uri,"versionId":f"SYNTHETIC-TEST-ONLY-{role}","currentVersionId":f"SYNTHETIC-TEST-ONLY-{role}","readbackSha256":sha,"readbackBytes":size,"currentSha256":sha,"currentBytes":size,"putStatus":"SUCCEEDED","readbackStatus":"PASS"}
        stage_root=root/"phase6-stage-manifest"; stage_root.mkdir(); stage_payload=json.dumps(stage,sort_keys=True,indent=2).encode()+b"\n"; (stage_root/module.PHASE6_METADATA_ROLE_FILES["stageManifest"]).write_bytes(stage_payload)
        stage_row={"role":"stageManifest","sha256":hashlib.sha256(stage_payload).hexdigest(),"bytes":len(stage_payload)}
        stage_inv,stage_inv_sha=inv("phase6-stage-manifest",[stage_row],"stageManifest",stage)
        keybase=prefix.removeprefix(f"s3://{bucket}/"); stage_uri=f"s3://{bucket}/{keybase}/sha256/{stage_row['sha256']}/phase6-stage-manifest.json"
        stage_rec={"schema":module.RUNTIME_BATCH_RECEIPT_SCHEMA,"status":"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN","batchKind":module.PHASE6_METADATA_BATCH_KIND,"metadataProfile":"phase6-stage-manifest","account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,"objects":[receipt("stageManifest",stage_row["sha256"],stage_row["bytes"],stage_uri)]}
        stage_rec_path=root/"stage.receipt.test-only.json"; stage_rec_raw=json.dumps(stage_rec,sort_keys=True).encode(); stage_rec_path.write_bytes(stage_rec_raw)
        package={"stageManifest":{"uri":stage_uri,"versionId":stage_rec["objects"][0]["versionId"],"sha256":stage_row["sha256"]}}; tool_rows=[]
        for role,spec,name in zip(("stageTool","evidenceExporter","submitWrapper"),module.RUNTIME_OPS_TOOLS,("stage_hdfs_bundle.py","export_hdfs_evidence.py","submit_yarn_smoke_with_evidence.sh")):
            uri=f"s3://{bucket}/{keybase}/sha256/{spec['sha256']}/{name}"; tool_rows.append(receipt(role,spec["sha256"],spec["bytes"],uri)); package[role]={"uri":uri,"versionId":f"SYNTHETIC-TEST-ONLY-{role}","sha256":spec["sha256"]}
        tools_rec={"schema":module.RUNTIME_BATCH_RECEIPT_SCHEMA,"status":"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN","batchKind":module.RUNTIME_OPS_TOOLS_BATCH_KIND,"account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,"objects":tool_rows}
        tools_rec_path=root/"tools.receipt.test-only.json"; tools_raw=json.dumps(tools_rec,sort_keys=True).encode(); tools_rec_path.write_bytes(tools_raw)
        runtime["phase6OperationalPackage"]=package
        run_root=root/"phase6-runtime-manifest";run_root.mkdir(); runtime_payload=json.dumps(runtime,sort_keys=True,indent=2).encode()+b"\n"; (run_root/module.PHASE6_METADATA_ROLE_FILES["runtimeManifest"]).write_bytes(runtime_payload)
        runtime_inv={"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED","profile":"phase6-runtime-manifest","account":module.ACCOUNT,"region":module.REGION,"bucket":bucket,"runtimePrefix":prefix,"runId":planned["bootstrapRunId"],"sourceCommit":"a"*40,"clusterId":None,"planSha256":None,"receiptBindings":{"stageManifestReceiptSha256":hashlib.sha256(stage_rec_raw).hexdigest(),"operationalToolsReceiptSha256":hashlib.sha256(tools_raw).hexdigest()},"objects":[{"role":"runtimeManifest","sha256":hashlib.sha256(runtime_payload).hexdigest(),"bytes":len(runtime_payload)}]}
        raw=json.dumps(runtime_inv,sort_keys=True,indent=2).encode()+b"\n"; path=root/f"phase6-runtime-manifest.{hashlib.sha256(raw).hexdigest()}.json"; path.write_bytes(raw)
        return path,root,hashlib.sha256(raw).hexdigest(),stage_rec_path,tools_rec_path

    def make_runtime_inventory_fixture(self):
        root = Path(self.temp.name) / "runtime-inventory-fixture"
        root.mkdir()
        selected = []
        aux_manifest_sources = []
        for repo_path, (role, bucket_class) in MOD.RUNTIME_NINE_ROLE_BY_REPO_PATH.items():
            name = repo_path.rsplit("/", 1)[-1]
            path = root / name
            payload = ("synthetic-runtime-test:" + role + "\n").encode()
            path.write_bytes(payload)
            digest = hashlib.sha256(payload).hexdigest()
            blob = hashlib.sha1(role.encode("utf-8")).hexdigest()
            row = {"role": "auxiliary-input", "bucketClass": bucket_class, "sourcePath": str(path),
                   "bytes": len(payload), "sha256": digest,
                   "proposedKey": ("artifacts/" if bucket_class == "artifacts" else "")
                       + f"phase15/campaign-preparation/sha256/{digest}/{name}",
                   "publicationState": "LOCAL_BYTES_VERIFIED_NOT_PUBLISHED", "versionId": None,
                   "sourceRepoPath": repo_path, "sourceHead": "e52ab7b7fa63599c1d4d865f506d2579d74fbe61",
                   "gitBlob": blob}
            selected.append(row)
            aux_manifest_sources.append({"repoPath": repo_path, "head": row["sourceHead"], "gitBlob": blob,
                                          "taskPath": str(path), "bytes": len(payload), "sha256": digest})
        for filename, (role, bucket_class) in MOD.RUNTIME_NINE_ROLE_BY_RUNTIME_NAME.items():
            path = root / filename
            payload = ("synthetic-runtime-test:" + role + "\n").encode()
            path.write_bytes(payload)
            digest = hashlib.sha256(payload).hexdigest()
            selected.append({"role": "runtime-archive", "bucketClass": bucket_class, "sourcePath": str(path),
                "bytes": len(payload), "sha256": digest,
                "proposedKey": f"artifacts/phase15/campaign-preparation/sha256/{digest}/{filename}",
                "publicationState": "LOCAL_BYTES_VERIFIED_NOT_PUBLISHED", "versionId": None,
                "runtimeManifestPath": filename})
        excluded_data = [
            ("auxiliary-input", "artifacts", r"C:\s6lc261114\target\producer-input-iam-owner-20261126-01\canonical-inputs\dataset-manifest.yaml", "sourceRepoPath", "datasets/dataset-manifest.yaml"),
            ("runtime-archive", "artifacts", r"C:\Users\shaza\GitHub\UIC\CS 441\ScholarChain\experiments\phase6\ohio-candidate-20261112\runtime-code-root.zip", "runtimeManifestPath", "runtime-code-root.zip"),
            ("emr-bootstrap-script", "artifacts", r"C:\s6lc261114\scripts\phase6\emr\ohio-candidate-20261112\bootstrap_publication_complete.sh", None, None),
        ]
        # Use deterministic rows for the fixture; these paths are never opened.
        excluded=[]
        for index, (role, bucket_class, source_path, field, suffix) in enumerate(excluded_data):
            marker = hashlib.sha256(f"synthetic excluded {index}".encode()).hexdigest()
            row={"role":role,"bucketClass":bucket_class,"sourcePath":source_path,"bytes":index+1,
                 "sha256":marker,"proposedKey":f"artifacts/phase15/campaign-preparation/sha256/{marker}/excluded-{index}",
                 "publicationState":"LOCAL_BYTES_VERIFIED_NOT_PUBLISHED","versionId":None}
            if field is not None:
                row[field] = suffix
            if index == 0:
                row.update(sourceRepoPath="datasets/dataset-manifest.yaml",
                           sourceHead="e52ab7b7fa63599c1d4d865f506d2579d74fbe61",
                           gitBlob=hashlib.sha1(b"synthetic excluded dataset manifest").hexdigest())
                aux_manifest_sources.append({"repoPath":row["sourceRepoPath"],"head":row["sourceHead"],
                    "gitBlob":row["gitBlob"],"taskPath":row["sourcePath"],"bytes":row["bytes"],"sha256":row["sha256"]})
            excluded.append(row)
        all_rows = selected + excluded
        aux_manifest = root / "canonical-auxiliary.json"
        aux = {"sourceHead":"e52ab7b7fa63599c1d4d865f506d2579d74fbe61",
               "verifiedSidecarPairs":["openalex","crossref","orcid"],"sources":aux_manifest_sources}
        aux_manifest.write_text(json.dumps(aux,sort_keys=True),encoding="utf-8")
        parent_path = root / "parent.json"
        parent = {"schema":"scholarchain.runtime-first-publication-data-manifest.v1",
            "status":"PREPARED_EXISTING_BYTES_NOT_AUTHORIZED",
            "scope":{"purpose":"Finite first-batch inventory of existing auxiliary captures/sidecars and local runtime archives. No publication or runtime activation is authorized.",
                "candidateObjectCount":12,"candidateBytes":642205313,"maxObjectBytes":231989229,
                "maxReadbackStreamBytes":642205313,"candidateBucketClasses":{"raw":3,"artifacts":9},
                "publicationAction":"NONE","versionIds":"null until an actual publication receipt exists"},
            "auxiliaryInputManifest":{"path":str(aux_path:=aux_manifest),"sha256":hashlib.sha256(aux_path.read_bytes()).hexdigest(),
                "sourceHead":"e52ab7b7fa63599c1d4d865f506d2579d74fbe61","verifiedSidecarPairs":["openalex","crossref","orcid"]},
            "candidateObjects":all_rows}
        parent_path.write_text(json.dumps(parent,sort_keys=True),encoding="utf-8")
        parent_sha=hashlib.sha256(parent_path.read_bytes()).hexdigest()
        total=sum(x["bytes"] for x in selected); maximum=max(x["bytes"] for x in selected)
        preflight=7
        derived_path=root/"derived.json"
        derived={"schema":"scholarchain.runtime-first-nine-inventory.v1",
            "status":"PREPARED_LOCAL_DERIVATION_NOT_EXECUTION_AUTHORITY",
            "parentInventory":{"path":str(parent_path),"sha256":parent_sha},
            "candidateObjects":selected,"excludedFromThisBatch":excluded,
            "scope":{"objectCount":9,"uploadBytes":total,"fullReadbackBytes":2*total,
                "readbackBytesWithOneSentinelPerGet":2*total+2*len(selected),"maxObjectBytes":maximum,
                "apiCallsIfExistingSevenPreflightReused":preflight+3*len(selected),
                "putCalls":len(selected),"getCalls":2*len(selected),"preflightCalls":preflight},
            "versionIdsInvented":False,"actualPublicationStatus":None,
            "preserveCorpusReceiptSha256":MOD.RUNTIME_CORPUS_RECEIPT_SHA256,
            "noRepublicationOfCorpusOrEcr":True,"awsCalls":0}
        derived_path.write_text(json.dumps(derived,sort_keys=True),encoding="utf-8")
        derived_sha=hashlib.sha256(derived_path.read_bytes()).hexdigest()
        patches=patch.multiple(MOD,RUNTIME_PARENT_MANIFEST_PATH=parent_path,RUNTIME_PARENT_MANIFEST_SHA256=parent_sha,
            RUNTIME_NINE_INVENTORY_PATH=derived_path,RUNTIME_NINE_INVENTORY_SHA256=derived_sha,
            _safe_projection_buckets=lambda:{"raw":"scholarchain-course-raw-001531385091",
                                             "artifacts":"scholarchain-course-artifacts-001531385091"},
            _execution_context_bindings=lambda:{"syntheticTestOnly":True})
        return patches, derived, selected

    def test_runtime_scope_is_closed_over_exact_first_nine_roles_and_large_stream_bounds(self):
        patches, derived, _ = self.make_runtime_inventory_fixture()
        with patches:
            scope = MOD.build_runtime_scope()
            self.assertEqual(scope["schema"], MOD.RUNTIME_BATCH_SCOPE_SCHEMA)
            self.assertEqual(scope["batchKind"], "first-runtime-nine")
            self.assertEqual([x["role"] for x in scope["objects"]], list(MOD.RUNTIME_NINE_ROLES))
            self.assertEqual(scope["limits"]["maxObjects"], 9)
            self.assertEqual(scope["limits"]["maxTotalAwsApiCalls"], 34)
            self.assertEqual(scope["limits"]["exactPutCalls"], 9)
            self.assertEqual(scope["limits"]["exactVersionGetCalls"], 9)
            self.assertEqual(scope["limits"]["currentObjectGetCalls"], 9)
            self.assertEqual(scope["limits"]["bucketVersioningCalls"]
                             + scope["limits"]["bucketEncryptionCalls"]
                             + scope["limits"]["bucketLifecycleCalls"]
                             + scope["limits"]["stsCalls"], 7)
            self.assertEqual(scope["limits"]["maxUploadBytes"], derived["scope"]["uploadBytes"])
            self.assertEqual(scope["limits"]["maxReadbackBytes"], 2 * derived["scope"]["uploadBytes"] + 18)
            self.assertEqual(scope["limits"]["maxReadbackBytes"], derived["scope"]["readbackBytesWithOneSentinelPerGet"])
            self.assertLessEqual(max(x["bytes"] for x in scope["objects"]), scope["limits"]["maxObjectBytes"])
            self.assertFalse(scope["personalHumanApproval"])
            self.assertEqual(scope["status"], "PREPARED_NOT_AUTHORIZED")
            self.assertEqual(scope["sourceEvidence"]["preservedCorpusReceiptSha256"], MOD.RUNTIME_CORPUS_RECEIPT_SHA256)

    def test_runtime_scope_does_not_require_blanket_policy_freeze_and_labels_cost_proxy(self):
        patches, _, _ = self.make_runtime_inventory_fixture()
        with patches:
            scope = MOD.build_runtime_scope()
        self.assertFalse(scope["seal"]["requiredBeforeHdfsOrEmrUse"])
        self.assertEqual(scope["seal"]["statusAfterPublication"], "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN")
        self.assertIn("NOT_GRANTED_BY_PUBLICATION_RECEIPT", scope["seal"]["runtimeUseAuthority"])
        self.assertIn("0.023 USD/GB-month", scope["costEstimate"]["basis"])
        self.assertIn("not the captured S3 GET rate", scope["costEstimate"]["basis"])
        self.assertTrue(scope["costEstimate"]["notBillingCapOrHeadroom"])
        self.assertFalse(scope["costEstimate"].get("newAllocation", False))

    def test_runtime_scope_rejects_role_pin_size_source_and_inventory_tampering(self):
        patches, _, selected = self.make_runtime_inventory_fixture()
        with patches:
            scope = MOD.build_runtime_scope()
            scope["status"] = "COORDINATOR_APPROVED_EXACT_PUBLICATION"
            for key, bad_value in (("role", "runtime-undeclared"), ("sha256", "0" * 64),
                                   ("bytes", scope["objects"][0]["bytes"] + 1),
                                   ("localPath", str(Path(self.temp.name) / "other"))):
                bad = json.loads(json.dumps(scope))
                bad["objects"][0][key] = bad_value
                with self.subTest(field=key), self.assertRaises(MOD.PublicationError):
                    MOD._validate_scope(bad)
            bad = json.loads(json.dumps(scope))
            bad["objects"].append(json.loads(json.dumps(bad["objects"][0])))
            with self.assertRaises(MOD.PublicationError):
                MOD._validate_scope(bad)
            original = Path(selected[0]["sourcePath"]).read_bytes()
            Path(selected[0]["sourcePath"]).write_bytes(original + b"changed")
            with self.assertRaisesRegex(MOD.PublicationError, "bytes/hash differ"):
                MOD._verify_runtime_sources()

    def test_runtime_publish_fake_session_uses_exact_34_calls_and_no_overwrite(self):
        patches, _, _ = self.make_runtime_inventory_fixture()
        with patches:
            scope = MOD.build_runtime_scope()
            scope["status"] = "COORDINATOR_APPROVED_EXACT_PUBLICATION"
            raw = json.dumps(scope, sort_keys=True, indent=2).encode() + b"\n"
            now = datetime.now(timezone.utc)
            approval = {"schema":"scholarchain.phase15-campaign-publication-decision.v1",
                "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT", "scopeSha256":hashlib.sha256(raw).hexdigest(),
                "account":MOD.ACCOUNT,"region":MOD.REGION,"profile":MOD.PROFILE,
                "issuedUtc":now.isoformat(),"expiresAtUtc":(now+timedelta(minutes=30)).isoformat(),
                "maxApiCalls":34,"maxElapsedSeconds":600}
            approval_raw = json.dumps(approval,sort_keys=True).encode()
            fake = FakeSession()
            receipt = Path(self.temp.name) / "runtime-attempt" / "receipt.json"
            with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}):
                result = MOD.execute(scope,approval,raw,approval_raw,receipt,fake)
            self.assertEqual(result["schema"],MOD.RUNTIME_BATCH_RECEIPT_SCHEMA)
            self.assertEqual(result["batchKind"],"first-runtime-nine")
            self.assertEqual(result["status"],"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN")
            self.assertEqual(result["maxApiCalls"],34)
            self.assertEqual(result["apiCallsStarted"],34)
            self.assertEqual(len(result["objects"]),9)
            self.assertFalse(result["policyFreezeRequiredByPublicationScope"])
            self.assertIn("NOT_GRANTED_BY_PUBLICATION_RECEIPT", result["runtimeUseAuthorization"])
            self.assertNotIn("sealReadiness", result)
            self.assertEqual(len(fake.s3.put_calls),9)
            self.assertEqual(len(fake.s3.get_calls),18)
            self.assertEqual(len(fake.s3.api_calls),33)
            self.assertEqual(fake.sts.calls,1)
            self.assertTrue(all(x["readbackStatus"]=="PASS" for x in result["objects"]))
            self.assertNotIn("hdfsOrEmrUseAllowedByThisReceipt",result)
            existing = Path(self.temp.name) / "existing-scope.json"
            existing.write_text("keep",encoding="utf-8")
            with self.assertRaisesRegex(MOD.PublicationError,"path exists"):
                MOD._write_runtime_prepared(existing)
            self.assertEqual(existing.read_text(encoding="utf-8"),"keep")

    def test_runtime_decision_rejects_wrong_call_and_elapsed_bounds_or_expiry(self):
        patches, _, _ = self.make_runtime_inventory_fixture()
        with patches:
            scope = MOD.build_runtime_scope()
            scope["status"]="COORDINATOR_APPROVED_EXACT_PUBLICATION"
            raw=json.dumps(scope,sort_keys=True,indent=2).encode()+b"\n"
            now=datetime.now(timezone.utc)
            valid={"schema":"scholarchain.phase15-campaign-publication-decision.v1",
                "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT","scopeSha256":hashlib.sha256(raw).hexdigest(),
                "account":MOD.ACCOUNT,"region":MOD.REGION,"profile":MOD.PROFILE,
                "issuedUtc":now.isoformat(),"expiresAtUtc":(now+timedelta(minutes=30)).isoformat(),
                "maxApiCalls":34,"maxElapsedSeconds":600}
            MOD._verify_approval(valid,hashlib.sha256(raw).hexdigest(),scope,now)
            for bad in ({**valid,"maxApiCalls":25},{**valid,"maxElapsedSeconds":601},
                        {**valid,"expiresAtUtc":(now-timedelta(seconds=1)).isoformat()}):
                with self.assertRaises(MOD.PublicationError):
                    MOD._verify_approval(bad,hashlib.sha256(raw).hexdigest(),scope,now)

    def test_precluster_fixed_scope_is_exact_two_inputs_and_ten_object_calls(self):
        scope = MOD.build_precluster_fixed_scope()
        self.assertEqual(scope["schema"], MOD.RUNTIME_BATCH_SCOPE_SCHEMA)
        self.assertEqual(scope["batchKind"], "precluster-bootstrap-code-root")
        self.assertEqual([x["role"] for x in scope["objects"]], [
            "emr-bootstrap-script", "qualified-runtime-code-root-zip"])
        self.assertEqual([x["bytes"] for x in scope["objects"]], [15207, 25938])
        self.assertEqual(scope["limits"]["maxTotalAwsApiCalls"], 13)
        self.assertEqual(scope["limits"]["exactPutCalls"], 2)
        self.assertEqual(scope["limits"]["exactVersionGetCalls"], 2)
        self.assertEqual(scope["limits"]["currentObjectGetCalls"], 2)
        self.assertEqual(scope["limits"]["maxUploadBytes"], 41145)
        self.assertEqual(scope["limits"]["maxReadbackBytes"], 82294)
        self.assertTrue(scope["sourceEvidence"]["codeRootZipBytesAreSourceProvenanceOnly"])
        self.assertTrue(scope["sourceEvidence"]["noTlsPrivateMaterial"])
        self.assertTrue(scope["sourceEvidence"]["noPerRunInputsOrStageDocs"])
        self.assertFalse(scope["personalHumanApproval"])

    def test_precluster_scope_rejects_batch_role_pin_and_input_tampering(self):
        scope = MOD.build_precluster_fixed_scope()
        approved = {**scope, "status": "COORDINATOR_APPROVED_EXACT_PUBLICATION"}
        for change in (
            {"batchKind": "first-runtime-nine"},
            {"objects": [dict(scope["objects"][0], role="arbitrary-role"), scope["objects"][1]]},
            {"objects": [dict(scope["objects"][0], sha256="0" * 64), scope["objects"][1]]},
            {"objects": scope["objects"] + [scope["objects"][0]]},
        ):
            with self.subTest(change=next(iter(change))), self.assertRaises(MOD.PublicationError):
                MOD._validate_scope({**approved, **change})

    def test_runtime_ops_tools_scope_is_exact_static_bootstrap_package_subset(self):
        prefix_path,_=self.make_runtime_ops_prefix_binding()
        with patch.object(MOD,"RUNTIME_OPS_PREFIX_BINDING_PATH",prefix_path):
            scope = MOD.build_runtime_ops_tools_scope()
        self.assertEqual(scope["schema"], MOD.RUNTIME_BATCH_SCOPE_SCHEMA)
        self.assertEqual(scope["batchKind"], "runtime-ops-tools")
        self.assertEqual([x["role"] for x in scope["objects"]],
                         ["stageTool", "evidenceExporter", "submitWrapper"])
        self.assertEqual([x["sha256"] for x in scope["objects"]], [
            "016ccb89a0b25d610af96683a8e60adca5c6bfa65aa651690c4383ba880ec64d",
            "e2f1eb8a3af820c85ddc1bf95da7451cea9e8450cdef79b026aad91a23669ee2",
            "b9288b37d60b1ef3a7359b969f35dc1d5866e40f7af18237a5fa96612bf466a4"])
        self.assertEqual([x["bytes"] for x in scope["objects"]], [8184,11478,5112])
        self.assertEqual(scope["limits"]["maxUploadBytes"], 24774)
        self.assertEqual(scope["limits"]["maxTotalAwsApiCalls"], 16)
        self.assertEqual(scope["limits"]["maxReadbackBytes"], 49554)
        self.assertTrue(scope["sourceEvidence"]["doesNotCompleteBootstrapManifest"])
        self.assertTrue(scope["sourceEvidence"]["doesNotIncludeGeneratedStageManifestOrPostApplyPhase4Request"])
        self.assertFalse(scope["personalHumanApproval"])

    def test_runtime_ops_tools_scope_rejects_cross_profile_and_source_tampering(self):
        prefix_path,binding=self.make_runtime_ops_prefix_binding()
        with patch.object(MOD,"RUNTIME_OPS_PREFIX_BINDING_PATH",prefix_path):
            scope = MOD.build_runtime_ops_tools_scope()
        approved = {**scope,"status":"COORDINATOR_APPROVED_EXACT_PUBLICATION"}
        for change in ({"batchKind":"first-runtime-nine"},
                       {"objects":scope["objects"]+[scope["objects"][0]]},
                       {"runtimePrefix":"s3://other-bucket/artifacts/phase15/runtime/sha256/"}):
            with self.subTest(change=next(iter(change))), self.assertRaises(MOD.PublicationError):
                with patch.object(MOD,"RUNTIME_OPS_PREFIX_BINDING_PATH",prefix_path):
                    MOD._validate_scope({**approved,**change})
        altered = Path(self.temp.name)/"altered-submit-wrapper.sh"
        altered.write_bytes(b"modified, not the pinned Git-LF source")
        first,second,third=MOD.RUNTIME_OPS_TOOLS
        with patch.object(MOD,"RUNTIME_OPS_PREFIX_BINDING_PATH",prefix_path), \
             patch.object(MOD,"RUNTIME_OPS_TOOLS",(first,second,{**third,"localPath":altered})):
            with self.assertRaises(MOD.PublicationError):
                MOD.build_runtime_ops_tools_scope()
        bad_prefix={**binding,"runtimePrefix":f"s3://{binding['bucket']}/artifacts/phase15/runtime/other/"}
        prefix_path.write_text(json.dumps(bad_prefix,sort_keys=True,indent=2)+"\n",encoding="utf-8")
        with patch.object(MOD,"RUNTIME_OPS_PREFIX_BINDING_PATH",prefix_path):
            with self.assertRaisesRegex(MOD.PublicationError,"differs from its pinned receipt"):
                MOD.build_runtime_ops_tools_scope()




    def test_metadata_inventory_public_prepare_and_publish_cli_fake_only(self):
        module=self._fresh_cli_module("campaign_artifact_publish_metadata_public_cli")
        test_root=Path(self.temp.name)/"metadata-public-cli"; test_root.mkdir()
        module.OWNER_ROOT=test_root
        inventory_path,objects_root,inventory_sha,inventory=self.make_metadata_inventory_fixture(module)
        profile_root_saved=(module.PHASE6_METADATA_INVENTORY_ROOT); module.PHASE6_METADATA_INVENTORY_ROOT=inventory_path.parent
        with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_path.parent), \
             patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",objects_root.parents[1]):
            scope_path=test_root/"evidence"/"prepared-scope.json"
            with redirect_stdout(StringIO()) as prep_out:
                self.assertEqual(module.main(["prepare-metadata","--inventory",str(inventory_path),
                    "--inventory-sha256",inventory_sha,"--profile","phase6-preplan-inputs","--output",str(scope_path)]),0,prep_out.getvalue())
            prepared=json.loads(scope_path.read_text(encoding="utf-8"))
            self.assertEqual(prepared["status"],"PREPARED_NOT_AUTHORIZED")
            self.assertEqual(prepared["batchKind"],module.PHASE6_METADATA_BATCH_KIND)
            self.assertEqual(prepared["sourceEvidence"]["metadataInventorySha256"],inventory_sha)
            approved={**prepared,"status":"COORDINATOR_APPROVED_EXACT_PUBLICATION"}
            scope_raw=json.dumps(approved,sort_keys=True,indent=2).encode()+b"\n"
            scope_path.write_bytes(scope_raw)
            now=datetime.now(timezone.utc)
            decision={"schema":"scholarchain.phase15-campaign-publication-decision.v1",
                "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT","scopeSha256":hashlib.sha256(scope_raw).hexdigest(),
                "account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,
                "issuedUtc":now.isoformat(),"expiresAtUtc":(now+timedelta(minutes=30)).isoformat(),
                "maxApiCalls":approved["limits"]["maxTotalAwsApiCalls"],"maxElapsedSeconds":600}
            decision_raw=json.dumps(decision,sort_keys=True,indent=2).encode()+b"\n"
            decision_path=test_root/"inputs"/"decision.json";decision_path.parent.mkdir();decision_path.write_bytes(decision_raw)
            receipt_path=test_root/"evidence"/f"phase6-preplan-inputs.{inventory['runId']}.receipt.actual.json"
            fake=FakeSession()
            class Config:
                def __init__(self,**kwargs): self.kwargs=kwargs
            class Boto3:
                @staticmethod
                def Session(**kwargs): return fake
            with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}), \
                 patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_path.parent), \
                 patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",objects_root.parents[1]), \
                 patch.object(module,"PHASE6_METADATA_RECEIPT_ROOT",receipt_path.parent), \
                 patch.object(module,"_load_pinned_sdk",return_value=(Boto3,object(),object(),Config)) as sdk, \
                 redirect_stdout(StringIO()) as publish_out:
                code=module.main(["publish-runtime-approved","--scope",str(scope_path),
                    "--scope-sha256",hashlib.sha256(scope_raw).hexdigest(),"--decision",str(decision_path),
                    "--decision-sha256",hashlib.sha256(decision_raw).hexdigest(),"--receipt",str(receipt_path),"--execute"])
            self.assertEqual(code,0,publish_out.getvalue());sdk.assert_called_once()
            receipt=json.loads(receipt_path.read_text(encoding="utf-8"))
            self.assertEqual(receipt["batchKind"],module.PHASE6_METADATA_BATCH_KIND)
            self.assertEqual(len(receipt["objects"]),7)
            self.assertEqual(len(fake.s3.put_calls),7)



    def test_metadata_inventory_rejects_role_identity_prefix_and_source_mutations(self):
        for field,value,pattern in (("bucket","scholarchain-course-artifacts-999999999999","exact account, profile, bucket"),
                                    ("runtimePrefix","s3://other-bucket/attacker","exact account, profile, bucket"),
                                    ("runId","run-ffffffff-ffff-4fff-8fff-ffffffffffff","planned A3/B3 runs"),
                                    ("sourceCommit","not-a-commit","host source commit")):
            with self.subTest(field=field):
                ip,object_root,_,inventory=self.make_metadata_inventory_fixture()
                inventory[field]=value
                raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n"; ip.unlink(); ip=ip.parent/f"phase6-preplan-inputs.{hashlib.sha256(raw).hexdigest()}.json"; ip.write_bytes(raw)
                profile_root_saved=(MOD.PHASE6_METADATA_INVENTORY_ROOT); MOD.PHASE6_METADATA_INVENTORY_ROOT=ip.parent
                with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]):
                    with self.assertRaisesRegex(MOD.PublicationError,pattern):
                        MOD.build_phase6_metadata_scope(ip,hashlib.sha256(raw).hexdigest(),"phase6-preplan-inputs")
        ip,object_root,_,inventory=self.make_metadata_inventory_fixture()
        inventory["objects"][0]["role"]="unreviewed-arbitrary-file"
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n"; ip.unlink(); ip=ip.parent/f"phase6-preplan-inputs.{hashlib.sha256(raw).hexdigest()}.json"; ip.write_bytes(raw)
        profile_root_saved=(MOD.PHASE6_METADATA_INVENTORY_ROOT); MOD.PHASE6_METADATA_INVENTORY_ROOT=ip.parent
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]):
            with self.assertRaisesRegex(MOD.PublicationError,"role list/order"):
                MOD.build_phase6_metadata_scope(ip,hashlib.sha256(raw).hexdigest(),"phase6-preplan-inputs")

    def test_public_prepare_metadata_accepts_actual_native_a3_b3_input_manifests(self):
        module=self._fresh_cli_module("campaign_artifact_publish_native_phase4_manifests")
        cases=(("A3","run-fc029aea-097d-49e0-8dc0-abaf12f8b78f"),
               ("B3","run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c"))
        for label,expected_run_id in cases:
            run_id,role_payloads=self.load_actual_preplan_role_fixture(module,label)
            self.assertEqual(run_id,expected_run_id)
            payload=role_payloads["inputManifest"]
            native=json.loads(payload)
            self.assertEqual(set(native),{"schemaVersion","recordType","runId","sourceSelection","inputs"})
            self.assertEqual(native["runId"],run_id)
            inventory_path,object_root,inventory_sha,inventory=self.make_metadata_inventory_fixture(
                module,"phase6-preplan-inputs",run_id,role_payloads=role_payloads)
            input_path=object_root/module.PHASE6_METADATA_ROLE_FILES["inputManifest"]
            self.assertEqual(input_path.read_bytes(),payload)
            with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_path.parent),\
                 patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]):
                output=Path(self.temp.name)/f"native-{run_id}.prepared.json"
                with redirect_stdout(StringIO()) as stdout:
                    code=module.main(["prepare-metadata","--inventory",str(inventory_path),"--inventory-sha256",inventory_sha,
                        "--profile","phase6-preplan-inputs","--output",str(output)])
                self.assertEqual(code,0,stdout.getvalue())
                scope=json.loads(output.read_text(encoding="utf-8"))
                input_row=next(x for x in scope["objects"] if x["role"]=="inputManifest")
                self.assertEqual(input_row["sha256"],hashlib.sha256(payload).hexdigest())
                self.assertEqual(input_row["bytes"],len(payload))

    def test_phase4_input_manifest_rejects_non_native_schema_and_extra_fields(self):
        cases=(
            ("wrong-version",lambda d:d.update(schemaVersion=True)),
            ("wrong-record-type",lambda d:d.update(recordType="other.v1")),
            ("extra-alias",lambda d:d.update(schema="scholarchain.phase4-input-closure.v1")),
            ("extra-field",lambda d:d.update(unexpected="no")),
        )
        for label,mutate in cases:
            with self.subTest(label=label):
                module=self._fresh_cli_module("campaign_artifact_publish_bad_native_manifest_"+label)
                inventory_path,object_root,_,inventory=self.make_metadata_inventory_fixture(module)
                input_path=object_root/module.PHASE6_METADATA_ROLE_FILES["inputManifest"]
                doc=json.loads(input_path.read_bytes());mutate(doc);payload=json.dumps(doc,sort_keys=True).encode()+b"\n";input_path.write_bytes(payload)
                row=next(x for x in inventory["objects"] if x["role"]=="inputManifest");row.update(sha256=hashlib.sha256(payload).hexdigest(),bytes=len(payload))
                raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";inventory_path.unlink();inventory_path=inventory_path.parent/f"phase6-preplan-inputs.{hashlib.sha256(raw).hexdigest()}.json";inventory_path.write_bytes(raw)
                output=Path(self.temp.name)/(label+".must-not-exist.json")
                with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_path.parent),\
                     patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]),redirect_stdout(StringIO()):
                    code=module.main(["prepare-metadata","--inventory",str(inventory_path),"--inventory-sha256",hashlib.sha256(raw).hexdigest(),
                        "--profile","phase6-preplan-inputs","--output",str(output)])
                self.assertNotEqual(code,0)
                self.assertFalse(output.exists())

    def test_actual_preplan_fixture_bytes_survive_git_index_and_checkout(self):
        fixture_root=HERE/"fixtures"/"actual-preplan-bundles-encoded"
        source_root=Path(tempfile.mkdtemp(prefix="phase15-fixture-git-source-test-only-",dir=self.temp.name))
        checkout_root=Path(tempfile.mkdtemp(prefix="phase15-fixture-git-checkout-test-only-",dir=self.temp.name))
        roles=("input-manifest.json","phase5-policy.conf","build.sbt","hadoop-config.json",
               "phase6-config-template.json","execution-binding-template.json","stage-plan.json")
        selected=["MANIFEST.json.b64"]+[f"{label}/{name}.b64" for label in ("A3","B3") for name in roles]
        for relative in selected:
            target=source_root/relative;target.parent.mkdir(parents=True,exist_ok=True)
            target.write_bytes((fixture_root/relative).read_bytes())
        git=MOD.PHASE6_GIT_EXE
        self.assertEqual(MOD.sha_file(git)[0],MOD.PHASE6_GIT_EXE_SHA256)
        def run(args):
            result=subprocess.run([str(git),*args],cwd=source_root,capture_output=True,timeout=20,check=False,
                env={**os.environ,"GIT_CONFIG_NOSYSTEM":"1","GIT_TERMINAL_PROMPT":"0"})
            self.assertEqual(result.returncode,0,result.stderr.decode("utf-8","replace"))
            return result.stdout.decode("ascii","strict").strip()
        run(["init","--quiet"])
        run(["config","core.autocrlf","true"])
        run(["add","--all"])
        tree=run(["write-tree"])
        self.assertRegex(tree,r"^[0-9a-f]{40}$")
        result=subprocess.run([str(git),"--git-dir",str(source_root/".git"),"--work-tree",str(checkout_root),
            "checkout-index","--all","--force"],capture_output=True,timeout=20,check=False,
            env={**os.environ,"GIT_CONFIG_NOSYSTEM":"1","GIT_TERMINAL_PROMPT":"0"})
        self.assertEqual(result.returncode,0,result.stderr.decode("utf-8","replace"))
        manifest_raw=base64.b64decode((checkout_root/"MANIFEST.json.b64").read_text(encoding="ascii").strip(),validate=True)
        self.assertEqual(hashlib.sha256(manifest_raw).hexdigest(),"dff5286a484be4857ec2d2a5fcfe23eac1d9bf0aa252dbe3e6275fab7c18efb2")
        manifest=json.loads(manifest_raw)
        for case in manifest["cases"]:
            for record in case["files"]:
                carrier=checkout_root/case["label"]/(Path(record["path"]).name+".b64")
                decoded=base64.b64decode(carrier.read_text(encoding="ascii").strip(),validate=True)
                self.assertEqual(len(decoded),record["bytes"],record["role"])
                self.assertEqual(hashlib.sha256(decoded).hexdigest(),record["sha256"],record["role"])


    def test_public_prepare_metadata_real_a3_b3_seven_role_bundles_crossbind_and_do_not_collide(self):
        module=self._fresh_cli_module("campaign_artifact_publish_actual_seven_role_a3_b3")
        planned,_=module._phase6_planned_binding()
        cases=(("A3",planned["bootstrapRunId"]),("B3",planned["laterRunId"]))
        scopes=[]
        expected_roles=module.PHASE6_METADATA_PROFILES["phase6-preplan-inputs"]
        for label,expected_run_id in cases:
            run_id,role_payloads=self.load_actual_preplan_role_fixture(module,label)
            self.assertEqual(run_id,expected_run_id)
            inventory_path,object_root,inventory_sha,inventory=self.make_metadata_inventory_fixture(
                module,"phase6-preplan-inputs",run_id,role_payloads=role_payloads)
            self.assertEqual(tuple(x["role"] for x in inventory["objects"]),expected_roles)
            input_doc=json.loads(role_payloads["inputManifest"])
            self.assertEqual(input_doc["runId"],run_id)
            config=json.loads(role_payloads["sparkConfigTemplate"])
            binding=json.loads(role_payloads["executionBindingTemplate"])
            self.assertEqual(config["partitions"],8 if label=="A3" else 20)
            self.assertEqual(binding["inputManifestSha256"],hashlib.sha256(role_payloads["inputManifest"]).hexdigest())
            self.assertEqual(binding["configSha256"],hashlib.sha256(role_payloads["sparkConfigTemplate"]).hexdigest())
            self.assertEqual(config["policyHash"],hashlib.sha256(role_payloads["policyFile"]).hexdigest())
            self.assertEqual(config["buildHash"],hashlib.sha256(role_payloads["buildFile"]).hexdigest())
            with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_path.parent),\
                 patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]):
                output=Path(self.temp.name)/f"{label}-seven-role-prepared.test-only.json"
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(module.main(["prepare-metadata","--inventory",str(inventory_path),"--inventory-sha256",inventory_sha,
                        "--profile","phase6-preplan-inputs","--output",str(output)]),0,stdout.getvalue())
                scope=json.loads(output.read_text(encoding="utf-8"))
            objects=scope["objects"]
            self.assertEqual(tuple(x["role"] for x in objects),expected_roles)
            for row in objects:
                self.assertEqual(row["sha256"],hashlib.sha256(role_payloads[row["role"]]).hexdigest(),row["role"])
                self.assertEqual(row["bytes"],len(role_payloads[row["role"]]),row["role"])
            self.assertTrue(all(f"/inputs/{run_id}/sha256/" in row["key"] for row in objects))
            scopes.append((scope,role_payloads))
        a_rows={x["role"]:x for x in scopes[0][0]["objects"]};b_rows={x["role"]:x for x in scopes[1][0]["objects"]}
        self.assertEqual(a_rows["policyFile"]["sha256"],b_rows["policyFile"]["sha256"])
        self.assertEqual(a_rows["buildFile"]["sha256"],b_rows["buildFile"]["sha256"])
        self.assertNotEqual(a_rows["policyFile"]["key"],b_rows["policyFile"]["key"])
        self.assertNotEqual(a_rows["buildFile"]["key"],b_rows["buildFile"]["key"])
        store=FakeS3()
        for scope,role_payloads in scopes:
            for row in scope["objects"]:
                result=store.put_object(Bucket=row["bucket"],Key=row["key"],Body=role_payloads[row["role"]],
                    IfNoneMatch="*",ChecksumAlgorithm="SHA256",ServerSideEncryption="aws:kms",SSEKMSKeyId=module.S3_KMS_ARN)
                self.assertIsNotNone(result.get("VersionId"))
        self.assertEqual(len(store.put_calls),14)
        self.assertEqual(len(store.objects),14)
        self.assertTrue(all(x["IfNoneMatch"]=="*" for x in store.put_calls))
        self.assertEqual(len({(x["Bucket"],x["Key"]) for x in store.put_calls}),14)

    def test_public_prepare_metadata_config_templates_feed_adopted_selector(self):
        module=self._fresh_cli_module("campaign_artifact_publish_selector_consumer")
        planned,_=module._phase6_planned_binding();run_id=planned["bootstrapRunId"]
        fixture_run_id,role_payloads=self.load_actual_preplan_role_fixture(module,"A3")
        self.assertEqual(fixture_run_id,run_id)
        inventory_path,object_root,inventory_sha,inventory=self.make_metadata_inventory_fixture(
            module,"phase6-preplan-inputs",run_id,role_payloads=role_payloads)
        selector_path=HERE.parent / "phase6" / "emr" / "phase6_pair_selector.py"
        self.assertEqual(MOD.sha_file(selector_path)[0],"8cac24e0790e5506c316e564f6e3faf6783b4d2d4115a535ecc44a9eeb4cc0f2")
        selector_spec=importlib.util.spec_from_file_location("adopted_phase6_pair_selector_test_only",selector_path)
        selector=importlib.util.module_from_spec(selector_spec); selector_spec.loader.exec_module(selector)
        self.assertEqual(selector.policy_sha256(),"8b9373347b87842ac2cc665f25eb0f3c3e686652966fd1139b1707e8225024a3")
        config_path=object_root/module.PHASE6_METADATA_ROLE_FILES["sparkConfigTemplate"]
        config_raw=config_path.read_bytes()
        config=json.loads(config_raw)
        binding_path=object_root/module.PHASE6_METADATA_ROLE_FILES["executionBindingTemplate"]
        binding_raw=binding_path.read_bytes()
        with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_path.parent),patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]):
            output=Path(self.temp.name)/"prepared-selector-scope.test-only.json"
            with redirect_stdout(StringIO()) as stdout:
                self.assertEqual(module.main(["prepare-metadata","--inventory",str(inventory_path),"--inventory-sha256",inventory_sha,"--profile","phase6-preplan-inputs","--output",str(output)]),0,stdout.getvalue())
        scope=json.loads(output.read_text(encoding="utf-8")); rows={row["role"]:row for row in scope["objects"]}
        config_text=config_raw.decode("utf-8");binding_text=binding_raw.decode("utf-8")
        phase4_run="run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c"
        resolution={"accepted":[],"rejected":[],"unresolved":[],"conflicts":[]};resolution_raw=json.dumps(resolution,sort_keys=True,separators=(",",":"))
        provenance={"phase4RunId":phase4_run,"phase4OutputManifestSha256":"b"*64,"graphRelationInventorySha256":"c"*64,"resolutionSha256":hashlib.sha256(resolution_raw.encode()).hexdigest()}
        def prov(key): return {"runId":phase4_run,"sourceRecordId":key}
        derived=selector.derive_phase6_inputs(config_text,binding_text,expected_policy_sha256=selector.policy_sha256(),
            config_template_ref={"uri":rows["sparkConfigTemplate"]["uri"],"versionId":"SYNTHETIC-TEST-ONLY","sha256":rows["sparkConfigTemplate"]["sha256"],"bytes":rows["sparkConfigTemplate"]["bytes"]},
            binding_template_ref={"uri":rows["executionBindingTemplate"]["uri"],"versionId":"SYNTHETIC-TEST-ONLY","sha256":rows["executionBindingTemplate"]["sha256"],"bytes":rows["executionBindingTemplate"]["bytes"]},
            authority_context={"host":"synthetic-test-only","app":"synthetic-qualified-app","runId":run_id,"clusterId":"synthetic-test-only","planSha256":"d"*64,"operation":"phase6-spark-run"},
            phase4_provenance=provenance,
            author_papers=[{"mentionId":"mention:a","workId":"work:1","provenance":prov("author-a")},{"mentionId":"mention:b","workId":"work:1","provenance":prov("author-b")}],
            work_rows=[{"workId":"work:1","year":2005,"provenance":prov("work-1")}],
            pair_candidates=[{"mentionA":"mention:a","mentionB":"mention:b","workId":"work:1","year":2005,"provenance":prov("pair-1")}],
            resolution_json_utf8=resolution_raw,window_label="full-input-years")
        actual_config=json.loads(derived["actualConfig"]["rawUtf8"])
        self.assertEqual(config["selectedQueries"],[])
        self.assertEqual(len(actual_config["selectedQueries"]),1)

    def test_native_execution_binding_rejects_wrong_config_hash_and_duplicate_json_keys(self):
        ip,object_root,_,inventory=self.make_metadata_inventory_fixture()
        binding_path=object_root/MOD.PHASE6_METADATA_ROLE_FILES["executionBindingTemplate"]
        binding=json.loads(binding_path.read_text(encoding="utf-8"));binding["configSha256"]="0"*64
        payload=json.dumps(binding,sort_keys=True).encode()+b"\n";binding_path.write_bytes(payload)
        inventory["objects"][-2 if inventory["objects"][-1]["role"]=="phase6StagePlan" else -1]
        next(row for row in inventory["objects"] if row["role"]=="executionBindingTemplate").update(sha256=hashlib.sha256(payload).hexdigest(),bytes=len(payload))
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";ip.unlink();ip=ip.parent/f"phase6-preplan-inputs.{hashlib.sha256(raw).hexdigest()}.json";ip.write_bytes(raw)
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]):
            with self.assertRaisesRegex(MOD.PublicationError,"native binding"):
                MOD.build_phase6_metadata_scope(ip,hashlib.sha256(raw).hexdigest(),"phase6-preplan-inputs")
        duplicate=b'{"schema":"x","schema":"y"}'
        dup=ip.parent/f"phase6-preplan-inputs.{hashlib.sha256(duplicate).hexdigest()}.json";dup.write_bytes(duplicate)
        with self.assertRaisesRegex(MOD.PublicationError,"valid UTF-8 JSON"):
            MOD._read_phase6_metadata_inventory(dup,hashlib.sha256(duplicate).hexdigest(),"phase6-preplan-inputs")

    def test_runtime_manifest_profile_refuses_forged_archive_ref_and_crossbinds_prior_receipts(self):
        ip,root,ih,stage_receipt,tools_receipt=self.make_bootstrap_pair_inventory_fixture()
        profile_root_saved=(MOD.PHASE6_METADATA_INVENTORY_ROOT); MOD.PHASE6_METADATA_INVENTORY_ROOT=ip.parent
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",root),\
             patch.object(MOD,"PHASE6_STAGE_MANIFEST_RECEIPT_PATH",stage_receipt),patch.object(MOD,"PHASE6_OPS_TOOLS_RECEIPT_PATH",tools_receipt),patch.object(MOD,"PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH",root/"phase6-stage-manifest"/"phase6-stage-manifest.json"):
            result=MOD.build_phase6_metadata_scope(ip,ih,"phase6-runtime-manifest")
        self.assertEqual([x["role"] for x in result["objects"]],["runtimeManifest"])
        self.assertEqual(result["limits"]["exactPutCalls"],1)
        self.assertEqual(result["sourceEvidence"]["ownerInventoryStatus"],"OWNER_PREPARED_NOT_AUTHORIZED")
        runtime_path=root/"phase6-runtime-manifest"/"runtime-manifest.json"
        runtime=json.loads(runtime_path.read_text(encoding="utf-8"));code=next(x for x in runtime["artifacts"] if Path(x["path"]).name=="runtime-code-root.zip")
        code["versionId"]="SYNTHETIC-FORGED-RECEIPT-VERSION";payload=json.dumps(runtime,sort_keys=True,indent=2).encode()+b"\n";runtime_path.write_bytes(payload)
        inventory=json.loads(ip.read_text(encoding="utf-8"));inventory["objects"][0].update(sha256=hashlib.sha256(payload).hexdigest(),bytes=len(payload))
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n"; ip.unlink(); ip=ip.parent/f"phase6-runtime-manifest.{hashlib.sha256(raw).hexdigest()}.json"; ip.write_bytes(raw)
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",root),\
             patch.object(MOD,"PHASE6_STAGE_MANIFEST_RECEIPT_PATH",stage_receipt),patch.object(MOD,"PHASE6_OPS_TOOLS_RECEIPT_PATH",tools_receipt),patch.object(MOD,"PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH",root/"phase6-stage-manifest"/"phase6-stage-manifest.json"):
            with self.assertRaisesRegex(MOD.PublicationError,"receipt"):
                MOD.build_phase6_metadata_scope(ip,hashlib.sha256(raw).hexdigest(),"phase6-runtime-manifest")

    def test_native_runtime_manifest_hashes_and_actual_bootstrap_validator_boundary(self):
        _, planned, _, stage, _ = self.make_bootstrap_metadata_fixture()
        candidate_path=Path(r"C:/s6lc261114/target/runtime-preplan-static-metadata-owner-20261126-01/PHASE6-NATIVE-RUNTIME-MANIFEST-CANDIDATE-v06.proposed.json")
        candidate=json.loads(candidate_path.read_bytes())
        runtime=json.loads(json.dumps(candidate["candidateBody"]))
        runtime["sealedDeploymentManifest"]=True  # synthetic test-only receipt-complete body
        archive_refs=MOD.load_current_bootstrap_archive_refs()
        a3_run,role_payloads=self.load_actual_preplan_role_fixture(MOD,"A3")
        self.assertEqual(a3_run,planned["bootstrapRunId"])
        config_raw=role_payloads["sparkConfigTemplate"]
        spark_config=json.loads(config_raw)
        bootstrap_row=runtime["bootstrapScript"]
        bootstrap_row["versionId"]="SYNTHETIC-TEST-ONLY-bootstrap"
        native_rows={role:{"sha256":hashlib.sha256(role_payloads[role]).hexdigest(),"bytes":len(role_payloads[role])}
                     for role in ("inputManifest","sparkConfigTemplate","policyFile","buildFile")}
        native_rows["bootstrapScript"]={**bootstrap_row}
        package_refs={role:dict(value) for role,value in runtime["phase6OperationalPackage"].items()}
        result=MOD.validate_bootstrap_metadata_pair(runtime,stage,planned,archive_refs,package_refs,native_rows,spark_config)
        self.assertEqual(result["status"],"CONSUMER_SHAPE_VALIDATED_NOT_SEALED_OR_PUBLISHED")
        self.assertEqual(runtime["runtimeDerivedHashes"],["sourceHash","resolutionHash"])
        self.assertNotIn("sourceManifestSha256",runtime)
        bundle_path=Path(r"C:/scnq-20261125-04/source/target/phase6-bundle/spark-bundle.jar")
        bundle=bundle_path.read_bytes()
        self.assertEqual((len(bundle),hashlib.sha256(bundle).hexdigest()),
                         (MOD.PHASE6_CORPUS_SPARK_BUNDLE_BYTES,MOD.PHASE6_CORPUS_SPARK_BUNDLE_SHA256))
        b_test_path=Path(r"C:/s6lc261114/target/bootstrap-native-input-contract-owner-20261126-01/candidate/scripts/phase6/emr/ohio-candidate-20261112/test_bootstrap_native_input_contract.py")
        b_spec=importlib.util.spec_from_file_location("bootstrap_native_boundary_test_only",b_test_path)
        b_module=importlib.util.module_from_spec(b_spec);self.assertIsNotNone(b_spec);b_spec.loader.exec_module(b_module)
        b_module.NativeManifestValidatorTests.setUpClass()
        boundary=b_module.NativeManifestValidatorTests()
        response=boundary.run_embedded_validator(runtime,bundle,config_raw)
        self.assertEqual(response.returncode,0,response.stderr)
        b_module.GIT_BASH=r"C:/Program Files/Git/bin/bash.exe"
        b_module.CODE_ROOT=r"C:/s6lc261114/target/qualified-runtime-source-archive-owner-20261126-01/runtime-code-root.qualified-8edcd46.zip"
        full_entry=boundary.run_public_entry(native=True)
        self.assertEqual(full_entry.returncode,0,full_entry.stdout+full_entry.stderr)

    def test_actual_native_body_passes_bootstrap_artifact_loop_with_exact_local_filebacks(self):
        b_script=Path(r"C:/s6lc261114/target/bootstrap-native-input-contract-owner-20261126-01/candidate/scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh")
        source=b_script.read_text(encoding="utf-8")
        start='python3 - "$root/runtime-manifest.json" "$runtime" <<\'PY\'\n'
        left=source.index(start)+len(start);right=source.index("\nPY\n",left)
        block=source[left:right]
        self.assertIn("allowed_runtime_paths",block)
        self.assertIn("hashlib.sha256(target.read_bytes())",block)
        self.assertIn("with zipfile.ZipFile(target) as yarn_archive",block)
        candidate_path=Path(r"C:/s6lc261114/target/runtime-preplan-static-metadata-owner-20261126-01/PHASE6-NATIVE-RUNTIME-MANIFEST-CANDIDATE-v06.proposed.json")
        runtime=json.loads(candidate_path.read_bytes())["candidateBody"]
        runtime=json.loads(json.dumps(runtime));runtime["sealedDeploymentManifest"]=True
        runtime["bootstrapScript"]["versionId"]="SYNTHETIC-TEST-ONLY-bootstrap"
        source_files={
            "OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz":Path(r"C:/Users/shaza/GitHub/UIC/CS 441/ScholarChain/target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz"),
            "custom-spark-3.5.7-scala2.13-yarn.tgz":Path(r"C:/Users/shaza/GitHub/UIC/CS 441/ScholarChain/target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz"),
            "spark-yarn-jars-3.5.7-scala2.13.zip":Path(r"C:/Users/shaza/GitHub/UIC/CS 441/ScholarChain/target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip"),
            "runtime-code-root.zip":Path(r"C:/s6lc261114/target/qualified-runtime-source-archive-owner-20261126-01/runtime-code-root.qualified-8edcd46.zip"),
        }
        with tempfile.TemporaryDirectory(prefix="bootstrap-artifact-loop-test-") as temp_text:
            temp=Path(temp_text);manifest_path=temp/"runtime-manifest.json";destination=temp/"runtime"
            manifest_path.write_text(json.dumps(runtime,sort_keys=True),encoding="utf-8")
            def execute(doc, expected_calls):
                calls=[]
                manifest_path.write_text(json.dumps(doc,sort_keys=True),encoding="utf-8")
                def fake_run(args,*args_rest,**kwargs):
                    args=[str(x) for x in args]
                    if args and args[0]=="aws":
                        self.assertEqual(args[:3],["aws","s3api","get-object"])
                        bucket=args[args.index("--bucket")+1];key=args[args.index("--key")+1]
                        version=args[args.index("--version-id")+1];target=Path(args[-1])
                        row=next(x for x in doc["artifacts"] if x["uri"]==f"s3://{bucket}/{key}")
                        self.assertEqual(version,row["versionId"])
                        self.assertEqual(args[args.index("--expected-bucket-owner")+1],"001531385091")
                        self.assertEqual(args[args.index("--region")+1],"us-east-2")
                        source_path=source_files[Path(row["path"]).name]
                        self.assertEqual((source_path.stat().st_size,hashlib.sha256(source_path.read_bytes()).hexdigest()),
                                         (row["bytes"],row["sha256"]))
                        target.parent.mkdir(parents=True,exist_ok=True);os.link(source_path,target);calls.append((bucket,key,version))
                    elif args and args[0]=="tar":
                        self.assertEqual(args[1],"-xzf");self.assertIn("--strip-components",args)
                        Path(args[args.index("-C")+1]).mkdir(parents=True,exist_ok=True)
                    else:
                        raise AssertionError("unexpected subprocess in extracted bootstrap artifact validator")
                    return subprocess.CompletedProcess(args,0,stdout=b"",stderr=b"")
                with patch.object(subprocess,"run",fake_run),patch.object(sys,"argv",["bootstrap-artifact-validator",str(manifest_path),str(destination)]):
                    exec(compile(block,str(b_script)+"::<first-artifact-validator>","exec"),{"__name__":"__main__"})
                self.assertEqual(len(calls),expected_calls)
                return calls
            calls=execute(runtime,4)
            self.assertEqual(len(calls),4)
            wrong=json.loads(json.dumps(runtime));wrong["artifacts"][0]["path"]="../../unapproved.tar.gz"
            with self.assertRaises(SystemExit):
                execute(wrong,0)

    def test_runtime_manifest_rejects_unknown_present_contract_instead_of_legacy_fallback(self):
        _,planned,runtime,stage,refs=self.make_bootstrap_metadata_fixture()
        runtime["phase6ExecutionContract"]="scholarchain.unknown.v999"
        with self.assertRaisesRegex(MOD.PublicationError,"unsupported Phase6 execution contract"):
            MOD.validate_bootstrap_metadata_pair(runtime,stage,planned,refs,
                {role:dict(value) for role,value in runtime["phase6OperationalPackage"].items()})

    def test_native_runtime_inventory_binds_exact_four_receipts_and_actual_stage_tools(self):
        module=self._fresh_cli_module("campaign_artifact_publish_native_runtime_receipt_join")
        planned,_=module._phase6_planned_binding();run_id=planned["bootstrapRunId"]
        _,role_payloads=self.load_actual_preplan_role_fixture(module,"A3")
        candidate=json.loads(Path(r"C:/s6lc261114/target/runtime-preplan-static-metadata-owner-20261126-01/PHASE6-NATIVE-RUNTIME-MANIFEST-CANDIDATE-v06.proposed.json").read_bytes())
        runtime=json.loads(json.dumps(candidate["candidateBody"]))
        runtime["sealedDeploymentManifest"]=True  # synthetic test-only receipt-complete body
        bootstrap=runtime["bootstrapScript"];bootstrap["versionId"]="SYNTHETIC-TEST-ONLY-bootstrap"
        root=Path(tempfile.mkdtemp(prefix="native-runtime-receipt-join-"));objects=root/"objects";receipts=root/"receipts";invroot=root/"inventories"
        for folder in (objects,receipts,invroot):folder.mkdir(parents=True,exist_ok=True)
        preplan_dir=objects/"phase6-preplan-inputs"/run_id;preplan_dir.mkdir(parents=True)
        preplan_rows=[]
        for role,payload in role_payloads.items():
            file=preplan_dir/module.PHASE6_METADATA_ROLE_FILES[role];file.write_bytes(payload)
            digest=hashlib.sha256(payload).hexdigest();key=f"artifacts/phase15/native-ab-20261126-01/operational/inputs/{run_id}/sha256/{digest}/{file.name}"
            version=f"SYNTHETIC-TEST-ONLY-{role}"
            preplan_rows.append({"role":role,"uri":f"s3://scholarchain-course-artifacts-{module.ACCOUNT}/{key}","versionId":version,
                "currentVersionId":version,"sha256":digest,"currentSha256":digest,"readbackSha256":digest,
                "bytes":len(payload),"currentBytes":len(payload),"readbackBytes":len(payload),"putStatus":"SUCCEEDED","readbackStatus":"PASS"})
        def receipt(payload):
            path=receipts/payload["name"];raw=json.dumps(payload,sort_keys=True,indent=2).encode()+b"\n";path.write_bytes(raw);return path,raw
        preplan_path,preplan_raw=receipt({"name":f"phase6-preplan-inputs.{run_id}.receipt.actual.json","schema":module.RUNTIME_BATCH_RECEIPT_SCHEMA,
            "status":"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN","batchKind":module.PHASE6_METADATA_BATCH_KIND,
            "metadataProfile":"phase6-preplan-inputs","account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,"objects":preplan_rows})
        bootstrap_uri=bootstrap["uri"]
        boot_row={"role":"bootstrapScript","uri":bootstrap_uri,"versionId":bootstrap["versionId"],"currentVersionId":bootstrap["versionId"],
            "sha256":module.PHASE6_BOOTSTRAP_SCRIPT_SHA256,"currentSha256":module.PHASE6_BOOTSTRAP_SCRIPT_SHA256,
            "readbackSha256":module.PHASE6_BOOTSTRAP_SCRIPT_SHA256,"bytes":module.PHASE6_BOOTSTRAP_SCRIPT_BYTES,
            "currentBytes":module.PHASE6_BOOTSTRAP_SCRIPT_BYTES,"readbackBytes":module.PHASE6_BOOTSTRAP_SCRIPT_BYTES,
            "putStatus":"SUCCEEDED","readbackStatus":"PASS"}
        bootstrap_path,bootstrap_raw=receipt({"name":"phase6-bootstrap-script.receipt.actual.json","schema":module.RUNTIME_BATCH_RECEIPT_SCHEMA,
            "status":"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN","batchKind":module.PHASE6_METADATA_BATCH_KIND,
            "metadataProfile":"phase6-bootstrap-script","account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,"objects":[boot_row]})
        runtime_dir=objects/"phase6-runtime-manifest";runtime_dir.mkdir(parents=True)
        runtime_raw=json.dumps(runtime,sort_keys=True,indent=2).encode()+b"\n"
        (runtime_dir/module.PHASE6_METADATA_ROLE_FILES["runtimeManifest"]).write_bytes(runtime_raw)
        stage_path=Path(r"C:/s6lc261114/target/runtime-preplan-static-metadata-owner-20261126-01/materialized/phase6-stage-manifest/phase6-stage-manifest.json")
        stage_receipt=Path(r"C:/sc-runtime-metadata-publisher-1069-20261126-01/source/evidence/phase6-metadata-receipts/phase6-stage-manifest.receipt.actual.json")
        tools_receipt=Path(r"C:/sc-runtime-metadata-publisher-1069-20261126-01/source/evidence/runtime-ops-tools.receipt.actual.json")
        self.assertEqual(hashlib.sha256(stage_receipt.read_bytes()).hexdigest(),"c19da67e33e84c7de939b09fd8a81f535a59ab54a9a85069d69070c2fcad5bd2")
        self.assertEqual(hashlib.sha256(tools_receipt.read_bytes()).hexdigest(),"168a1ebc348361b2f21765d24938d39e1f97def21bf6951815771d569dda6506")
        bindings={"stageManifestReceiptSha256":hashlib.sha256(stage_receipt.read_bytes()).hexdigest(),
            "operationalToolsReceiptSha256":hashlib.sha256(tools_receipt.read_bytes()).hexdigest(),
            "preplanInputsReceiptSha256":hashlib.sha256(preplan_raw).hexdigest(),
            "bootstrapReceiptSha256":hashlib.sha256(bootstrap_raw).hexdigest()}
        inventory={"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED","profile":"phase6-runtime-manifest",
            "account":module.ACCOUNT,"region":module.REGION,"bucket":f"scholarchain-course-artifacts-{module.ACCOUNT}",
            "runtimePrefix":planned["runtimePrefix"],"runId":run_id,"sourceCommit":"10157101aea55f8fd2f00f9bedab9ca48da1380e",
            "clusterId":None,"planSha256":None,"receiptBindings":bindings,
            "objects":[{"role":"runtimeManifest","sha256":hashlib.sha256(runtime_raw).hexdigest(),"bytes":len(runtime_raw)}]}
        inventory_raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";inventory_sha=hashlib.sha256(inventory_raw).hexdigest()
        inventory_path=invroot/f"phase6-runtime-manifest.{inventory_sha}.json";inventory_path.write_bytes(inventory_raw)
        receipt_paths=dict(module.PHASE6_METADATA_RECEIPT_PATHS);receipt_paths["phase6-bootstrap-script"]=bootstrap_path
        with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",invroot),patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",objects),\
             patch.object(module,"PHASE6_METADATA_RECEIPT_ROOT",receipts),patch.object(module,"PHASE6_METADATA_RECEIPT_PATHS",receipt_paths),\
             patch.object(module,"PHASE6_STAGE_MANIFEST_RECEIPT_PATH",stage_receipt),patch.object(module,"PHASE6_OPS_TOOLS_RECEIPT_PATH",tools_receipt),\
             patch.object(module,"PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH",stage_path):
            scope=module.build_phase6_metadata_scope(inventory_path,inventory_sha,"phase6-runtime-manifest")
            self.assertEqual(scope["limits"]["exactPutCalls"],1)
            self.assertEqual(scope["sourceEvidence"]["ownerInventoryStatus"],"OWNER_PREPARED_NOT_AUTHORIZED")
            runtime_path=runtime_dir/module.PHASE6_METADATA_ROLE_FILES["runtimeManifest"]
            unknown_runtime=json.loads(runtime_path.read_bytes());unknown_runtime["phase6ExecutionContract"]="scholarchain.unknown.v999"
            unknown_raw=json.dumps(unknown_runtime,sort_keys=True,indent=2).encode()+b"\n";runtime_path.write_bytes(unknown_raw)
            unknown_inventory=json.loads(inventory_path.read_bytes());unknown_inventory["objects"][0].update(sha256=hashlib.sha256(unknown_raw).hexdigest(),bytes=len(unknown_raw))
            unknown_inv_raw=json.dumps(unknown_inventory,sort_keys=True,indent=2).encode()+b"\n";unknown_sha=hashlib.sha256(unknown_inv_raw).hexdigest()
            unknown_path=invroot/f"phase6-runtime-manifest.{unknown_sha}.json";unknown_path.write_bytes(unknown_inv_raw)
            with self.assertRaisesRegex(module.PublicationError,"unsupported Phase6 execution contract"):
                module.build_phase6_metadata_scope(unknown_path,unknown_sha,"phase6-runtime-manifest")
            runtime_path.write_bytes(runtime_raw)
            bad=json.loads(inventory_path.read_bytes());bad["receiptBindings"].pop("bootstrapReceiptSha256")
            bad_raw=json.dumps(bad,sort_keys=True,indent=2).encode()+b"\n";bad_sha=hashlib.sha256(bad_raw).hexdigest()
            bad_path=invroot/f"phase6-runtime-manifest.{bad_sha}.json";bad_path.write_bytes(bad_raw)
            with self.assertRaisesRegex(module.PublicationError,"exact prior receipt hashes"):
                module.build_phase6_metadata_scope(bad_path,bad_sha,"phase6-runtime-manifest")

    def test_bootstrap_script_profile_proves_git_lf_blob_and_materializes_only_canonical_bytes(self):
        module=self._fresh_cli_module("campaign_artifact_publish_bootstrap_script_git_proof")
        candidate=Path(r"C:/s6lc261114/target/bootstrap-native-input-contract-owner-20261126-01/candidate/scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh")
        raw=candidate.read_bytes(); canonical=raw.replace(b"\r\n",b"\n")
        self.assertEqual((len(canonical),hashlib.sha256(canonical).hexdigest()),
                         (module.PHASE6_BOOTSTRAP_SCRIPT_BYTES,module.PHASE6_BOOTSTRAP_SCRIPT_SHA256))
        root=Path(tempfile.mkdtemp(prefix="bs-git-test-"))
        repo=root/"repo";repo.mkdir(); repo_path="scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh"
        source=repo/Path(repo_path);source.parent.mkdir(parents=True,exist_ok=True);source.write_bytes(raw)
        env=dict(os.environ);env.update({"GIT_CONFIG_NOSYSTEM":"1","GIT_CONFIG_GLOBAL":"NUL","GIT_TERMINAL_PROMPT":"0"})
        git=str(module.PHASE6_GIT_EXE)
        for args in ([git,"init","-q",str(repo)],[git,"-C",str(repo),"config","user.email","test@example.invalid"],
                     [git,"-C",str(repo),"config","user.name","Synthetic Test"],[git,"-C",str(repo),"config","core.autocrlf","true"],
                     [git,"-C",str(repo),"add",repo_path],[git,"-C",str(repo),"commit","-qm","synthetic source proof"]):
            completed=subprocess.run(args,capture_output=True,env=env,timeout=10)
            self.assertEqual(completed.returncode,0,completed.stderr.decode("utf-8","replace"))
        commit=subprocess.run([git,"-C",str(repo),"rev-parse","HEAD"],capture_output=True,env=env,timeout=10)
        source_commit=commit.stdout.decode("ascii").strip()
        object_root=root/"objects";fixed=dict(module.PHASE6_FIXED_SOURCE_ROLES)
        fixed["bootstrapScript"]=(repo_path,Path("unused-test-carrier"),module.PHASE6_BOOTSTRAP_SCRIPT_SHA256,module.PHASE6_BOOTSTRAP_SCRIPT_BYTES)
        with patch.object(module,"PHASE6_SOURCE_REPO_ROOT",repo),patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root),\
             patch.object(module,"PHASE6_FIXED_SOURCE_ROLES",fixed):
            output=module._verify_phase6_fixed_source(source_commit,"bootstrapScript",module.PHASE6_BOOTSTRAP_SCRIPT_SHA256,module.PHASE6_BOOTSTRAP_SCRIPT_BYTES)
            self.assertEqual(output.read_bytes(),canonical)
            self.assertEqual((output.stat().st_size,hashlib.sha256(output.read_bytes()).hexdigest()),
                             (module.PHASE6_BOOTSTRAP_SCRIPT_BYTES,module.PHASE6_BOOTSTRAP_SCRIPT_SHA256))
            with self.assertRaisesRegex(module.PublicationError,"exact reviewed source pin"):
                module._verify_phase6_fixed_source(source_commit,"bootstrapScript","0"*64,module.PHASE6_BOOTSTRAP_SCRIPT_BYTES)
            planned,_=module._phase6_planned_binding();inventory_root=root/"inventories";inventory_root.mkdir()
            inventory={"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
                "profile":"phase6-bootstrap-script","account":module.ACCOUNT,"region":module.REGION,
                "bucket":f"scholarchain-course-artifacts-{module.ACCOUNT}","runtimePrefix":planned["runtimePrefix"],
                "runId":planned["bootstrapRunId"],"sourceCommit":source_commit,"clusterId":None,"planSha256":None,
                "objects":[{"role":"bootstrapScript","sha256":module.PHASE6_BOOTSTRAP_SCRIPT_SHA256,
                            "bytes":module.PHASE6_BOOTSTRAP_SCRIPT_BYTES}]}
            inventory_raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n"
            inventory_sha=hashlib.sha256(inventory_raw).hexdigest()
            inventory_path=inventory_root/f"phase6-bootstrap-script.{inventory_sha}.json";inventory_path.write_bytes(inventory_raw)
            owner_root=root/"owner";prepared=owner_root/"evidence"/"prepared-scope.test-only.json"
            with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_root),\
                 patch.object(module,"OWNER_ROOT",owner_root),\
                 redirect_stdout(StringIO()) as stdout:
                self.assertEqual(module.main(["prepare-metadata","--inventory",str(inventory_path),
                    "--inventory-sha256",inventory_sha,"--profile","phase6-bootstrap-script","--output",str(prepared)]),
                    0,stdout.getvalue())
            scope=json.loads(prepared.read_bytes())
            self.assertEqual(scope["status"],"PREPARED_NOT_AUTHORIZED")
            self.assertEqual(scope["objects"][0]["sha256"],module.PHASE6_BOOTSTRAP_SCRIPT_SHA256)
            self.assertEqual(Path(scope["objects"][0]["localPath"]).read_bytes(),canonical)

    def test_public_prepare_native_stage_manifest_binds_actual_a3_b3_preplan_receipts(self):
        module=self._fresh_cli_module("campaign_artifact_publish_native_stage_manifest")
        planned,_=module._phase6_planned_binding()
        expected_roles=("phase6-input-manifest","phase6-policy-file","phase6-build-file")
        outputs=[]
        for run_id in (planned["bootstrapRunId"],planned["laterRunId"]):
            ip,ih,receipt_root,object_root,profile_root,document,_=self.make_native_stage_manifest_fixture(module,run_id)
            out=Path(self.temp.name)/f"native-stage-{run_id}.prepared.test-only.json"
            with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),\
                 patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root),\
                 patch.object(module,"PHASE6_METADATA_RECEIPT_ROOT",receipt_root),redirect_stdout(StringIO()) as stdout:
                self.assertEqual(module.main(["prepare-metadata","--inventory",str(ip),"--inventory-sha256",ih,
                    "--profile","phase6-native-stage-manifest","--output",str(out)]),0,stdout.getvalue())
            scope=json.loads(out.read_text(encoding="utf-8"))
            self.assertEqual(tuple(x["role"] for x in scope["objects"]),("nativeStageManifest",))
            self.assertEqual(tuple(x["role"] for x in document["objects"]),expected_roles)
            self.assertTrue(all(x["key"].startswith(f"artifacts/phase15/native-ab-20261126-01/operational/stage-manifests/{run_id}/sha256/") for x in scope["objects"]))
            outputs.append(scope["objects"][0]["key"])
        self.assertNotEqual(outputs[0],outputs[1])

    def test_native_stage_manifest_rejects_bad_receipt_refs_and_hdfs_contract(self):
        module=self._fresh_cli_module("campaign_artifact_publish_bad_native_stage_manifest")
        planned,_=module._phase6_planned_binding()
        for name,mutate in (("wrong-uri",lambda d:d["objects"][0].update(uri="s3://wrong/key")),
                            ("wrong-destination",lambda d:d["objects"][1].update(destination="hdfs:///wrong")),
                            ("wrong-relative",lambda d:d["objects"][2].update(relativePath="../build.sbt")),
                            ("extra-row",lambda d:d["objects"].append(dict(d["objects"][0]))),
                            ("wrong-bound",lambda d:d.update(maxTotalBytes=True))):
            with self.subTest(name=name):
                ip,ih,receipt_root,object_root,profile_root,document,inventory=self.make_native_stage_manifest_fixture(module,planned["laterRunId"])
                mutate(document)
                payload=json.dumps(document,sort_keys=True,indent=2).encode()+b"\n"
                (profile_root/module.PHASE6_METADATA_ROLE_FILES["nativeStageManifest"]).write_bytes(payload)
                inventory["objects"][0].update(sha256=hashlib.sha256(payload).hexdigest(),bytes=len(payload))
                inventory["receiptBindings"]["preplanInputsReceiptSha256"]="0"*64 if name=="wrong-uri" else inventory["receiptBindings"]["preplanInputsReceiptSha256"]
                raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";digest=hashlib.sha256(raw).hexdigest()
                bad=ip.parent/f"phase6-native-stage-manifest.{digest}.json";bad.write_bytes(raw)
                out=Path(self.temp.name)/(name+".native-stage-must-not-exist.json")
                with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",bad.parent),\
                     patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root),\
                     patch.object(module,"PHASE6_METADATA_RECEIPT_ROOT",receipt_root),redirect_stdout(StringIO()):
                    code=module.main(["prepare-metadata","--inventory",str(bad),"--inventory-sha256",digest,
                        "--profile","phase6-native-stage-manifest","--output",str(out)])
                self.assertNotEqual(code,0);self.assertFalse(out.exists())

    def test_stage_manifest_and_runtime_manifest_are_separate_receipt_ordered_rounds(self):
        ip,root,ih,stage_receipt,tools_receipt=self.make_bootstrap_pair_inventory_fixture()
        inv=json.loads(ip.read_text(encoding="utf-8"));bindings=inv["receiptBindings"]
        self.assertTrue((root/"phase6-stage-manifest"/"phase6-stage-manifest.json").is_file())
        self.assertEqual(set(bindings),{"stageManifestReceiptSha256","operationalToolsReceiptSha256"})
        profile_root_saved=(MOD.PHASE6_METADATA_INVENTORY_ROOT); MOD.PHASE6_METADATA_INVENTORY_ROOT=ip.parent
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",root),\
             patch.object(MOD,"PHASE6_STAGE_MANIFEST_RECEIPT_PATH",stage_receipt),patch.object(MOD,"PHASE6_OPS_TOOLS_RECEIPT_PATH",tools_receipt),patch.object(MOD,"PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH",root/"phase6-stage-manifest"/"phase6-stage-manifest.json"):
            scope=MOD.build_phase6_metadata_scope(ip,ih,"phase6-runtime-manifest")
        self.assertEqual(scope["limits"]["exactPutCalls"],1)
        wrong=stage_receipt.with_name("wrong-stage-receipt.test-only.json");wrong.write_text("{}",encoding="utf-8")
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",root),\
             patch.object(MOD,"PHASE6_STAGE_MANIFEST_RECEIPT_PATH",wrong),patch.object(MOD,"PHASE6_OPS_TOOLS_RECEIPT_PATH",tools_receipt),patch.object(MOD,"PHASE6_STAGE_MANIFEST_MATERIALIZED_PATH",root/"phase6-stage-manifest"/"phase6-stage-manifest.json"):
            with self.assertRaisesRegex(MOD.PublicationError,"receipt"):
                MOD.build_phase6_metadata_scope(ip,ih,"phase6-runtime-manifest")

    def test_public_phase4_dblp_sidecar_prepare_binds_actual_a3_and_b3_outputs(self):
        module=self._fresh_cli_module("campaign_artifact_publish_dblp_sidecar_public")
        planned,_=module._phase6_planned_binding(); scopes=[]
        for run_id in (planned["bootstrapRunId"],planned["laterRunId"]):
            inventory_path,inventory_sha,inventory,inventory_root=self.make_dblp_sidecar_inventory_fixture(module,run_id)
            with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inventory_root):
                out=Path(self.temp.name)/f"dblp-sidecar-{inventory['objects'][0]['bytes']}-scope.test-only.json"
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(module.main(["prepare-metadata","--inventory",str(inventory_path),"--inventory-sha256",inventory_sha,"--profile","phase4-dblp-sidecar","--output",str(out)]),0,stdout.getvalue())
            scope=json.loads(out.read_text(encoding="utf-8"));self.assertEqual(scope["sourceEvidence"]["plannedRunId"],run_id)
            self.assertEqual(len(scope["objects"]),1);self.assertEqual(scope["objects"][0]["role"],"dblpSidecar")
            spec=module.PHASE4_DBLP_SIDECAR_BY_RUN[run_id]
            self.assertEqual((scope["objects"][0]["sha256"],scope["objects"][0]["bytes"]),(spec["sha256"],spec["bytes"]))
            scopes.append(scope)
        self.assertNotEqual(scopes[0]["objects"][0]["uri"],scopes[1]["objects"][0]["uri"])
        self.assertNotEqual(module._phase6_metadata_receipt_path("phase4-dblp-sidecar",planned["bootstrapRunId"]),module._phase6_metadata_receipt_path("phase4-dblp-sidecar",planned["laterRunId"]))

    def test_public_phase4_dblp_sidecar_refuses_fabricated_acquisition_id(self):
        module=self._fresh_cli_module("campaign_artifact_publish_dblp_sidecar_semantics_negative")
        planned,_=module._phase6_planned_binding();run_id=planned["bootstrapRunId"]
        spec=module.PHASE4_DBLP_SIDECAR_BY_RUN[run_id]
        test_root=Path(tempfile.mkdtemp(prefix="dblp-sidecar-fabricated-test-only-",dir=self.temp.name))
        payload=json.loads((module.PHASE4_DBLP_SIDECAR_SOURCE_ROOT/f"dblp-{spec['count']}.metadata.provenance.json").read_text(encoding="utf-8"))
        payload["historicalAcquisitionRunId"]="SYNTHETIC-FABRICATED-TEST-ONLY"
        bad=test_root/f"dblp-{spec['count']}.metadata.provenance.json";bad.write_text(json.dumps(payload,indent=2,sort_keys=True)+"\n",encoding="utf-8")
        bad_spec={**spec,"sha256":hashlib.sha256(bad.read_bytes()).hexdigest(),"bytes":bad.stat().st_size}
        inv_path,inv_sha,_,inv_root=self.make_dblp_sidecar_inventory_fixture(module,run_id,bad,bad_spec)
        outputs=Path(self.temp.name)/"dblp-sidecar-invalid-scope.test-only.json"
        with patch.object(module,"PHASE4_DBLP_SIDECAR_SOURCE_ROOT",test_root),patch.object(module,"PHASE4_DBLP_SIDECAR_BY_RUN",{**module.PHASE4_DBLP_SIDECAR_BY_RUN,run_id:bad_spec}),patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inv_root),redirect_stdout(StringIO()) as stdout:
            code=module.main(["prepare-metadata","--inventory",str(inv_path),"--inventory-sha256",inv_sha,"--profile","phase4-dblp-sidecar","--output",str(outputs)])
        self.assertEqual(code,2,stdout.getvalue());self.assertFalse(outputs.exists());self.assertIn("truthful retrospective",stdout.getvalue())

    def test_preplan_inputs_support_both_exact_runs_with_disjoint_materialization_and_receipts(self):
        planned,_=MOD._phase6_planned_binding()
        paths=[]
        for run_id in (planned["bootstrapRunId"],planned["laterRunId"]):
            ip,object_root,ih,_=self.make_metadata_inventory_fixture(MOD,"phase6-preplan-inputs",run_id)
            with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",ip.parent),patch.object(MOD,"PHASE6_METADATA_OBJECT_ROOT",object_root.parents[1]):
                scope=MOD.build_phase6_metadata_scope(ip,ih,"phase6-preplan-inputs")
            self.assertEqual(scope["sourceEvidence"]["plannedRunId"],run_id)
            config=json.loads((object_root/MOD.PHASE6_METADATA_ROLE_FILES["sparkConfigTemplate"]).read_bytes())
            self.assertEqual(config["runId"],run_id)
            self.assertEqual(config["partitions"],8 if run_id==planned["bootstrapRunId"] else 20)
            paths.append((object_root,MOD._phase6_metadata_receipt_path("phase6-preplan-inputs",run_id)))
        self.assertNotEqual(paths[0][0],paths[1][0])
        self.assertNotEqual(paths[0][1],paths[1][1])

    def test_finite_phase6_profiles_bind_fixed_roles_and_keep_materializer_inline(self):
        self.assertEqual(MOD.PHASE6_METADATA_PROFILES["phase6-node-tools"],
                         ("phase4Helper", "phase6Helper", "pairSelector"))
        self.assertEqual(MOD.PHASE6_METADATA_PROFILES["phase5-resolver-artifact"], ("resolverArtifact",))
        self.assertEqual(MOD.PHASE6_METADATA_PROFILES["phase4-native-binding"], ("phase4NativeBinding",))
        self.assertEqual(MOD.PHASE6_METADATA_PROFILES["phase4-execution-request"], ("phase4ExecutionRequest",))
        self.assertEqual(MOD.PHASE6_METADATA_PROFILES["phase6-execution-request"], ("phase6ExecutionRequest",))
        self.assertNotIn("materializer", {role.lower() for roles in MOD.PHASE6_METADATA_PROFILES.values() for role in roles})
        self.assertNotIn("phase6-postapply-request", MOD.PHASE6_METADATA_PROFILES)
        self.assertEqual(MOD.PHASE6_REQUEST_SCHEMA,"scholarchain.phase6-stage-submit-export.v10")
        self.assertEqual(MOD.PHASE6_REQUEST_SCHEMA_SHA256,"fc10fb2bbf5de42895d0d77a01a78b2842d6eb8e79188d9fbd254657d4047d85")
        with self.assertRaisesRegex(MOD.PublicationError,"fixed allowlist"):
            MOD._phase6_inventory_role_schema("arbitrary-upload")

    def test_final_v10_helper_and_schema_accept_only_closed_a_b_resource_profiles(self):
        helper_path=Path(r"C:/s6lc261114/target/phase6-stage-submit-operational-route-owner-20261126-01/snapshot-v8-final-v10/candidate/scripts/phase6/emr/phase6_stage_submit_export.py")
        self.assertEqual(MOD.sha_file(helper_path),(MOD.PHASE6_HELPER_SHA256,87_482))
        module=MOD._load_fixed_helper(helper_path,"phase6_v10_resource_profile_test_only")
        a={"profile":"A","executorCores":1,"executorMemoryMiB":2048,"executorMemoryOverheadMiB":512,
            "driverCores":1,"driverMemoryMiB":2048,"driverMemoryOverheadMiB":512,"dynamicAllocation":False,
            "executorInstances":2,"defaultParallelism":8,"sqlShufflePartitions":8}
        b={**a,"profile":"B","dynamicAllocation":True,"defaultParallelism":20,"sqlShufflePartitions":20}
        module.validate_spark_resources(a);module.validate_spark_resources(b)
        with self.assertRaises(module.RequestError):
            module.validate_spark_resources({**b,"dynamicAllocation":False})
        schema=json.loads(MOD.PHASE6_REQUEST_SCHEMA_PATH.read_bytes())
        one_of=schema["properties"]["sparkResources"]["oneOf"]
        self.assertEqual(len(one_of),2)
        self.assertEqual(one_of[0]["properties"]["profile"]["const"],"A")
        self.assertEqual(one_of[0]["properties"]["sqlShufflePartitions"]["const"],8)
        self.assertEqual(one_of[1]["properties"]["profile"]["const"],"B")
        self.assertEqual(one_of[1]["properties"]["dynamicAllocation"]["const"],True)
        self.assertEqual(one_of[1]["properties"]["sqlShufflePartitions"]["const"],20)

    def test_fixed_request_profiles_are_run_scoped_and_a3_b3_receipts_are_disjoint(self):
        planned,_=MOD._phase6_planned_binding()
        for profile in ("phase4-native-binding","phase4-execution-request","phase6-execution-request"):
            a=MOD._phase6_metadata_receipt_path(profile,planned["bootstrapRunId"])
            b=MOD._phase6_metadata_receipt_path(profile,planned["laterRunId"])
            self.assertIsNotNone(a); self.assertIsNotNone(b); self.assertNotEqual(a,b)
        self.assertEqual(MOD.PHASE6_METADATA_PROFILES["phase4-execution-request"],("phase4ExecutionRequest",))

    def test_native_binding_inventory_requires_exact_preplan_receipt_binding(self):
        planned,_=MOD._phase6_planned_binding()
        root=Path(self.temp.name)/"native-binding-inventory-test-only";root.mkdir()
        inventory={"schema":MOD.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
            "profile":"phase4-native-binding","account":MOD.ACCOUNT,"region":MOD.REGION,
            "bucket":f"scholarchain-course-artifacts-{MOD.ACCOUNT}","runtimePrefix":planned["runtimePrefix"],
            "runId":planned["bootstrapRunId"],"sourceCommit":"a"*40,"clusterId":None,"planSha256":None,
            "objects":[{"role":"phase4NativeBinding","sha256":"1"*64,"bytes":100}]}
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";digest=hashlib.sha256(raw).hexdigest()
        path=root/f"phase4-native-binding.{digest}.json";path.write_bytes(raw)
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",root):
            with self.assertRaisesRegex(MOD.PublicationError,"exact closed schema"):
                MOD._read_phase6_metadata_inventory(path,digest,"phase4-native-binding")

    def test_postapply_request_profiles_refuse_missing_actual_cluster_or_plan(self):
        planned,_=MOD._phase6_planned_binding()
        root=Path(self.temp.name)/"postapply-request-inventory-test-only";root.mkdir()
        inventory={"schema":MOD.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
            "profile":"phase6-execution-request","account":MOD.ACCOUNT,"region":MOD.REGION,
            "bucket":f"scholarchain-course-artifacts-{MOD.ACCOUNT}","runtimePrefix":planned["runtimePrefix"],
            "runId":planned["laterRunId"],"sourceCommit":"a"*40,"clusterId":None,"planSha256":None,
            "receiptBindings":{"preplanInputsReceiptSha256":"1"*64,"nodeToolsReceiptSha256":"2"*64,
                "resolverArtifactReceiptSha256":"3"*64,"runtimeManifestReceiptSha256":"4"*64},
            "objects":[{"role":"phase6ExecutionRequest","sha256":"1"*64,"bytes":100}]}
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";digest=hashlib.sha256(raw).hexdigest()
        path=root/f"phase6-execution-request.{digest}.json";path.write_bytes(raw)
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",root):
            with self.assertRaisesRegex(MOD.PublicationError,"actual cluster/plan bindings"):
                MOD._read_phase6_metadata_inventory(path,digest,"phase6-execution-request")

    def test_bounded_resolver_profile_accepts_only_actual_pinned_build_output(self):
        planned,_=MOD._phase6_planned_binding()
        root=Path(self.temp.name)/"resolver-artifact-inventory-test-only";root.mkdir()
        row={"role":"resolverArtifact","sha256":MOD.PHASE5_RESOLVER_SHA256,"bytes":MOD.PHASE5_RESOLVER_BYTES}
        inventory={"schema":MOD.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
            "profile":"phase5-resolver-artifact","account":MOD.ACCOUNT,"region":MOD.REGION,
            "bucket":f"scholarchain-course-artifacts-{MOD.ACCOUNT}","runtimePrefix":planned["runtimePrefix"],
            "runId":planned["bootstrapRunId"],"sourceCommit":"a"*40,"clusterId":None,"planSha256":None,"objects":[row]}
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n"; digest=hashlib.sha256(raw).hexdigest()
        path=root/f"phase5-resolver-artifact.{digest}.json";path.write_bytes(raw)
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",root):
            scope=MOD.build_phase6_metadata_scope(path,digest,"phase5-resolver-artifact")
        self.assertEqual(scope["objects"][0]["sha256"],MOD.PHASE5_RESOLVER_SHA256)
        self.assertEqual(Path(scope["objects"][0]["localPath"]),MOD.PHASE5_RESOLVER_PATH)
        bad={**inventory,"objects":[{**row,"sha256":"0"*64}]}
        badraw=json.dumps(bad,sort_keys=True,indent=2).encode()+b"\n";baddigest=hashlib.sha256(badraw).hexdigest()
        badpath=root/f"phase5-resolver-artifact.{baddigest}.json";badpath.write_bytes(badraw)
        with patch.object(MOD,"PHASE6_METADATA_INVENTORY_ROOT",root):
            with self.assertRaisesRegex(MOD.PublicationError,"exact bounded build output pin"):
                MOD.build_phase6_metadata_scope(badpath,baddigest,"phase5-resolver-artifact")

    def test_public_prepare_metadata_resolver_profile_is_offline_and_exact(self):
        module=self._fresh_cli_module("campaign_artifact_publish_resolver_public_prepare")
        planned,_=module._phase6_planned_binding()
        root=Path(self.temp.name)/"resolver-public-prepare-test-only";root.mkdir()
        inventory={"schema":module.PHASE6_METADATA_SCHEMA,"status":"OWNER_PREPARED_NOT_AUTHORIZED",
            "profile":"phase5-resolver-artifact","account":module.ACCOUNT,"region":module.REGION,
            "bucket":f"scholarchain-course-artifacts-{module.ACCOUNT}","runtimePrefix":planned["runtimePrefix"],
            "runId":planned["bootstrapRunId"],"sourceCommit":"a"*40,"clusterId":None,"planSha256":None,
            "objects":[{"role":"resolverArtifact","sha256":module.PHASE5_RESOLVER_SHA256,"bytes":module.PHASE5_RESOLVER_BYTES}]}
        raw=json.dumps(inventory,sort_keys=True,indent=2).encode()+b"\n";digest=hashlib.sha256(raw).hexdigest()
        path=root/f"phase5-resolver-artifact.{digest}.json";path.write_bytes(raw)
        output=root/"prepared-scope.test-only.json"
        with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",root),patch.object(module,"OWNER_ROOT",root),redirect_stdout(StringIO()) as stdout:
            code=module.main(["prepare-metadata","--inventory",str(path),"--inventory-sha256",digest,
                              "--profile","phase5-resolver-artifact","--output",str(output)])
        self.assertEqual(code,0,stdout.getvalue())
        report=json.loads(stdout.getvalue());self.assertTrue(report["noAwsCalls"])
        prepared=json.loads(output.read_bytes())
        self.assertEqual(prepared["metadataProfile"],"phase5-resolver-artifact")
        self.assertEqual(prepared["objects"][0]["sha256"],module.PHASE5_RESOLVER_SHA256)


    def test_operational_tool_profile_refuses_unaccepted_pair_selector_pin(self):
        module=self._fresh_cli_module("campaign_artifact_publish_selector_unpinned")
        inv_path,object_root,inv_sha,inventory=self.make_metadata_inventory_fixture(module,"phase6-node-tools")
        profile_root_saved=(module.PHASE6_METADATA_INVENTORY_ROOT); module.PHASE6_METADATA_INVENTORY_ROOT=inv_path.parent
        with patch.object(module,"PHASE6_METADATA_INVENTORY_ROOT",inv_path.parent),patch.object(module,"PHASE6_METADATA_OBJECT_ROOT",object_root.parent):
            with self.assertRaisesRegex(module.PublicationError,"fixed source role differs|source commit differs from actual clean source HEAD|source bytes differ"):
                module.build_phase6_metadata_scope(inv_path,inv_sha,"phase6-node-tools")


    def test_metadata_inventory_refuses_current_draft_and_wrong_path_before_sdk(self):
        output=Path(self.temp.name)/"draft-output.json"
        raw=Path("C:/s6lc261114/target/runtime-preplan-static-metadata-owner-20261126-01/PREPLAN-BINDINGS-DRAFT-v03.json").read_bytes()
        digest=hashlib.sha256(raw).hexdigest()
        with redirect_stdout(StringIO()) as result:
            code=MOD.main(["prepare-metadata","--inventory","C:/s6lc261114/target/runtime-preplan-static-metadata-owner-20261126-01/PREPLAN-BINDINGS-DRAFT-v03.json",
                "--inventory-sha256",digest,"--profile","phase6-preplan-inputs","--output",str(Path(MOD.OWNER_ROOT)/"evidence"/"draft.json")])
        self.assertEqual(code,2,result.getvalue())
        self.assertFalse((Path(MOD.OWNER_ROOT)/"evidence"/"draft.json").exists())
        self.assertIn("profile and content-hash name",result.getvalue())
        self.assertFalse(output.exists())
        with self.assertRaises(MOD.PublicationError):
            MOD._read_phase6_metadata_inventory(Path(self.temp.name)/"arbitrary.json",digest,"phase6-preplan-inputs")


    def test_current_bootstrap_archive_refs_are_bound_to_pinned_receipts(self):
        refs=MOD.load_current_bootstrap_archive_refs()
        self.assertEqual(set(refs),{"runtime-spark-yarn","runtime-yarn-jars","runtime-jdk","qualified-runtime-code-root-zip"})
        self.assertEqual(refs["qualified-runtime-code-root-zip"]["sha256"],MOD.PRECLUSTER_CODE_ROOT_SHA256)
        self.assertEqual(refs["runtime-spark-yarn"]["versionId"],"ocSYygNMm1zgwNU.x2jqaM6TVdPv0oUy")
        self.assertEqual(refs["runtime-yarn-jars"]["versionId"],"0BYTaQmq0dkYPc6T7FrbQ_SI2hzm8s8V")
        self.assertEqual(refs["runtime-jdk"]["versionId"],".nup1mz88QBiqY35TCHIQL5i65l8DMXl")


    def test_bootstrap_metadata_pair_accepts_only_consumer_shaped_synthetic_refs(self):
        _,planned,runtime,stage,refs=self.make_bootstrap_metadata_fixture()
        package_refs={role:dict(value) for role,value in runtime["phase6OperationalPackage"].items()}
        result=MOD.validate_bootstrap_metadata_pair(runtime,stage,planned,refs,package_refs)
        self.assertEqual(result["status"],"CONSUMER_SHAPE_VALIDATED_NOT_SEALED_OR_PUBLISHED")
        self.assertEqual((result["artifactCount"],result["operationalRoleCount"]),(4,4))
        self.assertEqual(result["runId"],planned["bootstrapRunId"])

    def test_bootstrap_metadata_pair_refuses_missing_versions_and_wrong_run(self):
        _,planned,runtime,stage,refs=self.make_bootstrap_metadata_fixture()
        missing_version=json.loads(json.dumps(runtime))
        missing_version["phase6OperationalPackage"]["stageTool"]["versionId"]=None
        package_refs={role:dict(value) for role,value in runtime["phase6OperationalPackage"].items()}
        with self.assertRaisesRegex(MOD.PublicationError,"version-bound planned-prefix"):
            MOD.validate_bootstrap_metadata_pair(missing_version,stage,planned,refs,package_refs)
        wrong_run={**stage,"runId":planned["laterRunId"]}
        with self.assertRaisesRegex(MOD.PublicationError,"planned bootstrap run"):
            MOD.validate_bootstrap_metadata_pair(runtime,wrong_run,planned,refs,package_refs)
        wrong_tool=json.loads(json.dumps(runtime))
        wrong_tool["phase6OperationalPackage"]["stageTool"]["sha256"]="9"*64
        wrong_tool["phase6OperationalPackage"]["stageTool"]["uri"]=(
            planned["runtimePrefix"]+"/sha256/"+"9"*64+"/stage_hdfs_bundle.py")
        with self.assertRaisesRegex(MOD.PublicationError,"receipt role"):
            MOD.validate_bootstrap_metadata_pair(wrong_tool,stage,planned,refs,package_refs)


    def test_runtime_ops_tools_public_prepare_and_publish_dispatch_are_fake_only(self):
        prepared=Path(self.temp.name)/"ops-prepared.json"
        with redirect_stdout(StringIO()):
            self.assertEqual(MOD.main(["prepare-runtime","--batch","runtime-ops-tools","--output",str(prepared)]),0)
        self.assertTrue(prepared.is_file())
        prepared_scope=json.loads(prepared.read_text(encoding="utf-8"))
        self.assertEqual(prepared_scope["status"],"PREPARED_NOT_AUTHORIZED")

        module=self._fresh_cli_module("campaign_artifact_publish_ops_tools_actual_cli")
        test_root=Path(self.temp.name)/"ops-tools-public-cli"
        module.OWNER_ROOT=test_root
        prefix_path,_=self.make_runtime_ops_prefix_binding(module)
        with patch.object(module,"RUNTIME_OPS_PREFIX_BINDING_PATH",prefix_path):
            actual=module.build_runtime_ops_tools_scope()
        actual["status"]="COORDINATOR_APPROVED_EXACT_PUBLICATION"
        scope_raw=json.dumps(actual,sort_keys=True,indent=2).encode()+b"\n"
        issued=datetime.now(timezone.utc)
        decision={"schema":"scholarchain.phase15-campaign-publication-decision.v1",
            "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT","scopeSha256":hashlib.sha256(scope_raw).hexdigest(),
            "account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,
            "issuedUtc":issued.isoformat(),"expiresAtUtc":(issued+timedelta(minutes=30)).isoformat(),
            "maxApiCalls":16,"maxElapsedSeconds":600}
        decision_raw=json.dumps(decision,sort_keys=True,indent=2).encode()+b"\n"
        inp=test_root/"inputs";inp.mkdir(parents=True)
        scope_path,decision_path=inp/"scope.json",inp/"decision.json"
        scope_path.write_bytes(scope_raw);decision_path.write_bytes(decision_raw)
        receipt_path=test_root/"evidence"/"receipt.json"
        fake=FakeSession()
        class Config:
            def __init__(self,**kwargs): self.kwargs=kwargs
        class Boto3:
            @staticmethod
            def Session(**kwargs): return fake
        with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}), \
             patch.object(module,"RUNTIME_OPS_PREFIX_BINDING_PATH",prefix_path), \
             patch.object(module,"_load_pinned_sdk",return_value=(Boto3,object(),object(),Config)) as loader, \
             redirect_stdout(StringIO()) as output:
            code=module.main(["publish-runtime-approved","--scope",str(scope_path),
                "--scope-sha256",hashlib.sha256(scope_raw).hexdigest(),"--decision",str(decision_path),
                "--decision-sha256",hashlib.sha256(decision_raw).hexdigest(),"--receipt",str(receipt_path),"--execute"])
        self.assertEqual(code,0,output.getvalue());loader.assert_called_once()
        final=json.loads(receipt_path.read_text(encoding="utf-8"))
        self.assertEqual(final["batchKind"],"runtime-ops-tools")
        self.assertEqual(final["apiCallsStarted"],16)
        self.assertEqual(len(fake.s3.put_calls),3);self.assertEqual(len(fake.s3.get_calls),6)
        self.assertEqual(fake.sts.calls,1)

    def test_precluster_fake_publication_uses_exact_calls_versions_and_readbacks(self):
        scope = MOD.build_precluster_fixed_scope()
        scope["status"] = "COORDINATOR_APPROVED_EXACT_PUBLICATION"
        raw = json.dumps(scope, sort_keys=True, indent=2).encode() + b"\n"
        now = datetime.now(timezone.utc)
        approval = {"schema":"scholarchain.phase15-campaign-publication-decision.v1",
            "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT", "scopeSha256":hashlib.sha256(raw).hexdigest(),
            "account":MOD.ACCOUNT,"region":MOD.REGION,"profile":MOD.PROFILE,
            "issuedUtc":now.isoformat(),"expiresAtUtc":(now+timedelta(minutes=30)).isoformat(),
            "maxApiCalls":13,"maxElapsedSeconds":600}
        approval_raw = json.dumps(approval, sort_keys=True).encode()
        fake = FakeSession()
        receipt = Path(self.temp.name) / "precluster-attempt" / "receipt.json"
        with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}):
            result = MOD.execute(scope, approval, raw, approval_raw, receipt, fake)
        self.assertEqual(result["batchKind"], "precluster-bootstrap-code-root")
        self.assertEqual(result["apiCallsStarted"], 13)
        self.assertEqual(result["status"], "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN")
        self.assertEqual(len(result["objects"]), 2)
        self.assertEqual(len(fake.s3.put_calls), 2)
        self.assertEqual(len(fake.s3.get_calls), 4)
        self.assertEqual(fake.sts.calls, 1)
        self.assertTrue(all(item["readbackStatus"] == "PASS" for item in result["objects"]))
        with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}):
            with self.assertRaisesRegex(MOD.PublicationError, "receipt output already exists"):
                MOD.execute(scope, approval, raw, approval_raw, receipt, FakeSession())

    def test_public_main_prepares_precluster_batch_offline_without_changing_default(self):
        prepared = Path(self.temp.name) / "prepared-precluster.json"
        stdout = StringIO()
        with redirect_stdout(stdout):
            self.assertEqual(MOD.main(["prepare-runtime", "--output", str(prepared),
                                       "--batch", "precluster-bootstrap-code-root"]), 0)
        response = json.loads(stdout.getvalue())
        actual = json.loads(prepared.read_text(encoding="utf-8"))
        self.assertTrue(response["noAwsCalls"])
        self.assertEqual(response["batchKind"], "precluster-bootstrap-code-root")
        self.assertEqual(actual["batchKind"], "precluster-bootstrap-code-root")
        self.assertEqual(len(actual["objects"]), 2)
        default_path = Path(self.temp.name) / "prepared-default-runtime.json"
        with redirect_stdout(StringIO()):
            self.assertEqual(MOD.main(["prepare-runtime", "--output", str(default_path)]), 0)
        default_scope = json.loads(default_path.read_text(encoding="utf-8"))
        self.assertEqual(default_scope["batchKind"], "first-runtime-nine")
        self.assertEqual(len(default_scope["objects"]), 9)

    def test_public_main_runs_precluster_dispatch_with_actual_scope_and_fake_sdk_boundary(self):
        module = self._fresh_cli_module("campaign_artifact_publish_precluster_actual_cli")
        test_root = Path(self.temp.name) / "public-precluster-actual"
        module.OWNER_ROOT = test_root
        scope = module.build_precluster_fixed_scope()
        scope["status"] = "COORDINATOR_APPROVED_EXACT_PUBLICATION"
        scope_raw = json.dumps(scope, sort_keys=True, indent=2).encode() + b"\n"
        issued = datetime.now(timezone.utc)
        decision = {"schema":"scholarchain.phase15-campaign-publication-decision.v1",
            "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT", "scopeSha256":hashlib.sha256(scope_raw).hexdigest(),
            "account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,
            "issuedUtc":issued.isoformat(),"expiresAtUtc":(issued+timedelta(minutes=30)).isoformat(),
            "maxApiCalls":scope["limits"]["maxTotalAwsApiCalls"],
            "maxElapsedSeconds":scope["limits"]["maxElapsedSeconds"]}
        decision_raw = json.dumps(decision,sort_keys=True,indent=2).encode()+b"\n"
        scope_path, decision_path = test_root/"inputs"/"scope.json", test_root/"inputs"/"decision.json"
        scope_path.parent.mkdir(parents=True)
        scope_path.write_bytes(scope_raw); decision_path.write_bytes(decision_raw)
        receipt_path = test_root/"evidence"/"receipt.json"
        fake = FakeSession()
        class Config:
            def __init__(self, **kwargs): self.kwargs = kwargs
        class Boto3:
            @staticmethod
            def Session(**kwargs): return fake
        with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}), \
             patch.object(module,"_load_pinned_sdk",return_value=(Boto3,object(),object(),Config)) as sdk_loader, \
             redirect_stdout(StringIO()) as output:
            code = module.main(["publish-runtime-approved","--scope",str(scope_path),
                "--scope-sha256",hashlib.sha256(scope_raw).hexdigest(),"--decision",str(decision_path),
                "--decision-sha256",hashlib.sha256(decision_raw).hexdigest(),"--receipt",str(receipt_path),"--execute"])
        self.assertEqual(code,0,output.getvalue())
        sdk_loader.assert_called_once()
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        self.assertEqual(receipt["batchKind"],"precluster-bootstrap-code-root")
        self.assertEqual(receipt["apiCallsStarted"],13)
        self.assertEqual(receipt["status"],"PUBLISHED_READBACK_VERIFIED_NOT_FROZEN")
        self.assertEqual(len(fake.s3.put_calls),2)
        self.assertEqual(len(fake.s3.get_calls),4)
        self.assertEqual(fake.sts.calls,1)

    def test_public_main_rejects_forged_precluster_source_before_fake_sdk(self):
        for source_kind, constant_name in (("bootstrap","PRECLUSTER_BOOTSTRAP_PATH"),
                                           ("code-root","PRECLUSTER_CODE_ROOT_PATH")):
            with self.subTest(source=source_kind):
                module = self._fresh_cli_module(f"campaign_artifact_publish_precluster_forged_{source_kind}")
                test_root = Path(self.temp.name) / f"forged-{source_kind}"
                module.OWNER_ROOT = test_root
                scope = module.build_precluster_fixed_scope()
                scope["status"] = "COORDINATOR_APPROVED_EXACT_PUBLICATION"
                scope_raw = json.dumps(scope,sort_keys=True,indent=2).encode()+b"\n"
                issued = datetime.now(timezone.utc)
                decision = {"schema":"scholarchain.phase15-campaign-publication-decision.v1",
                    "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT","scopeSha256":hashlib.sha256(scope_raw).hexdigest(),
                    "account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,
                    "issuedUtc":issued.isoformat(),"expiresAtUtc":(issued+timedelta(minutes=30)).isoformat(),
                    "maxApiCalls":13,"maxElapsedSeconds":600}
                decision_raw=json.dumps(decision,sort_keys=True).encode()+b"\n"
                in_dir=test_root/"inputs"; in_dir.mkdir(parents=True)
                scope_path,decision_path=in_dir/"scope.json",in_dir/"decision.json"
                scope_path.write_bytes(scope_raw); decision_path.write_bytes(decision_raw)
                tampered=in_dir/"tampered.bin"; tampered.write_bytes(b"not the pinned source")
                receipt_path=test_root/"evidence"/"receipt.json"
                with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}), \
                     patch.object(module,constant_name,tampered), \
                     patch.object(module,"_load_pinned_sdk") as sdk_loader, \
                     redirect_stdout(StringIO()) as output:
                    code=module.main(["publish-runtime-approved","--scope",str(scope_path),
                        "--scope-sha256",hashlib.sha256(scope_raw).hexdigest(),"--decision",str(decision_path),
                        "--decision-sha256",hashlib.sha256(decision_raw).hexdigest(),"--receipt",str(receipt_path),"--execute"])
                self.assertEqual(code,2,output.getvalue())
                sdk_loader.assert_not_called()
                self.assertFalse(receipt_path.exists())

    def test_fixed_scope_binds_six_real_files_and_explicit_not_frozen_state(self):
        scope = MOD.build_scope()
        self.assertEqual(len(scope["objects"]), 6)
        self.assertEqual(scope["limits"]["maxUploadBytes"], 112_320_790)
        self.assertEqual(scope["limits"]["maxReadbackBytes"], 224_641_592)
        self.assertEqual(scope["limits"]["readbackEofSentinelBytesPerGet"], 1)
        self.assertEqual(scope["limits"]["maxTotalAwsApiCalls"], 25)
        self.assertEqual(scope["executionContext"]["boundedParent"]["outerSeconds"], 660)
        self.assertEqual(scope["seal"]["statusAfterPublication"], "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN")
        self.assertEqual(scope["status"], "PREPARED_NOT_AUTHORIZED")
        self.assertFalse(scope["personalHumanApproval"])
        self.assertTrue(all(x["sha256"] for x in scope["objects"]))
        self.assertEqual({x["bucketClass"] for x in scope["objects"]}, {"raw", "artifacts"})

    def test_compatible_manifest_binds_four_actual_inputs_and_preserves_prefix_provenance(self):
        manifest = MOD.read_json_bound(MOD.COMPATIBLE_SELECTION_MANIFEST_PATH,
                                       MOD.COMPATIBLE_SELECTION_MANIFEST_SHA256,
                                       "compatible corpus selection manifest")
        source_receipt = MOD.read_json_bound(MOD.SOURCE_PREFIX_RECEIPT_PATH,
                                             MOD.SOURCE_PREFIX_RECEIPT_SHA256,
                                             "preserved DBLP source-prefix materialization receipt")
        MOD._verify_compatible_selection(manifest, source_receipt)
        _, objects = MOD._verify_source_evidence()
        raw = [item for item in objects if item["bucketClass"] == "raw"]
        self.assertEqual(len(raw), 4)
        self.assertEqual({item["role"] for item in raw}, {
            "selection-10k-xml", "selection-10k-projection",
            "selection-50k-xml", "selection-50k-projection",
        })
        self.assertEqual(source_receipt["capture"]["compressedPrefixSha256"],
                         manifest["source"]["capturePrefixSha256"])
        self.assertEqual(manifest["selection"]["completeRecordsObserved"], 154_515)
        self.assertEqual(manifest["selection"]["uniqueNativeWorkKeys"], 111_765)
        self.assertEqual(manifest["outputs"]["10000"]["selectedWorks"], 10_000)
        self.assertEqual(manifest["outputs"]["50000"]["selectedWorks"], 50_000)
        self.assertTrue(manifest["selection"]["nested10KIn50K"])

    def test_compatible_manifest_rejects_unsupported_roots_and_count_drift(self):
        manifest = MOD.read_json_bound(MOD.COMPATIBLE_SELECTION_MANIFEST_PATH,
                                       MOD.COMPATIBLE_SELECTION_MANIFEST_SHA256,
                                       "compatible corpus selection manifest")
        source_receipt = MOD.read_json_bound(MOD.SOURCE_PREFIX_RECEIPT_PATH,
                                             MOD.SOURCE_PREFIX_RECEIPT_SHA256,
                                             "preserved DBLP source-prefix materialization receipt")
        with self.assertRaisesRegex(MOD.PublicationError, "supported-root guards"):
            bad = json.loads(json.dumps(manifest))
            bad["selection"]["supportedSelectedWorkRoots"].append("data")
            MOD._verify_compatible_selection(bad, source_receipt)
        with self.assertRaisesRegex(MOD.PublicationError, "selection counts"):
            bad = json.loads(json.dumps(manifest))
            bad["selection"]["completeRecordsObserved"] += 1
            MOD._verify_compatible_selection(bad, source_receipt)

    def test_only_qualified_bundles_use_artifacts_prefix_and_all_six_keys_are_exact(self):
        scope = MOD.build_scope()
        by_role = {item["role"]: item for item in scope["objects"]}
        self.assertEqual(len(by_role), 6)
        for role in ("selection-10k-xml", "selection-10k-projection",
                     "selection-50k-xml", "selection-50k-projection"):
            item = by_role[role]
            self.assertEqual(item["bucket"], "scholarchain-course-raw-001531385091")
            self.assertEqual(item["key"], f"phase15/campaign-preparation/sha256/{item['sha256']}/{Path(item['localPath']).name}")
        for role in ("phase6-hadoop-bundle", "phase6-spark-bundle"):
            item = by_role[role]
            self.assertEqual(item["bucket"], "scholarchain-course-artifacts-001531385091")
            self.assertEqual(item["key"], f"artifacts/phase15/campaign-preparation/sha256/{item['sha256']}/{Path(item['localPath']).name}")

    def test_cost_estimate_rate_evidence_hash_matches_actual_file_bytes(self):
        scope = MOD.build_scope()
        rate_path = Path(scope["costEstimate"]["rateEvidencePath"])
        actual_sha = hashlib.sha256(rate_path.read_bytes()).hexdigest()
        self.assertEqual(scope["costEstimate"]["rateEvidenceSha256"], actual_sha)

    def test_pinned_botocore_model_supports_conditional_checksum_sse_kms_put(self):
        import botocore.session
        service = botocore.session.Session().get_service_model("s3")
        put_members = service.operation_model("PutObject").input_shape.members
        self.assertTrue({"IfNoneMatch", "ChecksumAlgorithm", "ChecksumSHA256", "ExpectedBucketOwner",
                         "ServerSideEncryption", "SSEKMSKeyId"}.issubset(put_members))
        get_members = service.operation_model("GetObject").input_shape.members
        self.assertIn("VersionId", get_members)

    def test_one_attempt_publishes_exact_six_and_checks_both_full_gets(self):
        result = self.run_publish()
        self.assertEqual(result["status"], "PUBLISHED_READBACK_VERIFIED_NOT_FROZEN")
        self.assertFalse(result["hdfsOrEmrUseAllowedByThisReceipt"])
        self.assertEqual(result["apiCallsStarted"], MOD.MAX_API_CALLS)
        self.assertEqual(len(self.session.s3.put_calls), 6)
        self.assertEqual(len(self.session.s3.get_calls), 12)
        self.assertTrue(all(call["IfNoneMatch"] == "*" for call in self.session.s3.put_calls))
        self.assertTrue(all(call["ChecksumAlgorithm"] == "SHA256" and call["ServerSideEncryption"] == "aws:kms" for call in self.session.s3.put_calls))
        self.assertEqual(result["freezePolicyWrites"], 0)
        self.assertEqual(result["deleteCalls"], 0)

    def test_tampered_key_is_rejected_before_any_client_or_call(self):
        bad = json.loads(self.scope_raw)
        bad["objects"][0]["key"] += "/extra"
        session = FakeSession()
        with self.assertRaises(MOD.PublicationError):
            with patch.dict(os.environ, {"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED": "YES"}):
                MOD.execute(bad, self.approval, self.scope_raw, self.approval_raw, self.receipt, session)
        self.assertEqual(session.client_calls, [])
        self.assertEqual(session.sts.calls, 0)

    def test_missing_explicit_execution_switch_is_refused_before_cloud_calls(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(MOD.PublicationError, "execution switch"):
                MOD.execute(self.scope, self.approval, self.scope_raw, self.approval_raw, self.receipt, self.session)
        self.assertEqual(self.session.client_calls, [])

    def test_cli_invalid_scope_is_refused_before_sdk_load_or_session_creation(self):
        bad_scope = json.loads(self.scope_raw)
        bad_scope["objects"][0]["key"] += "/tampered"
        scope_raw = json.dumps(bad_scope, sort_keys=True).encode() + b"\n"
        bad_decision = dict(self.approval)
        bad_decision["scopeSha256"] = hashlib.sha256(scope_raw).hexdigest()
        decision_raw = json.dumps(bad_decision, sort_keys=True).encode()
        scope_path = Path(self.temp.name) / "cli-scope.json"
        decision_path = Path(self.temp.name) / "cli-decision.json"
        scope_path.write_bytes(scope_raw)
        decision_path.write_bytes(decision_raw)
        with patch.dict(os.environ, {"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED": "YES"}), \
             patch.object(MOD, "_load_pinned_sdk") as sdk_loader, redirect_stdout(StringIO()):
            code = MOD.main(["publish-approved", "--scope", str(scope_path), "--scope-sha256", hashlib.sha256(scope_raw).hexdigest(),
                             "--decision", str(decision_path), "--decision-sha256", hashlib.sha256(decision_raw).hexdigest(),
                             "--receipt", str(Path(self.temp.name) / "cli-receipt.json"), "--execute"])
        self.assertEqual(code, 2)
        sdk_loader.assert_not_called()

    def _fresh_cli_module(self, name):
        spec = importlib.util.spec_from_file_location(name, SOURCE)
        module = importlib.util.module_from_spec(spec)
        self.assertIsNotNone(spec)
        spec.loader.exec_module(module)
        self.assertFalse(hasattr(module, "scope"))
        return module

    def _write_cli_scope_and_decision(self, module, runtime, directory):
        directory.mkdir(parents=True, exist_ok=True)
        scope = module.build_runtime_scope() if runtime else module.build_scope()
        scope["status"] = "COORDINATOR_APPROVED_EXACT_PUBLICATION"
        scope_raw = json.dumps(scope, sort_keys=True, indent=2).encode() + b"\n"
        issued = datetime.now(timezone.utc)
        decision = {"schema":"scholarchain.phase15-campaign-publication-decision.v1",
            "decision":"COORDINATOR_APPROVED_ONE_ATTEMPT", "scopeSha256":hashlib.sha256(scope_raw).hexdigest(),
            "account":module.ACCOUNT,"region":module.REGION,"profile":module.PROFILE,
            "issuedUtc":issued.isoformat(),"expiresAtUtc":(issued+timedelta(minutes=30)).isoformat(),
            "maxApiCalls":scope["limits"]["maxTotalAwsApiCalls"],
            "maxElapsedSeconds":scope["limits"]["maxElapsedSeconds"]}
        decision_raw = json.dumps(decision,sort_keys=True,indent=2).encode()+b"\n"
        scope_path, decision_path = directory/"scope.json", directory/"decision.json"
        scope_path.write_bytes(scope_raw); decision_path.write_bytes(decision_raw)
        return scope, decision, scope_raw, decision_raw, scope_path, decision_path

    def test_public_main_dispatches_hash_pinned_legacy_and_runtime_scope_files(self):
        for runtime in (False, True):
            with self.subTest(runtime=runtime):
                module = self._fresh_cli_module(f"campaign_artifact_publish_cli_{runtime}")
                test_root = Path(self.temp.name) / f"real-main-{runtime}"
                module.OWNER_ROOT = test_root
                scope, decision, scope_raw, decision_raw, scope_path, decision_path = \
                    self._write_cli_scope_and_decision(module,runtime,test_root/"inputs")
                receipt_path = test_root/"evidence"/"receipt.json"
                captured = {}
                class Config:
                    def __init__(self, **kwargs): self.kwargs=kwargs
                class Boto3:
                    @staticmethod
                    def Session(**kwargs):
                        captured["sessionKwargs"]=kwargs
                        return object()
                result = {"status":"TEST_BOUNDARY_REACHED","scopeSha256":hashlib.sha256(scope_raw).hexdigest(),
                    "decisionSha256":hashlib.sha256(decision_raw).hexdigest(),"apiCallsStarted":0,"objects":scope["objects"]}
                def fake_execute(*args, **kwargs):
                    captured["executeArgs"]=args; captured["executeKwargs"]=kwargs
                    return result
                cmd="publish-runtime-approved" if runtime else "publish-approved"
                with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}), \
                     patch.object(module,"_load_pinned_sdk",return_value=(Boto3,object(),object(),Config)) as sdk_loader, \
                     patch.object(module,"execute",side_effect=fake_execute) as execute_mock, redirect_stdout(StringIO()):
                    code=module.main([cmd,"--scope",str(scope_path),"--scope-sha256",hashlib.sha256(scope_raw).hexdigest(),
                        "--decision",str(decision_path),"--decision-sha256",hashlib.sha256(decision_raw).hexdigest(),
                        "--receipt",str(receipt_path),"--execute"])
                self.assertEqual(code,0)
                sdk_loader.assert_called_once()
                execute_mock.assert_called_once()
                self.assertEqual(captured["executeArgs"][0],scope)
                self.assertEqual(captured["executeArgs"][1],decision)
                self.assertEqual(captured["executeArgs"][2],scope_raw)
                self.assertEqual(captured["executeArgs"][3],decision_raw)
                self.assertEqual(captured["executeArgs"][4],receipt_path)
                self.assertEqual(captured["executeKwargs"]["client_config"].kwargs["connect_timeout"],15)
                self.assertFalse(receipt_path.exists())

    def test_public_main_rejects_cross_schema_command_before_sdk(self):
        for runtime, cmd in ((True,"publish-approved"),(False,"publish-runtime-approved")):
            with self.subTest(runtime=runtime,command=cmd):
                module=self._fresh_cli_module(f"campaign_artifact_publish_bad_cli_{runtime}")
                test_root=Path(self.temp.name)/f"bad-real-main-{runtime}"
                module.OWNER_ROOT=test_root
                _,_,scope_raw,decision_raw,scope_path,decision_path=self._write_cli_scope_and_decision(module,runtime,test_root/"inputs")
                receipt_path=test_root/"evidence"/"receipt.json"
                with patch.dict(os.environ,{"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED":"YES"}), \
                     patch.object(module,"_load_pinned_sdk") as sdk_loader, \
                     patch.object(module,"execute") as execute_mock, redirect_stdout(StringIO()) as output:
                    code=module.main([cmd,"--scope",str(scope_path),"--scope-sha256",hashlib.sha256(scope_raw).hexdigest(),
                        "--decision",str(decision_path),"--decision-sha256",hashlib.sha256(decision_raw).hexdigest(),
                        "--receipt",str(receipt_path),"--execute"])
                self.assertEqual(code,2)
                self.assertIn("command does not match",output.getvalue())
                sdk_loader.assert_not_called(); execute_mock.assert_not_called()
                self.assertFalse(receipt_path.exists())

    def test_public_main_rejects_noncanonical_or_permissive_scope_and_decision_before_sdk(self):
        cases = (
            ("scope-duplicate", True, "scope", lambda raw: raw.replace(b"{\n", b'{\n  "schema": "duplicate",\n', 1)),
            ("scope-noncanonical", False, "scope", lambda raw: b" " + raw),
            ("scope-nan", True, "scope", lambda raw: raw[:-2] + b',\n  "unexpected": NaN\n}\n'),
            ("decision-duplicate", True, "decision", lambda raw: raw.replace(b"{\n", b'{\n  "decision": "duplicate",\n', 1)),
            ("decision-nan", False, "decision", lambda raw: raw[:-2] + b',\n  "unexpected": NaN\n}\n'),
            ("decision-noncanonical", True, "decision", lambda raw: b" " + raw),
        )
        for label, runtime, which, mutate in cases:
            with self.subTest(label=label):
                module = self._fresh_cli_module(f"campaign_artifact_publish_strict_{label}")
                root = Path(self.temp.name) / f"strict-{label}"
                module.OWNER_ROOT = root
                _, _, scope_raw, decision_raw, scope_path, decision_path = \
                    self._write_cli_scope_and_decision(module, runtime, root / "inputs")
                if which == "scope":
                    scope_raw = mutate(scope_raw); scope_path.write_bytes(scope_raw)
                else:
                    decision_raw = mutate(decision_raw); decision_path.write_bytes(decision_raw)
                receipt = root / "evidence" / "receipt.json"
                cmd = "publish-runtime-approved" if runtime else "publish-approved"
                with patch.dict(os.environ, {"SCHOLARCHAIN_CAMPAIGN_ARTIFACT_PUBLISH_APPROVED": "YES"}), \
                     patch.object(module, "_load_pinned_sdk") as sdk, \
                     patch.object(module, "execute") as execute, redirect_stdout(StringIO()):
                    code = module.main([cmd, "--scope", str(scope_path), "--scope-sha256", hashlib.sha256(scope_raw).hexdigest(),
                        "--decision", str(decision_path), "--decision-sha256", hashlib.sha256(decision_raw).hexdigest(),
                        "--receipt", str(receipt), "--execute"])
                self.assertEqual(code, 2)
                sdk.assert_not_called(); execute.assert_not_called()
                self.assertFalse(receipt.exists())

    def test_public_seal_rejects_noncanonical_or_permissive_receipt_before_sdk(self):
        cases = (
            ("duplicate", lambda raw: raw.replace(b"{\n", b'{\n  "marker": 1,\n', 1)),
            ("nan", lambda raw: b'{\n  "unexpected": NaN\n}\n'),
            ("noncanonical", lambda raw: b" " + raw),
        )
        for label, mutate in cases:
            with self.subTest(label=label):
                module = self._fresh_cli_module(f"campaign_artifact_publish_seal_strict_{label}")
                root = Path(self.temp.name) / f"seal-strict-{label}"
                module.OWNER_ROOT = root
                root.mkdir(parents=True, exist_ok=True)
                scope = {"schema": "test"}; decision = {"schema": "test"}
                scope_raw = (json.dumps(scope, sort_keys=True, indent=2) + "\n").encode()
                decision_raw = (json.dumps(decision, sort_keys=True, indent=2) + "\n").encode()
                publication_raw = mutate((json.dumps({"schema": "receipt"}, sort_keys=True, indent=2) + "\n").encode())
                scope_path, decision_path, publication_path = root/"scope.json", root/"decision.json", root/"publication.json"
                scope_path.write_bytes(scope_raw); decision_path.write_bytes(decision_raw); publication_path.write_bytes(publication_raw)
                output = root/"output.json"
                with patch.object(module, "_load_pinned_sdk") as sdk, redirect_stdout(StringIO()):
                    code = module.main(["verify-seal-approved", "--scope", str(scope_path), "--scope-sha256", hashlib.sha256(scope_raw).hexdigest(),
                        "--publication-receipt", str(publication_path), "--publication-receipt-sha256", hashlib.sha256(publication_raw).hexdigest(),
                        "--decision", str(decision_path), "--decision-sha256", hashlib.sha256(decision_raw).hexdigest(),
                        "--output", str(output), "--execute"])
                self.assertEqual(code, 2)
                sdk.assert_not_called()
                self.assertFalse(output.exists())

    def test_cli_invalid_seal_scope_is_refused_before_sdk_load_or_session_creation(self):
        bad_scope = json.loads(self.scope_raw)
        bad_scope["objects"][0]["key"] += "/tampered"
        scope_raw = json.dumps(bad_scope, sort_keys=True).encode() + b"\n"
        scope_path = Path(self.temp.name) / "seal-scope.json"
        publication_path = Path(self.temp.name) / "publication.json"
        decision_path = Path(self.temp.name) / "seal-decision.json"
        output_path = Path(self.temp.name) / "seal-output.json"
        publication_raw = b"{}\n"
        decision_raw = b"{}\n"
        scope_path.write_bytes(scope_raw)
        publication_path.write_bytes(publication_raw)
        decision_path.write_bytes(decision_raw)
        with patch.dict(os.environ, {}, clear=True), \
             patch.object(MOD, "_load_pinned_sdk") as sdk_loader, redirect_stdout(StringIO()):
            code = MOD.main(["verify-seal-approved", "--scope", str(scope_path), "--scope-sha256", hashlib.sha256(scope_raw).hexdigest(),
                             "--publication-receipt", str(publication_path), "--publication-receipt-sha256", hashlib.sha256(publication_raw).hexdigest(),
                             "--decision", str(decision_path), "--decision-sha256", hashlib.sha256(decision_raw).hexdigest(),
                             "--output", str(output_path), "--execute"])
        self.assertEqual(code, 2)
        sdk_loader.assert_not_called()
        self.assertFalse(output_path.exists())

    def test_wrong_sts_account_stops_before_s3(self):
        session = FakeSession(sts=FakeSTS(account="999999999999"))
        with self.assertRaisesRegex(MOD.PublicationError, "exact approved account/role"):
            self.run_publish(session)
        self.assertEqual(len(session.s3.put_calls), 0)
        saved = json.loads(self.receipt.read_bytes())
        self.assertEqual(saved["status"], "STOPPED_NO_RETRY")

    def test_put_failure_is_recorded_as_unknown_and_never_retried(self):
        self.session.s3.fail_put = True
        with self.assertRaisesRegex(RuntimeError, "single PUT failure"):
            self.run_publish()
        self.assertEqual(len(self.session.s3.put_calls), 1)
        saved = json.loads(self.receipt.read_bytes())
        self.assertEqual(saved["status"], "PARTIAL_OR_UNKNOWN_STOP_NO_RETRY")
        self.assertEqual(saved["objects"][0]["putStatus"], "OUTCOME_UNKNOWN_STOP_NO_RETRY")

    def test_lifecycle_overlap_stops_before_any_put(self):
        class Overlap(FakeS3):
            def get_bucket_lifecycle_configuration(self, **kwargs):
                return {"Rules": [{"Status": "Enabled", "Filter": {"Prefix": "phase15/"},
                                    "Expiration": {"Days": 1}}]}
        session = FakeSession(s3=Overlap())
        with self.assertRaisesRegex(MOD.PublicationError, "lifecycle action overlaps"):
            self.run_publish(session)
        self.assertEqual(session.s3.put_calls, [])
        saved = json.loads(self.receipt.read_bytes())
        self.assertEqual(saved["status"], "STOPPED_NO_RETRY")

    def test_intermediate_prefix_expiration_does_not_overlap_campaign_keys(self):
        MOD._validate_lifecycle({"Rules": [{"ID": "expire-intermediate", "Status": "Enabled",
                                            "Filter": {"Prefix": "intermediate/"},
                                            "Expiration": {"Days": 14}}]},
                                self.scope["objects"], "raw")

    def test_readback_rejects_oversized_body_with_only_one_byte_probe(self):
        class TrackingBody(io.BytesIO):
            def __init__(self, data):
                super().__init__(data)
                self.requests = []

            def read(self, size=-1):
                self.requests.append(size)
                return super().read(size)

        body = TrackingBody(b"abcde")
        budget = MOD._ReadbackBudget(20)
        with self.assertRaisesRegex(MOD.PublicationError, "exceeds the exact expected"):
            MOD._read_object({"VersionId": "v1", "ContentLength": 4, "Body": body}, 4, budget)
        self.assertEqual(body.requests, [5])
        self.assertEqual(budget.bytes, 5)

    def test_readback_checks_content_length_before_reading_body(self):
        class NoReadBody:
            closed = False

            def read(self, size=-1):
                raise AssertionError("body must not be read after ContentLength mismatch")

            def close(self):
                self.closed = True

        body = NoReadBody()
        budget = MOD._ReadbackBudget(20)
        with self.assertRaisesRegex(MOD.PublicationError, "ContentLength"):
            MOD._read_object({"VersionId": "v1", "ContentLength": 5, "Body": body}, 4, budget)
        self.assertEqual(budget.bytes, 0)
        self.assertTrue(body.closed)

    def test_shared_readback_budget_limits_every_stream_read(self):
        class TrackingBody(io.BytesIO):
            def __init__(self, data):
                super().__init__(data)
                self.requests = []

            def read(self, size=-1):
                self.requests.append(size)
                return super().read(size)

        budget = MOD._ReadbackBudget(5)
        first, second = TrackingBody(b"abc"), TrackingBody(b"def")
        self.assertEqual(MOD._read_object({"VersionId": "v1", "ContentLength": 3, "Body": first}, 3, budget)[2], 3)
        with self.assertRaisesRegex(MOD.PublicationError, "aggregate S3 readback stream-byte limit exhausted"):
            MOD._read_object({"VersionId": "v2", "ContentLength": 3, "Body": second}, 3, budget)
        self.assertEqual(budget.bytes, 5)
        self.assertEqual(second.requests, [2])
        self.assertTrue(all(size <= 4 for size in first.requests + second.requests))

    def test_shared_readback_budget_accepts_exact_expected_objects(self):
        budget = MOD._ReadbackBudget(8)
        first = MOD._read_object({"VersionId": "v1", "ContentLength": 3, "Body": io.BytesIO(b"abc")}, 3, budget)
        second = MOD._read_object({"VersionId": "v2", "ContentLength": 3, "Body": io.BytesIO(b"def")}, 3, budget)
        self.assertEqual((first[2], second[2], budget.bytes), (3, 3, 6))

    def test_current_object_mismatch_stops_with_partial_receipt(self):
        self.session.s3.corrupt_current = True
        with self.assertRaises(MOD.PublicationError):
            self.run_publish()
        self.assertEqual(len(self.session.s3.put_calls), 1)
        saved = json.loads(self.receipt.read_bytes())
        self.assertEqual(saved["status"], "STOPPED_NO_RETRY")
        self.assertEqual(saved["objects"][0]["versionId"], "version-1")
        self.assertEqual(saved["objects"][0]["readbackStatus"], "PENDING")

    def test_effective_seal_requires_exact_policy_sha_and_object_denies(self):
        result = self.run_publish()
        self.assertFalse(result["hdfsOrEmrUseAllowedByThisReceipt"])
        policies = {}
        for bucket_class, objects in (("raw", self.scope["objects"][:4]), ("artifacts", self.scope["objects"][4:])):
            policy = {"Version": "2012-10-17", "Statement": [MOD._required_transport_deny(self.scope, bucket_class), MOD._required_deny(self.scope, bucket_class), MOD._required_bucket_control_deny(self.scope, bucket_class)]}
            policies[bucket_class] = policy
            self.session.s3.policy_by_bucket[objects[0]["bucket"]] = canonical_policy(policy).decode()
        expected_hashes = {k: hashlib.sha256(canonical_policy(v)).hexdigest() for k, v in policies.items()}
        budget = MOD._CallBudget(time.monotonic() + 10, max_calls=MOD.MAX_SEAL_READ_CALLS)
        seal = MOD.verify_effective_seal(self.scope, hashlib.sha256(self.scope_raw).hexdigest(), result,
                                         hashlib.sha256(self.receipt.read_bytes()).hexdigest(), expected_hashes,
                                         self.session.s3, budget)
        self.assertEqual(seal["status"], "FROZEN_POLICY_VERIFIED")
        self.assertTrue(seal["hdfsOrEmrUseAllowedByThisReceipt"])
        self.assertTrue(seal["privilegedPolicyAdministratorCanStillChangeProtection"])
        self.assertEqual(budget.count, 2)

    def test_effective_seal_rejects_policy_with_missing_exact_key_scope(self):
        publication = self.run_publish()
        wrong = {"Version": "2012-10-17", "Statement": [MOD._required_transport_deny(self.scope, "raw"), {"Sid": "DenyMutationOfPhase15CampaignArtifacts", "Effect": "Deny", "Principal": "*", "Action": MOD.SSE_MUTATION_ACTIONS, "Resource": ["arn:aws:s3:::other/key"]}, MOD._required_bucket_control_deny(self.scope, "raw")]}
        self.session.s3.policy_by_bucket[self.scope["objects"][0]["bucket"]] = canonical_policy(wrong).decode()
        valid = {"Version": "2012-10-17", "Statement": [MOD._required_transport_deny(self.scope, "artifacts"), MOD._required_deny(self.scope, "artifacts"), MOD._required_bucket_control_deny(self.scope, "artifacts")]}
        self.session.s3.policy_by_bucket[self.scope["objects"][4]["bucket"]] = canonical_policy(valid).decode()
        hashes = {"raw": hashlib.sha256(canonical_policy(wrong)).hexdigest(), "artifacts": hashlib.sha256(canonical_policy(valid)).hexdigest()}
        budget = MOD._CallBudget(time.monotonic() + 10, max_calls=MOD.MAX_SEAL_READ_CALLS)
        with self.assertRaisesRegex(MOD.PublicationError, "lacks the exact object and bucket-control denies"):
            MOD.verify_effective_seal(self.scope, hashlib.sha256(self.scope_raw).hexdigest(), publication,
                                      hashlib.sha256(self.receipt.read_bytes()).hexdigest(), hashes,
                                      self.session.s3, budget)


if __name__ == "__main__":
    unittest.main(verbosity=2)
