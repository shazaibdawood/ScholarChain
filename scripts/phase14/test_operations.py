import hashlib
import base64
import zlib
import importlib.util
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from unittest.mock import patch
from pathlib import Path
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("phase14_operations", HERE / "operations.py")
ops = importlib.util.module_from_spec(SPEC)
import sys
sys.path.insert(0, str(HERE.parents[1]))
sys.modules[SPEC.name] = ops
SPEC.loader.exec_module(ops)

# The maintained runner imports the operations module by its production name.
# Bind that name to this exact isolated candidate so its real validator exercises
# the bytes under test instead of an unrelated workspace copy.
import types
_scripts_pkg = types.ModuleType("scripts")
_scripts_pkg.__path__ = [str(HERE.parents[1])]
sys.modules.setdefault("scripts", _scripts_pkg)
_phase14_pkg = types.ModuleType("scripts.phase14")
_phase14_pkg.__path__ = [str(HERE)]
sys.modules["scripts.phase14"] = _phase14_pkg
sys.modules["scripts.phase14.operations"] = ops
_phase14_pkg.operations = ops

PHASE4_HELPER_PATH = HERE.parents[1] / "scripts" / "phase6" / "emr" / "phase4_stage_and_submit.py"
_PHASE4_HELPER_SPEC = importlib.util.spec_from_file_location("phase4_stage_submit_test_helper", PHASE4_HELPER_PATH)
phase4_helper = importlib.util.module_from_spec(_PHASE4_HELPER_SPEC)
sys.modules[_PHASE4_HELPER_SPEC.name] = phase4_helper
_PHASE4_HELPER_SPEC.loader.exec_module(phase4_helper)


def phase4_execution_request_document(binding, row, resources, operation_id, plan_sha256):
    account, region, run_id = binding["account"], binding["region"], row["runId"]
    root = f"hdfs:///scholarchain/phase4/{run_id}"
    def manifest(bucket, roles, group, start):
        objects=[]
        for i,role in enumerate(roles):
            filename=f"{role}.dat"
            relative=f"{group}/{role}.{filename}"
            objects.append({"role":role,"uri":f"s3://{bucket}/phase4/{run_id}/{filename}","versionId":f"version-{start+i}",
                "destination":f"{root}/{relative}","relativePath":relative,"sha256":hashlib.sha256((role+run_id).encode()).hexdigest(),"bytes":64})
        return {"schemaVersion":1,"mode":"phase4-exact-version-hdfs-stage","account":account,"region":region,
            "bucket":bucket,"runId":run_id,"hdfsRoot":root,"maxTotalBytes":2*1024**3,"objects":objects}
    raw=manifest(f"scholarchain-course-raw-{account}",phase4_helper.RAW_ROLES,"input/source",1)
    art=manifest(f"scholarchain-course-artifacts-{account}",phase4_helper.ARTIFACT_ROLES,"input/provenance",5)
    next(x for x in art["objects"] if x["role"]=="input-manifest")["sha256"]=row.get("inputManifestSha256", "f"*64)
    all_objects=raw["objects"]+art["objects"]
    input_manifest=next(x for x in art["objects"] if x["role"]=="input-manifest")
    native_doc={"schema":"scholarchain.native-execution-binding.v1","sourceCommit":"8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
        "candidateSha256":"49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d",
        "inputManifestSha256":input_manifest["sha256"],"configSha256":row["hadoopConfigSha256"],
        "executionId":row["executionId"],"runId":run_id,"inputManifestPath":input_manifest["destination"]}
    native_raw=json.dumps(native_doc,sort_keys=True,separators=(",",":"),ensure_ascii=True)
    return {"schema":phase4_helper.REQUEST_SCHEMA,"operationId":operation_id,"account":account,"region":region,
        "clusterId":binding["clusterId"],"runId":run_id,"expiresAtUtc":binding["expiresAtUtc"],
        "sourceCommit":binding["sourceCommit"],"planSha256":plan_sha256,"rawManifest":raw,"artifactManifest":art,
        "expectedDestinations":[{k:x[k] for k in ("role","uri","versionId","destination","sha256","bytes")} for x in all_objects],
        "phase4Jar":{"uri":resources["hadoopBundleUri"],"versionId":resources.get("hadoopBundleVersionId",f"jar-version-{run_id}"),
            "sha256":resources["hadoopBundleSha256"],"bytes":int(resources.get("hadoopBundleBytes",1000000))},
        "config":{"uri":row["hadoopConfigUri"],"versionId":resources.get("hadoopConfigVersionId",f"config-version-{run_id}"),"sha256":row["hadoopConfigSha256"],"bytes":row["hadoopConfigBytes"]},
        "executionBinding":{"uri":f"s3://scholarchain-course-artifacts-{account}/artifacts/phase4/execution-binding.json",
            "versionId":"binding-version-1","sha256":hashlib.sha256(native_raw.encode("utf-8")).hexdigest(),"bytes":len(native_raw.encode("utf-8")),
            "hdfsUri":f"hdfs:///scholarchain/phase4/{run_id}/input/provenance/execution-binding.json","rawUtf8":native_raw},
        "runtimeArchive":binding["runtimeArchive"],"runtimeStageManifest":binding["runtimeStageManifest"],
        "stagerSha256":binding["stager"]["sha256"],"helperSha256":binding["helper"]["sha256"],
        "resultPath":f"phase4/{run_id}/result.json","hadoopExecutable":"hadoop"}


def bind_execution_request(binding, row, resources, operation_id, plan_sha256):
    document=phase4_execution_request_document(binding,row,resources,operation_id,plan_sha256)
    raw=json.dumps(document,sort_keys=True,separators=(",",":"),ensure_ascii=True)
    raw_bytes=raw.encode("utf-8")
    binding["request"]["sha256"]=hashlib.sha256(raw_bytes).hexdigest()
    binding["request"]["bytes"]=len(raw_bytes)
    resources.setdefault("phase4ExecutionRequestsJson",{})[row["runId"]]=raw
    return raw


def bind_phase6_node_route(request):
    """Replace only fixture Spark recipes with the exact pinned v9 node route."""
    resources=request["deployment"]["resources"]
    resources["applicationSourceRevision"]="8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
    resources["applicationCandidateContentSha256"]="49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d"
    art=f"scholarchain-course-artifacts-{request['identity']['account']}"
    logs=f"scholarchain-course-logs-{request['identity']['account']}"
    resources.update({"sparkBundleUri":f"s3://{art}/artifacts/application/phase6-spark.jar",
        "sparkBundleSha256":"f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf",
        "phase6LogBucket":logs,
        "sparkYarnArchiveSha256":ops.PHASE4_YARN_RUNTIME_SHA256,
        "sparkYarnArchiveBytes":str(ops.PHASE4_YARN_RUNTIME_BYTES),
        "sparkYarnArchiveVersionId":"Y"*44,
        "sparkYarnArchiveHdfsUri":ops.PHASE4_YARN_RUNTIME_HDFS_URI})
    rows=request["experiment"]["plan"]["jobRuns"]
    request_map={}; template_map={}
    resources["phase4ExecutionRequestsJson"]={}
    source=ops._phase6_step_bootstrap_source()
    literal=ops._phase6_packed_bootstrap_literal(source)
    for index,row in enumerate(rows):
        run=row["runId"]
        row["sourceCommit"]=resources["applicationSourceRevision"]
        row["candidateSha256"]=resources["applicationCandidateContentSha256"]
        hadoop_recipe=request["recipes"][row["hadoopSubmitRecipeIndex"]]
        hadoop_jar=hadoop_recipe["parameters"]["steps"][0]["HadoopJarStep"]
        hadoop_binding=json.loads(hadoop_jar["Args"][3])
        hadoop_binding["sourceCommit"]=row["sourceCommit"]
        hadoop_binding["expiresAtUtc"]="2026-11-27T00:00:00Z"
        hadoop_binding.update(phase4_runtime_binding(resources,row,request["identity"]["account"],request["identity"]["region"]))
        bind_execution_request(hadoop_binding,row,resources,request["runId"],request["deployment"]["planSha256"])
        hadoop_jar["Args"][3]=json.dumps(hadoop_binding,sort_keys=True,separators=(",",":"),ensure_ascii=True)
        prefix=f"emr/{run}/{ops.PHASE6_EXPORT_PREFIX_SUFFIX}"
        row["outputBucket"]=logs
        row["hadoopOutputPrefix"]=f"{prefix}/phase4-summary/run={run}/snapshot={row['snapshotId']}"
        row["sparkOutputPrefix"]=prefix+"/output"
        row["eventLogBucket"]=logs
        row["eventLogPrefix"]=prefix+"/events"
        root=f"hdfs:///scholarchain/phase6/{run}"
        phase4root=f"hdfs:///scholarchain/phase4/{run}/run={run}/snapshot={row['snapshotId']}"
        graph=phase4root+"/graph-export/schema_version=1"
        resolution=f"hdfs:///scholarchain/phase5/{run}/resolution/source-decisions.json"
        input_path=root+"/input/input-manifest.json"
        config={"nativeGraphRoot":graph,"resolutionPath":resolution,"outputRoot":root+"/output",
            "checkpointDir":root+"/checkpoints","policyPath":"phase5-policy.conf","buildPath":"build.sbt",
            "codeRoot":"code/scala","sourceHash":"unavailable","resolutionHash":"unavailable",
            "selectedQueries":[],"windows":[{"label":"approved","startYear":2010,"endYear":2025}],"partitions":8}
        config_raw=_p6_json(config)
        input_hash=row["inputManifestSha256"]
        binding_template={"sourceCommit":resources["applicationSourceRevision"],"candidateSha256":row["candidateSha256"],
            "inputManifestSha256":input_hash,"inputManifestPath":input_path,"runId":run,
            "configSha256":hashlib.sha256(config_raw.encode()).hexdigest()}
        binding_raw=_p6_json(binding_template)
        def ref(bucket,key,data=b"fixture",*,hdfs=None,alias=None,sha=None,version="V"*44):
            item={"uri":f"s3://{bucket}/{key}","versionId":version,
                "sha256":sha or hashlib.sha256(data).hexdigest(),"bytes":len(data)}
            if hdfs is not None:item["hdfsUri"]=hdfs
            if alias is not None:item["localAlias"]=alias
            return item
        cfg_ref=ref(art,f"artifacts/phase15/{run}/spark-config.json",config_raw.encode(),sha=hashlib.sha256(config_raw.encode()).hexdigest())
        bind_ref=ref(art,f"artifacts/phase15/{run}/execution-binding.json",binding_raw.encode(),sha=hashlib.sha256(binding_raw.encode()).hexdigest())
        row["sparkConfigUri"]=cfg_ref["uri"];row["sparkConfigSha256"]=cfg_ref["sha256"]
        row["sparkBindingUri"]=bind_ref["uri"];row["sparkBindingSha256"]=bind_ref["sha256"]
        input_ref=ref(logs,f"artifacts/phase15/{run}/input-manifest.json",b"input",hdfs=input_path,sha=input_hash)
        policy=ref(logs,f"artifacts/phase15/{run}/phase5-policy.conf",hdfs=root+"/input/phase5-policy.conf",alias="phase5-policy.conf")
        build=ref(art,f"artifacts/phase15/{run}/build.sbt",hdfs=root+"/code/build.sbt",alias="build.sbt")
        code={**ref(art,f"artifacts/phase15/{run}/code-root.zip"),"subtreePath":"scala","treeSha256":"e"*64}
        yarn={**ref(art,f"artifacts/phase15/{run}/yarn.zip",sha=ops.PHASE4_YARN_RUNTIME_SHA256,
            version=resources["sparkYarnArchiveVersionId"]),
            "hdfsUri":ops.PHASE4_YARN_RUNTIME_HDFS_URI}
        runtime_manifest=ref(art,f"artifacts/phase15/{run}/runtime-manifest.json")
        stage=[{"bucket":art,"manifest":ref(art,f"artifacts/phase15/{run}/stage-artifacts.json")},
            {"bucket":logs,"manifest":ref(logs,f"artifacts/phase15/{run}/stage-logs.json")}]
        doc={"schema":ops.PHASE6_REQUEST_SCHEMA,"account":request["identity"]["account"],"region":request["identity"]["region"],
            "clusterId":resources["emrClusterId"],"runId":run,"operationId":request["runId"],
            "sourceCommit":request["source"]["commit"],"applicationSourceCommit":resources["applicationSourceRevision"],
            "candidateSha256":row["candidateSha256"],"planSha256":request["deployment"]["planSha256"],
            "expiresAtUtc":"2026-11-27T00:00:00Z","sparkBundle":ref(art,"artifacts/application/phase6-spark.jar",
                sha=resources["sparkBundleSha256"],data=b"x"*10252089),"phase6ConfigTemplate":cfg_ref,
            "executionBindingTemplate":bind_ref,"pairSelection":{"procedureSha256":ops.PHASE6_PAIR_SELECTION_SOURCE_SHA256,
                "windowLabel":"approved","minimumSelectedPairs":1,"maximumSelectedPairs":1},
            "inputManifest":input_ref,"policyFile":policy,"buildFile":build,
            "resolverArtifact":ref(art,f"artifacts/phase15/campaign-preparation/sha256/{ops.PHASE6_RESOLVER_JAR_SHA256}/phase5-resolver.jar",
                sha=ops.PHASE6_RESOLVER_JAR_SHA256,data=b"x"*ops.PHASE6_RESOLVER_JAR_BYTES),
            "resolverLimits":{"maxUncompressedBytes":512*1024*1024,"maxRecords":1_000_000,"maxFiles":4096,"maxOutputBytes":16*1024*1024},
            "codeRootArchive":code,"runtimeYarnArchive":yarn,"runtimeManifest":runtime_manifest,
            "sparkResources":{"profile":"A","executorCores":1,"executorMemoryMiB":2048,"executorMemoryOverheadMiB":512,
                "driverCores":1,"driverMemoryMiB":2048,"driverMemoryOverheadMiB":512,"dynamicAllocation":False,
                "executorInstances":2,"defaultParallelism":8,"sqlShufflePartitions":8},
            "phase4Outputs":{"producerRunId":run,"snapshot":row["snapshotId"],"hadoopOutputRoot":phase4root,
                "hadoopConfigSha256":row["hadoopConfigSha256"],"inputManifestSha256":input_hash,
                "executionId":row["executionId"],"nativeGraphRoot":graph,"resolutionPath":resolution},
            "selectorModule":ref(art,f"artifacts/phase15/{run}/phase6_pair_selector_pinned.py",sha=ops.PHASE6_PAIR_SELECTION_SOURCE_SHA256,
                data=(PHASE4_HELPER_PATH.parent/"phase6_pair_selector_pinned.py").read_bytes()),
            "stageManifests":stage,"paths":{"nativeGraphRoot":graph,"resolutionPath":resolution,"outputRoot":root+"/output",
                "checkpointDir":root+"/checkpoints","eventLogDir":root+"/events","inputManifestPath":input_path,
                "derivationReceiptPath":root+"/input/phase6-derivation.json","phase4GraphInventoryPath":root+"/input/phase4-graph-inventory.json"},
            "export":{"bucket":logs,"hdfsRoot":root,"destinationPrefix":prefix},
            "toolPins":{"helperSha256":ops.PHASE6_STAGE_SUBMIT_HELPER_SHA256,
                "stagerSha256":ops.PHASE4_STAGE_SUBMIT_STAGER_SHA256,"runtimeEnvSha256":resources["sparkRuntimeEnvSha256"]}}
        request_raw=_p6_json(doc)
        request_ref=ref(art,f"artifacts/phase15/{run}/phase6-request.json",request_raw.encode(),sha=hashlib.sha256(request_raw.encode()).hexdigest())
        binding={"schema":ops.PHASE6_BOOTSTRAP_BINDING_SCHEMA,"account":doc["account"],"region":doc["region"],
            "clusterId":doc["clusterId"],"runId":run,"operationId":doc["operationId"],"sourceCommit":doc["sourceCommit"],
            "applicationSourceCommit":doc["applicationSourceCommit"],"candidateSha256":doc["candidateSha256"],
            "planSha256":doc["planSha256"],"expiresAtUtc":doc["expiresAtUtc"],
            "helperRef":ref(art,f"artifacts/phase15/{run}/phase6_stage_submit_export.py",b"x"*84881,
                sha=ops.PHASE6_STAGE_SUBMIT_HELPER_SHA256),
            "stagerRef":ref(art,f"artifacts/phase15/{run}/stage_hdfs_bundle.py",
                (PHASE4_HELPER_PATH.parent/"ohio-candidate-20261112"/"stage_hdfs_bundle.py").read_bytes(),
                sha=ops.PHASE4_STAGE_SUBMIT_STAGER_SHA256),"requestRef":request_ref}
        argv=["python3","-c",literal,"--binding-json",_p6_json(binding)]
        request["recipes"][row["sparkSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]={"Jar":"command-runner.jar","Args":argv}
        request_map[run]=request_raw;template_map[run]={"config":config_raw,"executionBinding":binding_raw}
    for recipe in request["recipes"]:
        params=recipe.get("parameters",{})
        if (recipe.get("service")=="s3" and recipe.get("operation") in ("HeadObject","GetObject") and
                params.get("key") in {"$counterOutput","$sparkNativeManifest","$sparkEventLog","$sparkDerivationReceipt",
                    "$phase6EvidenceManifest","$phase4GraphInventoryEvidence","$phase5ResolutionEvidence"}):
            params["bucket"]=logs
    resources["phase4ExecutionRequestsJson"]=_p6_json(resources["phase4ExecutionRequestsJson"])
    resources[ops.PHASE6_HOST_REQUEST_MAP_KEY]=_p6_json(request_map)
    resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY]=_p6_json(template_map)
    refresh_ab_job_config(request)


def phase4_runtime_binding(resources, row, account, region):
    uri=resources["sparkYarnArchiveUri"]
    version=resources["sparkYarnArchiveVersionId"]
    sha=resources["sparkYarnArchiveSha256"]
    size=int(resources["sparkYarnArchiveBytes"])
    hdfs=resources["sparkYarnArchiveHdfsUri"]
    runtime={"uri":uri,"versionId":version,"sha256":sha,"bytes":size,"hdfsUri":hdfs}
    manifest={"schemaVersion":1,"mode":"phase4-exact-version-hdfs-stage","account":account,"region":region,
        "bucket":urlsplit(uri).netloc,"runId":row["runId"],"hdfsRoot":hdfs.rsplit("/",1)[0],
        "maxTotalBytes":size,"objects":[{"role":"approved-yarn-runtime-archive","uri":uri,"versionId":version,
            "destination":hdfs,"relativePath":hdfs.rsplit("/",1)[-1],"sha256":sha,"bytes":size}]}
    return {"runtimeArchive":runtime,"runtimeStageManifest":manifest}


def refresh_ab_job_config(request):
    from experiments.phase15 import live_runner as live
    experiment=request["experiment"]
    plan=experiment["plan"]
    rows=plan["jobRuns"]
    ordered=[request["recipes"][row[field]]["parameters"] for row in rows
        for field in ("hadoopSubmitRecipeIndex","sparkSubmitRecipeIndex")]
    digest=hashlib.sha256(live._canonical({"jobRuns":rows,"submitRecipes":ordered})).hexdigest()
    plan["jobConfigSha256"]=digest
    experiment["bindings"]["jobConfigSha256"]=digest


class FakeAdapter:
    def __init__(self, _request, _output, _clock):
        self.created = True
    def bind(self, _allowed, _deadline): pass
    def aws(self, service, operation, _parameters):
        if (service, operation) == ("sts", "GetCallerIdentity"):
            return {"Account": "001531385091", "Arn": "arn:aws:sts::001531385091:assumed-role/test/session"}
        if (service, operation) == ("emr", "DescribeCluster"):
            return {"Cluster": {"Id": _parameters["clusterId"], "Status": {"State": "WAITING"}}}
        if (service, operation) == ("emr", "AddJobFlowSteps"): return {"StepIds": ["s-ABCD"]}
        if (service, operation) == ("emr", "DescribeStep"): return {"Step": {"Id": "s-ABCD", "Status": "COMPLETED"}}
        return {"MetricAlarms": [{"AlarmName": "alarm-test", "StateValue": "OK", "AlarmArn": "arn:aws:cloudwatch:us-east-2:001531385091:alarm:alarm-test"}], "CompositeAlarms": []}
    def http(self, _method, _path, _payload=None, *, idempotency_key=None): return {"status": 200, "body": b"{}", "latencySeconds": 0.01}


def fixture(root):
    evidence = root / "evidence"
    request = {
        "schema": "scholarchain.phase14-15-operation-request.v1", "runId": "offline-run-01",
        "source": {"commit": "a" * 40, "tree": "b" * 40, "clean": True},
        "identity": {"account": "001531385091", "region": "us-east-2", "profile": "approved-profile", "roleArn": "arn:aws:iam::001531385091:role/test"},
        "deployment": {"environment": "test", "planSha256": "c" * 64, "resources": {"alarm": "alarm-test"}, "images": {"query": "repo@sha256:" + "d" * 64}, "configSha256": "e" * 64},
        "dataset": {"manifestSha256": "f" * 64, "snapshotIds": ["snapshot-test"]},
        "smoke": {"queryId": "smoke-query", "query": "test query", "evidenceIds": ["ev-1"], "tokenEnv": "TEST_BEARER_TOKEN", "expectedProvenance": {"ev-1": {"source": "fixture"}}},
        "cost": {"grossCeilingCents": 2500, "reconciledGrossCents": 100, "residualReserveCents": 100, "maximumRunCents": 50, "ledgerSha256": "1" * 64, "cutoffUtc": "2026-11-24T00:00:00Z"},
        "bounds": {"deadlineUtc": "2026-11-28T00:00:00Z", "maxDurationSeconds": 100, "maxCalls": 16, "maxPages": 4, "maxBytes": 500000, "maxRetries": 0, "timeoutSeconds": 5, "maxConcurrency": 1, "maxPolls": 4, "maxRows": 10},
        "actions": ["verify_identity", "collect_alarms", "export", "rollback"],
        "evidence": {"directory": str(evidence), "requiredArtifacts": ["telemetry.json", "cost-inputs.json", "interruption.json"]},
        "rollback": {"previousRevision": None, "compatibilitySha256": None, "allowedResources": []},
        "recipes": [{"action": "verify_identity", "service": "sts", "operation": "GetCallerIdentity", "parameters": {}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False}, {"action": "collect_alarms", "service": "cloudwatch", "operation": "DescribeAlarms", "parameters": {"names": ["alarm-test"]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False}],
        "http": {"origin": "https://example.invalid", "tokenEnv": "TEST_BEARER_TOKEN", "paths": ["/v1/query", "/v1/jobs/{jobId}", "/v1/query-results/{queryId}", "/v1/queries/{queryId}/evidence"], "allowedModes": ["asynchronous"]},
        "experiment": None,
    }
    request_raw = json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    request_sha = hashlib.sha256(request_raw).hexdigest()
    approval = {"schema": "scholarchain.phase14-15-operation-approval.v1", "requestSha256": request_sha, "account": "001531385091", "region": "us-east-2", "sourceCommit": "a" * 40, "runId": "offline-run-01", "actions": request["actions"], "notBeforeUtc": "2026-11-24T00:00:00Z", "expiresAtUtc": "2026-11-27T00:00:00Z", "approver": "human", "approvalId": "offline-approval", "decision": "APPROVE", "maximumRunCents": 50, "ledgerSha256": "1" * 64}
    approval_raw = json.dumps(approval, sort_keys=True, separators=(",", ":")).encode()
    req_path, app_path = root / "request.json", root / "approval.json"
    req_path.write_bytes(request_raw); app_path.write_bytes(approval_raw)
    return request, req_path, app_path, hashlib.sha256(approval_raw).hexdigest(), evidence


def rewrite_gate(request, req_path, app_path, *, expires_at="2026-11-27T00:00:00Z"):
    req_path.write_text(json.dumps(request, sort_keys=True, separators=(",", ":")))
    request_sha = hashlib.sha256(req_path.read_bytes()).hexdigest()
    approval = {"schema": "scholarchain.phase14-15-operation-approval.v1", "requestSha256": request_sha, "account": request["identity"]["account"], "region": request["identity"]["region"], "sourceCommit": request["source"]["commit"], "runId": request["runId"], "actions": request["actions"], "notBeforeUtc": "2026-11-24T00:00:00Z", "expiresAtUtc": expires_at, "approver": "human", "approvalId": "offline-approval", "decision": "APPROVE", "maximumRunCents": request["cost"]["maximumRunCents"], "ledgerSha256": request["cost"]["ledgerSha256"]}
    raw = json.dumps(approval, sort_keys=True, separators=(",", ":")).encode()
    app_path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def add_full_release_bindings(request, cluster="arn:aws:ecs:us-east-2:001531385091:cluster/test"):
    roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
    resources = {"ecsClusterArn": cluster, "applicationSourceRevision": "b" * 40, "applicationSourceKind": "COMMITTED", "applicationRunId": "application-run", "applicationArtifactSha256": "2" * 64, "applicationCandidateContentSha256": "3" * 64, "emrClusterId": "j-1234567890ABCDEF0"}
    images = {}
    configs = {}
    for role in roles:
        resources[role + "ServiceName"] = role + "-service"
        resources[role + "TaskDefinitionArn"] = f"arn:aws:ecs:us-east-2:001531385091:task-definition/{role}:1"
        resources[role + "TaskRoleArn"] = f"arn:aws:iam::001531385091:role/{role}-task"
        images[role] = f"123456789012.dkr.ecr.us-east-2.amazonaws.com/{role}@sha256:" + "4" * 64
        config = {"scholarchain": {"production": {"role": role, "region": "us-east-2", "runtime": {"runId": "application-run", "accountId": "001531385091", "taskRoleArn": resources[role + "TaskRoleArn"], "applicationSourceRevision": resources["applicationSourceRevision"], "applicationSourceKind": resources["applicationSourceKind"], "applicationCandidateContentSha256": resources["applicationCandidateContentSha256"], "applicationArtifactSha256": resources["applicationArtifactSha256"]}}}}
        configs[role] = json.dumps(config, sort_keys=True, separators=(",", ":"))
        resources["testConfig:" + role] = configs[role]
    request["deployment"]["resources"] = resources
    request["deployment"]["images"] = images
    request["bounds"]["maxCalls"] = 100
    config_hashes = {role: hashlib.sha256(value.encode()).hexdigest() for role, value in configs.items()}
    request["deployment"]["configSha256"] = hashlib.sha256(json.dumps(config_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    recipes = [request["recipes"][0]]
    for role in roles:
        service = resources[role + "ServiceName"]
        td = resources[role + "TaskDefinitionArn"]
        recipes.extend([
            {"action": "collect_deployment", "service": "ecs", "operation": "DescribeServices", "parameters": {"cluster": cluster, "services": [service]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "collect_deployment", "service": "ecs", "operation": "ListTasks", "parameters": {"cluster": cluster, "serviceName": service}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "collect_deployment", "service": "ecs", "operation": "DescribeTaskDefinition", "parameters": {"taskDefinition": td}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "collect_deployment", "service": "ecs", "operation": "DescribeTasks", "parameters": {"cluster": cluster, "serviceName": service}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        ])
    request["recipes"] = recipes
    request["actions"] = ["verify_identity", "collect_deployment", "export", "rollback"]
    return request


def bind_synthetic_spark_runtime(resources):
    """Supply a complete, internally consistent offline runtime-preflight fixture."""
    runtime = {
        "sparkRuntimeManifestUri": "s3://synthetic-runtime/manifest.json",
        "sparkRuntimeManifestVersionId": "manifest-v1",
        "sparkRuntimeManifestSha256": "a" * 64,
        "sparkRuntimeEnvSha256": "b" * 64,
        "sparkRuntimeArchiveUri": "s3://synthetic-runtime/spark.tar.gz",
        "sparkRuntimeArchiveVersionId": "spark-v1",
        "sparkRuntimeArchiveSha256": "c" * 64,
        "sparkJdkArchiveUri": "s3://synthetic-runtime/jdk.tar.gz",
        "sparkJdkArchiveVersionId": "jdk-v1",
        "sparkJdkArchiveSha256": "d" * 64,
        "sparkYarnArchiveUri": "s3://scholarchain-course-artifacts-001531385091/artifacts/phase6/runtime/spark-yarn-jars-3.5.7-scala2.13.zip",
        "sparkYarnArchiveVersionId": "yarn-v1",
        "sparkYarnArchiveSha256": ops.PHASE4_YARN_RUNTIME_SHA256,
        "sparkYarnArchiveBytes": str(ops.PHASE4_YARN_RUNTIME_BYTES),
        "sparkYarnArchiveHdfsUri": ops.PHASE4_YARN_RUNTIME_HDFS_URI,
        "sparkRuntimePreflightSha256": None,
        "sparkJavaRelease": "17.0.20.1+1",
        "sparkVersion": "3.5.7",
        "sparkScalaBinaryVersion": "2.13",
    }
    runtime["sparkApplicationArtifactSha256"] = resources["sparkBundleSha256"]
    resources.update(runtime)
    receipt = {
        "schema": "scholarchain.phase14-runtime-preflight.v1", "status": "LOCAL_DRIVER_PREFLIGHT",
        "verified": False, "observationScope": "operator-driver-only", "clusterIdentityObservation": "NOT_OBSERVED",
        "requestedClusterId": resources.get("emrClusterId"), "applicationObserved": False,
        "amObserved": False, "executorObserved": False, "jobSubmitted": False,
        "runtimeManifestUri": runtime["sparkRuntimeManifestUri"],
        "runtimeManifestVersionId": runtime["sparkRuntimeManifestVersionId"], "runtimeManifestSha256": runtime["sparkRuntimeManifestSha256"],
        "runtimeEnvSha256": runtime["sparkRuntimeEnvSha256"], "sparkArchiveUri": runtime["sparkRuntimeArchiveUri"],
        "sparkArchiveVersionId": runtime["sparkRuntimeArchiveVersionId"], "sparkArchiveSha256": runtime["sparkRuntimeArchiveSha256"],
        "jdkArchiveUri": runtime["sparkJdkArchiveUri"], "jdkArchiveVersionId": runtime["sparkJdkArchiveVersionId"],
        "jdkArchiveSha256": runtime["sparkJdkArchiveSha256"], "yarnArchiveUri": runtime["sparkYarnArchiveUri"],
        "yarnArchiveVersionId": runtime["sparkYarnArchiveVersionId"], "yarnArchiveSha256": runtime["sparkYarnArchiveSha256"],
        "yarnArchiveHdfsUri": runtime["sparkYarnArchiveHdfsUri"], "javaRelease": runtime["sparkJavaRelease"],
        "sparkVersion": runtime["sparkVersion"], "scalaBinaryVersion": runtime["sparkScalaBinaryVersion"],
        "applicationJarSha256": runtime["sparkApplicationArtifactSha256"],
        "driverClasspathInventorySha256": "f" * 64, "sparkJarCount": 1,
    }
    raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"))
    resources["sparkRuntimePreflightJson"] = raw
    resources["sparkRuntimePreflightSha256"] = hashlib.sha256(raw.encode()).hexdigest()


def semantic_model_id():
    identity = {"provider": "onnxruntime-cpu", "modelId": "sentence-transformers/all-MiniLM-L6-v2",
        "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41", "artifactSha256": ops.ACCEPTED_EMBEDDING_MODEL_SHA256,
        "licenseId": "Apache-2.0", "dimension": 384, "normalization": "l2", "pooling": "attention-mask-mean",
        "inputLimitTokens": 256, "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
        "settingsHash": ops.ACCEPTED_EMBEDDING_SETTINGS_SHA256}
    return hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def bind_semantic_worker(request, *, enabled=True, mini_lm=True, source_id=None, runtime_run_id=None):
    resources = request["deployment"]["resources"]
    resources["applicationSourceId"] = "phase15-source"
    resources["semanticQueueUrl"] = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-chunks.fifo"
    request["runId"] = "application-run"
    worker = json.loads(resources["testConfig:worker"])
    runtime = worker["scholarchain"]["production"]["runtime"]
    runtime.update({"sourceId": source_id if source_id is not None else resources["applicationSourceId"],
        "runId": runtime_run_id if runtime_run_id is not None else resources["applicationRunId"],
        "enableSemanticChunkIngestion": enabled,
        "queue": {"accountId": request["identity"]["account"], "queueName": "phase15-chunks.fifo",
            "queueUrl": resources["semanticQueueUrl"], "maxBatchSize": 5, "waitTimeSeconds": 5,
            "visibilityTimeoutSeconds": 180, "maxRequestBytes": 65536, "maxResponseBytes": 524288,
            "requestTimeoutMillis": 10000, "operationTimeoutMillis": 15000},
        "miniLm": ({"prlimitExecutable": "/usr/bin/prlimit", "prlimitSha256": "6" * 64, "pythonExecutable": "/usr/bin/python3",
            "workerScript": "/app/worker.py", "assetRoot": "/opt/model", "workingDirectory": "/app",
            "workerScriptSha256": "5" * 64, "processTimeoutMillis": 300000, "maxRequestBytes": 16384,
            "maxResponseBytes": 16384, "maxStderrBytes": 256, "maximumMemoryBytes": 2147483648,
            "maximumWorkerCpuSeconds": 300, "maximumWorkerProcesses": 512} if mini_lm else None),
        "storage": {"semanticModelId": semantic_model_id()}})
    production = worker["scholarchain"]["production"]
    production.update({"embeddingModelId": "sentence-transformers/all-MiniLM-L6-v2",
        "embeddingModelRevision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
        "embeddingArtifactSha256": ops.ACCEPTED_EMBEDDING_MODEL_SHA256, "embeddingLicenseId": "Apache-2.0", "embeddingDimension": 384,
        "embeddingSettings": {"normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": "256",
            "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1", "settingsHash": ops.ACCEPTED_EMBEDDING_SETTINGS_SHA256}})
    resources["testConfig:worker"] = json.dumps(worker, sort_keys=True, separators=(",", ":"))
    hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in ops.ROLES}
    request["deployment"]["configSha256"] = hashlib.sha256(json.dumps(hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    request["experiment"] = {"schema": "scholarchain.phase15-live-experiment.v1", "experimentId": "phase15-C",
        "bindings": {"modelSha256": ops.ACCEPTED_EMBEDDING_MODEL_SHA256, "embeddingSettingsSha256": ops.ACCEPTED_EMBEDDING_SETTINGS_SHA256}}
    request["actions"] = ["verify_identity", "collect_deployment", "enqueue_fifo"]
    payload = {"runId": request["runId"], "sourceId": resources["applicationSourceId"], "kind": "semantic-chunk-ingestion"}
    request["recipes"].append({"action": "enqueue_fifo", "service": "sqs", "operation": "SendMessage",
        "parameters": {"queueUrl": resources["semanticQueueUrl"], "messageBody": json.dumps(payload, sort_keys=True, separators=(",", ":")),
            "messageGroupId": request["runId"], "messageDeduplicationId": request["runId"] + ":chunk-1"},
        "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
    return request


class FakeReleaseAdapter(FakeAdapter):
    def __init__(self, request, output, clock, fault=None):
        super().__init__(request, output, clock)
        self.request, self.fault = request, fault
    def aws(self, service, operation, parameters):
        if (service, operation) == ("sts", "GetCallerIdentity"): return super().aws(service, operation, parameters)
        ev = {"stdout": "offline-mock.stdout.json", "sha256": "9" * 64}
        resources = self.request["deployment"]["resources"]
        if (service, operation) == ("ecs", "DescribeServices"):
            role = next(role for role in ops.ROLES if parameters["services"] == [resources[role + "ServiceName"]])
            return {"services": [{"serviceName": resources[role + "ServiceName"], "clusterArn": resources["ecsClusterArn"], "taskDefinition": resources[role + "TaskDefinitionArn"], "status": "ACTIVE", "desiredCount": 1, "runningCount": 1, "pendingCount": 0}], "failures": [], "_evidence": ev}
        if (service, operation) == ("ecs", "ListTasks"):
            role = parameters["serviceName"].removesuffix("-service")
            return {"taskArns": [f"arn:aws:ecs:us-east-2:001531385091:task/test/{role}-id"], "_evidence": ev}
        if (service, operation) == ("ecs", "DescribeTaskDefinition"):
            role = next(role for role in ops.ROLES if parameters["taskDefinition"] == resources[role + "TaskDefinitionArn"])
            config_text = resources["testConfig:" + role]
            if self.fault in ("wrong-revision", "wrong-run") and role == "query":
                config = json.loads(config_text)
                runtime = config["scholarchain"]["production"]["runtime"]
                runtime["applicationSourceRevision" if self.fault == "wrong-revision" else "runId"] = "f" * 40 if self.fault == "wrong-revision" else "foreign-run"
                config_text = json.dumps(config, sort_keys=True, separators=(",", ":"))
            return {"taskDefinition": {"taskDefinitionArn": resources[role + "TaskDefinitionArn"], "containerDefinitions": [{"name": role, "image": self.request["deployment"]["images"][role], "environment": [{"name": "SCHOLARCHAIN_SERVICE_ROLE", "value": role}, {"name": "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON", "value": config_text}]}]}, "_evidence": ev}
        if (service, operation) == ("ecs", "DescribeTasks"):
            role = parameters["serviceName"].removesuffix("-service")
            digest = self.request["deployment"]["images"][role].rsplit("@", 1)[1]
            task = {"taskArn": parameters["tasks"][0], "taskDefinitionArn": resources[role + "TaskDefinitionArn"], "lastStatus": "RUNNING", "healthStatus": "HEALTHY", "containers": [{"name": role, "imageDigest": digest}]}
            if self.fault == "wrong-image" and role == "query": task["containers"][0]["imageDigest"] = "sha256:" + "0" * 64
            return {"tasks": [task], "failures": [], "_evidence": ev}
        return super().aws(service, operation, parameters)


class RecordingReleaseAdapter(FakeReleaseAdapter):
    def __init__(self, request, output, clock, fault=None):
        super().__init__(request, output, clock, fault=fault)
        self.calls = []
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        return super().aws(service, operation, parameters)


class RecordingQueueAdapter(RecordingReleaseAdapter):
    def __init__(self, request, output, clock, *, wrong=None):
        super().__init__(request, output, clock); self.wrong = wrong
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        if (service, operation) == ("sqs", "GetQueueAttributes"):
            match = __import__("re").fullmatch(r"https://sqs\.us-east-2\.amazonaws\.com/001531385091/([^/]+)", parameters["queueUrl"])
            name = match.group(1)
            arn = f"arn:aws:sqs:us-east-2:001531385091:{name}"
            attrs = {"QueueArn": arn, "FifoQueue": "true", "ApproximateNumberOfMessages": "0",
                "ApproximateNumberOfMessagesNotVisible": "0", "ApproximateNumberOfMessagesDelayed": "0"}
            if name == "phase15-failure.fifo":
                target = "arn:aws:sqs:us-east-2:001531385091:phase15-dlq.fifo"
                count = "3"
                if self.wrong == "foreign-dlq": target = "arn:aws:sqs:us-east-2:001531385091:foreign-dlq.fifo"
                if self.wrong == "receive-count": count = "2"
                attrs["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": target, "maxReceiveCount": count})
            elif name == "phase15-dlq.fifo" and self.wrong == "dlq-chain":
                attrs["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": "arn:aws:sqs:us-east-2:001531385091:third-dlq.fifo", "maxReceiveCount": "3"})
            return {"Attributes": attrs}
        return super().aws(service, operation, parameters)


def add_counter_read_bindings(request):
    add_full_release_bindings(request)
    resources = request["deployment"]["resources"]
    resources.update({"emrClusterId": "j-1234567890ABCDEF0", "counterBucket": "counter-bucket", "counterOutputPrefix": "counter-output",
        "counterSnapshotId": "snapshot-test", "hadoopConfigSha256": "5" * 64, "hadoopConfigBytes": "4096", "hadoopConfigUri": "s3://counter-bucket/configs/phase4.json",
        "hadoopBundleUri": "s3://counter-bucket/bundles/hadoop.jar", "hadoopBundleSha256": "9" * 64, "hadoopExecutionId": "hadoop-exec"})
    request["actions"] = ["verify_identity", "collect_deployment", "launch_emr", "collect_emr"]
    request["recipes"].append({"action": "launch_emr", "service": "emr", "operation": "AddJobFlowSteps", "parameters": {"clusterId": resources["emrClusterId"], "steps": [{"Name": "phase4", "ActionOnFailure": "CANCEL_AND_WAIT", "HadoopJarStep": {"Jar": resources["hadoopBundleUri"], "MainClass": "edu.uic.scholarchain.hadoop.Phase4Main", "Args": [resources["hadoopConfigUri"], resources["hadoopConfigSha256"], str(resources["hadoopConfigBytes"])]}}]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
    request["recipes"].append({"action": "collect_emr", "service": "emr", "operation": "DescribeStep", "parameters": {"clusterId": resources["emrClusterId"]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
    request["recipes"].extend([
        {"action": "collect_emr", "service": "s3", "operation": "GetBucketLocation", "parameters": {"bucket": "counter-bucket"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        {"action": "collect_emr", "service": "s3", "operation": "HeadObject", "parameters": {"bucket": "counter-bucket", "key": "$counterOutput"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        {"action": "collect_emr", "service": "s3", "operation": "GetObject", "parameters": {"bucket": "counter-bucket", "key": "$counterOutput", "versionId": "$counterOutputVersion", "range": "$counterOutputRange"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
    ])
    return request


def native_phase4_summary(request, *, fault=None):
    resources = request["deployment"]["resources"]
    source = resources["applicationSourceRevision"]
    candidate = resources["applicationCandidateContentSha256"]
    input_sha = request["dataset"]["manifestSha256"]
    config = resources["hadoopConfigSha256"]
    if fault == "source": source = "f" * 40
    if fault == "config": config = "f" * 64
    binding = {"sourceCommit": source, "candidateSha256": candidate, "inputManifestSha256": input_sha, "configSha256": config, "executionId": resources["hadoopExecutionId"], "runId": resources["applicationRunId"]}
    jobs = [{"name": name, "jobId": f"job-{i}", "status": "SUCCEEDED", "counters": {"phase4": {"INPUT_RECORDS": i + 3}}} for i, name in enumerate(ops.PHASE4_JOB_NAMES)]
    output = f"s3://{resources['counterBucket']}/{resources['counterOutputPrefix']}/run={resources['applicationRunId']}/snapshot={resources['counterSnapshotId']}"
    if fault == "output": output = "s3://foreign-bucket/foreign-output"
    return {"schemaVersion": 1, "runId": resources["applicationRunId"], "snapshot": resources["counterSnapshotId"], "status": "SUCCEEDED", "output": output, "nativeBinding": binding, "jobs": jobs}


class FakeCounterAdapter(FakeReleaseAdapter):
    def __init__(self, request, output, clock, *, fault=None):
        super().__init__(request, output, clock); self.fault = fault; self.calls = []; self.report = native_phase4_summary(request, fault=fault)
        self.raw = json.dumps(self.report, sort_keys=True, separators=(",", ":")).encode()
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        if (service, operation) == ("sts", "GetCallerIdentity"): return super().aws(service, operation, parameters)
        if (service, operation) == ("emr", "AddJobFlowSteps"): return {"StepIds": ["s-ABCD"]}
        if (service, operation) == ("emr", "DescribeStep"):
            state = "FAILED" if self.fault == "failed-step" else "COMPLETED"
            return {"Step": {"Id": "s-ABCD", "Status": {"State": state}}}
        if (service, operation) == ("s3", "GetBucketLocation"):
            return {"LocationConstraint": "eu-west-1" if self.fault == "region" else "us-east-2"}
        if (service, operation) == ("s3", "HeadObject"):
            return {"VersionId": "v-1", "ContentLength": len(self.raw), "ChecksumSHA256": __import__("base64").b64encode(hashlib.sha256(self.raw).digest()).decode("ascii")}
        if (service, operation) == ("s3", "GetObject"):
            return {"VersionId": "v-2" if self.fault == "version" else "v-1", "ContentRange": f"bytes 0-{len(self.raw)-1}/{len(self.raw)}",
                "CounterReport": self.report, "CounterObjectBytes": len(self.raw), "CounterObjectSha256": "0" * 64 if self.fault == "hash" else hashlib.sha256(self.raw).hexdigest()}
        return super().aws(service, operation, parameters)


def add_spark_read_bindings(request):
    return add_repeated_batch_bindings(request, run_count=1)


def add_repeated_batch_bindings(request, run_count=3):
    """Use the current approved A/B HOST template fixture for one or three runs."""
    root = Path(request["evidence"]["directory"]).parent
    routed, _request_path, _approval_path = Phase4StageSubmitOperationsContractTests._valid_host_ab_request(root, run_count)
    request.clear()
    request.update(routed)
    return request

def phase6_args(row, resources):
    """Build exactly the reviewed clean-environment Phase 6 launcher for fixtures."""
    config_local = Path(row["sparkConfigUri"]).name
    binding_local = Path(row["sparkBindingUri"]).name
    files = row["sparkConfigUri"] + "#" + config_local + "," + row["sparkBindingUri"] + "#" + binding_local
    event_uri = "s3://" + row["eventLogBucket"] + "/" + row["eventLogPrefix"].strip("/")
    runtime_launcher = (
        'set -eu; unset SPARK_HOME SPARK_CONF_DIR SPARK_DIST_CLASSPATH SPARK_CLASSPATH HADOOP_CLASSPATH CLASSPATH JAVA_TOOL_OPTIONS JDK_JAVA_OPTIONS; '
        'test "$(sha256sum /opt/scholarchain-phase6/runtime-env.sh | cut -c1-64)" = "$1"; shift; '
        '. /opt/scholarchain-phase6/runtime-env.sh; '
        'test "$PHASE6_YARN_ARCHIVE_URI" = ' + ops.shlex.quote(resources["sparkYarnArchiveHdfsUri"]) + '; '
        'test "$JAVA_HOME" = /opt/scholarchain-phase6/runtime/jdk; '
        'export SPARK_HOME=/opt/scholarchain-phase6/runtime/spark; '
        'export PATH=/opt/scholarchain-phase6/runtime/jdk/bin:/opt/scholarchain-phase6/runtime/spark/bin:/usr/bin:/bin; '
        'exec "$SPARK_HOME/bin/spark-submit" --master yarn --deploy-mode cluster '
        '--conf "spark.yarn.populateHadoopClasspath=false" '
        '--conf "spark.yarn.archive=$PHASE6_YARN_ARCHIVE_URI" '
        '--conf "spark.yarn.am.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" '
        '--conf "spark.driver.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" '
        '--conf "spark.executor.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" '
        '--conf "spark.yarn.appMasterEnv.JAVA_HOME=$JAVA_HOME" '
        '--conf "spark.executorEnv.JAVA_HOME=$JAVA_HOME" '
        '--conf "spark.yarn.appMasterEnv.PATH=$PATH" '
        '--conf "spark.executorEnv.PATH=$PATH" "$@"')
    return ["env", "-i", "PATH=/usr/bin:/bin", "HOME=/home/hadoop", "LANG=C", "bash", "--noprofile", "--norc", "-c",
        runtime_launcher, "scholarchain-phase6-runtime", resources["sparkRuntimeEnvSha256"], "--files", files,
        "--conf", "spark.eventLog.enabled=true", "--conf", "spark.eventLog.dir=" + event_uri,
        "--conf", "spark.eventLog.compress=false", "--conf", "spark.eventLog.rolling.enabled=false",
        "--class", "edu.uic.scholarchain.spark.Phase6Main", resources["sparkBundleUri"],
        "--config", config_local, "--execution-binding", binding_local]


def observe_fixture_cluster(session, request):
    recipe_index = next(i for i, item in enumerate(request["recipes"]) if item["service"] == "emr" and item["operation"] == "DescribeCluster")
    cluster_id = request["deployment"]["resources"]["emrClusterId"]
    return session.aws("emr", "DescribeCluster", {"clusterId": cluster_id}, recipe_index=recipe_index)


def _template_evidence_documents(request, row, summary_raw, app_id):
    """Build one shared, explicitly synthetic template-mode evidence chain."""
    resources = request["deployment"]["resources"]
    request_doc = json.loads(json.loads(resources[ops.PHASE6_HOST_REQUEST_MAP_KEY])[row["runId"]])
    templates = json.loads(resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY])[row["runId"]]
    prefix = request_doc["export"]["destinationPrefix"]
    p4 = request_doc["phase4Outputs"]
    config_template = json.loads(templates["config"])
    binding_template = json.loads(templates["executionBinding"])
    pair = {"source": "researcher:scholarchain:phase6:" + "a" * 64,
        "target": "researcher:scholarchain:phase6:" + "b" * 64,
        "workId": "work:scholarchain:phase6:" + "c" * 64, "year": 2020,
        "windowLabel": request_doc["pairSelection"]["windowLabel"], "windowStart": 2010, "windowEnd": 2025,
        "nativeMentionA": "mention-a", "nativeMentionB": "mention-b", "nativeWorkId": "work-native",
        "pairCandidateSourceRecordId": "pair-record", "authorPaperSourceRecordIds": ["author-a", "author-b"]}
    config_template["selectedQueries"] = [{"source": pair["source"], "target": pair["target"]}]
    actual_config_raw = json.dumps(config_template, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    actual_config_sha = hashlib.sha256(actual_config_raw.encode()).hexdigest()
    actual_binding = dict(binding_template); actual_binding["configSha256"] = actual_config_sha
    actual_binding_raw = json.dumps(actual_binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    actual_binding_sha = hashlib.sha256(actual_binding_raw.encode()).hexdigest()
    pfx = request_doc["export"]["destinationPrefix"]
    summary_key = row["hadoopOutputPrefix"].rstrip("/") + "/summary.json"
    inventory_key = pfx + "/input/phase4-graph-inventory.json"
    resolution_key = pfx + "/phase4-resolution/" + p4["resolutionPath"].rsplit("/", 1)[-1]
    graph_files = [{"kind": kind, "path": p4["nativeGraphRoot"] + f"/kind={kind}/part-00000.jsonl",
        "bytes": 8, "sha256": hashlib.sha256((kind + row["runId"]).encode()).hexdigest(), "rows": 1}
        for kind in ops.PHASE4_GRAPH_INVENTORY_KINDS]
    kind_rows = [{"kind": kind, "files": 1, "bytes": 8, "rows": 1} for kind in ops.PHASE4_GRAPH_INVENTORY_KINDS]
    inventory_raw = json.dumps({"schema":"scholarchain.phase4-graph-inventory.v1", "kinds":kind_rows, "files":graph_files},
        sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    resolution_raw = json.dumps({"schema":"synthetic.phase5-resolution.v1", "runId":row["runId"], "decisions":[]},
        sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    def version(key): return "version-" + hashlib.sha256(key.encode()).hexdigest()[:8]
    def sha(raw): return hashlib.sha256(raw).hexdigest()
    summary_sha, inventory_sha, resolution_sha = sha(summary_raw), sha(inventory_raw), sha(resolution_raw)
    records = []
    for key, rel, source, raw in (
        (summary_key, f"phase4-summary/run={p4['producerRunId']}/snapshot={p4['snapshot']}/summary.json", p4["hadoopOutputRoot"].rstrip("/") + "/summary.json", summary_raw),
        (inventory_key, "input/phase4-graph-inventory.json", request_doc["paths"]["phase4GraphInventoryPath"], inventory_raw),
        (resolution_key, "phase4-resolution/" + p4["resolutionPath"].rsplit("/", 1)[-1], p4["resolutionPath"], resolution_raw)):
        records.append({"key":key, "uri":f"s3://{request_doc['export']['bucket']}/{key}", "versionId":version(key),
            "sourceHdfsPath":source, "relativePath":rel, "bytes":len(raw), "sha256":sha(raw), "readback":"PASS"})
    evidence_manifest = {"schema":"scholarchain.phase6-evidence-export.v1", "account":request_doc["account"],
        "region":request_doc["region"], "runId":row["runId"], "applicationSourceCommit":request_doc["applicationSourceCommit"],
        "clusterId":request_doc["clusterId"], "bucket":request_doc["export"]["bucket"], "destinationPrefix":pfx,
        "files":records, "totalBytes":sum(item["bytes"] for item in records),
        "limits":{"maxFilesIncludingManifest":10000,"maxBytes":2*1024*1024*1024}, "sparkCommandExit":0,
        "sparkCommandOutputSha256":"d"*64, "completeEvidenceClosure":False,
        "terminalClusterState":"not observed; independent coordinator closure required"}
    manifest_key = pfx + "/phase6-evidence-manifest.json"
    manifest_raw = json.dumps(evidence_manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    authority = {"host":request_doc["sourceCommit"], "app":request_doc["applicationSourceCommit"],
        "runId":request_doc["runId"], "clusterId":request_doc["clusterId"],
        "planSha256":request_doc["planSha256"], "operation":request_doc["operationId"]}
    receipt = {"schema":ops.PHASE6_DERIVATION_SCHEMA, "authority":authority,
        "templateConfig":{"uri":request_doc["phase6ConfigTemplate"]["uri"], "versionId":request_doc["phase6ConfigTemplate"]["versionId"],
            "sha256":request_doc["phase6ConfigTemplate"]["sha256"], "bytes":request_doc["phase6ConfigTemplate"]["bytes"], "rawUtf8":templates["config"]},
        "templateExecutionBinding":{"uri":request_doc["executionBindingTemplate"]["uri"], "versionId":request_doc["executionBindingTemplate"]["versionId"],
            "sha256":request_doc["executionBindingTemplate"]["sha256"], "bytes":request_doc["executionBindingTemplate"]["bytes"], "rawUtf8":templates["executionBinding"]},
        "selectorSourceSha256":ops.PHASE6_PAIR_SELECTION_SOURCE_SHA256, "selectionPolicySha256":ops.PHASE6_PAIR_SELECTION_POLICY_SHA256,
        "selectedPair":pair, "phase4Outputs":{"phase4RunId":p4["producerRunId"],
            "phase4OutputManifestSha256":summary_sha,"graphRelationInventorySha256":inventory_sha,"resolutionSha256":resolution_sha},
        "actualConfig":{"rawUtf8":actual_config_raw,"sha256":actual_config_sha,"bytes":len(actual_config_raw.encode())},
        "actualExecutionBinding":{"rawUtf8":actual_binding_raw,"sha256":actual_binding_sha,"bytes":len(actual_binding_raw.encode())},
        "jsonPathDiff":{"config":["/selectedQueries"],"executionBinding":["/configSha256"]}}
    derivation_raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    derivation_key = pfx + "/input/phase6-derivation.json"
    spark_binding = {"schema":"scholarchain.spark-native-execution.v1", "sourceCommit":row["sourceCommit"],
        "candidateSha256":row["candidateSha256"], "inputManifestSha256":row["inputManifestSha256"],
        "configSha256":actual_config_sha, "executionId":row["executionId"], "runId":row["runId"]}
    spark_manifest = {"schema":"scholarchain.spark-native-execution.v1", "binding":spark_binding,
        "inputManifestSha256":row["inputManifestSha256"], "configSha256":actual_config_sha, "runId":row["runId"],
        "applicationId":app_id,"state":"SUCCEEDED","actions":[],
        "relations":[{"relation":"graph","location":request_doc["paths"]["outputRoot"] + "/graph"}]}
    event_lines = [{"Event":"SparkListenerApplicationStart","App ID":app_id,"Timestamp":1000},
        {"Event":"SparkListenerTaskEnd","Task End Reason":{"Reason":"Success"},"Task Info":{"Failed":False},
         "Task Metrics":{"Shuffle Read Metrics":{"Remote Bytes Read":20,"Local Bytes Read":2,"Records Read":5},
         "Shuffle Write Metrics":{"Shuffle Bytes Written":30,"Shuffle Records Written":6}}},
        {"Event":"SparkListenerApplicationEnd","Timestamp":2000}]
    out = {inventory_key:inventory_raw, resolution_key:resolution_raw, manifest_key:manifest_raw,
        derivation_key:derivation_raw,
        f"{row['sparkOutputPrefix']}/manifests/native-execution.json":json.dumps(spark_manifest,sort_keys=True,separators=(",", ":")).encode(),
        f"{row['eventLogPrefix']}/{app_id}":b"\n".join(json.dumps(event).encode() for event in event_lines)+b"\n"}
    return out


def repeated_native_documents(request):
    result = {}
    resources = request["deployment"]["resources"]
    request_map = json.loads(resources[ops.PHASE6_HOST_REQUEST_MAP_KEY])
    for i, row in enumerate(request["experiment"]["plan"]["jobRuns"]):
        phase6 = json.loads(request_map[row["runId"]])
        binding = {"sourceCommit": row["sourceCommit"], "candidateSha256": row["candidateSha256"],
            "inputManifestSha256": row["inputManifestSha256"], "configSha256": row["hadoopConfigSha256"],
            "executionId": row["executionId"], "runId": row["runId"]}
        jobs = [{"name": name, "jobId": f"{row['runId']}-job-{n}", "stepId": f"s-{chr(65 + i * 2) * 4}",
            "status": "SUCCEEDED", "counters": {"phase4": {"INPUT_RECORDS": 100 + n}}} for n, name in enumerate(ops.PHASE4_JOB_NAMES)]
        inputs = {name: {"path": f"SYNTHETIC_NOAUTHORITY/{name}.xml", "sha256": hashlib.sha256((name+"-input").encode()).hexdigest(),
            "sidecarPath": f"SYNTHETIC_NOAUTHORITY/{name}.json", "sidecarSha256": hashlib.sha256((name+"-sidecar").encode()).hexdigest()}
            for name in ("dblp", "openalex", "crossref", "orcid")}
        phase4 = phase6["phase4Outputs"]
        native = {"schemaVersion": 1, "sourceCommit": phase6["applicationSourceCommit"],
            "candidateSha256": phase6["candidateSha256"], "inputManifestSha256": phase4["inputManifestSha256"],
            "configSha256": phase4["hadoopConfigSha256"], "executionId": phase4["executionId"],
            "runId": row["runId"], "inputs": inputs, "jobs": jobs, "counters": {}, "status": "SUCCEEDED"}
        summary = {"schemaVersion": 1, "runId": row["runId"], "snapshot": row["snapshotId"],
            "status": "SUCCEEDED", "output": phase4["hadoopOutputRoot"], "jobs": jobs, "counters": {}, "nativeBinding": native}
        summary_key = row["hadoopOutputPrefix"].rstrip("/") + "/summary.json"
        result[summary_key] = json.dumps(summary, sort_keys=True, separators=(",", ":")).encode()
        app_id = f"application_{1234567890000 + i}_{i + 1:04d}"
        result.update(_template_evidence_documents(request, row, result[summary_key], app_id))
    return result


class FakeSparkAdapter(FakeReleaseAdapter):
    def __init__(self, request, output, clock, *, fault=None):
        super().__init__(request, output, clock); self.fault = fault; self.calls = []
        r = request["deployment"]["resources"]
        binding = {"sourceCommit": r["applicationSourceRevision"], "candidateSha256": r["applicationCandidateContentSha256"],
            "inputManifestSha256": request["dataset"]["manifestSha256"], "configSha256": r["sparkConfigSha256"],
            "executionId": r["sparkExecutionId"], "runId": r["applicationRunId"]}
        if fault == "source": binding["sourceCommit"] = "f" * 40
        if fault == "config": binding["configSha256"] = "f" * 64
        self.manifest = {"schema": "scholarchain.spark-native-execution.v1", "binding": binding, "inputManifestSha256": request["dataset"]["manifestSha256"],
            "configSha256": r["sparkConfigSha256"], "runId": r["applicationRunId"], "applicationId": "application_123_0001", "state": "SUCCEEDED", "actions": [],
            "relations": [{"relation": "graph", "location": "s3://spark-bucket/spark-output/graph"}]}
        if fault == "output-root": self.manifest["relations"][0]["location"] = "s3://foreign-bucket/foreign-output/graph"
        manifest_bytes = json.dumps(self.manifest, sort_keys=True, separators=(",", ":")).encode()
        self.artifacts = {"spark-output/manifests/native-execution.json": manifest_bytes}
        events = [{"Event": "SparkListenerApplicationStart", "App ID": "application_123_0001", "Timestamp": 1000},
            {"Event": "SparkListenerTaskEnd", "Task End Reason": {"Reason": "Success"}, "Task Info": {"Failed": False},
             "Task Metrics": {"Shuffle Read Metrics": {"Remote Bytes Read": 20, "Local Bytes Read": 2, "Records Read": 5}, "Shuffle Write Metrics": {"Shuffle Bytes Written": 30, "Shuffle Records Written": 6}}},
            {"Event": "SparkListenerApplicationEnd", "Timestamp": 2000}]
        self.event_bytes = b"\n".join(json.dumps(e).encode() for e in events) + b"\n"
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        if (service, operation) == ("sts", "GetCallerIdentity"): return super().aws(service, operation, parameters)
        if (service, operation) == ("emr", "AddJobFlowSteps"): return {"StepIds": ["s-ABCD"]}
        if (service, operation) == ("emr", "DescribeStep"): return {"Step": {"Id": "s-ABCD", "Status": {"State": "COMPLETED"}}}
        if (service, operation) == ("s3", "GetBucketLocation"):
            return {"LocationConstraint": "eu-west-1" if self.fault == "region" else "us-east-2"}
        if (service, operation) == ("s3", "HeadObject"):
            raw = self.event_bytes if parameters["key"].endswith("application_123_0001") else self.artifacts["spark-output/manifests/native-execution.json"]
            return {"VersionId": "event-v1" if raw is self.event_bytes else "manifest-v1", "ContentLength": len(raw), "ChecksumSHA256": __import__("base64").b64encode(hashlib.sha256(raw).digest()).decode("ascii")}
        if (service, operation) == ("s3", "GetObject"):
            event = parameters["key"].endswith("application_123_0001")
            raw = self.event_bytes if event else self.artifacts["spark-output/manifests/native-execution.json"]
            version = "event-v1" if event else "manifest-v1"
            if event: return {"VersionId": "event-v2" if self.fault == "event-version" else version, "ContentRange": f"bytes 0-{len(raw)-1}/{len(raw)}", "CounterObjectBytes": len(raw), "CounterObjectSha256": hashlib.sha256(raw).hexdigest(), "_ephemeralBytes": raw}
            report = self.manifest
            return {"VersionId": version, "ContentRange": f"bytes 0-{len(raw)-1}/{len(raw)}", "CounterObjectBytes": len(raw), "CounterObjectSha256": hashlib.sha256(raw).hexdigest(), "CounterReport": report}
        return super().aws(service, operation, parameters)


class FakeRepeatedBatchAdapter(FakeReleaseAdapter):
    def __init__(self, request, output, clock, *, fault=None):
        super().__init__(request, output, clock); self.fault = fault; self.calls = []; self.step_ids = []; self.documents = repeated_native_documents(request)
        self.app_ids = {row["runId"]: f"application_{1234567890000 + i}_{i + 1:04d}" for i, row in enumerate(request["experiment"]["plan"]["jobRuns"])}
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        if (service, operation) == ("sts", "GetCallerIdentity"): return super().aws(service, operation, parameters)
        if (service, operation) == ("emr", "AddJobFlowSteps"):
            sid = f"s-{chr(65 + len(self.step_ids)) * 4}"; self.step_ids.append(sid); return {"StepIds": [sid]}
        if (service, operation) == ("emr", "DescribeCluster"):
            return {"Cluster": {"Id": parameters["clusterId"], "Status": {"State": "WAITING"}}}
        if (service, operation) == ("emr", "DescribeStep"):
            return {"Step": {"Id": parameters["stepId"], "Status": {"State": "COMPLETED"}}}
        if (service, operation) == ("s3", "GetBucketLocation"): return {"LocationConstraint": "eu-west-1" if self.fault == "region" else "us-east-2"}
        if (service, operation) == ("s3", "HeadObject"):
            key = parameters["key"]
            raw = self.documents.get(key)
            if raw is None:
                for row in self.request["experiment"]["plan"]["jobRuns"]:
                    if key == f"{row['sparkEventLogPrefix']}/{self.app_ids[row['runId']]}": raw = self.documents[key]
            digest = hashlib.sha256(raw).digest()
            return {"VersionId": "version-" + hashlib.sha256(key.encode()).hexdigest()[:8], "ContentLength": len(raw), "ChecksumSHA256": __import__("base64").b64encode(digest).decode()}
        if (service, operation) == ("s3", "GetObject"):
            key = parameters["key"]; raw = self.documents[key]
            version = "version-" + hashlib.sha256(key.encode()).hexdigest()[:8]
            rows = self.request["experiment"]["plan"]["jobRuns"]
            fault_row = rows[1] if len(rows) == 3 and self.fault in ("source", "version") else rows[0]
            fault_summary = fault_row["hadoopOutputPrefix"].rstrip("/") + "/summary.json"
            fault_event_prefix = fault_row["eventLogPrefix"].rstrip("/") + "/"
            if self.fault == "version" and key == fault_summary: version = "foreign-version"
            if self.fault == "event-version" and key.startswith(fault_event_prefix): version = "foreign-event-version"
            result = {"VersionId": version, "ContentRange": f"bytes 0-{len(raw)-1}/{len(raw)}", "CounterObjectBytes": len(raw), "CounterObjectSha256": hashlib.sha256(raw).hexdigest(), "_evidence": {"sha256": hashlib.sha256(raw).hexdigest()}}
            if key.endswith("summary.json"):
                doc = json.loads(raw)
                if self.fault == "counter-source" and key == fault_summary: doc["nativeBinding"]["sourceCommit"] = "f" * 40
                result["CounterReport"] = doc
                result["_ephemeralBytes"] = raw
            else:
                if "/manifests/" in key:
                    doc = json.loads(raw)
                    if self.fault == "source" and key == f"{rows[0]['sparkOutputPrefix']}/manifests/native-execution.json":
                        doc["binding"]["sourceCommit"] = "f" * 40
                    if self.fault == "config": doc["binding"]["configSha256"] = "f" * 64
                    if self.fault == "output-root": doc["relations"][0]["location"] = "s3://foreign/other/root"
                    result["CounterReport"] = doc
                else: result["_ephemeralBytes"] = raw
            return result
        return super().aws(service, operation, parameters)


class FakeLogsAdapter(FakeAdapter):
    def __init__(self, *args, pages=2): super().__init__(*args); self.pages = pages; self.page = 0
    def aws(self, service, operation, parameters):
        if (service, operation) == ("sts", "GetCallerIdentity"): return super().aws(service, operation, parameters)
        self.page += 1
        response = {"events": [{"timestamp": parameters["startTime"], "message": "Bearer offline-canary", "ingestionTime": parameters["startTime"] + 1}]}
        if self.page < self.pages: response["nextForwardToken"] = "token-page-2"
        return response


class OperationGateTests(unittest.TestCase):
    def test_real_queue_attribute_argv_accepts_only_closed_redrive_fields(self):
        adapter = object.__new__(ops.RealAdapter)
        adapter.request = {"bounds": {"maxRows": 10}}
        argv = adapter._custom_aws_argv("sqs:GetQueueAttributes", {"queueUrl": "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-failure.fifo",
            "attributeNames": ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages"]})
        self.assertEqual(argv[:3], ["aws", "sqs", "get-queue-attributes"])
        self.assertIn("FifoQueue", argv); self.assertIn("RedrivePolicy", argv)
        with self.assertRaises(ops.GateError):
            adapter._custom_aws_argv("sqs:GetQueueAttributes", {"queueUrl": "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-failure.fifo", "attributeNames": ["PurgeQueue"]})

    def test_real_cloudwatch_argv_supports_terraform_dynamodb_throttle_series(self):
        adapter = object.__new__(ops.RealAdapter)
        adapter.request = {"bounds": {"maxRows": 20}}
        adapter.identity = {"account": "001531385091"}
        query = {"Id": "readThrottle", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Sum",
            "Metric": {"Namespace": "AWS/DynamoDB", "MetricName": "ReadThrottleEvents", "Dimensions": [{"Name": "TableName", "Value": "approved-table"}]}}}
        argv = adapter._custom_aws_argv("cloudwatch:GetMetricData", {"startTime": "2026-11-24T00:00:00Z", "endTime": "2026-11-24T00:05:00Z",
            "metricDataQueries": [query], "scanBy": "TimestampAscending"})
        self.assertIn("--metric-data-queries", argv)
        self.assertIn("ReadThrottleEvents", argv[argv.index("--metric-data-queries") + 1])

    def test_native_ecs_environment_secret_value_is_redacted_but_model_id_is_preserved(self):
        native = {"taskDefinition": {"containerDefinitions": [{"environment": [
            {"name": "SCHOLARCHAIN_API_TOKEN", "value": "opaque-credential-canary-40chars"},
            {"name": "MODEL_ID", "value": "known-public-model"}] }]}}
        rendered = json.dumps(ops._redact(native))
        self.assertNotIn("opaque-credential-canary-40chars", rendered)
        self.assertIn("known-public-model", rendered)

    def test_service_metrics_parser_preserves_distinct_labeled_series(self):
        raw = ('scholarchain_llm_requests_total{stage="answer",model_id="m1",outcome="ok"} 3\n'
               'scholarchain_llm_requests_total{stage="answer",model_id="m1",outcome="error"} 1\n'
               'scholarchain_storage_requests_total{operation="Get",outcome="ok"} 7\n')
        result = ops.parse_service_metrics(raw, max_lines=20, max_samples=20)
        self.assertEqual(result["status"], "COMPLETE")
        self.assertEqual(len(result["measurements"]["scholarchain_llm_requests_total"]), 2)
        self.assertEqual(result["measurements"]["scholarchain_storage_requests_total"][0]["value"], 7)
        with self.assertRaises(ops.GateError):
            ops.parse_service_metrics(raw + raw.splitlines()[0] + "\n", max_lines=20, max_samples=20)

    def test_service_metrics_parser_accepts_native_mixed_queue_poison_counter(self):
        result = ops.parse_service_metrics("scholarchain_mixed_queue_poison_total 2\n", max_lines=10, max_samples=10)
        self.assertEqual(result["measurements"]["scholarchain_mixed_queue_poison_total"],
            [{"value": 2, "status": "OBSERVED", "labels": {}}])
        self.assertNotIn("scholarchain_semantic_chunk_completed_total", result["measurements"])
        with self.assertRaises(ops.GateError):
            ops.parse_service_metrics("scholarchain_mixed_queue_poison_total -1\n", max_lines=10, max_samples=10)

    def test_metrics_real_adapter_uses_supervised_worker_and_never_argv_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            req, _, _, _, _ = fixture(Path(tmp))
            adapter = ops.RealAdapter(req, Path(tmp) / "out", lambda: 10.0, aws_environment={})
            adapter.bind({"https:metrics"}, 20.0)
            body = b"scholarchain_semantic_chunk_completed_total 4\n"
            envelope = json.dumps({"status": 200, "bodyBase64": __import__("base64").b64encode(body).decode(), "latencySeconds": 0.02}).encode()
            completed = __import__("subprocess").CompletedProcess([], 0, envelope, b"")
            with patch.dict("os.environ", {"TEST_BEARER_TOKEN": "synthetic-token"}, clear=True), patch("subprocess.run", return_value=completed) as run:
                result = adapter.http_metrics(host="worker.scholarchain.internal", port=8080, task_ip="10.0.0.1",
                    expected_ips=["10.0.0.1"], token_env="TEST_BEARER_TOKEN", max_bytes=4096, timeout_seconds=3,
                    deadline=20.0)
            self.assertEqual(result["body"], body)
            self.assertEqual(result["status"], 200)
            self.assertNotIn("synthetic-token", " ".join(run.call_args.args[0]))
            self.assertEqual(run.call_args.kwargs["env"]["SCHOLARCHAIN_METRICS_BEARER"], "synthetic-token")
            self.assertEqual(run.call_args.kwargs["timeout"], 3.0)

    def test_metrics_ca_bytes_are_pinned_before_worker_and_reflected_token_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); req, _, _, _, _ = fixture(root)
            adapter = ops.RealAdapter(req, root / "out", lambda: 10.0, aws_environment={})
            adapter.bind({"https:metrics"}, 20.0)
            ca = b"-----BEGIN CERTIFICATE-----\nsynthetic-public-ca\n-----END CERTIFICATE-----\n"
            ca_path = root / "public-ca.pem"; ca_path.write_bytes(ca)
            envelope = json.dumps({"status": 200, "bodyBase64": __import__("base64").b64encode(b"ok\n").decode(), "latencySeconds": 0.01}).encode()
            completed = __import__("subprocess").CompletedProcess([], 0, envelope, b"")
            with patch.dict("os.environ", {"TEST_BEARER_TOKEN": "opaque-token-canary"}, clear=True), patch("subprocess.run", return_value=completed) as run:
                adapter.http_metrics(host="worker.scholarchain.internal", port=8080, task_ip="10.0.0.1", expected_ips=["10.0.0.1"],
                    token_env="TEST_BEARER_TOKEN", max_bytes=4096, timeout_seconds=3, deadline=20.0, ca_file=str(ca_path), ca_sha256=hashlib.sha256(ca).hexdigest())
            payload = json.loads(run.call_args.kwargs["input"])
            self.assertEqual(__import__("base64").b64decode(payload["caPemBase64"]), ca)
            self.assertEqual(payload["caSha256"], hashlib.sha256(ca).hexdigest())
            self.assertNotIn("caFile", payload)
            reflected = __import__("base64").b64encode(b"opaque-token-canary\n").decode()
            failed = __import__("subprocess").CompletedProcess([], 0, json.dumps({"status": 200, "bodyBase64": reflected, "latencySeconds": 0.01}).encode(), b"")
            with patch.dict("os.environ", {"TEST_BEARER_TOKEN": "opaque-token-canary"}, clear=True), patch("subprocess.run", return_value=failed):
                with self.assertRaises(ops.GateError):
                    adapter.http_metrics(host="worker.scholarchain.internal", port=8080, task_ip="10.0.0.1", expected_ips=["10.0.0.1"],
                        token_env="TEST_BEARER_TOKEN", max_bytes=4096, timeout_seconds=3, deadline=20.0)

    def test_aws_environment_uses_only_explicit_session_credentials_and_inert_profiles(self):
        identity = {"region": "us-east-2", "profile": "context-only", "awsCredentialEnvironmentNames": {
            "accessKeyId": "SCHOLARCHAIN_TEST_ACCESS", "secretAccessKey": "SCHOLARCHAIN_TEST_SECRET", "sessionToken": "SCHOLARCHAIN_TEST_SESSION"}}
        values = {"PATH": "C:/synthetic/bin", "HOME": "C:/private/home", "USERPROFILE": "C:/private/user",
            "AWS_CONFIG_FILE": "C:/private/config", "AWS_SHARED_CREDENTIALS_FILE": "C:/private/credentials",
            "HTTPS_PROXY": "http://proxy.invalid", "AWS_ROLE_ARN": "arn:aws:iam::000000000000:role/ambient",
            "SCHOLARCHAIN_TEST_ACCESS": "synthetic-access", "SCHOLARCHAIN_TEST_SECRET": "synthetic-secret",
            "SCHOLARCHAIN_TEST_SESSION": "synthetic-session"}
        env = ops._approved_aws_environment({"identity": identity}, values)
        self.assertEqual(env["AWS_ACCESS_KEY_ID"], "synthetic-access")
        self.assertEqual(env["AWS_SECRET_ACCESS_KEY"], "synthetic-secret")
        self.assertEqual(env["AWS_SESSION_TOKEN"], "synthetic-session")
        for omitted in ("AWS_PROFILE", "HOME", "USERPROFILE", "HTTPS_PROXY", "AWS_ROLE_ARN"):
            self.assertNotIn(omitted, env)
        self.assertEqual(env["AWS_CONFIG_FILE"], ops.os.devnull)
        self.assertEqual(env["AWS_SHARED_CREDENTIALS_FILE"], ops.os.devnull)
        self.assertEqual(env["AWS_MAX_ATTEMPTS"], "1")
        values.pop("SCHOLARCHAIN_TEST_SECRET")
        with self.assertRaisesRegex(ops.GateError, "explicit_session_credential_missing"):
            ops._approved_aws_environment({"identity": identity}, values)

    def test_default_live_adapter_refuses_profile_only_identity_before_output_creation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); _request, req, approval, _digest, out = fixture(root)
            # The ordinary fixture deliberately has only a profile context and no explicit credential bindings.
            request = json.loads(req.read_text(encoding="utf-8"))
            digest = rewrite_gate(request, req, approval)
            with self.assertRaisesRegex(ops.GateError, "explicit_session_environment_names_required"):
                ops.open_session(req, approval, digest, out, source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            self.assertFalse(out.exists())

    def test_native_hadoop_and_spark_cli_contract_rejects_fake_shapes_and_bad_pins(self):
        mutations = (
            ("hadoop-unsupported-flag", lambda req, row: req["recipes"][row["hadoopSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]["Args"].append("--unimplemented")),
            ("hadoop-invalid-byte-count", lambda _req, row: row.__setitem__("hadoopConfigBytes", 1_048_577)),
            ("spark-unsupported-flag", lambda req, row: req["recipes"][row["sparkSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]["Args"].append("--unimplemented")),
            ("spark-unpinned-binding", lambda _req, row: row.__setitem__("sparkBindingSha256", "not-a-sha")),
        )
        for name, mutate in mutations:
            with self.subTest(case=name), tempfile.TemporaryDirectory() as td:
                root = Path(td); request, req, approval, _digest, output = fixture(root)
                add_repeated_batch_bindings(request); mutate(request, request["experiment"]["plan"]["jobRuns"][0]); digest = rewrite_gate(request, req, approval)
                made = []
                with self.assertRaises(ops.GateError):
                    ops.open_session(req, approval, digest, output, adapter_factory=lambda *a: made.append(a),
                        source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                self.assertEqual(made, [])
                self.assertFalse(output.exists())

    def test_source_reader_scrubs_git_overrides_and_checks_exact_checkout_root(self):
        root = Path(__file__).resolve().parents[2]
        outputs = [str(root), "a" * 40, "b" * 40, ""]
        calls = []
        def fake_run(argv, **kwargs):
            calls.append((argv, kwargs))
            return __import__("subprocess").CompletedProcess(argv, 0, outputs[len(calls) - 1], "")
        poison = {"GIT_DIR": "C:/synthetic-other/.git", "GIT_WORK_TREE": "C:/synthetic-other", "GIT_INDEX_FILE": "C:/synthetic-other/index",
            "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "core.worktree", "GIT_CONFIG_VALUE_0": "C:/synthetic-other"}
        with patch.dict(ops.os.environ, poison, clear=False), patch.object(ops.subprocess, "run", side_effect=fake_run):
            result = ops._default_source_reader(root)
        self.assertEqual(result, {"commit": "a" * 40, "tree": "b" * 40, "clean": True})
        self.assertEqual(len(calls), 4)
        for argv, kwargs in calls:
            self.assertEqual(Path(kwargs["cwd"]).resolve(), root)
            self.assertNotIn("GIT_DIR", kwargs["env"])
            self.assertNotIn("GIT_WORK_TREE", kwargs["env"])
            self.assertNotIn("GIT_INDEX_FILE", kwargs["env"])
            self.assertNotIn("GIT_CONFIG_COUNT", kwargs["env"])
            self.assertEqual(kwargs["env"]["GIT_CONFIG_NOSYSTEM"], "1")

    def test_wrong_git_toplevel_refuses_before_adapter_construction(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); request, req, approval, _digest, output = fixture(root); made = []
            fake = lambda argv, **kwargs: __import__("subprocess").CompletedProcess(argv, 0, "C:/synthetic-other", "")
            with patch.dict(ops.os.environ, {"GIT_DIR": "C:/synthetic-other/.git", "GIT_WORK_TREE": "C:/synthetic-other"}, clear=False), patch.object(ops.subprocess, "run", side_effect=fake):
                with self.assertRaisesRegex(ops.GateError, "git_source_root_mismatch"):
                    ops.open_session(req, approval, _digest, output, adapter_factory=lambda *a: made.append(a))
            self.assertEqual(made, [])
            self.assertFalse(output.exists())

    def test_three_unique_hadoop_spark_runs_bind_six_exact_submissions(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); request, req, approval, _digest, output = fixture(root)
            add_repeated_batch_bindings(request)
            digest = rewrite_gate(request, req, approval)
            session = ops.open_session(req, approval, digest, output, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            self.assertEqual(len({session._job_run(i)["runId"] for i in range(3)}), 3)
            self.assertEqual(session._job_run(0)["hadoopSubmitRecipeIndex"] + 1, session._job_run(0)["sparkSubmitRecipeIndex"])
            row = session._job_run(0)
            hadoop_step = request["recipes"][row["hadoopSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]
            self.assertEqual(hadoop_step["Jar"], "command-runner.jar")
            self.assertEqual(hadoop_step["Args"][:2], ["python3", "-c"])
            spark_args = request["recipes"][row["sparkSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]["Args"]
            self.assertEqual(spark_args[:2], ["python3", "-c"])
            self.assertEqual(spark_args[3], "--binding-json")
            self.assertEqual(len(spark_args), 5)
            self.assertEqual(len(session._submitted_steps), 0)
            bad = json.loads(json.dumps(request)); bad["experiment"]["plan"]["jobRuns"][1]["runId"] = bad["experiment"]["plan"]["jobRuns"][0]["runId"]
            digest = rewrite_gate(bad, req, approval)
            with self.assertRaises(ops.GateError):
                ops.open_session(req, approval, digest, output, adapter_factory=lambda *_: self.fail("adapter constructed"),
                    source_reader=lambda _root: bad["source"], wall_clock=lambda: 1795478400.0)

    def test_three_run_native_counter_and_spark_artifacts_are_correlated_end_to_end(self):
        for fault in (None, "source", "version"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as td:
                root = Path(td); request, req, approval, _digest, output = fixture(root)
                add_repeated_batch_bindings(request); digest = rewrite_gate(request, req, approval)
                adapter = FakeRepeatedBatchAdapter(request, output, ops.time.monotonic, fault=fault)
                session = ops.open_session(req, approval, digest, output, adapter_factory=lambda *_: adapter,
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                rows = request["experiment"]["plan"]["jobRuns"]
                observe_fixture_cluster(session, request)
                submitted = []
                for row in rows:
                    for recipe_index in (row["hadoopSubmitRecipeIndex"], row["sparkSubmitRecipeIndex"]):
                        result = session.aws("emr", "AddJobFlowSteps", request["recipes"][recipe_index]["parameters"], recipe_index=recipe_index)
                        submitted.append(result["StepIds"][0])
                describe_index = next(i for i, r in enumerate(request["recipes"]) if r["operation"] == "DescribeStep")
                for step_id in submitted:
                    session.aws("emr", "DescribeStep", {"clusterId": request["deployment"]["resources"]["emrClusterId"], "stepId": step_id}, recipe_index=describe_index)
                head_counter = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "HeadObject" and r["parameters"].get("key") == "$counterOutput"]
                get_counter = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "GetObject" and r["parameters"].get("key") == "$counterOutput"]
                head_manifest = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "HeadObject" and r["parameters"].get("key") == "$sparkNativeManifest"]
                get_manifest = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "GetObject" and r["parameters"].get("key") == "$sparkNativeManifest"]
                head_event = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "HeadObject" and r["parameters"].get("key") == "$sparkEventLog"]
                get_event = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "GetObject" and r["parameters"].get("key") == "$sparkEventLog"]
                head_derivation = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "HeadObject" and r["parameters"].get("key") == "$sparkDerivationReceipt"]
                get_derivation = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "GetObject" and r["parameters"].get("key") == "$sparkDerivationReceipt"]
                evidence_recipe_indices = {}
                for label, key in (("manifest", "$phase6EvidenceManifest"), ("graph_inventory", "$phase4GraphInventoryEvidence"), ("resolution", "$phase5ResolutionEvidence")):
                    heads = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "HeadObject" and r["parameters"].get("key") == key]
                    gets = [i for i, r in enumerate(request["recipes"]) if r["operation"] == "GetObject" and r["parameters"].get("key") == key]
                    evidence_recipe_indices[label] = list(zip(heads, gets))
                if fault is None:
                    with self.assertRaises(ops.GateError):
                        session.read_counter_report(step_id=submitted[0], head_recipe_index=head_counter[1], get_recipe_index=get_counter[1], job_run_index=1)
                for i in range(3):
                    if fault == "counter-source" and i == 1:
                        with self.assertRaises(ops.GateError): session.read_counter_report(step_id=submitted[i * 2], head_recipe_index=head_counter[i], get_recipe_index=get_counter[i], job_run_index=i)
                        break
                    if fault == "version" and i == 1:
                        with self.assertRaises(ops.GateError): session.read_counter_report(step_id=submitted[i * 2], head_recipe_index=head_counter[i], get_recipe_index=get_counter[i], job_run_index=i)
                        break
                    counter = session.read_counter_report(step_id=submitted[i * 2], head_recipe_index=head_counter[i], get_recipe_index=get_counter[i], job_run_index=i)
                    self.assertEqual(len(counter["jobs"]), 9)
                    if fault == "source" and i == 0:
                        with self.assertRaises(ops.GateError):
                            session.read_spark_event_log(step_id=submitted[i * 2 + 1], manifest_head_recipe_index=head_manifest[i], manifest_get_recipe_index=get_manifest[i],
                                event_head_recipe_index=head_event[i], event_get_recipe_index=get_event[i], job_run_index=i,
                                derivation_head_recipe_index=head_derivation[i], derivation_get_recipe_index=get_derivation[i],
                                phase4_evidence_recipe_indices={name: pair[i] for name, pair in evidence_recipe_indices.items()})
                        break
                    spark = session.read_spark_event_log(step_id=submitted[i * 2 + 1], manifest_head_recipe_index=head_manifest[i], manifest_get_recipe_index=get_manifest[i],
                        event_head_recipe_index=head_event[i], event_get_recipe_index=get_event[i], job_run_index=i,
                        derivation_head_recipe_index=head_derivation[i], derivation_get_recipe_index=get_derivation[i],
                        phase4_evidence_recipe_indices={name: pair[i] for name, pair in evidence_recipe_indices.items()})
                    self.assertEqual(spark["status"], "COMPLETE")
                    self.assertEqual(spark["measurements"]["shuffleReadBytes"]["value"], 22)

    def test_export_failure_after_close_keeps_primary_failure_receipt(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); request, req, approval, digest, output = fixture(root)
            request["actions"] = ["verify_identity", "export"]
            request["recipes"] = request["recipes"][:1]
            digest = rewrite_gate(request, req, approval)
            session = ops.open_session(req, approval, digest, output, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            (output / "export").mkdir()
            with self.assertRaises(OSError) as raised:
                session.export({"telemetry.json": {"status": "mock"}})
            close = session.close(raised.exception)
            self.assertEqual(close["finalization"], "FAILED")
            self.assertFalse(close["exportVerified"])
            failure = json.loads((output / "export-finalization-error.json").read_text())
            self.assertEqual(failure["primaryErrorType"], "FileExistsError")
            self.assertFalse(failure["exportVerified"])

    def test_hadoop_counter_projection_preserves_missing_as_unknown_and_binds_provenance(self):
        report = {"schema": "scholarchain.hadoop-counters.v1", "runId": "run-1", "jobId": "job-9", "stepId": "s-ABCD", "sourceRevision": "b" * 40,
                  "jobCounters": {"counterGroup": [{"name": "org.apache.hadoop.mapreduce.TaskCounter", "counter": [
                      {"name": "MAP_INPUT_RECORDS", "value": 17}, {"name": "REDUCE_SHUFFLE_BYTES", "value": 1234}]}]}}
        result = ops.normalize_hadoop_counters(report, run_id="run-1", job_id="job-9", step_id="s-ABCD", source_revision="b" * 40)
        self.assertEqual(result["measurements"]["MAP_INPUT_RECORDS"], {"value": 17, "status": "OBSERVED"})
        self.assertEqual(result["measurements"]["REDUCE_OUTPUT_RECORDS"]["value"], None)
        self.assertEqual(result["measurements"]["REDUCE_OUTPUT_RECORDS"]["status"], "UNKNOWN")
        report["stepId"] = "s-FOREIGN"
        with self.assertRaises(ops.GateError):
            ops.normalize_hadoop_counters(report, run_id="run-1", job_id="job-9", step_id="s-ABCD", source_revision="b" * 40)

    def test_existing_phase4_native_summary_is_accepted_only_when_all_nine_jobs_and_bindings_match(self):
        binding = {"sourceCommit": "b" * 40, "candidateSha256": "c" * 64, "inputManifestSha256": "d" * 64, "configSha256": "e" * 64, "executionId": "exec-1", "runId": "application-run"}
        report = {"schemaVersion": 1, "runId": "application-run", "snapshot": "snapshot-1", "status": "SUCCEEDED", "nativeBinding": binding,
                  "jobs": [{"name": name, "jobId": "job-" + str(idx), "status": "SUCCEEDED", "counters": {"phase4": {"INPUT_RECORDS": 12}}} for idx, name in enumerate(ops.PHASE4_JOB_NAMES)]}
        expected = {"sourceCommit": "b" * 40, "candidateSha256": "c" * 64, "inputManifestSha256": "d" * 64, "configSha256": "e" * 64, "executionId": "exec-1", "runId": "application-run"}
        for idx, _name in enumerate(ops.PHASE4_JOB_NAMES):
            projected = ops.normalize_hadoop_counters(report, run_id="application-run", job_id="job-" + str(idx), step_id="s-ABCD", source_revision="b" * 40, expected_native_binding=expected)
            self.assertEqual(projected["measurements"]["INPUT_RECORDS"]["value"], 12)
        report["jobs"][0]["counters"] = {"phase4": {}}
        projected = ops.normalize_hadoop_counters(report, run_id="application-run", job_id="job-0", step_id="s-ABCD", source_revision="b" * 40, expected_native_binding=expected)
        self.assertEqual(projected["measurements"]["INPUT_RECORDS"]["status"], "UNKNOWN")
        report["nativeBinding"]["sourceCommit"] = "f" * 40
        with self.assertRaises(ops.GateError):
            ops.normalize_hadoop_counters(report, run_id="application-run", job_id="job-0", step_id="s-ABCD", source_revision="b" * 40, expected_native_binding=expected)
        report["nativeBinding"]["sourceCommit"] = "b" * 40
        report["jobs"][0]["status"] = "FAILED"
        with self.assertRaises(ops.GateError):
            ops.normalize_hadoop_counters(report, run_id="application-run", job_id="job-0", step_id="s-ABCD", source_revision="b" * 40, expected_native_binding=expected)

    def test_spark_event_log_projection_tracks_shuffle_and_marks_truncation_unknown(self):
        events = [
            {"Event": "SparkListenerApplicationStart", "App ID": "application_1_0001", "Timestamp": 1000},
            {"Event": "SparkListenerTaskEnd", "Task End Reason": {"Reason": "Success"}, "Task Info": {"Failed": False},
             "Task Metrics": {"Shuffle Read Metrics": {"Remote Bytes Read": 20, "Local Bytes Read": 2, "Records Read": 5},
                              "Shuffle Write Metrics": {"Shuffle Bytes Written": 30, "Shuffle Records Written": 6}}},
            {"Event": "SparkListenerApplicationEnd", "Timestamp": 2000},
        ]
        data = b"\n".join(json.dumps(x).encode() for x in events) + b"\n"
        result = ops.normalize_spark_event_log(data, expected_application_id="application_1_0001", max_bytes=4096)
        self.assertEqual(result["status"], "COMPLETE")
        self.assertEqual(result["measurements"]["shuffleReadBytes"]["value"], 22)
        self.assertEqual(result["measurements"]["shuffleWriteRecords"]["value"], 6)
        truncated = ops.normalize_spark_event_log(b"\n".join(json.dumps(x).encode() for x in events[:-1]), expected_application_id="application_1_0001", max_bytes=4096)
        self.assertEqual(truncated["status"], "INCOMPLETE")
        self.assertEqual(truncated["measurements"]["shuffleReadBytes"]["status"], "UNKNOWN")
        with self.assertRaises(ops.GateError):
            ops.normalize_spark_event_log(data, expected_application_id="application_foreign", max_bytes=4096)

    def test_phase4_counter_read_is_version_pinned_ranged_and_checks_bindings(self):
        for fault in (None, "version", "counter-source"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temp:
                root = Path(temp); request, req, approval, _digest, out = fixture(root)
                add_repeated_batch_bindings(request, run_count=1)
                digest = rewrite_gate(request, req, approval)
                adapter = FakeRepeatedBatchAdapter(request, out, __import__("time").monotonic, fault=fault)
                session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *_a: adapter,
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                row = request["experiment"]["plan"]["jobRuns"][0]
                observe_fixture_cluster(session, request)
                step_id = session.aws("emr", "AddJobFlowSteps", request["recipes"][row["hadoopSubmitRecipeIndex"]]["parameters"],
                    recipe_index=row["hadoopSubmitRecipeIndex"])["StepIds"][0]
                describe_index = next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "DescribeStep")
                session.aws("emr", "DescribeStep", {"clusterId": request["deployment"]["resources"]["emrClusterId"], "stepId": step_id}, recipe_index=describe_index)
                head_idx = next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "HeadObject" and item["parameters"].get("key") == "$counterOutput")
                get_idx = next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "GetObject" and item["parameters"].get("key") == "$counterOutput")
                if fault in ("version", "counter-source"):
                    with self.assertRaises(ops.GateError):
                        session.read_counter_report(step_id=step_id, head_recipe_index=head_idx, get_recipe_index=get_idx, job_run_index=0)
                else:
                    result = session.read_counter_report(step_id=step_id, head_recipe_index=head_idx, get_recipe_index=get_idx, job_run_index=0)
                    self.assertEqual(len(result["jobs"]), 9)
                    self.assertTrue(any(call[1] == "GetObject" and call[2]["versionId"] for call in adapter.calls))

    def test_legacy_direct_s3_counter_route_is_rejected_after_host_route_migration(self):
        with tempfile.TemporaryDirectory() as temp:
            request, _request_path, _approval_path = Phase4StageSubmitOperationsContractTests._valid_host_ab_request(Path(temp), 1)
            row = request["experiment"]["plan"]["jobRuns"][0]
            resources = request["deployment"]["resources"]
            request_map = json.loads(resources[ops.PHASE6_HOST_REQUEST_MAP_KEY])
            authority = json.loads(request_map[row["runId"]])
            recipe = json.loads(json.dumps(request["recipes"][row["hadoopSubmitRecipeIndex"]]))
            recipe["parameters"]["steps"][0]["HadoopJarStep"] = {"Jar": resources["hadoopBundleUri"],
                "MainClass": "edu.uic.scholarchain.hadoop.Phase4Main", "Args": [row["hadoopConfigUri"], row["hadoopConfigSha256"], str(row["hadoopConfigBytes"])]}
            with self.assertRaises(ops.GateError):
                ops._validate_phase4_step(recipe, row, resources, require_stage_submit=True, authority=authority)

    def test_spark_native_manifest_and_event_log_read_are_exact_and_version_pinned(self):
        for fault in (None, "source", "config", "output-root", "event-version", "region"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temp:
                root = Path(temp); request, req, approval, _digest, out = fixture(root)
                add_spark_read_bindings(request)
                digest = rewrite_gate(request, req, approval)
                adapter = FakeRepeatedBatchAdapter(request, out, __import__("time").monotonic, fault=fault)
                session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *_a: adapter,
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                row = request["experiment"]["plan"]["jobRuns"][0]
                observe_fixture_cluster(session, request)
                hadoop_index, spark_index = row["hadoopSubmitRecipeIndex"], row["sparkSubmitRecipeIndex"]
                hadoop_step = session.aws("emr", "AddJobFlowSteps", request["recipes"][hadoop_index]["parameters"], recipe_index=hadoop_index)["StepIds"][0]
                session.aws("emr", "DescribeStep", {"clusterId": request["deployment"]["resources"]["emrClusterId"], "stepId": hadoop_step},
                    recipe_index=next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "DescribeStep"))
                spark_step = session.aws("emr", "AddJobFlowSteps", request["recipes"][spark_index]["parameters"], recipe_index=spark_index)["StepIds"][0]
                session.aws("emr", "DescribeStep", {"clusterId": request["deployment"]["resources"]["emrClusterId"], "stepId": spark_step},
                    recipe_index=next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "DescribeStep"))
                counter_head = next(i for i, recipe in enumerate(request["recipes"]) if recipe["operation"] == "HeadObject" and recipe["parameters"].get("key") == "$counterOutput")
                counter_get = next(i for i, recipe in enumerate(request["recipes"]) if recipe["operation"] == "GetObject" and recipe["parameters"].get("key") == "$counterOutput")
                if fault == "region":
                    with self.assertRaises(ops.GateError):
                        session.read_counter_report(step_id=hadoop_step, head_recipe_index=counter_head, get_recipe_index=counter_get, job_run_index=0)
                    if fault == "region": self.assertFalse(any(call[1] == "HeadObject" for call in adapter.calls))
                    continue
                session.read_counter_report(step_id=hadoop_step, head_recipe_index=counter_head, get_recipe_index=counter_get, job_run_index=0)
                indexes = {}
                for placeholder in ("$sparkNativeManifest", "$sparkEventLog", "$sparkDerivationReceipt",
                                    "$phase6EvidenceManifest", "$phase4GraphInventoryEvidence", "$phase5ResolutionEvidence"):
                    pair = [i for i, recipe in enumerate(request["recipes"]) if recipe["service"] == "s3" and recipe["parameters"].get("key") == placeholder]
                    indexes[placeholder] = {request["recipes"][i]["operation"]: i for i in pair}
                args = {"step_id": spark_step, "job_run_index": 0,
                    "manifest_head_recipe_index": indexes["$sparkNativeManifest"]["HeadObject"],
                    "manifest_get_recipe_index": indexes["$sparkNativeManifest"]["GetObject"],
                    "event_head_recipe_index": indexes["$sparkEventLog"]["HeadObject"],
                    "event_get_recipe_index": indexes["$sparkEventLog"]["GetObject"],
                    "derivation_head_recipe_index": indexes["$sparkDerivationReceipt"]["HeadObject"],
                    "derivation_get_recipe_index": indexes["$sparkDerivationReceipt"]["GetObject"],
                    "phase4_evidence_recipe_indices": {"manifest": (indexes["$phase6EvidenceManifest"]["HeadObject"], indexes["$phase6EvidenceManifest"]["GetObject"]),
                        "graph_inventory": (indexes["$phase4GraphInventoryEvidence"]["HeadObject"], indexes["$phase4GraphInventoryEvidence"]["GetObject"]),
                        "resolution": (indexes["$phase5ResolutionEvidence"]["HeadObject"], indexes["$phase5ResolutionEvidence"]["GetObject"])}}
                if fault in ("source", "config", "output-root", "event-version", "region"):
                    with self.assertRaises(ops.GateError): session.read_spark_event_log(**args)
                    if fault == "region": self.assertFalse(any(call[1] == "HeadObject" for call in adapter.calls))
                else:
                    result = session.read_spark_event_log(**args)
                    self.assertEqual(result["status"], "COMPLETE")
                    self.assertEqual(result["measurements"]["shuffleReadBytes"]["value"], 22)
                    self.assertEqual(result["eventLogVersionId"], "version-" + hashlib.sha256((row["eventLogPrefix"] + "/" + adapter.app_ids[row["runId"]]).encode()).hexdigest()[:8])

    def test_collect_logs_is_exact_bounded_and_redacts_event_messages(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            request["deployment"]["resources"].update({"approvedLogGroup": "/approved/group", "approvedLogStream": "stream-1"})
            request["actions"] = ["verify_identity", "collect_logs"]
            request["recipes"] = request["recipes"][:1] + [{"action": "collect_logs", "service": "logs", "operation": "GetLogEvents",
                "parameters": {"logGroupName": "/approved/group", "logStreamName": "stream-1", "startTime": 1795478400000,
                    "endTime": 1795478460000, "limit": 2, "startFromHead": True}, "maxCalls": 2, "maxPages": 2, "allowPageToken": True}]
            digest = rewrite_gate(request, req, approval)
            adapter = FakeLogsAdapter(request, out, __import__("time").monotonic, pages=2)
            session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *_a: adapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            collected = session.collect()
            events = collected["observations"]["collect_logs"]
            self.assertEqual(len(events), 2)
            self.assertTrue(all("offline-canary" not in str(event) for page in events for event in page.get("events", [])))
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            request["deployment"]["resources"].update({"approvedLogGroup": "/approved/group", "approvedLogStream": "stream-1"})
            request["actions"] = ["verify_identity", "collect_logs"]
            request["recipes"] = request["recipes"][:1] + [{"action": "collect_logs", "service": "logs", "operation": "GetLogEvents",
                "parameters": {"logGroupName": "/foreign/group", "logStreamName": "stream-1", "startTime": 1795478400000,
                    "endTime": 1795478460000, "limit": 2, "startFromHead": True}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False}]
            digest = rewrite_gate(request, req, approval); made = []
            with self.assertRaises(ops.GateError):
                ops.open_session(req, approval, digest, out, adapter_factory=lambda *a: made.append(a), source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            self.assertEqual(made, [])

    def test_s3_object_cli_always_pins_expected_owner(self):
        adapter = object.__new__(ops.RealAdapter)
        adapter.identity = {"account": "001531385091"}
        argv = adapter._custom_aws_argv("s3:GetObject", {"bucket": "approved-bucket", "key": "bound/key", "versionId": "version-1", "range": "bytes=0-10"})
        self.assertIn("--expected-bucket-owner", argv)
        self.assertIn("001531385091", argv)

    def test_cloudwatch_empty_or_missing_projection_is_unknown_not_zero(self):
        recipe = {"action": "collect_metrics", "service": "cloudwatch", "operation": "GetMetricData", "parameters": {"metricDataQueries": [{"Id": "m1"}]}}
        rows = ops._native_measurements(recipe, {"MetricDataResults": [{"Id": "m1", "StatusCode": "Complete", "Timestamps": [], "Values": []}]}, {"metricProjection": {"m1": "ecs_running_tasks"}}, "2026-11-24T01:00:00Z")
        self.assertEqual(rows[0]["status"], "UNKNOWN")
        self.assertIsNone(rows[0]["value"])

    def test_metric_pages_project_every_page_and_report_page_cap_as_incomplete(self):
        class Paged(FakeAdapter):
            def __init__(self, *args, cap=2): super().__init__(*args); self.page = 0; self.cap = cap
            def aws(self, service, operation, parameters):
                if (service, operation) == ("sts", "GetCallerIdentity"): return super().aws(service, operation, parameters)
                self.page += 1
                value = self.page
                result = {"MetricDataResults": [{"Id": "m1", "StatusCode": "Complete", "Timestamps": [f"2026-11-24T00:0{value}:00Z"], "Values": [value]}]}
                if self.page < self.cap: result["NextToken"] = f"page-{self.page+1}"
                return result
        def metric_request(root, page_cap):
            request, req, approval, _digest, out = fixture(root)
            request["actions"] = ["verify_identity", "collect_metrics"]
            request["recipes"] = request["recipes"][:1]
            request["experiment"] = {"metricProjection": {"m1": "ecs_running_tasks"}}
            recipe = {"action": "collect_metrics", "service": "cloudwatch", "operation": "GetMetricData",
                "parameters": {"startTime": "2026-11-24T00:00:00Z", "endTime": "2026-11-24T00:05:00Z", "scanBy": "TimestampAscending",
                    "metricDataQueries": [{"Id": "m1", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Average", "Metric": {"Namespace": "AWS/ECS", "MetricName": "RunningTaskCount", "Dimensions": [{"Name": "ServiceName", "Value": "alarm-test"}]}}}]},
                "maxCalls": page_cap, "maxPages": page_cap, "allowPageToken": True}
            request["recipes"].append(recipe); request["bounds"]["maxPages"] = page_cap
            digest = rewrite_gate(request, req, approval)
            return request, req, approval, digest, out
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, digest, out = metric_request(root, 2)
            session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *a: Paged(*a, cap=2), source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            collected = session.collect()
            self.assertEqual(collected["status"], "PARTIAL")
            self.assertEqual([x["value"] for x in collected["measurements"]], [1, 2])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, digest, out = metric_request(root, 2)
            # The mocked provider still has a second page, but the request only admits one.
            request["bounds"]["maxPages"] = 1
            request["recipes"][-1]["maxPages"] = 1; request["recipes"][-1]["maxCalls"] = 1
            digest = rewrite_gate(request, req, approval)
            session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *a: Paged(*a, cap=2), source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            collected = session.collect()
            self.assertEqual(collected["status"], "INCOMPLETE")
            self.assertEqual(len(collected["measurements"]), 1)

    def test_real_https_adapter_preserves_non_2xx_response_status(self):
        class Response:
            status = 503
            length = 2
            def read(self, _size): return b"{}"
        class Connection:
            def __init__(self, *_args, **_kwargs): pass
            def request(self, *_args, **_kwargs): pass
            def getresponse(self): return Response()
            def close(self): pass
        adapter = object.__new__(ops.RealAdapter)
        adapter.request = {"actions": ["verify_identity"], "http": {"origin": "https://example.invalid", "paths": ["/v1/query"], "tokenEnv": "TOKEN"}, "smoke": {"tokenEnv": "TOKEN"}, "bounds": {"timeoutSeconds": 1200, "maxBytes": 4096}, "runId": "run-1"}
        adapter.identity = {"region": "us-east-2", "profile": "test"}; adapter._allowed = {"https:query"}; adapter._deadline = 9999999999
        observed = {}
        integration = ops._load_integration()
        integration.SMOKE_SECONDS = 90
        integration.validate_origin = lambda _origin: None
        def fake_transport(method, url, headers, body, timeout):
            observed.update({"method": method, "url": url, "headers": dict(headers), "body": body, "timeout": timeout})
            return type("SyntheticHttpResult", (), {"status": 503, "body": b"{}"})()
        integration.supervised_transport = fake_transport
        adapter.integration = integration
        adapter.clock = __import__("time").monotonic
        with patch.dict("os.environ", {"TOKEN": "offline-canary"}):
            result = adapter.http("POST", "/v1/query", {}, idempotency_key="run-1:logical-1")
        self.assertEqual(observed["method"], "POST")
        self.assertEqual(observed["url"], "https://example.invalid/v1/query")
        self.assertEqual(observed["headers"]["Idempotency-Key"], "run-1:logical-1")
        self.assertEqual(observed["timeout"], 90)
        self.assertEqual(result["status"], 503)

    def test_query_transport_child_scrubs_inherited_ca_overrides(self):
        integration = ops._load_integration()
        observed = {}
        class Conn:
            def send_bytes(self, payload): observed["payload"] = payload
            def close(self): pass
        def fake_transport(_method, _url, _headers, _body, _timeout):
            observed["caVars"] = {name: __import__("os").environ.get(name) for name in ("SSL_CERT_FILE", "SSL_CERT_DIR", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE")}
            return integration.HttpResult(200, {}, b"ok")
        synthetic = {"SSL_CERT_FILE": "synthetic-ca-file", "SSL_CERT_DIR": "synthetic-ca-dir", "CURL_CA_BUNDLE": "synthetic-curl", "REQUESTS_CA_BUNDLE": "synthetic-requests"}
        with patch.dict("os.environ", synthetic), patch.object(integration.os, "name", "posix"), patch.object(integration.os, "setsid", create=True):
            integration._transport_worker(Conn(), fake_transport, ("GET", "https://example.invalid/x", {"Authorization": "Bearer synthetic-token"}, None, 2.0, "synthetic-token"))
        self.assertEqual(set(observed["caVars"].values()), {None})
        self.assertNotIn(b"synthetic-token", observed["payload"])

    def test_cli_export_reports_verified_success_exit_code(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            request["actions"] = ["verify_identity", "export"]
            request["recipes"] = request["recipes"][:1]
            request["evidence"]["requiredArtifacts"] = ["cost-inputs.json", "interruption.json"]
            digest = rewrite_gate(request, req, approval)
            session = ops.open_session(req, approval, digest, out, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            stdout = StringIO()
            with patch.object(ops, "open_session", return_value=session), redirect_stdout(stdout):
                code = ops.main(["export", "--mode", "live", "--request", str(req), "--approval", str(approval), "--approval-sha256", digest, "--output", str(out)])
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(stdout.getvalue())["status"], "EXPORTED_VERIFIED")
    def test_valid_gate_constructs_only_injected_adapter_and_collects(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, digest, out = fixture(root)
            made = []
            def factory(*args):
                made.append(True); return FakeAdapter(*args)
            session = ops.open_session(req, approval, digest, out, adapter_factory=factory,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            self.assertEqual(made, [True])
            result = session.collect()
            self.assertEqual(result["status"], "PARTIAL")
            self.assertEqual(result["observations"]["collect_alarms"][0]["MetricAlarms"][0]["StateValue"], "OK")
            exported = session.export({"telemetry.json": {"status": "offline-mock"}})
            self.assertTrue(exported["verified"])
            self.assertTrue((out / "export" / "manifest.json").is_file())

    def test_bad_approval_fails_before_adapter_construction(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, digest, out = fixture(root)
            calls = []
            with self.assertRaises(ops.GateError):
                ops.open_session(req, approval, "0" * 64, out, adapter_factory=lambda *a: calls.append(a),
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            self.assertEqual(calls, [])
            self.assertFalse(out.exists())

    def test_human_pretty_approval_is_accepted_when_exact_raw_sha_is_pinned(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            value = json.loads(approval.read_text())
            raw = (json.dumps(value, indent=2) + "\n").encode()
            approval.write_bytes(raw); digest = hashlib.sha256(raw).hexdigest()
            session = ops.open_session(req, approval, digest, out, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            self.assertEqual(session.executionDesignation, "OFFLINE_MOCKED_LIVE_PATH")

    def test_duplicate_approval_json_key_is_rejected_before_adapter_construction(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            raw = approval.read_bytes().replace(b'"decision":"APPROVE"', b'"decision":"REJECT","decision":"APPROVE"')
            approval.write_bytes(raw); digest = hashlib.sha256(raw).hexdigest(); made = []
            with self.assertRaises(ops.GateError):
                ops.open_session(req, approval, digest, out, adapter_factory=lambda *args: made.append(args),
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            self.assertEqual(made, [])
            self.assertFalse(out.exists())

    def test_sensitive_and_reparse_gate_paths_fail_before_file_open(self):
        with self.assertRaises(ops.GateError): ops._json_file(Path("C:/synthetic/.codex/history/session-store/approval.json"))
        with patch.object(ops, "_is_reparse", side_effect=lambda path: path.name == "synthetic-junction"):
            with patch.object(Path, "open", side_effect=AssertionError("path must be rejected before open")):
                with self.assertRaises(ops.GateError): ops._json_file(Path("C:/synthetic-junction/request.json"))

    def test_unknown_cost_ledger_fails_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            request["cost"]["ledgerSha256"] = None
            req.write_text(json.dumps(request))
            with self.assertRaises(ops.GateError):
                ops.open_session(req, approval, "0" * 64, out, adapter_factory=lambda *a: self.fail("constructed"),
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)

    def test_no_previous_revision_never_invents_rollback(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, digest, out = fixture(root)
            session = ops.open_session(req, approval, digest, out, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            result = session.rollback()
            self.assertEqual(result["status"], "ROLLBACK_UNAVAILABLE")
            self.assertTrue(result["resourcesPreserved"])

    def test_emr_step_id_must_come_from_same_approved_submission(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            cluster = "j-1234567890ABCDEF0"
            add_full_release_bindings(request, "arn:aws:ecs:us-east-2:001531385091:cluster/test")
            request["deployment"]["resources"]["emrCluster"] = cluster
            request["actions"] = ["verify_identity", "collect_deployment", "launch_emr", "collect_emr"]
            request["recipes"] += [
                {"action": "collect_emr", "service": "emr", "operation": "DescribeCluster", "parameters": {"clusterId": cluster}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
                {"action": "launch_emr", "service": "emr", "operation": "AddJobFlowSteps", "parameters": {"clusterId": cluster, "steps": [{"Name": "approved-run", "ActionOnFailure": "CANCEL_AND_WAIT", "HadoopJarStep": {"Jar": "command-runner.jar", "Args": ["spark-submit", "approved-job"]}}]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
                {"action": "collect_emr", "service": "emr", "operation": "DescribeStep", "parameters": {"clusterId": cluster}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            ]
            digest = rewrite_gate(request, req, approval)
            session = ops.open_session(req, approval, digest, out, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            session._deployment_result = {"status": "MOCK_VERIFIED"}
            cluster_recipe_index = next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "DescribeCluster")
            session.aws("emr", "DescribeCluster", {"clusterId": cluster}, recipe_index=cluster_recipe_index)
            add_recipe_index = next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "AddJobFlowSteps")
            describe_recipe_index = next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "DescribeStep")
            added = session.aws("emr", "AddJobFlowSteps", request["recipes"][add_recipe_index]["parameters"], recipe_index=add_recipe_index)
            self.assertEqual(added["StepIds"], ["s-ABCD"])
            observed = session.aws("emr", "DescribeStep", {"clusterId": cluster, "stepId": "s-ABCD"}, recipe_index=describe_recipe_index)
            self.assertEqual(observed["Step"]["Id"], "s-ABCD")

    def test_foreign_emr_step_id_is_refused_before_adapter_call(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            cluster = "j-1234567890ABCDEF0"
            add_full_release_bindings(request, "arn:aws:ecs:us-east-2:001531385091:cluster/test")
            request["deployment"]["resources"]["emrCluster"] = cluster
            request["actions"] = ["verify_identity", "collect_deployment", "launch_emr", "collect_emr"]
            request["recipes"] += [
                {"action": "launch_emr", "service": "emr", "operation": "AddJobFlowSteps", "parameters": {"clusterId": cluster, "steps": [{"Name": "approved-run", "ActionOnFailure": "CANCEL_AND_WAIT", "HadoopJarStep": {"Jar": "command-runner.jar", "Args": ["spark-submit", "approved-job"]}}]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
                {"action": "collect_emr", "service": "emr", "operation": "DescribeStep", "parameters": {"clusterId": cluster}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            ]
            digest = rewrite_gate(request, req, approval)
            session = ops.open_session(req, approval, digest, out, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            session._deployment_result = {"status": "MOCK_VERIFIED"}
            describe_recipe_index = next(i for i, item in enumerate(request["recipes"]) if item["operation"] == "DescribeStep")
            with self.assertRaises(ops.GateError):
                session.aws("emr", "DescribeStep", {"clusterId": cluster, "stepId": "s-FOREIGN"}, recipe_index=describe_recipe_index)

    def test_keyboard_interrupt_preserves_interruption_receipt(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, digest, out = fixture(root)
            session = ops.open_session(req, approval, digest, out, adapter_factory=FakeAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            def interrupt(): raise KeyboardInterrupt()
            session.verify_identity = interrupt
            err = StringIO()
            with patch.object(ops, "open_session", return_value=session), redirect_stderr(err):
                code = ops.main(["collect", "--mode", "live", "--request", str(req), "--approval", str(approval), "--approval-sha256", digest, "--output", str(out)])
            self.assertEqual(code, 130)
            receipt = json.loads((out / "interruption.json").read_text())
            self.assertEqual(receipt["status"], "INTERRUPTED")
            self.assertFalse(receipt["uncertainExternalOutcome"])
            self.assertEqual(session.executionDesignation, "OFFLINE_MOCKED_LIVE_PATH")

    def test_full_seven_role_native_release_bindings_verify_offline(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            add_full_release_bindings(request)
            physical_tables = {"RunLedger": "approved-run-ledger", "EntityLinkCache": "approved-link-cache", "QuerySession": "approved-query-session", "EvidenceBundle": "approved-evidence", "ArtifactRegistry": "approved-artifacts"}
            resources = request["deployment"]["resources"]
            for role in ops.ROLES:
                config = json.loads(resources["testConfig:" + role])
                config["scholarchain"]["production"]["physicalTables"] = physical_tables
                resources["testConfig:" + role] = json.dumps(config, sort_keys=True, separators=(",", ":"))
            hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in ops.ROLES}
            request["deployment"]["configSha256"] = hashlib.sha256(json.dumps(hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            digest = rewrite_gate(request, req, approval)
            session = ops.open_session(req, approval, digest, out, adapter_factory=FakeReleaseAdapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            result = session.verify_deployment()
            self.assertEqual(result["status"], "VERIFIED")
            self.assertEqual(set(result["roles"]), set(ops.ROLES))
            self.assertEqual(result["toolingSourceCommit"], request["source"]["commit"])
            self.assertNotEqual(result["applicationSourceRevision"], result["toolingSourceCommit"])
            self.assertEqual(session._metrics_role_configs["query"]["physicalTables"], physical_tables)

    def test_dynamodb_throttle_query_requires_observed_runtime_table_before_cloudwatch(self):
        for selected_table, should_query in (("approved-query-session", True), ("unapproved-same-account-table", False)):
            with self.subTest(selected_table=selected_table), tempfile.TemporaryDirectory() as temp:
                root = Path(temp); request, req, approval, _digest, out = fixture(root)
                add_full_release_bindings(request)
                physical_tables = {"RunLedger": "approved-run-ledger", "EntityLinkCache": "approved-link-cache", "QuerySession": "approved-query-session", "EvidenceBundle": "approved-evidence", "ArtifactRegistry": "approved-artifacts"}
                resources = request["deployment"]["resources"]
                resources["dynamodbMetricsTable"] = selected_table
                for role in ops.ROLES:
                    config = json.loads(resources["testConfig:" + role]); config["scholarchain"]["production"]["physicalTables"] = physical_tables
                    resources["testConfig:" + role] = json.dumps(config, sort_keys=True, separators=(",", ":"))
                hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in ops.ROLES}
                request["deployment"]["configSha256"] = hashlib.sha256(json.dumps(hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                request["actions"] = ["verify_identity", "collect_deployment", "collect_metrics"]
                request["experiment"] = {"metricProjection": {"readThrottle": "dynamodb_read_throttles"}}
                query = {"Id": "readThrottle", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Sum", "Metric": {"Namespace": "AWS/DynamoDB", "MetricName": "ReadThrottleEvents", "Dimensions": [{"Name": "TableName", "Value": selected_table}]}}}
                request["recipes"].append({"action": "collect_metrics", "service": "cloudwatch", "operation": "GetMetricData",
                    "parameters": {"startTime": "2026-11-24T00:00:00Z", "endTime": "2026-11-24T00:05:00Z", "metricDataQueries": [query], "scanBy": "TimestampAscending"},
                    "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
                digest = rewrite_gate(request, req, approval)
                adapter = RecordingReleaseAdapter(request, out, __import__("time").monotonic)
                session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *_a: adapter,
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                metric_index = len(request["recipes"]) - 1
                if should_query:
                    session.aws("cloudwatch", "GetMetricData", request["recipes"][metric_index]["parameters"], recipe_index=metric_index)
                    self.assertTrue(any(op == "GetMetricData" for _svc, op, _params in adapter.calls))
                else:
                    with self.assertRaises(ops.GateError):
                        session.aws("cloudwatch", "GetMetricData", request["recipes"][metric_index]["parameters"], recipe_index=metric_index)
                    self.assertFalse(any(op == "GetMetricData" for _svc, op, _params in adapter.calls))

    def test_wrong_native_image_and_application_revision_block_release(self):
        for fault in ("wrong-image", "wrong-revision", "wrong-run"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temp:
                root = Path(temp); request, req, approval, _digest, out = fixture(root)
                add_full_release_bindings(request)
                digest = rewrite_gate(request, req, approval)
                factory = lambda req_doc, output, clock: FakeReleaseAdapter(req_doc, output, clock, fault=fault)
                session = ops.open_session(req, approval, digest, out, adapter_factory=factory,
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                with self.assertRaises(ops.GateError): session.verify_deployment()
                self.assertIsNone(session._deployment_result)

    def test_phase15_c_semantic_ingestion_gate_requires_verified_worker_bindings_before_enqueue(self):
        faults = ("disabled", "missing-miniLm", "wrong-model-pin", "wrong-settings-pin", "wrong-source", "wrong-run", "wrong-queue")
        for fault in faults:
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temp:
                root = Path(temp); request, req, approval, _digest, out = fixture(root)
                add_full_release_bindings(request)
                bind_semantic_worker(request, enabled=fault != "disabled", mini_lm=fault != "missing-miniLm",
                    source_id="foreign-source" if fault == "wrong-source" else None)
                recipe = request["recipes"][-1]
                if fault == "wrong-model-pin": request["experiment"]["bindings"]["modelSha256"] = "0" * 64
                if fault == "wrong-settings-pin": request["experiment"]["bindings"]["embeddingSettingsSha256"] = "0" * 64
                if fault == "wrong-queue":
                    request["deployment"]["resources"]["foreignQueueUrl"] = "https://sqs.us-east-2.amazonaws.com/001531385091/foreign.fifo"
                    recipe["parameters"]["queueUrl"] = request["deployment"]["resources"]["foreignQueueUrl"]
                if fault == "wrong-run":
                    request["runId"] = "different-run"
                    recipe["parameters"]["messageGroupId"] = request["runId"]
                    recipe["parameters"]["messageDeduplicationId"] = request["runId"] + ":chunk-1"
                    recipe["parameters"]["messageBody"] = json.dumps({"runId": request["runId"], "sourceId": "phase15-source", "kind": "semantic-chunk-ingestion"}, sort_keys=True, separators=(",", ":"))
                digest = rewrite_gate(request, req, approval)
                adapter = RecordingReleaseAdapter(request, out, __import__("time").monotonic)
                session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *_a: adapter,
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                session.verify_identity()
                with self.assertRaises(ops.GateError):
                    session.aws("sqs", "SendMessage", recipe["parameters"], recipe_index=len(request["recipes"]) - 1)
                self.assertFalse(any(service == "sqs" and operation == "SendMessage" for service, operation, _ in adapter.calls))

    def test_phase15_c_semantic_ingestion_gate_accepts_only_verified_cache_and_pins(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            add_full_release_bindings(request); bind_semantic_worker(request)
            digest = rewrite_gate(request, req, approval)
            adapter = RecordingReleaseAdapter(request, out, __import__("time").monotonic)
            session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *_a: adapter,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            session.verify_identity(); session.verify_deployment()
            capability = session.require_semantic_chunk_ingestion(ops.ACCEPTED_EMBEDDING_MODEL_SHA256, ops.ACCEPTED_EMBEDDING_SETTINGS_SHA256)
            self.assertEqual(capability["status"], "CAPABILITY_VERIFIED")
            recipe = request["recipes"][-1]
            session.aws("sqs", "SendMessage", recipe["parameters"], recipe_index=len(request["recipes"]) - 1)
            self.assertTrue(any(service == "sqs" and operation == "SendMessage" for service, operation, _ in adapter.calls))

    def test_phase15_f_redrive_gate_requires_worker_queue_and_native_three_receive_policy(self):
        attrs = ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]
        for fault in (None, "foreign-dlq", "receive-count", "dlq-chain", "worker-queue", "worker-source", "visibility-zero", "visibility-missing", "visibility-string"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temp:
                root = Path(temp); request, req, approval, _digest, out = fixture(root)
                add_full_release_bindings(request); bind_semantic_worker(request, source_id="foreign-source" if fault == "worker-source" else None)
                resources = request["deployment"]["resources"]
                resources["failureQueueUrl"] = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-failure.fifo"
                resources["failureDlqQueueUrl"] = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-dlq.fifo"
                resources["failureIsolationRunId"] = request["runId"]
                if fault == "worker-queue": resources["failureQueueUrl"] = "https://sqs.us-east-2.amazonaws.com/001531385091/other.fifo"
                worker = json.loads(resources["testConfig:worker"])
                worker_runtime = worker["scholarchain"]["production"]["runtime"]
                worker_runtime["queue"]["queueUrl"] = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-failure.fifo"
                worker_runtime["queue"]["queueName"] = "phase15-failure.fifo"
                if fault == "visibility-zero": worker_runtime["queue"]["visibilityTimeoutSeconds"] = 0
                if fault == "visibility-missing": worker_runtime["queue"].pop("visibilityTimeoutSeconds")
                if fault == "visibility-string": worker_runtime["queue"]["visibilityTimeoutSeconds"] = "180"
                resources["testConfig:worker"] = json.dumps(worker, sort_keys=True, separators=(",", ":"))
                config_hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in ops.ROLES}
                request["deployment"]["configSha256"] = hashlib.sha256(json.dumps(config_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                request["experiment"] = {"schema": "scholarchain.phase15-live-experiment.v1", "experimentId": "phase15-F"}
                request["actions"] = ["verify_identity", "collect_deployment", "read_dlq", "enqueue_fifo"]
                request["recipes"] = [r for r in request["recipes"] if r["operation"] != "SendMessage"]
                for url in (resources["failureQueueUrl"], resources["failureDlqQueueUrl"]):
                    request["recipes"].append({"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes",
                        "parameters": {"queueUrl": url, "attributeNames": attrs}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
                send_url = resources["failureQueueUrl"]
                body = json.dumps({"runId": request["runId"], "sourceId": "phase15-source", "isolationId": request["runId"], "kind": "poison"}, sort_keys=True, separators=(",", ":"))
                request["recipes"].append({"action": "enqueue_fifo", "service": "sqs", "operation": "SendMessage",
                    "parameters": {"queueUrl": send_url, "messageBody": body, "messageGroupId": request["runId"], "messageDeduplicationId": request["runId"] + ":poison"},
                    "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
                request["recipes"].append({"action": "read_dlq", "service": "sqs", "operation": "ReceiveMessage",
                    "parameters": {"queueUrl": resources["failureDlqQueueUrl"], "maxNumberOfMessages": 1, "visibilityTimeout": 0, "waitTimeSeconds": 0},
                    "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
                digest = rewrite_gate(request, req, approval)
                adapter = RecordingQueueAdapter(request, out, __import__("time").monotonic, wrong=fault if fault in ("foreign-dlq", "receive-count", "dlq-chain") else None)
                session = ops.open_session(req, approval, digest, out, adapter_factory=lambda *_a: adapter,
                    source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
                session.verify_identity()
                send_index = next(i for i, row in enumerate(request["recipes"]) if row["operation"] == "SendMessage")
                receive_index = next(i for i, row in enumerate(request["recipes"]) if row["operation"] == "ReceiveMessage")
                if fault is None:
                    proof = session.require_isolated_queue_redrive()
                    self.assertEqual(proof["status"], "VERIFIED")
                    self.assertEqual(proof["maxReceiveCount"], 3)
                    self.assertEqual(proof["workerQueueVisibilitySeconds"], 180)
                    self.assertTrue(proof["sourceCountsAreApproximate"])
                    session.aws("sqs", "SendMessage", request["recipes"][send_index]["parameters"], recipe_index=send_index)
                    self.assertTrue(any(op == "SendMessage" for _svc, op, _params in adapter.calls))
                    session.aws("sqs", "ReceiveMessage", request["recipes"][receive_index]["parameters"], recipe_index=receive_index)
                    self.assertTrue(any(op == "ReceiveMessage" for _svc, op, _params in adapter.calls))
                    before = len(adapter.calls)
                    with self.assertRaises(ops.GateError):
                        session.aws("sqs", "ReceiveMessage", dict(request["recipes"][receive_index]["parameters"], queueUrl=resources["failureQueueUrl"]), recipe_index=receive_index)
                    self.assertEqual(len(adapter.calls), before)
                else:
                    with self.assertRaises(ops.GateError):
                        session.aws("sqs", "SendMessage", request["recipes"][send_index]["parameters"], recipe_index=send_index)
                    self.assertFalse(any(op == "SendMessage" for _svc, op, _params in adapter.calls))

    def test_real_adapter_capture_publishes_only_redacted_payload_and_hashes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); output = root / "evidence"; output.mkdir()
            request = {"identity": {"region": "us-east-2", "profile": "approved-profile"}}
            adapter = ops.RealAdapter(request, output, __import__("time").monotonic, aws_environment={})
            capture = root / "capture" / "call-01"; capture.mkdir(parents=True)
            canary = b'{"Events":[{"message":"Bearer CANARY_SECRET_VALUE"}],"taskDefinition":{"containerDefinitions":[{"environment":[{"name":"SCHOLARCHAIN_API_TOKEN","value":"opaque-native-credential-canary"},{"name":"MODEL_ID","value":"public-model-name"}]}]}}\n'
            (capture / "stdout.stdout").write_bytes(canary)
            (capture / "stderr.stderr").write_bytes(b"CANARY_SECRET_VALUE in stderr")
            result = {"Events": [{"message": "Bearer CANARY_SECRET_VALUE"}], "taskDefinition": {"containerDefinitions": [{"environment": [
                {"name": "SCHOLARCHAIN_API_TOKEN", "value": "opaque-native-credential-canary"}, {"name": "MODEL_ID", "value": "public-model-name"}]}]},
                "_evidence": {"stdout": str(capture / "stdout.stdout"), "sha256": hashlib.sha256(canary).hexdigest()}}
            safe = adapter._publish_capture(str(root), "logs:GetLogEvents", result, None)
            self.assertEqual(safe["_evidence"]["originalSha256"], hashlib.sha256(canary).hexdigest())
            published = b"".join(path.read_bytes() for path in output.rglob("*" ) if path.is_file())
            self.assertNotIn(b"CANARY_SECRET_VALUE", published)
            self.assertNotIn(b"opaque-native-credential-canary", published)
            self.assertIn(b"public-model-name", published)
            self.assertIn(b"originalStderrSha256", published)

    def test_real_adapter_session_uses_native_log_cursor_without_publishing_it(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            request["deployment"]["resources"].update({"approvedLogGroup": "/approved/group", "approvedLogStream": "stream-1"})
            request["actions"] = ["verify_identity", "collect_logs"]
            request["recipes"] = request["recipes"][:1] + [{"action": "collect_logs", "service": "logs", "operation": "GetLogEvents",
                "parameters": {"logGroupName": "/approved/group", "logStreamName": "stream-1", "startTime": 1795478400000,
                    "endTime": 1795478460000, "limit": 2, "startFromHead": True}, "maxCalls": 3, "maxPages": 3, "allowPageToken": True}]
            digest = rewrite_gate(request, req, approval)
            calls = []
            def factory(req_doc, output, clock):
                adapter = ops.RealAdapter(req_doc, output, clock, aws_environment={})
                def mocked_read(key, parameters, runner):
                    calls.append((key, dict(parameters)))
                    if key == "sts:GetCallerIdentity":
                        value = {"Account": "001531385091", "Arn": "arn:aws:sts::001531385091:assumed-role/test/session"}
                    else:
                        if parameters.get("nextToken") is not None:
                            self.assertEqual(parameters.get("nextToken"), "opaque-native-cursor-canary")
                            value = {"events": [{"timestamp": 1795478401000, "message": "page two"}], "nextForwardToken": "opaque-native-cursor-canary"}
                        else:
                            value = {"events": [{"timestamp": 1795478400000, "message": "page one"}], "nextForwardToken": "opaque-native-cursor-canary"}
                    runner.root.mkdir(parents=True, exist_ok=True)
                    (runner.root / "mock.stdout").write_text(json.dumps(value), encoding="utf-8")
                    (runner.root / "mock.stderr").write_text("", encoding="utf-8")
                    return value
                adapter._aws_read = mocked_read
                return adapter
            session = ops.open_session(req, approval, digest, out, adapter_factory=factory,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            session.verify_identity()
            collected = session.collect()
            self.assertEqual(len(calls), 3)  # identity plus both pages
            self.assertEqual(calls[2][1]["nextToken"], "opaque-native-cursor-canary")
            self.assertEqual(len(collected["observations"]["collect_logs"]), 2)
            self.assertTrue(all("opaque-native-cursor-canary" not in path.read_text(encoding="utf-8", errors="ignore")
                                for path in out.rglob("*.*") if path.is_file()))
            self.assertNotIn("opaque-native-cursor-canary", json.dumps(collected))
            session.close()
            self.assertFalse(session._response_controls)

    def test_real_adapter_session_publishes_dlq_body_hash_without_body_or_receipt(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); request, req, approval, _digest, out = fixture(root)
            request["deployment"]["resources"]["dlqQueueUrl"] = "https://sqs.us-east-2.amazonaws.com/001531385091/test-dlq"
            request["actions"] = ["verify_identity", "read_dlq"]
            request["recipes"] = request["recipes"][:1] + [{"action": "read_dlq", "service": "sqs", "operation": "ReceiveMessage",
                "parameters": {"queueUrl": request["deployment"]["resources"]["dlqQueueUrl"], "maxNumberOfMessages": 1,
                    "visibilityTimeout": 0, "waitTimeSeconds": 0}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False}]
            digest = rewrite_gate(request, req, approval)
            poison = "synthetic-poison-body-never-publish"
            receipt = "synthetic-receipt-handle-never-publish"
            def factory(req_doc, output, clock):
                adapter = ops.RealAdapter(req_doc, output, clock, aws_environment={})
                def mocked_read(key, parameters, runner):
                    if key == "sts:GetCallerIdentity":
                        value = {"Account": "001531385091", "Arn": "arn:aws:sts::001531385091:assumed-role/test/session"}
                    else:
                        value = {"Messages": [{"MessageId": "m-1", "ReceiptHandle": receipt, "Body": poison}]}
                    runner.root.mkdir(parents=True, exist_ok=True)
                    (runner.root / "mock.stdout").write_text(json.dumps(value), encoding="utf-8")
                    (runner.root / "mock.stderr").write_text("", encoding="utf-8")
                    return value
                adapter._aws_read = mocked_read
                return adapter
            session = ops.open_session(req, approval, digest, out, adapter_factory=factory,
                source_reader=lambda _root: request["source"], wall_clock=lambda: 1795478400.0)
            session.verify_identity()
            collected = session.collect()
            response = collected["observations"]["read_dlq"][0]
            self.assertEqual(response["messageBodySha256"], [hashlib.sha256(poison.encode()).hexdigest()])
            rendered = json.dumps(collected) + "\n" + "\n".join(path.read_text(encoding="utf-8", errors="ignore") for path in out.rglob("*") if path.is_file())
            self.assertNotIn(poison, rendered)
            self.assertNotIn(receipt, rendered)
            session.close()




class S3VersionListingRecipeTests(unittest.TestCase):
    def test_list_versions_uses_closed_bounded_cli_recipe(self):
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        adapter.identity = {"account": "001531385091", "region": "us-east-2"}
        argv = adapter._custom_aws_argv("s3:ListObjectVersions", {
            "bucket": "bounded-evidence-bucket", "prefix": "approved/run/",
            "maxKeys": 25})
        self.assertIn("list-object-versions", argv)
        self.assertIn("--expected-bucket-owner", argv)
        self.assertIn("--prefix", argv); self.assertIn("approved/run/", argv)
        self.assertIn("--max-keys", argv); self.assertIn("25", argv)
        

    def test_list_versions_rejects_unbounded_page_size(self):
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        adapter.identity = {"account": "001531385091", "region": "us-east-2"}
        with self.assertRaisesRegex(ops.GateError, "s3_version_listing_page_bound"):
            adapter._custom_aws_argv("s3:ListObjectVersions", {
                "bucket": "bounded-evidence-bucket", "prefix": "approved/run/",
                "maxKeys": 1001})


    def test_list_versions_page_cursor_binds_both_markers(self):
        import base64
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        adapter.identity = {"account": "001531385091", "region": "us-east-2"}
        raw = json.dumps({"keyMarker": "approved/run/object", "versionIdMarker": "version-2"}, separators=(",", ":")).encode()
        token = base64.urlsafe_b64encode(raw).decode().rstrip("=")
        argv = adapter._custom_aws_argv("s3:ListObjectVersions", {
            "bucket": "bounded-evidence-bucket", "prefix": "approved/run/",
            "maxKeys": 25, "nextToken": token})
        self.assertEqual(argv[argv.index("--key-marker") + 1], "approved/run/object")
        self.assertEqual(argv[argv.index("--version-id-marker") + 1], "version-2")

    def test_list_versions_rejects_unissued_shape_cursor(self):
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        adapter.identity = {"account": "001531385091", "region": "us-east-2"}
        with self.assertRaisesRegex(ops.GateError, "s3_version_listing_cursor_invalid"):
            adapter._custom_aws_argv("s3:ListObjectVersions", {
                "bucket": "bounded-evidence-bucket", "prefix": "approved/run/",
                "maxKeys": 25, "nextToken": "not-a-marker-pair"})

    def test_list_versions_capture_keeps_marker_pair_transient_and_redacts_it(self):
        import base64, tempfile
        from pathlib import Path
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        adapter.output = Path(tempfile.mkdtemp())
        adapter._sequence_lock = __import__("threading").Lock(); adapter._sequence = 0
        temp = Path(tempfile.mkdtemp()); capture = temp / "capture" / "one"
        capture.mkdir(parents=True); (capture / "result.stdout").write_text("{}"); (capture / "result.stderr").write_text("")
        result = {"Versions": [{"Key": "approved/run/a", "VersionId": "v1"}],
                  "IsTruncated": True, "NextKeyMarker": "approved/run/a", "NextVersionIdMarker": "v2"}
        published = adapter._publish_capture(str(temp), "s3:ListObjectVersions", result, None)
        self.assertNotIn("NextKeyMarker", published); self.assertNotIn("NextVersionIdMarker", published)
        token = published.native_control["pageToken"]
        markers = json.loads(base64.urlsafe_b64decode(token + "="*((4-len(token)%4)%4)))
        self.assertEqual(markers, {"keyMarker": "approved/run/a", "versionIdMarker": "v2"})

    def test_list_versions_response_is_prefix_and_row_bounded(self):
        session = ops.Session.__new__(ops.Session)
        good = {"Versions": [{"Key": "approved/run/a", "VersionId": "v1"}]}
        session._validate_response_scope("s3:ListObjectVersions", {"prefix":"approved/run/", "maxKeys":1}, good)
        with self.assertRaisesRegex(ops.GateError, "s3_version_listing_response_scope_or_bound_mismatch"):
            session._validate_response_scope("s3:ListObjectVersions", {"prefix":"approved/run/", "maxKeys":1},
                {"Versions":[{"Key":"outside/a","VersionId":"v1"}]})
        with self.assertRaisesRegex(ops.GateError, "s3_version_listing_response_scope_or_bound_mismatch"):
            session._validate_response_scope("s3:ListObjectVersions", {"prefix":"approved/run/", "maxKeys":1},
                {"Versions":[{"Key":"approved/run/a","VersionId":"v1"},{"Key":"approved/run/b","VersionId":"v2"}]})

    def test_list_versions_capture_cursor_is_session_issued_before_next_page(self):
        import base64, tempfile, threading
        from pathlib import Path
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        adapter.output = Path(tempfile.mkdtemp()); adapter._sequence_lock = threading.Lock(); adapter._sequence = 0
        temp = Path(tempfile.mkdtemp()); capture = temp / "capture" / "one"
        capture.mkdir(parents=True); (capture / "result.stdout").write_text("{}"); (capture / "result.stderr").write_text("")
        response = adapter._publish_capture(str(temp), "s3:ListObjectVersions", {
            "Versions": [], "IsTruncated": True, "NextKeyMarker": "approved/run/k", "NextVersionIdMarker": "v2"}, None)
        base = {"bucket":"bounded-evidence-bucket", "prefix":"approved/run/", "maxKeys":25}
        session = ops.Session.__new__(ops.Session)
        session.request = {"bounds":{"maxPages":4}, "recipes":[{"service":"s3", "operation":"ListObjectVersions", "parameters":base, "allowPageToken":True, "maxCalls":4, "maxPages":4}]}
        response=dict(response); token=adapter._publish_capture(str(temp), "s3:ListObjectVersions", {"Versions": [], "IsTruncated": True, "NextKeyMarker": "approved/run/k", "NextVersionIdMarker": "v2"}, None).native_control["pageToken"]; recipe_key="0:s3:ListObjectVersions"
        session._response_controls={id(response):{"pageToken":token,"pageOutputKey":"NextToken","pageInputKey":"nextToken","requestParameters":base}}
        session.recipe_pages={}; session.pages=0
        session.issued_tokens={recipe_key:{token}}; session.recipe_pages={}; session.pages=0
        page=session.next_page_parameters(response,0)
        self.assertEqual(page,dict(base,nextToken=token))
        decoded=json.loads(base64.urlsafe_b64decode(page["nextToken"]+"="*((4-len(page["nextToken"])%4)%4)))
        self.assertEqual(decoded,{"keyMarker":"approved/run/k","versionIdMarker":"v2"})

class Phase15ABHostAdmissionTests(unittest.TestCase):
    def test_ab_admission_selector_is_closed_and_exact(self):
        base = {"experiment": {"experimentId": "phase15-A"}, "actions": ["verify_identity", "launch_emr", "collect_emr", "collect_metrics", "export"]}
        self.assertTrue(ops._is_phase15_ab_host_request(base))
        for bad in (
            {**base, "experiment": {"experimentId": "phase15-C"}},
            {**base, "actions": base["actions"] + ["http_workload"]},
            {**base, "actions": ["verify_identity", "launch_emr", "collect_emr", "collect_metrics"]},
            {**base, "experiment": None},
        ):
            self.assertFalse(ops._is_phase15_ab_host_request(bad))

    def test_ab_admission_calls_canonical_validator_and_rejects_bad_matrix(self):
        from experiments.phase15 import live_runner
        base = {"experiment": {"experimentId": "phase15-B"}, "actions": ["verify_identity", "launch_emr", "collect_emr", "collect_metrics", "export"]}
        with patch.object(live_runner, "validate_experiment", return_value={"experimentId": "phase15-B"}) as validate:
            ops._validate_phase15_ab_host_request(base)
            validate.assert_called_once_with(base["experiment"], base)
        invalid = {**base, "experiment": {"experimentId": "phase15-D"}}
        with self.assertRaisesRegex(ops.GateError, "phase15_ab_host_action_scope_invalid"):
            ops._validate_phase15_ab_host_request(invalid)
        with patch.object(live_runner, "validate_experiment", side_effect=ValueError("private detail")):
            with self.assertRaisesRegex(ops.GateError, "phase15_ab_host_experiment_invalid"):
                ops._validate_phase15_ab_host_request(base)

    def test_native_windows_runner_keeps_credentials_out_of_child_argv(self):
        import json, tempfile
        from pathlib import Path
        captured = {}
        def fake_native(command, stdout_path, stderr_path, deadline, byte_limit):
            # Mirror the real helper boundary: declarations are parsed in-process before Popen.
            argv = list(command); self.assertEqual(argv[:2], ["env", "-i"]); argv = argv[2:]
            env = {}
            while argv and "=" in argv[0] and not argv[0].startswith("="):
                key, value = argv.pop(0).split("=", 1); env[key] = value
            captured.update({"argv": argv, "env": env, "deadline": deadline, "byte_limit": byte_limit})
            Path(stdout_path).write_text("{}", encoding="utf-8"); Path(stderr_path).write_bytes(b"")
            return 0
        with tempfile.TemporaryDirectory() as temp:
            env = {"AWS_ACCESS_KEY_ID":"FAKE_ACCESS", "AWS_SECRET_ACCESS_KEY":"FAKE_SECRET",
                   "AWS_SESSION_TOKEN":"FAKE_TOKEN", "AWS_REGION":"us-east-2", "AWS_MAX_ATTEMPTS":"1"}
            runner = ops._NativeWindowsAwsRunner(Path(temp)/"capture", fake_native, env, lambda: 10.0, 1024)
            result = runner(argv=["aws", "sts", "get-caller-identity", "--output", "json"], deadline=20.0)
            self.assertEqual(result["_evidence"]["sha256"], hashlib.sha256(b"{}").hexdigest())
            self.assertEqual(captured["argv"][0], "aws")
            self.assertNotIn("FAKE_ACCESS", captured["argv"]); self.assertNotIn("FAKE_SECRET", captured["argv"]); self.assertNotIn("FAKE_TOKEN", captured["argv"])
            self.assertEqual(captured["env"]["AWS_SESSION_TOKEN"], "FAKE_TOKEN")
            self.assertEqual(captured["env"]["AWS_PROFILE"], "")
            self.assertEqual(captured["byte_limit"], 1024)

    def test_native_windows_helper_hash_mismatch_fails_closed(self):
        from pathlib import Path
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        helper_path = Path(ops.__file__).resolve().parents[1] / "phase12" / "bounded-command.py"
        original = Path.read_bytes
        def altered(path):
            raw = original(path)
            return raw + b"tampered" if path == helper_path else raw
        with patch.object(Path, "read_bytes", altered):
            with self.assertRaisesRegex(ops.GateError, "native_windows_helper_hash_mismatch"):
                adapter._native_windows_helper()

    def test_real_adapter_selects_inprocess_windows_ab_runner_with_memory_credentials(self):
        import json, tempfile, threading
        from pathlib import Path
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        with tempfile.TemporaryDirectory() as temp:
            adapter.request = {"bounds": {"maxBytes": 4096}}
            adapter.output = Path(temp) / "evidence"; adapter.output.mkdir()
            adapter.clock = lambda: 10.0
            adapter.identity = {"region": "us-east-2"}
            adapter.aws_env = {"AWS_ACCESS_KEY_ID":"FAKE_ACCESS", "AWS_SECRET_ACCESS_KEY":"FAKE_SECRET",
                "AWS_SESSION_TOKEN":"FAKE_TOKEN", "AWS_REGION":"us-east-2"}
            adapter._phase15_ab_host = True
            adapter._allowed = {"sts:GetCallerIdentity"}
            adapter._sequence_lock = threading.Lock(); adapter._sequence = 0
            class Integration:
                @staticmethod
                def BoundedCollectionRunner(*_args, **_kwargs):
                    raise AssertionError("POSIX helper selected on Windows")
            adapter.integration = Integration()
            captured = {}
            def fake_native(command, stdout_path, stderr_path, _deadline, _bound):
                argv = list(command); self.assertEqual(argv[:2], ["env", "-i"]); argv = argv[2:]
                child_env = {}
                while argv and "=" in argv[0] and not argv[0].startswith("="):
                    key, value = argv.pop(0).split("=", 1); child_env[key] = value
                captured.update({"argv": argv, "env": child_env})
                Path(stdout_path).write_text('{"Account":"001531385091"}', encoding="utf-8")
                Path(stderr_path).write_bytes(b"")
                return 0
            adapter._native_windows_helper = lambda: fake_native
            adapter._aws_read = lambda _key, _parameters, runner: runner(
                argv=["aws", "sts", "get-caller-identity", "--output", "json"], deadline=20.0)
            result = adapter.aws("sts", "GetCallerIdentity", {})
            self.assertEqual(result["Account"], "001531385091")
            self.assertEqual(captured["argv"][0], "aws")
            self.assertNotIn("FAKE_ACCESS", captured["argv"]); self.assertNotIn("FAKE_SECRET", captured["argv"]); self.assertNotIn("FAKE_TOKEN", captured["argv"])
            self.assertEqual(captured["env"]["AWS_SESSION_TOKEN"], "FAKE_TOKEN")
            self.assertEqual(captured["env"]["AWS_PROFILE"], "")

    @unittest.skipUnless(__import__("os").name == "nt", "native bounded runner is Windows-only")
    def test_actual_native_windows_helper_runs_harmless_python_without_credential_argv(self):
        import os, tempfile, time
        from pathlib import Path
        adapter = ops.RealAdapter.__new__(ops.RealAdapter)
        native_windows_run = adapter._native_windows_helper()
        with tempfile.TemporaryDirectory() as temp:
            out, err = Path(temp)/"probe.stdout", Path(temp)/"probe.stderr"
            code = "import json,os,sys; print(json.dumps({'argv':sys.argv,'session':os.environ.get('AWS_SESSION_TOKEN'),'profile':os.environ.get('AWS_PROFILE')}))"
            cmd = ["env", "-i", "AWS_PROFILE=", "AWS_ACCESS_KEY_ID=FAKE_ACCESS", "AWS_SECRET_ACCESS_KEY=FAKE_SECRET",
                   "AWS_SESSION_TOKEN=FAKE_TOKEN", "AWS_REGION=us-east-2", "python.exe", "-c", code]
            with patch.dict(os.environ, {"AWS_PROFILE": "PARENT_PROFILE_FOR_TEST"}):
                rc = native_windows_run(cmd, out, err, time.monotonic()+10.0, 4096)
            self.assertEqual(rc, 0, err.read_text(errors="replace") if err.exists() else "native helper failed before child capture")
            result = json.loads(out.read_text(encoding="utf-8"))
            self.assertNotIn("FAKE_ACCESS", result["argv"]); self.assertNotIn("FAKE_SECRET", result["argv"]); self.assertNotIn("FAKE_TOKEN", result["argv"])
            self.assertEqual(result["session"], "FAKE_TOKEN")
            self.assertEqual(result["profile"], "")
            self.assertEqual(os.name, "nt")





def _mutate_raw_request(request,resources,row,section,key,value):
    request_map=json.loads(resources["phase4ExecutionRequestsJson"])
    doc=json.loads(request_map[row["runId"]])
    if section == "$top": doc[key]=value
    else: doc[section][key]=value
    raw=json.dumps(doc,sort_keys=True,separators=(",",":"),ensure_ascii=True)
    request_map[row["runId"]]=raw
    resources["phase4ExecutionRequestsJson"]=json.dumps(request_map,sort_keys=True,separators=(",",":"),ensure_ascii=True)
    recipe=request["recipes"][row["hadoopSubmitRecipeIndex"]]
    argv=recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"]
    binding=json.loads(argv[3]); binding["request"]["sha256"]=hashlib.sha256(raw.encode()).hexdigest(); binding["request"]["bytes"]=len(raw.encode())
    argv[3]=json.dumps(binding,sort_keys=True,separators=(",",":"),ensure_ascii=True)



def _mutate_raw_map_raw(resources,row,mutator):
    request_map=json.loads(resources["phase4ExecutionRequestsJson"])
    request_map[row["runId"]]=mutator(request_map[row["runId"]])
    resources["phase4ExecutionRequestsJson"]=json.dumps(request_map,sort_keys=True,separators=(",",":"),ensure_ascii=True)

def _mutate_raw_map_row(resources,row):
    request_map=json.loads(resources["phase4ExecutionRequestsJson"])
    request_map["run-00000000-0000-4000-8000-000000000000"]=request_map.pop(row["runId"])
    resources["phase4ExecutionRequestsJson"]=json.dumps(request_map,sort_keys=True,separators=(",",":"),ensure_ascii=True)


def _mutate_request_ref(request,row,bytes_delta=0):
    recipe=request["recipes"][row["hadoopSubmitRecipeIndex"]]
    argv=recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"]
    binding=json.loads(argv[3]); binding["request"]["bytes"]+=bytes_delta
    argv[3]=json.dumps(binding,sort_keys=True,separators=(",",":"),ensure_ascii=True)


class Phase4StageSubmitOperationsContractTests(unittest.TestCase):
    RUN_ID = "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f"

    @staticmethod
    def _fixture():
        helper_path = Path(ops.__file__).resolve().parents[2] / "scripts" / "phase6" / "emr" / "phase4_stage_and_submit.py"
        stager_path = Path(ops.__file__).resolve().parents[2] / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112" / "stage_hdfs_bundle.py"
        helper_raw, stager_raw = helper_path.read_bytes(), stager_path.read_bytes()
        account, region = "001531385091", "us-east-2"
        def ref(name, digest, size, version):
            return {"uri": f"s3://scholarchain-course-artifacts-{account}/artifacts/phase4/tools/{name}",
                "versionId": version, "sha256": digest, "bytes": size}
        binding = {"schema":"scholarchain.phase4-bootstrap-binding.v2", "account":account,"region":region,
            "clusterId":"j-1234567890ABCDEF0", "runId":Phase4StageSubmitOperationsContractTests.RUN_ID,
            "operationId":"operation-123", "sourceCommit":"a"*40,"planSha256":"b"*64,
            "expiresAtUtc":"2099-01-01T00:00:00Z",
            "helper":ref("phase4_stage_and_submit.py", ops.PHASE4_STAGE_SUBMIT_HELPER_SHA256, len(helper_raw), "helper-version-1"),
            "stager":ref("stage_hdfs_bundle.py", ops.PHASE4_STAGE_SUBMIT_STAGER_SHA256, len(stager_raw), "stager-version-1"),
            "request":{"uri":f"s3://scholarchain-course-artifacts-{account}/artifacts/phase4/{Phase4StageSubmitOperationsContractTests.RUN_ID}/execution-request.json",
                "versionId":"request-version-1","sha256":"c"*64,"bytes":4096}}
        source=ops._phase4_packed_bootstrap_literal(ops._phase4_bootstrap_source())
        argv=["python3","-c",source,json.dumps(binding,sort_keys=True,separators=(",",":"))]
        step={"Name":"phase4-stage-submit","ActionOnFailure":"CANCEL_AND_WAIT","HadoopJarStep":{"Jar":"command-runner.jar","Args":argv}}
        recipe={"parameters":{"steps":[step]}}
        row={"runId":Phase4StageSubmitOperationsContractTests.RUN_ID,"sourceCommit":"a"*40,"executionId":"execution-test-1",
            "hadoopConfigUri":"s3://scholarchain-course-artifacts-001531385091/artifacts/phase4/config.json",
            "hadoopConfigSha256":"d"*64,"hadoopConfigBytes":4096}
        resources={"emrClusterId":"j-1234567890ABCDEF0","hadoopBundleUri":"s3://scholarchain-course-artifacts-001531385091/artifacts/phase4/phase4.jar",
            "hadoopBundleSha256":"e"*64,"hadoopBundleVersionId":"jar-version-test","hadoopBundleBytes":"1000000",
            "hadoopConfigVersionId":"config-version-test","sparkYarnArchiveUri":"s3://scholarchain-course-artifacts-001531385091/artifacts/phase6/runtime/spark-yarn-jars-3.5.7-scala2.13.zip",
            "sparkYarnArchiveVersionId":"yarn-v1","sparkYarnArchiveSha256":ops.PHASE4_YARN_RUNTIME_SHA256,
            "sparkYarnArchiveBytes":str(ops.PHASE4_YARN_RUNTIME_BYTES),"sparkYarnArchiveHdfsUri":ops.PHASE4_YARN_RUNTIME_HDFS_URI}
        binding.update(phase4_runtime_binding(resources,row,account,region))
        bind_execution_request(binding,row,resources,"operation-123","b"*64)
        resources["phase4ExecutionRequestsJson"]=json.dumps(resources["phase4ExecutionRequestsJson"],sort_keys=True,separators=(",",":"),ensure_ascii=True)
        Phase4StageSubmitOperationsContractTests._set_binding(recipe,binding)
        authority={"account":account,"region":region,"clusterId":resources["emrClusterId"],
            "operationId":"operation-123","planSha256":"b"*64,"expiresAtUtc":"2099-01-01T00:00:00Z"}
        return recipe,row,resources,authority,binding

    @staticmethod
    def _set_binding(recipe,binding):
        recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"][3]=json.dumps(binding,sort_keys=True,separators=(",",":"))

    def test_pinned_request_validator_uses_flat_helper_and_maintained_nested_stager(self):
        root=Path(ops.__file__).resolve().parents[2]
        helper=root/"scripts"/"phase6"/"emr"/"phase4_stage_and_submit.py"
        stager=root/"scripts"/"phase6"/"emr"/"ohio-candidate-20261112"/"stage_hdfs_bundle.py"
        self.assertEqual(PHASE4_HELPER_PATH,helper)
        self.assertTrue(helper.is_file())
        self.assertTrue(stager.is_file())
        self.assertFalse((root/"scripts"/"phase6"/"emr"/"stage_hdfs_bundle.py").exists())
        self.assertEqual(hashlib.sha256(helper.read_bytes()).hexdigest(),ops.PHASE4_STAGE_SUBMIT_HELPER_SHA256)
        self.assertEqual(hashlib.sha256(stager.read_bytes()).hexdigest(),ops.PHASE4_STAGE_SUBMIT_STAGER_SHA256)

    def test_exact_wrapper_accepts_only_with_ab_gate_and_existing_authority_bindings(self):
        recipe,row,resources,authority,binding=self._fixture()
        accepted=ops._validate_phase4_step(recipe,row,resources,require_stage_submit=True,authority=authority)
        self.assertEqual(accepted,binding)
        self.assertEqual(ops._validate_phase4_step(recipe,row,resources),binding)
        with self.assertRaisesRegex(ops.GateError,"phase4_stage_submit_only_for_host_ab"):
            ops._validate_phase4_step(recipe,row,resources,forbid_stage_submit=True)
        direct={"parameters":{"steps":[{"Name":"direct","ActionOnFailure":"CANCEL_AND_WAIT",
            "HadoopJarStep":{"Jar":resources["hadoopBundleUri"],"MainClass":"edu.uic.scholarchain.hadoop.Phase4Main",
                "Args":[row["hadoopConfigUri"],row["hadoopConfigSha256"],str(row["hadoopConfigBytes"])]}}]}}
        with self.assertRaisesRegex(ops.GateError,"phase4_ab_requires_stage_submit"):
            ops._validate_phase4_step(direct,row,resources,require_stage_submit=True,authority=authority)

    def test_native_execution_binding_is_raw_hash_bound_and_matches_phase4_row(self):
        recipe,row,resources,authority,_binding=self._fixture()
        self.assertIsNotNone(ops._validate_phase4_step(recipe,row,resources,require_stage_submit=True,authority=authority))
        cases=(
            ("foreign-artifact",lambda ref,doc:ref.__setitem__("uri","s3://other/artifacts/phase4/foreign.json")),
            ("wrong-hdfs-destination",lambda ref,doc:ref.__setitem__("hdfsUri","hdfs:///tmp/other.json")),
            ("wrong-row-run",lambda ref,doc:doc.__setitem__("runId","run-foreign")),
            ("wrong-application-source",lambda ref,doc:doc.__setitem__("sourceCommit","f"*40)),
            ("wrong-config",lambda ref,doc:doc.__setitem__("configSha256","f"*64)),
            ("malformed-json",lambda ref,doc:ref.__setitem__("rawUtf8","{")),
        )
        for label,mutate in cases:
            with self.subTest(label=label):
                bad_recipe=json.loads(json.dumps(recipe)); bad_resources=json.loads(json.dumps(resources))
                outer=json.loads(bad_recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"][3])
                request_map=json.loads(bad_resources["phase4ExecutionRequestsJson"])
                request_doc=json.loads(request_map[row["runId"]])
                ref=request_doc["executionBinding"]
                try: native_doc=json.loads(ref["rawUtf8"])
                except Exception: native_doc={}
                mutate(ref,native_doc)
                if label not in {"foreign-artifact","wrong-hdfs-destination","malformed-json"}:
                    raw=json.dumps(native_doc,sort_keys=True,separators=(",",":"),ensure_ascii=True)
                    ref["rawUtf8"]=raw; encoded=raw.encode("utf-8")
                    ref["sha256"]=hashlib.sha256(encoded).hexdigest(); ref["bytes"]=len(encoded)
                request_raw=json.dumps(request_doc,sort_keys=True,separators=(",",":"),ensure_ascii=True)
                request_bytes=request_raw.encode("utf-8"); request_map[row["runId"]]=request_raw
                bad_resources["phase4ExecutionRequestsJson"]=json.dumps(request_map,sort_keys=True,separators=(",",":"),ensure_ascii=True)
                outer["request"]["sha256"]=hashlib.sha256(request_bytes).hexdigest(); outer["request"]["bytes"]=len(request_bytes)
                self._set_binding(bad_recipe,outer)
                with self.assertRaises(ops.GateError):
                    ops._validate_phase4_step(bad_recipe,row,bad_resources,require_stage_submit=True,authority=authority)

    def test_argv_literal_and_all_identity_plan_expiry_bindings_fail_closed(self):
        recipe,row,resources,authority,binding=self._fixture()
        jar=recipe["parameters"]["steps"][0]["HadoopJarStep"]
        for label,mutate,expected in (
            ("arbitrary-executable",lambda r:r["parameters"]["steps"][0]["HadoopJarStep"]["Args"].__setitem__(0,"bash"),"phase4_stage_submit_argv_invalid"),
            ("extra-flag",lambda r:r["parameters"]["steps"][0]["HadoopJarStep"]["Args"].append("--extra"),"phase4_stage_submit_argv_invalid"),
            ("modified-python-source",lambda r:r["parameters"]["steps"][0]["HadoopJarStep"]["Args"].__setitem__(2,"print('not the pinned materializer')"),"phase4_step_bootstrap_literal_mismatch"),
        ):
            with self.subTest(label=label):
                bad=json.loads(json.dumps(recipe)); mutate(bad)
                with self.assertRaisesRegex(ops.GateError,expected):
                    ops._validate_phase4_step(bad,row,resources,require_stage_submit=True,authority=authority)
        for key,value in (("account","999999999999"),("region","eu-west-1"),("clusterId","j-FOREIGN12345678"),
            ("operationId","other-operation"),("planSha256","e"*64),("expiresAtUtc","2099-01-02T00:00:00Z")):
            with self.subTest(binding=key):
                bad=json.loads(json.dumps(recipe)); candidate=json.loads(bad["parameters"]["steps"][0]["HadoopJarStep"]["Args"][3]); candidate[key]=value
                self._set_binding(bad,candidate)
                with self.assertRaises(ops.GateError):
                    ops._validate_phase4_step(bad,row,resources,require_stage_submit=True,authority=authority)
        for key,value in (("runId","run-ad499f7c-830d-456d-ac2e-3c3dec19e4fe"),("sourceCommit","f"*40)):
            with self.subTest(row_binding=key):
                bad=json.loads(json.dumps(recipe)); candidate=json.loads(bad["parameters"]["steps"][0]["HadoopJarStep"]["Args"][3]); candidate[key]=value
                self._set_binding(bad,candidate)
                with self.assertRaises(ops.GateError):
                    ops._validate_phase4_step(bad,row,resources,require_stage_submit=True,authority=authority)

    def test_helper_stager_request_uri_version_hash_and_size_are_pinned_or_bounded(self):
        recipe,row,resources,authority,binding=self._fixture()
        variants=(
            ("wrong-helper-hash",lambda b:b["helper"].__setitem__("sha256","e"*64)),
            ("wrong-stager-hash",lambda b:b["stager"].__setitem__("sha256","e"*64)),
            ("non-artifact-request",lambda b:b["request"].__setitem__("uri","s3://other-bucket/phase4/request.json")),
            ("null-version",lambda b:b["request"].__setitem__("versionId","null")),
            ("bad-request-hash",lambda b:b["request"].__setitem__("sha256","not-a-hash")),
            ("oversized-request",lambda b:b["request"].__setitem__("bytes",16*1024*1024+1)),
            ("duplicate-reference",lambda b:b["request"].__setitem__("uri",b["stager"]["uri"])),
            ("runtime-version",lambda b:b["runtimeArchive"].__setitem__("versionId","other-version")),
            ("runtime-digest",lambda b:b["runtimeArchive"].__setitem__("sha256","f"*64)),
            ("runtime-size",lambda b:b["runtimeArchive"].__setitem__("bytes",2048)),
            ("runtime-bool-size",lambda b:b["runtimeArchive"].__setitem__("bytes",True)),
            ("runtime-hdfs-destination",lambda b:b["runtimeArchive"].__setitem__("hdfsUri","hdfs:///tmp/other.zip")),
            ("runtime-manifest-bucket",lambda b:b["runtimeStageManifest"].__setitem__("bucket","wrong-bucket")),
            ("runtime-manifest-root",lambda b:b["runtimeStageManifest"].__setitem__("hdfsRoot","hdfs:///tmp/other")),
            ("runtime-manifest-bool-schema",lambda b:b["runtimeStageManifest"].__setitem__("schemaVersion",True)),
            ("runtime-manifest-bool-size",lambda b:b["runtimeStageManifest"].__setitem__("maxTotalBytes",True)),
            ("runtime-manifest-destination",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("destination","hdfs:///tmp/other.zip")),
        )
        for label,mutate in variants:
            with self.subTest(label=label):
                bad=json.loads(json.dumps(recipe)); candidate=json.loads(bad["parameters"]["steps"][0]["HadoopJarStep"]["Args"][3]); mutate(candidate); self._set_binding(bad,candidate)
                with self.assertRaises(ops.GateError):
                    ops._validate_phase4_step(bad,row,resources,require_stage_submit=True,authority=authority)
        with self.subTest(label="outer-runtime-resource-mismatch"):
            changed=dict(resources); changed["sparkYarnArchiveVersionId"]="other-version"
            with self.assertRaisesRegex(ops.GateError,"phase4_yarn_runtime_request_binding_mismatch"):
                ops._validate_phase4_step(recipe,row,changed,require_stage_submit=True,authority=authority)


    @classmethod
    def _valid_host_ab_request(cls, root, run_count):
        from experiments.phase15 import live_runner as live
        request,req_path,approval_path,_digest,_output=fixture(root)
        account,region=request["identity"]["account"],request["identity"]["region"]
        resources=request["deployment"]["resources"]
        logs=f"scholarchain-course-logs-{account}"
        resources.update({"emrClusterId":"j-1234567890ABCDEF0","batchBucket":"batch-bucket","applicationSourceRevision":"b"*40,
            "applicationCandidateContentSha256":"d"*64,"hadoopBundleUri":f"s3://scholarchain-course-artifacts-{account}/artifacts/phase4/hadoop-bundle.jar",
            "hadoopBundleSha256":"9"*64,"sparkBundleUri":"s3://batch-bucket/bundles/spark.jar","sparkBundleSha256":"8"*64})
        bind_synthetic_spark_runtime(resources)
        request["dataset"]={"manifestSha256":"f"*64,"snapshotIds":[f"snapshot-{i}" for i in range(run_count)]}
        request["actions"]=sorted(ops.PHASE15_AB_HOST_ACTIONS)
        request["bounds"].update({"deadlineUtc":"2026-11-28T00:00:00Z","maxDurationSeconds":900,"maxCalls":500,
            "maxPages":1,"maxBytes":2_000_000,"maxRetries":0,"timeoutSeconds":1,"maxConcurrency":1,"maxPolls":2,"maxRows":2000})
        request["evidence"]["requiredArtifacts"]=["cost-inputs.json","interruption.json","phase15-live-raw.json"]
        metrics=sorted(live._required_metrics("A")); projection={f"a{i}":name for i,name in enumerate(metrics)}
        recipes=[request["recipes"][0]]
        rows=[]
        run_ids=["run-ad499f7c-830d-456d-ac2e-3c3dec19e4fe","run-e921a55d-04d2-48d9-a959-2dfa892e7b90","run-fc029aea-097d-49e0-8dc0-abaf12f8b78f"]
        for i in range(run_count):
            row={"runId":run_ids[i],"hadoopSubmitRecipeIndex":-1,"sparkSubmitRecipeIndex":-1,
                "outputBucket":"batch-bucket","hadoopOutputPrefix":f"hadoop-out-{i}","sparkOutputPrefix":f"spark-out-{i}",
                "snapshotId":f"snapshot-{i}","hadoopConfigUri":f"s3://scholarchain-course-artifacts-{account}/artifacts/phase4/hadoop-{i}.conf","hadoopConfigSha256":str(i+5)*64,"hadoopConfigBytes":4096,
                "sparkConfigUri":f"s3://batch-bucket/spark-{i}.json","sparkConfigSha256":str(i+6)*64,
                "sparkBindingUri":f"s3://batch-bucket/binding-{i}.json","sparkBindingSha256":str(i+7)*64,
                "executionId":f"batch-exec-{i}","sourceCommit":resources["applicationSourceRevision"],
                "candidateSha256":resources["applicationCandidateContentSha256"],"inputManifestSha256":request["dataset"]["manifestSha256"],
                "eventLogBucket":"batch-bucket","eventLogPrefix":f"spark-events-{i}"}
            helper_path=Path(ops.__file__).resolve().parents[2]/"scripts"/"phase6"/"emr"/"phase4_stage_and_submit.py"
            stager_path=Path(ops.__file__).resolve().parents[2]/"scripts"/"phase6"/"emr"/"ohio-candidate-20261112"/"stage_hdfs_bundle.py"
            def ref(name,digest,size,version):
                return {"uri":f"s3://scholarchain-course-artifacts-{account}/artifacts/phase15/campaign-preparation/sha256/" + ("a"*64) + f"/{name}","versionId":(version + "X"*44)[:44],"sha256":digest,"bytes":size}
            binding={"schema":"scholarchain.phase4-bootstrap-binding.v2","account":account,"region":region,
                "clusterId":resources["emrClusterId"],"runId":row["runId"],"operationId":request["runId"],
                "sourceCommit":row["sourceCommit"],"planSha256":request["deployment"]["planSha256"],
                "expiresAtUtc":"2026-11-27T00:00:00Z",
                "helper":ref("phase4_stage_and_submit.py",ops.PHASE4_STAGE_SUBMIT_HELPER_SHA256,len(helper_path.read_bytes()),f"helper-{i}"),
                "stager":ref("stage_hdfs_bundle.py",ops.PHASE4_STAGE_SUBMIT_STAGER_SHA256,len(stager_path.read_bytes()),f"stager-{i}"),
                "request":{"uri":f"s3://scholarchain-course-artifacts-{account}/artifacts/phase4/{row['runId']}/execution-request.json",
                    "versionId":f"request-{i}","sha256":hashlib.sha256((row["runId"]+"request").encode()).hexdigest(),"bytes":4096}}
            binding.update(phase4_runtime_binding(resources,row,account,region))
            hadoop_step={"Jar":"command-runner.jar","Args":["python3","-c",ops._phase4_packed_bootstrap_literal(ops._phase4_bootstrap_source()),
                json.dumps(binding,sort_keys=True,separators=(",",":"))]}
            spark_step={"Jar":"command-runner.jar","Args":phase6_args(row,resources)}
            row["hadoopSubmitRecipeIndex"]=len(recipes)
            recipes.append({"action":"launch_emr","service":"emr","operation":"AddJobFlowSteps","parameters":{"clusterId":resources["emrClusterId"],
                "steps":[{"Name":f"phase4-{i}","ActionOnFailure":"CANCEL_AND_WAIT","HadoopJarStep":hadoop_step}]},"maxCalls":1,"maxPages":1,"allowPageToken":False})
            row["sparkSubmitRecipeIndex"]=len(recipes)
            recipes.append({"action":"launch_emr","service":"emr","operation":"AddJobFlowSteps","parameters":{"clusterId":resources["emrClusterId"],
                "steps":[{"Name":f"phase6-{i}","ActionOnFailure":"CANCEL_AND_WAIT","HadoopJarStep":spark_step}]},"maxCalls":1,"maxPages":1,"allowPageToken":False})
            rows.append(row)
        recipes.append({"action":"collect_emr","service":"emr","operation":"DescribeCluster","parameters":{"clusterId":resources["emrClusterId"]},
            "maxCalls":1,"maxPages":1,"allowPageToken":False})
        recipes.append({"action":"collect_emr","service":"emr","operation":"DescribeStep","parameters":{"clusterId":resources["emrClusterId"]},
            "maxCalls":6*request["bounds"]["maxPolls"],"maxPages":1,"allowPageToken":False})
        recipes.append({"action":"collect_emr","service":"s3","operation":"GetBucketLocation","parameters":{"bucket":"batch-bucket"},"maxCalls":1,"maxPages":1,"allowPageToken":False})
        recipes.append({"action":"collect_emr","service":"s3","operation":"GetBucketLocation","parameters":{"bucket":logs},"maxCalls":1,"maxPages":1,"allowPageToken":False})
        for key in ("$counterOutput","$sparkNativeManifest","$sparkEventLog","$sparkDerivationReceipt",
                    "$phase6EvidenceManifest","$phase4GraphInventoryEvidence","$phase5ResolutionEvidence"):
            for i in range(run_count):
                recipes.append({"action":"collect_emr","service":"s3","operation":"HeadObject","parameters":{"bucket":"batch-bucket","key":key},"maxCalls":1,"maxPages":1,"allowPageToken":False})
                suffix={"$counterOutput":"counterOutput","$sparkNativeManifest":"sparkNativeManifest","$sparkEventLog":"sparkEventLog","$sparkDerivationReceipt":"sparkDerivationReceipt","$phase6EvidenceManifest":"phase6EvidenceManifest","$phase4GraphInventoryEvidence":"phase4GraphInventoryEvidence","$phase5ResolutionEvidence":"phase5ResolutionEvidence"}[key]
                recipes.append({"action":"collect_emr","service":"s3","operation":"GetObject","parameters":{"bucket":"batch-bucket","key":key,
                    "versionId":"$"+suffix+"Version","range":"$"+suffix+"Range"},"maxCalls":1,"maxPages":1,"allowPageToken":False})
        metric_names=["CPUUtilization","MemoryUtilization","RunningTaskCount","DesiredTaskCount","PendingTaskCount","YARNMemoryAvailablePercentage","ContainerPendingRatio","HDFSUtilization","VolumeReadBytes","VolumeWriteBytes","IsIdle"]
        queries=[{"Id":key,"ReturnData":True,"MetricStat":{"Period":60,"Stat":"Average","Metric":{"Namespace":"AWS/EMR","MetricName":metric_names[i],"Dimensions":[{"Name":"JobFlowId","Value":resources["emrClusterId"]}]}}} for i,key in enumerate(projection)]
        recipes.append({"action":"collect_metrics","service":"cloudwatch","operation":"GetMetricData","parameters":{"startTime":"2026-11-24T00:00:00Z","endTime":"2026-11-24T00:05:00Z","metricDataQueries":queries},"maxCalls":6*request["bounds"]["maxPolls"],"maxPages":1,"allowPageToken":False})
        ordered=[recipes[row[field]]["parameters"] for row in rows for field in ("hadoopSubmitRecipeIndex","sparkSubmitRecipeIndex")]
        job_config=hashlib.sha256(live._canonical({"jobRuns":rows,"submitRecipes":ordered})).hexdigest()
        request["recipes"]=recipes
        request["experiment"]={"schema":live.EXPERIMENT_SCHEMA,"experimentId":"phase15-A",
            "bindings":{"datasetSnapshotSha256":request["dataset"]["manifestSha256"],"jobConfigSha256":job_config},
            "plan":{"repetitions":run_count,"warmupSeconds":0,"measurementSeconds":60,"concurrency":1,"maxLogicalOperations":run_count,
                "jobConfigSha256":job_config,"minimumCapacity":1,"metricProjection":projection,"jobRuns":rows,"nativeBatchMode":"legacy-diagnostic"},
            "actions":{"submit":"launch_emr","poll":"collect_emr","telemetry":"collect_metrics"},"queries":[]}
        resources["phase4ExecutionRequestsJson"]={}
        for row in rows:
            recipe=request["recipes"][row["hadoopSubmitRecipeIndex"]]
            jar=recipe["parameters"]["steps"][0]["HadoopJarStep"]
            binding=json.loads(jar["Args"][3])
            bind_execution_request(binding,row,resources,request["runId"],request["deployment"]["planSha256"])
            jar["Args"][3]=json.dumps(binding,sort_keys=True,separators=(",",":"))
        resources["phase4ExecutionRequestsJson"]=json.dumps(resources["phase4ExecutionRequestsJson"],sort_keys=True,separators=(",",":"),ensure_ascii=True)
        bind_phase6_node_route(request)
        return request,req_path,approval_path

    def test_packed_bootstrap_executes_pinned_source_as_main_and_fits_emr_total_string_limit(self):
        source=ops._phase4_bootstrap_source()
        literal=ops._phase4_packed_bootstrap_literal(source)
        self.assertEqual(hashlib.sha256(source).hexdigest(), ops.PHASE4_STEP_BOOTSTRAP_SOURCE_SHA256)
        self.assertEqual(zlib.decompress(base64.b64decode(ops.PHASE4_BOOTSTRAP_COMPRESSED_BASE64,validate=True)),source)
        with tempfile.TemporaryDirectory() as temp:
            request,_,_=self._valid_host_ab_request(Path(temp),1)
            row=request["experiment"]["plan"]["jobRuns"][0]
            jar=request["recipes"][row["hadoopSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]
            self.assertEqual(jar["Args"][2],literal)
            measured=sum(map(len,[jar["Jar"],*jar["Args"]]))
            self.assertLessEqual(measured,10240)
            self.assertGreater(len(jar["Args"][3]),2000)
        completed=subprocess.run([sys.executable,"-c",literal,"{}"],capture_output=True,text=True,timeout=10,
            env={"PATH":os.environ.get("PATH","")})
        self.assertEqual(completed.returncode,2)
        self.assertIn('"status": "REFUSED"',completed.stderr)
        self.assertIn("binding_fields_invalid",completed.stderr)

    def test_step_rejects_oversized_actual_argument_vector_before_binding_parse(self):
        recipe,row,resources,authority,binding=self._fixture()
        jar=recipe["parameters"]["steps"][0]["HadoopJarStep"]
        jar["Args"][3]=json.dumps({"oversized":"x"*11000},separators=(",",":"))
        with self.assertRaisesRegex(ops.GateError,"phase4_step_string_limit_exceeded"):
            ops._validate_phase4_step(recipe,row,resources,require_stage_submit=True,authority=authority)

    def test_actual_canonical_host_ab_one_and_three_row_matrices_reach_outer_stage_gate(self):
        for run_count in (1,3):
            with self.subTest(run_count=run_count), tempfile.TemporaryDirectory() as temp:
                request,req_path,approval_path=self._valid_host_ab_request(Path(temp),run_count)
                digest=rewrite_gate(request,req_path,approval_path)
                approval=json.loads(approval_path.read_text(encoding="utf-8"))
                # No mocked canonical validator: the real runner validates both matrix sizes and wrapper recipes.
                accepted=ops._validate(request,approval,digest,digest,request["source"],1795478400.0)
                self.assertEqual(accepted[0],__import__("datetime").datetime.fromisoformat(request["bounds"]["deadlineUtc"].replace("Z","+00:00")).timestamp())
                self.assertNotEqual(request["source"]["commit"],request["deployment"]["resources"]["applicationSourceRevision"])
                self.assertTrue(all(row["sourceCommit"]==request["deployment"]["resources"]["applicationSourceRevision"] for row in request["experiment"]["plan"]["jobRuns"]))
                raw_documents=json.loads(request["deployment"]["resources"]["phase4ExecutionRequestsJson"])
                for accepted_row in request["experiment"]["plan"]["jobRuns"]:
                    accepted_argv=request["recipes"][accepted_row["hadoopSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]["Args"]
                    self.assertNotIn(raw_documents[accepted_row["runId"]],accepted_argv)
                direct=json.loads(json.dumps(request))
                row=direct["experiment"]["plan"]["jobRuns"][0]
                recipe=direct["recipes"][row["hadoopSubmitRecipeIndex"]]
                binding=json.loads(recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"][3])
                binding["sourceCommit"]=direct["source"]["commit"]
                recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"][3]=json.dumps(binding,sort_keys=True,separators=(",",":"))
                with self.assertRaisesRegex(ops.GateError,"phase4_bootstrap_source_commit_mismatch"):
                    ops._validate_phase4_step(recipe,row,direct["deployment"]["resources"],require_stage_submit=True,
                        authority={"account":direct["identity"]["account"],"region":direct["identity"]["region"],
                            "clusterId":direct["deployment"]["resources"]["emrClusterId"],"operationId":direct["runId"],
                            "planSha256":direct["deployment"]["planSha256"],"expiresAtUtc":approval["expiresAtUtc"]})

    def test_outer_public_gate_rejects_forged_raw_request_bindings_before_adapter(self):
        for label,mutate in (
            ("raw-hash",lambda request,row,res: _mutate_raw_map_raw(res,row,lambda raw:raw+" ")),
            ("raw-bytes",lambda request,row,res: _mutate_request_ref(request,row,bytes_delta=1)),
            ("config",lambda request,row,res: _mutate_raw_request(request,res,row,"config","sha256","0"*64)),
            ("jar",lambda request,row,res: _mutate_raw_request(request,res,row,"phase4Jar","sha256","0"*64)),
            ("authority-source",lambda request,row,res: _mutate_raw_request(request,res,row,"$top","sourceCommit","f"*40)),
            ("authority-plan",lambda request,row,res: _mutate_raw_request(request,res,row,"$top","planSha256","f"*64)),
            ("authority-operation",lambda request,row,res: _mutate_raw_request(request,res,row,"$top","operationId","other-operation")),
            ("authority-expiry",lambda request,row,res: _mutate_raw_request(request,res,row,"$top","expiresAtUtc","2099-01-02T00:00:00Z")),
            ("runtime-binding",lambda request,row,res: _mutate_raw_request(request,res,row,"runtimeArchive","sha256","0"*64)),
            ("row-map",lambda request,row,res: _mutate_raw_map_row(res,row)),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as temp:
                request,req_path,approval_path=self._valid_host_ab_request(Path(temp),1)
                row=request["experiment"]["plan"]["jobRuns"][0]
                resources=request["deployment"]["resources"]
                mutate(request,row,resources)
                digest=rewrite_gate(request,req_path,approval_path)
                approval=json.loads(approval_path.read_text(encoding="utf-8"))
                with patch.object(ops,"RealAdapter",side_effect=AssertionError("adapter must not be constructed")):
                    with self.assertRaises(ops.GateError):
                        ops._validate(request,approval,digest,digest,request["source"],1795478400.0)

    def test_actual_outer_validate_rejects_two_zero_rows_and_missing_spark_event_read_pairs(self):
        for row_count in (0,2):
            with self.subTest(row_count=row_count), tempfile.TemporaryDirectory() as temp:
                request,req_path,approval_path=self._valid_host_ab_request(Path(temp),3)
                request["experiment"]["plan"]["jobRuns"]=request["experiment"]["plan"]["jobRuns"][:row_count]
                from experiments.phase15 import live_runner as live
                request["experiment"]["plan"]["repetitions"]=row_count
                request["experiment"]["plan"]["maxLogicalOperations"]=max(1,row_count)
                refresh_ab_job_config(request)
                digest=rewrite_gate(request,req_path,approval_path)
                approval=json.loads(approval_path.read_text(encoding="utf-8"))
                with self.assertRaisesRegex(ops.GateError,"phase15_ab_host_experiment_invalid"):
                    ops._validate(request,approval,digest,digest,request["source"],1795478400.0)

        for artifact_key in ("$sparkNativeManifest","$sparkEventLog"):
            with self.subTest(artifact_key=artifact_key), tempfile.TemporaryDirectory() as temp:
                request,req_path,approval_path=self._valid_host_ab_request(Path(temp),3)
                request["recipes"]=[r for r in request["recipes"] if not
                    (r["service"]=="s3" and r["operation"]=="GetObject" and r["parameters"].get("key")==artifact_key)]
                digest=rewrite_gate(request,req_path,approval_path)
                approval=json.loads(approval_path.read_text(encoding="utf-8"))
                with self.assertRaisesRegex(ops.GateError,"phase15_ab_host_experiment_invalid"):
                    ops._validate(request,approval,digest,digest,request["source"],1795478400.0)

    def test_outer_validate_binds_every_helper_runtime_field_to_approved_resources(self):
        mutations=(
            ("runtime-uri",lambda b:b["runtimeArchive"].__setitem__("uri","s3://scholarchain-course-artifacts-001531385091/artifacts/other.zip")),
            ("runtime-version",lambda b:b["runtimeArchive"].__setitem__("versionId","different-version")),
            ("runtime-sha",lambda b:b["runtimeArchive"].__setitem__("sha256","f"*64)),
            ("runtime-bytes",lambda b:b["runtimeArchive"].__setitem__("bytes",231989228)),
            ("runtime-hdfs",lambda b:b["runtimeArchive"].__setitem__("hdfsUri","hdfs:///tmp/other.zip")),
            ("manifest-bucket",lambda b:b["runtimeStageManifest"].__setitem__("bucket","wrong-bucket")),
            ("manifest-root",lambda b:b["runtimeStageManifest"].__setitem__("hdfsRoot","hdfs:///tmp/other")),
            ("manifest-schema",lambda b:b["runtimeStageManifest"].__setitem__("schemaVersion",2)),
            ("manifest-mode",lambda b:b["runtimeStageManifest"].__setitem__("mode","other-mode")),
            ("manifest-account",lambda b:b["runtimeStageManifest"].__setitem__("account","999999999999")),
            ("manifest-region",lambda b:b["runtimeStageManifest"].__setitem__("region","eu-west-1")),
            ("manifest-run",lambda b:b["runtimeStageManifest"].__setitem__("runId","run-e921a55d-04d2-48d9-a959-2dfa892e7b90")),
            ("manifest-limit",lambda b:b["runtimeStageManifest"].__setitem__("maxTotalBytes",231989228)),
            ("manifest-object-role",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("role","other-role")),
            ("manifest-object-uri",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("uri","s3://scholarchain-course-artifacts-001531385091/artifacts/other.zip")),
            ("manifest-object-version",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("versionId","different-version")),
            ("manifest-object-destination",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("destination","hdfs:///tmp/other.zip")),
            ("manifest-object-path",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("relativePath","other.zip")),
            ("manifest-object-sha",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("sha256","f"*64)),
            ("manifest-object-bytes",lambda b:b["runtimeStageManifest"]["objects"][0].__setitem__("bytes",231989228)),
            ("host-versus-app-source",lambda b:b.__setitem__("sourceCommit","d"*40)),
        )
        for label,mutate in mutations:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as temp:
                request,req_path,approval_path=self._valid_host_ab_request(Path(temp),1)
                row=request["experiment"]["plan"]["jobRuns"][0]
                recipe=request["recipes"][row["hadoopSubmitRecipeIndex"]]
                args=recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"]
                binding=json.loads(args[3])
                mutate(binding)
                args[3]=json.dumps(binding,sort_keys=True,separators=(",",":"))
                refresh_ab_job_config(request)
                digest=rewrite_gate(request,req_path,approval_path)
                approval=json.loads(approval_path.read_text(encoding="utf-8"))
                with self.assertRaises(ops.GateError):
                    ops._validate(request,approval,digest,digest,request["source"],1795478400.0)

        for resource_key,value in (("sparkYarnArchiveUri","s3://scholarchain-course-artifacts-001531385091/artifacts/phase6/runtime/other.zip"),
                ("sparkYarnArchiveVersionId","other-version"),("sparkYarnArchiveSha256","f"*64),
                ("sparkYarnArchiveBytes","231989228"),("sparkYarnArchiveHdfsUri","hdfs:///tmp/other.zip")):
            with self.subTest(resource_key=resource_key), tempfile.TemporaryDirectory() as temp:
                request,req_path,approval_path=self._valid_host_ab_request(Path(temp),1)
                request["deployment"]["resources"][resource_key]=value
                digest=rewrite_gate(request,req_path,approval_path)
                approval=json.loads(approval_path.read_text(encoding="utf-8"))
                with self.assertRaises(ops.GateError):
                    ops._validate(request,approval,digest,digest,request["source"],1795478400.0)

    def test_open_session_admits_only_canonical_one_or_three_rows_before_adapter(self):
        for row_count in (1,3):
            with self.subTest(row_count=row_count), tempfile.TemporaryDirectory() as temp:
                request,req_path,approval_path=self._valid_host_ab_request(Path(temp),row_count)
                digest=rewrite_gate(request,req_path,approval_path)
                constructed=[]
                session=ops.open_session(req_path,approval_path,digest,request["evidence"]["directory"],
                    adapter_factory=lambda *args:(constructed.append(args) or FakeAdapter(*args)),
                    source_reader=lambda _root:request["source"],clock=lambda:100.0,wall_clock=lambda:1795478400.0)
                self.assertEqual(len(constructed),1)
                self.assertTrue(session._phase15_ab_host_admitted)
                self.assertEqual(session.calls,0)
                session.close()

        with tempfile.TemporaryDirectory() as temp:
            request,req_path,approval_path=self._valid_host_ab_request(Path(temp),3)
            request["experiment"]["plan"]["jobRuns"]=request["experiment"]["plan"]["jobRuns"][:2]
            from experiments.phase15 import live_runner as live
            rows=request["experiment"]["plan"]["jobRuns"]
            ordered=[request["recipes"][row[field]]["parameters"] for row in rows
                for field in ("hadoopSubmitRecipeIndex","sparkSubmitRecipeIndex")]
            digest_value=hashlib.sha256(live._canonical({"jobRuns":rows,"submitRecipes":ordered})).hexdigest()
            request["experiment"]["plan"]["repetitions"]=2
            request["experiment"]["plan"]["maxLogicalOperations"]=2
            request["experiment"]["plan"]["jobConfigSha256"]=digest_value
            request["experiment"]["bindings"]["jobConfigSha256"]=digest_value
            digest=rewrite_gate(request,req_path,approval_path)
            with self.assertRaisesRegex(ops.GateError,"phase15_ab_host_experiment_invalid"):
                ops.open_session(req_path,approval_path,digest,request["evidence"]["directory"],
                    adapter_factory=lambda *_:self.fail("adapter constructed for invalid matrix"),
                    source_reader=lambda _root:request["source"],clock=lambda:100.0,wall_clock=lambda:1795478400.0)


def _p6_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _phase6_node_route_fixture():
    account, region = "001531385091", "us-east-2"
    run_id = "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f"
    producer_run_id = run_id
    snapshot_id = "bounded-snapshot-01"
    root = f"hdfs:///tmp/scholarchain-phase4/output/run={producer_run_id}/snapshot={snapshot_id}"
    graph = root + "/graph-export/schema_version=1"
    resolution = f"hdfs:///tmp/scholarchain-phase5/resolution/run={producer_run_id}/source-decisions.json"
    input_path = root + "/input/input-manifest.json"
    output = root + "/output"
    config = {"nativeGraphRoot": graph, "resolutionPath": resolution, "outputRoot": output,
        "checkpointDir": root + "/checkpoints", "policyPath": "phase5-policy.conf", "buildPath": "build.sbt",
        "codeRoot": "code/src/main", "sourceHash": "unavailable", "resolutionHash": "unavailable", "selectedQueries": [],
        "windows": [{"label": "approved", "startYear": 2010, "endYear": 2025}], "partitions": 8}
    config_raw = _p6_json(config)
    binding = {"sourceCommit": "8edcd46c5dde47e29226bbf38a9de9515f5ffea1", "candidateSha256": "a" * 64,
        "inputManifestSha256": "9" * 64, "inputManifestPath": input_path, "runId": run_id,
        "configSha256": hashlib.sha256(config_raw.encode()).hexdigest()}
    binding_raw = _p6_json(binding)
    bucket_art = "scholarchain-course-artifacts-001531385091"
    bucket_logs = "scholarchain-course-logs-001531385091"
    def ref(bucket, key, digest, size=64, *, hdfs=None, alias=None, version="version-1"):
        item = {"uri": f"s3://{bucket}/{key}", "versionId": version, "sha256": digest, "bytes": size}
        if hdfs is not None: item["hdfsUri"] = hdfs
        if alias is not None: item["localAlias"] = alias
        return item
    config_ref = ref(bucket_art, "runs/phase15/config-template.json", hashlib.sha256(config_raw.encode()).hexdigest(), len(config_raw.encode()))
    binding_ref = ref(bucket_art, "runs/phase15/execution-binding-template.json", hashlib.sha256(binding_raw.encode()).hexdigest(), len(binding_raw.encode()))
    input_ref = ref(bucket_logs, "runs/phase15/input-manifest.json", "9" * 64, 128, hdfs=input_path)
    policy_ref = ref(bucket_logs, "runs/phase15/phase5-policy.conf", "c" * 64, 256, hdfs=root + "/policy.json", alias="phase5-policy.conf")
    build_ref = ref(bucket_art, "artifacts/build.sbt", "d" * 64, 256, hdfs=root + "/code/build.sbt", alias="build.sbt")
    code_archive = {**ref(bucket_art, "artifacts/code-root.zip", "f" * 64, 1024), "subtreePath": "src/main", "treeSha256": "1" * 64}
    yarn_ref = ref(bucket_art, "artifacts/runtime/yarn.zip", ops.PHASE4_YARN_RUNTIME_SHA256,
        ops.PHASE4_YARN_RUNTIME_BYTES, hdfs=ops.PHASE4_YARN_RUNTIME_HDFS_URI, version="yarn-version-1")
    runtime_manifest_ref = ref(bucket_art, "artifacts/runtime/manifest.json", "2" * 64, 1024)
    stage_manifests = [
        {"bucket": bucket_art, "manifest": ref(bucket_art, "runs/phase15/stage/artifacts.json", "3" * 64, 1024)},
        {"bucket": bucket_logs, "manifest": ref(bucket_logs, "runs/phase15/stage/logs.json", "4" * 64, 1024)},
    ]
    export_prefix = f"emr/{run_id}/phase15-native-ab-20261126-01"
    request_doc = {
        "schema": ops.PHASE6_REQUEST_SCHEMA, "account": account, "region": region, "clusterId": "j-1234567890ABCDEF0",
        "runId": run_id, "operationId": "operation-phase15", "sourceCommit": "c" * 40,
        "applicationSourceCommit": "8edcd46c5dde47e29226bbf38a9de9515f5ffea1", "candidateSha256": "a" * 64,
        "planSha256": "5" * 64, "expiresAtUtc": "2027-01-01T00:00:00Z",
        "sparkBundle": ref(bucket_art, "artifacts/app/phase6.jar", "6" * 64, 4096),
        "phase6ConfigTemplate": config_ref, "executionBindingTemplate": binding_ref,
        "pairSelection": {"procedureSha256": ops.PHASE6_PAIR_SELECTION_SOURCE_SHA256, "windowLabel": "approved",
            "minimumSelectedPairs": 1, "maximumSelectedPairs": 1},
        "inputManifest": input_ref, "policyFile": policy_ref, "buildFile": build_ref,
        "resolverArtifact": ref(bucket_art,
            f"artifacts/phase15/campaign-preparation/sha256/{ops.PHASE6_RESOLVER_JAR_SHA256}/phase5-resolver.jar",
            ops.PHASE6_RESOLVER_JAR_SHA256, ops.PHASE6_RESOLVER_JAR_BYTES),
        "resolverLimits": {"maxUncompressedBytes": 512 * 1024 * 1024, "maxRecords": 1_000_000,
            "maxFiles": 4096, "maxOutputBytes": 16 * 1024 * 1024},
        "codeRootArchive": code_archive, "runtimeYarnArchive": yarn_ref,
        "runtimeManifest": runtime_manifest_ref,
        "sparkResources": {"profile": "A", "executorCores": 1, "executorMemoryMiB": 2048,
            "executorMemoryOverheadMiB": 512, "driverCores": 1, "driverMemoryMiB": 2048,
            "driverMemoryOverheadMiB": 512, "dynamicAllocation": False, "executorInstances": 2,
            "defaultParallelism": 8, "sqlShufflePartitions": 8},
        "phase4Outputs": {"producerRunId": producer_run_id, "snapshot": snapshot_id,
            "hadoopOutputRoot": root, "hadoopConfigSha256": "5" * 64,
            "inputManifestSha256": input_ref["sha256"], "executionId": "phase4-execution-01",
            "nativeGraphRoot": graph, "resolutionPath": resolution},
        "stageManifests": stage_manifests,
        "paths": {"nativeGraphRoot": graph, "resolutionPath": resolution, "outputRoot": output,
            "checkpointDir": root + "/checkpoints", "eventLogDir": root + "/events", "inputManifestPath": input_path,
            "derivationReceiptPath": root + "/input/phase6-derivation.json",
            "phase4GraphInventoryPath": root + "/input/phase4-graph-inventory.json"},
        "export": {"bucket": bucket_logs, "hdfsRoot": root, "destinationPrefix": export_prefix},
        "toolPins": {"helperSha256": "7" * 64, "stagerSha256": ops.PHASE4_STAGE_SUBMIT_STAGER_SHA256,
            "runtimeEnvSha256": "2" * 64},
        "selectorModule": ref(bucket_art, "artifacts/phase6/phase6_pair_selector.py",
            ops.PHASE6_PAIR_SELECTION_SOURCE_SHA256, 2048),
    }
    request_raw = _p6_json(request_doc)
    row = {"runId": run_id, "sparkConfigUri": config_ref["uri"], "sparkConfigSha256": config_ref["sha256"],
        "sparkBindingUri": binding_ref["uri"], "sparkBindingSha256": binding_ref["sha256"],
        "snapshotId": snapshot_id, "hadoopConfigSha256": "5" * 64, "executionId": "phase4-execution-01",
        "inputManifestSha256": input_ref["sha256"], "outputBucket": bucket_logs,
        "hadoopOutputPrefix": export_prefix + f"/phase4-summary/run={producer_run_id}/snapshot={snapshot_id}",
        "sparkOutputPrefix": export_prefix + "/output", "eventLogBucket": bucket_logs, "eventLogPrefix": export_prefix + "/events"}
    resources = {"emrClusterId": request_doc["clusterId"], "applicationSourceRevision": request_doc["applicationSourceCommit"],
        "applicationCandidateContentSha256": request_doc["candidateSha256"], "sparkBundleUri": request_doc["sparkBundle"]["uri"],
        "sparkBundleSha256": request_doc["sparkBundle"]["sha256"], "sparkYarnArchiveSha256": yarn_ref["sha256"],
        "sparkYarnArchiveVersionId": yarn_ref["versionId"], "sparkYarnArchiveHdfsUri": yarn_ref["hdfsUri"],
        "sparkRuntimeEnvSha256": "2" * 64}
    request = {"runId": "operation-phase15", "identity": {"account": account, "region": region},
        "source": {"commit": request_doc["sourceCommit"]}, "deployment": {"planSha256": request_doc["planSha256"]},
        "experiment": {"experimentId": "phase15-A"}}
    approval = {"expiresAtUtc": request_doc["expiresAtUtc"]}
    request_map = {run_id: request_raw}
    template_map = {run_id: {"config": config_raw, "executionBinding": binding_raw}}
    return request_doc, row, resources, request, approval, request_map, template_map


class Phase6NodeDerivedHostValidationTests(unittest.TestCase):
    def setUp(self):
        self.patch_helper = patch.object(ops, "PHASE6_STAGE_SUBMIT_HELPER_SHA256", "7" * 64)
        self.patch_helper.start()
        self.addCleanup(self.patch_helper.stop)

    def _validate_request(self, fixture=None):
        doc, row, resources, request, approval, request_map, template_map = fixture or _phase6_node_route_fixture()
        raw_requests, raw_templates = _p6_json(request_map), _p6_json(template_map)
        resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = raw_requests
        resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = raw_templates
        validated = ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)
        return doc, row, resources, request, approval, validated

    def test_session_job_run_accessor_accepts_only_public_one_or_three_row_matrix(self):
        for count in (1, 3):
            probe = type("JobRunProbe", (), {"request": {"experiment": {"plan": {
                "jobRuns": [{"runId": f"run-{index}"} for index in range(count)]}}}})()
            self.assertEqual(ops.Session._job_run(probe, 0), {"runId": "run-0"})
            with self.assertRaisesRegex(ops.GateError, "approved_one_or_three_job_run_matrix_required"):
                ops.Session._job_run(probe, count)
        for count in (0, 2, 4):
            probe = type("JobRunProbe", (), {"request": {"experiment": {"plan": {
                "jobRuns": [{"runId": f"run-{index}"} for index in range(count)]}}}})()
            with self.assertRaisesRegex(ops.GateError, "approved_one_or_three_job_run_matrix_required"):
                ops.Session._job_run(probe, 0)

    def test_v4_request_and_raw_templates_bind_host_app_and_exact_paths(self):
        doc, row, resources, request, approval, validated = self._validate_request()
        self.assertEqual(validated[row["runId"]]["request"]["sourceCommit"], request["source"]["commit"])
        self.assertEqual(validated[row["runId"]]["request"]["applicationSourceCommit"], resources["applicationSourceRevision"])
        self.assertEqual(validated[row["runId"]]["configTemplate"]["nativeGraphRoot"], doc["phase4Outputs"]["nativeGraphRoot"])

    def test_closed_ab_spark_profiles_are_bound_to_the_outer_experiment(self):
        for experiment_id, profile, expected_parallelism, expected_dynamic in (
            ("phase15-A", "A", 8, False), ("phase15-B", "B", 20, True)):
            doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
            request["experiment"] = {"experimentId": experiment_id}
            doc["sparkResources"].update({"profile": profile, "dynamicAllocation": expected_dynamic,
                "defaultParallelism": expected_parallelism, "sqlShufflePartitions": expected_parallelism})
            config = json.loads(template_map[row["runId"]]["config"])
            config["partitions"] = expected_parallelism
            config_raw = _p6_json(config)
            binding = json.loads(template_map[row["runId"]]["executionBinding"])
            binding["configSha256"] = hashlib.sha256(config_raw.encode()).hexdigest()
            binding_raw = _p6_json(binding)
            template_map[row["runId"]] = {"config": config_raw, "executionBinding": binding_raw}
            doc["phase6ConfigTemplate"].update({"sha256": hashlib.sha256(config_raw.encode()).hexdigest(),
                "bytes": len(config_raw.encode())})
            doc["executionBindingTemplate"].update({"sha256": hashlib.sha256(binding_raw.encode()).hexdigest(),
                "bytes": len(binding_raw.encode())})
            row["sparkConfigSha256"] = doc["phase6ConfigTemplate"]["sha256"]
            row["sparkBindingSha256"] = doc["executionBindingTemplate"]["sha256"]
            request_map[row["runId"]] = _p6_json(doc)
            resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json(request_map)
            resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
            accepted = ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)
            self.assertEqual(accepted[row["runId"]]["request"]["sparkResources"], doc["sparkResources"])

        for mutation, expected in (
            (lambda value: value.update({"dynamicAllocation": False}), "phase6_spark_resources_profile_invalid"),
            (lambda value: value.update({"initialExecutors": 2}), "phase6_spark_resources_shape_invalid"),
            (lambda value: value.update({"minExecutors": 2}), "phase6_spark_resources_shape_invalid"),
            (lambda value: value.update({"maxExecutors": 5}), "phase6_spark_resources_shape_invalid"),
        ):
            doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
            request["experiment"] = {"experimentId": "phase15-B"}
            doc["sparkResources"].update({"profile": "B", "dynamicAllocation": True,
                "defaultParallelism": 20, "sqlShufflePartitions": 20})
            mutation(doc["sparkResources"])
            request_map[row["runId"]] = _p6_json(doc)
            resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json(request_map)
            resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
            with self.assertRaisesRegex(ops.GateError, expected):
                ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)

    def test_spark_profile_label_cannot_disagree_with_outer_phase(self):
        for experiment_id, profile in (("phase15-A", "B"), ("phase15-B", "A"), ("phase15-C", "A")):
            doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
            request["experiment"] = {"experimentId": experiment_id}
            if profile == "B":
                doc["sparkResources"].update({"profile": "B", "dynamicAllocation": True,
                    "defaultParallelism": 20, "sqlShufflePartitions": 20})
            else:
                doc["sparkResources"].update({"profile": "A", "dynamicAllocation": False,
                    "defaultParallelism": 8, "sqlShufflePartitions": 8})
            config = json.loads(template_map[row["runId"]]["config"])
            config["partitions"] = 20 if profile == "B" else 8
            config_raw = _p6_json(config)
            binding = json.loads(template_map[row["runId"]]["executionBinding"])
            binding["configSha256"] = hashlib.sha256(config_raw.encode()).hexdigest()
            binding_raw = _p6_json(binding)
            template_map[row["runId"]] = {"config": config_raw, "executionBinding": binding_raw}
            doc["phase6ConfigTemplate"].update({"sha256": hashlib.sha256(config_raw.encode()).hexdigest(),
                "bytes": len(config_raw.encode())})
            doc["executionBindingTemplate"].update({"sha256": hashlib.sha256(binding_raw.encode()).hexdigest(),
                "bytes": len(binding_raw.encode())})
            request_map[row["runId"]] = _p6_json(doc)
            resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json(request_map)
            resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
            with self.assertRaises(ops.GateError):
                ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)

    def test_config_partitions_are_exactly_bound_to_profile(self):
        for profile, partitions in (("A", 8), ("B", 20)):
            doc, row, _resources, _request, _approval, _request_map, template_map = _phase6_node_route_fixture()
            doc["sparkResources"].update({"profile": profile, "dynamicAllocation": profile == "B",
                "defaultParallelism": 20 if profile == "B" else 8,
                "sqlShufflePartitions": 20 if profile == "B" else 8})
            config = json.loads(template_map[row["runId"]]["config"])
            config["partitions"] = partitions
            config_raw = _p6_json(config)
            binding = json.loads(template_map[row["runId"]]["executionBinding"])
            binding["configSha256"] = hashlib.sha256(config_raw.encode()).hexdigest()
            binding_raw = _p6_json(binding)
            template_map[row["runId"]] = {"config": config_raw, "executionBinding": binding_raw}
            doc["phase6ConfigTemplate"].update({"sha256": hashlib.sha256(config_raw.encode()).hexdigest(),
                "bytes": len(config_raw.encode())})
            doc["executionBindingTemplate"].update({"sha256": hashlib.sha256(binding_raw.encode()).hexdigest(),
                "bytes": len(binding_raw.encode())})
            self.assertEqual(ops._phase6_validate_template_pair(doc, template_map[row["runId"]], row)[0]["partitions"], partitions)

        for mutation in (lambda config: config.pop("partitions"), lambda config: config.__setitem__("partitions", 20)):
            doc, row, _resources, _request, _approval, _request_map, template_map = _phase6_node_route_fixture()
            config = json.loads(template_map[row["runId"]]["config"])
            mutation(config)
            config_raw = _p6_json(config)
            binding = json.loads(template_map[row["runId"]]["executionBinding"])
            binding["configSha256"] = hashlib.sha256(config_raw.encode()).hexdigest()
            binding_raw = _p6_json(binding)
            template_map[row["runId"]] = {"config": config_raw, "executionBinding": binding_raw}
            doc["phase6ConfigTemplate"].update({"sha256": hashlib.sha256(config_raw.encode()).hexdigest(),
                "bytes": len(config_raw.encode())})
            doc["executionBindingTemplate"].update({"sha256": hashlib.sha256(binding_raw.encode()).hexdigest(),
                "bytes": len(binding_raw.encode())})
            with self.assertRaisesRegex(ops.GateError, "phase6_template_config_path_or_hash_semantics_invalid"):
                ops._phase6_validate_template_pair(doc, template_map[row["runId"]], row)

    def test_phase6_submission_refuses_empty_legacy_step_before_node_binding(self):
        recipe = {"parameters": {"steps": []}}
        with self.assertRaisesRegex(ops.GateError, "phase6_step_count_invalid"):
            ops._validate_phase6_step(recipe, {}, {})
        direct = {"parameters": {"steps": [{"Name": "old", "ActionOnFailure": "CANCEL_AND_WAIT",
            "HadoopJarStep": {"Jar": "s3://approved/app.jar", "MainClass": "Main", "Args": []}}]}}
        with self.assertRaisesRegex(ops.GateError, "phase6_node_step_shape_invalid"):
            ops._validate_phase6_step(direct, {}, {}, {}, {}, 0)

    def test_raw_request_map_duplicate_and_extra_run_rows_fail_closed(self):
        doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
        duplicate = '{"' + row["runId"] + '":"x","' + row["runId"] + '":"y"}'
        with self.assertRaisesRegex(ops.GateError, "phase6_execution_requests_invalid"):
            ops._phase6_validate_template_documents(_p6_json(template_map), duplicate, [row])
        with self.assertRaisesRegex(ops.GateError, "phase6_execution_requests_not_canonical_or_scope_mismatch"):
            ops._phase6_validate_template_documents(_p6_json(template_map), _p6_json({**request_map, "run-extra": "{}"}), [row])

    def test_authority_template_hash_and_output_prefix_tampering_rejected(self):
        for field, value, expected in (
            ("sourceCommit", "d" * 40, "phase6_request_document_authority_mismatch"),
            ("applicationSourceCommit", "e" * 40, "phase6_request_document_authority_mismatch"),
            ("planSha256", "f" * 64, "phase6_request_document_authority_mismatch"),
            ("phase6ConfigTemplate", None, "phase6_request_document_schema_invalid"),
            ("export", None, "phase6_export_paths_not_exact"),
        ):
            doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
            if field == "phase6ConfigTemplate":
                doc["phase6ConfigTemplate"]["sha256"] = "0" * 64
                expected = "phase6_template_document_raw_binding_mismatch"
            elif field == "export":
                doc["export"]["destinationPrefix"] = "emr/other/phase15-native-ab-20261126-01"
                expected = "phase6_export_paths_not_exact"
            else:
                doc[field] = value
            raw = _p6_json(doc)
            resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json({row["runId"]: raw})
            resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
            with self.assertRaisesRegex(ops.GateError, expected):
                ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)

    def test_phase4_source_projection_binds_run_snapshot_config_and_graph_root(self):
        for mutation, expected in (
            (lambda phase4: phase4.__setitem__("snapshot", "other-snapshot"), "phase6_phase4_output_row_binding_mismatch"),
            (lambda phase4: phase4.__setitem__("hadoopConfigSha256", "a" * 64), "phase6_phase4_output_row_binding_mismatch"),
            (lambda phase4: phase4.__setitem__("hadoopOutputRoot", phase4["hadoopOutputRoot"] + "/other"), "phase6_phase4_hadoop_output_root_mismatch"),
            (lambda phase4: phase4.__setitem__("nativeGraphRoot", "hdfs:///tmp/other/graph-export"), "phase6_phase4_graph_root_mismatch"),
        ):
            doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
            mutation(doc["phase4Outputs"])
            resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json({row["runId"]: _p6_json(doc)})
            resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
            with self.assertRaisesRegex(ops.GateError, expected):
                ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)

    def test_template_raw_bytes_and_semantic_paths_are_exact(self):
        doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
        template_map[row["runId"]]["config"] = template_map[row["runId"]]["config"].replace("unavailable", "changed", 1)
        resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json(request_map)
        resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
        with self.assertRaisesRegex(ops.GateError, "phase6_template_document_raw_binding_mismatch"):
            ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)

        doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
        config = json.loads(template_map[row["runId"]]["config"]); config["outputRoot"] = "hdfs:///tmp/other"
        template_map[row["runId"]]["config"] = _p6_json(config)
        doc["phase6ConfigTemplate"]["sha256"] = hashlib.sha256(template_map[row["runId"]]["config"].encode()).hexdigest()
        doc["phase6ConfigTemplate"]["bytes"] = len(template_map[row["runId"]]["config"].encode())
        request_map[row["runId"]] = _p6_json(doc)
        resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json(request_map)
        resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
        row["sparkConfigSha256"] = doc["phase6ConfigTemplate"]["sha256"]
        with self.assertRaisesRegex(ops.GateError, "phase6_template_config_path_or_hash_semantics_invalid"):
            ops._phase6_validate_host_documents(resources, [row], request, approval, 1795737600.0)

    def test_derivation_receipt_recomputes_raw_hashes_and_allows_only_two_paths(self):
        doc, row, resources, request, approval, validated = self._validate_request()
        binding = validated[row["runId"]]
        actual_config = dict(binding["configTemplate"])
        actual_config["selectedQueries"] = [{"source": "researcher:scholarchain:phase6:" + "a" * 64,
            "target": "researcher:scholarchain:phase6:" + "b" * 64}]
        actual_config_raw = _p6_json(actual_config)
        actual_config_sha = hashlib.sha256(actual_config_raw.encode()).hexdigest()
        actual_binding = dict(binding["bindingTemplate"]); actual_binding["configSha256"] = actual_config_sha
        actual_binding_raw = _p6_json(actual_binding)
        def template_record(key):
            ref = doc[key]
            return {"uri": ref["uri"], "versionId": ref["versionId"], "sha256": ref["sha256"],
                "bytes": ref["bytes"], "rawUtf8": binding["rawConfigTemplate" if key == "phase6ConfigTemplate" else "rawBindingTemplate"]}
        authority_projection = {"host": doc["sourceCommit"], "app": doc["applicationSourceCommit"],
            "runId": doc["runId"], "clusterId": doc["clusterId"], "planSha256": doc["planSha256"],
            "operation": doc["operationId"]}
        selected_pair = {"source": "researcher:scholarchain:phase6:" + "a" * 64,
            "target": "researcher:scholarchain:phase6:" + "b" * 64,
            "workId": "work:scholarchain:phase6:" + "c" * 64, "year": 2020,
            "windowLabel": "approved", "windowStart": 2010, "windowEnd": 2025,
            "nativeMentionA": "mention-1", "nativeMentionB": "mention-2", "nativeWorkId": "work-native",
            "pairCandidateSourceRecordId": "pair-record-1", "authorPaperSourceRecordIds": ["author-1", "author-2"]}
        actual_config["selectedQueries"] = [{"source": selected_pair["source"], "target": selected_pair["target"]}]
        actual_config_raw = _p6_json(actual_config)
        actual_config_sha = hashlib.sha256(actual_config_raw.encode()).hexdigest()
        actual_binding = dict(binding["bindingTemplate"]); actual_binding["configSha256"] = actual_config_sha
        actual_binding_raw = _p6_json(actual_binding)
        receipt = {"schema": ops.PHASE6_DERIVATION_SCHEMA,
            "authority": authority_projection,
            "templateConfig": template_record("phase6ConfigTemplate"),
            "templateExecutionBinding": template_record("executionBindingTemplate"),
            "selectorSourceSha256": ops.PHASE6_PAIR_SELECTION_SOURCE_SHA256,
            "selectionPolicySha256": ops.PHASE6_PAIR_SELECTION_POLICY_SHA256,
            "selectedPair": selected_pair,
            "phase4Outputs": {"phase4RunId": doc["phase4Outputs"]["producerRunId"],
                "phase4OutputManifestSha256": "1" * 64,
                "graphRelationInventorySha256": "2" * 64,
                "resolutionSha256": "3" * 64},
            "actualConfig": {"rawUtf8": actual_config_raw, "sha256": actual_config_sha, "bytes": len(actual_config_raw.encode())},
            "actualExecutionBinding": {"rawUtf8": actual_binding_raw, "sha256": hashlib.sha256(actual_binding_raw.encode()).hexdigest(), "bytes": len(actual_binding_raw.encode())},
            "jsonPathDiff": {"config": ["/selectedQueries"], "executionBinding": ["/configSha256"]}}
        self.assertNotEqual(actual_config_sha, doc["phase6ConfigTemplate"]["sha256"])
        template_pair = {"config": binding["rawConfigTemplate"], "executionBinding": binding["rawBindingTemplate"]}
        self.assertEqual(ops._phase6_validate_derivation_receipt(_p6_json(receipt), doc, template_pair), receipt)
        with self.assertRaisesRegex(ops.GateError, "phase6_derivation_phase4_evidence_digest_mismatch"):
            ops._phase6_validate_derivation_receipt(_p6_json(receipt), doc, template_pair,
                {"summary": "0" * 64, "graph_inventory": "2" * 64, "resolution": "3" * 64})

        bad = json.loads(_p6_json(receipt)); bad["selectionPolicySha256"] = "f" * 64
        with self.assertRaisesRegex(ops.GateError, "phase6_derivation_selector_source_unqualified"):
            ops._phase6_validate_derivation_receipt(_p6_json(bad), doc, template_pair)
        bad = json.loads(_p6_json(receipt)); bad["phase4Outputs"]["resolutionSha256"] = "not-a-hash"
        with self.assertRaisesRegex(ops.GateError, "phase6_derivation_receipt_content_mismatch"):
            ops._phase6_validate_derivation_receipt(_p6_json(bad), doc, template_pair)
        bad = json.loads(_p6_json(receipt)); bad["selectedPair"]["windowLabel"] = "unapproved"
        with self.assertRaisesRegex(ops.GateError, "phase6_derivation_selected_pair_invalid"):
            ops._phase6_validate_derivation_receipt(_p6_json(bad), doc, template_pair)

        bad = json.loads(_p6_json(receipt)); bad_config = json.loads(bad["actualConfig"]["rawUtf8"]); bad_config["outputRoot"] = "hdfs:///tmp/attacker"
        bad["actualConfig"]["rawUtf8"] = _p6_json(bad_config); bad["actualConfig"]["sha256"] = hashlib.sha256(bad["actualConfig"]["rawUtf8"].encode()).hexdigest(); bad["actualConfig"]["bytes"] = len(bad["actualConfig"]["rawUtf8"].encode())
        with self.assertRaisesRegex(ops.GateError, "phase6_derivation_diff_outside_allowlist"):
            ops._phase6_validate_derivation_receipt(_p6_json(bad), doc, template_pair)

        bad = json.loads(_p6_json(receipt)); bad["actualConfig"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(ops.GateError, "phase6_derivation_actual_config_raw_hash_mismatch"):
            ops._phase6_validate_derivation_receipt(_p6_json(bad), doc, template_pair)

    def test_phase6_evidence_manifest_binds_exact_phase4_exports(self):
        doc, row, resources, request, approval, _ = self._validate_request()
        prefix = doc["export"]["destinationPrefix"]
        p4 = doc["phase4Outputs"]
        rows = [
            {"key": prefix + f"/phase4-summary/run={p4['producerRunId']}/snapshot={p4['snapshot']}/summary.json",
             "relativePath": f"phase4-summary/run={p4['producerRunId']}/snapshot={p4['snapshot']}/summary.json",
             "sourceHdfsPath": p4["hadoopOutputRoot"] + "/summary.json"},
            {"key": prefix + "/input/phase4-graph-inventory.json", "relativePath": "input/phase4-graph-inventory.json",
             "sourceHdfsPath": doc["paths"]["phase4GraphInventoryPath"]},
            {"key": prefix + "/phase4-resolution/source-decisions.json", "relativePath": "phase4-resolution/source-decisions.json",
             "sourceHdfsPath": p4["resolutionPath"]},
        ]
        files = []
        for index, item in enumerate(rows):
            files.append({**item, "uri": f"s3://{doc['export']['bucket']}/{item['key']}",
                "versionId": f"v{index + 1}", "bytes": index + 10, "sha256": str(index + 1) * 64, "readback": "PASS"})
        manifest = {"schema": "scholarchain.phase6-evidence-export.v1", "account": doc["account"],
            "region": doc["region"], "runId": row["runId"], "applicationSourceCommit": doc["applicationSourceCommit"],
            "clusterId": doc["clusterId"], "bucket": doc["export"]["bucket"], "destinationPrefix": prefix,
            "files": files, "totalBytes": sum(item["bytes"] for item in files),
            "limits": {"maxFilesIncludingManifest": 10000, "maxBytes": 2 * 1024 * 1024 * 1024},
            "sparkCommandExit": 0, "sparkCommandOutputSha256": "a" * 64,
            "completeEvidenceClosure": False, "terminalClusterState": "not observed; independent coordinator closure required"}
        parsed = ops._phase6_validate_evidence_manifest(_p6_json(manifest).encode(), doc, row)
        self.assertEqual(set(parsed["files"]), {item["key"] for item in files})
        summary_record = parsed["files"][rows[0]["key"]]
        observed_summary = {key: summary_record[key] for key in ("versionId", "bytes", "sha256")}
        self.assertEqual(ops._phase6_validate_summary_manifest_binding(parsed, doc, row, doc["export"]["bucket"],
            observed_summary | {"key": rows[0]["key"], "bucket": doc["export"]["bucket"]}), summary_record)
        with self.assertRaisesRegex(ops.GateError, "phase6_evidence_manifest_summary_readback_mismatch"):
            ops._phase6_validate_summary_manifest_binding(parsed, doc, row, doc["export"]["bucket"],
                observed_summary | {"key": rows[0]["key"], "bucket": doc["export"]["bucket"], "versionId": "other"})
        for mutation, expected in (
            (lambda bad: bad["files"][0].__setitem__("sourceHdfsPath", "hdfs:///attacker/summary.json"), "phase6_evidence_manifest_source_outside_approved_roots"),
            (lambda bad: bad["files"][1].__setitem__("versionId", "null"), "phase6_evidence_manifest_file_invalid"),
            (lambda bad: bad.__setitem__("completeEvidenceClosure", True), "phase6_evidence_manifest_context_invalid"),
            (lambda bad: bad.__setitem__("totalBytes", 1), "phase6_evidence_manifest_totals_invalid"),
        ):
            bad = json.loads(_p6_json(manifest)); mutation(bad)
            with self.assertRaisesRegex(ops.GateError, expected):
                ops._phase6_validate_evidence_manifest(_p6_json(bad).encode(), doc, row)

    def test_phase4_export_bodies_are_manifest_hash_and_source_bound(self):
        doc, row, *_ = _phase6_node_route_fixture()
        p4 = doc["phase4Outputs"]
        jobs = [{"name": name, "jobId": "job-" + str(index), "status": "SUCCEEDED", "counters": {}}
            for index, name in enumerate(ops.PHASE4_JOB_NAMES)]
        inputs = {name: {"path": "hdfs:///input/" + name, "sha256": "a" * 64,
            "sidecarPath": "hdfs:///input/" + name + ".sha256", "sidecarSha256": "b" * 64}
            for name in ("dblp", "openalex", "crossref", "orcid")}
        summary = {"schemaVersion": 1, "runId": p4["producerRunId"], "snapshot": p4["snapshot"],
            "status": "SUCCEEDED", "output": p4["hadoopOutputRoot"], "jobs": jobs, "counters": {},
            "nativeBinding": {"schemaVersion": 1, "sourceCommit": doc["applicationSourceCommit"], "candidateSha256": doc["candidateSha256"],
                "inputManifestSha256": p4["inputManifestSha256"], "configSha256": p4["hadoopConfigSha256"],
                "executionId": p4["executionId"], "runId": p4["producerRunId"], "inputs": inputs,
                "jobs": jobs, "counters": {}, "status": "SUCCEEDED"}}
        raw = _p6_json(summary).encode()
        item = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        self.assertEqual(ops._phase6_validate_exported_phase4_body("summary", raw, item, doc), item["sha256"])
        with self.assertRaisesRegex(ops.GateError, "phase6_exported_phase4_object_integrity_mismatch"):
            ops._phase6_validate_exported_phase4_body("summary", raw + b" ", item, doc)
        summary["nativeBinding"]["sourceCommit"] = doc["sourceCommit"]
        bad_raw = _p6_json(summary).encode()
        with self.assertRaisesRegex(ops.GateError, "phase6_phase4_summary_binding_invalid"):
            ops._phase6_validate_exported_phase4_body("summary", bad_raw,
                {"bytes": len(bad_raw), "sha256": hashlib.sha256(bad_raw).hexdigest()}, doc)
        graph_files = [{"kind": kind, "path": doc["phase4Outputs"]["nativeGraphRoot"] + f"/kind={kind}/part-00000.jsonl",
            "bytes": 12, "sha256": str(index + 1) * 64, "rows": 1}
            for index, kind in enumerate(("author-paper", "work", "pair-candidate"))]
        inventory_kinds = [{"kind": kind, "files": sum(row["kind"] == kind for row in graph_files),
            "bytes": sum(row["bytes"] for row in graph_files if row["kind"] == kind),
            "rows": sum(row["rows"] for row in graph_files if row["kind"] == kind)}
            for kind in ops.PHASE4_GRAPH_INVENTORY_KINDS]
        inventory_raw = _p6_json({"schema": "scholarchain.phase4-graph-inventory.v1",
            "kinds": inventory_kinds, "files": graph_files}).encode()
        inv_digest = hashlib.sha256(inventory_raw).hexdigest()
        self.assertEqual(ops._phase6_validate_exported_phase4_body("graph_inventory", inventory_raw,
            {"bytes": len(inventory_raw), "sha256": inv_digest}, doc), inv_digest)
        graph_files[0]["path"] = "hdfs:///other/kind=author-paper/part.jsonl"
        bad_inventory = _p6_json({"schema": "scholarchain.phase4-graph-inventory.v1",
            "kinds": inventory_kinds, "files": graph_files}).encode()
        with self.assertRaisesRegex(ops.GateError, "phase6_phase4_graph_inventory_invalid"):
            ops._phase6_validate_exported_phase4_body("graph_inventory", bad_inventory,
                {"bytes": len(bad_inventory), "sha256": hashlib.sha256(bad_inventory).hexdigest()}, doc)
        graph_files[0]["path"] = doc["phase4Outputs"]["nativeGraphRoot"] + "/kind=author-paper/part-00000.jsonl"
        bad_kinds = [dict(item) for item in inventory_kinds]
        bad_kinds[0]["files"] += 1
        bad_inventory = _p6_json({"schema": "scholarchain.phase4-graph-inventory.v1",
            "kinds": bad_kinds, "files": graph_files}).encode()
        with self.assertRaisesRegex(ops.GateError, "phase6_phase4_graph_inventory_invalid"):
            ops._phase6_validate_exported_phase4_body("graph_inventory", bad_inventory,
                {"bytes": len(bad_inventory), "sha256": hashlib.sha256(bad_inventory).hexdigest()}, doc)

    def test_bootstrap_step_uses_exact_closed_argv_and_authority_bound_refs(self):
        doc, row, resources, request, approval, request_map, template_map = _phase6_node_route_fixture()
        request["experiment"] = {"experimentId": "phase15-A", "plan": {"jobRuns": [row]}}
        raw_request = request_map[row["runId"]]
        resources[ops.PHASE6_HOST_REQUEST_MAP_KEY] = _p6_json(request_map)
        resources[ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = _p6_json(template_map)
        bootstrap_path = (HERE.parents[1] / "scripts" / "phase6" / "emr" / "phase6_step_bootstrap.py")
        bootstrap_sha = hashlib.sha256(bootstrap_path.read_bytes()).hexdigest()
        helper_sha = "7" * 64
        def ref(name, sha, size):
            return {"uri": f"s3://scholarchain-course-artifacts-001531385091/artifacts/phase15/campaign-preparation/sha256/{sha}/{name}",
                "versionId": "A" * 44, "sha256": sha, "bytes": size}
        binding = {"schema": ops.PHASE6_BOOTSTRAP_BINDING_SCHEMA, "account": request["identity"]["account"],
            "region": request["identity"]["region"], "clusterId": doc["clusterId"], "runId": row["runId"],
            "operationId": request["runId"], "sourceCommit": request["source"]["commit"],
            "applicationSourceCommit": doc["applicationSourceCommit"], "candidateSha256": doc["candidateSha256"],
            "planSha256": request["deployment"]["planSha256"], "expiresAtUtc": approval["expiresAtUtc"],
            "helperRef": ref("phase6-helper.py", helper_sha, 100),
            "stagerRef": ref("stage-hdfs.py", ops.PHASE4_STAGE_SUBMIT_STAGER_SHA256, 200),
            "requestRef": ref("request.json", hashlib.sha256(raw_request.encode()).hexdigest(), len(raw_request.encode()))}
        binding_raw = _p6_json(binding)
        bootstrap_source = bootstrap_path.read_bytes()
        bootstrap_payload = base64.b64encode(zlib.compress(bootstrap_source, level=9)).decode("ascii")
        with patch.object(ops, "PHASE6_STEP_BOOTSTRAP_SOURCE_SHA256", bootstrap_sha):
            with patch.object(ops, "PHASE6_STEP_BOOTSTRAP_COMPRESSED_BASE64", bootstrap_payload):
                literal = ops._phase6_packed_bootstrap_literal(bootstrap_source)
        recipe = {"parameters": {"steps": [{"Name": "approved Phase6", "ActionOnFailure": "CANCEL_AND_WAIT",
            "HadoopJarStep": {"Jar": "command-runner.jar", "Args": ["python3", "-c", literal, "--binding-json", binding_raw]}}]}}
        with patch.object(ops, "PHASE6_STEP_BOOTSTRAP_SOURCE_SHA256", bootstrap_sha), \
             patch.object(ops, "PHASE6_STEP_BOOTSTRAP_COMPRESSED_BASE64", bootstrap_payload), \
             patch.object(ops, "PHASE6_STAGE_SUBMIT_HELPER_SHA256", helper_sha), \
             patch.object(ops, "_phase6_step_bootstrap_source", return_value=bootstrap_source):
            accepted = ops._validate_phase6_step(recipe, row, resources, request, approval, 1795737600.0)
            self.assertEqual(accepted["Jar"], "command-runner.jar")
            self.assertLessEqual(sum(len(value) for value in ["command-runner.jar", *recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"]]), 10240)
            bad = json.loads(binding_raw); bad["sourceCommit"] = doc["applicationSourceCommit"]
            recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"][4] = _p6_json(bad)
            with self.assertRaisesRegex(ops.GateError, "phase6_bootstrap_authority_binding_mismatch"):
                ops._validate_phase6_step(recipe, row, resources, request, approval, 1795737600.0)
            bad = json.loads(binding_raw); bad["requestRef"]["sha256"] = "0" * 64
            recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"][4] = _p6_json(bad)
            with self.assertRaisesRegex(ops.GateError, "phase6_bootstrap_request_reference_mismatch"):
                ops._validate_phase6_step(recipe, row, resources, request, approval, 1795737600.0)
            recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"][2] += "x"
            with self.assertRaisesRegex(ops.GateError, "phase6_step_bootstrap_literal_mismatch"):
                ops._validate_phase6_step(recipe, row, resources, request, approval, 1795737600.0)

    def _collect_probe(self, row_count, *, include_derivation=True):
        class Probe:
            def __init__(self):
                self.request = {"actions": ["collect_emr"], "deployment": {"resources": {
                    "emrClusterId": "j-1234567890ABCDEF0", ops.PHASE6_HOST_REQUEST_MAP_KEY: "{}",
                    ops.PHASE6_TEMPLATE_DOCUMENT_MAP_KEY: "{}"}}, "experiment": {"plan": {"jobRuns": []}}, "recipes": []}
                self._submitted_steps = {}
                self.seen = []
                self.calls = 0
            def read_spark_event_log(self, **kwargs):
                self.seen.append(kwargs)
                return {"status": "COMPLETE", "measurements": {}, "applicationId": "application_123_0001"}
        probe = Probe()
        rows = []
        groups = ["$sparkNativeManifest", "$sparkNativeManifest", "$sparkEventLog", "$sparkEventLog"]
        operations = ["HeadObject", "GetObject", "HeadObject", "GetObject"]
        if include_derivation:
            groups.extend(["$sparkDerivationReceipt", "$sparkDerivationReceipt"])
            operations.extend(["HeadObject", "GetObject"])
            for placeholder in ("$phase6EvidenceManifest", "$phase4GraphInventoryEvidence", "$phase5ResolutionEvidence"):
                groups.extend([placeholder, placeholder])
                operations.extend(["HeadObject", "GetObject"])
        for run_index in range(row_count):
            submit_index = 100 + run_index
            rows.append({"runId": f"run-{run_index}", "sparkSubmitRecipeIndex": submit_index})
            for operation, key in zip(operations, groups):
                probe.request["recipes"].append({"service": "s3", "operation": operation,
                    "action": "collect_emr", "parameters": {"key": key}})
            probe._submitted_steps[("j-1234567890ABCDEF0", f"step-{run_index}")] = (submit_index, run_index)
        probe.request["experiment"]["plan"]["jobRuns"] = rows
        return probe

    def test_collect_passes_exact_derivation_pairs_for_each_approved_row(self):
        for row_count in (1, 3):
            with self.subTest(row_count=row_count):
                probe = self._collect_probe(row_count)
                result = ops.Session.collect(probe)
                self.assertEqual(len(probe.seen), row_count)
                for index, call in enumerate(probe.seen):
                    offset = index * 12
                    self.assertEqual(call["manifest_head_recipe_index"], offset)
                    self.assertEqual(call["manifest_get_recipe_index"], offset + 1)
                    self.assertEqual(call["event_head_recipe_index"], offset + 2)
                    self.assertEqual(call["event_get_recipe_index"], offset + 3)
                    self.assertEqual(call["derivation_head_recipe_index"], offset + 4)
                    self.assertEqual(call["derivation_get_recipe_index"], offset + 5)
                    self.assertEqual(call["phase4_evidence_recipe_indices"], {
                        "manifest": (offset + 6, offset + 7), "graph_inventory": (offset + 8, offset + 9),
                        "resolution": (offset + 10, offset + 11)})
                    self.assertEqual(call["job_run_index"], index)
                self.assertEqual(result["observations"]["collect_spark_event_log"][0]["status"], "COMPLETE")

    def test_collect_refuses_template_mode_without_derivation_recipe_pair(self):
        probe = self._collect_probe(1, include_derivation=False)
        with self.assertRaisesRegex(ops.GateError, "phase6_derivation_receipt_recipes_required"):
            ops.Session.collect(probe)
        self.assertEqual(probe.seen, [])




    def test_actual_one_row_open_session_installs_host_admission_and_closed_row_lookup(self):
        with tempfile.TemporaryDirectory() as temp:
            request, req_path, approval_path = Phase4StageSubmitOperationsContractTests._valid_host_ab_request(Path(temp), 1)
            digest = rewrite_gate(request, req_path, approval_path)
            constructed = []
            def adapter_factory(*args):
                adapter = FakeAdapter(*args)
                constructed.append(adapter)
                return adapter
            session = ops.open_session(req_path, approval_path, digest, request["evidence"]["directory"],
                adapter_factory=adapter_factory, source_reader=lambda _root: request["source"],
                wall_clock=lambda: 1795478400.0)
            self.assertEqual(len(constructed), 1)
            self.assertTrue(session._phase15_ab_host_admitted)
            self.assertEqual(session._job_run(0), request["experiment"]["plan"]["jobRuns"][0])
            with self.assertRaisesRegex(ops.GateError, "approved_one_or_three_job_run_matrix_required"):
                session._job_run(1)
            self.assertFalse(session.external_calls_started)

if __name__ == "__main__": unittest.main()
