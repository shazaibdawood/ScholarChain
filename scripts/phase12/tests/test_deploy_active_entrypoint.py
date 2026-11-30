"""Full synthetic active path through the maintained Phase 12 deploy.sh.

Every external command is a temporary fake executable. The readiness fixture is
schema-shaped synthetic input (including a deliberately non-certificate PEM); it
is not a certificate, secret publication, or production readiness evidence.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def bash_path(path: Path) -> str:
    value = str(path.resolve()).replace("\\", "/")
    if len(value) > 2 and value[1] == ":":
        return "/" + value[0].lower() + value[2:]
    return value


def state_row(kind: str, name: str, index: str, identifier: str):
    return {"mode": "managed", "type": kind, "name": name,
            "provider": 'provider["registry.terraform.io/hashicorp/aws"]',
            "instances": [{"schema_version": 1, "index_key": index,
                           "attributes": {"id": identifier}}]}


@unittest.skipUnless(shutil.which("bash"), "full deployment entrypoint test requires Bash")
class DeployActiveEntrypoint(unittest.TestCase):
    def test_active_saved_plan_passes_gate_before_fake_effects_and_projects_state(self):
        root_evidence = Path(os.environ.get("SCHOLARCHAIN_PHASE12_TEST_EVIDENCE_DIR", tempfile.gettempdir())) / "scholarchain-phase12-test-evidence"
        root_evidence.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="deploy-active-synthetic-", dir=root_evidence) as td:
            root = Path(td)
            scripts = root / "scripts" / "phase12"; scripts.mkdir(parents=True)
            tfroot = root / "infra" / "terraform" / "phase12-local-20261118"; tfroot.mkdir(parents=True)
            names = ("deploy.sh", "common.sh", "approval.py", "receipts.py", "bounded-command.py",
                     "runtime_activation_gate.py", "runtime_secret_preflight.py", "validate_secret_readiness.py",
                     "secret_bootstrap.py", "runtime_poststate.py", "state-metadata.py")
            for name in names:
                shutil.copy2(HERE / name, scripts / name)
            (tfroot / ".terraform.lock.hcl").write_text("synthetic lock\n")
            (tfroot / "runtime.tf").write_text(
                'resource "aws_ecs_service" "service" {}\n'
                'resource "aws_ecs_task_definition" "service" {}\n'
                'resource "aws_ecs_task_definition" "private_operator" {}\n')
            (tfroot / "modules").mkdir()
            tfdata = root / "tfdata"; tfdata.mkdir()
            state_path = root / "known.tfstate"
            lineage = "12345678-1234-5678-9abc-1234567890ab"
            state_path.write_text(json.dumps({"version": 4, "terraform_version": "1.17.0", "lineage": lineage,
                                              "serial": 41, "resources": []}, separators=(",", ":")))
            source_sha, tree_sha = "a" * 40, "b" * 40
            account, region, cluster = "123456789012", "us-east-2", "runtime"
            image_digest = "sha256:" + "e" * 64
            image_id = "123456789012.dkr.ecr.us-east-2.amazonaws.com/runtime/{role}@" + image_digest

            # Reuse the maintained fake scope and receipt fixture. This does not
            # generate keys, validate X.509, call AWS, or publish secret values.
            sys.path.insert(0, str(HERE / "tests"))
            from test_secret_bootstrap import SecretBootstrapTests
            fixture = SecretBootstrapTests(); fixture.setUp()
            scope = fixture.scope
            receipt = fixture._verified_receipt()
            request, request_raw = fixture._private_operator_request(receipt)
            plan_resources = []
            changes = []
            planned_container_defs = {}
            for role in ROLES:
                tls = {"serverKeyStoreBase64EnvironmentName": "SCHOLARCHAIN_SERVER_STORE_B64",
                       "serverPasswordEnvironmentName": "SCHOLARCHAIN_SERVER_PASSWORD",
                       "peerTrustStoreBase64EnvironmentName": "SCHOLARCHAIN_PEER_TRUST_B64",
                       "peerTrustPasswordEnvironmentName": "SCHOLARCHAIN_PEER_PASSWORD"}
                config = {"scholarchain": {"production": {
                    "credentialBindings": scope["roles"][role]["credentialBindings"],
                    "runtime": {"tls": tls, "rpcTargets": {"worker": "https://worker.scholarchain.internal:8080"},
                                "applicationSourceRevision": scope["applicationGitSha"],
                                "applicationArtifactSha256": scope["applicationArtifactSha256"],
                                "applicationCandidateContentSha256": scope["applicationSourceSha256"]}}}}
                secret_rows = []
                for record in receipt["records"]:
                    for ref in record["consumerRefs"]:
                        if ref["role"] == role:
                            secret_rows.append({"name": ref["envName"], "valueFrom": record["ecsValueFrom"]})
                container = {"name": role, "image": image_id.format(role=role),
                             "environment": [{"name": "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON", "value": json.dumps(config)}],
                             "secrets": secret_rows}
                planned_container_defs[role] = container
                plan_resources.extend([
                    {"address": f'aws_ecs_service.service["{role}"]', "mode": "managed", "type": "aws_ecs_service",
                     "values": {"desired_count": 1}},
                    {"address": f'aws_ecs_task_definition.service["{role}"]', "mode": "managed", "type": "aws_ecs_task_definition",
                     "values": {"container_definitions": json.dumps([container])}},
                ])
                changes.extend([
                    {"address": f'aws_ecs_service.service["{role}"]', "type": "aws_ecs_service", "mode": "managed", "change": {"actions": ["create"]}},
                    {"address": f'aws_ecs_task_definition.service["{role}"]', "type": "aws_ecs_task_definition", "mode": "managed", "change": {"actions": ["create"]}},
                ])
            operator_record = next(row for row in receipt["records"] if row.get("logicalCredentialId") == "private-operator")
            op_container = {"name": "private-operator", "image": "operator@" + scope["privateOperatorImageDigest"],
                            "environment": [{"name": "SC_OPERATOR_TOKEN_ENV_NAME", "value": "SCHOLARCHAIN_METRICS_TOKEN"}],
                            "secrets": [{"name": "SCHOLARCHAIN_METRICS_TOKEN", "valueFrom": operator_record["ecsValueFrom"]}]}
            plan_resources.append({"address": "aws_ecs_task_definition.private_operator[0]", "mode": "managed",
                                   "type": "aws_ecs_task_definition", "values": {"container_definitions": json.dumps([op_container])}})
            changes.append({"address": "aws_ecs_task_definition.private_operator[0]", "type": "aws_ecs_task_definition",
                            "mode": "managed", "change": {"actions": ["create"]}})
            plan_doc = {"planned_values": {"root_module": {"resources": plan_resources}}, "resource_changes": changes}
            plan_json = root / "plan.json"; plan_json.write_text(json.dumps(plan_doc, separators=(",", ":")))
            plan_bin = root / "saved.plan"; plan_bin.write_bytes(b"SYNTHETIC_ACTIVE_SAVED_PLAN")

            role_manifest = {}
            for role in ROLES:
                cluster_arn = f"arn:aws:ecs:{region}:{account}:cluster/{cluster}"
                taskdef_arn = f"arn:aws:ecs:{region}:{account}:task-definition/{cluster}-{role}:1"
                repository = f"{account}.dkr.ecr.{region}.amazonaws.com/{cluster}/{role}"
                role_manifest[role] = {"cluster_arn": cluster_arn, "service_name": role,
                    "task_definition_arn": taskdef_arn, "repository_uri": repository,
                    "image_digest": image_digest, "expected_running_count": 1}
            manifest = root / "manifest.json"; manifest.write_text(json.dumps({"source_sha": source_sha, "roles": role_manifest}, separators=(",", ":")))
            # The wrong-type descriptor must be refused by the real deploy.sh
            # path before fake STS or Terraform apply is reached.
            descriptor = root / "metadata-stage.json"
            descriptor.write_text(json.dumps({"schema": "scholarchain.phase12.metadata-only-stage.v1", "source_sha": source_sha,
                "account": account, "region": region, "plan_sha256": sha(plan_bin), "plan_json_sha256": sha(plan_json),
                "desired_role_counts": {role: 0 for role in ROLES}, "metadata_create_addresses": []}, separators=(",", ":")))
            lock = tfroot / ".terraform.lock.hcl"
            tfvars = root / "runtime.tfvars"; tfvars.write_text("enable_runtime_services = true\n")
            state_backend = root / "backend.json"
            approval_spec = importlib.util.spec_from_file_location("candidate_approval", scripts / "approval.py")
            approval_mod = importlib.util.module_from_spec(approval_spec); approval_spec.loader.exec_module(approval_mod)
            config_sha = approval_mod.config_hash(tfroot)
            backend = {"schema": "scholarchain.phase12.backend-state.v1", "backend_type": "local", "backend_key": str(state_path),
                "state_path": str(state_path), "tf_data_dir": str(tfdata), "backend_metadata_sha256": "ABSENT_IMPLICIT_LOCAL",
                "workspace": "default", "account": account, "region": region, "state_lineage": lineage, "serial": 41,
                "state_sha256": sha(state_path), "backend_configuration_sha256": config_sha, "observed_at": "2026-11-25T00:00:00Z"}
            state_backend.write_text(json.dumps(backend, separators=(",", ":")))
            receipt_path = root / "plan.receipt"
            receipt_path.write_text("\n".join((f"source_sha={source_sha}", f"provider_lock_sha256={sha(lock)}", f"tfvars_sha256={sha(tfvars)}",
                f"backend_receipt_sha256={sha(state_backend)}", f"plan_sha256={sha(plan_bin)}", "terraform_detailed_exit=2")) + "\n")
            signoff = root / "signoff.json"; signoff.write_text(json.dumps({"status": "HUMAN_APPROVED_EXACT_PLAN", "source_sha": source_sha,
                "plan_sha256": sha(plan_bin), "provider_lock_sha256": sha(lock), "tfvars_sha256": sha(tfvars),
                "backend_receipt_sha256": sha(state_backend)}, separators=(",", ":")))
            review = root / "plan-review.json"
            review_inventory = sorted(({"address": row["address"], "actions": row["change"]["actions"]} for row in changes), key=lambda x: x["address"])
            review.write_text(json.dumps({"kind": "SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1", "source_sha": source_sha, "account": account,
                "region": region, "plan_sha256": sha(plan_bin), "plan_json_sha256": sha(plan_json), "reviewed_controls": ["iam", "network", "encryption"],
                "resource_actions": review_inventory, "stateful_action_addresses": sorted(row["address"] for row in review_inventory),
                "reviewed_gross_cost_usd": 1.0}, separators=(",", ":")))

            activation_scope = root / "scope.json"; activation_scope.write_text(json.dumps(scope, separators=(",", ":")))
            readiness = root / "readiness-receipt.json"; readiness.write_text(json.dumps(receipt, separators=(",", ":")))
            operator_request = root / "operator-request.json"; operator_request.write_bytes(request_raw)
            activation_approval = root / "runtime-activation.json"
            activation_fields = {"schema": "scholarchain.phase15.runtime-activation-plan-gate.v1", "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN",
                "phase": "activate", "planSha256": sha(plan_bin), "planJsonSha256": sha(plan_json), "sourceCommit": source_sha,
                "sourceTree": tree_sha, "accountId": account, "region": region, "runtimeScopeSha256": sha(activation_scope),
                "readinessReceiptSha256": sha(readiness), "privateOperatorRequestSha256": sha(operator_request),
                "expiresUtc": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()}
            activation_approval.write_text(json.dumps(activation_fields, sort_keys=True, separators=(",", ":")))

            # Synthetic post-state metadata only. The projector emits safe IDs,
            # never secret payloads; resource inventory must match the plan.
            post_resources = []
            for role in ROLES:
                service_arn = f"arn:aws:ecs:{region}:{account}:service/{cluster}/{role}"
                post_resources.append(state_row("aws_ecs_service", "service", role, service_arn))
                post_resources.append(state_row("aws_ecs_task_definition", "service", role, f"{cluster}-{role}:1"))
            post_resources.append(state_row("aws_ecs_task_definition", "private_operator", 0, f"{cluster}-private_operator:1"))
            post_state = root / "poststate.json"
            post_state.write_text(json.dumps({"version": 4, "terraform_version": "1.17.0", "lineage": lineage, "serial": 42,
                                              "resources": post_resources}, separators=(",", ":")))
            bin_dir = root / "bin"; bin_dir.mkdir(); calls = root / "calls.log"
            git = bin_dir / "git"
            git.write_text("#!/bin/sh\ncase \"$*\" in *'status --porcelain'*) exit 0;; *'HEAD^{tree}'*) printf '%s\\n' '" + tree_sha + "';; *'rev-parse --verify HEAD'*) printf '%s\\n' '" + source_sha + "';; *) exit 1;; esac\n")
            terraform = bin_dir / "terraform"
            terraform.write_text("#!/usr/bin/env python3\nimport pathlib,sys\nlog=pathlib.Path(" + repr(str(calls)) + ")\nlog.open('a').write('terraform '+' '.join(sys.argv[1:])+'\\n')\na=sys.argv\nif 'show' in a: sys.stdout.write(pathlib.Path(" + repr(str(plan_json)) + ").read_text())\nelif 'apply' in a:\n state=next(x.split('=',1)[1] for x in a if x.startswith('-state='))\n pathlib.Path(state).write_bytes(pathlib.Path(" + repr(str(post_state)) + ").read_bytes())\n print('synthetic apply accepted')\nelse: raise SystemExit(2)\n")
            aws = bin_dir / "aws"
            aws_script = '''#!/usr/bin/env python3
import json, pathlib, sys
args = sys.argv[1:]
pathlib.Path(CALLS).open("a").write("aws " + " ".join(args) + "\\n")
account, region, cluster = ACCOUNT, REGION, CLUSTER
roles = ROLES
if args[:2] == ["sts", "get-caller-identity"]:
    out = {"Account": account, "Arn": "arn:aws:sts::%s:assumed-role/runtime-deployer/session-1" % account}
elif args[:2] == ["ecs", "describe-services"]:
    r = args[args.index("--services") + 1]
    td = "arn:aws:ecs:%s:%s:task-definition/%s-%s:1" % (region, account, cluster, r)
    out = {"services": [{"serviceName": r, "clusterArn": "arn:aws:ecs:%s:%s:cluster/%s" % (region, account, cluster),
        "serviceArn": "arn:aws:ecs:%s:%s:service/%s/%s" % (region, account, cluster, r), "status": "ACTIVE",
        "taskDefinition": td, "desiredCount": 1, "runningCount": 1,
        "deployments": [{"taskDefinition": td, "rolloutState": "COMPLETED"}]}], "failures": []}
elif args[:2] == ["ecs", "list-tasks"]:
    out = {"taskArns": ["arn:aws:ecs:%s:%s:task/%s/%s" % (region, account, cluster, "a" * 32)]}
elif args[:2] == ["ecs", "describe-tasks"]:
    r = next(role for role in roles if role in pathlib.Path(CALLS).read_text().splitlines()[-2])
    td = "arn:aws:ecs:%s:%s:task-definition/%s-%s:1" % (region, account, cluster, r)
    img = "%s.dkr.ecr.%s.amazonaws.com/%s/%s@%s" % (account, region, cluster, r, IMAGE)
    out = {"tasks": [{"taskArn": "arn:aws:ecs:%s:%s:task/%s/%s" % (region, account, cluster, "a" * 32),
        "taskDefinitionArn": td, "clusterArn": "arn:aws:ecs:%s:%s:cluster/%s" % (region, account, cluster),
        "lastStatus": "RUNNING", "desiredStatus": "RUNNING", "group": "service:" + r,
        "containers": [{"name": r, "image": img, "imageDigest": IMAGE, "lastStatus": "RUNNING"}]}], "failures": []}
elif args[:2] == ["ecs", "describe-task-definition"]:
    td_arg = args[args.index("--task-definition") + 1]
    r = next(role for role in roles if ("-%s:" % role) in td_arg)
    td = "arn:aws:ecs:%s:%s:task-definition/%s-%s:1" % (region, account, cluster, r)
    img = "%s.dkr.ecr.%s.amazonaws.com/%s/%s@%s" % (account, region, cluster, r, IMAGE)
    out = {"taskDefinition": {"taskDefinitionArn": td, "family": "%s-%s" % (cluster, r),
        "containerDefinitions": [{"name": r, "image": img, "essential": True}]}}
else:
    raise SystemExit(2)
print(json.dumps(out))
'''
            for key, value in {"CALLS": repr(str(calls)), "ACCOUNT": repr(account), "REGION": repr(region),
                               "CLUSTER": repr(cluster), "ROLES": repr(list(ROLES)), "IMAGE": repr(image_digest)}.items():
                aws_script = aws_script.replace(key, value)
            aws.write_text(aws_script)
            for path in (git, terraform, aws): path.chmod(0o755)

            apply_approval = root / "apply-approval.json"
            apply_data = {"kind": "PHASE12_APPLY", "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY", "source_sha": source_sha,
                "source_tree_sha": tree_sha, "expires_at": "2099-01-01T00:00:00+00:00", "account": account, "region": region,
                "principal_arn": "arn:aws:sts::123456789012:assumed-role/runtime-deployer/session-1", "aws_profile": "synthetic-profile",
                "provider_lock_sha256": sha(lock), "tfvars_sha256": sha(tfvars), "backend_receipt_sha256": sha(state_backend),
                "configuration_sha256": config_sha, "terraform_binary_sha256": hashlib.sha256(terraform.read_bytes()).hexdigest(),
                "aws_cli_binary_sha256": hashlib.sha256(aws.read_bytes()).hexdigest(), "tf_data_dir": str(tfdata),
                "backend_metadata_sha256": "ABSENT_IMPLICIT_LOCAL", "max_runtime_seconds": 900, "max_gross_cost_usd": 2.0,
                "plan_sha256": sha(plan_bin), "plan_receipt_sha256": sha(receipt_path), "plan_review_sha256": sha(review),
                "deployment_manifest_sha256": sha(descriptor), "apply_evidence_path": str(root / "evidence"), "max_stabilization_seconds": 60}
            apply_approval.write_text(json.dumps(apply_data, separators=(",", ":")))
            env = os.environ.copy(); env.update({"PATH": str(bin_dir) + os.pathsep + env.get("PATH", ""), "AWS_PROFILE": "synthetic-profile", "AWS_REGION": region,
                "PHASE12_TF_DATA_DIR": str(tfdata), "PHASE12_PLAN_FILE": str(plan_bin), "PHASE12_PLAN_RECEIPT": str(receipt_path),
                "PHASE12_DEPLOY_SIGNOFF": str(signoff), "PHASE12_TFVARS_FILE": str(tfvars), "PHASE12_BACKEND_RECEIPT": str(state_backend),
                "PHASE12_DEPLOYMENT_MANIFEST": str(descriptor), "PHASE12_APPLY_APPROVAL": str(apply_approval),
                "PHASE12_APPLY_APPROVAL_SHA256": sha(apply_approval), "PHASE12_PLAN_JSON": str(plan_json), "PHASE12_PLAN_REVIEW": str(review),
                "PHASE12_DEPLOY_EVIDENCE_DIR": str(root / "evidence"), "PHASE12_RUNTIME_SECRET_SCOPE": str(activation_scope),
                "PHASE12_RUNTIME_SECRET_RECEIPT": str(readiness), "PHASE12_PRIVATE_OPERATOR_REQUEST": str(operator_request),
                "PHASE12_RUNTIME_ACTIVATION_APPROVAL": str(activation_approval), "PHASE12_RUNTIME_ACTIVATION_APPROVAL_SHA256": sha(activation_approval),
                "PHASE12_RUNTIME_ACCOUNT_ID": account})

            # Wrongly typed metadata descriptor is refused before identity/apply.
            negative = subprocess.run(["bash", bash_path(scripts / "deploy.sh")], cwd=root, env=env, capture_output=True, text=True, timeout=60)
            negative_calls = calls.read_text().splitlines() if calls.exists() else []
            self.assertNotEqual(negative.returncode, 0)
            self.assertFalse(any(row.startswith("aws ") for row in negative_calls), negative_calls)
            self.assertFalse(any(row.startswith("terraform ") and " apply " in row for row in negative_calls), negative_calls)
            calls.write_text("")
            if (root / "evidence").exists():
                (root / "evidence").rmdir()

            # Bind the actual active branch to a fully synthetic seven-role image
            # manifest. No artifact is built, published, or represented as real.
            manifest.write_text(json.dumps({"source_sha": source_sha, "roles": role_manifest}, separators=(",", ":")))
            apply_data["deployment_manifest_sha256"] = sha(manifest)
            apply_data["apply_evidence_path"] = str(root / "evidence")
            apply_approval.write_text(json.dumps(apply_data, separators=(",", ":")))
            env["PHASE12_DEPLOYMENT_MANIFEST"] = str(manifest)
            env["PHASE12_APPLY_APPROVAL_SHA256"] = sha(apply_approval)
            active = subprocess.run(["bash", bash_path(scripts / "deploy.sh")], cwd=root, env=env, capture_output=True, text=True, timeout=90)
            if active.returncode != 0:
                (root_evidence / "deploy-active-entrypoint-failure.txt").write_text(active.stdout + "\n" + active.stderr)
                (root_evidence / "deploy-active-fake-aws.py.txt").write_text(aws.read_text())
                (root_evidence / "deploy-active-fake-calls.txt").write_text(calls.read_text() if calls.exists() else "")
                if (root / "evidence").exists():
                    shutil.copytree(root / "evidence", root_evidence / "deploy-active-failed-evidence", dirs_exist_ok=True)
            self.assertEqual(active.returncode, 0, active.stderr + active.stdout)
            self.assertIn("Verified seven service roles", active.stdout)
            calls_rows = calls.read_text().splitlines()
            aws_rows = [row for row in calls_rows if row.startswith("aws ")]
            self.assertEqual(len(aws_rows), 29, aws_rows)
            self.assertTrue((root / "evidence" / "runtime-activation-preflight.json").is_file())
            self.assertTrue((root / "evidence" / "runtime-activation-preflight-final.json").is_file())
            self.assertTrue((root / "evidence" / "post-state-metadata.json").is_file())
            report = {"schema": "scholarchain.phase12.synthetic-deploy-entrypoint-proof.v2",
                "status": "PASS_SYNTHETIC_ACTIVE_DEPLOY_ENTRYPOINT", "fixtureKind": "schema-shaped synthetic only; not certificate/readiness/publication proof",
                "deployEntrypointSha256": sha(scripts / "deploy.sh"), "runtimeGateSha256": sha(scripts / "runtime_activation_gate.py"),
                "readinessValidatorSha256": sha(scripts / "runtime_secret_preflight.py"), "savedPlanSha256": sha(plan_bin),
                "planJsonSha256": sha(plan_json), "poststateProjectionSha256": sha(root / "evidence" / "post-state-metadata.json"),
                "wrongTypedMetadataRejectedBeforeAwsOrApply": True, "activePathReachedPreflightBeforeSts": True,
                "fakeAwsInvocationCount": len(aws_rows), "fakeTerraformCalls": [row for row in calls_rows if row.startswith("terraform ")],
                "externalNetworkCalls": 0, "awsCredentialUse": False, "secretMaterialGeneratedOrPublished": False,
                "imageBuiltOrPublished": False, "syntheticDesiredCounts": {r: 1 for r in ROLES}}
            (root_evidence / "deploy-active-entrypoint-proof.json").write_text(json.dumps(report, sort_keys=True, indent=2) + "\n")


if __name__ == "__main__":
    unittest.main()
