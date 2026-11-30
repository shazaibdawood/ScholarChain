from __future__ import annotations
import hashlib
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parents[1]
MODULE = HERE / "runtime_poststate.py"
spec = importlib.util.spec_from_file_location("runtime_poststate", MODULE)
runtime_poststate = importlib.util.module_from_spec(spec); spec.loader.exec_module(runtime_poststate)
spec = importlib.util.spec_from_file_location("runtime_activation_gate", HERE / "runtime_activation_gate.py")
gate = importlib.util.module_from_spec(spec); spec.loader.exec_module(gate)
BASE = HERE
spec = importlib.util.spec_from_file_location("phase12_approval", BASE / "approval.py")
approval = importlib.util.module_from_spec(spec); spec.loader.exec_module(approval)
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
SECRET_SENTINEL = "SYNTHETIC-SECRET-MUST-NOT-LEAK-4817"


def plan(count=0, extras=()):
    resources = [
        {"address": f'aws_ecs_service.service["{role}"]', "mode": "managed", "type": "aws_ecs_service",
         "values": {"desired_count": count}}
        for role in ROLES
    ]
    resources.extend(extras)
    return {"planned_values": {"root_module": {"resources": resources}}, "resource_changes": []}


def state_doc(serial, lineage, resources):
    return {"version": 4, "terraform_version": "1.17.0", "serial": serial, "lineage": lineage,
            "outputs": {"secret": {"value": SECRET_SENTINEL}}, "resources": resources,
            "check_results": [{"value": SECRET_SENTINEL}]}


def state_resource(kind, name, identifier, arn=None, module=None):
    attributes = {"id": identifier, "value": SECRET_SENTINEL}
    if arn: attributes["arn"] = arn
    result = {"mode": "managed", "type": kind, "name": name, "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
              "instances": [{"schema_version": 1, "attributes": attributes}]}
    if module is not None: result["module"] = module
    return result


def generic_apply_cli(root, plan_bin, plan_json, source_sha, tree_sha, metadata_stage=False):
    tf_root = root / "terraform"; tf_root.mkdir(exist_ok=True)
    (tf_root / "main.tf").write_text('resource "aws_ecs_service" "service" {}\n')
    lock = root / "lock.hcl"; lock.write_text("synthetic provider lock\n")
    tfvars = root / "runtime.tfvars"; tfvars.write_text('enable_runtime_services = false\n')
    terraform = root / "terraform.exe"; terraform.write_bytes(b"synthetic-terraform-binary")
    aws = root / "aws.exe"; aws.write_bytes(b"synthetic-aws-binary")
    state = root / "existing.tfstate"; state.write_text('{"synthetic":true}')
    tfdata = root / "tfdata"; tfdata.mkdir(exist_ok=True)
    backend_path = root / "backend.json"
    config_sha = approval.config_hash(tf_root)
    backend = {"schema":"scholarchain.phase12.backend-state.v1", "backend_type":"local",
               "backend_key":str(state), "state_path":str(state), "tf_data_dir":str(tfdata),
               "backend_metadata_sha256":"ABSENT_IMPLICIT_LOCAL", "workspace":"default",
               "account":"123456789012", "region":"us-east-2", "state_lineage":"12345678-1234-5678-9abc-1234567890ab",
               "serial":41, "state_sha256":hashlib.sha256(state.read_bytes()).hexdigest(),
               "backend_configuration_sha256":config_sha, "observed_at":"2026-11-25T00:00:00Z"}
    backend_path.write_text(json.dumps(backend, separators=(",", ":")))
    receipt = root / "plan.receipt"; receipt.write_text("synthetic exact-plan receipt\n")
    manifest = root / "deployment-manifest.json"
    rows = {role:{"cluster_arn":"arn:aws:ecs:us-east-2:123456789012:cluster/runtime",
                  "task_definition_arn":f"arn:aws:ecs:us-east-2:123456789012:task-definition/runtime-{role}:1",
                  "repository_uri":f"123456789012.dkr.ecr.us-east-2.amazonaws.com/runtime/{role}"} for role in ROLES}
    plan_doc = json.loads(plan_json.read_text())
    if metadata_stage:
        creates = sorted(row["address"] for row in plan_doc.get("resource_changes", [])
                         if row.get("type") == "aws_secretsmanager_secret" and row.get("change", {}).get("actions") == ["create"])
        manifest_doc = {"schema":"scholarchain.phase12.metadata-only-stage.v1", "source_sha":source_sha,
            "account":"123456789012", "region":"us-east-2", "plan_sha256":hashlib.sha256(plan_bin.read_bytes()).hexdigest(),
            "plan_json_sha256":hashlib.sha256(plan_json.read_bytes()).hexdigest(),
            "desired_role_counts":{role:0 for role in ROLES}, "metadata_create_addresses":creates}
    else:
        manifest_doc = {"source_sha":source_sha,"roles":rows}
    manifest.write_text(json.dumps(manifest_doc, separators=(",", ":")))
    changes = plan_json.read_text()
    plan_doc = json.loads(changes)
    inventory = sorted(({"address":row["address"],"actions":row["change"]["actions"]} for row in plan_doc["resource_changes"]), key=lambda row:(row["address"],row["actions"]))
    review = root / "plan-review.json"
    review.write_text(json.dumps({"kind":"SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1", "source_sha":source_sha,
        "account":"123456789012", "region":"us-east-2", "plan_sha256":hashlib.sha256(plan_bin.read_bytes()).hexdigest(),
        "plan_json_sha256":hashlib.sha256(plan_json.read_bytes()).hexdigest(),
        "reviewed_controls":["iam","network","encryption"], "resource_actions":inventory,
        "stateful_action_addresses":sorted(row["address"] for row in inventory if row["actions"] not in (["no-op"],["read"])),
        "reviewed_gross_cost_usd":1.0}, separators=(",", ":")))
    evidence = root / "apply-evidence"
    document = {"kind":"PHASE12_APPLY", "status":"HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY",
        "source_sha":source_sha, "source_tree_sha":tree_sha,
        "expires_at":"2099-01-01T00:00:00+00:00", "account":"123456789012", "region":"us-east-2",
        "principal_arn":"arn:aws:iam::123456789012:role/runtime-deployer", "aws_profile":"synthetic-profile",
        "provider_lock_sha256":hashlib.sha256(lock.read_bytes()).hexdigest(),
        "tfvars_sha256":hashlib.sha256(tfvars.read_bytes()).hexdigest(),
        "backend_receipt_sha256":hashlib.sha256(backend_path.read_bytes()).hexdigest(),
        "configuration_sha256":config_sha, "terraform_binary_sha256":hashlib.sha256(terraform.read_bytes()).hexdigest(),
        "aws_cli_binary_sha256":hashlib.sha256(aws.read_bytes()).hexdigest(), "tf_data_dir":str(tfdata),
        "backend_metadata_sha256":"ABSENT_IMPLICIT_LOCAL", "max_runtime_seconds":900, "max_gross_cost_usd":2.0,
        "plan_sha256":hashlib.sha256(plan_bin.read_bytes()).hexdigest(),
        "plan_receipt_sha256":hashlib.sha256(receipt.read_bytes()).hexdigest(),
        "plan_review_sha256":hashlib.sha256(review.read_bytes()).hexdigest(),
        "deployment_manifest_sha256":hashlib.sha256(manifest.read_bytes()).hexdigest(),
        "apply_evidence_path":str(evidence), "max_stabilization_seconds":60}
    approval_path = root / "apply-approval.json"; approval_path.write_text(json.dumps(document, separators=(",", ":")))
    argv = [sys.executable, str(BASE / "approval.py"), "--mode", "apply", "--preflight",
        "--approval", str(approval_path), "--approval-sha256", hashlib.sha256(approval_path.read_bytes()).hexdigest(),
        "--source-sha", source_sha, "--source-tree-sha", tree_sha, "--region", "us-east-2", "--profile", "synthetic-profile",
        "--tf-data-dir", str(tfdata), "--tf-root", str(tf_root), "--lock", str(lock), "--tfvars", str(tfvars),
        "--backend", str(backend_path), "--terraform", str(terraform), "--aws-cli", str(aws), "--evidence-path", str(evidence),
        "--plan", str(plan_bin), "--plan-receipt", str(receipt), "--plan-json", str(plan_json),
        "--plan-review", str(review), "--manifest", str(manifest)]
    result = subprocess.run(argv, capture_output=True, text=True, timeout=15, check=False)
    return result, {"state":state, "backend":backend_path, "manifest":manifest, "approval":approval_path, "argv":argv}


class RuntimePoststateIntegration(unittest.TestCase):
    def test_zero_task_prerequisite_descriptor_binds_neptune_and_rejects_secret_values_or_active_counts(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            planned = []
            for role in ROLES:
                planned.append({"address":f'aws_ecs_service.service["{role}"]',"mode":"managed","type":"aws_ecs_service","values":{"desired_count":0}})
                container = {"name":role,"image":"synthetic.invalid/test","secrets":[],"environment":[]}
                planned.append({"address":f'aws_ecs_task_definition.service["{role}"]',"mode":"managed","type":"aws_ecs_task_definition","values":{"container_definitions":json.dumps([container])}})
            prereq = ["aws_neptune_cluster.main[0]", "aws_neptune_cluster_instance.main[0]", "aws_vpc_endpoint.s3", "aws_vpc_endpoint.dynamodb"]
            prereq += [f'aws_vpc_endpoint.interface["{key}"]' for key in ("ecr.api","ecr.dkr","logs","secretsmanager","sqs","s3vectors","bedrock","bedrock-runtime","states")]
            changes = []
            for address in prereq:
                kind = address.split(".",1)[0]
                planned.append({"address":address,"mode":"managed","type":kind,"values":{}})
                changes.append({"address":address,"mode":"managed","type":kind,"change":{"actions":["create"]}})
            plan_doc = {"planned_values":{"root_module":{"resources":planned}},"resource_changes":changes}
            plan_path = root / "plan.json"; plan_path.write_text(json.dumps(plan_doc,separators=(",",":")))
            plan_bin = root / "plan.bin"; plan_bin.write_bytes(b"synthetic-approved-plan")
            descriptor_doc = {"schema":"scholarchain.phase12.zero-task-prerequisite-stage.v1","source_sha":"a"*40,
                "account":"123456789012","region":"us-east-2","plan_sha256":hashlib.sha256(plan_bin.read_bytes()).hexdigest(),
                "plan_json_sha256":hashlib.sha256(plan_path.read_bytes()).hexdigest(),"desired_role_counts":{role:0 for role in ROLES},
                "metadata_create_addresses":[],"prerequisite_create_addresses":sorted(prereq)}
            descriptor = root / "stage.json"; descriptor.write_text(json.dumps(descriptor_doc,separators=(",",":")))
            approval.verify_manifest_target(descriptor,"a"*40,"123456789012","us-east-2",descriptor_doc["plan_sha256"],plan_path)
            self.assertEqual(gate.detect_activation(plan_path,descriptor),"METADATA_CREATE_ZERO_TASKS")
            self.assertNotIn("endpoint", planned[0]["values"])

            bad = json.loads(json.dumps(plan_doc))
            bad["resource_changes"].append({"address":"aws_secretsmanager_secret_version.runtime[0]","type":"aws_secretsmanager_secret_version","change":{"actions":["create"]}})
            plan_path.write_text(json.dumps(bad,separators=(",",":")))
            descriptor_doc["plan_json_sha256"] = hashlib.sha256(plan_path.read_bytes()).hexdigest(); descriptor.write_text(json.dumps(descriptor_doc,separators=(",",":")))
            with self.assertRaisesRegex(approval.Invalid,"secret value or version"):
                approval.verify_manifest_target(descriptor,"a"*40,"123456789012","us-east-2",descriptor_doc["plan_sha256"],plan_path)

            operator = json.loads(json.dumps(plan_doc))
            operator["planned_values"]["root_module"]["resources"].append({"address":"aws_ecs_task_definition.private_operator[0]","mode":"managed","type":"aws_ecs_task_definition","values":{}})
            plan_path.write_text(json.dumps(operator,separators=(",",":")))
            descriptor_doc["plan_json_sha256"] = hashlib.sha256(plan_path.read_bytes()).hexdigest(); descriptor.write_text(json.dumps(descriptor_doc,separators=(",",":")))
            with self.assertRaisesRegex(approval.Invalid,"private operator must remain disabled"):
                approval.verify_manifest_target(descriptor,"a"*40,"123456789012","us-east-2",descriptor_doc["plan_sha256"],plan_path)

            active = json.loads(json.dumps(plan_doc)); active["planned_values"]["root_module"]["resources"][0]["values"]["desired_count"] = 1
            plan_path.write_text(json.dumps(active,separators=(",",":")))
            descriptor_doc["plan_json_sha256"] = hashlib.sha256(plan_path.read_bytes()).hexdigest(); descriptor.write_text(json.dumps(descriptor_doc,separators=(",",":")))
            with self.assertRaisesRegex(approval.Invalid,"desired-zero"):
                approval.verify_manifest_target(descriptor,"a"*40,"123456789012","us-east-2",descriptor_doc["plan_sha256"],plan_path)

    def test_generic_existing_state_plan_and_apply_authority_accepts_v1_route(self):
        backend_schema = "scholarchain.phase12.backend-state.v1"
        existing_plan = {"kind": "PHASE12_PLAN", "status": "HUMAN_APPROVED_PLAN_ONLY", "max_runtime_seconds": 600}
        policy = approval.validate_plan_authority(existing_plan, "plan", backend_schema)
        self.assertFalse(policy["first_use"])
        self.assertFalse(policy["refresh"])
        apply_doc = {"kind": "PHASE12_APPLY", "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY", "max_runtime_seconds": 900}
        apply_policy = approval.validate_plan_authority(apply_doc, "apply", backend_schema)
        self.assertFalse(apply_policy["first_use"])
        self.assertFalse(apply_policy["refresh"])
        # The first-use-only guard is a separate route and is not part of this contract.

    def test_known_state_runtime_preflight_flows_to_fake_exact_plan_apply_boundary(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); plan_bin = root / "approved.tfplan"; plan_bin.write_bytes(b"synthetic-exact-plan")
            plan_json = root / "plan.json"; plan_json.write_text(json.dumps(plan(1), separators=(",", ":")))
            scope = root / "scope.json"; scope.write_text('{"synthetic":true}')
            receipt = root / "receipt.json"; receipt.write_text('{"synthetic":true}')
            request = root / "private-operator-request.json"; request.write_text('{"synthetic":true}')
            validator = root / "validator.py"; validator.write_text("# injected mock")
            approval_path = root / "activation.json"
            fields = {"schema": "scholarchain.phase15.runtime-activation-plan-gate.v1",
                      "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN", "phase": "activate",
                      "planSha256": hashlib.sha256(plan_bin.read_bytes()).hexdigest(),
                      "planJsonSha256": hashlib.sha256(plan_json.read_bytes()).hexdigest(),
                      "sourceCommit": "a"*40, "sourceTree": "b"*40, "accountId": "123456789012",
                      "region": "us-east-2", "runtimeScopeSha256": hashlib.sha256(scope.read_bytes()).hexdigest(),
                      "readinessReceiptSha256": hashlib.sha256(receipt.read_bytes()).hexdigest(),
                      "privateOperatorRequestSha256": hashlib.sha256(request.read_bytes()).hexdigest(),
                      "expiresUtc": "2099-01-01T00:00:00Z"}
            approval_path.write_text(json.dumps(fields, sort_keys=True, separators=(",", ":")))
            validator_calls = []
            def fake_readiness(argv, **kwargs):
                validator_calls.append((argv, kwargs))
                return SimpleNamespace(returncode=0, stdout='{"status":"ACTIVATION_READY_FOR_HUMAN_PLAN_REVIEW"}', stderr="")
            generic_result, generic_paths = generic_apply_cli(root, plan_bin, plan_json, "a"*40, "b"*40)
            gate_module_path = HERE / "runtime_activation_gate.py"
            gate_spec = importlib.util.spec_from_file_location("runtime_activation_gate", gate_module_path)
            gate = importlib.util.module_from_spec(gate_spec); gate_spec.loader.exec_module(gate)
            preflight = gate.run_gate(plan_bin=plan_bin, plan_json=plan_json, scope=scope, receipt=receipt,
                request=request, approval_path=approval_path,
                approval_sha=hashlib.sha256(approval_path.read_bytes()).hexdigest(), source_commit="a"*40,
                source_tree="b"*40, account_id="123456789012", region="us-east-2", validator=validator,
                runner=fake_readiness)
            backend = {"schema":"scholarchain.phase12.backend-state.v1", "backend_type":"local", "workspace":"default",
                       "state_path":str(root / "existing.tfstate"), "state_lineage":"12345678-1234-5678-9abc-1234567890ab",
                       "serial":41}
            fake_boundary = []
            def apply_saved_plan(argv, environment):
                fake_boundary.append((argv, environment))
                return 0
            if generic_result.returncode == 0 and preflight["status"] == "RUNTIME_ACTIVATION_PREFLIGHT_PASSED":
                self.assertEqual(apply_saved_plan(["terraform", "apply", "-state=" + str(generic_paths["state"]), str(plan_bin)],
                    {"AWS_PROFILE":"synthetic-profile", "AWS_REGION":"us-east-2", "planSha256":fields["planSha256"]}), 0)
            self.assertEqual(generic_result.returncode, 0, generic_result.stderr)
            self.assertEqual(generic_result.stdout.strip(), "900\t60")
            self.assertEqual(len(validator_calls), 1)
            self.assertEqual(len(fake_boundary), 1)
            argv, env = fake_boundary[0]
            self.assertEqual(argv[-1], str(plan_bin))
            self.assertIn("-state=" + backend["state_path"], argv)
            self.assertEqual(env["planSha256"], fields["planSha256"])
            self.assertEqual(preflight["planJsonSha256"], fields["planJsonSha256"])
            runtime_state_rows = []
            for role in ROLES:
                runtime_state_rows.append(state_resource("aws_ecs_service", "service",
                    f"arn:aws:ecs:us-east-2:123456789012:service/cluster/{role}",
                    f"arn:aws:ecs:us-east-2:123456789012:service/cluster/{role}"))
            for item, role in zip(runtime_state_rows, ROLES): item["instances"][0]["index_key"] = role
            generic_paths["state"].write_text(json.dumps(state_doc(42, backend["state_lineage"], runtime_state_rows)))
            post = runtime_poststate.verify(plan_json, generic_paths["backend"], generic_paths["state"],
                root / "runtime-poststate.json", HERE / "state-metadata.py")
            self.assertEqual(post["status"], "POSTSTATE_INVENTORY_VERIFIED")

    def test_runtime_refusal_and_invalid_generic_gate_never_reach_fake_boundary(self):
        self.assertRaises(approval.Invalid, approval.validate_plan_authority,
            {"kind":"PHASE12_FIRST_USE_PLAN","status":"HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY","max_runtime_seconds":500},
            "apply", "scholarchain.phase12.backend-state.v1")
        # Positive-gate API is covered above; a denied generic authority cannot call the boundary.
        boundary = []
        with self.assertRaises(approval.Invalid):
            authority = approval.validate_plan_authority({"kind":"PHASE12_APPLY","status":"HUMAN_APPROVED_PLAN_ONLY","max_runtime_seconds":900}, "apply", "scholarchain.phase12.backend-state.v1")
            if authority: boundary.append("apply")
        self.assertEqual(boundary, [])
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); plan_bin = root / "plan.bin"; plan_bin.write_bytes(b"plan")
            plan_json = root / "plan.json"; plan_json.write_text(json.dumps(plan(0)))
            valid, files = generic_apply_cli(root, plan_bin, plan_json, "e"*40, "f"*40)
            self.assertEqual(valid.returncode, 0, valid.stderr)
            document = json.loads(files["approval"].read_text())
            document["kind"] = "PHASE12_FIRST_USE_PLAN"
            document["status"] = "HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY"
            files["approval"].write_text(json.dumps(document, separators=(",", ":")))
            argv = list(files["argv"]); hash_arg = argv.index("--approval-sha256")
            argv[hash_arg + 1] = hashlib.sha256(files["approval"].read_bytes()).hexdigest()
            denied = subprocess.run(argv, capture_output=True, text=True, timeout=15, check=False)
            if denied.returncode == 0:
                boundary.append("apply")
            self.assertEqual(denied.returncode, 2)
            self.assertEqual(boundary, [])

    def test_preflight_rejects_unbounded_or_secret_version_plans(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); path = root / "plan.json"
            path.write_text(json.dumps(plan(0)))
            result = runtime_poststate.preflight(path)
            self.assertEqual(result["status"], "POSTSTATE_CAPACITY_PREFLIGHT_PASSED")
            path.write_text(json.dumps(plan(0, [{"address":"aws_secretsmanager_secret_version.values[0]", "type":"aws_secretsmanager_secret_version", "mode":"managed"}])))
            with self.assertRaisesRegex(runtime_poststate.Refused, "secret_version_resource_forbidden"):
                runtime_poststate.preflight(path)
            path.write_text(json.dumps(plan(0, [{"address":f"aws_s3_bucket.extra{i}", "type":"aws_s3_bucket", "mode":"managed"} for i in range(runtime_poststate.MAX_ROWS + 1)])))
            with self.assertRaisesRegex(runtime_poststate.Refused, "exceeds_projector_cap"):
                runtime_poststate.preflight(path)
            path.write_text(json.dumps(plan(0, [{"address":"aws_unconfigured_resource.bad[0]", "type":"aws_unconfigured_resource", "mode":"managed"}])))
            with self.assertRaisesRegex(runtime_poststate.Refused, "not_in_source_configuration"):
                runtime_poststate.expected_inventory(json.loads(path.read_text()), allowed_types={"aws_ecs_service"})
            secret = plan(0, [{"address":"aws_secretsmanager_secret.metadata[\"x\"]", "type":"aws_secretsmanager_secret", "mode":"managed", "values":{"secret_string":"opaque"}}])
            with self.assertRaisesRegex(runtime_poststate.Refused, "secret_value_or_version_attribute_forbidden"):
                runtime_poststate.expected_inventory(secret)

    def test_metadata_descriptor_cannot_authorize_active_or_expensive_prerequisite_plan(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); plan_bin = root / "plan.bin"; plan_bin.write_bytes(b"plan")
            physical = [(f"tls/{role}/SCHOLARCHAIN_TLS_SERVER_PASSWORD", f"scholarchain/test/{role}/TLS") for role in ROLES]
            physical.extend((f"tls/{role}/{env}", f"scholarchain/test/{role}/{env}") for role in ROLES for env in
                ("SCHOLARCHAIN_TLS_SERVER_STORE_B64", "SCHOLARCHAIN_TLS_PEER_TRUST_B64", "SCHOLARCHAIN_TLS_PEER_PASSWORD"))
            physical.append(("credential/private-operator", "scholarchain/test/credentials/private-operator"))
            metadata_rows = [{"address":f'module.runtime_secret_metadata.aws_secretsmanager_secret.metadata["{key}"]',
                              "type":"aws_secretsmanager_secret","mode":"managed","change":{"actions":["create"]}}
                             for key, _ in physical]
            active_plan = plan(1)
            active_plan["resource_changes"] = metadata_rows
            active_json = root / "active-plan.json"; active_json.write_text(json.dumps(active_plan))
            descriptor = {"schema":"scholarchain.phase12.metadata-only-stage.v1","source_sha":"a"*40,
                "account":"123456789012","region":"us-east-2","plan_sha256":hashlib.sha256(plan_bin.read_bytes()).hexdigest(),
                "plan_json_sha256":hashlib.sha256(active_json.read_bytes()).hexdigest(),
                "desired_role_counts":{role:0 for role in ROLES},"metadata_create_addresses":sorted(row["address"] for row in metadata_rows)}
            with self.assertRaisesRegex(approval.Invalid, "desired-zero"):
                approval.verify_metadata_stage_target(descriptor,"a"*40,"123456789012","us-east-2",
                    descriptor["plan_sha256"],active_json)
            mixed_plan = plan(0); mixed_plan["resource_changes"] = metadata_rows + [{
                "address":"aws_neptune_cluster.main[0]","type":"aws_neptune_cluster","mode":"managed","change":{"actions":["create"]}}]
            mixed_json = root / "mixed-plan.json"; mixed_json.write_text(json.dumps(mixed_plan))
            descriptor["plan_json_sha256"] = hashlib.sha256(mixed_json.read_bytes()).hexdigest()
            with self.assertRaisesRegex(approval.Invalid, "unapproved resource type or effect"):
                approval.verify_metadata_stage_target(descriptor,"a"*40,"123456789012","us-east-2",
                    descriptor["plan_sha256"],mixed_json)

    def test_post_projection_requires_exact_plan_inventory_lineage_serial_and_hides_values(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); lineage = "12345678-1234-5678-9abc-1234567890ab"
            address_resources = [
                {"address":f'aws_ecs_service.service["{role}"]', "mode":"managed", "type":"aws_ecs_service"}
                for role in ROLES
            ] + [{"address":"module.runtime_secret_metadata.aws_secretsmanager_secret.metadata[\"svc\"]", "mode":"managed", "type":"aws_secretsmanager_secret"}]
            plan_path = root / "plan.json"; plan_path.write_text(json.dumps({"planned_values":{"root_module":{"resources":address_resources}}}))
            state = root / "synthetic.tfstate"
            backend = root / "backend.json"; backend.write_text(json.dumps({"schema":"scholarchain.phase12.backend-state.v1","backend_type":"local","workspace":"default","backend_key":str(state),"state_path":str(state),"state_lineage":lineage,"serial":41}))
            secret_arn = "arn:aws:secretsmanager:us-east-2:123456789012:secret:runtime-AbCdEf"
            resources = []
            for role in ROLES:
                resources.append(state_resource("aws_ecs_service", "service", f"arn:aws:ecs:us-east-2:123456789012:service/cluster/{role}", f"arn:aws:ecs:us-east-2:123456789012:service/cluster/{role}"))
            # These role-indexed service rows are represented by Terraform's for_each key.
            for item, role in zip(resources, ROLES): item["instances"][0]["index_key"] = role
            secret_row = state_resource("aws_secretsmanager_secret", "metadata", secret_arn, secret_arn, "module.runtime_secret_metadata")
            secret_row["instances"][0]["index_key"] = "svc"
            resources.append(secret_row)
            state.write_text(json.dumps(state_doc(42, lineage, resources)))
            output = root / "projection.json"
            result = runtime_poststate.verify(plan_path, backend, state, output, HERE / "state-metadata.py")
            self.assertEqual(result["status"], "POSTSTATE_INVENTORY_VERIFIED")
            projected = output.read_bytes()
            self.assertNotIn(SECRET_SENTINEL.encode(), projected)
            self.assertEqual(result["expectedManagedResources"], 8)
            extra = resources + [state_resource("aws_s3_bucket", "unexpected", "outside-bound")]
            state.write_text(json.dumps(state_doc(42, lineage, extra)))
            with self.assertRaisesRegex(runtime_poststate.Refused, "inventory_differs_from_saved_plan"):
                runtime_poststate.verify(plan_path, backend, state, root / "inventory-mismatch.json", HERE / "state-metadata.py")
            state.write_text(json.dumps(state_doc(42, lineage, resources)))
            # A lineage or inventory discrepancy is rejected by the same verifier.
            backend_doc = json.loads(backend.read_text())
            backend_doc["state_lineage"] = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
            backend.write_text(json.dumps(backend_doc))
            with self.assertRaisesRegex(runtime_poststate.Refused, "lineage_or_serial_mismatch"):
                runtime_poststate.verify(plan_path, backend, state, root / "projection2.json", HERE / "state-metadata.py")

    def test_physical_secret_key_address_is_projectable_and_version_state_is_rejected(self):
        state_spec = importlib.util.spec_from_file_location("state_metadata", HERE / "state-metadata.py")
        state_metadata = importlib.util.module_from_spec(state_spec); state_spec.loader.exec_module(state_metadata)
        key = "tls/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD"
        projected = state_metadata._projection(json.dumps(state_doc(2, "12345678-1234-5678-9abc-1234567890ab", [
            {"mode":"managed", "type":"aws_secretsmanager_secret", "name":"metadata",
             "instances":[{"index_key":key, "attributes":{"id":"secret-id", "arn":"arn:aws:secretsmanager:us-east-2:123456789012:secret:runtime-AbCdEf", "secret_string":SECRET_SENTINEL}}]}
        ])).encode(), "1"*64)
        self.assertEqual(projected["resource_rows"][0]["address"], f'aws_secretsmanager_secret.metadata["{key}"]')
        self.assertNotIn(SECRET_SENTINEL, json.dumps(projected))
        with self.assertRaisesRegex(state_metadata.ProjectionError, "disallowed_sensitive_resource_type"):
            state_metadata._projection(json.dumps(state_doc(2, "12345678-1234-5678-9abc-1234567890ab", [
                state_resource("aws_secretsmanager_secret_version", "values", SECRET_SENTINEL)
            ])).encode(), "1"*64)

    def test_metadata_stage_operator_returns_before_image_rollout_only_after_projection(self):
        script = (HERE / "deploy.sh").read_text(encoding="utf-8")
        projection = script.index("post-state-inventory-verification.json")
        stage_return = script.index("METADATA_STAGE_COMPLETE_ZERO_TASKS")
        rollout = script.index("step VERIFY all-seven-service-revisions-and-images")
        self.assertLess(projection, stage_return)
        self.assertLess(stage_return, rollout)

    def test_metadata_only_known_state_stage_applies_and_projects_without_image_or_version_receipts(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); lineage = "12345678-1234-5678-9abc-1234567890ab"
            planned = [{"address":f'aws_ecs_service.service["{role}"]', "mode":"managed", "type":"aws_ecs_service",
                        "values":{"desired_count":0}} for role in ROLES]
            physical = []
            for role in ROLES:
                for env_name in ("SCHOLARCHAIN_TLS_SERVER_STORE_B64", "SCHOLARCHAIN_TLS_SERVER_PASSWORD",
                                 "SCHOLARCHAIN_TLS_PEER_TRUST_B64", "SCHOLARCHAIN_TLS_PEER_PASSWORD"):
                    physical.append((f"tls/{role}/{env_name}", f"scholarchain/test/{role}/{env_name}"))
            physical.append(("credential/private-operator", "scholarchain/test/credentials/private-operator"))
            for key, name in physical:
                address = f'module.runtime_secret_metadata.aws_secretsmanager_secret.metadata["{key}"]'
                planned.append({"address":address, "mode":"managed", "type":"aws_secretsmanager_secret", "values":{"name":name}})
            plan_doc = {"planned_values":{"root_module":{"resources":planned}},
                        "resource_changes":[{"address":f'module.runtime_secret_metadata.aws_secretsmanager_secret.metadata["{key}"]',
                                             "type":"aws_secretsmanager_secret","change":{"actions":["create"]}} for key, _ in physical]}
            plan_json = root / "plan.json"; plan_json.write_text(json.dumps(plan_doc))
            plan_bin = root / "approved.plan"; plan_bin.write_bytes(b"synthetic-metadata-plan")
            self.assertEqual(gate.detect_activation(plan_json), "METADATA_CREATE_ZERO_TASKS")
            capacity = runtime_poststate.preflight(plan_json)
            self.assertEqual(capacity["status"], "POSTSTATE_CAPACITY_PREFLIGHT_PASSED")
            self.assertEqual(capacity["secretVersionResources"], 0)
            generic_result, generic_paths = generic_apply_cli(root, plan_bin, plan_json, "c"*40, "d"*40, metadata_stage=True)
            state_rows = []
            for role in ROLES:
                state_rows.append(state_resource("aws_ecs_service", "service", f"arn:aws:ecs:us-east-2:123456789012:service/cluster/{role}", f"arn:aws:ecs:us-east-2:123456789012:service/cluster/{role}"))
            for item, role in zip(state_rows, ROLES): item["instances"][0]["index_key"] = role
            for key, name in physical:
                secret_arn = f"arn:aws:secretsmanager:us-east-2:123456789012:secret:{name}-AbCdEf"
                secret_row = state_resource("aws_secretsmanager_secret", "metadata", secret_arn, secret_arn, "module.runtime_secret_metadata")
                secret_row["instances"][0]["index_key"] = key
                state_rows.append(secret_row)
            state = generic_paths["state"]
            state.write_text(json.dumps(state_doc(42, lineage, state_rows)))
            apply_calls = []
            if generic_result.returncode == 0 and capacity["status"] == "POSTSTATE_CAPACITY_PREFLIGHT_PASSED":
                apply_calls.append({"plan":str(plan_bin), "state":str(generic_paths["state"]), "desiredCounts":{role:0 for role in ROLES}})
            self.assertEqual(generic_result.returncode, 0, generic_result.stderr)
            self.assertEqual(len(apply_calls), 1)
            projection = root / "poststate.json"
            verified = runtime_poststate.verify(plan_json, generic_paths["backend"], state, projection, HERE / "state-metadata.py")
            self.assertEqual(verified["status"], "POSTSTATE_INVENTORY_VERIFIED")
            self.assertNotIn(SECRET_SENTINEL.encode(), projection.read_bytes())
            # Stage requires neither image publication nor secret-version/readiness evidence.
            self.assertFalse((root / "runtime-image-receipt.json").exists())
            self.assertFalse((root / "secret-readback-receipt.json").exists())
            absent_scope = root / "not-created-runtime-scope.json"
            absent_receipt = root / "not-created-readiness-receipt.json"
            absent_request = root / "not-created-private-operator-request.json"
            with self.assertRaisesRegex(gate.Refused, "required_regular_file_missing"):
                gate.run_gate(plan_bin=plan_bin, plan_json=plan_json, scope=absent_scope, receipt=absent_receipt,
                    request=absent_request, approval_path=root/"not-created-human-activation.json", approval_sha="0"*64,
                    source_commit="a"*40, source_tree="b"*40, account_id="123456789012", region="us-east-2",
                    validator=root/"not-created-validator.py")
            self.assertEqual(len(apply_calls), 1)

if __name__ == "__main__": unittest.main()
