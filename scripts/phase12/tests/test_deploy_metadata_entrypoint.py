"""Runs the maintained deploy.sh metadata branch with only local fake executables."""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import unittest
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
V2 = HERE.parent.parent
EVIDENCE_ROOT = Path(os.environ.get("SCHOLARCHAIN_PHASE12_TEST_EVIDENCE_DIR", tempfile.gettempdir()))
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def state_resource(kind: str, name: str, index: str | int | None, identifier: str, arn: str | None = None, module: str | None = None, endpoint: str | None = None):
    attributes = {"id": identifier, "value": "SYNTHETIC-SECRET-OMIT-ME"}
    if arn:
        attributes["arn"] = arn
    if endpoint:
        attributes["endpoint"] = endpoint
    row = {"mode":"managed", "type":kind, "name":name,
           "provider":"provider[\"registry.terraform.io/hashicorp/aws\"]",
           "instances":[{"schema_version":1, "index_key":index, "attributes":attributes}]}
    if module:
        row["module"] = module
    return row


class DeployMetadataEntrypoint(unittest.TestCase):
    def test_deploy_script_runs_known_state_metadata_stage_without_image_or_version_gate(self):
        evidence_root = EVIDENCE_ROOT / "scholarchain-phase12-test-evidence"
        evidence_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="deploy-metadata-fake-", dir=evidence_root) as temporary:
            root = Path(temporary); scripts = root / "scripts" / "phase12"; scripts.mkdir(parents=True)
            tfroot = root / "infra" / "terraform" / "phase12-local-20261118"; tfroot.mkdir(parents=True)
            for name in ("deploy.sh", "common.sh", "approval.py", "receipts.py", "bounded-command.py", "windows-plan.py", "windows-runtime-context.py",
                         "runtime_activation_gate.py", "runtime_poststate.py", "state-metadata.py"):
                shutil.copy2(HERE / name, scripts / name)
            # This disposable checkout uses a synthetic body and matching synthetic digest.
            # The production validator retains the reviewed c29d... preimage binding.
            synthetic_body = '{"widgets":[{"title":"synthetic-only"}]}'
            approval_copy = scripts / "approval.py"
            approval_copy.write_text(approval_copy.read_text(encoding="utf-8").replace(
                "c29d4b610c2bc486f60f49a44d5ec340f17d5ed0eec92ed1467de6f8a6b1bfe8",
                hashlib.sha256(synthetic_body.encode("utf-8")).hexdigest()), encoding="utf-8")
            (tfroot / ".terraform.lock.hcl").write_text("synthetic lock\n")
            (tfroot / "runtime.tf").write_text('resource "aws_ecs_service" "service" {}\nresource "aws_ecs_task_definition" "service" {}\nresource "aws_secretsmanager_secret" "metadata" {}\nresource "aws_neptune_cluster" "main" {}\nresource "aws_neptune_cluster_instance" "main" {}\nresource "aws_vpc_endpoint" "s3" {}\nresource "aws_vpc_endpoint" "dynamodb" {}\nresource "aws_vpc_endpoint" "interface" {}\n')
            (tfroot / "modules").mkdir()
            tfdata = root / "tfdata"; tfdata.mkdir()
            state_path = root / "known.tfstate"
            state_path.write_text('{"version":4,"terraform_version":"1.17.0","lineage":"12345678-1234-5678-9abc-1234567890ab","serial":41,"resources":[]}')
            original_state_sha = digest(state_path)
            source_sha, tree_sha = "a" * 40, "b" * 40
            bin_dir = root / "bin"; bin_dir.mkdir()
            calls = root / "calls.log"
            post_resources = []
            planned_resources = []
            changes = []
            for role in ROLES:
                address = f'aws_ecs_service.service["{role}"]'
                planned_resources.append({"address":address, "mode":"managed", "type":"aws_ecs_service", "values":{"desired_count":0}})
                task_address = f'aws_ecs_task_definition.service["{role}"]'
                container = {"name":role,"image":"synthetic.invalid/image:stage","secrets":[],"environment":[]}
                planned_resources.append({"address":task_address,"mode":"managed","type":"aws_ecs_task_definition",
                    "values":{"container_definitions":json.dumps([container])}})
                changes.append({"address":task_address,"type":"aws_ecs_task_definition","mode":"managed","change":{"actions":["create"]}})
                changes.append({"address":address,"type":"aws_ecs_service","mode":"managed","change":{"actions":["create"]}})
                arn = f"arn:aws:ecs:us-east-2:123456789012:service/cluster/{role}"
                post_resources.append(state_resource("aws_ecs_service", "service", role, arn, arn))
                post_resources.append(state_resource("aws_ecs_task_definition", "service", role, f"{role}:1"))
            prereq_addresses = []
            cluster_address = "aws_neptune_cluster.main[0]"
            planned_resources.append({"address":cluster_address,"mode":"managed","type":"aws_neptune_cluster","values":{}})
            changes.append({"address":cluster_address,"type":"aws_neptune_cluster","mode":"managed","change":{"actions":["create"]}})
            prereq_addresses.append(cluster_address)
            endpoint_dns = "cluster-example.cluster-abc123.us-east-2.neptune.amazonaws.com"
            post_resources.append(state_resource("aws_neptune_cluster","main",0,"graph-main",endpoint=endpoint_dns))
            instance_address = "aws_neptune_cluster_instance.main[0]"
            planned_resources.append({"address":instance_address,"mode":"managed","type":"aws_neptune_cluster_instance","values":{}})
            changes.append({"address":instance_address,"type":"aws_neptune_cluster_instance","mode":"managed","change":{"actions":["create"]}})
            prereq_addresses.append(instance_address)
            post_resources.append(state_resource("aws_neptune_cluster_instance","main",0,"graph-main-1"))
            endpoint_addresses = ["aws_vpc_endpoint.s3", "aws_vpc_endpoint.dynamodb"]
            endpoint_addresses.extend(f'aws_vpc_endpoint.interface["{service}"]' for service in
                ("ecr.api","ecr.dkr","logs","secretsmanager","sqs","s3vectors","bedrock","bedrock-runtime","states"))
            for i, address in enumerate(endpoint_addresses):
                kind_name = address.split(".",2)[1]
                key = None if kind_name in ("s3","dynamodb") else json.loads(address.split("[",1)[1][:-1])
                name = kind_name if key is None else "interface"
                index_key = None if key is None else key
                kind_type = "aws_vpc_endpoint"
                planned_resources.append({"address":address,"mode":"managed","type":kind_type,"values":{}})
                changes.append({"address":address,"type":kind_type,"mode":"managed","change":{"actions":["create"]}})
                prereq_addresses.append(address)
                post_resources.append(state_resource(kind_type,name,index_key,f"vpce-{i+1:08x}"))
            alarm_unknown = {"arn":True,"dimensions":True,"evaluate_low_sample_count_percentiles":True,
                "evaluation_criteria":[],"evaluation_window":[],"id":True,"metric_query":[],"tags":{},"tags_all":{},"warm_up_configuration":[]}
            alarm_rows = [
                ("aws_cloudwatch_metric_alarm.neptune_cpu[0]", "scholarchain-course-neptune-cpu-high", "CPUUtilization", "Average", 80, "GreaterThanOrEqualToThreshold"),
                ("aws_cloudwatch_metric_alarm.neptune_memory[0]", "scholarchain-course-neptune-freeable-memory-low", "FreeableMemory", "Minimum", 536870912, "LessThanThreshold"),
            ]
            for address, alarm_name, metric, statistic, threshold, comparator in alarm_rows:
                alarm_after = {"alarm_name":alarm_name,"namespace":"AWS/Neptune","metric_name":metric,"statistic":statistic,
                    "period":300,"evaluation_periods":2,"threshold":threshold,"comparison_operator":comparator,
                    "treat_missing_data":"breaching","actions_enabled":True,"alarm_actions":None,"ok_actions":None,
                    "insufficient_data_actions":None,"region":"us-east-2",
                    "tags":{"CostCenter":"course-project","Course":"CS441","Environment":"course","Expires":"human-managed","GitSHA":"8780c115d5ac27563ab692809d8c61dc77ed337c","Owner":"scholarchain","Project":"scholarchain"},
                    "tags_all":{"CostCenter":"course-project","Course":"CS441","Environment":"course","Expires":"human-managed","GitSHA":"8780c115d5ac27563ab692809d8c61dc77ed337c","Owner":"scholarchain","Project":"scholarchain"},
                    "alarm_description":None,"datapoints_to_alarm":None,"evaluation_criteria":[],
                    "evaluation_interval":None,"evaluation_window":[],"extended_statistic":None,
                    "metric_query":[],"threshold_metric_id":None,"unit":None,"warm_up_configuration":[]}
                changes.append({"address":address,"type":"aws_cloudwatch_metric_alarm","mode":"managed",
                    "change":{"actions":["create"],"before":None,"after":alarm_after,"after_unknown":alarm_unknown}})
            changes.append({"address":"aws_cloudwatch_dashboard.main","type":"aws_cloudwatch_dashboard","mode":"managed",
                "change":{"actions":["update"],"before":{"dashboard_name":"scholarchain-course","dashboard_body":synthetic_body},
                    "after":{"dashboard_name":"scholarchain-course","dashboard_body":None},"after_unknown":{"dashboard_body":True}}})
            physical = []
            for role in ROLES:
                for env_name in ("SCHOLARCHAIN_TLS_SERVER_STORE_B64", "SCHOLARCHAIN_TLS_SERVER_PASSWORD",
                                 "SCHOLARCHAIN_TLS_PEER_TRUST_B64", "SCHOLARCHAIN_TLS_PEER_PASSWORD"):
                    physical.append((f"tls/{role}/{env_name}", f"scholarchain/test/{role}/{env_name}"))
            physical.append(("credential/private-operator", "scholarchain/test/credentials/private-operator"))
            for key, name in physical:
                address = f'module.runtime_secret_metadata.aws_secretsmanager_secret.metadata["{key}"]'
                planned_resources.append({"address":address, "mode":"managed", "type":"aws_secretsmanager_secret", "values":{"name":name}})
                changes.append({"address":address,"type":"aws_secretsmanager_secret","mode":"managed","change":{"actions":["create"]}})
                arn = f"arn:aws:secretsmanager:us-east-2:123456789012:secret:{name}-AbCdEf"
                post_resources.append(state_resource("aws_secretsmanager_secret", "metadata", key, arn, arn, "module.runtime_secret_metadata"))
            plan_json = root / "plan.json"
            plan_doc = {"planned_values":{"root_module":{"resources":planned_resources}},"resource_changes":changes}
            plan_json.write_text(json.dumps(plan_doc, separators=(",", ":")))
            plan_bin = root / "saved.plan"; plan_bin.write_bytes(b"synthetic-saved-known-state-plan")
            post_state = root / "poststate.json"
            post_state.write_text(json.dumps({"version":4,"terraform_version":"1.17.0","lineage":"12345678-1234-5678-9abc-1234567890ab","serial":42,"resources":post_resources}, separators=(",", ":")))
            import importlib.util
            state_spec = importlib.util.spec_from_file_location("test_state_projection", scripts / "state-metadata.py")
            state_module = importlib.util.module_from_spec(state_spec); state_spec.loader.exec_module(state_module)
            post_spec = importlib.util.spec_from_file_location("test_runtime_poststate", scripts / "runtime_poststate.py")
            post_module = importlib.util.module_from_spec(post_spec); post_spec.loader.exec_module(post_module)
            plan_inventory = {row["address"] for row in post_module.expected_inventory(plan_doc)}
            state_projection = state_module._projection(post_state.read_bytes(), digest(post_state))
            projected_inventory = {row["address"] for row in state_projection["resource_rows"]}
            self.assertEqual(plan_inventory, projected_inventory, f"expected-only={sorted(plan_inventory-projected_inventory)} actual-only={sorted(projected_inventory-plan_inventory)}")

            git = bin_dir / "git"
            git.write_text("#!/bin/sh\ncase \"$*\" in *'status --porcelain'*) exit 0;; *'HEAD^{tree}'*) printf '%s\\n' '" + tree_sha + "';; *'rev-parse --verify HEAD'*) printf '%s\\n' '" + source_sha + "';; *) exit 1;; esac\n")
            terraform = bin_dir / "terraform"
            terraform.write_text("#!/usr/bin/env python3\nimport pathlib,sys\nlog=pathlib.Path(" + repr(str(calls)) + ")\nlog.open('a').write('terraform '+' '.join(sys.argv[1:])+'\\n')\na=sys.argv\nif 'show' in a: sys.stdout.write(pathlib.Path(" + repr(str(plan_json)) + ").read_text())\nelif 'apply' in a:\n state=next(x.split('=',1)[1] for x in a if x.startswith('-state='))\n pathlib.Path(state).write_bytes(pathlib.Path(" + repr(str(post_state)) + ").read_bytes())\n print('synthetic apply accepted')\nelse: raise SystemExit(2)\n")
            aws = bin_dir / "aws"
            aws.write_text("#!/usr/bin/env python3\nimport json,pathlib,sys\npathlib.Path(" + repr(str(calls)) + ").open('a').write('aws '+' '.join(sys.argv[1:])+'\\n')\nprint(json.dumps({'Account':'123456789012','Arn':'arn:aws:sts::123456789012:assumed-role/runtime-deployer/session-1'}))\n")
            if os.name == "nt":
                compiler = Path(r"C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe")
                self.assertEqual("eca02e6b15cde93009a59a3d129d5a77fb5008f2e1cf62cf573b6737c747ecc3", digest(compiler))
                native_source = root / "synthetic-fake-tools.cs"
                native_source.write_text(r'''using System; using System.IO; using System.Reflection;
class FakeTool { static int Main(string[] a) {
 string n=Path.GetFileName(Assembly.GetExecutingAssembly().Location).ToLowerInvariant();
 string c=Environment.GetEnvironmentVariable("SC_FAKE_CALLS"); File.AppendAllText(c,n.Replace(".exe","")+" "+String.Join(" ",a)+"\n");
 string all=String.Join(" ",a);
 if(n=="git.exe") { if(all.Contains("status --porcelain")) return 0; if(all.Contains("rev-parse --show-toplevel")){Console.WriteLine(Environment.GetEnvironmentVariable("SC_FAKE_GIT_ROOT"));return 0;} if(all.Contains("HEAD^{tree}")){Console.WriteLine(Environment.GetEnvironmentVariable("SC_FAKE_TREE"));return 0;} if(all.Contains("rev-parse --verify HEAD")){Console.WriteLine(Environment.GetEnvironmentVariable("SC_FAKE_SOURCE"));return 0;} return 2; }
 if(n=="aws.exe"){Console.WriteLine("{\"Account\":\"123456789012\",\"Arn\":\"arn:aws:sts::123456789012:assumed-role/runtime-deployer/session-1\"}");return 0;}
 if(n=="terraform.exe"){if(all.Contains(" show ")){Console.Write(File.ReadAllText(Environment.GetEnvironmentVariable("SC_FAKE_PLAN_JSON")));return 0;} if(all.Contains(" apply ")){foreach(string x in a)if(x.StartsWith("-state="))File.Copy(Environment.GetEnvironmentVariable("SC_FAKE_POST_STATE"),x.Substring(7),true);Console.WriteLine("synthetic apply accepted");return 0;}return 2;}
 return 2; } }''', encoding="utf-8")
                terraform = bin_dir / "terraform.exe"; aws = bin_dir / "aws.exe"
                for output in (terraform, aws):
                    built = subprocess.run([str(compiler), "/nologo", "/target:exe", "/out:" + str(output), str(native_source)], capture_output=True, text=True, timeout=30, check=False)
                    self.assertEqual(0, built.returncode, built.stdout + built.stderr)
                for legacy in (bin_dir / "git", bin_dir / "terraform", bin_dir / "aws"):
                    legacy.unlink(missing_ok=True)
                context_file = scripts / "windows-runtime-context.py"
                context_text = context_file.read_text(encoding="utf-8")
                context_text = context_text.replace(r"C:\Users\shaza\Tools\Terraform\1.17.0\terraform.exe", str(terraform)).replace("ea648bfb3d3db4a331e66ecb4cddeb2c5c250e9dc3886fc49ba136de56fefa68", digest(terraform))
                context_text = context_text.replace(r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe", str(aws)).replace("a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d", digest(aws))
                context_text = context_text.replace(r"C:\Windows\System32;C:\Program Files\Python314;C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2;C:\Users\shaza\Tools\Terraform\1.17.0", str(bin_dir) + r";C:\Windows\System32;C:\Program Files\Python314;C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2;C:\Users\shaza\Tools\Terraform\1.17.0")
                marker = "    })\n    return env"
                self.assertIn(marker, context_text)
                context_text = context_text.replace(marker, '    })\n    for _key in ("SC_FAKE_CALLS", "SC_FAKE_GIT_ROOT", "SC_FAKE_SOURCE", "SC_FAKE_TREE", "SC_FAKE_PLAN_JSON", "SC_FAKE_POST_STATE"):\n        if os.environ.get(_key): env[_key] = os.environ[_key]\n    return env', 1)
                context_file.write_text(context_text, encoding="utf-8")
                context_hash = digest(context_file)
                bounded_file = scripts / "bounded-command.py"
                bounded_text = bounded_file.read_text(encoding="utf-8").replace("e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19", context_hash)
                bounded_file.write_text(bounded_text, encoding="utf-8")
                runner_file = scripts / "windows-plan.py"
                runner_text = runner_file.read_text(encoding="utf-8")
                runner_text = runner_text.replace("e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19", context_hash)
                runner_text = re.sub(r'("approval\.py"\s*:\s*")[0-9a-f]{64}("),',
                                     lambda match: match.group(1) + digest(approval_copy) + match.group(2) + ",",
                                     runner_text, count=1)
                runner_text = re.sub(r'("bounded-command\.py"\s*:\s*")[0-9a-f]{64}("),',
                                     lambda match: match.group(1) + digest(bounded_file) + match.group(2) + ",",
                                     runner_text, count=1)
                runner_file.write_text(runner_text, encoding="utf-8")
                git = Path(r"C:\Program Files\Git\cmd\git.exe")
                self.assertEqual("7b7971dd13f0c3a284e538601f2f9770b3a87dfaccb5fb52d68141c67ed22364", digest(git))
                git_env = {key:value for key,value in os.environ.items() if not key.startswith("GIT_CONFIG")}
                def git_local(*args):
                    return subprocess.run([str(git), "-c", "user.name=Synthetic Test", "-c", "user.email=synthetic@example.invalid", "-C", str(root), *args], env=git_env, capture_output=True, text=True, timeout=20, check=False)
                initialized = git_local("init", "--quiet")
                self.assertEqual(0, initialized.returncode, initialized.stderr)
                exclude = root / ".git" / "info" / "exclude"
                exclude.write_text(exclude.read_text(encoding="utf-8") + "\n/*\n!/scripts/\n!/scripts/**\n!/infra/\n!/infra/**\n**/__pycache__/\n**/*.pyc\n", encoding="utf-8")
                added = git_local("add", "scripts", "infra")
                self.assertEqual(0, added.returncode, added.stderr)
                committed = git_local("commit", "--quiet", "-m", "synthetic Windows adapter integration fixture")
                self.assertEqual(0, committed.returncode, committed.stderr)
                source_sha = git_local("rev-parse", "--verify", "HEAD").stdout.strip()
                tree_sha = git_local("rev-parse", "HEAD^{tree}").stdout.strip()
                clean = git_local("status", "--porcelain", "--untracked-files=normal")
                self.assertEqual("", clean.stdout, clean.stdout)
            else:
                for path in (git, terraform, aws): path.chmod(0o755)

            lock = tfroot / ".terraform.lock.hcl"
            tfvars = root / "runtime.tfvars"; tfvars.write_text('enable_runtime_services = false\n')
            backend_path = root / "backend.json"
            import importlib.util
            approval_spec = importlib.util.spec_from_file_location("candidate_approval", scripts / "approval.py")
            approval = importlib.util.module_from_spec(approval_spec); approval_spec.loader.exec_module(approval)
            config_sha = approval.config_hash(tfroot)
            backend = {"schema":"scholarchain.phase12.backend-state.v1","backend_type":"local","backend_key":str(state_path),
                "state_path":str(state_path),"tf_data_dir":str(tfdata),"backend_metadata_sha256":"ABSENT_IMPLICIT_LOCAL",
                "workspace":"default","account":"123456789012","region":"us-east-2","state_lineage":"12345678-1234-5678-9abc-1234567890ab",
                "serial":41,"state_sha256":digest(state_path),"backend_configuration_sha256":config_sha,"observed_at":"2026-11-25T00:00:00Z"}
            backend_path.write_text(json.dumps(backend,separators=(",",":")))
            receipt = root / "plan.receipt"
            receipt.write_text("\n".join((f"source_sha={source_sha}",f"provider_lock_sha256={digest(lock)}",f"tfvars_sha256={digest(tfvars)}",
                f"backend_receipt_sha256={digest(backend_path)}",f"plan_sha256={digest(plan_bin)}","terraform_detailed_exit=2")) + "\n")
            signoff = root / "signoff.json"
            signoff.write_text(json.dumps({"status":"HUMAN_APPROVED_EXACT_PLAN","source_sha":source_sha,"plan_sha256":digest(plan_bin),
                "provider_lock_sha256":digest(lock),"tfvars_sha256":digest(tfvars),"backend_receipt_sha256":digest(backend_path)},separators=(",",":")))
            descriptor = root / "metadata-stage.json"
            descriptor.write_text(json.dumps({"schema":"scholarchain.phase12.zero-task-dashboard-stage.v1","source_sha":source_sha,
                "account":"123456789012","region":"us-east-2","plan_sha256":digest(plan_bin),"plan_json_sha256":digest(plan_json),
                "desired_role_counts":{role:0 for role in ROLES},"metadata_create_addresses":sorted(row["address"] for row in changes if row["type"]=="aws_secretsmanager_secret"),
                "prerequisite_create_addresses":sorted(row["address"] for row in changes if row["type"] not in ("aws_secretsmanager_secret","aws_cloudwatch_dashboard")),
                "dashboard_name_expression":"local.name","terraform_configuration_sha256":config_sha,
                "dashboard_update":{"address":"aws_cloudwatch_dashboard.main","name":"scholarchain-course",
                    "before_body_sha256":hashlib.sha256(synthetic_body.encode("utf-8")).hexdigest(),
                    "after_body_unknown":True,"after_body_sha256":None}},separators=(",",":")))
            review = root / "plan-review.json"
            inventory = sorted(({"address":row["address"],"actions":row["change"]["actions"]} for row in changes),key=lambda row:(row["address"],row["actions"]))
            review.write_text(json.dumps({"kind":"SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1","source_sha":source_sha,"account":"123456789012",
                "region":"us-east-2","plan_sha256":digest(plan_bin),"plan_json_sha256":digest(plan_json),
                "reviewed_controls":["iam","network","encryption"],"resource_actions":inventory,
                "stateful_action_addresses":sorted(row["address"] for row in inventory),"reviewed_gross_cost_usd":1.0},separators=(",",":")))
            terraform_bytes = terraform.read_bytes(); aws_bytes = aws.read_bytes()
            apply_approval = root / "apply-approval.json"
            apply_data = {"kind":"PHASE12_APPLY","status":"HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY","source_sha":source_sha,
                "source_tree_sha":tree_sha,"expires_at":"2099-01-01T00:00:00+00:00","account":"123456789012","region":"us-east-2",
                "principal_arn":"arn:aws:sts::123456789012:assumed-role/runtime-deployer/session-1","aws_profile":"synthetic-profile",
                "provider_lock_sha256":digest(lock),"tfvars_sha256":digest(tfvars),"backend_receipt_sha256":digest(backend_path),
                "configuration_sha256":config_sha,"terraform_binary_sha256":hashlib.sha256(terraform_bytes).hexdigest(),
                "aws_cli_binary_sha256":hashlib.sha256(aws_bytes).hexdigest(),"tf_data_dir":str(tfdata),
                "backend_metadata_sha256":"ABSENT_IMPLICIT_LOCAL","max_runtime_seconds":900,"max_gross_cost_usd":2.0,
                "plan_sha256":digest(plan_bin),"plan_receipt_sha256":digest(receipt),"plan_review_sha256":digest(review),
                "deployment_manifest_sha256":digest(descriptor),"apply_evidence_path":str(root/"evidence"),"max_stabilization_seconds":60}
            apply_approval.write_text(json.dumps(apply_data,separators=(",",":")))
            env = os.environ.copy(); env.update({"PATH":str(bin_dir)+os.pathsep+env.get("PATH",""),"AWS_PROFILE":"synthetic-profile","AWS_REGION":"us-east-2",
                "PHASE12_TF_DATA_DIR":str(tfdata),"PHASE12_PLAN_FILE":str(plan_bin),"PHASE12_PLAN_RECEIPT":str(receipt),
                "PHASE12_DEPLOY_SIGNOFF":str(signoff),"PHASE12_TFVARS_FILE":str(tfvars),"PHASE12_BACKEND_RECEIPT":str(backend_path),
                "PHASE12_DEPLOYMENT_MANIFEST":str(descriptor),"PHASE12_APPLY_APPROVAL":str(apply_approval),
                "PHASE12_APPLY_APPROVAL_SHA256":digest(apply_approval),"PHASE12_PLAN_JSON":str(plan_json),"PHASE12_PLAN_REVIEW":str(review),
                "PHASE12_DEPLOY_EVIDENCE_DIR":str(root/"evidence")})
            original_approval = dict(apply_data)
            apply_data["source_sha"] = "f" * 40
            apply_approval.write_text(json.dumps(apply_data, separators=(",", ":")))
            env["PHASE12_APPLY_APPROVAL_SHA256"] = digest(apply_approval)
            if os.name == "nt":
                env.update({"SC_FAKE_CALLS":str(calls),"SC_FAKE_GIT_ROOT":str(root),"SC_FAKE_SOURCE":source_sha,
                            "SC_FAKE_TREE":tree_sha,"SC_FAKE_PLAN_JSON":str(plan_json),"SC_FAKE_POST_STATE":str(post_state)})
                bash = Path(r"C:\Program Files\Git\bin\bash.exe")
                self.assertTrue(bash.is_file())
                env["PATH"] = str(Path(r"C:\Program Files\Git\bin")) + os.pathsep + env["PATH"]
            else:
                bash = Path("bash")
            negative_source = subprocess.run([str(bash), str(scripts / "deploy.sh")], cwd=root, env=env, capture_output=True, text=True, timeout=60, check=False)
            self.assertNotEqual(0, negative_source.returncode)
            self.assertEqual("", calls.read_text(errors="replace") if calls.exists() else "")
            self.assertEqual(original_state_sha, digest(state_path))
            self.assertFalse((root / "evidence").exists())
            apply_data = original_approval
            apply_approval.write_text(json.dumps(apply_data, separators=(",", ":")))
            env["PHASE12_APPLY_APPROVAL_SHA256"] = digest(apply_approval)
            wrong_backend = dict(backend); wrong_backend["state_lineage"] = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            backend_path.write_text(json.dumps(wrong_backend, separators=(",", ":")))
            receipt.write_text("\n".join((f"source_sha={source_sha}",f"provider_lock_sha256={digest(lock)}",f"tfvars_sha256={digest(tfvars)}",
                f"backend_receipt_sha256={digest(backend_path)}",f"plan_sha256={digest(plan_bin)}","terraform_detailed_exit=2")) + "\n")
            signoff_data = {"status":"HUMAN_APPROVED_EXACT_PLAN","source_sha":source_sha,"plan_sha256":digest(plan_bin),
                "provider_lock_sha256":digest(lock),"tfvars_sha256":digest(tfvars),"backend_receipt_sha256":digest(backend_path)}
            signoff.write_text(json.dumps(signoff_data, separators=(",", ":")))
            apply_data["backend_receipt_sha256"] = digest(backend_path)
            apply_approval.write_text(json.dumps(apply_data, separators=(",", ":")))
            env["PHASE12_APPLY_APPROVAL_SHA256"] = digest(apply_approval)
            negative_lineage = subprocess.run([str(bash), str(scripts / "deploy.sh")], cwd=root, env=env, capture_output=True, text=True, timeout=60, check=False)
            self.assertNotEqual(0, negative_lineage.returncode)
            self.assertEqual("", calls.read_text(errors="replace") if calls.exists() else "")
            self.assertEqual(original_state_sha, digest(state_path))
            self.assertFalse((root / "evidence").exists())
            backend_path.write_text(json.dumps(backend, separators=(",", ":")))
            receipt.write_text("\n".join((f"source_sha={source_sha}",f"provider_lock_sha256={digest(lock)}",f"tfvars_sha256={digest(tfvars)}",
                f"backend_receipt_sha256={digest(backend_path)}",f"plan_sha256={digest(plan_bin)}","terraform_detailed_exit=2")) + "\n")
            signoff_data["backend_receipt_sha256"] = digest(backend_path)
            signoff.write_text(json.dumps(signoff_data, separators=(",", ":")))
            apply_data["backend_receipt_sha256"] = digest(backend_path)
            apply_approval.write_text(json.dumps(apply_data, separators=(",", ":")))
            env["PHASE12_APPLY_APPROVAL_SHA256"] = digest(apply_approval)
            if os.name == "nt":
                env["SC_FAKE_CALLS"] = str(calls)
            result = subprocess.run([str(bash), str(scripts / "deploy.sh")], cwd=root, env=env, capture_output=True, text=True, timeout=60, check=False)
            diagnostic = ""
            if result.returncode:
                diagnostic = "\n" + "\n".join(f"{p.name}: {p.read_text(errors='replace')[:2000]}" for p in (root / "evidence").glob("post-state-inventory-verification.*") if p.is_file())
                (evidence_root / "deploy-metadata-native-failure.json").write_text(json.dumps({"returnCode":result.returncode,"stdout":result.stdout[:10000],"stderr":result.stderr[:10000],"calls":calls.read_text(errors="replace")[:10000] if calls.exists() else ""}, sort_keys=True, indent=2)+"\n")
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout + diagnostic)
            self.assertIn("Zero-task prerequisite stage verified", result.stdout)
            call_rows = calls.read_text().splitlines()
            self.assertEqual(sum(row.startswith("aws ") for row in call_rows), 1, call_rows)
            self.assertTrue(any(row.startswith("terraform ") and " show " in row for row in call_rows), call_rows)
            self.assertTrue(any(row.startswith("terraform ") and " apply " in row for row in call_rows), call_rows)
            self.assertTrue((root / "evidence" / "post-state-metadata.json").is_file())
            self.assertTrue((root / "evidence" / "runtime-stage-result.txt").is_file())
            self.assertFalse((root / "evidence" / "local-role-query.stdout").exists())
            postprojection = root / "evidence" / "post-state-metadata.json"
            inventory_receipt = json.loads((root / "evidence" / "post-state-inventory-verification.json").read_text())
            report = {"schema":"scholarchain.phase12.synthetic-deploy-entrypoint-proof.v1",
                "status":"PASS_SYNTHETIC_ZERO_TASK_PREREQUISITE_DEPLOY_ENTRYPOINT",
                "entrypointSha256":digest(scripts / "deploy.sh"), "approvalSourceSha256":digest(scripts / "approval.py"),
                "savedPlanSha256":digest(plan_bin), "planJsonSha256":digest(plan_json),
                "poststateProjectionSha256":digest(postprojection), "poststateStatus":inventory_receipt.get("status"),
                "wrongSourceApprovalRejectedBeforeFakeCalls":negative_source.returncode != 0,
                "wrongStateLineageRejectedBeforeFakeCalls":negative_lineage.returncode != 0,
                "awsCliInvocationCount":sum(row.startswith("aws ") for row in call_rows),
                "awsInvocationNames":[row for row in call_rows if row.startswith("aws ")],
                "terraformInvocations":[row for row in call_rows if row.startswith("terraform ")],
                "awsCredentialUse":False, "externalNetworkCalls":0,
                "secretVersionResources":0, "imagePublicationReceiptProvided":False,
                "runtimeReadbackReceiptProvided":False, "allSevenDesiredCounts":0,
                "dashboardUpdateScope":"synthetic-only single dashboard body update; after body remains unknown",
                "evidenceKinds":["stdout/stderr not retained","synthetic plan/state hashes only","fake tool invocation records"]}
            if os.name == "nt":
                bash_tool = Path(r"C:\Program Files\Git\bin\bash.exe")
                python_tool = Path(r"C:\Program Files\Python314\python.exe")
                csharp_compiler = Path(r"C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe")
                report["nativeWindowsHarness"] = {
                    "bashPath":str(bash_tool), "bashSha256":digest(bash_tool),
                    "pythonPath":str(python_tool), "pythonSha256":digest(python_tool),
                    "fakeToolCompilerPath":str(csharp_compiler), "fakeToolCompilerSha256":digest(csharp_compiler),
                    "fakeAwsExeSha256":digest(aws), "fakeTerraformExeSha256":digest(terraform),
                    "realGitUsedOnlyForTemporaryFixtureCommit":str(Path(r"C:\Program Files\Git\cmd\git.exe")),
                    "runnerToolMapSubstitutionsOnlyInTemporaryFixture":True,
                    "productionCandidatePinsChanged":False,
                    "fixtureMetadataAndStateSynthetic":True,
                    "noCredentialValuesOrPrivateMaterial":True}
            (evidence_root / "deploy-metadata-entrypoint-proof.json").write_text(json.dumps(report, sort_keys=True, indent=2)+"\n")


if __name__ == "__main__":
    unittest.main()
