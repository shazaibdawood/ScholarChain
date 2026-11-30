from __future__ import annotations
import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("approval_oneoff", HERE / "approval.py")
approval = importlib.util.module_from_spec(SPEC); SPEC.loader.exec_module(approval)
gate_spec = importlib.util.spec_from_file_location("gate_oneoff", HERE / "runtime_activation_gate.py")
gate = importlib.util.module_from_spec(gate_spec); gate_spec.loader.exec_module(gate)

ACCOUNT, REGION, SOURCE, PLAN, CONFIG = "001531385091", "us-east-2", "a" * 40, "b" * 64, "c" * 64
TASK = approval.ONEOFF_VERIFICATION_TASK_ADDRESS
SG = approval.ONEOFF_VERIFICATION_SG_ADDRESS
EGRESS = approval.ONEOFF_VERIFICATION_EGRESS_ADDRESS


def fixture():
    runner = (HERE.parents[1] / "scripts" / "phase13" / "ecs_verification_smoke.py").read_text(encoding="utf-8")
    config = (HERE / "tests" / "fixtures" / "plan31-verification-smoke-config.json").read_text(encoding="utf-8")
    image = f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/scholarchain-course/verification@{approval.ONEOFF_VERIFICATION_IMAGE_LEAF}"
    container = {"name":"verification-smoke","image":image,"essential":True,
        "entryPoint":["/usr/bin/python3.12","-c"],"command":[runner],"readonlyRootFilesystem":True,
        "user":"10001:10001","stopTimeout":30,"secrets":[],"portMappings":[],
        "mountPoints":[{"sourceVolume":"verification-smoke-tmp","containerPath":"/tmp","readOnly":False}],
        "linuxParameters":{"initProcessEnabled":True},
        "environment":[{"name":"SCHOLARCHAIN_SERVICE_ROLE","value":"verification"},
            {"name":"SCHOLARCHAIN_PRODUCTION_CONFIG_JSON","value":config}],
        "logConfiguration":{"logDriver":"awslogs","options":{"awslogs-group":"/scholarchain/course/verification",
            "awslogs-region":REGION,"awslogs-stream-prefix":"plan31-verification-smoke","mode":"non-blocking","max-buffer-size":"1m"}}}
    task = {"requires_compatibilities":["FARGATE"],"network_mode":"awsvpc","cpu":"1024","memory":"2048",
        "runtime_platform":[{"operating_system_family":"LINUX","cpu_architecture":"X86_64"}],
        "enable_fault_injection":False,
        "task_role_arn":None,"execution_role_arn":f"arn:aws:iam::{ACCOUNT}:role/scholarchain-course-ecs-execution",
        "volume":[{"name":"verification-smoke-tmp","configure_at_launch":False,"host_path":"",
            "docker_volume_configuration":[],"efs_volume_configuration":[],
            "fsx_windows_file_server_volume_configuration":[],"s3files_volume_configuration":[]}],
        "container_definitions":json.dumps([container])}
    sg = {"name":"scholarchain-course-verification-smoke","ingress":[],"egress":[]}
    egress = {"ip_protocol":"tcp","from_port":443,"to_port":443,"cidr_ipv4":"0.0.0.0/0","cidr_ipv6":None,"prefix_list_id":None}
    changes = []
    unknowns = {TASK:{"arn":True,"arn_without_revision":True,"id":True,"revision":True,"tags_all":True,"task_role_arn":False},
        SG:{"arn":True,"id":True,"name_prefix":True,"owner_id":True,"tags_all":True},
        EGRESS:{"arn":True,"id":True,"security_group_id":True,"security_group_rule_id":True,"tags_all":True}}
    for address, kind, after in ((TASK,"aws_ecs_task_definition",task),(SG,"aws_security_group",sg),(EGRESS,"aws_vpc_security_group_egress_rule",egress)):
        changes.append({"address":address,"type":kind,"mode":"managed","change":{"actions":["create"],"before":None,"after":after,"after_unknown":unknowns[address],"replace_paths":[]}})
    predecessor=approval.ONEOFF_RETIRED_EMR_ID
    changes.append({"address":"aws_emr_managed_scaling_policy.main[0]","type":"aws_emr_managed_scaling_policy","mode":"managed",
        "change":{"actions":["delete"],"before":{"id":predecessor,"cluster_id":predecessor},"after":None,"replace_paths":[]}})
    for address, alarm_name, metric in (("aws_cloudwatch_metric_alarm.emr_idle[0]","scholarchain-course-emr-idle","IsIdle"),
            ("aws_cloudwatch_metric_alarm.emr_unhealthy[0]","scholarchain-course-emr-unhealthy-nodes","YARNUnhealthyNodes")):
        before={"alarm_name":alarm_name,"namespace":"AWS/ElasticMapReduce","metric_name":metric,"dimensions":{"JobFlowId":predecessor}}
        changes.append({"address":address,"type":"aws_cloudwatch_metric_alarm","mode":"managed",
            "change":{"actions":["delete"],"before":before,"after":None,"replace_paths":[]}})
    old_widgets=[{"type":"metric","properties":{"title":"EMR idle"}},
        {"type":"metric","properties":{"title":"EMR unhealthy YARN nodes"}},
        {"type":"text","properties":{"title":"Project status","markdown":"unchanged"}}]
    before={"dashboard_name":"scholarchain-course","dashboard_body":json.dumps({"widgets":old_widgets})}
    after={"dashboard_name":"scholarchain-course","dashboard_body":json.dumps({"widgets":old_widgets[2:]})}
    changes.append({"address":"aws_cloudwatch_dashboard.main","type":"aws_cloudwatch_dashboard","mode":"managed",
        "change":{"actions":["update"],"before":before,"after":after,"replace_paths":[]}})
    resources = [{"address":f'aws_ecs_service.service["{r}"]',"type":"aws_ecs_service","values":{"desired_count":0}}
        for r in approval.ONEOFF_VERIFICATION_ROLE_NAMES]
    plan = {"planned_values":{"root_module":{"resources":resources,"child_modules":[]}},"resource_changes":changes}
    manifest = {"schema":approval.ONEOFF_VERIFICATION_STAGE_SCHEMA,"source_sha":SOURCE,"account":ACCOUNT,"region":REGION,
        "plan_sha256":PLAN,"plan_json_sha256":"","terraform_configuration_sha256":CONFIG,
        "desired_role_counts":{r:0 for r in approval.ONEOFF_VERIFICATION_ROLE_NAMES},
        "resource_actions":[{"address":row["address"],"actions":row["change"]["actions"]} for row in sorted(changes,key=lambda row:row["address"])],
        "task_definition_address":TASK,"security_group_address":SG,"https_egress_address":EGRESS,
        "app_image_leaf_digest":approval.ONEOFF_VERIFICATION_IMAGE_LEAF,
        "synthetic_config_sha256":approval.ONEOFF_VERIFICATION_CONFIG_SHA256,
        "runner_sha256":approval.ONEOFF_VERIFICATION_RUNNER_SHA256}
    return plan, manifest, container


class OneoffVerificationPrerequisiteTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.root=Path(self.tmp.name)
        self.plan,self.manifest,self.container=fixture()
        self.plan_path=self.root/"plan.json"; self.manifest_path=self.root/"stage.json"
        self._write()
    def tearDown(self): self.tmp.cleanup()
    def _write(self):
        self.plan_path.write_text(json.dumps(self.plan),encoding="utf-8")
        self.manifest["plan_json_sha256"]=approval.sha(self.plan_path)
        self.manifest_path.write_text(json.dumps(self.manifest),encoding="utf-8")
    def verify(self):
        return approval.verify_manifest_target(self.manifest_path,SOURCE,ACCOUNT,REGION,PLAN,self.plan_path,CONFIG)
    def test_exact_saved_plan_dispatches_through_both_real_entrypoints(self):
        self.assertEqual(self.verify(),self.manifest)
        self.assertEqual(gate.detect_activation(self.plan_path,self.manifest_path),"ONEOFF_VERIFICATION_PREREQUISITE_ZERO_TASKS")
    def test_runtime_platform_accepts_exact_provider_singleton_list_only(self):
        self.assertEqual(self.verify(),self.manifest)
        task=next(r for r in self.plan["resource_changes"] if r["address"]==TASK)
        task["change"]["after"]["runtime_platform"].append({"operating_system_family":"LINUX","cpu_architecture":"ARM64"})
        self._write()
        with self.assertRaisesRegex(approval.Invalid,"no-task-role Fargate task"): self.verify()
    def test_nonzero_role_is_rejected_by_both_guards(self):
        self.plan["planned_values"]["root_module"]["resources"][0]["values"]["desired_count"]=1
        self._write()
        with self.assertRaisesRegex(approval.Invalid,"cannot activate a runtime service"): self.verify()
        with self.assertRaises(gate.Refused): gate.detect_activation(self.plan_path,self.manifest_path)
        self.plan,self.manifest,self.container=fixture(); self.manifest["desired_role_counts"]["query"]=False; self._write()
        with self.assertRaisesRegex(approval.Invalid,"seven explicitly stopped"): self.verify()
    def test_extra_action_task_role_and_wrong_leaf_are_rejected(self):
        self.plan["resource_changes"].append({"address":"aws_nat_gateway.main[0]","type":"aws_nat_gateway","mode":"managed","change":{"actions":["create"],"before":None,"after":{}}})
        self.manifest["resource_actions"].append({"address":"aws_nat_gateway.main[0]","actions":["create"]})
        self.manifest["resource_actions"].sort(key=lambda item:item["address"]); self._write()
        with self.assertRaisesRegex(approval.Invalid,"unrelated or destructive"): self.verify()
        self.plan,self.manifest,self.container=fixture(); self.plan["resource_changes"][0]["change"]["after"]["task_role_arn"]="arn:aws:iam::001531385091:role/unexpected"; self._write()
        with self.assertRaisesRegex(approval.Invalid,"no-task-role"): self.verify()
        self.plan,self.manifest,self.container=fixture(); self.manifest["app_image_leaf_digest"]="sha256:"+"0"*64; self._write()
        with self.assertRaisesRegex(approval.Invalid,"binding mismatch"): self.verify()
    def test_ingress_and_compute_are_rejected(self):
        self.plan["resource_changes"][1]["change"]["after"]["ingress"]=[{"from_port":443}]; self._write()
        with self.assertRaisesRegex(approval.Invalid,"no ingress"): self.verify()
        self.plan,self.manifest,self.container=fixture()
        self.plan["planned_values"]["root_module"]["resources"].append({"address":"aws_emr_cluster.main[0]","type":"aws_emr_cluster","values":{}}); self._write()
        with self.assertRaisesRegex(approval.Invalid,"planned values include paid EMR"): self.verify()
    def test_unrelated_predecessor_alarm_or_dashboard_change_is_rejected(self):
        self.plan["resource_changes"][4]["change"]["before"]["dimensions"]={"JobFlowId":"j-foreign"}; self._write()
        with self.assertRaisesRegex(approval.Invalid,"exact retired EMR alarms"): self.verify()
        self.plan,self.manifest,self.container=fixture()
        dash=next(row for row in self.plan["resource_changes"] if row["address"]=="aws_cloudwatch_dashboard.main")
        dash["change"]["after"]["dashboard_body"]=json.dumps({"widgets":[]}); self._write()
        with self.assertRaisesRegex(approval.Invalid,"only retire the two disabled EMR metric widgets"): self.verify()
    def test_unknown_operational_fields_are_rejected_at_all_three_resource_boundaries(self):
        cases=((TASK,"container_definitions"),(SG,"ingress"),(EGRESS,"from_port"))
        for address, field in cases:
            with self.subTest(address=address):
                self.plan,self.manifest,self.container=fixture()
                row=next(r for r in self.plan["resource_changes"] if r["address"]==address)
                row["change"]["after_unknown"][field]=True
                self._write()
                with self.assertRaisesRegex(approval.Invalid,"unknown operational field"): self.verify()
        self.plan,self.manifest,self.container=fixture()
        row=next(r for r in self.plan["resource_changes"] if r["address"]==TASK)
        row["change"]["after_unknown"]["container_definitions"]={"0":{"command":[True]}}
        self._write()
        with self.assertRaisesRegex(approval.Invalid,"unknown operational field"): self.verify()
    def test_fault_injection_and_task_volume_configuration_must_be_explicitly_off(self):
        task=next(r for r in self.plan["resource_changes"] if r["address"]==TASK)
        task["change"]["after"]["enable_fault_injection"]=True; self._write()
        with self.assertRaisesRegex(approval.Invalid,"no-task-role Fargate task"): self.verify()
        self.plan,self.manifest,self.container=fixture(); task=next(r for r in self.plan["resource_changes"] if r["address"]==TASK)
        task["change"]["after"]["volume"][0]["configure_at_launch"]=True; self._write()
        with self.assertRaisesRegex(approval.Invalid,"filesystem, ports"): self.verify()


if __name__ == "__main__": unittest.main()
