from __future__ import annotations
import hashlib, importlib.util, json, tempfile, unittest
from pathlib import Path
HERE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("candidate_approval", HERE / "approval.py")
approval = importlib.util.module_from_spec(SPEC); SPEC.loader.exec_module(approval)
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
ACCOUNT, REGION, SOURCE, PLAN = "001531385091", "us-east-2", "a" * 40, "b" * 64
CONFIG, EMAIL = "c" * 64, "monitor@example.invalid"
ADDRESS = "aws_budgets_budget.monthly_gross_monitor[0]"

def budget_values(email=EMAIL):
    return {"name":"scholarchain-phase12-monthly-gross-monitor", "budget_type":"COST", "time_unit":"MONTHLY",
            "limit_amount":"20", "limit_unit":"USD", "cost_types":[{"include_credit":False,"include_refund":False,"include_tax":True}],
            "notification":[{"threshold":n,"notification_type":"ACTUAL","threshold_type":"ABSOLUTE_VALUE",
                "comparison_operator":"GREATER_THAN","subscriber_email_addresses":[email],"subscriber_sns_topic_arns":[]} for n in (10,15,20)]}

def plan_base():
    resources=[]
    for role in ROLES:
        resources.append({"address":f'aws_ecs_service.service["{role}"]',"type":"aws_ecs_service","values":{"desired_count":0}})
    resources.append({"address":ADDRESS,"type":"aws_budgets_budget","values":budget_values()})
    changes=[{"address":ADDRESS,"mode":"managed","type":"aws_budgets_budget","change":{"actions":["create"],"before":None,"after":budget_values(),"replace_paths":[]}}]
    return {"planned_values":{"root_module":{"resources":resources,"child_modules":[]}},"resource_changes":changes}

class BudgetMonitorGuardTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.path=Path(self.tmp.name)/"plan.json"
        self.plan=plan_base(); self.path.write_text(json.dumps(self.plan),encoding="utf-8")
        self.manifest={"schema":approval.BUDGET_MONITOR_STAGE_SCHEMA,"source_sha":SOURCE,"account":ACCOUNT,"region":REGION,
            "plan_sha256":PLAN,"plan_json_sha256":approval.sha(self.path),"terraform_configuration_sha256":CONFIG,
            "desired_role_counts":{r:0 for r in ROLES},"budget_create_address":ADDRESS,
            "recipient_sha256":hashlib.sha256(EMAIL.encode()).hexdigest()}
    def tearDown(self): self.tmp.cleanup()
    def verify(self): return approval.verify_budget_monitor_target(self.manifest,SOURCE,ACCOUNT,REGION,PLAN,self.path,CONFIG)
    def test_exact_one_budget_create_and_email_only_receipt_binding(self):
        self.assertIs(self.verify(),self.manifest)
        gate_path=HERE/"runtime_activation_gate.py"
        spec=importlib.util.spec_from_file_location("candidate_runtime_gate_budget",gate_path)
        gate=importlib.util.module_from_spec(spec); spec.loader.exec_module(gate)
        descriptor=self.path.parent/"budget-stage.json"; descriptor.write_text(json.dumps(self.manifest),encoding="utf-8")
        self.assertEqual(gate.detect_activation(self.path,descriptor),"BUDGET_MONITOR_ONLY")
    def test_public_manifest_entry_dispatches_budget_monitor_to_exact_guard(self):
        descriptor=self.path.parent/"budget-stage.json"
        descriptor.write_text(json.dumps(self.manifest),encoding="utf-8")
        self.assertEqual(approval.verify_manifest_target(descriptor,SOURCE,ACCOUNT,REGION,PLAN,self.path,CONFIG),self.manifest)

    def test_public_manifest_entry_rejects_wrong_plan_or_configuration_binding(self):
        descriptor=self.path.parent/"budget-stage.json"
        descriptor.write_text(json.dumps(self.manifest),encoding="utf-8")
        with self.assertRaisesRegex(approval.Invalid,"source/configuration/plan binding mismatch"):
            approval.verify_manifest_target(descriptor,SOURCE,ACCOUNT,REGION,"d"*64,self.path,CONFIG)
        wrong_config="d"*64
        with self.assertRaisesRegex(approval.Invalid,"source/configuration/plan binding mismatch"):
            approval.verify_manifest_target(descriptor,SOURCE,ACCOUNT,REGION,PLAN,self.path,wrong_config)

    def test_wrong_threshold_or_recipient_is_rejected(self):
        self.plan["resource_changes"][0]["change"]["after"]["notification"][0]["threshold"]=11
        self.plan["planned_values"]["root_module"]["resources"][-1]["values"]=self.plan["resource_changes"][0]["change"]["after"]
        self.path.write_text(json.dumps(self.plan),encoding="utf-8"); self.manifest["plan_json_sha256"]=approval.sha(self.path)
        with self.assertRaisesRegex(approval.Invalid,"thresholds or recipient"):
            self.verify()
    def test_additional_update_is_rejected(self):
        self.plan["resource_changes"].append({"address":"aws_cloudwatch_dashboard.main","mode":"managed","type":"aws_cloudwatch_dashboard","change":{"actions":["update"]}})
        self.path.write_text(json.dumps(self.plan),encoding="utf-8"); self.manifest["plan_json_sha256"]=approval.sha(self.path)
        with self.assertRaisesRegex(approval.Invalid,"unapproved action"):
            self.verify()
    def test_nonzero_service_or_neptune_is_rejected(self):
        self.plan["planned_values"]["root_module"]["resources"][0]["values"]["desired_count"]=1
        self.path.write_text(json.dumps(self.plan),encoding="utf-8"); self.manifest["plan_json_sha256"]=approval.sha(self.path)
        with self.assertRaisesRegex(approval.Invalid,"seven desired-zero"):
            self.verify()
        self.plan=plan_base(); self.plan["planned_values"]["root_module"]["resources"].append({"address":"aws_neptune_cluster.main[0]","type":"aws_neptune_cluster","values":{}})
        self.path.write_text(json.dumps(self.plan),encoding="utf-8"); self.manifest["plan_json_sha256"]=approval.sha(self.path)
        with self.assertRaisesRegex(approval.Invalid,"precede EMR, Neptune"):
            self.verify()

class ProjectorBudgetPrivacyTests(unittest.TestCase):
    def test_projects_only_exact_budget_metadata_and_withholds_subscribers(self):
        path=HERE/"state-metadata.py"
        spec=importlib.util.spec_from_file_location("candidate_state_metadata",path)
        mod=importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        state={"version":4,"terraform_version":"1.17.0","lineage":"12345678-1234-4234-8234-123456789abc","serial":1,
          "resources":[{"mode":"managed","type":"aws_budgets_budget","name":"monthly_gross_monitor","instances":[{"index_key":0,"attributes":{
            "id":"scholarchain-phase12-monthly-gross-monitor","name":"scholarchain-phase12-monthly-gross-monitor","budget_type":"COST","time_unit":"MONTHLY","limit_amount":"20","limit_unit":"USD","notification":[{"subscriber_email_addresses":[EMAIL]}]}}]}]}
        raw=json.dumps(state).encode(); result=mod._projection(raw,hashlib.sha256(raw).hexdigest())
        row=result["resource_rows"][0]
        self.assertEqual(row["id"],"scholarchain-phase12-monthly-gross-monitor")
        self.assertEqual(row["budget"],{"name":"scholarchain-phase12-monthly-gross-monitor","budget_type":"COST","time_unit":"MONTHLY","limit_amount":"20","limit_unit":"USD"})
        self.assertNotIn(EMAIL,json.dumps(result)); self.assertNotIn("notification",json.dumps(result))


class GraphPolicyGuardTests(unittest.TestCase):
    def _fixture(self, extra_statement=False):
        tmp=tempfile.TemporaryDirectory(); self.addCleanup(tmp.cleanup); root=Path(tmp.name)
        run="synthetic-run-01"; bucket_names={"raw":"synthetic-raw-bucket","artifacts":"synthetic-artifacts-bucket","graph":"synthetic-graph-bucket"}
        resources=[]
        for role in ROLES:
            resources.append({"address":f'aws_ecs_service.service["{role}"]',"type":"aws_ecs_service","values":{"desired_count":0}})
            resources.append({"address":f'aws_ecs_task_definition.service["{role}"]',"type":"aws_ecs_task_definition","values":{"container_definitions":json.dumps([{"name":"app","secrets":[],"environment":[]}])}})
        resources.extend([
            {"address":"aws_neptune_cluster.main[0]","type":"aws_neptune_cluster","values":{}},
            {"address":"aws_vpc_endpoint.s3","type":"aws_vpc_endpoint","values":{}},
            {"address":"aws_vpc_endpoint.dynamodb","type":"aws_vpc_endpoint","values":{}},
            {"address":"aws_neptune_cluster_instance.main[0]","type":"aws_neptune_cluster_instance","values":{}},
        ])
        for name in ("ecr.api","ecr.dkr","logs","secretsmanager","sqs","s3vectors","bedrock","bedrock-runtime","states"):
            resources.append({"address":f'aws_vpc_endpoint.interface["{name}"]',"type":"aws_vpc_endpoint","values":{}})
        for cls,name in bucket_names.items(): resources.append({"address":f'aws_s3_bucket.lake["{cls}"]',"type":"aws_s3_bucket","values":{"bucket":name,"arn":f"arn:aws:s3:::{name}"}})
        vh,eh="a"*64,"b"*64; content=hashlib.sha256(f"{vh}:{eh}".encode()).hexdigest(); prefix=f"graph/neptune-load/run_id={run}/content={content}/"
        arts={"vertices":{"uri":f"s3://{bucket_names['graph']}/{prefix}vertices.csv","versionId":"v1","sha256":vh,"bytes":11},
          "edges":{"uri":f"s3://{bucket_names['graph']}/{prefix}edges.csv","versionId":"v2","sha256":eh,"bytes":12},
          "applicationManifest":{"uri":f"s3://{bucket_names['graph']}/graph/neptune-load-manifests/run_id={run}/{content}.json","versionId":"v3","sha256":"c"*64,"bytes":13}}
        batch={"batchIndex":0,"sourcePrefix":prefix,"vertices":2,"edges":1,"vertexCsvSha256":vh,"edgeCsvSha256":eh,"loadTaskId":"","loadStatus":"PUBLISHED_UNSEALED","publishedArtifacts":arts}
        receipt={"mode":"publish","loadStatus":"PUBLISHED_UNSEALED","runId":run,"batchReceipts":[batch],"publishedArtifacts":[arts]}
        rp=root/"loader.json"; rp.write_text(json.dumps(receipt),encoding="utf-8")
        before={"Version":"2012-10-17","Statement":[{"Sid":"existing","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":[f"arn:aws:s3:::{bucket_names['graph']}",f"arn:aws:s3:::{bucket_names['graph']}/*"]}]}
        after=json.loads(json.dumps(before)); after["Statement"].append({"Sid":"DenyMutationOfAcceptedNeptuneSource","Effect":"Deny","Principal":"*","Action":["s3:PutObject","s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":[f"arn:aws:s3:::{bucket_names['graph']}/{prefix}*"]})
        if extra_statement: after["Statement"].append({"Sid":"Extra","Effect":"Allow"})
        plan={"planned_values":{"root_module":{"resources":resources,"child_modules":[]}},"resource_changes":[{"address":'aws_s3_bucket_policy.tls["graph"]',"mode":"managed","type":"aws_s3_bucket_policy","change":{"actions":["update"],"before":{"policy":json.dumps(before)},"after":{"policy":json.dumps(after)},"replace_paths":[]}}]}
        pp=root/"plan.json"; pp.write_text(json.dumps(plan),encoding="utf-8"); ph=approval.sha(pp)
        manifest={"schema":approval.ZERO_TASK_GRAPH_SEAL_STAGE_SCHEMA,"source_sha":SOURCE,"account":ACCOUNT,"region":REGION,"plan_sha256":PLAN,"plan_json_sha256":ph,
          "terraform_configuration_sha256":CONFIG,"desired_role_counts":{r:0 for r in ROLES},"metadata_create_addresses":[],"prerequisite_create_addresses":[],
          "graph_source_seal":{"run_id":run,"source_prefixes":[prefix],"publication_receipt_path":str(rp),"publication_receipt_sha256":approval.sha(rp),"policy_update_address":'aws_s3_bucket_policy.tls["graph"]'}}
        mp=root/"manifest.json"; mp.write_text(json.dumps(manifest),encoding="utf-8")
        return pp,mp
    def test_current_publish_unsealed_receipt_allows_exact_graph_policy_append(self):
        pp,mp=self._fixture(); self.assertEqual(approval.verify_manifest_target(mp,SOURCE,ACCOUNT,REGION,PLAN,pp,CONFIG)["schema"],approval.ZERO_TASK_GRAPH_SEAL_STAGE_SCHEMA)
        gate_path=HERE/"runtime_activation_gate.py"
        spec=importlib.util.spec_from_file_location("candidate_runtime_gate_graph",gate_path)
        gate=importlib.util.module_from_spec(spec); spec.loader.exec_module(gate)
        self.assertEqual(gate.detect_activation(pp,mp),"GRAPH_SOURCE_POLICY_SEAL")
    def test_extra_graph_policy_statement_rejected(self):
        pp,mp=self._fixture(extra_statement=True)
        with self.assertRaisesRegex(approval.Invalid,"append only the exact accepted-source"):
            approval.verify_manifest_target(mp,SOURCE,ACCOUNT,REGION,PLAN,pp,CONFIG)
    def test_old_raw_seal_schema_is_not_supported(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"old.json"; path.write_text(json.dumps({"schema":"scholarchain.phase12.zero-task-seal-stage.v1"}),encoding="utf-8")
            with self.assertRaises(approval.Invalid): approval.verify_manifest_target(path,SOURCE,ACCOUNT,REGION,PLAN,Path(d)/"plan.json",CONFIG)

class EmrFirstEndpointCompositionTests(unittest.TestCase):
    def _resources(self, endpoint_names=approval.EMR_FIRST_ENDPOINT_NAMES):
        resources={"aws_vpc.main":{"type":"aws_vpc","values":{"id":"vpc-current"}},
            "aws_security_group.endpoint":{"type":"aws_security_group","values":{"id":"sg-endpoint"}},
            'aws_subnet.app["private-a"]':{"type":"aws_subnet","values":{"id":"subnet-a"}},
            'aws_subnet.app["private-b"]':{"type":"aws_subnet","values":{"id":"subnet-b"}}}
        for name in endpoint_names:
            resources[f'aws_vpc_endpoint.interface["{name}"]']={"type":"aws_vpc_endpoint","values":{
                "service_name":f"com.amazonaws.us-east-2.{name}","vpc_endpoint_type":"Interface",
                "private_dns_enabled":True,"vpc_id":"vpc-current","subnet_ids":["subnet-a","subnet-b"],
                "security_group_ids":["sg-endpoint"]}}
        resources['aws_vpc_endpoint.interface["sts"]']["values"]["policy"]=json.dumps({"Version":"2012-10-17","Statement":[{"Sid":"EmrNodeIdentityCheckOnly","Effect":"Allow","Action":["sts:GetCallerIdentity"],"Resource":["*"],"Principal":{"AWS":f"arn:aws:iam::{ACCOUNT}:role/scholarchain-course-emr-ec2"},"Condition":{"StringEquals":{"aws:PrincipalArn":f"arn:aws:iam::{ACCOUNT}:role/scholarchain-course-emr-ec2"}}}]})
        return resources
    def test_exact_seven_private_ohio_endpoints_bind_existing_vpc_subnets_and_sg(self):
        resources=self._resources()
        self.assertEqual(approval._verify_emr_first_endpoints(resources,REGION),tuple(sorted(resources[a] and a for a in resources if a.startswith('aws_vpc_endpoint.interface['))))
    def test_exact_sts_only_descriptor_and_endpoint_set_are_accepted(self):
        addresses = ['aws_vpc_endpoint.interface["sts"]']
        names = approval._emr_first_endpoint_names_for_addresses(addresses)
        self.assertEqual(names, ("sts",))
        resources = self._resources(names)
        self.assertEqual(approval._verify_emr_first_endpoints(resources, REGION, names), tuple(addresses))

    def test_only_exact_sts_or_seven_descriptor_sets_are_accepted(self):
        seven = sorted(f'aws_vpc_endpoint.interface["{name}"]' for name in approval.EMR_FIRST_ENDPOINT_NAMES)
        self.assertEqual(approval._emr_first_endpoint_names_for_addresses(seven), approval.EMR_FIRST_ENDPOINT_NAMES)
        for invalid in ([], seven[:-1], [seven[-1], 'aws_vpc_endpoint.interface["logs"]'], seven + ['aws_vpc_endpoint.interface["ecs"]']):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(approval.Invalid, "exact STS-only or seven-endpoint"):
                approval._emr_first_endpoint_names_for_addresses(invalid)
        names = ("sts", "logs")
        with self.assertRaisesRegex(approval.Invalid, "only the exact STS-only or seven-endpoint"):
            approval._verify_emr_first_endpoints(self._resources(names), REGION, names)
        resources = self._resources(("sts",))
        resources['aws_vpc_endpoint.interface["ecs"]'] = resources['aws_vpc_endpoint.interface["sts"]']
        with self.assertRaisesRegex(approval.Invalid, "exactly the descriptor-selected"):
            approval._verify_emr_first_endpoints(resources, REGION, ("sts",))

    def test_extra_wrong_region_or_public_dns_endpoint_is_rejected(self):
        resources=self._resources(); resources['aws_vpc_endpoint.interface["ecs"]']=resources['aws_vpc_endpoint.interface["logs"]']
        with self.assertRaisesRegex(approval.Invalid,"exactly the seven"):
            approval._verify_emr_first_endpoints(resources,REGION)
        resources=self._resources(); resources['aws_vpc_endpoint.interface["logs"]']["values"]["service_name"]="com.amazonaws.us-west-2.logs"
        with self.assertRaisesRegex(approval.Invalid,"region/VPC/subnet/SG"):
            approval._verify_emr_first_endpoints(resources,REGION)
        resources=self._resources(); resources['aws_vpc_endpoint.interface["logs"]']["values"]["private_dns_enabled"]=False
        with self.assertRaisesRegex(approval.Invalid,"region/VPC/subnet/SG"):
            approval._verify_emr_first_endpoints(resources,REGION)

class EmrStsEndpointBindingTests(unittest.TestCase):
    def _resources(self):
        account, region = "001531385091", "us-east-2"
        endpoint_sg = "sg-endpoint-current"
        role_arn = f"arn:aws:iam::{account}:role/scholarchain-course-emr-ec2"
        resources = {
            'aws_vpc_endpoint.interface["sts"]': {"values": {
                "service_name": f"com.amazonaws.{region}.sts", "vpc_endpoint_type": "Interface",
                "private_dns_enabled": True, "vpc_id": "vpc-current", "subnet_ids": ["subnet-a", "subnet-b"],
                "security_group_ids": [endpoint_sg],
                "policy": json.dumps({
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Sid": "EmrNodeIdentityCheckOnly", "Effect": "Allow", "Action": ["sts:GetCallerIdentity"],
                        "Resource": ["*"], "Principal": {"AWS": role_arn},
                        "Condition": {"StringEquals": {"aws:PrincipalArn": role_arn}},
                    }],
                })}, "type": "aws_vpc_endpoint"},
            "aws_vpc.main": {"values": {"id": "vpc-current"}, "type": "aws_vpc"},
            "aws_security_group.endpoint": {"values": {"id": endpoint_sg}, "type": "aws_security_group"},
            "aws_iam_role.emr_ec2[0]": {"values": {"name": "scholarchain-course-emr-ec2", "arn": None}, "type": "aws_iam_role"},
            'aws_subnet.app["private-a"]': {"values": {"id": "subnet-a"}, "type": "aws_subnet"},
            'aws_subnet.app["private-b"]': {"values": {"id": "subnet-b"}, "type": "aws_subnet"},
            "aws_security_group.emr_primary[0]": {"values": {"name": "scholarchain-course-emr-primary", "id": None}, "type": "aws_security_group"},
            "aws_security_group.emr_core[0]": {"values": {"name": "scholarchain-course-emr-core", "id": None}, "type": "aws_security_group"},
        }
        for kind in ("primary", "core"):
            for direction, suffix in (("egress", "emr_" + kind + "_endpoint"),
                                      ("ingress", "endpoint_emr_" + kind)):
                resources[f"aws_vpc_security_group_{direction}_rule.{suffix}[0]"] = {"values": {
                    "security_group_id": "sg-endpoint-current" if direction == "ingress" else None,
                    "referenced_security_group_id": "sg-endpoint-current" if direction == "egress" else None,
                    "ip_protocol": "tcp", "from_port": 443, "to_port": 443,
                }}
        return resources

    def test_exact_private_sts_endpoint_accepts_provider_computed_role_sg_ids(self):
        approval._verify_emr_sts_endpoint(self._resources(), "us-east-2", "001531385091")

    def test_other_endpoint_service_is_rejected(self):
        resources = self._resources()
        resources['aws_vpc_endpoint.interface["sts"]']["values"]["service_name"] = "com.amazonaws.us-east-2.ec2"
        with self.assertRaisesRegex(approval.Invalid, "VPC/SG/service"):
            approval._verify_emr_sts_endpoint(resources, "us-east-2", "001531385091")

    def test_only_exact_sts_endpoint_create_address_is_eligible(self):
        self.assertTrue(approval.EMR_ONLY_CREATE_ADDRESS.fullmatch('aws_vpc_endpoint.interface["sts"]'))
        self.assertFalse(approval.EMR_ONLY_CREATE_ADDRESS.fullmatch('aws_vpc_endpoint.interface["s3"]'))

if __name__ == "__main__":
    unittest.main(verbosity=2)


