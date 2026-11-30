import hashlib, importlib.util, json, sys, tempfile, unittest
from pathlib import Path
P=Path(__file__).parent.parent/'approval.py'
spec=importlib.util.spec_from_file_location('approval',P); approval=importlib.util.module_from_spec(spec); spec.loader.exec_module(approval)
gspec=importlib.util.spec_from_file_location('runtime_activation_gate',Path(__file__).parent.parent/'runtime_activation_gate.py'); gate=importlib.util.module_from_spec(gspec); gspec.loader.exec_module(gate)
ROLES=('query','graph','vector','ranking','synthesis','verification','worker')
def cluster_values():
    key="arn:aws:kms:us-east-2:123456789012:key/12345678-1234-1234-1234-123456789abc"
    sec={"EncryptionConfiguration":{"EnableInTransitEncryption":True,"EnableAtRestEncryption":True,"InTransitEncryptionConfiguration":{"TLSCertificateConfiguration":{"CertificateProviderType":"PEM","S3Object":"s3://data/tls.pem"}},"AtRestEncryptionConfiguration":{"S3EncryptionConfiguration":{"EncryptionMode":"SSE-KMS","AwsKmsKey":key},"LocalDiskEncryptionConfiguration":{"EnableEbsEncryption":True,"AwsKmsKey":key}}}}
    sec["InstanceMetadataServiceConfiguration"]={"MinimumInstanceMetadataServiceVersion":2,"HttpPutResponseHopLimit":1}
    fleet={"target_on_demand_capacity":1,"target_spot_capacity":0,"instance_type_configs":[{"instance_type":"m5.xlarge","weighted_capacity":1,"ebs_config":{"size":32,"type":"gp3"}}]}
    return {"release_label":"emr-7.14.0","applications":["Hadoop","Spark"],"service_role":"arn:aws:iam::123456789012:role/emr-service","ec2_attributes":{"instance_profile":"arn:aws:iam::123456789012:instance-profile/emr","subnet_id":"subnet-12345678","emr_managed_master_security_group":"sg-12345678","emr_managed_slave_security_group":"sg-12345679","service_access_security_group":"sg-12345680"},"master_instance_fleet":fleet,"core_instance_fleet":fleet,"security_configuration":"sc","termination_protection":True,"ebs_root_volume_size":32,"bootstrap_action":[{"path":"s3://data/bootstrap.sh","args":["a"*64,"s3://data/manifest.json","s3://data/app.jar","s3://data/config.json","hdfs:///events","hdfs:///archive"]}],"configurations_json":"[]","log_uri":"s3://logs/emr/"},sec
class EmrOnlyTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory(); self.path=Path(self.tmp.name)/'plan.json'; vals,sec=cluster_values()
  resources=[{"address":f'aws_ecs_service.service["{r}"]',"type":"aws_ecs_service","values":{"desired_count":0}} for r in ROLES]
  resources += [{"address":"aws_emr_cluster.main[0]","type":"aws_emr_cluster","values":vals},{"address":"aws_emr_security_configuration.main[0]","type":"aws_emr_security_configuration","values":{"configuration":json.dumps(sec)}},{"address":"aws_emr_managed_scaling_policy.main[0]","type":"aws_emr_managed_scaling_policy","values":{"compute_limits":{"unit_type":"InstanceFleetUnits","minimum_capacity_units":1,"maximum_capacity_units":2,"maximum_ondemand_capacity_units":2,"maximum_core_capacity_units":2}}},{"address":"aws_cloudwatch_dashboard.main","type":"aws_cloudwatch_dashboard","values":{}}]
  resources += [{"address":address,"type":kind,"values":{}} for address,kind in [("aws_vpc.main","aws_vpc"),("aws_kms_key.data","aws_kms_key"),("aws_iam_role.emr_service[0]","aws_iam_role"),("aws_iam_role.emr_ec2[0]","aws_iam_role"),("aws_iam_instance_profile.emr[0]","aws_iam_instance_profile"),("aws_security_group.emr_primary[0]","aws_security_group"),("aws_security_group.emr_core[0]","aws_security_group"),("aws_security_group.emr_service_access[0]","aws_security_group"),("aws_subnet.data[\"us-east-2a\"]","aws_subnet")]]
  resources += [{"address":address,"type":kind,"values":values} for address,kind,values in [
   ("aws_vpc.main","aws_vpc",{"id":"vpc-current"}),
   ("aws_security_group.endpoint","aws_security_group",{"id":"sg-endpoint"}),
   ("aws_subnet.app[\"us-east-2a\"]","aws_subnet",{"id":"subnet-a","availability_zone":"us-east-2a"}),("aws_subnet.app[\"us-east-2b\"]","aws_subnet",{"id":"subnet-b","availability_zone":"us-east-2b"}),
   ("aws_iam_role.emr_ec2[0]","aws_iam_role",{"name":"scholarchain-course-emr-ec2"}),
   ("aws_security_group.emr_primary[0]","aws_security_group",{"name":"scholarchain-course-emr-primary"}),
   ("aws_security_group.emr_core[0]","aws_security_group",{"name":"scholarchain-course-emr-core"})]]
  resources += [{"address":f"aws_vpc_security_group_{direction}_rule.{suffix}[0]","type":f"aws_vpc_security_group_{direction}_rule","values":{"security_group_id":"sg-endpoint" if direction=="ingress" else None,"referenced_security_group_id":"sg-endpoint" if direction=="egress" else None,"ip_protocol":"tcp","from_port":443,"to_port":443}} for direction,suffix in [("egress","emr_primary_endpoint"),("ingress","endpoint_emr_primary"),("egress","emr_core_endpoint"),("ingress","endpoint_emr_core")]]
  role_arn="arn:aws:iam::123456789012:role/scholarchain-course-emr-ec2"
  sts_policy=json.dumps({"Version":"2012-10-17","Statement":[{"Sid":"EmrNodeIdentityCheckOnly","Effect":"Allow","Action":["sts:GetCallerIdentity"],"Resource":["*"],"Principal":"*","Condition":{"StringEquals":{"aws:PrincipalArn":role_arn}}}]})
  resources.append({"address":'aws_vpc_endpoint.interface["sts"]',"type":"aws_vpc_endpoint","values":{"service_name":"com.amazonaws.us-east-2.sts","vpc_endpoint_type":"Interface","private_dns_enabled":True,"vpc_id":"vpc-current","subnet_ids":["subnet-a","subnet-b"],"security_group_ids":["sg-endpoint"],"policy":sts_policy}})
  self.plan={"planned_values":{"root_module":{"resources":resources}},"resource_changes":[{"address":"aws_emr_cluster.main[0]","type":"aws_emr_cluster","change":{"actions":["create"]}},{"address":"aws_emr_managed_scaling_policy.main[0]","type":"aws_emr_managed_scaling_policy","change":{"actions":["create"]}},{"address":"aws_kms_key.data","type":"aws_kms_key","change":{"actions":["update"]}},{"address":"aws_cloudwatch_dashboard.main","type":"aws_cloudwatch_dashboard","change":{"actions":["update"]}},{"address":'aws_vpc_endpoint.interface["sts"]',"type":"aws_vpc_endpoint","change":{"actions":["create"]}}]}
  self.save()
 def tearDown(self): self.tmp.cleanup()
 def save(self): self.path.write_text(json.dumps(self.plan)); watchdog=Path(__file__).resolve().parents[3]/'scripts/phase6/emr/ohio-candidate-20261112/bound_watchdog.py'; self.manifest={"schema":approval.EMR_ONLY_STAGE_SCHEMA,"source_sha":"a"*40,"account":"123456789012","region":"us-east-2","plan_sha256":"b"*64,"plan_json_sha256":approval.sha(self.path),"desired_role_counts":{r:0 for r in ROLES},"emr_action_inventory":sorted([{"address":a,"actions":actions} for a,actions in [("aws_cloudwatch_dashboard.main",["update"]),("aws_emr_cluster.main[0]",["create"]),("aws_emr_managed_scaling_policy.main[0]",["create"]),("aws_kms_key.data",["update"]),("aws_vpc_endpoint.interface[\"sts\"]",["create"]) ]],key=lambda row:row["address"]),"emr_bindings_sha256":"0"*64,"stop_watchdog_path":"scripts/phase6/emr/ohio-candidate-20261112/bound_watchdog.py","stop_watchdog_sha256":approval.sha(watchdog)}
 def bindings(self):
  rows=self.plan['planned_values']['root_module']['resources']; vals=next(x['values'] for x in rows if x['address']=='aws_emr_cluster.main[0]'); sec=next(x['values']['configuration'] for x in rows if x['address']=='aws_emr_security_configuration.main[0]')
  keys=("release_label","applications","service_role","ec2_attributes","master_instance_fleet","core_instance_fleet","security_configuration","ebs_root_volume_size","bootstrap_action","configurations_json","log_uri")
  scaling=next(x['values'] for x in rows if x['address']=='aws_emr_managed_scaling_policy.main[0]')
  proj={k:vals.get(k) for k in keys}; proj['security_configuration_json']=sec; proj['managed_scaling_policy']=scaling
  self.manifest['emr_bindings_sha256']=hashlib.sha256(json.dumps(proj,sort_keys=True,separators=(',',':')).encode()).hexdigest()
 def run_valid(self):
  self.bindings(); return approval.verify_emr_only_target(self.manifest,'a'*40,'123456789012','us-east-2','b'*64,self.path)
 def test_positive_zero_tasks_exactly_emr(self): self.assertIs(self.run_valid(),self.manifest)
 def test_positive_legitimate_unknown_computed_ids_and_shared_updates(self):
  cluster=next(x['values'] for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_cluster.main[0]')
  cluster['service_role']=None; cluster['security_configuration']=None
  for key in ('instance_profile','emr_managed_master_security_group','emr_managed_slave_security_group','service_access_security_group'): cluster['ec2_attributes'][key]=None
  self.save(); self.assertIs(self.run_valid(),self.manifest)
 def test_refuse_unlisted_kms_update(self):
  self.plan['resource_changes'][2]['address']='aws_kms_key.unowned'; self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_excess_scaling(self):
  scaling=next(x['values'] for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_managed_scaling_policy.main[0]'); scaling['compute_limits']['maximum_capacity_units']=4; self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_three_units_excluding_primary(self):
  scaling=next(x['values'] for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_managed_scaling_policy.main[0]')['compute_limits']
  scaling.update(maximum_capacity_units=3,maximum_ondemand_capacity_units=3,maximum_core_capacity_units=2); self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_on_demand_capacity_below_two(self):
  scaling=next(x['values'] for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_managed_scaling_policy.main[0]')['compute_limits']
  scaling['maximum_ondemand_capacity_units']=1; self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_invalid_unit_type_alias(self):
  scaling=next(x['values'] for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_managed_scaling_policy.main[0]')['compute_limits']
  scaling['unit_type']='FleetUnits'; self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_instance_weight_above_one(self):
  cluster=next(x['values'] for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_cluster.main[0]')
  cluster['master_instance_fleet']['instance_type_configs'][0]['weighted_capacity']=2
  self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_route_detection_keeps_normal_metadata_and_positive_activation(self):
  gate_plan={"planned_values":{"root_module":{"resources":[{"address":f'aws_ecs_service.service["{r}"]',"values":{"desired_count":0}} for r in ROLES]}},"resource_changes":[]}
  self.path.write_text(json.dumps(gate_plan)); descriptor=Path(self.tmp.name)/'stage.json'; descriptor.write_text(json.dumps({"schema":approval.EMR_ONLY_STAGE_SCHEMA}))
  self.assertEqual(gate.detect_activation(self.path,descriptor),"EMR_ONLY_PREREQUISITE")
  self.assertEqual(gate.detect_activation(self.path),"NO_TASK_ACTIVATION")
  for resource in gate_plan['planned_values']['root_module']['resources']: resource['values']['desired_count']=1
  self.path.write_text(json.dumps(gate_plan)); self.assertEqual(gate.detect_activation(self.path),"ACTIVATION_REQUIRED")
  self.assertRaises(gate.Refused,gate.detect_activation,self.path,descriptor)
 def test_refuse_service_activation(self):
  self.plan['planned_values']['root_module']['resources'][0]['values']['desired_count']=1; self.save(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_wrong_source_and_watchdog_hash(self):
  self.bindings(); self.assertRaises(approval.Invalid,approval.verify_emr_only_target,self.manifest,'c'*40,'123456789012','us-east-2','b'*64,self.path)
  self.manifest['stop_watchdog_sha256']='0'*64; self.assertRaises(approval.Invalid,self.run_valid)
 def test_missing_apply_descriptor_is_a_refusal_before_path_reads(self):
  approval_path=Path(self.tmp.name)/'first-use-plan-only.json'; approval_path.write_text('{}')
  args=type('Args',(),{'approval':str(approval_path),'identity':None,'mode':'apply','manifest':None})()
  with self.assertRaisesRegex(approval.Invalid,'first-use plan-only approval cannot authorize apply'):
   approval.check(args)
 def test_refuse_operator_nat_secret_version_and_unrelated_mutation(self):
  for row in ({"address":"aws_iam_role.private_operator[0]","type":"aws_iam_role","values":{}},{"address":"aws_nat_gateway.runtime[0]","type":"aws_nat_gateway","values":{}},{"address":"aws_secretsmanager_secret_version.x","type":"aws_secretsmanager_secret_version","values":{}}):
   self.plan['planned_values']['root_module']['resources'].append(row); self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid); self.plan['planned_values']['root_module']['resources'].pop()
  self.plan['resource_changes'].append({"address":"aws_s3_bucket.x","type":"aws_s3_bucket","change":{"actions":["delete"]}}); self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_missing_tls_or_encryption(self):
  secrow=next(x for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_security_configuration.main[0]'); sec=json.loads(secrow['values']['configuration']); sec['EncryptionConfiguration']['EnableInTransitEncryption']=False; secrow['values']['configuration']=json.dumps(sec); self.save(); self.bindings(); self.assertRaises(approval.Invalid,self.run_valid)
 def test_refuse_missing_or_incorrect_imdsv2_hop_limit(self):
  secrow=next(x for x in self.plan['planned_values']['root_module']['resources'] if x['address']=='aws_emr_security_configuration.main[0]')
  original=json.loads(secrow['values']['configuration'])
  for value in (None, {'MinimumInstanceMetadataServiceVersion':1,'HttpPutResponseHopLimit':1},
                {'MinimumInstanceMetadataServiceVersion':2,'HttpPutResponseHopLimit':2},
                {'MinimumInstanceMetadataServiceVersion':True,'HttpPutResponseHopLimit':1}):
   sec=json.loads(json.dumps(original))
   if value is None: sec.pop('InstanceMetadataServiceConfiguration')
   else: sec['InstanceMetadataServiceConfiguration']=value
   secrow['values']['configuration']=json.dumps(sec); self.save(); self.bindings()
   with self.assertRaisesRegex(approval.Invalid,'IMDSv2 with hop limit 1'): self.run_valid()
  secrow['values']['configuration']=json.dumps(original); self.save(); self.bindings()
  self.assertIs(self.run_valid(),self.manifest)

 def test_refuse_wrong_account_region_and_plan_bindings(self):
  self.bindings()
  for args in [('a'*40,'000000000000','us-east-2','b'*64),('a'*40,'123456789012','us-west-2','b'*64),('a'*40,'123456789012','us-east-2','c'*64)]: self.assertRaises(approval.Invalid,approval.verify_emr_only_target,self.manifest,*args,self.path)

 def test_emr_first_exact_seven_endpoints_optional_budget_and_graph_lock(self):
  from hashlib import sha256
  resources=self.plan['planned_values']['root_module']['resources']
  by={row['address']:row for row in resources}
  by['aws_vpc.main']['values']={'id':'vpc-current'}
  by['aws_security_group.emr_primary[0]']['values']={'name':'scholarchain-course-emr-primary','id':'sg-primary'}
  by['aws_security_group.emr_core[0]']['values']={'name':'scholarchain-course-emr-core','id':'sg-core'}
  by['aws_iam_role.emr_ec2[0]']['values']={'name':'scholarchain-course-emr-ec2','arn':None}
  resources.extend([
   {'address':'aws_security_group.endpoint','type':'aws_security_group','values':{'id':'sg-endpoint'}},
   {'address':'aws_subnet.app["us-east-2a"]','type':'aws_subnet','values':{'id':'subnet-a','availability_zone':'us-east-2a'}},
   {'address':'aws_subnet.app["us-east-2b"]','type':'aws_subnet','values':{'id':'subnet-b','availability_zone':'us-east-2b'}},
   {'address':'aws_s3_bucket.lake["raw"]','type':'aws_s3_bucket','values':{'bucket':'synthetic-raw-bucket','arn':'arn:aws:s3:::synthetic-raw-bucket'}},
   {'address':'aws_s3_bucket.lake["artifacts"]','type':'aws_s3_bucket','values':{'bucket':'synthetic-artifacts-bucket','arn':'arn:aws:s3:::synthetic-artifacts-bucket'}},
   {'address':'aws_s3_bucket.lake["graph"]','type':'aws_s3_bucket','values':{'bucket':'synthetic-graph-bucket','arn':'arn:aws:s3:::synthetic-graph-bucket'}},
  ])
  for name in approval.EMR_FIRST_ENDPOINT_NAMES:
   endpoint={'address':f'aws_vpc_endpoint.interface["{name}"]','type':'aws_vpc_endpoint','values':{
     'service_name':f'com.amazonaws.us-east-2.{name}','vpc_endpoint_type':'Interface','private_dns_enabled':True,
     'vpc_id':'vpc-current','subnet_ids':['subnet-a','subnet-b'],'security_group_ids':['sg-endpoint']}}
   if name=='sts':
    role_arn='arn:aws:iam::123456789012:role/scholarchain-course-emr-ec2'
    endpoint['values']['policy']=json.dumps({'Version':'2012-10-17','Statement':[{'Sid':'EmrNodeIdentityCheckOnly','Effect':'Allow','Action':['sts:GetCallerIdentity'],'Resource':['*'],'Principal':'*','Condition':{'StringEquals':{'aws:PrincipalArn':role_arn}}}]})
   resources.append(endpoint)
  for kind,suffix in [('primary','emr_primary_endpoint'),('core','emr_core_endpoint')]:
   resources.append({'address':f'aws_vpc_security_group_egress_rule.{suffix}[0]','type':'aws_vpc_security_group_egress_rule','values':{'referenced_security_group_id':'sg-endpoint','ip_protocol':'tcp','from_port':443,'to_port':443}})
   resources.append({'address':f'aws_vpc_security_group_ingress_rule.endpoint_emr_{kind}[0]','type':'aws_vpc_security_group_ingress_rule','values':{'security_group_id':'sg-endpoint','ip_protocol':'tcp','from_port':443,'to_port':443}})
  budget_address='aws_budgets_budget.monthly_gross_monitor[0]'; email='monitor@example.invalid'
  values={'account_id':'123456789012','name':'scholarchain-phase12-monthly-gross-monitor','budget_type':'COST','time_unit':'MONTHLY','limit_amount':'20','limit_unit':'USD',
    'cost_types':[{'include_credit':False,'include_refund':False,'include_tax':True}],
    'notification':[{'threshold':n,'notification_type':'ACTUAL','threshold_type':'ABSOLUTE_VALUE','comparison_operator':'GREATER_THAN','subscriber_email_addresses':[email],'subscriber_sns_topic_arns':[]} for n in (10,15,20)]}
  resources.append({'address':budget_address,'type':'aws_budgets_budget','values':values})
  budget_change={'address':budget_address,'mode':'managed','type':'aws_budgets_budget','change':{'actions':['create'],'before':None,'after':values,'replace_paths':[]}}
  lock_address='aws_s3_bucket_object_lock_configuration.published_loader_graph[0]'
  lock_after={'bucket':'synthetic-graph-bucket','rule':[{'default_retention':[{'mode':'COMPLIANCE','days':7}]}]}
  lock_change={'address':lock_address,'mode':'managed','type':'aws_s3_bucket_object_lock_configuration','change':{'actions':['create'],'before':None,'after':lock_after,'replace_paths':[]}}
  for name in approval.EMR_FIRST_ENDPOINT_NAMES:
   if name == "sts":
    continue
   self.plan['resource_changes'].append({'address':f'aws_vpc_endpoint.interface["{name}"]','mode':'managed','type':'aws_vpc_endpoint','change':{'actions':['create']}})
  self.plan['resource_changes'].extend([budget_change,lock_change])
  self.save(); self.bindings(); self.manifest['schema']=approval.EMR_FIRST_STAGE_SCHEMA
  endpoint_addresses=sorted(f'aws_vpc_endpoint.interface["{n}"]' for n in approval.EMR_FIRST_ENDPOINT_NAMES)
  self.manifest['interface_endpoint_addresses']=endpoint_addresses
  self.manifest['budget_monitor']={'address':budget_address,'recipient_sha256':sha256(email.encode()).hexdigest()}
  self.manifest['graph_object_lock_create_address']=lock_address
  base=[{'address':a,'actions':actions} for a,actions in [
    ('aws_cloudwatch_dashboard.main',['update']),('aws_emr_cluster.main[0]',['create']),
    ('aws_emr_managed_scaling_policy.main[0]',['create']),('aws_kms_key.data',['update'])]]
  expected=base+[{'address':a,'actions':['create']} for a in endpoint_addresses]
  expected.extend([{'address':budget_address,'actions':['create']},{'address':lock_address,'actions':['create']}])
  self.manifest['emr_action_inventory']=sorted(expected,key=lambda row:row['address'])
  self.assertIs(approval.verify_emr_only_target(self.manifest,'a'*40,'123456789012','us-east-2','b'*64,self.path),self.manifest)
  values['limit_amount']=20.0; budget_change['change']['after']=values; next(row for row in resources if row['address']==budget_address)['values']=values
  self.path.write_text(json.dumps(self.plan)); self.manifest['plan_json_sha256']=approval.sha(self.path)
  self.assertIs(approval.verify_emr_only_target(self.manifest,'a'*40,'123456789012','us-east-2','b'*64,self.path),self.manifest)
  values['limit_amount']=20.01; self.path.write_text(json.dumps(self.plan)); self.manifest['plan_json_sha256']=approval.sha(self.path)
  with self.assertRaises(approval.Invalid): approval.verify_emr_only_target(self.manifest,'a'*40,'123456789012','us-east-2','b'*64,self.path)
  values['limit_amount']=20.0; self.path.write_text(json.dumps(self.plan)); self.manifest['plan_json_sha256']=approval.sha(self.path)
  stsrow=[row for row in resources if row['address']=='aws_vpc_endpoint.interface["sts"]'][-1]; valid_policy=stsrow['values']['policy']
  wrong_principal=json.loads(valid_policy); wrong_principal['Statement'][0]['Principal']={'AWS':role_arn}
  wrong_condition=json.loads(valid_policy); wrong_condition['Statement'][0]['Condition']['StringEquals']['aws:PrincipalArn']='arn:aws:iam::123456789012:role/other'
  for bad_policy in (wrong_principal,wrong_condition):
   stsrow['values']['policy']=json.dumps(bad_policy); self.path.write_text(json.dumps(self.plan)); self.manifest['plan_json_sha256']=approval.sha(self.path); self.bindings()
   with self.assertRaises(approval.Invalid): approval.verify_emr_only_target(self.manifest,'a'*40,'123456789012','us-east-2','b'*64,self.path)
  stsrow['values']['policy']=valid_policy; self.path.write_text(json.dumps(self.plan)); self.manifest['plan_json_sha256']=approval.sha(self.path); self.bindings()
  self.assertIs(approval.verify_emr_only_target(self.manifest,'a'*40,'123456789012','us-east-2','b'*64,self.path),self.manifest)
  descriptor=Path(self.tmp.name)/'emr-first.json'; descriptor.write_text(json.dumps(self.manifest))
  self.assertEqual(gate.detect_activation(self.path,descriptor),'EMR_ONLY_PREREQUISITE')
  self.manifest['interface_endpoint_addresses'].append('aws_vpc_endpoint.interface["ecs"]')
  self.assertRaises(approval.Invalid,approval.verify_emr_only_target,self.manifest,'a'*40,'123456789012','us-east-2','b'*64,self.path)

if __name__=='__main__': unittest.main(verbosity=2)

