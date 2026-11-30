import hashlib, json, tempfile, unittest, os, sys, time
from pathlib import Path
from collectors import parse_cli_json, normalize_capacity, normalize_cloudwatch, collect_from_files, collect_native, command_recipe, cloudwatch_recipe, write_immutable, Refused, operational_main

class CollectorTests(unittest.TestCase):
 def test_typed_recipes_and_native_cloudwatch_fake_executor(self):
  ecs=command_recipe("ecs",region="us-east-1",cluster_arn="arn:aws:ecs:us-east-1:123456789012:cluster/c",service_arn="arn:aws:ecs:us-east-1:123456789012:service/c/s")
  self.assertIn(ecs.request_identity["cluster_arn"],ecs.argv)
  with self.assertRaises(ValueError): command_recipe("ecs",region="us-east-1",cluster_arn="arn:aws:ecs:us-east-1:123456789012:cluster/c",service_arn="arn:aws:ecs:us-east-1:123456789012:service/other/s")
  fleet=command_recipe("emr-fleets",region="us-east-1",cluster_id="j-ABCDEF12345678",fleet_id="if-123")
  self.assertIn("if-123",fleet.request_identity["fleet_id"])
  inst=command_recipe("emr-instances",region="us-east-1",cluster_id="j-ABCDEF12345678",instance_id="i-123")
  self.assertIn("j-ABCDEF12345678",inst.argv)
  sqs=command_recipe("sqs",region="us-east-1",queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/q",queue_arn="arn:aws:sqs:us-east-1:123456789012:q")
  self.assertIn(sqs.request_identity["queue_url"],sqs.argv)
  query={"Id":"m1","MetricStat":{"Metric":{"Namespace":"AWS/ECS","MetricName":"RunningTaskCount","Dimensions":[{"Name":"ServiceName","Value":"svc"}]},"Period":60,"Stat":"Average"}}
  cw=cloudwatch_recipe(region="us-east-1",resource_id="svc",request_document={"MetricDataQueries":[query]})
  cwraw=cw.request_bytes
  class Fake:
   def execute(self,argv,*,deadline,max_bytes):
    self.assertion=argv
    return b'{"MetricDataResults":[{"Id":"m1","StatusCode":"PartialData","Values":[2],"Timestamps":["2026-01-01T00:00:00Z"]}]}'
  with tempfile.TemporaryDirectory() as td:
   receipt=collect_native([cw],executor=Fake(),run_id="r",archive_dir=Path(td)/"archive")
   result=receipt["results"][0]
   self.assertEqual(result["record"]["metrics"]["m1"]["status"],"UNOBSERVED")
   self.assertEqual(result["request_bytes_sha256"],hashlib.sha256(cwraw).hexdigest())
   self.assertTrue(Path(td,"archive",result["archive_file"]).exists())
 def test_invalid_timestamps_and_duplicate_cloudwatch_ids(self):
  raw=b'{"MetricDataResults":[]}'
  query={"Id":"m1","MetricStat":{"Metric":{"Namespace":"AWS/ECS","MetricName":"RunningTaskCount","Dimensions":[{"Name":"ServiceName","Value":"svc"}]},"Period":60,"Stat":"Average"}}
  bind={"resource_id":"svc","queries":[query]}
  with self.assertRaises(ValueError): normalize_cloudwatch({"MetricDataResults":[{"Id":"m1","StatusCode":"Complete","Values":[1],"Timestamps":["2026-01-01T00:00:00"]}]},request_binding=bind,expected_metric_ids=["m1"],resource_id="svc",source_bytes=b'{"MetricDataResults":[{"Id":"m1","StatusCode":"Complete","Values":[1],"Timestamps":["2026-01-01T00:00:00"]}]}',run_id="r")
  with self.assertRaises(ValueError): cloudwatch_recipe(region="us-east-1",resource_id="svc",request_document={"MetricDataQueries":[query,query]})
 def test_exact_ecs_schema_resource_and_hash(self):
  raw=json.dumps({"services":[{"clusterArn":"cluster/a","serviceArn":"service/a","desiredCount":4,"runningCount":3,"pendingCount":1}]}).encode()
  got=normalize_capacity(parse_cli_json(raw),service="ecs",resource_id="service/a",run_id="r",source_bytes=raw)
  self.assertEqual(got["metrics"],{"desired_tasks":4,"running_tasks":3,"pending_tasks":1}); self.assertEqual(got["source_sha256"],hashlib.sha256(raw).hexdigest()); self.assertEqual(got["classification"],"UNVERIFIED_IMPORTED_DOCUMENT")
  with self.assertRaises(ValueError): normalize_capacity(parse_cli_json(raw),service="ecs",resource_id="service/other",run_id="r",source_bytes=raw)
 def test_emr_fleet_units_and_instances_not_capacity(self):
  raw=json.dumps({"InstanceFleets":[{"Id":"fleet-1","InstanceFleetType":"CORE","TargetOnDemandCapacity":10,"TargetSpotCapacity":2,"ProvisionedOnDemandCapacity":5,"ProvisionedSpotCapacity":1}]}).encode()
  got=normalize_capacity(parse_cli_json(raw),service="emr-fleets",resource_id="fleet-1",run_id="r",source_bytes=raw)
  self.assertEqual(got["metrics"]["capacity_unit"],"fleet_capacity_units")
  inst=b'{"Instances":[{"Id":"i-1","Status":{"State":"RUNNING"},"InstanceFleetId":"fleet-1"}]}'
  self.assertEqual(normalize_capacity(parse_cli_json(inst),service="emr-instances",resource_id="i-1",run_id="r",source_bytes=inst)["metrics"],{"instance_fleet_id":"fleet-1"})
 def test_sqs_and_cloudwatch_bindings(self):
  raw=b'{"Attributes":{"QueueArn":"arn:q","ApproximateNumberOfMessages":"2","ApproximateNumberOfMessagesNotVisible":"1","ApproximateNumberOfMessagesDelayed":"0"}}'
  got=normalize_capacity(parse_cli_json(raw),service="sqs",resource_id="arn:q",run_id="r",source_bytes=raw)
  self.assertEqual(got["metrics"]["ApproximateNumberOfMessages"],2)
  query={"Id":"m1","MetricStat":{"Metric":{"Dimensions":[{"Name":"Service","Value":"svc/a"}]}}}
  doc={"MetricDataResults":[{"Id":"m1","StatusCode":"Complete","Values":[2.0],"Timestamps":["2026-01-01T00:00:00Z"]}]}
  cwraw=json.dumps(doc).encode(); cw=normalize_cloudwatch(doc,request_binding={"resource_id":"svc/a","queries":[query]},expected_metric_ids=["m1"],resource_id="svc/a",source_bytes=cwraw,run_id="r")
  self.assertEqual(cw["metrics"]["m1"]["status"],"OBSERVED")
  with self.assertRaises(ValueError): normalize_cloudwatch(doc,request_binding={"resource_id":"other","queries":[query]},expected_metric_ids=["m1"],resource_id="svc/a",source_bytes=b"{}",run_id="r")
 def test_malformed_numbers_files_and_default_off(self):
  raw=b'{"services":[{"clusterArn":"c","serviceArn":"s","desiredCount":true,"runningCount":0,"pendingCount":0}]}'
  with self.assertRaises(ValueError): normalize_capacity(parse_cli_json(raw),service="ecs",resource_id="s",run_id="r",source_bytes=raw)
  with tempfile.TemporaryDirectory() as td:
   p=Path(td)/"fixture.json"; p.write_bytes(b'{"services":[{"clusterArn":"c","serviceArn":"s","desiredCount":1,"runningCount":1,"pendingCount":0}]}')
   receipt=collect_from_files([p],service="ecs",resource_id="s",run_id="r",archive_dir=Path(td)/"archive")
   self.assertEqual(receipt["classification"],"UNVERIFIED_IMPORT_OFFLINE"); self.assertTrue((Path(td)/"archive"/"receipt.json").exists())
   with self.assertRaises(FileExistsError): write_immutable(Path(td)/"raw",b"{}"); write_immutable(Path(td)/"raw",b"x")
  with self.assertRaises(ValueError): parse_cli_json(b'{"x":NaN}')
  with self.assertRaises(Refused): operational_main([])
 def test_fifo_queue_binding(self):
  good=command_recipe("sqs",region="us-east-1",queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/jobs.fifo",queue_arn="arn:aws:sqs:us-east-1:123456789012:jobs.fifo")
  self.assertIn("https://sqs.us-east-1.amazonaws.com/123456789012/jobs.fifo",good.argv)
  with self.assertRaises(ValueError): command_recipe("sqs",region="us-east-1",queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/jobs.fifo",queue_arn="arn:aws:sqs:us-east-1:123456789012:other.fifo")
 def test_failure_receipt_preserves_completed_data_and_stops(self):
  raw=b'{"Attributes":{"QueueArn":"arn:aws:sqs:us-east-1:123456789012:q","ApproximateNumberOfMessages":"1","ApproximateNumberOfMessagesNotVisible":"0","ApproximateNumberOfMessagesDelayed":"0"}}'
  recipe=command_recipe("sqs",region="us-east-1",queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/q",queue_arn="arn:aws:sqs:us-east-1:123456789012:q")
  class Failing:
   calls=0
   def execute(self,argv,*,deadline,max_bytes):
    self.calls+=1
    if self.calls==1: return raw
    from collectors import ExecutionFailure
    raise ExecutionFailure("DEADLINE",b'{"partial":')
  with tempfile.TemporaryDirectory() as td:
   executor=Failing(); receipt=collect_native([recipe,recipe,recipe],executor=executor,run_id="r",archive_dir=Path(td)/"a")
   self.assertEqual(executor.calls,2); self.assertEqual(len(receipt["results"]),1)
   self.assertEqual(receipt["failure"]["classification"],"DEADLINE"); self.assertEqual(receipt["failure"]["external_outcome"],"UNCERTAIN")
   self.assertTrue((Path(td)/"a"/receipt["failure"]["partial_source"]).exists())
   self.assertTrue((Path(td)/"a"/"receipt.json").exists())
 def test_emr_marker_is_incomplete(self):
  recipe=command_recipe("emr-instances",region="us-east-1",cluster_id="j-ABCDEF12345678",instance_id="i-123")
  class Marker:
   def execute(self,*args,**kwargs): return b'{"Instances":[{"Id":"i-123","Status":{"State":"RUNNING"}}],"Marker":"more"}'
  with tempfile.TemporaryDirectory() as td:
   got=collect_native([recipe],executor=Marker(),run_id="r",archive_dir=Path(td)/"a")
   self.assertEqual(got["failure"]["classification"],"INCOMPLETE_INVENTORY_UNOBSERVED")
 def test_ecs_response_cluster_must_match_both_identities(self):
  recipe=command_recipe("ecs",region="us-east-1",cluster_arn="arn:aws:ecs:us-east-1:123456789012:cluster/c",service_arn="arn:aws:ecs:us-east-1:123456789012:service/c/s")
  class WrongCluster:
   def execute(self,*args,**kwargs): return b'{"services":[{"clusterArn":"arn:aws:ecs:us-east-1:123456789012:cluster/other","serviceArn":"arn:aws:ecs:us-east-1:123456789012:service/c/s","desiredCount":1,"runningCount":1,"pendingCount":0}]}'
  with tempfile.TemporaryDirectory() as td:
   got=collect_native([recipe],executor=WrongCluster(),run_id="r",archive_dir=Path(td)/"a")
   self.assertEqual(got["failure"]["classification"],"RESPONSE_VALIDATION_FAILURE")
 @unittest.skipUnless(os.name=="posix","POSIX process-group containment required")
 def test_subprocess_bounds_and_leader_exit_descendant(self):
  from collectors import SubprocessExecutor, ExecutionFailure
  ex=SubprocessExecutor()
  with self.assertRaises(ExecutionFailure) as caught:
   ex.execute([sys.executable,"-c","import sys;sys.stdout.write('x'*10000);sys.stdout.flush()"],deadline=time.monotonic()+3,max_bytes=100)
  self.assertEqual(caught.exception.kind,"OVERSIZE"); self.assertLessEqual(len(caught.exception.partial),100)
  code="import subprocess,sys;subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)']);print('leader-exit',flush=True)"
  data=ex.execute([sys.executable,"-c",code],deadline=time.monotonic()+3,max_bytes=1024)
  self.assertIn(b"leader-exit",data)
 @unittest.skipIf(os.name=="posix","non-POSIX refusal check")
 def test_subprocess_fails_closed_off_posix(self):
  from collectors import SubprocessExecutor
  with self.assertRaises(Refused): SubprocessExecutor().execute([sys.executable,"-c","pass"],deadline=time.monotonic()+1,max_bytes=100)
if __name__=="__main__": unittest.main()
