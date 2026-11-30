import importlib.util, sys, unittest
from pathlib import Path
sys.dont_write_bytecode=True
APPROVAL_PATH=Path(__file__).resolve().parents[1]/"approval.py"
spec=importlib.util.spec_from_file_location("plan29_candidate_approval",APPROVAL_PATH)
approval=importlib.util.module_from_spec(spec); sys.modules[spec.name]=approval; spec.loader.exec_module(approval)
CURRENT="j-01269891GH127TIYYI1T"
PLAN30_TERMINATED="j-012651526IJ35B694O2Q"
PLAN31_TERMINATED="j-00092022ONU8QK8SSUTC"
class Plan29TerminatedScalingPredecessorTests(unittest.TestCase):
 def make(self, cluster_id, provider_id=None):
  provider_id=cluster_id if provider_id is None else provider_id
  limits=[{"minimum_capacity_units":1,"maximum_capacity_units":2,"maximum_ondemand_capacity_units":2,"maximum_core_capacity_units":2,"unit_type":"InstanceFleetUnits"}]
  row={"address":"aws_emr_managed_scaling_policy.main[0]","mode":"managed","type":"aws_emr_managed_scaling_policy","action_reason":"replace_because_cannot_update","change":{"actions":["delete","create"],"replace_paths":[["cluster_id"]],"before":{"cluster_id":cluster_id,"id":provider_id,"compute_limits":limits,"region":"us-east-2","scaling_strategy":None,"utilization_performance_index":None},"after":{"compute_limits":limits,"region":"us-east-2","scaling_strategy":None,"utilization_performance_index":None},"after_unknown":{"cluster_id":True,"compute_limits":[{}],"id":True}}}
  cluster={"address":"aws_emr_cluster.main[0]","mode":"managed","type":"aws_emr_cluster","change":{"actions":["create"],"before":None,"after_unknown":{"id":True}}}
  refs=["aws_emr_cluster.main[0].id","aws_emr_cluster.main[0]","aws_emr_cluster.main"]
  plan={"resource_changes":[cluster,row],"configuration":{"root_module":{"resources":[{"address":"aws_emr_managed_scaling_policy.main","mode":"managed","type":"aws_emr_managed_scaling_policy","expressions":{"cluster_id":{"references":refs}}}]}}}
  return row,plan
 def test_exact_new_terminated_predecessor_and_closed_set_refusals(self):
  row,plan=self.make(CURRENT); self.assertTrue(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
  row,plan=self.make(PLAN30_TERMINATED); self.assertTrue(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
  row,plan=self.make(PLAN31_TERMINATED); self.assertTrue(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
  row,plan=self.make("j-01269891GH127TIYYJ1T"); self.assertFalse(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
  row,plan=self.make("j-00000000000000000000"); self.assertFalse(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
  row,plan=self.make("j-00092022ONU8QK8SSUTX"); self.assertFalse(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
  row,plan=self.make(CURRENT,"j-00265591IG0OFTO6KOPZ"); self.assertFalse(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
 def test_plan31_id_does_not_bypass_replacement_shape_or_region_guards(self):
  row,plan=self.make(PLAN31_TERMINATED)
  row["change"]["replace_paths"]=[["compute_limits"]]
  self.assertFalse(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
  row,plan=self.make(PLAN31_TERMINATED)
  self.assertFalse(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-west-2"))
  row,plan=self.make(PLAN31_TERMINATED)
  row["address"]="aws_emr_managed_scaling_policy.other[0]"
  self.assertFalse(approval._verify_emr_scaling_policy_cluster_replacement(row,plan,"us-east-2"))
if __name__=="__main__": unittest.main()
