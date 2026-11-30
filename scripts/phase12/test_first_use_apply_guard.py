import importlib.util
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

MODULE = Path(__file__).resolve().parent / "first_use_apply_guard.py"
CAPTURED_N03 = b'{\r\n    "Urls": null,\r\n    "NextToken": null\r\n}\r\n'
spec = importlib.util.spec_from_file_location("first_use_apply_guard", MODULE)
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)

class FirstUseApplyGuardTests(unittest.TestCase):
    def inventory(self, actions=None, count=3):
        rows = [{"address": f"aws_test.resource[{i}]", "change": {"actions": actions or ["create"]}}
                for i in range(count)]
        expected = [{"address": f"aws_test.resource[{i}]", "actions": ["create"]} for i in range(count)]
        review = {"kind": "SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1", "source_sha": guard.PLAN_SOURCE_SHA,
                  "reviewed_controls": ["iam", "network", "encryption"],
                  "plan_sha256": guard.PLAN_SHA256, "plan_json_sha256": guard.PLAN_JSON_SHA256,
                  "account": "001531385091", "region": "us-east-2",
                  "resource_actions": expected, "stateful_action_addresses": [x["address"] for x in expected]}
        return {"resource_changes": rows}, review

    def test_create_only_inventory_accepts_complete_review(self):
        plan, review = self.inventory()
        self.assertEqual(len(guard.verify_create_inventory(plan, review, "001531385091", "us-east-2", expected_count=3)), 3)

    def test_update_delete_replace_and_import_like_actions_rejected(self):
        for actions in (["update"], ["delete"], ["delete", "create"], ["create", "delete"], ["no-op"]):
            with self.subTest(actions=actions):
                plan, review = self.inventory()
                plan["resource_changes"][0]["change"]["actions"] = actions
                with self.assertRaises(guard.Refused):
                    guard.verify_create_inventory(plan, review, "001531385091", "us-east-2", expected_count=3)

    def test_review_account_or_region_mismatch_rejected(self):
        plan, review = self.inventory()
        review["region"] = "us-west-2"
        with self.assertRaises(guard.Refused):
            guard.verify_create_inventory(plan, review, "001531385091", "us-east-2", expected_count=3)

    def test_wrong_action_count_rejected(self):
        plan, review = self.inventory()
        with self.assertRaises(guard.Refused):
            guard.verify_create_inventory(plan, review, "001531385091", "us-east-2", expected_count=4)
    def test_missing_reviewed_action_rejected(self):
        plan, review = self.inventory()
        review["resource_actions"].pop()
        with self.assertRaises(guard.Refused):
            guard.verify_create_inventory(plan, review, "001531385091", "us-east-2", expected_count=3)

    def test_fresh_collision_receipt_requires_four_matching_response_hashes(self):
        from datetime import datetime, timezone
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)
            payloads={"N01":{"Names":[],"NextToken":None},"N02":{"Names":[],"NextToken":None},
                      "N03":{"Urls":[],"NextToken":None},"N04":{"Clusters":[],"Failures":[]}}
            hashes={}
            for key,value in payloads.items():
                path=folder/(key+".json"); path.write_text(json.dumps(value)); hashes[key]=guard.sha(path)
            receipt={"schema":"scholarchain.phase12.name-absence.v1","plan_sha256":guard.PLAN_SHA256,
                "account":"001531385091","region":"us-east-2","principal_arn":"arn:aws:sts::001531385091:assumed-role/TestRole/session",
                "observed_at":"2026-11-24T23:00:00+00:00","expected_names":guard.EXPECTED_NAMES,
                "existing_names":[],"source_request_sha256":guard.NAMECHECK_REQUEST_SHA256,"response_sha256s":hashes}
            path=folder/"receipt.json"; path.write_text(json.dumps(receipt))
            now=datetime.fromisoformat("2026-11-24T23:02:00+00:00")
            response=folder/"N04.json"
            def verify_n04(arn, clusters=None, extra=None):
                n04={"Clusters":clusters or [],"Failures":[{"Arn":arn,"Reason":"MISSING"}]}
                if extra: n04.update(extra)
                response.write_text(json.dumps(n04)); receipt["response_sha256s"]["N04"]=guard.sha(response)
                path.write_text(json.dumps(receipt))
                return guard.verify_collision_receipt(path,"001531385091","us-east-2",receipt["principal_arn"],guard.EXPECTED_NAMES,now)
            cluster_arn="arn:aws:ecs:us-east-2:001531385091:cluster/scholarchain-course"
            self.assertEqual(verify_n04("scholarchain-course"),receipt)
            self.assertEqual(verify_n04(cluster_arn),receipt)
            invalid_arns=(None,"arn:aws:ecs:us-west-2:001531385091:cluster/scholarchain-course",
                          "arn:aws:ecs:us-east-2:999999999999:cluster/scholarchain-course",
                          "arn:aws:ecs:us-east-2:001531385091:cluster/other")
            for bad_arn in invalid_arns:
                with self.subTest(arn=bad_arn), self.assertRaises(guard.Refused): verify_n04(bad_arn)
            with self.assertRaises(guard.Refused): verify_n04("scholarchain-course",extra={"Unexpected":True})
            with self.assertRaises(guard.Refused): verify_n04("scholarchain-course",clusters=[{"Name":"scholarchain-course"}])

    def _verify_queue_fixture(self, queue_raw):
        from datetime import datetime, timezone
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)
            raw={"N01":b'{"Names":[],"NextToken":null}',
                 "N02":b'{"Names":[],"NextToken":null}',
                 "N03":queue_raw,
                 "N04":b'{"Clusters":[],"Failures":[{"Arn":"scholarchain-course","Reason":"MISSING"}]}' }
            hashes={}
            for key,body in raw.items():
                target=folder/(key+".json"); target.write_bytes(body); hashes[key]=guard.sha(target)
            receipt={"schema":"scholarchain.phase12.name-absence.v1","plan_sha256":guard.PLAN_SHA256,
              "account":"001531385091","region":"us-east-2",
              "principal_arn":"arn:aws:sts::001531385091:assumed-role/TestRole/session",
              "observed_at":"2026-11-24T23:00:00Z","expected_names":guard.EXPECTED_NAMES,
              "existing_names":[],"source_request_sha256":guard.NAMECHECK_REQUEST_SHA256,"response_sha256s":hashes}
            path=folder/"receipt.json"; path.write_text(json.dumps(receipt),encoding="utf-8")
            now=datetime(2026,11,24,23,2,tzinfo=timezone.utc)
            return guard.verify_collision_receipt(path,receipt["account"],receipt["region"],receipt["principal_arn"],guard.EXPECTED_NAMES,now)

    def test_captured_null_queue_urls_accepts_with_exact_hash_and_controlled_clock(self):
        raw=CAPTURED_N03
        self.assertEqual(len(raw),48)
        self.assertEqual(hashlib.sha256(raw).hexdigest(),"22a9218d0ea6c4a71f41830691ca7e4764b09ae4081cac86e167ec29e0f8a8c9")
        self.assertEqual(json.loads(raw),{"Urls":None,"NextToken":None})
        self.assertEqual(self._verify_queue_fixture(raw)["response_sha256s"]["N03"],hashlib.sha256(raw).hexdigest())

    def test_empty_queue_url_list_accepts(self):
        self._verify_queue_fixture(b'{"Urls":[],"NextToken":""}')

    def test_queue_schema_token_and_target_failures_rejected(self):
        invalid=(
          b'{"NextToken":null}',
          b'{"Urls":null}',
          b'{"Urls":null,"NextToken":null,"Unexpected":1}',
          b'{"Urls":7,"NextToken":null}',
          b'{"Urls":[7],"NextToken":null}',
          b'{"Urls":["https://sqs.us-east-2.amazonaws.com/999999999999/foreign"],"NextToken":null}',
          b'{"Urls":["https://sqs.us-west-2.amazonaws.com/001531385091/foreign"],"NextToken":null}',
          b'{"Urls":null,"NextToken":"page-2"}',
        )
        for raw in invalid:
            with self.subTest(raw=raw), self.assertRaises(guard.Refused): self._verify_queue_fixture(raw)

    def test_absent_state_receipt_never_fabricates_lineage(self):
        with tempfile.TemporaryDirectory() as tmp:
            campaign = Path(tmp) / "campaign"
            path = campaign / "state" / "terraform.tfstate"
            data = campaign / "tf-data"
            root = campaign / "tf-root"
            plan = campaign / "plan.tfplan"
            backend = {"state_path": str(path), "state_lineage": None, "serial": None, "state_sha256": None}
            backend.update({"backend_key": str(path), "tf_data_dir": str(data), "campaign_id": "campaign"})
            self.assertEqual(guard.verify_absent_state_path(backend, path, data, root, plan), path)
            backend["state_lineage"] = "invented"
            with self.assertRaises(guard.Refused):
                guard.verify_absent_state_path(backend, path, data, root, plan)

    def test_preexisting_state_and_backup_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            campaign = Path(tmp) / "campaign"
            path = campaign / "state" / "terraform.tfstate"
            data = campaign / "tf-data"
            root = campaign / "tf-root"
            plan = campaign / "plan.tfplan"
            path.parent.mkdir(parents=True)
            path.write_text("synthetic", encoding="utf-8")
            backend = {"state_path": str(path), "backend_key": str(path), "tf_data_dir": str(data),
                       "campaign_id": "campaign", "state_lineage": None, "serial": None, "state_sha256": None}
            with self.assertRaises(guard.Refused):
                guard.verify_absent_state_path(backend, path, data, root, plan)
            path.unlink()
            Path(str(path) + ".backup").write_text("synthetic", encoding="utf-8")
            with self.assertRaises(guard.Refused):
                guard.verify_absent_state_path(backend, path, data, root, plan)

if __name__ == "__main__":
    unittest.main()








