"""Full public-plan regressions for the EMR managed-resource tag repair.

All plan data is synthetic, copied from a public bounded plan projection, and
has no apply authority. No AWS, Terraform, or real state access is performed.
Set EMR_MANAGED_TAG_SOURCE_ROOT, EMR_MANAGED_TAG_FIXTURE_ROOT,
EMR_MANAGED_TAG_REFERENCE_ROOT, and EMR_MANAGED_TAG_POLICY_PROJECTION explicitly.
"""
from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest


def _required_path(name: str) -> Path:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"explicit {name} path is required")
    return Path(value).resolve(strict=True)


SOURCE_ROOT = _required_path("EMR_MANAGED_TAG_SOURCE_ROOT")
FIXTURE_ROOT = _required_path("EMR_MANAGED_TAG_FIXTURE_ROOT")
REFERENCE_ROOT = _required_path("EMR_MANAGED_TAG_REFERENCE_ROOT")
POLICY_PROJECTION = _required_path("EMR_MANAGED_TAG_POLICY_PROJECTION")

PLAN_FIXTURE = FIXTURE_ROOT / "SYNTHETIC-PUBLIC-RECOVERY-FIXTURE.json"
DESCRIPTOR_FIXTURE = FIXTURE_ROOT / "SYNTHETIC-DESCRIPTOR.json"
WATCHDOG_RELATIVE = Path("scripts/phase6/emr/ohio-candidate-20261112/bound_watchdog.py")
MANAGED_TAG = "for-use-with-amazon-emr-managed-policies"
ACCOUNT = "001531385091"
REGION = "us-east-2"
CLUSTER = "aws_emr_cluster.main[0]"
POLICY = "aws_iam_role_policy.emr_service[0]"
SG_ADDRESSES = (
    "aws_security_group.emr_primary[0]",
    "aws_security_group.emr_core[0]",
    "aws_security_group.emr_service_access[0]",
)
SUBNET_A = 'aws_subnet.data["us-east-2a"]'
SUBNET_B = 'aws_subnet.data["us-east-2b"]'
TAG_UPDATE_ADDRESSES = (*SG_ADDRESSES, SUBNET_A)


def _load_candidate_approval():
    """Copy exact candidate bytes into a temporary root for its watchdog lookup."""
    temp = tempfile.TemporaryDirectory(prefix="emr-managed-tag-public-")
    root = Path(temp.name)
    approval_path = SOURCE_ROOT / "scripts/phase12/approval.py"
    target_approval = root / "scripts/phase12/approval.py"
    target_approval.parent.mkdir(parents=True)
    shutil.copyfile(approval_path, target_approval)
    source_watchdog = REFERENCE_ROOT / WATCHDOG_RELATIVE
    target_watchdog = root / WATCHDOG_RELATIVE
    target_watchdog.parent.mkdir(parents=True)
    shutil.copyfile(source_watchdog, target_watchdog)
    assert hashlib.sha256(target_approval.read_bytes()).digest() == hashlib.sha256(approval_path.read_bytes()).digest()
    module_spec = importlib.util.spec_from_file_location("managed_tag_candidate_approval", target_approval)
    if module_spec is None or module_spec.loader is None:
        temp.cleanup()
        raise RuntimeError("candidate approval module could not be loaded")
    module = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(module)
    return temp, module


_APPROVAL_TEMP, APPROVAL = _load_candidate_approval()
_PLAN_BASE = json.loads(PLAN_FIXTURE.read_text(encoding="utf-8"))
_DESCRIPTOR_BASE = json.loads(DESCRIPTOR_FIXTURE.read_text(encoding="utf-8"))
_POLICY_PROJECTION = json.loads(POLICY_PROJECTION.read_text(encoding="utf-8"))
_POLICY_CHANGE = next(row for row in _POLICY_PROJECTION["iamPolicyChange"] if row["address"] == POLICY)


def _planned_resources(plan):
    return {row["address"]: row for row in plan["planned_values"]["root_module"]["resources"]}


def _change_rows(plan):
    return {row["address"]: row for row in plan["resource_changes"]}


def _policy_after(resources):
    expected = getattr(APPROVAL, "_expected_emr_service_policy", None)
    add_network = getattr(APPROVAL, "_add_exact_managed_network_statement", None)
    if not callable(expected) or not callable(add_network):
        raise RuntimeError("frozen candidate is missing the exact managed-network policy contract")
    current = expected(resources, ACCOUNT, REGION, updated=True)
    # Plan 09's applied/current policy is the public `afterPolicy` object (its
    # canonical digest is the separately recorded 77ed actual policy hash).
    if current != _POLICY_CHANGE["afterPolicy"]:
        raise AssertionError("candidate current-policy contract differs from public plan-09 77ed before-policy")
    return add_network(expected(resources, ACCOUNT, REGION, updated=True, managed_network=True),
                       resources, ACCOUNT, REGION)


def _apply_current_policy(plan):
    resources = _planned_resources(plan)
    resource_policy = resources[POLICY]["values"]
    before_policy = _POLICY_CHANGE["afterPolicy"]
    after_policy = _policy_after(resources)
    policy_change = _change_rows(plan)[POLICY]["change"]
    policy_change["actions"] = ["update"]
    policy_change["before"] = {
        "id": resource_policy.get("id"),
        "name": resource_policy.get("name"),
        "role": resource_policy.get("role"),
        "policy": json.dumps(before_policy, separators=(",", ":")),
    }
    policy_change["after"] = {
        "id": resource_policy.get("id"),
        "name": resource_policy.get("name"),
        "role": resource_policy.get("role"),
        "policy": json.dumps(after_policy, separators=(",", ":")),
    }
    policy_change["replace_paths"] = []
    policy_change["after_unknown"] = {}
    resource_policy["policy"] = policy_change["after"]["policy"]


def _with_managed_tag(values, *, value="true", extra_key=None):
    after = copy.deepcopy(values)
    for field in ("tags", "tags_all"):
        tags = after.get(field)
        if type(tags) is not dict:
            raise AssertionError(f"public fixture lacks {field} dictionary")
        tags[MANAGED_TAG] = value
        if extra_key:
            tags[extra_key] = "true"
    return after


def _add_tag_update(plan, address, *, value="true", extra_key=None, non_tag_change=None):
    resources = _planned_resources(plan)
    resource = resources[address]
    before = copy.deepcopy(resource["values"])
    after = _with_managed_tag(before, value=value, extra_key=extra_key)
    if non_tag_change:
        after[non_tag_change] = "unexpected-change"
    resource["values"] = copy.deepcopy(after)
    row = _change_rows(plan)[address]
    row["change"] = {"actions": ["update"], "before": before, "after": after,
                      "replace_paths": [], "after_unknown": {}}


def _refresh_bindings(plan, descriptor):
    """Re-bind synthetic descriptor hashes after each test mutation."""
    resources = _planned_resources(plan)
    keys = ("release_label", "applications", "service_role", "ec2_attributes", "master_instance_fleet",
            "core_instance_fleet", "security_configuration", "ebs_root_volume_size", "bootstrap_action",
            "configurations_json", "log_uri", "tags")
    cluster = resources[CLUSTER]["values"]
    security = resources["aws_emr_security_configuration.main[0]"]["values"]["configuration"]
    projection = {key: cluster.get(key) for key in keys}
    projection["security_configuration_json"] = security
    projection["managed_scaling_policy"] = resources["aws_emr_managed_scaling_policy.main[0]"]["values"]
    descriptor["emr_bindings_sha256"] = hashlib.sha256(
        json.dumps(projection, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    inventory = []
    for row in plan["resource_changes"]:
        actions = row["change"]["actions"]
        if actions not in (["no-op"], ["read"]):
            inventory.append({"address": row["address"], "actions": actions})
    descriptor["emr_action_inventory"] = sorted(inventory, key=lambda row: row["address"])


class FullPublicGuardManagedTagTests(unittest.TestCase):
    def setUp(self):
        self.plan = copy.deepcopy(_PLAN_BASE)
        self.descriptor = copy.deepcopy(_DESCRIPTOR_BASE)
        _apply_current_policy(self.plan)
        resources = _planned_resources(self.plan)
        # A new cluster carries the tag on creation; only the three existing
        # EMR security groups and selected private data subnet are tag-only updates.
        cluster_values = resources[CLUSTER]["values"]
        cluster_values["tags"][MANAGED_TAG] = "true"
        cluster_values["tags_all"][MANAGED_TAG] = "true"
        for address in TAG_UPDATE_ADDRESSES:
            _add_tag_update(self.plan, address)
        _refresh_bindings(self.plan, self.descriptor)

    def _verify(self, mutate=None):
        plan = copy.deepcopy(self.plan)
        descriptor = copy.deepcopy(self.descriptor)
        if mutate:
            mutate(plan, descriptor)
        _refresh_bindings(plan, descriptor)
        with tempfile.TemporaryDirectory(prefix="emr-managed-tag-plan-") as temporary:
            plan_path = Path(temporary) / "plan.json"
            plan_path.write_text(json.dumps(plan, sort_keys=True, separators=(",", ":")), encoding="utf-8")
            descriptor["plan_json_sha256"] = hashlib.sha256(plan_path.read_bytes()).hexdigest()
            APPROVAL.verify_emr_only_target(
                descriptor, descriptor["source_sha"], descriptor["account"], descriptor["region"],
                descriptor["plan_sha256"], plan_path)
        return True

    def _expect_refusal(self, mutator):
        with self.assertRaises(APPROVAL.Invalid):
            self._verify(mutator)

    def test_full_guard_accepts_current_policy_and_exact_managed_tag_changes(self):
        self.assertTrue(self._verify())
        resources = _planned_resources(self.plan)
        self.assertEqual(resources[CLUSTER]["values"]["tags"][MANAGED_TAG], "true")
        updates = [row["address"] for row in self.descriptor["emr_action_inventory"]
                   if row["actions"] == ["update"]]
        self.assertEqual(set(updates), {POLICY, "aws_cloudwatch_dashboard.main", *TAG_UPDATE_ADDRESSES})

    def test_refuse_foreign_subnet_and_neighbor_security_group(self):
        def foreign_subnet(plan, _descriptor):
            _add_tag_update(plan, SUBNET_B)
        self._expect_refusal(foreign_subnet)

        def neighbor_group(plan, _descriptor):
            _add_tag_update(plan, "aws_security_group.endpoint")
        self._expect_refusal(neighbor_group)

    def test_refuse_wrong_resource_name_and_unknown_selected_subnet_id(self):
        def wrong_name(plan, _descriptor):
            row = _change_rows(plan)[SG_ADDRESSES[0]]
            row["address"] = "aws_security_group.emr_primary_neighbor[0]"
        self._expect_refusal(wrong_name)

        def unknown_subnet(plan, _descriptor):
            _planned_resources(plan)[SUBNET_A]["values"]["id"] = "subnet-deadbeef"
        self._expect_refusal(unknown_subnet)

    def test_refuse_other_tag_key_false_tag_non_tag_change_and_tag_removal(self):
        def other_key(plan, _descriptor):
            _add_tag_update(plan, SG_ADDRESSES[0], extra_key="unrelated-tag")
        self._expect_refusal(other_key)

        def false_value(plan, _descriptor):
            _add_tag_update(plan, SG_ADDRESSES[0], value="false")
        self._expect_refusal(false_value)

        def unrelated_attribute(plan, _descriptor):
            _add_tag_update(plan, SG_ADDRESSES[0], non_tag_change="description")
        self._expect_refusal(unrelated_attribute)

        def remove_existing_tag(plan, _descriptor):
            row = _change_rows(plan)[SG_ADDRESSES[0]]
            row["change"]["after"]["tags"].pop("Owner")
            row["change"]["after"]["tags_all"].pop("Owner")
            _planned_resources(plan)[SG_ADDRESSES[0]]["values"] = copy.deepcopy(row["change"]["after"])
        self._expect_refusal(remove_existing_tag)

    def test_refuse_generic_iam_update_and_foreign_policy_before_image(self):
        def generic_iam(plan, _descriptor):
            _change_rows(plan)[POLICY]["address"] = "aws_iam_policy.unrelated"
        self._expect_refusal(generic_iam)

        def foreign_before(plan, _descriptor):
            change = _change_rows(plan)[POLICY]["change"]
            before = json.loads(change["before"]["policy"])
            before["Statement"][0]["Action"].append("ec2:CreateInternetGateway")
            change["before"]["policy"] = json.dumps(before, separators=(",", ":"))
        self._expect_refusal(foreign_before)

    def test_refuse_broadened_launch_template_and_network_policy_cells(self):
        def broaden_lt(plan, _descriptor):
            change = _change_rows(plan)[POLICY]["change"]
            policy = json.loads(change["after"]["policy"])
            statement = next(row for row in policy["Statement"]
                             if row.get("Sid") == "CreateFleetFromEmrTaggedLaunchTemplate")
            statement["Resource"] = "*"
            change["after"]["policy"] = json.dumps(policy, separators=(",", ":"))
            _planned_resources(plan)[POLICY]["values"]["policy"] = change["after"]["policy"]
        self._expect_refusal(broaden_lt)

        def broaden_network(plan, _descriptor):
            change = _change_rows(plan)[POLICY]["change"]
            policy = json.loads(change["after"]["policy"])
            statement = next(row for row in policy["Statement"]
                             if row.get("Sid") == "CreateFleetOnExactConfiguredNetworkAndRegionalImages")
            statement["Resource"].append("arn:aws:ec2:us-east-2:001531385091:security-group/*")
            change["after"]["policy"] = json.dumps(policy, separators=(",", ":"))
            _planned_resources(plan)[POLICY]["values"]["policy"] = change["after"]["policy"]
        self._expect_refusal(broaden_network)


if __name__ == "__main__":
    unittest.main(verbosity=2)
