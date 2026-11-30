"""Focused synthetic integration tests for the live EBS probe.

All Terraform state and AWS CLI payloads in this module are synthetic test
fixtures. The tests do not read real Terraform state or call AWS.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import launch_supervisor as supervisor


SYNTHETIC_FIXTURE_LABEL = "SYNTHETIC_TEST_FIXTURE_ONLY"
SECURITY_NAME = "scholarchain-p6-ohio-p6s25-ohio-1112-ebs-encryption"
KEY_ARN = "arn:aws:kms:us-east-2:001531385091:key/11111111-2222-3333-4444-555555555555"


def _aws_payloads(security_configuration: dict) -> dict:
    instances = []
    volumes = []
    listed = []
    for suffix in ("one", "two"):
        instance_id = f"i-{suffix}"
        root_id, data_id = f"vol-root-{suffix}", f"vol-data-{suffix}"
        listed.append({"Ec2InstanceId": instance_id})
        instances.append({
            "InstanceId": instance_id,
            "RootDeviceName": "/dev/sda1",
            "BlockDeviceMappings": [
                {"DeviceName": "/dev/sda1", "Ebs": {"VolumeId": root_id}},
                {"DeviceName": "/dev/sdf", "Ebs": {"VolumeId": data_id}},
            ],
        })
        volumes.extend([
            {"VolumeId": root_id, "Size": 30, "VolumeType": "unspecified-root-type",
             "Encrypted": True, "KmsKeyId": KEY_ARN,
             "Attachments": [{"InstanceId": instance_id}]},
            {"VolumeId": data_id, "Size": 32, "VolumeType": "gp3",
             "Encrypted": True, "KmsKeyId": KEY_ARN,
             "Attachments": [{"InstanceId": instance_id}]},
        ])
    return {
        # Real AWS CLI describe-security-configuration shape: no wrapper object.
        "security": {"Name": SECURITY_NAME,
                     "SecurityConfiguration": json.dumps(security_configuration),
                     "CreationDateTime": 1794592800.0},
        "cluster": {"Cluster": {
            "Id": "j-SYNTHETIC", "Name": supervisor.CLUSTER_NAME,
            "SecurityConfiguration": SECURITY_NAME,
            "Tags": [{"Key": "RunId", "Value": supervisor.RUN_ID},
                     {"Key": "Purpose", "Value": supervisor.PURPOSE}],
        }},
        "instances": {"Instances": listed},
        "ec2": {"Reservations": [{"Instances": instances}]},
        "volumes": {"Volumes": volumes},
    }


def _terraform_state(key_arn: str = KEY_ARN, security_name: str = SECURITY_NAME) -> dict:
    return {
        "syntheticFixtureLabel": SYNTHETIC_FIXTURE_LABEL,
        "version": 4,
        "terraform_version": "1.9.8",
        "serial": 7,
        "lineage": "synthetic-test-lineage",
        "outputs": {},
        "resources": [
            {"mode": "managed", "type": "aws_kms_key", "name": "phase6_ebs_encryption",
             "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
             "instances": [{"index_key": 0, "attributes": {"arn": key_arn}}]},
            {"mode": "managed", "type": "aws_emr_security_configuration",
             "name": "phase6_ebs_encryption",
             "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
             "instances": [{"index_key": 0, "attributes": {"name": security_name}}]},
        ],
    }


def _configuration(key_arn: str = KEY_ARN) -> dict:
    return {
        "EncryptionConfiguration": {
            "AtRestEncryptionConfiguration": {
                "LocalDiskEncryptionConfiguration": {
                    "AwsKmsKey": key_arn,
                    "EnableEbsEncryption": True,
                    "EncryptionKeyProviderType": "AwsKms",
                }
            },
            "EnableAtRestEncryption": True,
            "EnableInTransitEncryption": False,
        }
    }


class LiveEbsProbeIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.module = root / "active-module"
        self.module.mkdir()
        self.evidence = root / "evidence"
        self.evidence.mkdir()
        # Production reserves this file before probing.
        (self.evidence / "terraform-output-readback.json").write_text("", encoding="utf-8")

    def tearDown(self):
        self.temp.cleanup()

    def _run_probe(self, *, output_document: dict | None, state: dict | None = None,
                   state_bytes: bytes | None = None):
        if state is not None:
            state_bytes = json.dumps(state, sort_keys=True).encode("utf-8")
        if state_bytes is not None:
            (self.module / "terraform.tfstate").write_bytes(state_bytes)
        output = SimpleNamespace(
            returncode=0 if output_document is not None else 1,
            stdout=json.dumps(output_document or {}), stderr="synthetic output unavailable",
        )
        aws = _aws_payloads(_configuration())

        def aws_json(_aws_exe, args):
            if args[:2] == ["emr", "describe-security-configuration"]:
                return aws["security"]
            if args[:2] == ["emr", "describe-cluster"]:
                return aws["cluster"]
            if args[:2] == ["emr", "list-instances"]:
                return aws["instances"]
            if args[:2] == ["ec2", "describe-instances"]:
                return aws["ec2"]
            if args[:2] == ["ec2", "describe-volumes"]:
                return aws["volumes"]
            raise AssertionError(f"unexpected synthetic AWS command: {args}")

        with patch.object(supervisor.subprocess, "run", return_value=output) as terraform_run, \
                patch.object(supervisor, "aws_json", side_effect=aws_json) as aws_call:
            result = supervisor.verify_live_ebs_encryption(
                "aws", "j-SYNTHETIC", terraform_exe="terraform", module=self.module,
                tf_data_dir=self.module / ".terraform-data", evidence_root=self.evidence,
            )
        return result, terraform_run, aws_call

    def test_uses_actual_top_level_aws_cli_security_configuration_response(self):
        outputs = {
            "ebs_encryption_security_configuration_name": {"value": SECURITY_NAME},
            "ebs_encryption_kms_key_arn": {"value": KEY_ARN},
        }
        result, _, _ = self._run_probe(output_document=outputs)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["terraformBindingSource"], "terraform-output-json")
        self.assertEqual(result["verification"]["volumeCount"], 4)

    def test_falls_back_to_selected_public_bindings_from_synthetic_module_state(self):
        state = _terraform_state()
        raw = json.dumps(state, sort_keys=True).encode("utf-8")
        result, _, _ = self._run_probe(output_document=None, state_bytes=raw)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["terraformBindingSource"], "active-module-terraform-state")
        self.assertEqual(result["terraformStateSha256"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(result["terraformStateBindings"], {
            "aws_kms_key.phase6_ebs_encryption[0]": KEY_ARN,
            "aws_emr_security_configuration.phase6_ebs_encryption[0]": SECURITY_NAME,
        })
        self.assertNotIn(SYNTHETIC_FIXTURE_LABEL, json.dumps(result))
        self.assertEqual(result["verification"]["volumeCount"], 4)

    def test_missing_state_is_bounded_pending_and_does_not_call_aws(self):
        result, _, aws_call = self._run_probe(output_document=None)
        self.assertEqual(result["status"], "PENDING_TERRAFORM_STATE_OUTPUT")
        self.assertEqual(aws_call.call_count, 0)

    def test_state_binding_mismatch_fails_closed(self):
        state = _terraform_state(key_arn="arn:aws:kms:us-west-2:001531385091:key/11111111-2222-3333-4444-555555555555")
        with self.assertRaises(supervisor.GateError):
            supervisor.read_live_terraform_state_bindings(self._write_state(state), SECURITY_NAME)

    def test_rejects_partial_output_that_disagrees_with_state(self):
        outputs = {"ebs_encryption_kms_key_arn": {
            "value": "arn:aws:kms:us-east-2:001531385091:key/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}}
        result, _, aws_call = self._run_probe(output_document=outputs, state=_terraform_state())
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(aws_call.call_count, 0)

    def _write_state(self, state: dict) -> Path:
        (self.module / "terraform.tfstate").write_text(json.dumps(state), encoding="utf-8")
        return self.module


if __name__ == "__main__":
    unittest.main()
