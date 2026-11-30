import copy
import re
import unittest
from pathlib import Path

import verify_ebs_encryption as verifier


KEY = "arn:aws:kms:us-east-2:001531385091:key/11111111-2222-3333-4444-555555555555"


def sample():
    instances = []
    volumes = []
    for suffix in ("one", "two"):
        instance_id = f"i-{suffix}"
        root_id, data_id = f"vol-root-{suffix}", f"vol-data-{suffix}"
        instances.append({"InstanceId": instance_id, "RootDeviceName": "/dev/sda1", "BlockDeviceMappings": [
            {"DeviceName": "/dev/sda1", "Ebs": {"VolumeId": root_id}},
            {"DeviceName": "/dev/sdf", "Ebs": {"VolumeId": data_id}},
        ]})
        volumes.extend([
            {"VolumeId": root_id, "Size": 30, "VolumeType": "unspecified-root-type", "Encrypted": True, "KmsKeyId": KEY, "Attachments": [{"InstanceId": instance_id}]},
            {"VolumeId": data_id, "Size": 32, "VolumeType": "gp3", "Encrypted": True, "KmsKeyId": KEY, "Attachments": [{"InstanceId": instance_id}]},
        ])
    return {
        "cluster": {"Cluster": {"Id": "j-EXACT", "Name": "attempt-validation", "SecurityConfiguration": "attempt-ebs-encryption", "Tags": [{"Key": "RunId", "Value": "attempt-1"}, {"Key": "Purpose", "Value": "scholarchain-phase6-validation"}]}},
        "instances": {"Instances": [{"Ec2InstanceId": "i-one"}, {"Ec2InstanceId": "i-two"}]},
        "ec2Instances": {"Reservations": [{"Instances": instances}]},
        "volumes": {"Volumes": volumes},
    }


ARGS = {"cluster_id": "j-EXACT", "cluster_name": "attempt-validation", "run_id": "attempt-1", "purpose": "scholarchain-phase6-validation", "security_configuration": "attempt-ebs-encryption", "kms_key_arn": KEY}


class VerifyEncryptionTests(unittest.TestCase):
    def test_terraform_uses_supported_security_schema_and_exact_key_principals(self):
        source_root = Path(__file__).resolve().parents[4]
        terraform = (source_root / "infra/terraform/phase6-ohio-candidate-20261112/main.tf").read_text(encoding="utf-8")
        sids = re.findall(r'Sid\s*=\s*"([A-Za-z0-9]+)"', terraform)
        self.assertEqual(len(sids), len(set(sids)))
        self.assertEqual(sids.count("AllowExactEmrRoleKeyUse"), 1)
        self.assertEqual(sids.count("AllowExactEmrRoleGrantForAwsResource"), 1)
        for fragment in (
            "EnableAtRestEncryption    = true",
            "EnableEbsEncryption       = true",
            'EncryptionKeyProviderType = "AwsKms"',
            "AwsKmsKey                 = aws_kms_key.phase6_ebs_encryption[0].arn",
            "security_configuration = aws_emr_security_configuration.phase6_ebs_encryption[0].name",
            "aws_iam_role.emr_service.arn, aws_iam_role.ec2.arn",
            "aws_iam_role_policy.emr_service,",
            "aws_iam_role_policy.ec2_run_scoped,",
            "SCHOLARCHAIN_BOOTSTRAP_REPAIR_SOURCE_COMMIT      = var.bootstrap_repair_source_commit",
            "var.bootstrap_repair_source_commit",
        ):
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, terraform)
        self.assertNotIn("EnableLocalDiskEncryption", terraform)
        self.assertNotRegex(terraform, r'Principal\s*=\s*"\*"')

    def test_accepts_exact_attempt_with_encrypted_root_and_data_volumes(self):
        result = verifier.verify(sample(), **ARGS)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual({row["kind"] for row in result["volumes"]}, {"root", "data"})

    def test_rejects_missing_or_wrong_exact_attempt_binding(self):
        for field in ("Id", "Name"):
            evidence = sample()
            evidence["cluster"]["Cluster"].pop(field)
            with self.subTest(field=field), self.assertRaises(verifier.EvidenceError):
                verifier.verify(evidence, **ARGS)
        with self.assertRaises(verifier.EvidenceError):
            verifier.verify(sample(), **{**ARGS, "cluster_id": "j-other"})
        with self.assertRaises(verifier.EvidenceError):
            verifier.verify(sample(), **{**ARGS, "security_configuration": "other-config"})

    def test_rejects_absent_incomplete_or_unencrypted_volume_evidence(self):
        evidence = sample()
        evidence["volumes"]["Volumes"].pop()
        with self.assertRaises(verifier.EvidenceError):
            verifier.verify(evidence, **ARGS)
        for field, value in (("Encrypted", False), ("KmsKeyId", "arn:wrong")):
            evidence = sample()
            evidence["volumes"]["Volumes"][0][field] = value
            with self.subTest(field=field), self.assertRaises(verifier.EvidenceError):
                verifier.verify(evidence, **ARGS)

    def test_rejects_missing_root_or_data_device_and_extra_volume(self):
        for mutate in (
            lambda e: e["ec2Instances"]["Reservations"][0]["Instances"][0].__setitem__("BlockDeviceMappings", e["ec2Instances"]["Reservations"][0]["Instances"][0]["BlockDeviceMappings"][1:]),
            lambda e: e["ec2Instances"]["Reservations"][0]["Instances"][0].__setitem__("BlockDeviceMappings", e["ec2Instances"]["Reservations"][0]["Instances"][0]["BlockDeviceMappings"][:1]),
            lambda e: e["volumes"]["Volumes"].append({"VolumeId": "vol-extra", "Encrypted": True, "KmsKeyId": KEY, "Attachments": []}),
        ):
            evidence = sample()
            mutate(evidence)
            with self.assertRaises(verifier.EvidenceError):
                verifier.verify(evidence, **ARGS)

    def test_rejects_instance_set_or_cluster_tag_mismatch(self):
        for alter in (
            lambda e: e["instances"]["Instances"].append({"Ec2InstanceId": "i-extra"}),
            lambda e: e["instances"]["Instances"].pop(),
            lambda e: e["ec2Instances"]["Reservations"][0]["Instances"].append({"InstanceId": "i-extra"}),
            lambda e: e["cluster"]["Cluster"]["Tags"][0].update(Value="other"),
            lambda e: e["cluster"]["Cluster"]["Tags"].pop(),
        ):
            evidence = copy.deepcopy(sample())
            alter(evidence)
            with self.assertRaises(verifier.EvidenceError):
                verifier.verify(evidence, **ARGS)

    def test_requires_two_nodes_four_volumes_and_one_root_one_data_per_node(self):
        mutations = (
            lambda e: e["ec2Instances"]["Reservations"][0]["Instances"][0]["BlockDeviceMappings"].append({"DeviceName": "/dev/sdg", "Ebs": {"VolumeId": "vol-extra"}}),
            lambda e: e["ec2Instances"]["Reservations"][0]["Instances"][0]["BlockDeviceMappings"].pop(),
            lambda e: e["ec2Instances"]["Reservations"][0]["Instances"][0]["BlockDeviceMappings"][1].update(DeviceName="/dev/sda1"),
            lambda e: e["volumes"]["Volumes"].append({"VolumeId": "vol-extra", "Size": 32, "VolumeType": "gp3", "Encrypted": True, "KmsKeyId": KEY, "Attachments": []}),
        )
        for mutate in mutations:
            evidence = sample()
            mutate(evidence)
            with self.assertRaises(verifier.EvidenceError):
                verifier.verify(evidence, **ARGS)

    def test_requires_root_30_gib_and_data_32_gib_gp3_without_assuming_root_type(self):
        self.assertEqual(verifier.verify(sample(), **ARGS)["status"], "PASS")
        for volume_index, changes in ((0, {"Size": 32}), (1, {"Size": 30}), (1, {"VolumeType": "gp2"})):
            evidence = sample()
            evidence["volumes"]["Volumes"][volume_index].update(changes)
            with self.subTest(volume_index=volume_index, changes=changes), self.assertRaises(verifier.EvidenceError):
                verifier.verify(evidence, **ARGS)


if __name__ == "__main__":
    unittest.main()
