"""Fail-closed validator for post-launch EMR EBS encryption evidence.

Input is a JSON object whose ``cluster``, ``instances``, ``ec2Instances``, and
``volumes`` fields contain the unmodified AWS CLI JSON payloads from
``describe-cluster``, ``list-instances``, ``describe-instances``, and
``describe-volumes`` respectively. Evidence must be collected for one exact
attempt; this module performs no AWS calls.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


class EvidenceError(ValueError):
    pass


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise EvidenceError(message)


def verify(
    evidence: dict[str, Any],
    *,
    cluster_id: str,
    cluster_name: str,
    run_id: str,
    purpose: str,
    security_configuration: str,
    kms_key_arn: str,
) -> dict[str, Any]:
    _require(all((cluster_id, cluster_name, run_id, purpose, security_configuration, kms_key_arn)), "all exact attempt bindings are required")
    cluster_payload = evidence.get("cluster")
    cluster = cluster_payload.get("Cluster") if isinstance(cluster_payload, dict) else None
    _require(isinstance(cluster, dict), "cluster evidence is missing")
    _require(cluster.get("Id") == cluster_id, "cluster ID does not match the exact attempt")
    _require(cluster.get("Name") == cluster_name, "cluster name does not match the exact attempt")
    _require(cluster.get("SecurityConfiguration") == security_configuration, "cluster security configuration does not match the exact attempt")
    tags = {item.get("Key"): item.get("Value") for item in cluster.get("Tags", []) if isinstance(item, dict)}
    _require(tags.get("RunId") == run_id, "cluster RunId tag does not match the exact attempt")
    _require(tags.get("Purpose") == purpose, "cluster Purpose tag does not match the exact attempt")

    instance_payload = evidence.get("instances")
    listed = instance_payload.get("Instances") if isinstance(instance_payload, dict) else None
    ec2_payload = evidence.get("ec2Instances")
    reservations = ec2_payload.get("Reservations") if isinstance(ec2_payload, dict) else None
    ec2_instances: list[Any] | None = []
    if isinstance(reservations, list):
        for reservation in reservations:
            _require(isinstance(reservation, dict) and isinstance(reservation.get("Instances"), list), "EC2 reservation evidence is malformed")
            ec2_instances.extend(reservation["Instances"])
    else:
        ec2_instances = None
    volume_payload = evidence.get("volumes")
    volumes = volume_payload.get("Volumes") if isinstance(volume_payload, dict) else None
    _require(isinstance(listed, list) and len(listed) == 2, "exactly two EMR instances are required")
    _require(isinstance(ec2_instances, list) and len(ec2_instances) == 2, "exactly two EC2 instance records are required")
    _require(isinstance(volumes, list) and len(volumes) == 4, "exactly four EBS volumes are required")
    listed_ids = {x.get("Ec2InstanceId") for x in listed if isinstance(x, dict)}
    _require(None not in listed_ids and len(listed_ids) == len(listed), "EMR instance list has missing or duplicate instance IDs")
    ec2_by_id = {x.get("InstanceId"): x for x in ec2_instances if isinstance(x, dict)}
    _require(set(ec2_by_id) == listed_ids, "EC2 instance evidence does not exactly cover the EMR attempt instances")
    volume_by_id = {x.get("VolumeId"): x for x in volumes if isinstance(x, dict)}
    _require(None not in volume_by_id and len(volume_by_id) == len(volumes) == 4, "volume evidence has missing/duplicate IDs or is not exactly four volumes")

    referenced: set[str] = set()
    checked: list[dict[str, str]] = []
    for instance_id, instance in ec2_by_id.items():
        root_name = instance.get("RootDeviceName")
        mappings = instance.get("BlockDeviceMappings")
        _require(isinstance(root_name, str) and root_name, f"root device name is missing for {instance_id}")
        _require(isinstance(mappings, list) and mappings, f"block device mappings are missing for {instance_id}")
        ebs_mappings = [m for m in mappings if isinstance(m, dict) and isinstance(m.get("Ebs"), dict)]
        _require(len(ebs_mappings) == 2, f"exactly one root and one data EBS mapping are required for {instance_id}")
        _require(all(isinstance(m.get("DeviceName"), str) and m.get("DeviceName") for m in ebs_mappings), f"EBS device names are missing for {instance_id}")
        roots = [m for m in ebs_mappings if m.get("DeviceName") == root_name]
        _require(len(roots) == 1, f"root EBS volume mapping is absent or ambiguous for {instance_id}")
        data_mappings = [m for m in ebs_mappings if m.get("DeviceName") != root_name]
        _require(len(data_mappings) == 1, f"exactly one non-root data EBS mapping is required for {instance_id}")
        for mapping in ebs_mappings:
            volume_id = mapping["Ebs"].get("VolumeId")
            _require(isinstance(volume_id, str) and volume_id, f"EBS volume ID is missing for {instance_id}")
            volume = volume_by_id.get(volume_id)
            _require(volume is not None, f"volume details are absent for {volume_id}")
            attachments = volume.get("Attachments")
            _require(isinstance(attachments, list) and any(a.get("InstanceId") == instance_id for a in attachments if isinstance(a, dict)), f"volume {volume_id} is not attached to its claimed instance")
            _require(volume.get("Encrypted") is True, f"volume {volume_id} is not confirmed encrypted")
            _require(volume.get("KmsKeyId") == kms_key_arn, f"volume {volume_id} does not use the exact approved KMS key")
            if mapping in roots:
                _require(volume.get("Size") == 30, f"root volume {volume_id} is not 30 GiB")
            else:
                _require(volume.get("Size") == 32, f"data volume {volume_id} is not 32 GiB")
                _require(volume.get("VolumeType") == "gp3", f"data volume {volume_id} is not gp3")
            referenced.add(volume_id)
            checked.append({"instanceId": instance_id, "volumeId": volume_id, "kind": "root" if mapping in roots else "data"})
    _require(referenced == set(volume_by_id), "volume evidence contains unattached or out-of-attempt volumes")
    return {"status": "PASS", "clusterId": cluster_id, "clusterName": cluster_name, "runId": run_id, "purpose": purpose, "securityConfiguration": security_configuration, "kmsKeyArn": kms_key_arn, "instanceCount": len(listed_ids), "volumeCount": len(checked), "volumes": sorted(checked, key=lambda row: (row["instanceId"], row["volumeId"]))}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--cluster-id", required=True)
    parser.add_argument("--cluster-name", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--purpose", required=True)
    parser.add_argument("--security-configuration", required=True)
    parser.add_argument("--kms-key-arn", required=True)
    args = parser.parse_args()
    try:
        evidence = json.loads(args.evidence.read_text(encoding="utf-8"))
        result = verify(evidence, cluster_id=args.cluster_id, cluster_name=args.cluster_name, run_id=args.run_id, purpose=args.purpose, security_configuration=args.security_configuration, kms_key_arn=args.kms_key_arn)
    except (OSError, json.JSONDecodeError, EvidenceError) as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
