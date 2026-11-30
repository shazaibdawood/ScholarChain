mock_provider "aws" {}

run "emr_raw_input_arns_default_off_emits_no_additional_statements" {
  command = plan
  variables {
    account_id = "001531385091"
    git_sha    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
  }
  assert {
    condition     = length(local.emr_node_phase4_input_statements) == 0
    error_message = "The default-empty input allowlist must not change the existing EMR node policy."
  }
}

run "emr_raw_input_arns_accept_four_for_one_run" {
  command = plan
  variables {
    account_id = "001531385091"
    git_sha    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    emr_raw_input_object_arns = [
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/input/dblp.xml",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/input/openalex.json",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/input/crossref.json",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/input/orcid.json"
    ]
  }
  assert {
    condition = (
      length(local.emr_node_phase4_input_statements) == 2 &&
      length(local.emr_node_phase4_input_statements[0].Resource) == 4 &&
      toset(local.emr_node_phase4_input_statements[0].Resource) == toset(var.emr_raw_input_object_arns)
    )
    error_message = "The single-run path must allow exactly its four distinct raw source objects."
  }
}

run "emr_fixed_on_demand_fleet_iam_covers_required_launch_resources" {
  command = plan

  variables {
    account_id                        = "001531385091"
    region                            = "us-east-2"
    git_sha                           = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    enable_emr                        = true
    enable_interface_endpoints        = true
    emr_bootstrap_uri                 = "s3://scholarchain-local-artifacts-001531385091/artifacts/bootstrap.sh"
    emr_bootstrap_sha256              = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    emr_bootstrap_publication_receipt = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    emr_runtime_manifest_sha256       = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
    emr_runtime_manifest_uri          = "s3://scholarchain-local-artifacts-001531385091/artifacts/runtime-manifest.json"
    emr_bundle_uri                    = "s3://scholarchain-local-artifacts-001531385091/artifacts/runtime-bundle.tar.gz"
    emr_config_uri                    = "s3://scholarchain-local-artifacts-001531385091/artifacts/emr-config.json"
    emr_tls_certificate_s3_uri        = "s3://scholarchain-local-artifacts-001531385091/artifacts/tls.pem"
    emr_event_log_uri                 = "hdfs:///var/log/spark/apps"
    emr_yarn_archive_uri              = "hdfs:///var/lib/yarn/yarn.tar.gz"
    emr_raw_input_object_arns = [
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/campaign-preparation/sha256/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/selected.xml",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/campaign-preparation/sha256/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/selected.xml",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/auxiliary/openalex.metadata",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/auxiliary/crossref.metadata",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/phase15/auxiliary/orcid.metadata"
    ]
  }

  override_resource {
    target          = aws_s3_bucket.lake["raw"]
    override_during = plan
    values          = { arn = "arn:aws:s3:::scholarchain-local-raw-001531385091", id = "scholarchain-local-raw-001531385091", bucket = "scholarchain-local-raw-001531385091" }
  }
  override_resource {
    target          = aws_s3_bucket.lake["artifacts"]
    override_during = plan
    values          = { arn = "arn:aws:s3:::scholarchain-local-artifacts-001531385091", id = "scholarchain-local-artifacts-001531385091", bucket = "scholarchain-local-artifacts-001531385091" }
  }
  override_resource {
    target          = aws_kms_key.data
    override_during = plan
    values          = { arn = "arn:aws:kms:us-east-2:001531385091:key/00000000-0000-0000-0000-000000000001", id = "00000000-0000-0000-0000-000000000001" }
  }
  override_resource {
    target          = aws_subnet.data["us-east-2a"]
    override_during = plan
    values          = { arn = "arn:aws:ec2:us-east-2:001531385091:subnet/subnet-0a441000000000001", id = "subnet-0a441000000000001" }
  }
  override_resource {
    target          = aws_security_group.emr_primary[0]
    override_during = plan
    values          = { id = "sg-0a441000000000001" }
  }
  override_resource {
    target          = aws_security_group.emr_core[0]
    override_during = plan
    values          = { id = "sg-0a441000000000002" }
  }
  override_resource {
    target          = aws_security_group.emr_service_access[0]
    override_during = plan
    values          = { id = "sg-0a441000000000003" }
  }
  override_resource {
    target          = aws_iam_role.emr_ec2[0]
    override_during = plan
    values          = { arn = "arn:aws:iam::001531385091:role/scholarchain-local-emr-ec2", id = "scholarchain-local-emr-ec2" }
  }
  override_resource {
    target          = aws_iam_instance_profile.emr[0]
    override_during = plan
    values          = { arn = "arn:aws:iam::001531385091:instance-profile/scholarchain-local-emr", id = "scholarchain-local-emr" }
  }
  override_resource {
    target          = aws_iam_role.execution
    override_during = plan
    values          = { arn = "arn:aws:iam::001531385091:role/scholarchain-local-ecs-execution", id = "scholarchain-local-ecs-execution" }
  }
  override_resource {
    target          = aws_iam_role.task["workflow"]
    override_during = plan
    values          = { arn = "arn:aws:iam::001531385091:role/scholarchain-local-workflow", id = "scholarchain-local-workflow" }
  }
  override_resource {
    target          = aws_cloudwatch_log_group.app["workflow"]
    override_during = plan
    values          = { arn = "arn:aws:logs:us-east-2:001531385091:log-group:/scholarchain/local/workflow" }
  }

  assert {
    condition = (
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateOnDemandFleetInAccountRegion"]).Action == "ec2:CreateFleet" &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateOnDemandFleetInAccountRegion"]).Resource == "arn:aws:ec2:us-east-2:001531385091:fleet/*" &&
      !contains(keys(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateOnDemandFleetInAccountRegion"]).Condition.StringEquals), "aws:RequestTag/for-use-with-amazon-emr-managed-policies") &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateOnDemandFleetInAccountRegion"]).Condition.StringEquals["aws:RequestedRegion"] == "us-east-2"
    )
    error_message = "CreateFleet must allow only the configured account and region fleet resource without requiring a fleet RequestTag."
  }

  assert {
    condition = (
      toset(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "LaunchOnDemandInstancesAndVolumesWithEmrRequestTag"]).Action) == toset(["ec2:RunInstances", "ec2:CreateFleet"]) &&
      toset(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "LaunchOnDemandInstancesAndVolumesWithEmrRequestTag"]).Resource) == toset(["arn:aws:ec2:us-east-2:001531385091:instance/*", "arn:aws:ec2:us-east-2:001531385091:volume/*"]) &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "LaunchOnDemandInstancesAndVolumesWithEmrRequestTag"]).Condition.StringEquals["aws:RequestTag/for-use-with-amazon-emr-managed-policies"] == "true" &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "LaunchOnDemandInstancesAndVolumesWithEmrRequestTag"]).Condition.StringEquals["aws:RequestedRegion"] == "us-east-2"
    )
    error_message = "The on-demand instance and volume authorization must require the EMR request tag in the configured account and region."
  }

  assert {
    condition = (
      toset(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetOnExactConfiguredNetworkAndRegionalImages"]).Action) == toset(["ec2:CreateFleet", "ec2:RunInstances", "ec2:CreateLaunchTemplate", "ec2:CreateLaunchTemplateVersion"]) &&
      toset(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetOnExactConfiguredNetworkAndRegionalImages"]).Resource) == toset([
        "arn:aws:ec2:us-east-2:001531385091:network-interface/*",
        "arn:aws:ec2:us-east-2::image/ami-*"
      ]) &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetOnExactConfiguredNetworkAndRegionalImages"]).Condition.StringEquals["aws:RequestedRegion"] == "us-east-2"
    )
    error_message = "The regional network/image statement must stay limited to regional interfaces and AMIs; exact network resources are authorized separately with the EMR resource-tag condition."
  }

  assert {
    condition = (
      toset(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetFromEmrTaggedLaunchTemplate"]).Action) == toset(["ec2:CreateFleet", "ec2:CreateLaunchTemplateVersion", "ec2:RunInstances"]) &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetFromEmrTaggedLaunchTemplate"]).Resource == "arn:aws:ec2:us-east-2:001531385091:launch-template/*" &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetFromEmrTaggedLaunchTemplate"]).Condition.StringEquals["aws:ResourceTag/for-use-with-amazon-emr-managed-policies"] == "true" &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetFromEmrTaggedLaunchTemplate"]).Condition.StringEquals["aws:RequestedRegion"] == "us-east-2"
    )
    error_message = "CreateFleet launch-template use must be limited to an EMR-tagged template in the configured account and region."
  }

  assert {
    condition = (
      !contains(keys(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateOnDemandFleetInAccountRegion"]).Condition.StringEquals), "aws:RequestTag/for-use-with-amazon-emr-managed-policies") &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "LaunchOnDemandInstancesAndVolumesWithEmrRequestTag"]).Condition.StringEquals["aws:RequestTag/for-use-with-amazon-emr-managed-policies"] == "true" &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetFromEmrTaggedLaunchTemplate"]).Condition.StringEquals["aws:ResourceTag/for-use-with-amazon-emr-managed-policies"] == "true" &&
      !contains(keys(one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateOnDemandFleetInAccountRegion"]).Condition.StringEquals), "aws:RequestTag/for-use-with-amazon-emr-managed-policies") &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "LaunchOnDemandInstancesAndVolumesWithEmrRequestTag"]).Condition.StringEquals["aws:RequestTag/for-use-with-amazon-emr-managed-policies"] != "false" &&
      one([for statement in jsondecode(local.emr_service_policy).Statement : statement if statement.Sid == "CreateFleetFromEmrTaggedLaunchTemplate"]).Condition.StringEquals["aws:ResourceTag/for-use-with-amazon-emr-managed-policies"] != "false"
    )
    error_message = "Instance and volume creation must retain request-tag checks, and launch-template use must retain the EMR resource-tag check."
  }

  assert {
    condition = (
      toset(flatten([for statement in jsondecode(local.emr_service_policy).Statement :
        try(tolist(statement.Resource), [statement.Resource])
        if statement.Effect == "Allow" && contains(try(tolist(statement.Action), [statement.Action]), "ec2:CreateFleet")
        ])) == toset([
        "arn:aws:ec2:us-east-2:001531385091:fleet/*",
        "arn:aws:ec2:us-east-2:001531385091:instance/*",
        "arn:aws:ec2:us-east-2:001531385091:volume/*",
        "arn:aws:ec2:us-east-2:001531385091:network-interface/*",
        "arn:aws:ec2:us-east-2::image/ami-*",
        aws_subnet.data["us-east-2a"].arn,
        "arn:aws:ec2:us-east-2:001531385091:security-group/${aws_security_group.emr_primary[0].id}",
        "arn:aws:ec2:us-east-2:001531385091:security-group/${aws_security_group.emr_core[0].id}",
        "arn:aws:ec2:us-east-2:001531385091:security-group/${aws_security_group.emr_service_access[0].id}",
        "arn:aws:ec2:us-east-2:001531385091:launch-template/*"
      ])
    )
    error_message = "CreateFleet must have only the expected resource types in the configured account and region, the regional AMI family, and exact selected network resources."
  }

  assert {
    condition = (
      toset(local.emr_node_phase4_input_statements[0].Action) == toset(["s3:GetObject", "s3:GetObjectVersion"]) &&
      toset(local.emr_node_phase4_input_statements[0].Resource) == toset(var.emr_raw_input_object_arns) &&
      length(local.emr_node_phase4_input_statements[0].Resource) == 5 &&
      toset(local.emr_node_phase4_input_statements[1].Action) == toset(["s3:GetBucketVersioning"]) &&
      toset(local.emr_node_phase4_input_statements[1].Resource) == toset([aws_s3_bucket.lake["raw"].arn, aws_s3_bucket.lake["artifacts"].arn])
    )
    error_message = "The two selected runs must share only their five exact raw objects, with versioning reads bounded to the two owned staging buckets."
  }
}

run "emr_raw_input_arns_reject_six_objects" {
  command = plan
  variables {
    account_id = "001531385091"
    git_sha    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    emr_raw_input_object_arns = [
      "arn:aws:s3:::scholarchain-local-raw-001531385091/a",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/b",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/c",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/d",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/e",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/f"
    ]
  }
  expect_failures = [var.emr_raw_input_object_arns]
}

run "emr_raw_input_arns_reject_wildcard" {
  command = plan
  variables {
    account_id = "001531385091"
    git_sha    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    emr_raw_input_object_arns = [
      "arn:aws:s3:::scholarchain-local-raw-001531385091/a",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/b",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/c",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/*"
    ]
  }
  expect_failures = [var.emr_raw_input_object_arns]
}

run "emr_raw_input_arns_reject_wrong_bucket" {
  command = plan
  variables {
    account_id = "001531385091"
    git_sha    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    emr_raw_input_object_arns = [
      "arn:aws:s3:::other-raw-bucket/a",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/b",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/c",
      "arn:aws:s3:::scholarchain-local-raw-001531385091/d"
    ]
  }
  expect_failures = [var.emr_raw_input_object_arns]
}
