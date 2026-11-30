variable "emr_runtime_manifest_sha256" {
  type    = string
  default = ""
}

variable "emr_runtime_manifest_uri" {
  type    = string
  default = ""
}

variable "emr_bundle_uri" {
  type    = string
  default = ""
}

variable "emr_config_uri" {
  type    = string
  default = ""
}

variable "emr_event_log_uri" {
  type    = string
  default = ""
}

variable "emr_yarn_archive_uri" {
  type    = string
  default = ""
}

variable "emr_expected_bootstrap_account_id" {
  type        = string
  description = "Account enforced by the currently bound Phase 6 bootstrap implementation."
  default     = "001531385091"
}

locals {
  # Retain EMR prerequisite identity/network resources for existing state, but
  # never launch compute in the one-off synthetic verification stage.
  emr_compute_enabled = var.enable_emr && !var.enable_verification_smoke_task

  emr_service_policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Sid = "DescribeRegionalProvisioningResources", Effect = "Allow", Action = ["ec2:DescribeAvailabilityZones", "ec2:DescribeInstances", "ec2:DescribeImages", "ec2:DescribeKeyPairs", "ec2:DescribeSubnets", "ec2:DescribeSecurityGroups", "ec2:DescribeRouteTables", "ec2:DescribeVpcAttribute", "ec2:DescribeVpcs", "ec2:DescribeInternetGateways", "ec2:DescribeNatGateways", "ec2:DescribeVpcEndpoints", "ec2:DescribeTags", "ec2:DescribeLaunchTemplates", "ec2:DescribeInstanceTypes", "ec2:DescribeAccountAttributes", "ec2:DescribeNetworkInterfaces", "ec2:DescribeNetworkAcls", "ec2:DescribeInstanceTypeOfferings", "ec2:DescribeCapacityReservations", "ec2:DescribeDhcpOptions", "ec2:DescribePlacementGroups", "ec2:DescribeVolumes", "ec2:DescribeVolumeStatus"], Resource = "*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "ReadExactConfiguredNodeIdentity", Effect = "Allow", Action = ["iam:GetRole", "iam:GetInstanceProfile"], Resource = [try(aws_iam_role.emr_ec2[0].arn, ""), try(aws_iam_instance_profile.emr[0].arn, "")] },
    { Sid = "CreateOnDemandFleetInAccountRegion", Effect = "Allow", Action = "ec2:CreateFleet", Resource = "arn:aws:ec2:${var.region}:${var.account_id}:fleet/*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "CreateTaggedLaunchTemplates", Effect = "Allow", Action = "ec2:CreateLaunchTemplate", Resource = "arn:aws:ec2:${var.region}:${var.account_id}:launch-template/*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:RequestTag/for-use-with-amazon-emr-managed-policies" = "true" } } },
    { Sid = "LaunchOnDemandInstancesAndVolumesWithEmrRequestTag", Effect = "Allow", Action = ["ec2:RunInstances", "ec2:CreateFleet"], Resource = ["arn:aws:ec2:${var.region}:${var.account_id}:instance/*", "arn:aws:ec2:${var.region}:${var.account_id}:volume/*"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:RequestTag/for-use-with-amazon-emr-managed-policies" = "true" } } },
    { Sid = "CreateTaggedEmrNetworkInterfaces", Effect = "Allow", Action = "ec2:CreateNetworkInterface", Resource = "arn:aws:ec2:${var.region}:${var.account_id}:network-interface/*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:RequestTag/for-use-with-amazon-emr-managed-policies" = "true" } } },
    { Sid = "CreateFleetOnExactConfiguredNetworkAndRegionalImages", Effect = "Allow", Action = ["ec2:CreateFleet", "ec2:RunInstances", "ec2:CreateLaunchTemplate", "ec2:CreateLaunchTemplateVersion"], Resource = ["arn:aws:ec2:${var.region}:${var.account_id}:network-interface/*", "arn:aws:ec2:${var.region}::image/ami-*"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "CreateInExactEmrTaggedNetwork", Effect = "Allow", Action = ["ec2:CreateNetworkInterface", "ec2:RunInstances", "ec2:CreateFleet", "ec2:CreateLaunchTemplate", "ec2:CreateLaunchTemplateVersion"], Resource = [try(aws_subnet.data[var.emr_subnet_az].arn, ""), "arn:aws:ec2:${var.region}:${var.account_id}:security-group/${try(aws_security_group.emr_primary[0].id, "")}", "arn:aws:ec2:${var.region}:${var.account_id}:security-group/${try(aws_security_group.emr_core[0].id, "")}", "arn:aws:ec2:${var.region}:${var.account_id}:security-group/${try(aws_security_group.emr_service_access[0].id, "")}"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:ResourceTag/for-use-with-amazon-emr-managed-policies" = "true" } } },
    { Sid = "CreateFleetFromEmrTaggedLaunchTemplate", Effect = "Allow", Action = ["ec2:CreateFleet", "ec2:CreateLaunchTemplateVersion", "ec2:RunInstances"], Resource = "arn:aws:ec2:${var.region}:${var.account_id}:launch-template/*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:ResourceTag/for-use-with-amazon-emr-managed-policies" = "true" } } },
    { Sid = "CreateTagsDuringSupportedProvisioning", Effect = "Allow", Action = "ec2:CreateTags", Resource = ["arn:aws:ec2:${var.region}:${var.account_id}:instance/*", "arn:aws:ec2:${var.region}:${var.account_id}:volume/*", "arn:aws:ec2:${var.region}:${var.account_id}:network-interface/*", "arn:aws:ec2:${var.region}:${var.account_id}:launch-template/*"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "ec2:CreateAction" = ["RunInstances", "CreateFleet", "CreateLaunchTemplate", "CreateNetworkInterface"] } } },
    { Sid = "TagExistingEmrManagedResources", Effect = "Allow", Action = "ec2:CreateTags", Resource = ["arn:aws:ec2:${var.region}:${var.account_id}:instance/*", "arn:aws:ec2:${var.region}:${var.account_id}:volume/*", "arn:aws:ec2:${var.region}:${var.account_id}:network-interface/*", "arn:aws:ec2:${var.region}:${var.account_id}:launch-template/*"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:ResourceTag/for-use-with-amazon-emr-managed-policies" = "true" } } },
    { Sid = "ManageTaggedClusterCompute", Effect = "Allow", Action = ["ec2:TerminateInstances", "ec2:DeleteFleets", "ec2:DeleteLaunchTemplate", "ec2:DeleteNetworkInterface", "ec2:AttachNetworkInterface", "ec2:DetachNetworkInterface", "ec2:DeleteTags"], Resource = ["arn:aws:ec2:${var.region}:${var.account_id}:instance/*", "arn:aws:ec2:${var.region}:${var.account_id}:volume/*", "arn:aws:ec2:${var.region}:${var.account_id}:network-interface/*", "arn:aws:ec2:${var.region}:${var.account_id}:launch-template/*", "arn:aws:ec2:${var.region}:${var.account_id}:fleet/*"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:ResourceTag/for-use-with-amazon-emr-managed-policies" = "true" } } },
    { Sid = "ManageRulesOnThreeConfiguredSecurityGroups", Effect = "Allow", Action = ["ec2:AuthorizeSecurityGroupIngress", "ec2:AuthorizeSecurityGroupEgress", "ec2:RevokeSecurityGroupIngress", "ec2:RevokeSecurityGroupEgress"], Resource = ["arn:aws:ec2:${var.region}:${var.account_id}:security-group/${try(aws_security_group.emr_primary[0].id, "")}", "arn:aws:ec2:${var.region}:${var.account_id}:security-group/${try(aws_security_group.emr_core[0].id, "")}", "arn:aws:ec2:${var.region}:${var.account_id}:security-group/${try(aws_security_group.emr_service_access[0].id, "")}"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "PassOnlyEmrNodeProfileToEc2", Effect = "Allow", Action = "iam:PassRole", Resource = try(aws_iam_role.emr_ec2[0].arn, ""), Condition = { StringEquals = { "iam:PassedToService" = "ec2.amazonaws.com" } } },
    { Sid = "DescribeEmrKmsKey", Effect = "Allow", Action = "kms:DescribeKey", Resource = aws_kms_key.data.arn },
    { Sid = "GrantEmrUseOfDataKey", Effect = "Allow", Action = "kms:CreateGrant", Resource = aws_kms_key.data.arn, Condition = { Bool = { "kms:GrantIsForAWSResource" = "true" } } },
    { Sid = "UseEmrDataKey", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey*"], Resource = aws_kms_key.data.arn }
  ] })

  emr_s3_object_uris = [
    var.emr_bootstrap_uri,
    var.emr_runtime_manifest_uri,
    var.emr_bundle_uri,
    var.emr_config_uri,
    var.emr_tls_certificate_s3_uri,
  ]
  emr_artifact_objects = [for uri in local.emr_s3_object_uris : try("arn:aws:s3:::${regex("^s3://([^/]+)/(.+)$", uri)[0]}/${regex("^s3://([^/]+)/(.+)$", uri)[1]}", "")]
  emr_s3_artifact_shapes_valid = alltrue([
    for uri in local.emr_s3_object_uris : can(regex("^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/[^?#]+$", uri))
  ])
  emr_hadoop_uri_shapes_valid = alltrue([
    can(regex("^(hdfs|viewfs)://.+$", var.emr_event_log_uri)),
    can(regex("^(hdfs|viewfs)://.+$", var.emr_yarn_archive_uri)),
  ])
}

resource "aws_security_group" "emr_primary" {
  count       = var.enable_emr ? 1 : 0
  name        = "${local.name}-emr-primary"
  description = "EMR primary node managed-group traffic"
  vpc_id      = aws_vpc.main.id
  tags        = merge(local.tags, { Service = "emr-primary" }, { "for-use-with-amazon-emr-managed-policies" = "true" })
}

resource "aws_security_group" "emr_core" {
  count       = var.enable_emr ? 1 : 0
  name        = "${local.name}-emr-core"
  description = "EMR core node managed-group traffic"
  vpc_id      = aws_vpc.main.id
  tags        = merge(local.tags, { Service = "emr-core" }, { "for-use-with-amazon-emr-managed-policies" = "true" })
}

resource "aws_security_group" "emr_service_access" {
  count       = var.enable_emr ? 1 : 0
  name        = "${local.name}-emr-service-access"
  description = "Private-subnet EMR control-plane service access"
  vpc_id      = aws_vpc.main.id
  tags        = merge(local.tags, { Service = "emr-service-access" }, { "for-use-with-amazon-emr-managed-policies" = "true" })
}

# EMR-managed security-group documentation requires broad intra-cluster
# protocols between primary and core groups. The peer is limited to these groups.
resource "aws_vpc_security_group_ingress_rule" "emr_primary_from_core" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_primary[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_core[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "emr_primary_to_core" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_primary[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_core[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_ingress_rule" "emr_core_from_primary" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_core[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_primary[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "emr_core_to_primary" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_core[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_primary[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_ingress_rule" "emr_core_self" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_core[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_core[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "emr_core_to_self" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_core[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_core[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_ingress_rule" "emr_primary_self" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_primary[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_primary[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "emr_primary_to_self" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_primary[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_primary[0].id, "")
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_ingress_rule" "emr_primary_service_access" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_primary[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_service_access[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
}

resource "aws_vpc_security_group_ingress_rule" "emr_core_service_access" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_core[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_service_access[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
}

resource "aws_vpc_security_group_ingress_rule" "emr_service_access_primary" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_service_access[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_primary[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 9443
  to_port                      = 9443
}

resource "aws_vpc_security_group_ingress_rule" "emr_service_access_core" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_service_access[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_core[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 9443
  to_port                      = 9443
}

resource "aws_vpc_security_group_egress_rule" "emr_primary_service_access" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_primary[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_service_access[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 9443
  to_port                      = 9443
}

resource "aws_vpc_security_group_egress_rule" "emr_core_service_access" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_core[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_service_access[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 9443
  to_port                      = 9443
}

resource "aws_vpc_security_group_egress_rule" "emr_service_access_primary" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_service_access[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_primary[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
}

resource "aws_vpc_security_group_egress_rule" "emr_service_access_core" {
  count                        = var.enable_emr ? 1 : 0
  security_group_id            = try(aws_security_group.emr_service_access[0].id, "")
  referenced_security_group_id = try(aws_security_group.emr_core[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
}

resource "aws_vpc_security_group_egress_rule" "emr_s3_gateway" {
  count             = var.enable_emr ? 1 : 0
  security_group_id = try(aws_security_group.emr_primary[0].id, "")
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_egress_rule" "emr_core_s3_gateway" {
  count             = var.enable_emr ? 1 : 0
  security_group_id = try(aws_security_group.emr_core[0].id, "")
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_egress_rule" "emr_primary_endpoint" {
  count                        = var.enable_emr && var.enable_interface_endpoints ? 1 : 0
  security_group_id            = try(aws_security_group.emr_primary[0].id, "")
  referenced_security_group_id = aws_security_group.endpoint.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_egress_rule" "emr_core_endpoint" {
  count                        = var.enable_emr && var.enable_interface_endpoints ? 1 : 0
  security_group_id            = try(aws_security_group.emr_core[0].id, "")
  referenced_security_group_id = aws_security_group.endpoint.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_ingress_rule" "endpoint_emr_primary" {
  count                        = var.enable_emr && var.enable_interface_endpoints ? 1 : 0
  security_group_id            = aws_security_group.endpoint.id
  referenced_security_group_id = try(aws_security_group.emr_primary[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_ingress_rule" "endpoint_emr_core" {
  count                        = var.enable_emr && var.enable_interface_endpoints ? 1 : 0
  security_group_id            = aws_security_group.endpoint.id
  referenced_security_group_id = try(aws_security_group.emr_core[0].id, "")
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_iam_role" "emr_service" {
  count              = var.enable_emr ? 1 : 0
  name               = "${local.name}-emr-service"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "elasticmapreduce.amazonaws.com" }, Action = "sts:AssumeRole" }] })
  tags               = local.tags
}

resource "aws_iam_role_policy" "emr_service" {
  count  = var.enable_emr ? 1 : 0
  name   = "${local.name}-emr-provisioning"
  role   = aws_iam_role.emr_service[0].id
  policy = local.emr_service_policy
}

resource "aws_iam_role" "emr_ec2" {
  count              = var.enable_emr ? 1 : 0
  name               = "${local.name}-emr-ec2"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }] })
  tags               = local.tags
}

resource "aws_iam_instance_profile" "emr" {
  count = var.enable_emr ? 1 : 0
  name  = "${local.name}-emr"
  role  = aws_iam_role.emr_ec2[0].name
  tags  = local.tags
}

locals {
  emr_node_phase4_input_statements = length(var.emr_raw_input_object_arns) == 0 ? [] : [{
    Sid      = "ReadExactPhase4RawInputsForHdfsStaging"
    Effect   = "Allow"
    Action   = ["s3:GetObject", "s3:GetObjectVersion"]
    Resource = var.emr_raw_input_object_arns
    }, {
    Sid      = "ReadVersioningForExactHdfsStageBuckets"
    Effect   = "Allow"
    Action   = ["s3:GetBucketVersioning"]
    Resource = [aws_s3_bucket.lake["raw"].arn, aws_s3_bucket.lake["artifacts"].arn]
  }]
}

resource "aws_iam_role_policy" "emr_node" {
  count = var.enable_emr ? 1 : 0
  name  = "${local.name}-emr-node-data"
  role  = aws_iam_role.emr_ec2[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat([
    { Sid = "ReadPublishedBootstrapAndRuntimeArtifacts", Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion"], Resource = ["${aws_s3_bucket.lake["artifacts"].arn}/artifacts/*", "${aws_s3_bucket.lake["artifacts"].arn}/intermediate/*", "${aws_s3_bucket.lake["logs"].arn}/emr/*"] },
    { Sid = "WriteClusterLogs", Effect = "Allow", Action = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"], Resource = "${aws_s3_bucket.lake["logs"].arn}/emr/*" },
    { Sid = "ListOwnedArtifactAndLogPrefixes", Effect = "Allow", Action = "s3:ListBucket", Resource = [aws_s3_bucket.lake["artifacts"].arn, aws_s3_bucket.lake["logs"].arn], Condition = { StringLike = { "s3:prefix" = ["artifacts/*", "intermediate/*", "emr/*"] } } },
    { Sid = "ReadSuppliedExternalArtifactObjects", Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion"], Resource = [for object_arn in distinct(local.emr_artifact_objects) : object_arn if object_arn != ""] },
    { Sid = "UseDataKeyForClusterArtifacts", Effect = "Allow", Action = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:DescribeKey"], Resource = aws_kms_key.data.arn }
  ], local.emr_node_phase4_input_statements) })
}

resource "aws_emr_security_configuration" "main" {
  count = var.enable_emr ? 1 : 0
  name  = "${local.name}-encryption"
  configuration = jsonencode({
    EncryptionConfiguration = {
      EnableInTransitEncryption        = true
      EnableAtRestEncryption           = true
      InTransitEncryptionConfiguration = { TLSCertificateConfiguration = { CertificateProviderType = "PEM", S3Object = var.emr_tls_certificate_s3_uri } }
      AtRestEncryptionConfiguration = {
        S3EncryptionConfiguration        = { EncryptionMode = "SSE-KMS", AwsKmsKey = aws_kms_key.data.arn }
        LocalDiskEncryptionConfiguration = { EnableEbsEncryption = true, EncryptionKeyProviderType = "AwsKms", AwsKmsKey = aws_kms_key.data.arn }
      }
    }
    InstanceMetadataServiceConfiguration = { MinimumInstanceMetadataServiceVersion = 2, HttpPutResponseHopLimit = 1 }
  })
}

resource "aws_emr_cluster" "main" {
  count         = local.emr_compute_enabled ? 1 : 0
  name          = "${local.name}-hadoop-spark"
  release_label = "emr-7.14.0"
  applications  = ["Hadoop", "Spark"]
  service_role  = aws_iam_role.emr_service[0].arn
  ec2_attributes {
    instance_profile                  = aws_iam_instance_profile.emr[0].arn
    subnet_id                         = aws_subnet.data[var.emr_subnet_az].id
    emr_managed_master_security_group = aws_security_group.emr_primary[0].id
    emr_managed_slave_security_group  = aws_security_group.emr_core[0].id
    service_access_security_group     = aws_security_group.emr_service_access[0].id
  }
  master_instance_fleet {
    target_on_demand_capacity = 1
    target_spot_capacity      = 0
    launch_specifications {
      on_demand_specification {
        allocation_strategy = "lowest-price"
      }
    }
    instance_type_configs {
      instance_type     = "m5.xlarge"
      weighted_capacity = 1
      ebs_config {
        size                 = 32
        type                 = "gp3"
        volumes_per_instance = 1
        iops                 = 3000
      }
    }
  }
  core_instance_fleet {
    target_on_demand_capacity = 1
    target_spot_capacity      = 0
    launch_specifications {
      on_demand_specification {
        allocation_strategy = "lowest-price"
      }
    }
    instance_type_configs {
      instance_type     = "m5.xlarge"
      weighted_capacity = 1
      ebs_config {
        size                 = 32
        type                 = "gp3"
        volumes_per_instance = 1
        iops                 = 3000
      }
    }
  }
  scale_down_behavior               = "TERMINATE_AT_TASK_COMPLETION"
  termination_protection            = true
  keep_job_flow_alive_when_no_steps = true
  auto_termination_policy {
    idle_timeout = 300
  }
  log_uri                = "s3://${aws_s3_bucket.lake["logs"].bucket}/emr/"
  security_configuration = aws_emr_security_configuration.main[0].name
  ebs_root_volume_size   = 32
  bootstrap_action {
    name = "Verified published ScholarChain bootstrap"
    path = var.emr_bootstrap_uri
    args = [var.emr_runtime_manifest_sha256, var.emr_runtime_manifest_uri, var.emr_bundle_uri, var.emr_config_uri, var.emr_event_log_uri, var.emr_yarn_archive_uri]
  }
  configurations_json = jsonencode([{ Classification = "spark", Properties = { "spark.dynamicAllocation.enabled" = "false" } }])
  tags                = merge(local.tags, { "for-use-with-amazon-emr-managed-policies" = "true" })
  # Launch only after the detached EMR policies and selected cost monitor exist.
  depends_on = [
    aws_iam_role_policy.emr_service,
    aws_iam_role_policy.emr_node,
    aws_budgets_budget.monthly_gross_monitor,
  ]
  lifecycle {
    prevent_destroy = true
    precondition {
      condition = (contains(var.azs, var.emr_subnet_az) && local.emr_s3_artifact_shapes_valid && local.emr_hadoop_uri_shapes_valid &&
        var.enable_interface_endpoints &&
        var.account_id == var.emr_expected_bootstrap_account_id &&
        can(regex("^[0-9a-f]{64}$", var.emr_bootstrap_sha256)) &&
        can(regex("^[0-9a-f]{64}$", var.emr_bootstrap_publication_receipt)) &&
      can(regex("^[0-9a-f]{64}$", var.emr_runtime_manifest_sha256)))
      error_message = "Enabled EMR requires Ohio private data subnet, enabled interface endpoints for private regional STS/bootstrap access, concrete S3 bootstrap/manifest/bundle/config/TLS objects, HDFS or ViewFS event-log and YARN URIs, the account enforced by the bound historical bootstrap, and three lowercase SHA-256 digests. URI shape does not verify publication."
    }
    precondition {
      condition     = !local.persistent || var.deletion_protection
      error_message = "Persistent EMR clusters require deletion protection."
    }
  }
}

# Bounded Phase 15 burst capacity for experiments A/B. The cluster remains
# absent unless enable_emr is explicitly selected in a reviewed plan.
resource "aws_emr_managed_scaling_policy" "main" {
  count      = local.emr_compute_enabled ? 1 : 0
  cluster_id = aws_emr_cluster.main[0].id
  compute_limits {
    unit_type                       = "InstanceFleetUnits"
    minimum_capacity_units          = 1
    maximum_capacity_units          = var.emr_max_capacity_units
    maximum_ondemand_capacity_units = var.emr_max_capacity_units
    maximum_core_capacity_units     = var.emr_max_capacity_units
  }
}


