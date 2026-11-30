data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  selected_az     = var.availability_zone != null && trimspace(var.availability_zone) != "" ? var.availability_zone : data.aws_availability_zones.available.names[0]
  resource_prefix = "${var.name_prefix}-${var.run_id}"
  common_tags = {
    Purpose   = "scholarchain-phase6-validation"
    ManagedBy = "terraform"
    RunId     = var.run_id
  }
  local_launch_validator = abspath("${path.module}/../../../scripts/phase6/emr/ohio-candidate-20261112/validate_local_launch_binding.py")
}

resource "aws_vpc" "run" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = merge(local.common_tags, {
    Name = "${local.resource_prefix}-vpc"
  })
}

resource "aws_internet_gateway" "run" {
  vpc_id = aws_vpc.run.id

  tags = merge(local.common_tags, {
    Name = "${local.resource_prefix}-igw"
  })
}

resource "aws_subnet" "public" {
  vpc_id                  = aws_vpc.run.id
  cidr_block              = var.public_subnet_cidr
  availability_zone       = local.selected_az
  map_public_ip_on_launch = true

  tags = merge(local.common_tags, {
    Name                                       = "${local.resource_prefix}-public"
    "for-use-with-amazon-emr-managed-policies" = "true"
  })
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.run.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.run.id
  }

  tags = merge(local.common_tags, {
    Name = "${local.resource_prefix}-public-rt"
  })
}

resource "aws_route_table_association" "public" {
  route_table_id = aws_route_table.public.id
  subnet_id      = aws_subnet.public.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.run.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id]

  tags = merge(local.common_tags, {
    Name = "${local.resource_prefix}-s3-endpoint"
  })
}

resource "aws_s3_bucket" "run" {
  bucket_prefix = "${local.resource_prefix}-"
  force_destroy = false
  tags          = local.common_tags
}

resource "aws_s3_bucket_versioning" "run" {
  bucket = aws_s3_bucket.run.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "run" {
  bucket                  = aws_s3_bucket.run.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "run" {
  bucket = aws_s3_bucket.run.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_iam_role" "emr_service" {
  name = "${local.resource_prefix}-service"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "elasticmapreduce.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_service_official" {
  role       = aws_iam_role.emr_service.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2"
}

resource "aws_iam_role_policy" "emr_service" {
  role = aws_iam_role.emr_service.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid      = "DescribeEmrNetwork"
        Effect   = "Allow"
        Action   = ["ec2:DescribeInstances", "ec2:DescribeSubnets", "ec2:DescribeSecurityGroups", "ec2:DescribeRouteTables", "ec2:DescribeVolumes", "ec2:DescribeVpcs", "ec2:DescribeInstanceTypeOfferings"]
        Resource = "*"
      },
      {
        Sid      = "CreateTaggedEmrResources"
        Effect   = "Allow"
        Action   = ["ec2:RunInstances", "ec2:CreateNetworkInterface"]
        Resource = "*"
        Condition = {
          StringEquals = { "aws:RequestTag/for-use-with-amazon-emr-managed-policies" = "true" }
        }
      },
      {
        Sid      = "TagAndTerminateTaggedEmrResources"
        Effect   = "Allow"
        Action   = ["ec2:CreateTags", "ec2:TerminateInstances"]
        Resource = "*"
        Condition = {
          StringEquals = { "aws:ResourceTag/for-use-with-amazon-emr-managed-policies" = "true" }
        }
      },
      {
        Effect    = "Allow"
        Action    = ["iam:PassRole"]
        Resource  = aws_iam_role.ec2.arn
        Condition = { StringLike = { "iam:PassedToService" = "ec2.amazonaws.com*" } }
      }
      ], var.enable_cluster ? [{
        Sid      = "UseScopedEmrServiceEbsEncryptionKey"
        Effect   = "Allow"
        Action   = ["kms:CreateGrant", "kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
        Resource = aws_kms_key.phase6_ebs_encryption[0].arn
    }] : [])
  })
}

resource "aws_iam_role" "ec2" {
  name = "${local.resource_prefix}-ec2"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_instance_profile" "ec2" {
  name = "${local.resource_prefix}-ec2"
  role = aws_iam_role.ec2.name
}

resource "aws_kms_key" "phase6_ebs_encryption" {
  count                    = var.enable_cluster ? 1 : 0
  description              = "Per-attempt Phase 6 EMR root and attached EBS volume encryption key for ${var.run_id}"
  customer_master_key_spec = "SYMMETRIC_DEFAULT"
  key_usage                = "ENCRYPT_DECRYPT"
  enable_key_rotation      = false
  deletion_window_in_days  = 7
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid       = "EnableAccountRootKeyAdministration"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${var.publication_account}:root" }
        Action    = "kms:*"
        Resource  = "*"
      }
      ], [
      {
        Sid       = "AllowExactEmrRoleKeyUse"
        Effect    = "Allow"
        Principal = { AWS = [aws_iam_role.emr_service.arn, aws_iam_role.ec2.arn] }
        Action    = ["kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
        Resource  = "*"
      },
      {
        Sid       = "AllowExactEmrRoleGrantForAwsResource"
        Effect    = "Allow"
        Principal = { AWS = [aws_iam_role.emr_service.arn, aws_iam_role.ec2.arn] }
        Action    = "kms:CreateGrant"
        Resource  = "*"
        Condition = { Bool = { "kms:GrantIsForAWSResource" = "true" } }
      }
    ])
  })
  tags = merge(local.common_tags, {
    Name = "${local.resource_prefix}-ebs-encryption-key"
  })
}

resource "aws_iam_role_policy" "ec2_run_scoped" {
  role = aws_iam_role.ec2.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "${aws_s3_bucket.run.arn}/${var.runtime_prefix}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "${aws_s3_bucket.run.arn}/${var.input_prefix}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:AbortMultipartUpload"]
        Resource = "${aws_s3_bucket.run.arn}/${var.output_prefix}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:AbortMultipartUpload"]
        Resource = "${aws_s3_bucket.run.arn}/${var.log_prefix}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetBucketVersioning"]
        Resource = aws_s3_bucket.run.arn
      },
      ], var.enable_cluster ? [{
        Sid      = "UseScopedEmrInstanceEbsEncryptionKey"
        Effect   = "Allow"
        Action   = ["kms:CreateGrant", "kms:Decrypt", "kms:DescribeKey", "kms:Encrypt", "kms:GenerateDataKey*", "kms:ReEncrypt*"]
        Resource = aws_kms_key.phase6_ebs_encryption[0].arn
        }] : [], var.repair_bootstrap_sha256 != "" ? [{
        Sid      = "ReadExactRepairBootstrap"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "${aws_s3_bucket.run.arn}/runs/${var.run_id}/repairs/bootstrap-${var.repair_bootstrap_sha256}.sh"
      }] : [], [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = aws_s3_bucket.run.arn
        Condition = {
          StringLike = {
            "s3:prefix" = ["${var.runtime_prefix}/*", "${var.input_prefix}/*", "${var.output_prefix}/*", "${var.log_prefix}/*"]
          }
        }
      }
    ])
  })
}

resource "aws_security_group" "emr_primary" {
  name        = "${local.resource_prefix}-emr-primary"
  description = "Bounded Phase 6 primary-node EMR managed security group"
  vpc_id      = aws_vpc.run.id

  egress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = ["0.0.0.0/0"]
  }
  tags = merge(local.common_tags, {
    "for-use-with-amazon-emr-managed-policies" = "true"
  })
}

resource "aws_security_group" "emr_core" {
  name        = "${local.resource_prefix}-emr-core"
  description = "Bounded Phase 6 core/task-node EMR managed security group"
  vpc_id      = aws_vpc.run.id

  egress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = merge(local.common_tags, {
    "for-use-with-amazon-emr-managed-policies" = "true"
  })
}

resource "aws_security_group_rule" "emr_primary_self" {
  type              = "ingress"
  security_group_id = aws_security_group.emr_primary.id
  protocol          = "-1"
  from_port         = 0
  to_port           = 0
  self              = true
  description       = "EMR primary-node intra-group traffic"
}

resource "aws_security_group_rule" "emr_primary_from_core" {
  type                     = "ingress"
  security_group_id        = aws_security_group.emr_primary.id
  source_security_group_id = aws_security_group.emr_core.id
  protocol                 = "-1"
  from_port                = 0
  to_port                  = 0
  description              = "EMR core/task nodes to primary node"
}

resource "aws_security_group_rule" "emr_core_self" {
  type              = "ingress"
  security_group_id = aws_security_group.emr_core.id
  protocol          = "-1"
  from_port         = 0
  to_port           = 0
  self              = true
  description       = "EMR core/task-node intra-group traffic"
}

resource "aws_security_group_rule" "emr_core_from_primary" {
  type                     = "ingress"
  security_group_id        = aws_security_group.emr_core.id
  source_security_group_id = aws_security_group.emr_primary.id
  protocol                 = "-1"
  from_port                = 0
  to_port                  = 0
  description              = "EMR primary node to core/task nodes"
}

resource "terraform_data" "publication_gate" {
  count = var.enable_cluster ? 1 : 0

  triggers_replace = [
    var.approved_publication_sha256,
    var.publication_receipt_sha256,
    var.repair_bootstrap_sha256,
    var.bootstrap_repair_proposal_sha256,
    var.bootstrap_repair_binding_sha256,
    var.bootstrap_repair_source_commit,
    filesha256(var.python_executable),
    filesha256(local.local_launch_validator),
  ]

  provisioner "local-exec" {
    interpreter = [var.python_executable]
    command     = local.local_launch_validator
    environment = {
      SCHOLARCHAIN_PUBLICATION_PATH                    = var.publication_manifest_path
      SCHOLARCHAIN_PUBLICATION_HASH                    = var.approved_publication_sha256
      SCHOLARCHAIN_PUBLICATION_RECEIPT_PATH            = var.publication_receipt_path
      SCHOLARCHAIN_PUBLICATION_RECEIPT_SHA256          = var.publication_receipt_sha256
      SCHOLARCHAIN_PUBLICATION_ACCOUNT                 = var.publication_account
      SCHOLARCHAIN_PUBLICATION_PROFILE                 = var.publication_profile
      SCHOLARCHAIN_PUBLICATION_REGION                  = var.region
      SCHOLARCHAIN_PUBLICATION_BUCKET                  = var.publication_bucket
      SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER   = var.publication_expected_bucket_owner
      SCHOLARCHAIN_PUBLICATION_RUNID                   = var.run_id
      SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_URI    = var.runtime_manifest_uri
      SCHOLARCHAIN_PUBLICATION_RUNTIME_BOOTSTRAP_URI   = var.runtime_bootstrap_uri
      SCHOLARCHAIN_PUBLICATION_BUNDLE_URI              = var.bundle_uri
      SCHOLARCHAIN_PUBLICATION_CONFIG_URI              = var.config_uri
      SCHOLARCHAIN_PUBLICATION_RUNTIME_MANIFEST_SHA256 = var.runtime_manifest_sha256
      SCHOLARCHAIN_PUBLICATION_BUNDLE_SHA256           = var.bundle_sha256
      SCHOLARCHAIN_BOOTSTRAP_REPAIR_PROPOSAL_PATH      = var.bootstrap_repair_proposal_path
      SCHOLARCHAIN_BOOTSTRAP_REPAIR_PROPOSAL_SHA256    = var.bootstrap_repair_proposal_sha256
      SCHOLARCHAIN_BOOTSTRAP_REPAIR_BINDING_PATH       = var.bootstrap_repair_binding_path
      SCHOLARCHAIN_BOOTSTRAP_REPAIR_BINDING_SHA256     = var.bootstrap_repair_binding_sha256
      SCHOLARCHAIN_BOOTSTRAP_REPAIR_SOURCE_COMMIT      = var.bootstrap_repair_source_commit
    }
  }

  lifecycle {
    precondition {
      condition     = var.publication_manifest_path != "" && var.publication_receipt_path != "" && can(regex("^[0-9a-fA-F]{64}$", var.approved_publication_sha256)) && can(regex("^[0-9a-fA-F]{64}$", var.publication_receipt_sha256)) && var.publication_account != "" && var.publication_profile != "" && var.publication_bucket != "" && can(regex("^[0-9]{12}$", var.publication_expected_bucket_owner)) && var.runtime_manifest_uri != "" && var.runtime_bootstrap_uri != "" && var.bundle_uri != "" && var.config_uri != "" && filesha256(var.python_executable) == var.python_sha256 && (var.repair_bootstrap_sha256 == "" || (var.bootstrap_repair_proposal_path != "" && can(regex("^[0-9a-f]{64}$", var.bootstrap_repair_proposal_sha256)) && var.bootstrap_repair_binding_path != "" && can(regex("^[0-9a-f]{64}$", var.bootstrap_repair_binding_sha256)) && can(regex("^[0-9a-f]{40}$", var.bootstrap_repair_source_commit))))
      error_message = "cluster phase requires exact local publication/readback receipts, account/profile/bucket/owner bindings, all artifact URIs, and the pinned Python executable; a repair bootstrap additionally requires exact proposal and binding paths, SHA-256 values, and approved source commit."
    }
  }
}

resource "aws_emr_security_configuration" "phase6_ebs_encryption" {
  count = var.enable_cluster ? 1 : 0

  name = "${local.resource_prefix}-ebs-encryption"
  configuration = jsonencode({
    EncryptionConfiguration = {
      EnableAtRestEncryption    = true
      EnableInTransitEncryption = false
      AtRestEncryptionConfiguration = {
        LocalDiskEncryptionConfiguration = {
          EnableEbsEncryption       = true
          EncryptionKeyProviderType = "AwsKms"
          AwsKmsKey                 = aws_kms_key.phase6_ebs_encryption[0].arn
        }
      }
    }
  })
}

resource "aws_emr_cluster" "phase6" {
  count                  = var.enable_cluster ? 1 : 0
  name                   = "${local.resource_prefix}-validation"
  release_label          = var.release_label
  applications           = ["Hadoop"]
  service_role           = aws_iam_role.emr_service.arn
  log_uri                = "s3://${aws_s3_bucket.run.bucket}/${var.log_prefix}/"
  ebs_root_volume_size   = var.root_volume_size_gb
  security_configuration = aws_emr_security_configuration.phase6_ebs_encryption[0].name

  configurations_json = jsonencode([
    {
      Classification = "hdfs-site"
      Properties = {
        "dfs.replication" = "1"
      }
    },
    {
      Classification = "yarn-site"
      Properties = {
        "yarn.resourcemanager.am.max-attempts"     = "1"
        "yarn.nodemanager.resource.cpu-vcores"     = "4"
        "yarn.nodemanager.resource.memory-mb"      = "12288"
        "yarn.scheduler.maximum-allocation-vcores" = "4"
        "yarn.scheduler.maximum-allocation-mb"     = "12288"
      }
    }
  ])

  ec2_attributes {
    subnet_id                         = aws_subnet.public.id
    emr_managed_master_security_group = aws_security_group.emr_primary.id
    emr_managed_slave_security_group  = aws_security_group.emr_core.id
    instance_profile                  = aws_iam_instance_profile.ec2.arn
  }

  master_instance_group {
    instance_type  = var.master_instance_type
    instance_count = 1
    ebs_config {
      size                 = var.ebs_volume_size_gb
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  core_instance_group {
    instance_type  = var.core_instance_type
    instance_count = var.core_count
    ebs_config {
      size                 = var.ebs_volume_size_gb
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  bootstrap_action {
    name = "install-hash-bound-custom-runtime"
    path = var.runtime_bootstrap_uri
    args = [var.runtime_manifest_sha256, var.runtime_manifest_uri, var.bundle_uri, var.config_uri, var.event_log_uri, var.yarn_archive_uri]
  }

  step {
    name              = "phase6-yarn-smoke"
    action_on_failure = "TERMINATE_CLUSTER"
    hadoop_jar_step {
      jar  = "command-runner.jar"
      args = ["bash", "-lc", "set -euo pipefail; root=/opt/scholarchain-phase6; source \"$root/runtime-env.sh\"; source \"$root/ohio-operational-env.sh\"; java -version; hadoop version; \"$root/runtime/spark/bin/spark-submit\" --version; hdfs dfs -mkdir -p \"$PHASE6_EVENT_LOG_URI\"; exec \"$root/bin/submit_yarn_smoke_with_evidence.sh\""]
    }
  }

  keep_job_flow_alive_when_no_steps = false
  termination_protection            = false
  visible_to_all_users              = false

  auto_termination_policy {
    idle_timeout = var.idle_timeout_seconds
  }

  lifecycle {
    precondition {
      condition     = startswith(var.runtime_manifest_uri, "s3://${aws_s3_bucket.run.bucket}/${var.runtime_prefix}/")
      error_message = "runtime_manifest_uri must be inside the Terraform-owned runtime prefix."
    }
    precondition {
      condition     = var.repair_bootstrap_sha256 == "" ? startswith(var.runtime_bootstrap_uri, "s3://${aws_s3_bucket.run.bucket}/${var.runtime_prefix}/") : var.runtime_bootstrap_uri == "s3://${aws_s3_bucket.run.bucket}/runs/${var.run_id}/repairs/bootstrap-${var.repair_bootstrap_sha256}.sh"
      error_message = "runtime_bootstrap_uri must be inside the Terraform-owned runtime prefix or exactly match the content-addressed repair bootstrap key bound by repair_bootstrap_sha256."
    }
    precondition {
      condition     = startswith(var.bundle_uri, "s3://${aws_s3_bucket.run.bucket}/${var.runtime_prefix}/")
      error_message = "bundle_uri must be inside the Terraform-owned runtime prefix."
    }
    precondition {
      condition     = startswith(var.config_uri, "s3://${aws_s3_bucket.run.bucket}/${var.input_prefix}/")
      error_message = "config_uri must be inside the Terraform-owned input prefix."
    }
  }

  tags = merge(local.common_tags, {
    CostCap                                    = tostring(var.approved_cost_cap_usd)
    BundleSha256                               = var.bundle_sha256
    MaxRuntimeMinutes                          = tostring(var.max_runtime_minutes)
    "for-use-with-amazon-emr-managed-policies" = "true"
  })

  depends_on = [
    terraform_data.publication_gate,
    aws_s3_bucket_versioning.run,
    aws_iam_role_policy.emr_service,
    aws_iam_role_policy.ec2_run_scoped,
  ]
}
