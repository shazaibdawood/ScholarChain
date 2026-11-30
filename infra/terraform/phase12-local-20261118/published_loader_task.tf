# Source-only candidate: fixed two-container loader task. Bootstrap command bytes
# are embedded from the committed script by file(); no bootstrap image exists.
variable "enable_published_storage_loader" {
  type    = bool
  default = false
}
variable "enable_published_loader_graph_object_lock" {
  description = "Enable seven-day COMPLIANCE default retention for new objects in the single graph source bucket before publishing loader artifacts."
  type        = bool
  default     = false
}
variable "published_loader_operator_image_uri" {
  type    = string
  default = ""
}
variable "published_loader_operator_image_platform_digest" {
  type    = string
  default = ""
}
variable "published_loader_operator_source_content_sha256" {
  type    = string
  default = ""
}
variable "published_loader_app_base_source_commit" {
  type    = string
  default = ""
}
variable "published_loader_operator_image_source_commit" {
  type    = string
  default = ""
}
variable "published_loader_operator_image_source_tree" {
  type    = string
  default = ""
}
variable "published_loader_aws_cli_path" {
  type    = string
  default = ""
}
variable "published_loader_aws_cli_sha256" {
  type    = string
  default = ""
}
variable "published_loader_image_uri" {
  type    = string
  default = ""
}
variable "published_loader_image_platform_digest" {
  type    = string
  default = ""
}
variable "published_loader_request_bucket" {
  type    = string
  default = ""
}
variable "published_loader_request_bucket_arn" {
  type    = string
  default = ""
}
variable "published_loader_request_key" {
  type    = string
  default = ""
}
variable "published_loader_request_kms_key_arn" {
  type    = string
  default = ""
}
variable "published_loader_artifact_prefix" {
  type    = string
  default = ""
}
variable "published_loader_output_prefix" {
  type    = string
  default = ""
}
variable "published_loader_application_manifest_prefix" {
  type    = string
  default = ""
}
variable "published_loader_table_arns" {
  type    = list(string)
  default = []
}

locals {
  # Keep the primary run's grants backward-compatible; an optional second
  # source run is a single exact additional prefix, never a wildcard run scope.
  published_loader_scoped_run_ids = compact([
    var.published_loader_run_id,
    var.published_loader_additional_run_id,
  ])
  loader_bootstrap_path   = "${path.module}/../../../scripts/phase14/private_loader_bootstrap.py"
  loader_bootstrap_sha256 = filesha256(local.loader_bootstrap_path)
}

resource "aws_cloudwatch_log_group" "published_storage_loader" {
  count             = var.enable_published_storage_loader ? 1 : 0
  name              = "/scholarchain/${var.environment}/published-storage-loader"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.data.arn
  tags              = merge(local.tags, { Role = "published-storage-loader" })
}

resource "aws_iam_role" "published_storage_loader_task" {
  count = var.enable_published_storage_loader ? 1 : 0
  name  = "${local.name}-published-storage-loader-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole",
    Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = local.execution_source_arn } } }]
  })
  tags = merge(local.tags, { Role = "published-storage-loader-task" })
}

# ECS execution role is image-pull/logging only. The task role below is the
# shared, narrow union required by both the bootstrap and loader containers.
resource "aws_iam_role" "published_storage_loader_execution" {
  count = var.enable_published_storage_loader ? 1 : 0
  name  = "${local.name}-published-storage-loader-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole",
    Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = local.execution_source_arn } } }]
  })
  tags = merge(local.tags, { Role = "published-storage-loader-execution" })
}
resource "aws_iam_role_policy" "published_storage_loader_execution" {
  count = var.enable_published_storage_loader ? 1 : 0
  name  = "${local.name}-published-loader-pull-and-log"
  role  = aws_iam_role.published_storage_loader_execution[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["ecr:GetAuthorizationToken"], Resource = "*" },
    { Effect = "Allow", Action = ["ecr:BatchCheckLayerAvailability", "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"], Resource = [aws_ecr_repository.app["worker"].arn] },
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = ["${aws_cloudwatch_log_group.published_storage_loader[0].arn}:*"] }
  ] })
}

locals {
  published_loader_task_policy = {
    Version = "2012-10-17"
    Statement = concat([
      { Sid = "ReadOneExactLoaderRequestVersion", Effect = "Allow", Action = ["s3:GetObjectVersion"],
      Resource = ["${var.published_loader_request_bucket_arn}/${var.published_loader_request_key}"] },
      { Sid    = "ReadPublishedRunAndWriteExactPrefixes", Effect = "Allow",
        Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"],
        Resource = concat(
          ["${aws_s3_bucket.lake["graph"].arn}/${var.published_loader_artifact_prefix}*"],
          [for run_id in local.published_loader_scoped_run_ids : "${aws_s3_bucket.lake["graph"].arn}/graph/neptune-load/run_id=${run_id}/*"],
          [for run_id in local.published_loader_scoped_run_ids : "${aws_s3_bucket.lake["graph"].arn}/graph/neptune-load-manifests/run_id=${run_id}/*"]
      ) },
      { Sid = "InspectRetentionForExactSealedInputs", Effect = "Allow", Action = ["s3:GetObjectRetention"],
        Resource = concat(
          ["${aws_s3_bucket.lake["graph"].arn}/${var.published_loader_artifact_prefix}*"],
          [for run_id in local.published_loader_scoped_run_ids : "${aws_s3_bucket.lake["graph"].arn}/graph/neptune-load/run_id=${run_id}/*"]
      ) },
      { Sid    = "InspectGraphBucketPolicyLifecycleAndVersioning", Effect = "Allow",
        Action = ["s3:GetBucketPolicy", "s3:GetLifecycleConfiguration", "s3:GetBucketVersioning"],
      Resource = [aws_s3_bucket.lake["graph"].arn] },
      { Sid      = "ListOnlyExactGraphPrefixes", Effect = "Allow", Action = ["s3:ListBucket"],
        Resource = [aws_s3_bucket.lake["graph"].arn],
        Condition = { StringLike = { "s3:prefix" = concat(
          ["${var.published_loader_artifact_prefix}*"],
          [for run_id in local.published_loader_scoped_run_ids : "graph/neptune-load/run_id=${run_id}/*"],
          [for run_id in local.published_loader_scoped_run_ids : "graph/neptune-load-manifests/run_id=${run_id}/*"]
      ) } } },
      { Sid = "ExactCanonicalStorageTables", Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem"],
      Resource = var.published_loader_table_arns },
      { Sid    = "SubmitAndObserveLoaderJobsForThisCluster", Effect = "Allow",
        Action = ["neptune-db:StartLoaderJob", "neptune-db:GetLoaderJobStatus", "neptune-db:GetLoaderJobsStatus"],
      Resource = [local.neptune_dataplane_arn] },
      { Sid      = "PassOnlyNeptuneS3ReaderRole", Effect = "Allow", Action = ["iam:PassRole"],
        Resource = [aws_iam_role.neptune_s3_loader.arn],
      Condition = { StringEquals = { "iam:PassedToService" = "rds.amazonaws.com" } } },
      { Sid    = "UseDataKeyThroughGraphBucket", Effect = "Allow",
        Action = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"], Resource = [aws_kms_key.data.arn],
        Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com",
      "kms:CallerAccount" = var.account_id, "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.lake["graph"].arn } } }
      ], var.published_loader_request_kms_key_arn == "" ? [] : [{
        Sid       = "DecryptOnlyExactRequestObject", Effect = "Allow", Action = ["kms:Decrypt"],
        Resource  = [var.published_loader_request_kms_key_arn],
        Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com", "kms:CallerAccount" = var.account_id } }
    }])
  }
}

resource "aws_iam_role_policy" "published_storage_loader_task" {
  count  = var.enable_published_storage_loader ? 1 : 0
  name   = "${local.name}-published-loader-exact-io"
  role   = aws_iam_role.published_storage_loader_task[0].id
  policy = jsonencode(local.published_loader_task_policy)
}

# Dedicated SG: the one-shot loader reaches only approved interface endpoints,
# S3/DynamoDB gateway endpoints, and the private Neptune port.
resource "aws_security_group" "published_loader_tasks" {
  count       = var.enable_published_storage_loader ? 1 : 0
  name        = "${local.name}-published-loader-tasks"
  description = "One-shot private loader task with endpoint and Neptune egress only"
  vpc_id      = aws_vpc.main.id
  egress      = []
  tags        = merge(local.tags, { Role = "published-storage-loader" })
}
resource "aws_vpc_security_group_egress_rule" "published_loader_endpoints" {
  count                        = var.enable_published_storage_loader ? 1 : 0
  security_group_id            = aws_security_group.published_loader_tasks[0].id
  referenced_security_group_id = aws_security_group.endpoint.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  description                  = "HTTPS to approved private interface endpoints"
}
resource "aws_vpc_security_group_ingress_rule" "published_loader_endpoints" {
  count                        = var.enable_published_storage_loader ? 1 : 0
  security_group_id            = aws_security_group.endpoint.id
  referenced_security_group_id = aws_security_group.published_loader_tasks[0].id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  description                  = "HTTPS from one-shot private loader tasks"
}
resource "aws_vpc_security_group_egress_rule" "published_loader_s3_gateway" {
  count             = var.enable_published_storage_loader ? 1 : 0
  security_group_id = aws_security_group.published_loader_tasks[0].id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "HTTPS to S3 through the private gateway endpoint"
}
resource "aws_vpc_security_group_egress_rule" "published_loader_dynamodb_gateway" {
  count             = var.enable_published_storage_loader ? 1 : 0
  security_group_id = aws_security_group.published_loader_tasks[0].id
  prefix_list_id    = aws_vpc_endpoint.dynamodb.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "HTTPS to DynamoDB through the private gateway endpoint"
}
resource "aws_vpc_security_group_egress_rule" "published_loader_neptune" {
  count                        = var.enable_published_storage_loader ? 1 : 0
  security_group_id            = aws_security_group.published_loader_tasks[0].id
  referenced_security_group_id = aws_security_group.neptune.id
  ip_protocol                  = "tcp"
  from_port                    = 8182
  to_port                      = 8182
  description                  = "TLS only to the private Neptune cluster"
}
resource "aws_vpc_security_group_ingress_rule" "published_loader_neptune" {
  count                        = var.enable_published_storage_loader ? 1 : 0
  security_group_id            = aws_security_group.neptune.id
  referenced_security_group_id = aws_security_group.published_loader_tasks[0].id
  ip_protocol                  = "tcp"
  from_port                    = 8182
  to_port                      = 8182
  description                  = "TLS only from the one-shot private loader"
}

resource "aws_ecs_task_definition" "published_storage_loader" {
  count                    = var.enable_published_storage_loader ? 1 : 0
  family                   = "${local.name}-published-storage-loader"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "1024"
  memory                   = "4096"
  task_role_arn            = aws_iam_role.published_storage_loader_task[0].arn
  execution_role_arn       = aws_iam_role.published_storage_loader_execution[0].arn
  volume { name = "loader_request" }
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }
  container_definitions = jsonencode([
    {
      name                   = "loader-bootstrap"
      image                  = var.published_loader_operator_image_uri
      entryPoint             = ["/usr/bin/python3.12", "-B", "-c"]
      command                = [file(local.loader_bootstrap_path)]
      workingDirectory       = "/opt/scholarchain"
      user                   = "0:10001"
      essential              = false
      readonlyRootFilesystem = false
      environment = [
        { name = "SC_LOADER_ACCOUNT", value = var.account_id },
        { name = "SC_LOADER_REGION", value = var.region },
        { name = "SC_LOADER_CLUSTER_ARN", value = aws_ecs_cluster.main.arn },
        { name = "SC_LOADER_BOOTSTRAP_CONTAINER", value = "loader-bootstrap" },
        { name = "SC_LOADER_BOOTSTRAP_IMAGE_DIGEST", value = "sha256:${var.published_loader_operator_image_platform_digest}" },
        { name = "SC_LOADER_BOOTSTRAP_SOURCE_COMMIT", value = var.published_loader_operator_image_source_commit },
        { name = "SC_LOADER_BOOTSTRAP_SOURCE_TREE", value = var.published_loader_operator_image_source_tree },
        { name = "SC_LOADER_BOOTSTRAP_SOURCE_SHA256", value = local.loader_bootstrap_sha256 },
        { name = "SC_LOADER_OPERATOR_SOURCE_CONTENT_SHA256", value = var.published_loader_operator_source_content_sha256 },
        { name = "SC_LOADER_APPLICATION_SOURCE_REVISION", value = var.published_loader_app_base_source_commit },
        { name = "SC_LOADER_AWS_CLI_PATH", value = var.published_loader_aws_cli_path },
        { name = "SC_LOADER_AWS_CLI_SHA256", value = var.published_loader_aws_cli_sha256 },
        { name = "SC_LOADER_ARTIFACT_BUCKET", value = aws_s3_bucket.lake["graph"].bucket },
        { name = "SC_LOADER_ARTIFACT_PREFIX", value = var.published_loader_artifact_prefix }
      ]
      mountPoints = [{ sourceVolume = "loader_request", containerPath = "/opt/scholarchain/production/loader/input", readOnly = false }]
      logConfiguration = { logDriver = "awslogs", options = {
        "awslogs-group" = aws_cloudwatch_log_group.published_storage_loader[0].name,
      "awslogs-region" = var.region, "awslogs-stream-prefix" = "bootstrap" } }
    },
    {
      name                   = "private-storage-loader"
      image                  = var.published_loader_image_uri
      entryPoint             = ["/usr/local/bin/private-storage-loader-entrypoint"]
      command                = ["/opt/scholarchain/production/loader/input/request.json"]
      workingDirectory       = "/opt/scholarchain/production"
      user                   = "10001:10001"
      essential              = true
      readonlyRootFilesystem = false
      dependsOn              = [{ containerName = "loader-bootstrap", condition = "SUCCESS" }]
      mountPoints            = [{ sourceVolume = "loader_request", containerPath = "/opt/scholarchain/production/loader/input", readOnly = true }]
      logConfiguration = { logDriver = "awslogs", options = {
        "awslogs-group" = aws_cloudwatch_log_group.published_storage_loader[0].name,
      "awslogs-region" = var.region, "awslogs-stream-prefix" = "loader" } }
    }
  ])
  depends_on = [aws_s3_bucket_object_lock_configuration.published_loader_graph]
  lifecycle {
    precondition {
      condition     = !var.enable_published_storage_loader || var.enable_published_loader_graph_object_lock
      error_message = "Published loader execution requires graph-bucket default COMPLIANCE retention to be configured before artifact publication."
    }
    precondition {
      condition = !var.enable_published_storage_loader || (
        var.enable_neptune && !var.enable_nat && var.enable_interface_endpoints &&
        var.published_loader_request_bucket == aws_s3_bucket.lake["graph"].bucket &&
        var.published_loader_request_bucket_arn == aws_s3_bucket.lake["graph"].arn &&
        can(regex("^phase15/loader-input/[A-Za-z0-9._=-]{1,128}/[A-Za-z0-9._/-]{1,1000}[A-Za-z0-9._/-]{0,24}$", var.published_loader_request_key)) &&
        can(regex("^[A-Za-z0-9._=-]{1,128}$", var.published_loader_run_id)) &&
        startswith(var.published_loader_request_key, "phase15/loader-input/${var.published_loader_run_id}/") &&
        !endswith(var.published_loader_request_key, "/") && !strcontains(var.published_loader_request_key, "//") &&
        !strcontains(var.published_loader_request_key, "/../") && !strcontains(var.published_loader_request_key, "/./") &&
        !endswith(var.published_loader_request_key, "/..") && !endswith(var.published_loader_request_key, "/.") &&
        !strcontains(var.published_loader_request_key, "\\") &&
        var.published_loader_artifact_prefix != "" && endswith(var.published_loader_artifact_prefix, "/") &&
        startswith(var.published_loader_artifact_prefix, "graph/") &&
        var.published_loader_output_prefix == "graph/neptune-load/run_id=${var.published_loader_run_id}/" &&
        var.published_loader_application_manifest_prefix == "graph/neptune-load-manifests/run_id=${var.published_loader_run_id}/" &&
        (var.published_loader_additional_run_id == "" || (
          can(regex("^[A-Za-z0-9][A-Za-z0-9._-]{2,127}$", var.published_loader_additional_run_id)) &&
          var.published_loader_additional_run_id != var.published_loader_run_id
        )) &&
        length(var.published_loader_table_arns) > 0 &&
        length(toset(var.published_loader_table_arns)) == length(var.published_loader_table_arns) &&
        alltrue([for arn in var.published_loader_table_arns : contains([for table in aws_dynamodb_table.records : table.arn], arn)]) &&
        can(regex("^[0-9a-f]{64}$", var.published_loader_operator_image_platform_digest)) &&
        can(regex("^[0-9a-f]{64}$", var.published_loader_image_platform_digest)) &&
        startswith(var.published_loader_operator_image_uri, "${aws_ecr_repository.app["worker"].repository_url}@sha256:") &&
        startswith(var.published_loader_image_uri, "${aws_ecr_repository.app["worker"].repository_url}@sha256:") &&
        endswith(var.published_loader_operator_image_uri, "@sha256:${var.published_loader_operator_image_platform_digest}") &&
        endswith(var.published_loader_image_uri, "@sha256:${var.published_loader_image_platform_digest}") &&
        can(regex("^[0-9a-f]{40}$", var.published_loader_operator_image_source_commit)) &&
        can(regex("^[0-9a-f]{40}$", var.published_loader_operator_image_source_tree)) &&
        can(regex("^[0-9a-f]{64}$", var.published_loader_operator_source_content_sha256)) &&
        can(regex("^[0-9a-f]{40}$", var.published_loader_app_base_source_commit)) &&
        var.published_loader_app_base_source_commit == "8edcd46c5dde47e29226bbf38a9de9515f5ffea1" &&
        can(regex("^[0-9a-f]{64}$", var.published_loader_aws_cli_sha256)) &&
        startswith(var.published_loader_aws_cli_path, "/") &&
        (var.published_loader_request_kms_key_arn == "" || var.published_loader_request_kms_key_arn == aws_kms_key.data.arn) &&
        local.loader_bootstrap_sha256 != "" &&
        var.published_loader_operator_image_uri != var.published_loader_image_uri
      )
      error_message = "The loader requires pinned source/tool/image/request identities, exact storage scope, Neptune, and private endpoint networking."
    }
  }
  tags = merge(local.tags, { Role = "published-storage-loader" })
}

# One-task launch permission is separate from the ordinary HTTP private operator.
resource "aws_iam_role_policy" "deployment_published_storage_loader" {
  count = var.deployment_principal_arn != "" && var.enable_published_storage_loader ? 1 : 0
  name  = "${local.name}-deploy-one-published-loader-task"
  role  = aws_iam_role.deployment[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Sid      = "RunOnlyExactLoaderTask", Effect = "Allow", Action = ["ecs:RunTask"],
      Resource = [aws_ecs_task_definition.published_storage_loader[0].arn],
      Condition = { StringEquals = { "ecs:cluster" = aws_ecs_cluster.main.arn,
        "aws:RequestedRegion" = var.region,
        "aws:RequestTag/scholarchain:run-id" = var.published_loader_run_id },
        "ForAllValues:StringEquals" = { "aws:TagKeys" = ["scholarchain:run-id", "scholarchain:plan-sha256"] },
      StringLike = { "aws:RequestTag/scholarchain:plan-sha256" = "????????????????????????????????????????????????????????????????" } }
    },
    # DescribeTaskDefinition has no resource-level authorization support.
    # The fixed caller reads exactly the requested revision; IAM is limited to
    # this region and the launcher validates the returned exact ARN and body.
    { Sid = "ObserveLoaderTaskDefinitionsInRegion", Effect = "Allow", Action = ["ecs:DescribeTaskDefinition"],
    Resource = ["*"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid      = "ObserveAndStopOnlyTaggedLoaderTasks", Effect = "Allow", Action = ["ecs:DescribeTasks", "ecs:StopTask"],
      Resource = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:task/${aws_ecs_cluster.main.name}/*"],
      Condition = { StringEquals = { "ecs:cluster" = aws_ecs_cluster.main.arn, "aws:RequestedRegion" = var.region,
        "aws:ResourceTag/scholarchain:run-id" = "${var.published_loader_run_id}" },
      StringLike = { "aws:ResourceTag/scholarchain:plan-sha256" = "????????????????????????????????????????????????????????????????" } }
    },
    { Sid      = "TagOnlyLoaderTaskOnCreate", Effect = "Allow", Action = ["ecs:TagResource"],
      Resource = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:task/${aws_ecs_cluster.main.name}/*"],
      Condition = { StringEquals = { "ecs:CreateAction" = "RunTask", "aws:RequestedRegion" = var.region,
        "aws:RequestTag/scholarchain:run-id" = "${var.published_loader_run_id}" },
        "ForAllValues:StringEquals" = { "aws:TagKeys" = ["scholarchain:run-id", "scholarchain:plan-sha256"] },
      StringLike = { "aws:RequestTag/scholarchain:plan-sha256" = "????????????????????????????????????????????????????????????????" } }
    },
    { Sid      = "PassOnlyLoaderTaskRoles", Effect = "Allow", Action = ["iam:PassRole"],
      Resource = [aws_iam_role.published_storage_loader_task[0].arn, aws_iam_role.published_storage_loader_execution[0].arn],
    Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } } }
  ] })
  lifecycle {
    precondition {
      condition     = var.deployment_principal_arn != "" && var.enable_published_storage_loader && var.published_loader_run_id != ""
      error_message = "The loader RunTask grant is limited to its exact enabled task and bounded plan-scoped run tag."
    }
  }
}

variable "published_loader_run_id" {
  type    = string
  default = ""
}
variable "published_loader_additional_run_id" {
  description = "Optional one additional exact published source run ID for loader output and application-manifest access."
  type        = string
  default     = ""
}
output "published_storage_loader_task_role_arn" { value = try(aws_iam_role.published_storage_loader_task[0].arn, null) }
output "published_storage_loader_execution_role_arn" { value = try(aws_iam_role.published_storage_loader_execution[0].arn, null) }
output "published_storage_loader_task_definition_arn" { value = try(aws_ecs_task_definition.published_storage_loader[0].arn, null) }
output "published_storage_loader_security_group_id" { value = try(aws_security_group.published_loader_tasks[0].id, null) }
