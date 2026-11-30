resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_hostnames = true
  enable_dns_support   = true
  tags                 = merge(local.tags, { Name = local.name })
}
resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
  tags   = local.tags
}
resource "aws_subnet" "public" {
  for_each                = local.azs
  vpc_id                  = aws_vpc.main.id
  availability_zone       = each.key
  cidr_block              = cidrsubnet(var.vpc_cidr, 4, index(sort(var.azs), each.key))
  map_public_ip_on_launch = false
  tags                    = merge(local.tags, { Tier = "egress", Name = "${local.name}-egress-${each.key}" })
}
resource "aws_subnet" "app" {
  for_each                = local.azs
  vpc_id                  = aws_vpc.main.id
  availability_zone       = each.key
  cidr_block              = cidrsubnet(var.vpc_cidr, 4, index(sort(var.azs), each.key) + 2)
  map_public_ip_on_launch = false
  tags                    = merge(local.tags, { Tier = "private-app" })
}
resource "aws_subnet" "data" {
  for_each                = local.azs
  vpc_id                  = aws_vpc.main.id
  availability_zone       = each.key
  cidr_block              = cidrsubnet(var.vpc_cidr, 4, index(sort(var.azs), each.key) + 4)
  map_public_ip_on_launch = false
  tags = merge(local.tags, { Tier = "private-data" },
  var.enable_emr && each.key == var.emr_subnet_az ? { "for-use-with-amazon-emr-managed-policies" = "true" } : {})
}
resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
  tags = local.tags
}
resource "aws_route_table" "app" {
  for_each = local.azs
  vpc_id   = aws_vpc.main.id
  tags     = merge(local.tags, { Tier = "private-app" })
}
resource "aws_route_table" "data" {
  for_each = local.azs
  vpc_id   = aws_vpc.main.id
  tags     = merge(local.tags, { Tier = "private-data-no-nat" })
}
resource "aws_route_table_association" "public" {
  for_each       = aws_subnet.public
  subnet_id      = each.value.id
  route_table_id = aws_route_table.public.id
}
resource "aws_route_table_association" "app" {
  for_each       = aws_subnet.app
  subnet_id      = each.value.id
  route_table_id = aws_route_table.app[each.key].id
}
resource "aws_route_table_association" "data" {
  for_each       = aws_subnet.data
  subnet_id      = each.value.id
  route_table_id = aws_route_table.data[each.key].id
}
resource "aws_eip" "nat" {
  for_each = var.enable_nat ? local.azs : toset([])
  domain   = "vpc"
  tags     = local.tags
}
resource "aws_nat_gateway" "main" {
  for_each      = var.enable_nat ? local.azs : toset([])
  allocation_id = aws_eip.nat[each.key].id
  subnet_id     = aws_subnet.public[each.key].id
  tags          = local.tags
  depends_on    = [aws_internet_gateway.main]
}
resource "aws_route" "nat" {
  for_each               = var.enable_nat ? local.azs : toset([])
  route_table_id         = aws_route_table.app[each.key].id
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = aws_nat_gateway.main[each.key].id
}
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = concat(values(aws_route_table.app)[*].id, values(aws_route_table.data)[*].id)
  tags              = local.tags
}
resource "aws_vpc_endpoint" "dynamodb" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.region}.dynamodb"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = concat(values(aws_route_table.app)[*].id, values(aws_route_table.data)[*].id)
  tags              = local.tags
}
resource "aws_security_group" "endpoint" {
  name        = "${local.name}-endpoints"
  description = "Interface endpoint ingress from private application and EMR roles"
  vpc_id      = aws_vpc.main.id
  egress      = []
  tags        = local.tags
}

resource "aws_security_group" "tasks" {
  name        = "${local.name}-tasks"
  description = "Private task group"
  vpc_id      = aws_vpc.main.id
  tags        = local.tags
}

resource "aws_security_group" "neptune" {
  name        = "${local.name}-neptune"
  description = "Neptune accepts TLS only from runtime and EMR roles"
  vpc_id      = aws_vpc.main.id
  egress      = []
  tags        = local.tags
}

resource "aws_vpc_security_group_ingress_rule" "tasks_neptune" {
  security_group_id            = aws_security_group.neptune.id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = 8182
  to_port                      = 8182
}
resource "aws_vpc_security_group_egress_rule" "tasks_neptune" {
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.neptune.id
  ip_protocol                  = "tcp"
  from_port                    = 8182
  to_port                      = 8182
}
resource "aws_vpc_security_group_ingress_rule" "endpoint_tasks" {
  count                        = var.enable_interface_endpoints && var.enable_runtime_services ? 1 : 0
  security_group_id            = aws_security_group.endpoint.id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}
resource "aws_vpc_security_group_ingress_rule" "endpoint_private_operator" {
  count                        = var.enable_private_operator && var.enable_interface_endpoints ? 1 : 0
  security_group_id            = aws_security_group.endpoint.id
  referenced_security_group_id = aws_security_group.private_operator_tasks[0].id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}
resource "aws_vpc_security_group_egress_rule" "private_operator_endpoint" {
  count                        = var.enable_private_operator && var.enable_interface_endpoints ? 1 : 0
  security_group_id            = aws_security_group.private_operator_tasks[0].id
  referenced_security_group_id = aws_security_group.endpoint.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}
resource "aws_vpc_security_group_egress_rule" "private_operator_s3_gateway" {
  count             = var.enable_private_operator ? 1 : 0
  security_group_id = aws_security_group.private_operator_tasks[0].id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}
resource "aws_vpc_security_group_egress_rule" "private_operator_runtime_http" {
  count                        = var.enable_private_operator ? 1 : 0
  security_group_id            = aws_security_group.private_operator_tasks[0].id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}
resource "aws_vpc_security_group_ingress_rule" "runtime_http_from_private_operator" {
  count                        = var.enable_private_operator ? 1 : 0
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.private_operator_tasks[0].id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}
resource "aws_vpc_security_group_egress_rule" "tasks_endpoint" {
  count                        = var.enable_interface_endpoints && var.enable_runtime_services ? 1 : 0
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.endpoint.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}
resource "aws_vpc_security_group_egress_rule" "tasks_s3_gateway" {
  security_group_id = aws_security_group.tasks.id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "HTTPS to AWS S3 through the VPC gateway endpoint"
}

resource "aws_vpc_security_group_egress_rule" "tasks_dynamodb_gateway" {
  security_group_id = aws_security_group.tasks.id
  prefix_list_id    = aws_vpc_endpoint.dynamodb.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "HTTPS to DynamoDB through the VPC gateway endpoint"
}

# AWS VPC resolver DNS traffic uses the VPC-provided resolver and is not modeled as an SG rule.
resource "aws_vpc_endpoint" "interface" {
  for_each = var.enable_interface_endpoints ? toset(var.emr_sts_only_interface_endpoints ? ["sts"] : concat(
    ["ecr.api", "ecr.dkr", "logs", "secretsmanager", "sqs", "s3vectors"],
    var.enable_bedrock_endpoint ? ["bedrock"] : [],
    var.enable_bedrock_runtime_endpoint ? ["bedrock-runtime"] : [],
    var.enable_states_endpoint ? ["states"] : [],
    var.enable_emr || var.enable_private_operator || var.enable_published_storage_loader ? ["sts"] : [],
    var.enable_private_operator ? ["ecs", "monitoring"] : []
  )) : toset([])
  vpc_id              = aws_vpc.main.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [for subnet in aws_subnet.app : subnet.id]
  security_group_ids  = [aws_security_group.endpoint.id]
  private_dns_enabled = true
  policy              = lookup(local.endpoint_policies, each.key, null)
  tags                = merge(local.tags, { Service = each.key })
}

locals {
  endpoint_policies = {
    s3vectors       = local.s3vectors_endpoint_policy
    sts             = local.sts_endpoint_policy
    ecs             = local.private_operator_ecs_endpoint_policy
    monitoring      = local.private_operator_monitoring_endpoint_policy
    bedrock         = local.bedrock_endpoint_policy
    bedrock-runtime = local.bedrock_runtime_endpoint_policy
    states          = local.states_endpoint_policy
  }
  bedrock_endpoint_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Sid = "AvailabilityMetadata", Effect = "Allow", Action = ["bedrock:GetFoundationModelAvailability"], Resource = "*", Principal = { AWS = aws_iam_role.task["synthesis"].arn }, Condition = { StringEquals = { "aws:RequestedRegion" = var.region, "aws:PrincipalArn" = aws_iam_role.task["synthesis"].arn } } }]
  })
  bedrock_runtime_endpoint_policy = length(var.approved_bedrock_model_arns_by_role.synthesis) == 0 && length(local.native_embedding_policy_roles) == 0 ? jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Sid = "DenyUnconfiguredModels", Effect = "Deny", Action = "*", Resource = "*", Principal = "*" }]
    }) : jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      length(var.approved_bedrock_model_arns_by_role.synthesis) == 0 ? [] : [{
        Sid       = "ApprovedSynthesisModels"
        Effect    = "Allow"
        Action    = ["bedrock:InvokeModel"]
        Resource  = var.approved_bedrock_model_arns_by_role.synthesis
        Principal = { AWS = aws_iam_role.task["synthesis"].arn }
        Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.task["synthesis"].arn, "aws:RequestedRegion" = var.region } }
      }],
      [for role in local.native_embedding_policy_roles : {
        Sid       = role == "vector" ? "ApprovedVectorEmbeddingModel" : "ApprovedWorkerEmbeddingModel"
        Effect    = "Allow"
        Action    = ["bedrock:InvokeModel"]
        Resource  = var.approved_embedding_model_arns_by_role[role]
        Principal = { AWS = aws_iam_role.task[role].arn }
        Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.task[role].arn, "aws:RequestedRegion" = var.region } }
      }]
    )
  })
  states_endpoint_policy = length(var.worker_state_machine_arn) == 0 || var.worker_execution_name_prefix == "" ? jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Sid = "DenyUnconfiguredWorkflow", Effect = "Deny", Action = "*", Resource = "*", Principal = "*" }]
    }) : jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "WorkerExactWorkflow", Effect = "Allow", Action = ["states:DescribeStateMachine", "states:StartExecution"], Resource = var.worker_state_machine_arn, Principal = { AWS = aws_iam_role.task["worker"].arn }, Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.task["worker"].arn, "aws:RequestedRegion" = var.region } } },
      { Sid = "WorkerExecutionNamespace", Effect = "Allow", Action = ["states:DescribeExecution"], Resource = "${replace(var.worker_state_machine_arn, ":stateMachine:", ":execution:")}:job-*", Principal = { AWS = aws_iam_role.task["worker"].arn }, Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.task["worker"].arn, "aws:RequestedRegion" = var.region } } }
    ]
  })
  sts_endpoint_policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([{
      Sid       = "EmrNodeIdentityCheckOnly"
      Effect    = "Allow"
      Action    = ["sts:GetCallerIdentity"]
      Resource  = ["*"]
      Principal = "*"
      Condition = { StringEquals = { "aws:PrincipalArn" = "arn:aws:iam::${var.account_id}:role/${local.name}-emr-ec2" } }
      }], var.enable_private_operator ? [{
      Sid       = "PrivateOperatorIdentityCheckOnly"
      Effect    = "Allow"
      Action    = ["sts:GetCallerIdentity"]
      Resource  = ["*"]
      Principal = { AWS = aws_iam_role.private_operator_task[0].arn }
      Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.private_operator_task[0].arn, "aws:RequestedRegion" = var.region } }
      }] : [], var.enable_published_storage_loader ? [{
      Sid       = "PublishedLoaderIdentityCheckOnly"
      Effect    = "Allow"
      Action    = ["sts:GetCallerIdentity"]
      Resource  = ["*"]
      Principal = { AWS = aws_iam_role.published_storage_loader_task[0].arn }
      Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.published_storage_loader_task[0].arn, "aws:RequestedRegion" = var.region } }
    }] : [])
  })

  private_operator_ecs_endpoint_policy = var.enable_private_operator ? jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "PrivateOperatorBoundRuntimeReads"
      Effect    = "Allow"
      Principal = { AWS = aws_iam_role.private_operator_task[0].arn }
      Action    = ["ecs:DescribeServices", "ecs:ListTasks", "ecs:DescribeTasks", "ecs:DescribeTaskDefinition"]
      Resource  = "*"
      Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.private_operator_task[0].arn, "aws:RequestedRegion" = var.region } }
    }]
  }) : null
  private_operator_monitoring_endpoint_policy = var.enable_private_operator ? jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "PrivateOperatorApprovedMetricsRead"
      Effect    = "Allow"
      Principal = { AWS = aws_iam_role.private_operator_task[0].arn }
      Action    = ["cloudwatch:GetMetricData"]
      Resource  = "*"
      Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.private_operator_task[0].arn, "aws:RequestedRegion" = var.region } }
    }]
  }) : null

  s3vectors_endpoint_policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid       = "VectorRuntimeIndexOperations"
        Effect    = "Allow"
        Action    = ["s3vectors:QueryVectors", "s3vectors:GetVectors"]
        Resource  = [for index in aws_s3vectors_index.semantic : index.index_arn]
        Principal = { AWS = aws_iam_role.task["vector"].arn }
        Condition = {
          StringEquals = {
            "aws:PrincipalArn"     = aws_iam_role.task["vector"].arn
            "aws:PrincipalAccount" = var.account_id
          }
        }
      },
      {
        Sid       = "VectorIngestionIndexOperations"
        Effect    = "Allow"
        Action    = ["s3vectors:PutVectors", "s3vectors:GetVectors"]
        Resource  = [for index in aws_s3vectors_index.semantic : index.index_arn]
        Principal = { AWS = aws_iam_role.vector_ingestion_writer.arn }
        Condition = {
          StringEquals = {
            "aws:PrincipalArn"     = aws_iam_role.vector_ingestion_writer.arn
            "aws:PrincipalAccount" = var.account_id
          }
        }
      },
      {
        Sid    = "DescribeVectorBucketAndIndexes"
        Effect = "Allow"
        Action = ["s3vectors:GetIndex", "s3vectors:GetVectorBucket"]
        Resource = concat(
          [aws_s3vectors_vector_bucket.semantic.vector_bucket_arn],
          [for index in aws_s3vectors_index.semantic : index.index_arn]
        )
        Principal = {
          AWS = [aws_iam_role.task["vector"].arn, aws_iam_role.vector_ingestion_writer.arn]
        }
        Condition = {
          StringEquals = {
            "aws:PrincipalArn"     = [aws_iam_role.task["vector"].arn, aws_iam_role.vector_ingestion_writer.arn]
            "aws:PrincipalAccount" = var.account_id
          }
        }
      }
      ], var.enable_runtime_services && length(var.worker_semantic_text_prefix_arns) > 0 && try(
      jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.enableSemanticChunkIngestion,
      false
      ) ? [{
        Sid       = "WorkerSemanticIngestionIndexOperations"
        Effect    = "Allow"
        Action    = ["s3vectors:PutVectors", "s3vectors:GetVectors"]
        Resource  = [for index in aws_s3vectors_index.semantic : index.index_arn]
        Principal = { AWS = aws_iam_role.task["worker"].arn }
        Condition = {
          StringEquals = {
            "aws:PrincipalArn"     = aws_iam_role.task["worker"].arn
            "aws:PrincipalAccount" = var.account_id
          }
        }
    }] : [])
  })
}

