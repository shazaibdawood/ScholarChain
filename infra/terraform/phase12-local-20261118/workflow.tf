resource "aws_sqs_queue" "dlq" {
  name                      = "${local.name}-jobs-dlq.fifo"
  fifo_queue                = true
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
  tags                      = local.tags
}

resource "aws_sqs_queue" "jobs" {
  name                        = "${local.name}-jobs.fifo"
  fifo_queue                  = true
  content_based_deduplication = false
  visibility_timeout_seconds  = 180
  message_retention_seconds   = 345600
  sqs_managed_sse_enabled     = true
  redrive_policy              = jsonencode({ deadLetterTargetArn = aws_sqs_queue.dlq.arn, maxReceiveCount = 3 })
  tags                        = local.tags
}

resource "aws_sqs_queue_redrive_allow_policy" "dlq" {
  queue_url = aws_sqs_queue.dlq.url
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.jobs.arn]
  })
}

resource "aws_iam_role_policy" "workflow" {
  name = "dispatch-to-jobs-queue"
  role = aws_iam_role.task["workflow"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Sid = "SendOnlyToJobsQueue", Effect = "Allow", Action = ["sqs:SendMessage"], Resource = aws_sqs_queue.jobs.arn },
    {
      Sid       = "StepFunctionsCloudWatchLogDelivery"
      Effect    = "Allow"
      Action    = ["logs:CreateLogDelivery", "logs:GetLogDelivery", "logs:UpdateLogDelivery", "logs:DeleteLogDelivery", "logs:ListLogDeliveries", "logs:PutResourcePolicy", "logs:DescribeResourcePolicies", "logs:DescribeLogGroups"]
      Resource  = "*"
      Condition = { StringEquals = { "aws:RequestedRegion" = var.region } }
    }
  ] })
}

resource "aws_sfn_state_machine" "bounded" {
  name     = "${local.name}-bounded-workflow"
  role_arn = aws_iam_role.task["workflow"].arn
  definition = jsonencode({
    Comment        = var.enable_runtime_services ? "Dispatch uses reviewed runtime configuration; deployment approval and live validation are separate" : "Dispatch is blocked until the production worker and durable idempotency adapter are accepted"
    StartAt        = "ProductionWorkerGate"
    TimeoutSeconds = 300
    States = {
      ProductionWorkerGate = {
        Type       = "Pass"
        Result     = { productionReady = local.runtime_activation_configuration_ready }
        ResultPath = "$.infraGate"
        Next       = "WorkerAvailable"
      }
      WorkerAvailable = {
        Type    = "Choice"
        Choices = [{ Variable = "$.infraGate.productionReady", BooleanEquals = true, Next = "Dispatch" }]
        Default = "Blocked"
      }
      Blocked = {
        Type  = "Fail"
        Error = "ProductionWorkerUnavailable"
        Cause = var.enable_runtime_services ? "Runtime activation configuration prerequisites are incomplete" : "No accepted production worker or durable business-ID idempotency adapter is configured"
      }
      Dispatch = {
        Type     = "Task"
        Resource = "arn:aws:states:::sqs:sendMessage"
        Parameters = {
          QueueUrl                   = aws_sqs_queue.jobs.url
          "MessageBody.$"            = "States.JsonToString($)"
          "MessageDeduplicationId.$" = "$.businessId"
          MessageGroupId             = "scholarchain-work"
        }
        TimeoutSeconds = 20
        Retry = [{
          ErrorEquals     = ["SQS.AmazonSQSException", "States.Timeout"]
          IntervalSeconds = 2
          MaxAttempts     = 2
          BackoffRate     = 2
        }]
        Catch = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.dispatchFailure", Next = "DispatchFailed" }]
        Next  = "DispatchAccepted"
      }
      DispatchFailed = {
        Type  = "Fail"
        Error = "QueueDispatchFailed"
        Cause = "Queue dispatch failed; inspect execution metadata and reconcile by durable business ID"
      }
      DispatchAccepted = {
        Type    = "Succeed"
        Comment = "SQS accepted the message; this does not mean the pipeline completed"
      }
    }
  })
  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.app["workflow"].arn}:*"
    include_execution_data = false
    level                  = "ERROR"
  }
  tags = local.tags
}

resource "aws_cloudwatch_metric_alarm" "dlq" {
  alarm_name          = "${local.name}-dlq-visible"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { QueueName = aws_sqs_queue.dlq.name }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "jobs_age" {
  alarm_name          = "${local.name}-jobs-oldest-message"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateAgeOfOldestMessage"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 600
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { QueueName = aws_sqs_queue.jobs.name }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "ecs_cpu" {
  alarm_name          = "${local.name}-ecs-cpu-high"
  namespace           = "AWS/ECS"
  metric_name         = "CPUUtilization"
  statistic           = "Average"
  period              = 300
  evaluation_periods  = 2
  threshold           = 80
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { ClusterName = aws_ecs_cluster.main.name }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "ecs_memory" {
  alarm_name          = "${local.name}-ecs-memory-high"
  namespace           = "AWS/ECS"
  metric_name         = "MemoryUtilization"
  statistic           = "Average"
  period              = 300
  evaluation_periods  = 2
  threshold           = 85
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { ClusterName = aws_ecs_cluster.main.name }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "dynamodb_read_throttle" {
  for_each            = aws_dynamodb_table.records
  alarm_name          = "${local.name}-${each.key}-read-throttles"
  namespace           = "AWS/DynamoDB"
  metric_name         = "ReadThrottleEvents"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { TableName = each.value.name }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "dynamodb_write_throttle" {
  for_each            = aws_dynamodb_table.records
  alarm_name          = "${local.name}-${each.key}-write-throttles"
  namespace           = "AWS/DynamoDB"
  metric_name         = "WriteThrottleEvents"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { TableName = each.value.name }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "neptune_cpu" {
  count               = var.enable_neptune ? 1 : 0
  alarm_name          = "${local.name}-neptune-cpu-high"
  namespace           = "AWS/Neptune"
  metric_name         = "CPUUtilization"
  statistic           = "Average"
  period              = 300
  evaluation_periods  = 2
  threshold           = 80
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { DBInstanceIdentifier = aws_neptune_cluster_instance.main[0].id }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "neptune_memory" {
  count               = var.enable_neptune ? 1 : 0
  alarm_name          = "${local.name}-neptune-freeable-memory-low"
  namespace           = "AWS/Neptune"
  metric_name         = "FreeableMemory"
  statistic           = "Minimum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 536870912
  comparison_operator = "LessThanThreshold"
  dimensions          = { DBInstanceIdentifier = aws_neptune_cluster_instance.main[0].id }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "emr_idle" {
  count               = local.emr_compute_enabled ? 1 : 0
  alarm_name          = "${local.name}-emr-idle"
  namespace           = "AWS/ElasticMapReduce"
  metric_name         = "IsIdle"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { JobFlowId = aws_emr_cluster.main[0].id }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_metric_alarm" "emr_unhealthy" {
  count               = local.emr_compute_enabled ? 1 : 0
  alarm_name          = "${local.name}-emr-unhealthy-nodes"
  namespace           = "AWS/ElasticMapReduce"
  metric_name         = "YARNUnhealthyNodes"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { JobFlowId = aws_emr_cluster.main[0].id }
  treat_missing_data  = "breaching"
  tags                = local.tags
}

resource "aws_cloudwatch_dashboard" "main" {
  dashboard_name = local.name
  dashboard_body = jsonencode({ widgets = concat(
    [
      { type = "metric", x = 0, y = 0, width = 12, height = 6, properties = { title = "ECS CPU utilization", metrics = [["AWS/ECS", "CPUUtilization", "ClusterName", aws_ecs_cluster.main.name]], period = 300, stat = "Average", region = var.region } },
      { type = "metric", x = 12, y = 0, width = 12, height = 6, properties = { title = "ECS memory utilization", metrics = [["AWS/ECS", "MemoryUtilization", "ClusterName", aws_ecs_cluster.main.name]], period = 300, stat = "Average", region = var.region } },
      { type = "metric", x = 0, y = 6, width = 12, height = 6, properties = { title = "Jobs oldest message age", metrics = [["AWS/SQS", "ApproximateAgeOfOldestMessage", "QueueName", aws_sqs_queue.jobs.name]], period = 300, stat = "Maximum", region = var.region } },
      { type = "metric", x = 12, y = 6, width = 12, height = 6, properties = { title = "Dead letter queue depth", metrics = [["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", aws_sqs_queue.dlq.name]], period = 300, stat = "Maximum", region = var.region } }
    ],
    [for i in range(length(keys(aws_dynamodb_table.records))) : { type = "metric", x = 0, y = 12 + i * 6, width = 12, height = 6, properties = { title = "${values(aws_dynamodb_table.records)[i].name} read/write throttle events", metrics = [["AWS/DynamoDB", "ReadThrottleEvents", "TableName", values(aws_dynamodb_table.records)[i].name], ["AWS/DynamoDB", "WriteThrottleEvents", "TableName", values(aws_dynamodb_table.records)[i].name]], period = 300, stat = "Sum", region = var.region } }],
    var.enable_neptune ? [
      { type = "metric", x = 12, y = 42, width = 12, height = 6, properties = { title = "Neptune CPU", metrics = [["AWS/Neptune", "CPUUtilization", "DBInstanceIdentifier", aws_neptune_cluster_instance.main[0].id]], period = 300, stat = "Average", region = var.region } },
      { type = "metric", x = 0, y = 48, width = 12, height = 6, properties = { title = "Neptune freeable memory", metrics = [["AWS/Neptune", "FreeableMemory", "DBInstanceIdentifier", aws_neptune_cluster_instance.main[0].id]], period = 300, stat = "Minimum", region = var.region } }
    ] : [],
    local.emr_compute_enabled ? [
      { type = "metric", x = 12, y = 54, width = 12, height = 6, properties = { title = "EMR idle", metrics = [["AWS/ElasticMapReduce", "IsIdle", "JobFlowId", aws_emr_cluster.main[0].id]], period = 300, stat = "Maximum", region = var.region } },
      { type = "metric", x = 0, y = 60, width = 12, height = 6, properties = { title = "EMR unhealthy YARN nodes", metrics = [["AWS/ElasticMapReduce", "YARNUnhealthyNodes", "JobFlowId", aws_emr_cluster.main[0].id]], period = 300, stat = "Maximum", region = var.region } }
    ] : []
  ) })
}
