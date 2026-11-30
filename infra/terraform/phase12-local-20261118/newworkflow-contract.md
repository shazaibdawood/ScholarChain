# Workflow, queues, and observability contract

## Scope and readiness

This file documents `workflow.tf` in the Phase 12 local Terraform root. The
Step Functions state machine and encrypted FIFO queues describe a future,
bounded dispatch boundary. The accepted application has no production worker
executable or durable workflow/idempotency adapter. The first state therefore
sets `$.infraGate.productionReady` to the literal `false`; input cannot replace
that value because `ResultPath` overwrites the infrastructure-owned field.
The Choice state has a syntactically valid dispatch branch, but every current
execution reaches `Blocked`. Removing or changing the gate requires reviewed
worker and durable-adapter implementation evidence.

If enabled after that gate, dispatch sends the complete input as JSON to the
FIFO jobs queue. The queue accepts a message for processing; it does not prove
pipeline completion. The workflow's successful terminal state is named and
documented `DispatchAccepted` for that reason. No EventBridge rule is defined.

## Queue and retry contract

| Resource | Contract |
|---|---|
| Jobs queue | FIFO, `.fifo` name, managed SQS encryption, 4 day retention, 180 second visibility, maximum receive count 3 |
| Dead-letter queue | FIFO, `.fifo` name, managed SQS encryption, 14 day retention; redrive allow policy names only the jobs queue ARN |
| Dispatch | Standard Step Functions state machine, SQS `sendMessage` integration, 20 second task timeout, 300 second execution timeout |
| Retry | Transient SQS exception or task timeout only; two retries, 2 second initial delay, backoff 2; repeated FIFO deduplication ID is the input `businessId` |
| Failure | Catch records only `$.dispatchFailure`; terminal failure text directs reconciliation by durable business ID and does not copy message/input payload into the failure cause |

SQS FIFO's deduplication window is five minutes. Reusing a deduplication ID
within that interval reduces duplicate queue insertion; it is not end-to-end
idempotency and does not cover longer retries, worker effects, or uncertain
completion. A timeout can occur after SQS accepted the message. Safe
reconciliation therefore requires a durable business-ID record and an
idempotent worker adapter, neither of which is currently implemented. Do not
interpret `DispatchAccepted` as completed work or automatically replay an
uncertain execution without that reconciliation interface.

## IAM action/resource matrix

| Principal | Action | Resource | Reason and boundary |
|---|---|---|---|
| Step Functions workflow role (`aws_iam_role.task["workflow"]`) | `sqs:SendMessage` | Exact jobs FIFO queue ARN | Needed by the optimized SQS integration; no receive, delete, queue administration, or DLQ send permission |
| Step Functions workflow role | `logs:CreateLogDelivery`, `logs:GetLogDelivery`, `logs:UpdateLogDelivery`, `logs:DeleteLogDelivery`, `logs:ListLogDeliveries`, `logs:PutResourcePolicy`, `logs:DescribeResourcePolicies`, `logs:DescribeLogGroups` | `*`, constrained by `aws:RequestedRegion == var.region` | Step Functions CloudWatch Logs delivery API permissions do not support a useful resource ARN for these operations. This is the unavoidable wildcard; no other principal receives it here. Confirm service/API action compatibility during the separately authorized IAM review. |
| Step Functions service | `sts:AssumeRole` | Workflow role trust in `runtime.tf` | Existing runtime owner trust policy names `states.amazonaws.com`; this file adds only the role inline policy. |

The state machine log destination is the existing workflow log group ARN with
the required `:*` log-stream suffix. Execution data is excluded and level is
`ERROR`. Existing runtime log groups retain their configured bounded retention
and KMS encryption. This document makes no claim that application logs are
free of sensitive fields; owner-reviewed redaction remains required before
production traffic.

## Emitted metrics and gaps

The dashboard and alarms use AWS service metrics, not invented application
telemetry:

| Source | Metrics configured | State |
|---|---|---|
| ECS cluster | `CPUUtilization`, `MemoryUtilization` | Cluster dimension; service-level attribution is not represented by these widgets. |
| SQS jobs | `ApproximateAgeOfOldestMessage` | Oldest-message age dashboard and bounded alarm. |
| SQS DLQ | `ApproximateNumberOfMessagesVisible` | DLQ depth dashboard and alarm. |
| Each of five DynamoDB tables | `ReadThrottleEvents`, `WriteThrottleEvents` | Table-name dimension; two alarms per table and dashboard widgets. |
| Neptune, only when `enable_neptune` | `CPUUtilization`, `FreeableMemory` | Instance identifier; no index-zero dereference is evaluated when disabled. |
| EMR, only when `enable_emr` | `IsIdle`, `YARNUnhealthyNodes` | Job-flow identifier; no index-zero dereference is evaluated when disabled. |

Alarms use 300 second periods, one or two evaluation periods, bounded
thresholds, and `notBreaching` for missing data. Missing metrics therefore do
not establish healthy application behavior. Notifications are not configured
or verified.

There are no verified emitted application metrics for API request/error rates,
LLM/provider calls, vector-client operations, ranking/synthesis/verification,
worker progress, or end-to-end workflow completion. These are instrumentation
and deployment-readiness gaps. The state machine and queue metrics cannot
substitute for them. No billing or budget resource is defined or changed.

## Validation boundary

The selected AWS provider schema fixture confirms support for the state
machine's `logging_configuration` fields `log_destination`,
`include_execution_data`, and `level`. The only Terraform command run for this
bounded task was `terraform fmt
infra/terraform/phase12-local-20261118/workflow.tf`; it changed only the
authorized `workflow.tf`. Initialization, validation, tests, a plan, IAM
Access Analyzer, AWS commands, and authenticated operations were not run; all
remain for the parent harness or a separately authorized gate.
