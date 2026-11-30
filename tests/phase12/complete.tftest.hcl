variables {
  account_id  = "001531385091"
  git_sha     = "d68194b694961cc2d278c928c822d9d0236a789d"
  environment = "persistent"
}

mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
}
override_resource {
  target          = aws_s3_bucket.lake["graph"]
  override_during = plan
  values          = { arn = "arn:aws:s3:::synthetic-graph", id = "synthetic-graph" }
}
override_resource {
  target          = aws_s3_bucket.lake["semantic-context"]
  override_during = plan
  values          = { arn = "arn:aws:s3:::synthetic-semantic-context", id = "synthetic-semantic-context" }
}
override_resource {
  target          = aws_s3vectors_vector_bucket.semantic
  override_during = plan
  values          = { vector_bucket_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/synthetic-vectors", vector_bucket_name = "synthetic-vectors" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["researcher-profile-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/synthetic-vectors/index/researcher-profile-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["collaboration-community-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/synthetic-vectors/index/collaboration-community-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["paper-abstract-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/synthetic-vectors/index/paper-abstract-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["collaboration-path-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/synthetic-vectors/index/collaboration-path-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["topic-institution-summary-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/synthetic-vectors/index/topic-institution-summary-v1" }
}
override_resource {
  target          = aws_iam_role.vector_ingestion_writer
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-vector-writer", id = "synthetic-vector-writer" }
}
override_resource {
  target          = aws_vpc_endpoint.s3
  override_during = plan
  values          = { prefix_list_id = "pl-synthetic-s3" }
}
override_resource {
  target          = aws_vpc_endpoint.dynamodb
  override_during = plan
  values          = { prefix_list_id = "pl-synthetic-dynamodb" }
}

override_resource {
  target          = aws_iam_role.execution
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/scholarchain-persistent-ecs-execution", id = "scholarchain-persistent-ecs-execution" }
}
override_resource {
  target          = aws_iam_role.task["graph"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-graph", id = "synthetic-graph" }
}
override_resource {
  target          = aws_iam_role.task["vector"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-vector", id = "synthetic-vector" }
}
override_resource {
  target          = aws_iam_role.task["query"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-query", id = "synthetic-query" }
}
override_resource {
  target          = aws_iam_role.task["ranking"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-ranking", id = "synthetic-ranking" }
}
override_resource {
  target          = aws_iam_role.task["synthesis"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-synthesis", id = "synthetic-synthesis" }
}
override_resource {
  target          = aws_iam_role.task["verification"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-verification", id = "synthetic-verification" }
}
override_resource {
  target          = aws_iam_role.task["worker"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-worker", id = "synthetic-worker" }
}
override_resource {
  target          = aws_iam_role.task["workflow"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-workflow", id = "synthetic-workflow" }
}
override_resource {
  target          = aws_iam_role.neptune_s3_loader
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-loader", id = "synthetic-loader" }
}
override_resource {
  target          = aws_iam_role.neptune_loader_caller
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-loader-caller", id = "synthetic-loader-caller" }
}
override_resource {
  target          = aws_kms_key.data
  override_during = plan
  values          = { arn = "arn:aws:kms:us-east-2:001531385091:key/11111111-2222-3333-4444-555555555555", key_id = "11111111-2222-3333-4444-555555555555" }
}
override_resource {
  target          = aws_sqs_queue.jobs
  override_during = plan
  values          = { arn = "arn:aws:sqs:us-east-2:001531385091:scholarchain-local-jobs.fifo", url = "https://sqs.us-east-2.amazonaws.com/001531385091/scholarchain-local-jobs.fifo" }
}
override_resource {
  target          = aws_sqs_queue.dlq
  override_during = plan
  values          = { arn = "arn:aws:sqs:us-east-2:001531385091:scholarchain-local-jobs-dlq.fifo", url = "https://sqs.us-east-2.amazonaws.com/001531385091/scholarchain-local-jobs-dlq.fifo" }
}
override_resource {
  target          = aws_ecr_repository.app["graph"]
  override_during = plan
  values          = { arn = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local-graph", repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-graph" }
}
override_resource {
  target          = aws_ecr_repository.app["vector"]
  override_during = plan
  values          = { arn = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local-vector", repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-vector" }
}
override_resource {
  target          = aws_ecr_repository.app["query"]
  override_during = plan
  values          = { arn = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local-query", repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-query" }
}
override_resource {
  target          = aws_ecr_repository.app["ranking"]
  override_during = plan
  values          = { arn = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local-ranking", repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-ranking" }
}
override_resource {
  target          = aws_ecr_repository.app["synthesis"]
  override_during = plan
  values          = { arn = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local-synthesis", repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-synthesis" }
}
override_resource {
  target          = aws_ecr_repository.app["verification"]
  override_during = plan
  values          = { arn = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local-verification", repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-verification" }
}
override_resource {
  target          = aws_ecr_repository.app["worker"]
  override_during = plan
  values          = { arn = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local-worker", repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-worker" }
}

run "safe_default_capacity_off" {
  command = plan
  assert {
    condition     = length(aws_subnet.public) == 2 && length(aws_subnet.app) == 2 && length(aws_subnet.data) == 2 && alltrue([for s in aws_subnet.app : s.map_public_ip_on_launch == false])
    error_message = "Two AZs must have private app and data subnets."
  }
  assert {
    condition     = length(aws_neptune_cluster.main) == 0 && length(aws_emr_cluster.main) == 0 && length(aws_route.nat) == 0 && alltrue([for s in aws_subnet.data : s.map_public_ip_on_launch == false])
    error_message = "Safe defaults keep persistent compute and NAT disabled."
  }
  assert {
    condition     = length(aws_s3vectors_index.semantic) == 5 && toset([for i in aws_s3vectors_index.semantic : i.index_name]) == toset(["researcher-profile-v1", "collaboration-community-v1", "paper-abstract-v1", "collaboration-path-v1", "topic-institution-summary-v1"]) && alltrue([for i in aws_s3vectors_index.semantic : i.dimension == 384 && i.distance_metric == "cosine" && i.tags.ModelVersion == "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"])
    error_message = "All accepted vector indexes, dimensions, metric and model binding are required."
  }
  assert {
    condition     = toset([for t in aws_dynamodb_table.records : t.name]) == toset(["scholarchain-persistent-RunLedger", "scholarchain-persistent-EntityLinkCache", "scholarchain-persistent-QuerySession", "scholarchain-persistent-EvidenceBundle", "scholarchain-persistent-ArtifactRegistry"]) && aws_dynamodb_table.records["RunLedger"].hash_key == "run_id" && aws_dynamodb_table.records["RunLedger"].range_key == "record_type#record_id" && aws_dynamodb_table.records["EntityLinkCache"].hash_key == "source_id" && aws_dynamodb_table.records["EntityLinkCache"].range_key == "policy_version#target_id" && aws_dynamodb_table.records["QuerySession"].hash_key == "session_id" && aws_dynamodb_table.records["QuerySession"].range_key == "event_time#event_id" && aws_dynamodb_table.records["EvidenceBundle"].hash_key == "bundle_id" && aws_dynamodb_table.records["EvidenceBundle"].range_key == "version#evidence_id" && aws_dynamodb_table.records["ArtifactRegistry"].hash_key == "artifact_id" && aws_dynamodb_table.records["ArtifactRegistry"].range_key == "version#run_id"
    error_message = "Accepted DynamoDB table key schemas must remain exact."
  }
  assert {
    condition     = alltrue([for t in aws_dynamodb_table.records : t.billing_mode == "PAY_PER_REQUEST" && t.point_in_time_recovery[0].enabled && t.deletion_protection_enabled]) && length([for t in aws_dynamodb_table.records : t if t.name == "scholarchain-persistent-QuerySession"]) == 1 && alltrue([for t in aws_dynamodb_table.records : length(t.ttl) == 1 if t.name == "scholarchain-persistent-QuerySession"]) && alltrue(flatten([for t in aws_dynamodb_table.records : [for ttl in t.ttl : ttl.enabled && ttl.attribute_name == "expires_at"] if t.name == "scholarchain-persistent-QuerySession"])) && alltrue([for t in aws_dynamodb_table.records : length(t.ttl) == 0 if t.name != "scholarchain-persistent-QuerySession"])
    error_message = "Local tables use bounded on-demand capacity and the documented TTL policy."
  }
  assert {
    condition     = aws_sqs_queue.jobs.fifo_queue && aws_sqs_queue.dlq.fifo_queue && aws_sqs_queue.jobs.redrive_policy != null
    error_message = "The work queue and DLQ require FIFO redrive semantics."
  }
  assert {
    condition     = length(aws_ecs_task_definition.service) == 7 && alltrue([for s in aws_ecs_service.service : s.desired_count == 0]) && aws_iam_role.execution.arn != aws_iam_role.task["graph"].arn && aws_iam_role.task["graph"].arn != aws_iam_role.task["vector"].arn
    error_message = "Seven independently permissioned service tasks remain disabled at zero desired count."
  }
}

run "enabled_representative_persistent_topology" {
  command = plan
  variables {
    environment                       = "persistent"
    enable_nat                        = true
    enable_interface_endpoints        = true
    enable_neptune                    = true
    enable_emr                        = true
    deployment_principal_arn          = "arn:aws:iam::001531385091:role/synthetic-deployer"
    emr_subnet_az                     = "us-east-2a"
    emr_bootstrap_uri                 = "s3://synthetic-published/bootstrap.sh"
    emr_bootstrap_sha256              = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    emr_bootstrap_publication_receipt = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    emr_runtime_manifest_sha256       = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
    emr_runtime_manifest_uri          = "s3://synthetic-published/runtime-manifest.json"
    emr_bundle_uri                    = "s3://synthetic-published/bundle.jar"
    emr_config_uri                    = "s3://synthetic-published/config.json"
    emr_tls_certificate_s3_uri        = "s3://synthetic-published/tls.pem"
    emr_event_log_uri                 = "hdfs:///tmp/scholarchain/events"
    emr_yarn_archive_uri              = "hdfs:///tmp/scholarchain/yarn.zip"
  }
  override_resource {
    target          = aws_neptune_cluster.main[0]
    override_during = plan
    values          = { arn = "arn:aws:rds:us-east-2:001531385091:cluster:synthetic-graph", cluster_resource_id = "synthetic-neptune-resource" }
  }
  override_resource {
    target          = aws_ecs_cluster.main
    override_during = plan
    values          = { arn = "arn:aws:ecs:us-east-2:001531385091:cluster/scholarchain-persistent" }
  }
  override_resource {
    target          = aws_ecs_service.service["query"]
    override_during = plan
    values          = { id = "arn:aws:ecs:us-east-2:001531385091:service/scholarchain-persistent/query" }
  }
  override_resource {
    target          = aws_ecs_service.service["graph"]
    override_during = plan
    values          = { id = "arn:aws:ecs:us-east-2:001531385091:service/scholarchain-persistent/graph" }
  }
  override_resource {
    target          = aws_ecs_service.service["vector"]
    override_during = plan
    values          = { id = "arn:aws:ecs:us-east-2:001531385091:service/scholarchain-persistent/vector" }
  }
  override_resource {
    target          = aws_ecs_service.service["ranking"]
    override_during = plan
    values          = { id = "arn:aws:ecs:us-east-2:001531385091:service/scholarchain-persistent/ranking" }
  }
  override_resource {
    target          = aws_ecs_service.service["synthesis"]
    override_during = plan
    values          = { id = "arn:aws:ecs:us-east-2:001531385091:service/scholarchain-persistent/synthesis" }
  }
  override_resource {
    target          = aws_ecs_service.service["verification"]
    override_during = plan
    values          = { id = "arn:aws:ecs:us-east-2:001531385091:service/scholarchain-persistent/verification" }
  }
  override_resource {
    target          = aws_ecs_service.service["worker"]
    override_during = plan
    values          = { id = "arn:aws:ecs:us-east-2:001531385091:service/scholarchain-persistent/worker" }
  }
  override_resource {
    target          = aws_iam_role.deployment[0]
    override_during = plan
    values          = { arn = "arn:aws:iam::001531385091:role/scholarchain-persistent-deployment", id = "scholarchain-persistent-deployment" }
  }
  assert {
    condition     = length(aws_route.nat) == 2 && length(aws_neptune_cluster.main) == 1 && length(aws_neptune_cluster_instance.main) == 1 && length(aws_emr_cluster.main) == 1 && toset([for e in aws_vpc_endpoint.interface : e.service_name]) == toset(["com.amazonaws.us-east-2.ecr.api", "com.amazonaws.us-east-2.ecr.dkr", "com.amazonaws.us-east-2.logs", "com.amazonaws.us-east-2.secretsmanager", "com.amazonaws.us-east-2.sqs", "com.amazonaws.us-east-2.s3vectors", "com.amazonaws.us-east-2.sts"]) && aws_vpc_security_group_egress_rule.tasks_s3_gateway.prefix_list_id == "pl-synthetic-s3" && aws_vpc_security_group_egress_rule.tasks_dynamodb_gateway.prefix_list_id == "pl-synthetic-dynamodb"
    error_message = "Enabled plan includes representative private networking, Neptune, EMR and interface endpoints."
  }
  assert {
    condition     = length(jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement) == 3 && alltrue([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement.Effect == "Allow" && !contains(keys(statement.Condition.StringEquals), "aws:SourceAccount") && statement.Condition.StringEquals["aws:PrincipalAccount"] == var.account_id && statement.Condition.StringEquals["aws:PrincipalArn"] == statement.Principal.AWS]) && one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "VectorRuntimeIndexOperations"]).Action == ["s3vectors:QueryVectors", "s3vectors:GetVectors"] && toset(one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "VectorRuntimeIndexOperations"]).Resource) == toset([for index in aws_s3vectors_index.semantic : index.index_arn]) && one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "VectorRuntimeIndexOperations"]).Principal.AWS == aws_iam_role.task["vector"].arn && one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "VectorIngestionIndexOperations"]).Action == ["s3vectors:PutVectors", "s3vectors:GetVectors"] && toset(one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "VectorIngestionIndexOperations"]).Resource) == toset([for index in aws_s3vectors_index.semantic : index.index_arn]) && one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "VectorIngestionIndexOperations"]).Principal.AWS == aws_iam_role.vector_ingestion_writer.arn && one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "DescribeVectorBucketAndIndexes"]).Action == ["s3vectors:GetIndex", "s3vectors:GetVectorBucket"] && toset(one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "DescribeVectorBucketAndIndexes"]).Resource) == toset(concat([aws_s3vectors_vector_bucket.semantic.vector_bucket_arn], [for index in aws_s3vectors_index.semantic : index.index_arn])) && toset(one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "DescribeVectorBucketAndIndexes"]).Principal.AWS) == toset([aws_iam_role.task["vector"].arn, aws_iam_role.vector_ingestion_writer.arn]) && toset(one([for statement in jsondecode(aws_vpc_endpoint.interface["s3vectors"].policy).Statement : statement if statement.Sid == "DescribeVectorBucketAndIndexes"]).Condition.StringEquals["aws:PrincipalArn"]) == toset([aws_iam_role.task["vector"].arn, aws_iam_role.vector_ingestion_writer.arn])
    error_message = "S3 Vectors endpoint policy must scope the three statements to the exact roles, actions, resources and PrincipalAccount."
  }
  assert {
    condition     = length([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:ListTasks"]]) == 1 && one([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:ListTasks"]]).Resource == "*" && one([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:ListTasks"]]).Condition.ArnEquals["ecs:cluster"] == aws_ecs_cluster.main.arn && one([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:ListTasks"]]).Condition.StringEquals["aws:RequestedRegion"] == var.region && length([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:DescribeTasks"]]) == 1 && toset(one([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:DescribeTasks"]]).Resource) == toset(["arn:aws:ecs:${var.region}:${var.account_id}:task/${aws_ecs_cluster.main.name}/*"]) && one([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:DescribeTasks"]]).Condition.ArnEquals["ecs:cluster"] == aws_ecs_cluster.main.arn && length([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:DescribeTaskDefinition"]]) == 1 && one([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:DescribeTaskDefinition"]]).Resource == "*" && one([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if s.Action == ["ecs:DescribeTaskDefinition"]]).Condition.StringEquals["aws:RequestedRegion"] == var.region && length([for s in jsondecode(aws_iam_role_policy.deployment[0].policy).Statement : s if anytrue([for a in s.Action : contains(["ecs:ListTasks", "ecs:DescribeTasks", "ecs:DescribeTaskDefinition"], a)])]) == 3
    error_message = "Deployment verification reads require exact task scope or region and cluster conditions."
  }
  assert {
    condition     = aws_neptune_cluster.main[0].storage_encrypted && aws_neptune_cluster.main[0].backup_retention_period >= 1 && aws_neptune_cluster.main[0].deletion_protection && aws_neptune_cluster_instance.main[0].publicly_accessible == false && aws_neptune_cluster.main[0].iam_database_authentication_enabled
    error_message = "Persistent Neptune must be private, encrypted, backed up and deletion protected."
  }
  assert {
    condition     = toset(aws_emr_cluster.main[0].applications) == toset(["Hadoop", "Spark"]) && length(aws_emr_cluster.main[0].bootstrap_action[0].args) == 6 && aws_emr_cluster.main[0].bootstrap_action[0].args[0] == "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" && strcontains(aws_emr_security_configuration.main[0].configuration, "EnableEbsEncryption") && strcontains(aws_emr_security_configuration.main[0].configuration, "EnableInTransitEncryption") && aws_emr_cluster.main[0].master_instance_fleet[0].target_on_demand_capacity == 1 && aws_emr_cluster.main[0].master_instance_fleet[0].target_spot_capacity == 0 && aws_emr_cluster.main[0].core_instance_fleet[0].target_on_demand_capacity == 1 && aws_emr_cluster.main[0].core_instance_fleet[0].target_spot_capacity == 0 && alltrue([for fleet in [aws_emr_cluster.main[0].master_instance_fleet[0], aws_emr_cluster.main[0].core_instance_fleet[0]] : length(fleet.instance_type_configs) == 1 && one(fleet.instance_type_configs).instance_type == "m5.xlarge" && one(fleet.instance_type_configs).weighted_capacity == 1])
    error_message = "EMR must bind runtime artifacts, Hadoop and Spark with encrypted EBS."
  }
}

run "seal_accepted_graph_source" {
  command = plan
  variables {
    enable_neptune               = true
    seal_graph_source_prefix     = true
    accepted_publication_receipt = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    sealed_graph_source_prefixes = ["graph/neptune-load/run_id=synthetic/content=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/"]
  }
  override_resource {
    target          = aws_neptune_cluster.main[0]
    override_during = plan
    values          = { arn = "arn:aws:rds:us-east-2:001531385091:cluster:synthetic-graph", cluster_resource_id = "synthetic-neptune-resource" }
  }
  override_resource {
    target          = aws_dynamodb_table.records["QuerySession"]
    override_during = plan
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-persistent-QuerySession", id = "scholarchain-persistent-QuerySession" }
  }
  override_resource {
    target          = aws_dynamodb_table.records["ArtifactRegistry"]
    override_during = plan
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-persistent-ArtifactRegistry", id = "scholarchain-persistent-ArtifactRegistry" }
  }
  assert {
    condition     = length([for s in jsondecode(aws_s3_bucket_policy.tls["graph"].policy).Statement : s if s.Sid == "DenyMutationOfAcceptedNeptuneSource" && s.Effect == "Deny" && s.Principal == "*" && toset(s.Action) == toset(["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"]) && toset(s.Resource) == toset(["arn:aws:s3:::synthetic-graph/graph/neptune-load/run_id=synthetic/content=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/*"]) && !contains(keys(s), "Condition") && !contains(keys(s), "NotPrincipal")]) == 1 && aws_s3_bucket.lake["graph"].object_lock_enabled && !contains(keys(aws_s3_bucket_lifecycle_configuration.intermediate), "graph") && strcontains(aws_iam_role_policy.neptune_s3_loader.policy, "graph/neptune-load/run_id=synthetic/content=") && strcontains(aws_iam_role_policy.neptune_loader_caller[0].policy, "s3:GetObjectRetention") && strcontains(aws_iam_role_policy.neptune_loader_caller[0].policy, "graph/neptune-load/run_id=synthetic/content=") && !strcontains(aws_iam_role_policy.vector_reader.policy, "s3:GetObjectVersion") && !strcontains(aws_iam_role_policy.vector_reader.policy, "kms:Decrypt") && !strcontains(aws_iam_role_policy.vector_reader.policy, "s3vectors:PutVectors") && !strcontains(aws_iam_role_policy.vector_reader.policy, "s3vectors:DeleteVectors") && !strcontains(aws_iam_role_policy.graph_reader[0].policy, "StartLoaderJob")
    error_message = "Accepted graph source prefix seal should plan with a receipt digest."
  }
}

run "persistent_environment_guards" {
  command = plan
  variables { environment = "persistent" }
  assert {
    condition     = alltrue([for t in aws_dynamodb_table.records : t.deletion_protection_enabled]) && alltrue([for b in aws_s3_bucket.lake : b.force_destroy == false])
    error_message = "Persistent data resources require deletion safeguards."
  }
}

run "reject_wrong_region" {
  command = plan
  variables { region = "us-east-1" }
  expect_failures = [var.region]
}
run "reject_invalid_az_set" {
  command = plan
  variables { azs = ["us-east-2a", "us-east-2a"] }
  expect_failures = [var.azs]
}
run "reject_emr_without_receipt" {
  command = plan
  variables { enable_emr = true }
  expect_failures = [aws_emr_cluster.main[0]]
}
run "reject_emr_without_interface_endpoints" {
  command = plan
  variables {
    environment                       = "persistent"
    enable_nat                        = true
    enable_interface_endpoints        = false
    enable_neptune                    = true
    enable_emr                        = true
    deployment_principal_arn          = "arn:aws:iam::001531385091:role/synthetic-deployer"
    emr_subnet_az                     = "us-east-2a"
    emr_bootstrap_uri                 = "s3://synthetic-published/bootstrap.sh"
    emr_bootstrap_sha256              = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    emr_bootstrap_publication_receipt = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    emr_runtime_manifest_sha256       = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
    emr_runtime_manifest_uri          = "s3://synthetic-published/runtime-manifest.json"
    emr_bundle_uri                    = "s3://synthetic-published/bundle.jar"
    emr_config_uri                    = "s3://synthetic-published/config.json"
    emr_tls_certificate_s3_uri        = "s3://synthetic-published/tls.pem"
    emr_event_log_uri                 = "hdfs:///tmp/scholarchain/events"
    emr_yarn_archive_uri              = "hdfs:///tmp/scholarchain/yarn.zip"
  }
  expect_failures = [aws_emr_cluster.main[0]]
}
run "reject_runtime_enable_until_approved" {
  command = plan
  variables {
    enable_runtime_services = true
    enable_neptune          = true
    runtime_image_digest    = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    approved_bedrock_model_arns_by_role = {
      synthesis = [
        "arn:aws:bedrock:us-east-2::foundation-model/synthetic-planner-v1",
        "arn:aws:bedrock:us-east-2::foundation-model/synthetic-synthesis-v1"
      ]
    }
    production_config_json_by_role = {
      for role in ["graph", "vector", "query", "ranking", "synthesis", "verification", "worker"] : role => replace(replace(replace(
        replace(
          replace(
            replace(
              replace(
                replace(
                  replace(
                    replace(
                      replace(jsonencode(jsondecode(file("test-fixtures/verification-base.json"))), "001234567890", "001531385091"),
                      "b34cbb37496a2c2d0d1b7b79296ef93c05267f95", "d68194b694961cc2d278c928c822d9d0236a789d"
                    ),
                    "\"role\":\"vector\"", "\"role\":\"${role}\""
                  ),
                  "\"principalId\":\"service:vector\"", "\"principalId\":\"service:${role}\""
                ),
                "internal:vector", "internal:${role}"
              ),
              "SCHOLARCHAIN_VECTOR_TOKEN", "SCHOLARCHAIN_${upper(role)}_TOKEN"
            ),
            "arn:aws:iam::001531385091:role/synthetic-vector", "arn:aws:iam::001531385091:role/synthetic-${role}"
          ),
          "scholarchain-local-reports-001234567890", "scholarchain-local-reports-001531385091"
        ),
        "scholarchain-local-semantic-001234567890", "scholarchain-local-semantic-001531385091"
      ), "\"queue\":null", "\"queue\":${jsonencode(role == "worker" ? { queueName = "scholarchain-local-jobs.fifo", queueUrl = "https://sqs.us-east-2.amazonaws.com/001531385091/scholarchain-local-jobs.fifo" } : null)}"), "\"stateMachineArn\":null", "\"stateMachineArn\":${jsonencode(role == "worker" ? "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow" : null)}")
    }
    secret_arns = {
      for item in flatten([
        for role in ["graph", "vector", "query", "ranking", "synthesis", "verification", "worker"] : [
          for name in [
            "SCHOLARCHAIN_${upper(role)}_TOKEN",
            "SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64",
            "SCHOLARCHAIN_TLS_SERVER_PASSWORD",
            "SCHOLARCHAIN_TLS_PEER_TRUST_B64",
            "SCHOLARCHAIN_TLS_PEER_PASSWORD"
            ] : {
            key = "${role}/${name}"
            arn = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-${role}-${lower(replace(name, "SCHOLARCHAIN_", ""))}"
          }
        ]
      ]) : item.key => item.arn
    }
  }
  override_resource {
    target          = aws_neptune_cluster.main[0]
    override_during = plan
    values          = { endpoint = "synthetic.invalid", cluster_resource_id = "synthetic-neptune-resource" }
  }
  override_resource {
    target          = aws_sfn_state_machine.bounded
    override_during = plan
    values          = { arn = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow" }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_disabling_persistent_deletion_protection" {
  command = plan
  variables {
    environment         = "persistent"
    deletion_protection = false
  }
  expect_failures = [aws_dynamodb_table.records]
}
run "reject_graph_seal_without_receipt" {
  command = plan
  variables { seal_graph_source_prefix = true }
  expect_failures = [aws_s3_bucket_policy.tls["graph"]]
}
run "reject_graph_seal_without_concrete_prefix" {
  command = plan
  variables {
    seal_graph_source_prefix     = true
    accepted_publication_receipt = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }
  expect_failures = [aws_s3_bucket_policy.tls["graph"]]
}
run "reject_invalid_sealed_prefixes" {
  command = plan
  variables { sealed_graph_source_prefixes = ["graph/neptune-load/run_id=*/content=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/"] }
  expect_failures = [var.sealed_graph_source_prefixes]
}
run "reject_traversal_sealed_prefixes" {
  command = plan
  variables { sealed_graph_source_prefixes = ["graph/neptune-load/run_id=../x/content=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/"] }
  expect_failures = [var.sealed_graph_source_prefixes]
}
