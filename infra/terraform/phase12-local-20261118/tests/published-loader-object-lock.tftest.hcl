mock_provider "aws" {}

run "loader_graph_default_retention_is_off" {
  command = plan

  variables {
    account_id = "001531385091"
    git_sha    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
  }

  assert {
    condition     = var.enable_published_loader_graph_object_lock == false
    error_message = "Graph object-lock default retention must remain opt-in."
  }

  assert {
    condition     = length(aws_s3_bucket_object_lock_configuration.published_loader_graph) == 0
    error_message = "The default-off loader retention option must create no object-lock configuration."
  }
}

run "loader_graph_retention_is_single_bucket_seven_day_compliance" {
  command = plan

  variables {
    account_id                                = "001531385091"
    git_sha                                   = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    enable_published_loader_graph_object_lock = true
  }

  override_resource {
    target          = aws_s3_bucket.lake["graph"]
    override_during = plan
    values          = { id = "scholarchain-local-graph-001531385091" }
  }

  assert {
    condition     = length(aws_s3_bucket_object_lock_configuration.published_loader_graph) == 1
    error_message = "Opt-in must configure one graph bucket only."
  }

  assert {
    condition     = aws_s3_bucket_object_lock_configuration.published_loader_graph[0].bucket == aws_s3_bucket.lake["graph"].id
    error_message = "The opt-in retention rule must target only the existing graph source bucket."
  }

  assert {
    condition = (
      aws_s3_bucket_object_lock_configuration.published_loader_graph[0].rule[0].default_retention[0].mode == "COMPLIANCE" &&
      aws_s3_bucket_object_lock_configuration.published_loader_graph[0].rule[0].default_retention[0].days == 7
    )
    error_message = "New graph objects must receive the reviewed seven-day COMPLIANCE default retention."
  }
}
