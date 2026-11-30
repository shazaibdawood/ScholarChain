mock_provider "aws" {}

run "emr_ceiling_defaults_to_three" {
  command = plan

  variables {
    account_id = "001531385091"
    git_sha    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    enable_emr = false
  }

  assert {
    condition     = var.emr_max_capacity_units == 3
    error_message = "The default managed-scaling ceiling must stay at three units."
  }
}

run "emr_ceiling_rejects_four" {
  command = plan

  variables {
    account_id             = "001531385091"
    git_sha                = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    enable_emr             = false
    emr_max_capacity_units = 4
  }

  expect_failures = [var.emr_max_capacity_units]
}
