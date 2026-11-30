# Exactly one import is enabled only for the qualified course campaign inputs.
# Terraform records it in state only when a future saved plan is explicitly applied.
variable "evidence_bundle_recovery_import" {
  type        = bool
  default     = false
  description = "Opt in to the exact, campaign-bound EvidenceBundle recovery import."
  validation {
    condition = !var.evidence_bundle_recovery_import || (
      var.account_id == "001531385091" &&
      var.region == "us-east-2" &&
      var.project == "scholarchain" &&
      var.environment == "course" &&
      var.git_sha == "8780c115d5ac27563ab692809d8c61dc77ed337c"
    )
    error_message = "EvidenceBundle recovery import is allowed only for the approved ScholarChain course campaign inputs."
  }
}

import {
  for_each = var.evidence_bundle_recovery_import ? {
    EvidenceBundle = "scholarchain-course-EvidenceBundle"
  } : {}

  to = aws_dynamodb_table.records[each.key]
  id = each.value
}
