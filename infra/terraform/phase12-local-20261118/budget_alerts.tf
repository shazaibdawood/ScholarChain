variable "enable_monthly_budget_monitor" {
  description = "Opt in to a monthly actual-cost email monitor; default off."
  type        = bool
  default     = false
}

variable "budget_alert_email" {
  description = "Recipient for actual-cost notifications when the monitor is enabled."
  type        = string
  default     = ""
  sensitive   = true
  nullable    = false
}

resource "aws_budgets_budget" "monthly_gross_monitor" {
  count        = var.enable_monthly_budget_monitor ? 1 : 0
  name         = "scholarchain-phase12-monthly-gross-monitor"
  budget_type  = "COST"
  time_unit    = "MONTHLY"
  limit_amount = "20"
  limit_unit   = "USD"

  cost_types {
    include_credit = false
    include_refund = false
    include_tax    = true
  }

  dynamic "notification" {
    for_each = [10, 15, 20]
    content {
      comparison_operator        = "GREATER_THAN"
      notification_type          = "ACTUAL"
      threshold                  = notification.value
      threshold_type             = "ABSOLUTE_VALUE"
      subscriber_email_addresses = [trimspace(var.budget_alert_email)]
    }
  }

  lifecycle {
    precondition {
      condition     = !var.enable_monthly_budget_monitor || can(regex("^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$", trimspace(var.budget_alert_email)))
      error_message = "An enabled monthly budget monitor requires one syntactically valid notification email."
    }
  }
}
