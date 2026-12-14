variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "monthly_budget_limit_usd" {
  type    = string
  default = "50"
}
variable "enable_budget_alert" {
  type    = bool
  default = false
}

resource "aws_cloudwatch_log_group" "platform" {
  name              = "/aws/${var.project_prefix}/${var.environment}/platform"
  retention_in_days = 14
}

resource "aws_cloudwatch_metric_alarm" "glue_failures" {
  alarm_name          = "${var.project_prefix}-${var.environment}-glue-failure-alarm"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "GlueJobFailuresTotal"
  namespace           = "BankingPlatform/Glue"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  treat_missing_data  = "notBreaching"
}

resource "aws_budgets_budget" "monthly_ceiling" {
  count        = var.enable_budget_alert ? 1 : 0
  name         = "${var.project_prefix}-${var.environment}-monthly-ceiling"
  budget_type  = "COST"
  limit_amount = var.monthly_budget_limit_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
}

output "log_group_name" {
  value = aws_cloudwatch_log_group.platform.name
}
