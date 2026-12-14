variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "role_arn" { type = string }
variable "enabled" {
  type    = bool
  default = false
}
variable "subnet_ids" {
  type    = list(string)
  default = []
}

resource "aws_redshiftserverless_namespace" "banking" {
  count                = var.enabled ? 1 : 0
  namespace_name       = "${var.project_prefix}-${var.environment}-rs-ns"
  db_name              = "banking_dw"
  default_iam_role_arn = var.role_arn
  iam_roles            = [var.role_arn]
}

resource "aws_redshiftserverless_workgroup" "banking" {
  count          = var.enabled ? 1 : 0
  workgroup_name = "${var.project_prefix}-${var.environment}-rs-wg"
  namespace_name = aws_redshiftserverless_namespace.banking[0].namespace_name
  base_capacity  = 8
  subnet_ids     = length(var.subnet_ids) >= 2 ? var.subnet_ids : null
}

output "workgroup_endpoint" {
  value = length(aws_redshiftserverless_workgroup.banking) > 0 ? aws_redshiftserverless_workgroup.banking[0].endpoint[0].address : null
}
