variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "role_arn" { type = string }
variable "bucket_arn" { type = string }
variable "enabled" {
  type    = bool
  default = false
}

resource "aws_lakeformation_resource" "lakehouse_s3" {
  count    = var.enabled ? 1 : 0
  arn      = var.bucket_arn
  role_arn = var.role_arn
}

resource "aws_lakeformation_data_lake_settings" "default" {
  count  = var.enabled ? 1 : 0
  admins = [var.role_arn]
}
