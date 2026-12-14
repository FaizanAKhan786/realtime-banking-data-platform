variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "bucket_name" { type = string }
variable "role_arn" { type = string }
variable "enabled" {
  type    = bool
  default = false
}

resource "aws_glue_catalog_database" "banking_lakehouse" {
  count = var.enabled ? 1 : 0
  name  = replace("${var.project_prefix}_${var.environment}_banking_lakehouse", "-", "_")
}

resource "aws_glue_crawler" "silver_gold" {
  count         = var.enabled ? 1 : 0
  name          = "${var.project_prefix}-${var.environment}-lakehouse-crawler"
  role          = var.role_arn
  database_name = aws_glue_catalog_database.banking_lakehouse[0].name

  s3_target {
    path = "s3://${var.bucket_name}/silver/"
  }
  s3_target {
    path = "s3://${var.bucket_name}/gold/"
  }
}

resource "aws_glue_job" "transaction_cleansing" {
  count             = var.enabled ? 1 : 0
  name              = "${var.project_prefix}-${var.environment}-tx-cleansing"
  role_arn          = var.role_arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 2

  command {
    script_location = "s3://${var.bucket_name}/scripts/glue/transaction_cleansing.py"
    python_version  = "3"
  }

  default_arguments = {
    "--enable-job-bookmark"              = "enable"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--datalake-formats"                 = "delta"
  }
}

output "glue_database_name" {
  value = length(aws_glue_catalog_database.banking_lakehouse) > 0 ? aws_glue_catalog_database.banking_lakehouse[0].name : null
}
