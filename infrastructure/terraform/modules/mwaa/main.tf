variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "bucket_arn" { type = string }
variable "role_arn" { type = string }
variable "enabled" {
  type    = bool
  default = false
}
variable "subnet_ids" {
  type    = list(string)
  default = []
}
variable "security_group_ids" {
  type    = list(string)
  default = []
}

resource "aws_mwaa_environment" "banking_airflow" {
  count                  = var.enabled && length(var.subnet_ids) >= 2 ? 1 : 0
  name                   = "${var.project_prefix}-${var.environment}-mwaa"
  airflow_version        = "2.10.3"
  environment_class      = "mw1.small"
  execution_role_arn     = var.role_arn
  source_bucket_arn      = var.bucket_arn
  dag_s3_path            = "airflow/dags/"
  requirements_s3_path   = "aws/mwaa/requirements.txt"
  startup_script_s3_path = "aws/mwaa/startup.sh"

  network_configuration {
    security_group_ids = var.security_group_ids
    subnet_ids         = var.subnet_ids
  }
}
