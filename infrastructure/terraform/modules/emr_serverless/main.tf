variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "enabled" {
  type    = bool
  default = false
}

resource "aws_emrserverless_application" "spark_streaming" {
  count         = var.enabled ? 1 : 0
  name          = "${var.project_prefix}-${var.environment}-emr-spark"
  release_label = "emr-7.2.0"
  type          = "SPARK"

  maximum_capacity {
    cpu    = "16 vCPU"
    memory = "64 GB"
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }
}

output "emr_application_id" {
  value = length(aws_emrserverless_application.spark_streaming) > 0 ? aws_emrserverless_application.spark_streaming[0].id : null
}
