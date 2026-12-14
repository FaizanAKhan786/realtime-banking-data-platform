variable "aws_region" {
  description = "Target AWS region (e.g. me-central-1 UAE or eu-west-1)"
  type        = string
  default     = "me-central-1"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}

variable "project_prefix" {
  description = "Resource naming prefix"
  type        = string
  default     = "finstream-banking"
}

# Cost-safety feature flags: paid workloads remain DISABLED by default
variable "enable_networking" {
  type    = bool
  default = false
}
variable "enable_kms" {
  type    = bool
  default = false
}
variable "enable_rds_instance" {
  type    = bool
  default = false
}
variable "enable_msk" {
  type    = bool
  default = false
}
variable "enable_emr_serverless" {
  type    = bool
  default = false
}
variable "enable_glue" {
  type    = bool
  default = false
}
variable "enable_redshift" {
  type    = bool
  default = false
}
variable "enable_event_driven" {
  type    = bool
  default = false
}
variable "enable_lake_formation" {
  type    = bool
  default = false
}
variable "enable_mwaa" {
  type    = bool
  default = false
}
variable "enable_elasticache" {
  type    = bool
  default = false
}
variable "enable_budget_alert" {
  type    = bool
  default = false
}
variable "monthly_budget_limit_usd" {
  type    = string
  default = "50"
}
