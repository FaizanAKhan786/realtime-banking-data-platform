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
