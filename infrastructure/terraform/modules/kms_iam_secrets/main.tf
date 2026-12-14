variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "lakehouse_bucket_arn" { type = string }
variable "enable_kms" {
  type    = bool
  default = false
}

resource "aws_kms_key" "lakehouse" {
  count                   = var.enable_kms ? 1 : 0
  description             = "CMK for Banking Lakehouse S3, MSK, Glue, and Redshift"
  deletion_window_in_days = 7
  enable_key_rotation     = true
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com", "emr-serverless.amazonaws.com", "redshift.amazonaws.com", "lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "data_platform_execution" {
  name               = "${var.project_prefix}-${var.environment}-dp-exec-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

resource "aws_iam_role_policy" "s3_least_privilege" {
  name = "${var.project_prefix}-${var.environment}-s3-scoped"
  role = aws_iam_role.data_platform_execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [var.lakehouse_bucket_arn, "${var.lakehouse_bucket_arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents", "cloudwatch:PutMetricData"]
        Resource = "*"
      }
    ]
  })
}

resource "aws_secretsmanager_secret" "oltp_rds" {
  count                   = var.enable_kms ? 1 : 0
  name                    = "${var.project_prefix}/${var.environment}/oltp-postgres-cdc"
  recovery_window_in_days = 0
}

output "execution_role_arn" {
  value = aws_iam_role.data_platform_execution.arn
}

output "kms_key_arn" {
  value = var.enable_kms ? aws_kms_key.lakehouse[0].arn : null
}
