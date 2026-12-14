variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "bucket_name" { type = string }
variable "role_arn" { type = string }
variable "enabled" {
  type    = bool
  default = false
}

resource "aws_sqs_queue" "dlq" {
  count                     = var.enabled ? 1 : 0
  name                      = "${var.project_prefix}-${var.environment}-ingest-dlq"
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "ingest" {
  count = var.enabled ? 1 : 0
  name  = "${var.project_prefix}-${var.environment}-ingest-queue"
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq[0].arn
    maxReceiveCount     = 3
  })
}

resource "aws_sns_topic" "ops_alerts" {
  count = var.enabled ? 1 : 0
  name  = "${var.project_prefix}-${var.environment}-ops-alerts"
}

resource "aws_cloudwatch_event_rule" "raw_s3_arrival" {
  count       = var.enabled ? 1 : 0
  name        = "${var.project_prefix}-${var.environment}-raw-s3-arrival"
  description = "Triggers SQS/Lambda ONLY for raw/ and bronze/ arrivals (MWAA owns gold/ schedules)"
  event_pattern = jsonencode({
    source      = ["aws.s3"]
    detail-type = ["Object Created"]
    detail = {
      bucket = { name = [var.bucket_name] }
      object = { key = [{ prefix = "raw/" }, { prefix = "bronze/" }] }
    }
  })
}

resource "aws_sfn_state_machine" "ingest_orchestrator" {
  count      = var.enabled ? 1 : 0
  name       = "${var.project_prefix}-${var.environment}-ingest-sfn"
  role_arn   = var.role_arn
  definition = file("${path.root}/../../aws/event_driven/state_machine.asl.json")
}

output "ingest_queue_url" {
  value = length(aws_sqs_queue.ingest) > 0 ? aws_sqs_queue.ingest[0].id : null
}

output "ops_topic_arn" {
  value = length(aws_sns_topic.ops_alerts) > 0 ? aws_sns_topic.ops_alerts[0].arn : null
}
