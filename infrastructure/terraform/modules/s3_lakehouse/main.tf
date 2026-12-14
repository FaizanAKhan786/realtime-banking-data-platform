variable "project_prefix" { type = string }
variable "environment" { type = string }

resource "aws_s3_bucket" "delta_lakehouse" {
  bucket = "${var.project_prefix}-${var.environment}-delta-lakehouse"
}

resource "aws_s3_bucket_public_access_block" "block_public" {
  bucket                  = aws_s3_bucket.delta_lakehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "delta_versioning" {
  bucket = aws_s3_bucket.delta_lakehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "encryption" {
  bucket = aws_s3_bucket.delta_lakehouse.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lakehouse_tiers" {
  bucket = aws_s3_bucket.delta_lakehouse.id
  rule {
    id     = "raw-and-quarantine-tiering"
    status = "Enabled"
    filter { prefix = "raw/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER"
    }
  }
  rule {
    id     = "archive-expiration"
    status = "Enabled"
    filter { prefix = "archive/" }
    expiration {
      days = 365
    }
  }
}

output "bucket_name" {
  value = aws_s3_bucket.delta_lakehouse.bucket
}

output "bucket_arn" {
  value = aws_s3_bucket.delta_lakehouse.arn
}
