terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.70"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

resource "aws_s3_bucket" "delta_lakehouse" {
  bucket        = "${var.project_prefix}-delta-lakehouse-${var.environment}"
  force_destroy = false
  tags = {
    Project     = "realtime-banking-data-platform"
    Environment = var.environment
  }
}

resource "aws_s3_bucket_versioning" "delta_lakehouse" {
  bucket = aws_s3_bucket.delta_lakehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_db_parameter_group" "postgres_cdc" {
  name   = "${var.project_prefix}-pg16-cdc-${var.environment}"
  family = "postgres16"

  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "max_replication_slots"
    value        = "10"
    apply_method = "pending-reboot"
  }
}

resource "aws_elasticache_cluster" "analytics_cache" {
  cluster_id           = "${var.project_prefix}-redis-${var.environment}"
  engine               = "redis"
  engine_version       = "7.1"
  node_type            = "cache.t4g.small"
  num_cache_nodes      = 1
  parameter_group_name = "default.redis7"
  port                 = 6379
}
