terraform {
  required_version = ">= 1.5.0"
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

module "s3_lakehouse" {
  source         = "./modules/s3_lakehouse"
  project_prefix = var.project_prefix
  environment    = var.environment
}

module "kms_iam_secrets" {
  source               = "./modules/kms_iam_secrets"
  project_prefix       = var.project_prefix
  environment          = var.environment
  lakehouse_bucket_arn = module.s3_lakehouse.bucket_arn
  enable_kms           = var.enable_kms
}

module "networking" {
  source         = "./modules/networking"
  project_prefix = var.project_prefix
  environment    = var.environment
  enabled        = var.enable_networking
}

module "rds_postgres" {
  source              = "./modules/rds_postgres"
  project_prefix      = var.project_prefix
  environment         = var.environment
  enable_rds_instance = var.enable_rds_instance
  subnet_ids          = module.networking.private_subnet_ids
  security_group_ids  = compact([module.networking.security_group_id])
}

module "msk_kafka" {
  source             = "./modules/msk_kafka"
  project_prefix     = var.project_prefix
  environment        = var.environment
  enabled            = var.enable_msk
  subnet_ids         = module.networking.private_subnet_ids
  security_group_ids = compact([module.networking.security_group_id])
}

module "emr_serverless" {
  source         = "./modules/emr_serverless"
  project_prefix = var.project_prefix
  environment    = var.environment
  enabled        = var.enable_emr_serverless
}

module "glue_catalog" {
  source         = "./modules/glue_catalog"
  project_prefix = var.project_prefix
  environment    = var.environment
  bucket_name    = module.s3_lakehouse.bucket_name
  role_arn       = module.kms_iam_secrets.execution_role_arn
  enabled        = var.enable_glue
}

module "redshift_serverless" {
  source         = "./modules/redshift_serverless"
  project_prefix = var.project_prefix
  environment    = var.environment
  role_arn       = module.kms_iam_secrets.execution_role_arn
  enabled        = var.enable_redshift
  subnet_ids     = module.networking.private_subnet_ids
}

module "event_driven" {
  source         = "./modules/event_driven"
  project_prefix = var.project_prefix
  environment    = var.environment
  bucket_name    = module.s3_lakehouse.bucket_name
  role_arn       = module.kms_iam_secrets.execution_role_arn
  enabled        = var.enable_event_driven
}

module "lake_formation" {
  source         = "./modules/lake_formation"
  project_prefix = var.project_prefix
  environment    = var.environment
  bucket_arn     = module.s3_lakehouse.bucket_arn
  role_arn       = module.kms_iam_secrets.execution_role_arn
  enabled        = var.enable_lake_formation
}

module "mwaa" {
  source             = "./modules/mwaa"
  project_prefix     = var.project_prefix
  environment        = var.environment
  bucket_arn         = module.s3_lakehouse.bucket_arn
  role_arn           = module.kms_iam_secrets.execution_role_arn
  enabled            = var.enable_mwaa
  subnet_ids         = module.networking.private_subnet_ids
  security_group_ids = compact([module.networking.security_group_id])
}

module "observability" {
  source                   = "./modules/observability"
  project_prefix           = var.project_prefix
  environment              = var.environment
  monthly_budget_limit_usd = var.monthly_budget_limit_usd
  enable_budget_alert      = var.enable_budget_alert
}

# Preserve existing resource address naming guarantees for documentation/state clarity
resource "aws_elasticache_cluster" "analytics_cache" {
  count                = var.enable_elasticache ? 1 : 0
  cluster_id           = "${var.project_prefix}-${var.environment}-redis"
  engine               = "redis"
  node_type            = "cache.t4g.micro"
  num_cache_nodes      = 1
  parameter_group_name = "default.redis7"
  port                 = 6379
}
