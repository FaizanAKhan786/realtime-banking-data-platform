output "delta_lakehouse_bucket" {
  value = module.s3_lakehouse.bucket_name
}

output "postgres_cdc_parameter_group" {
  value = module.rds_postgres.parameter_group_name
}

output "execution_role_arn" {
  value = module.kms_iam_secrets.execution_role_arn
}

output "emr_application_id" {
  value = module.emr_serverless.emr_application_id
}

output "redshift_workgroup_endpoint" {
  value = module.redshift_serverless.workgroup_endpoint
}

output "msk_bootstrap_brokers" {
  value = module.msk_kafka.bootstrap_brokers_sasl_iam
}

output "redis_cluster_id" {
  value = length(aws_elasticache_cluster.analytics_cache) > 0 ? aws_elasticache_cluster.analytics_cache[0].cluster_id : null
}
