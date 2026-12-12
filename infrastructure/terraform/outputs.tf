output "delta_lakehouse_bucket" {
  value = aws_s3_bucket.delta_lakehouse.bucket
}

output "postgres_cdc_parameter_group" {
  value = aws_db_parameter_group.postgres_cdc.name
}

output "redis_cluster_id" {
  value = aws_elasticache_cluster.analytics_cache.cluster_id
}
