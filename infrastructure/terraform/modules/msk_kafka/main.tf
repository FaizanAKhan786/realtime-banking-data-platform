variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "enabled" {
  type    = bool
  default = false
}
variable "subnet_ids" {
  type    = list(string)
  default = []
}
variable "security_group_ids" {
  type    = list(string)
  default = []
}

resource "aws_msk_cluster" "banking_kafka" {
  count                  = var.enabled && length(var.subnet_ids) >= 2 ? 1 : 0
  cluster_name           = "${var.project_prefix}-${var.environment}-msk"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = var.subnet_ids
    security_groups = var.security_group_ids
    storage_info {
      ebs_storage_info {
        volume_size = 50
      }
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }
}

output "bootstrap_brokers_sasl_iam" {
  value = length(aws_msk_cluster.banking_kafka) > 0 ? aws_msk_cluster.banking_kafka[0].bootstrap_brokers_sasl_iam : null
}
