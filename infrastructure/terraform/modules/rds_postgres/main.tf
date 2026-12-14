variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "enable_rds_instance" {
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

resource "aws_db_parameter_group" "postgres_cdc" {
  name   = "${var.project_prefix}-${var.environment}-pg16-cdc"
  family = "postgres16"

  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "wal_sender_timeout"
    value        = "0"
    apply_method = "immediate"
  }
}

resource "aws_db_subnet_group" "rds" {
  count      = var.enable_rds_instance && length(var.subnet_ids) >= 2 ? 1 : 0
  name       = "${var.project_prefix}-${var.environment}-rds-subnets"
  subnet_ids = var.subnet_ids
}

resource "aws_db_instance" "banking_oltp" {
  count                       = var.enable_rds_instance && length(var.subnet_ids) >= 2 ? 1 : 0
  identifier                  = "${var.project_prefix}-${var.environment}-oltp"
  engine                      = "postgres"
  engine_version              = "16.4"
  instance_class              = "db.t4g.micro"
  allocated_storage           = 20
  db_name                     = "banking_oltp"
  username                    = "banking_admin"
  manage_master_user_password = true
  parameter_group_name        = aws_db_parameter_group.postgres_cdc.name
  db_subnet_group_name        = aws_db_subnet_group.rds[0].name
  vpc_security_group_ids      = var.security_group_ids
  skip_final_snapshot         = true
  storage_encrypted           = true
}

output "parameter_group_name" {
  value = aws_db_parameter_group.postgres_cdc.name
}

output "rds_endpoint" {
  value = length(aws_db_instance.banking_oltp) > 0 ? aws_db_instance.banking_oltp[0].endpoint : null
}
