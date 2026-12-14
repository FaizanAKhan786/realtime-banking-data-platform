variable "project_prefix" { type = string }
variable "environment" { type = string }
variable "enabled" {
  type    = bool
  default = false
}
variable "vpc_cidr" {
  type    = string
  default = "10.20.0.0/16"
}

resource "aws_vpc" "this" {
  count                = var.enabled ? 1 : 0
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags = {
    Name        = "${var.project_prefix}-${var.environment}-vpc"
    Environment = var.environment
  }
}

resource "aws_subnet" "private_a" {
  count             = var.enabled ? 1 : 0
  vpc_id            = aws_vpc.this[0].id
  cidr_block        = "10.20.1.0/24"
  availability_zone = "me-central-1a"
  tags              = { Name = "${var.project_prefix}-${var.environment}-private-a" }
}

resource "aws_subnet" "private_b" {
  count             = var.enabled ? 1 : 0
  vpc_id            = aws_vpc.this[0].id
  cidr_block        = "10.20.2.0/24"
  availability_zone = "me-central-1b"
  tags              = { Name = "${var.project_prefix}-${var.environment}-private-b" }
}

resource "aws_security_group" "data_platform" {
  count       = var.enabled ? 1 : 0
  name        = "${var.project_prefix}-${var.environment}-dp-sg"
  description = "Least-privilege internal SG for MSK, RDS CDC, EMR, and Redshift"
  vpc_id      = aws_vpc.this[0].id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = [var.vpc_cidr]
  }
}

output "vpc_id" {
  value = var.enabled ? aws_vpc.this[0].id : null
}

output "private_subnet_ids" {
  value = var.enabled ? [aws_subnet.private_a[0].id, aws_subnet.private_b[0].id] : []
}

output "security_group_id" {
  value = var.enabled ? aws_security_group.data_platform[0].id : null
}
