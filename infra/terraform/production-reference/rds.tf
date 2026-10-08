resource "aws_db_parameter_group" "oltp" {
  name   = "${var.project}-${var.environment}-pg16-cdc"
  family = "postgres16"

  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
}

resource "aws_db_subnet_group" "oltp" {
  name       = "${var.project}-${var.environment}-oltp"
  subnet_ids = var.private_subnet_ids
}

resource "aws_security_group" "oltp" {
  name   = "${var.project}-${var.environment}-oltp"
  vpc_id = var.vpc_id

  ingress {
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }
}

resource "aws_db_instance" "oltp" {
  identifier                  = "${var.project}-${var.environment}-oltp"
  engine                      = "postgres"
  engine_version              = "16.3"
  instance_class              = "db.t4g.medium"
  allocated_storage           = 50
  db_name                     = "commerce"
  username                    = var.db_username
  manage_master_user_password = true # password lives in Secrets Manager, never in state/vars
  storage_encrypted           = true
  kms_key_id                  = aws_kms_key.lakehouse.arn
  parameter_group_name        = aws_db_parameter_group.oltp.name
  db_subnet_group_name        = aws_db_subnet_group.oltp.name
  vpc_security_group_ids      = [aws_security_group.oltp.id]
  backup_retention_period     = 7
  deletion_protection         = true
  skip_final_snapshot         = false
  final_snapshot_identifier   = "${var.project}-${var.environment}-oltp-final"
}
