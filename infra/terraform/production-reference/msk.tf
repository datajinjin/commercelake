resource "aws_security_group" "msk" {
  name   = "${var.project}-${var.environment}-msk"
  vpc_id = var.vpc_id

  ingress {
    from_port   = 9094
    to_port     = 9094
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }
}

resource "aws_msk_cluster" "cdc" {
  cluster_name           = "${var.project}-${var.environment}-cdc"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = length(var.private_subnet_ids)

  broker_node_group_info {
    instance_type   = var.msk_instance_type
    client_subnets  = var.private_subnet_ids
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = 100
      }
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = aws_kms_key.lakehouse.arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }
}
