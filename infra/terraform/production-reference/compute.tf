resource "aws_emrserverless_application" "spark" {
  name          = "${var.project}-${var.environment}-spark"
  release_label = "emr-7.1.0"
  type          = "spark"

  maximum_capacity {
    cpu    = "32 vCPU"
    memory = "128 GB"
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }
}
