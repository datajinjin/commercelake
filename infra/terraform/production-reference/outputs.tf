output "lakehouse_bucket" {
  value = aws_s3_bucket.lakehouse.bucket
}

output "glue_databases" {
  value = { for k, db in aws_glue_catalog_database.layer : k => db.name }
}

output "pipeline_role_arn" {
  value = aws_iam_role.pipeline.arn
}

output "analyst_role_arn" {
  value = aws_iam_role.analyst.arn
}

output "msk_bootstrap_brokers_tls" {
  value = aws_msk_cluster.cdc.bootstrap_brokers_tls
}

output "emr_serverless_application_id" {
  value = aws_emrserverless_application.spark.id
}
