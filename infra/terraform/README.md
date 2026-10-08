# Terraform

* **Local environment** is Docker Compose (`../../docker-compose.yml`); there is intentionally no
  Terraform for it.
* **`production-reference/`** is a *reference* AWS layout mapping each local component to a
  managed service. **It has never been applied and no AWS resources exist.** CI only runs
  `terraform fmt -check` and `terraform validate` (no credentials, no plan/apply).

| Local | Production reference | Terraform file |
|---|---|---|
| PostgreSQL (wal_level=logical) | Amazon RDS PostgreSQL + `rds.logical_replication=1` | `rds.tf` |
| Kafka (KRaft) | Amazon MSK (TLS in transit, KMS at rest) | `msk.tf` |
| Debezium / Kafka Connect | MSK Connect (not modelled here) | – |
| MinIO | Amazon S3 (SSE-KMS, versioning, public access blocked) | `storage.tf` |
| Iceberg JDBC catalog | AWS Glue Data Catalog | `storage.tf` |
| Spark local[*] | EMR Serverless (Spark) | `compute.tf` |
| Airflow | Amazon MWAA (not modelled here) | – |
| Trino | Athena (Iceberg) or self-managed Trino | – |
| Layer access policy | IAM roles: pipeline (all layers) vs analyst (Gold prefix only) | `iam.tf` |
