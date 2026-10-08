# Security / PII

## 1. What is PII here

| Table.column | Class | Notes |
|---|---|---|
| customers.email | direct PII | synthetic `@example.com` only |
| customers.phone | direct PII | random digits |
| customers.full_name | direct PII | synthetic |
| customers.street_address | direct PII | synthetic |
| customers.city / region | quasi-identifier | kept (coarse) |
| payments.payment_token | sensitive credential reference | PSP-style token, **not** a PAN |
| payments.card_brand / card_last4 | low sensitivity | PCI allows last4 display |
| — card PAN / CVV | **never collected** | generator cannot produce them; `tests/unit/test_pii.py` runs a Luhn-based DLP check over generated values |

## 2. Layer policy

| Layer | Contents | Transform | Who may read (production) |
|---|---|---|---|
| OLTP | raw | – | application |
| Kafka topics | raw CDC | – | Debezium + Bronze job only (MSK IAM/ACL) |
| **Bronze** (restricted) | raw before/after JSON | none (needed for replay) | pipeline role only |
| **Silver** (pseudonymized) | current state | email → HMAC-SHA256 (`email_hash`), phone → `***-****-1234`, name/address dropped, payment_token dropped; delete tombstones of PII tables keep only the PK | pipeline role, data engineers |
| **Gold** (analytics-safe) | star schema + marts | no direct PII **and** no pseudonyms (`email_hash`, `phone_masked` excluded); surrogate `customer_id`, city/region only | analysts / BI |

Implementation: `spark/common/pii_policy.py` (single policy table used by the Spark job and the
tests). Enforcement checks: `tests/unit/test_pii.py`, `tests/unit/test_gold_sql.py` (Gold SQL must
not reference any forbidden column), `tests/integration/test_live_stack.py`
(`information_schema` of Gold in Trino).

Why HMAC and not plain SHA-256: the email space is enumerable; an unkeyed hash can be reversed
with a dictionary. The key (`PII_HMAC_KEY`) comes from the environment; production: Secrets
Manager/KMS, with rotation implying re-pseudonymization (Silver rebuild from Bronze).

## 3. Schema evolution guard

A new upstream column on a PII-restricted table (customers, payments) is **quarantined**: logged,
not written to Silver, until `pii_policy.POLICY` classifies it. On other tables new columns flow
automatically. Rationale: an unclassified column might be PII.

## 4. Local vs production controls

| Control | Local (this repo) | Production reference |
|---|---|---|
| Secrets | `.env` (git-ignored), `.env.example` has placeholders only; connector password injected at registration | Secrets Manager (`manage_master_user_password` in `rds.tf`), MSK IAM auth |
| Encryption at rest | none (local disk) | SSE-KMS on S3, KMS on RDS/MSK (`storage.tf`, `rds.tf`, `msk.tf`) |
| Encryption in transit | plaintext on the Docker network | TLS client↔broker and in-cluster (`msk.tf`) |
| Layer access (IAM) | single MinIO root user | `pipeline` role: all prefixes; `analyst` role: Gold prefix only (`iam.tf`) |
| Table/column RBAC | none | Lake Formation / Trino access control on Glue databases (documented, not in Terraform) |
| CDC DB user | dedicated `debezium` role with REPLICATION + SELECT only, publication pre-created by owner | same on RDS |
| Orchestrator | Airflow mounts `docker.sock` (root-equivalent) — **local demo only** | MWAA + EMR Serverless operators, no host access |

## 5. Known gaps (not solved here)

* **Right to erasure vs immutable Bronze**: a customer DELETE nulls pseudonyms in Silver and removes
  the row from Gold, but Bronze still holds the raw CDC history (and Iceberg snapshots keep old
  files until expiry). Options: Bronze retention + `expire_snapshots`, or crypto-shredding
  (per-customer keys). Not implemented.
* Quasi-identifier re-identification risk (city + behaviour) is not assessed.
* Kafka topics hold raw PII for the retention period (7 days).
