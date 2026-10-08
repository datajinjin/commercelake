#!/usr/bin/env bash
# Least-privilege replication role for Debezium (password comes from the environment, not the repo).
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v db="$POSTGRES_DB" -v cdc_user="$DEBEZIUM_DB_USER" -v cdc_password="$DEBEZIUM_DB_PASSWORD" <<'SQL'
CREATE ROLE :"cdc_user" WITH LOGIN REPLICATION PASSWORD :'cdc_password';
GRANT CONNECT ON DATABASE :"db" TO :"cdc_user";
GRANT USAGE ON SCHEMA public TO :"cdc_user";
GRANT SELECT ON ALL TABLES IN SCHEMA public TO :"cdc_user";
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO :"cdc_user";
SQL
