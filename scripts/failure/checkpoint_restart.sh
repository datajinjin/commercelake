#!/usr/bin/env bash
# Failure scenario 9: kill the streaming job mid-flight (SIGKILL, no graceful stop), restart it,
# then verify Bronze has no duplicated Kafka records (checkpoint + Iceberg commit semantics).
set -euo pipefail
cd "$(dirname "$0")/../.."
echo "killing spark-streaming..."
docker compose kill -s SIGKILL spark-streaming
sleep "${DOWNTIME_SECONDS:-30}"
echo "restarting spark-streaming (resumes from checkpoint)..."
docker compose start spark-streaming
echo "waiting ${CATCHUP_SECONDS:-120}s for catch-up..."
sleep "${CATCHUP_SECONDS:-120}"
docker compose exec -T spark bash bin/spark-run scripts/verify_bronze_vs_kafka.py
