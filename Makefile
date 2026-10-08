SPARK := docker compose exec spark
RUN   := $(SPARK) bash bin/spark-run

.PHONY: env up down ps logs connector-status verify-partitioning silver silver-full silver-rebuild gold \
        consistency quality reconcile-oltp maintenance lag bench-compaction bench-partitioning bench-skew \
        inject-duplicates inject-stale schema-evolution checkpoint-restart replay-idempotency \
        verify-bronze trino test test-spark test-integration lint

env:
	test -f .env || cp .env.example .env

up: env
	docker compose up -d --build

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100 $(s)

connector-status:
	curl -s http://localhost:8083/connectors/commerce-postgres/status

verify-partitioning:
	$(SPARK) python3 scripts/verify_partitioning.py

verify-bronze:
	$(RUN) scripts/verify_bronze_vs_kafka.py

silver:
	$(RUN) spark/silver/apply_cdc.py

silver-full:
	$(RUN) spark/silver/apply_cdc.py --full

silver-rebuild:
	$(RUN) spark/silver/apply_cdc.py --rebuild

gold:
	$(RUN) spark/gold/build_gold.py

consistency:
	$(RUN) quality/consistency_job.py

quality:
	$(RUN) quality/run_quality.py

reconcile-oltp:
	$(SPARK) python3 quality/oltp_gold_reconciliation.py

maintenance:
	$(RUN) spark/maintenance/iceberg_maintenance.py

lag:
	$(RUN) benchmarks/arrival_lag/measure.py

bench-compaction:
	$(RUN) benchmarks/compaction/run.py

bench-partitioning:
	$(RUN) benchmarks/partitioning/run.py

bench-skew:
	$(RUN) benchmarks/skew/run.py

inject-duplicates:
	$(SPARK) python3 scripts/failure/inject_duplicates.py

inject-stale:
	$(SPARK) python3 scripts/failure/inject_stale_event.py

schema-evolution:
	$(SPARK) python3 scripts/failure/schema_evolution.py

checkpoint-restart:
	bash scripts/failure/checkpoint_restart.sh

replay-idempotency:
	$(RUN) scripts/failure/replay_idempotency.py

trino:
	docker compose exec trino trino --catalog lakehouse

test:
	python -m pytest

test-spark:
	python -m pytest -m spark

test-integration:
	$(SPARK) python3 -m pytest -m integration tests/integration

lint:
	ruff check .
