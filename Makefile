.PHONY: up down logs clean run-local verify-local run-real test lint dbt-parse

COMPOSE = docker compose -f docker/docker-compose.yml
LAKEHOUSE_ROOT ?= /tmp/lakehouse
YEAR  ?= 2024
MONTH ?= 1

# ─── Local run (no Docker, no network) — Spark local mode → local Delta ───────
run-local:          ## Ingest synthetic data → bronze → silver → gold on local disk
	LAKEHOUSE_ROOT=$(LAKEHOUSE_ROOT) python spark/jobs/ingest_bronze.py --year $(YEAR) --month $(MONTH) --synthetic
	LAKEHOUSE_ROOT=$(LAKEHOUSE_ROOT) python spark/jobs/transform_silver.py --year $(YEAR) --month $(MONTH)
	LAKEHOUSE_ROOT=$(LAKEHOUSE_ROOT) python spark/jobs/aggregate_gold.py --year $(YEAR) --month $(MONTH)

verify-local:       ## Assert the local silver + gold tables are present, shaped, and clean
	LAKEHOUSE_ROOT=$(LAKEHOUSE_ROOT) python scripts/verify_local.py

# ─── Full stack (Docker: MinIO + Spark + Hive + Trino + Airflow) ─────────────
up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

clean:
	$(COMPOSE) down -v --remove-orphans

run-real:           ## Run the pipeline against the real TLC month on the stack
	$(COMPOSE) exec spark spark-submit spark/jobs/ingest_bronze.py --year $(YEAR) --month $(MONTH) --download
	$(COMPOSE) exec spark spark-submit spark/jobs/transform_silver.py --year $(YEAR) --month $(MONTH)
	$(COMPOSE) exec trino /bin/sh -c "cd /dbt && dbt run && dbt test"

# ─── Dev ─────────────────────────────────────────────────────────────────────
test:
	pytest tests/ -v

lint:
	ruff check spark/ dags/ tests/ scripts/

dbt-parse:
	cd dbt && dbt parse --profiles-dir .
