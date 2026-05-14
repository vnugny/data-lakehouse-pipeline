# data-lakehouse-pipeline

End-to-end batch data pipeline ingesting NYC TLC Yellow Taxi data (~15M rows/month) through a Delta Lake lakehouse with Airflow orchestration, PySpark processing, and dbt transforms.

## Architecture

```
NYC TLC CDN (parquet)
        │
        ▼
┌─────────────────────────────────────────────────────────┐
│                  Airflow (Orchestration)                 │
│  ingest_bronze ──▶ transform_silver ──▶ aggregate_gold  │
│                                              │           │
│                                          dbt run/test    │
└─────────────────────────────────────────────────────────┘
        │               │               │
        ▼               ▼               ▼
  MinIO/S3          MinIO/S3        MinIO/S3
  bronze/           silver/         gold/
  nyc_taxi/         nyc_taxi/       nyc_taxi/
  (raw Delta)    (clean Delta)   (aggregated Delta)
```

### Layer contract

| Layer  | Format | Partitioning     | What happens here |
|--------|--------|------------------|-------------------|
| Bronze | Delta  | `year/month`     | Raw ingest, no transforms, idempotent overwrite |
| Silver | Delta  | `year/month`     | Dedup, validation, standardisation, upsert |
| Gold   | Delta  | —                | Business aggregations, served to BI |

## Scale

~15 million rows / month, ~200 MB parquet per file. Full 2019–2024 backfill ≈ 900M rows, ~18 GB parquet.

## Quick Start

**Prerequisites:** Docker Desktop, `make` — uses the infra from [data-platform-iac](https://github.com/vnugny/data-platform-iac).

```bash
# Start the platform (from data-platform-iac)
cd ../data-platform-iac && make up

# Run the pipeline for Jan 2024
docker exec -it spark-master \
  spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark/work/spark/jobs/ingest_bronze.py --year 2024 --month 1

docker exec -it spark-master \
  spark-submit /opt/spark/work/spark/jobs/transform_silver.py --year 2024 --month 1

docker exec -it spark-master \
  spark-submit /opt/spark/work/spark/jobs/aggregate_gold.py --year 2024 --month 1
```

Or trigger the Airflow DAG `nyc_taxi_pipeline` from http://localhost:8080.

## Development

```bash
# Install dev dependencies
pip install -r requirements-dev.txt

# Run unit tests
pytest tests/ -v

# Lint
ruff check spark/ dags/ tests/

# dbt
cd dbt && dbt run --vars '{year: 2024, month: 1}'
cd dbt && dbt test
```

## Repository Layout

```
├── dags/
│   └── nyc_taxi_pipeline.py       # Airflow DAG (monthly schedule)
├── spark/
│   ├── jobs/
│   │   ├── ingest_bronze.py       # Raw → bronze Delta
│   │   ├── transform_silver.py    # Bronze → silver (clean/upsert)
│   │   └── aggregate_gold.py      # Silver → gold (aggregations)
│   └── utils/
│       ├── spark_session.py
│       └── delta_utils.py         # upsert, optimize, vacuum helpers
├── dbt/
│   ├── models/
│   │   ├── bronze/stg_yellow_taxi.sql
│   │   ├── silver/fct_trips.sql   # Incremental fact table
│   │   └── gold/
│   │       ├── agg_hourly_trips.sql
│   │       └── agg_daily_revenue.sql
│   └── tests/                     # Custom data tests
├── tests/                         # PySpark unit tests
└── docs/decisions/                # ADRs
```

## Design Decisions

- [ADR 001 — NYC Taxi dataset](docs/decisions/001-nyc-taxi-dataset.md)
- [ADR 002 — Delta Lake over Iceberg](docs/decisions/002-delta-lake-over-iceberg.md)
