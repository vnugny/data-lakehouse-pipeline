# data-lakehouse-pipeline

[![CI](https://github.com/vnugny/data-lakehouse-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/vnugny/data-lakehouse-pipeline/actions/workflows/ci.yml)

End-to-end batch lakehouse: NYC TLC Yellow Taxi data ingested through a Delta Lake
medallion (bronze → silver → gold) with Airflow orchestration and PySpark processing.

`make run-local && make verify-local` runs the whole pipeline on synthetic data with
no Docker, no network, and no cloud account — and CI runs exactly that on every push.

## What Is This

A **batch data pipeline** that turns raw, dirty trip files into clean, queryable
business tables, organised as a three-layer medallion architecture:

| Layer | What lives here | Built by |
|---|---|---|
| **Bronze** | Raw trips exactly as the source published them, partitioned `year/month`. Nothing is cleaned or dropped. | `spark/jobs/ingest_bronze.py` |
| **Silver** | The trusted fact table: one row per trip, deduplicated, validated, conformed names, enriched with derived fields and a surrogate `trip_id`. | `spark/jobs/transform_silver.py` |
| **Gold** | Small, wide, pre-aggregated serving tables that BI reads directly, never touching trip-level data. | `spark/jobs/aggregate_gold.py` |

Each layer is a Delta Lake table. An Airflow DAG (`dags/nyc_taxi_pipeline.py`) chains
the three jobs monthly. The transforms are pure functions, so they're unit tested
without any storage, and the pipeline is verified end-to-end by actually running it.

**Gold produces three tables:**

| Table | Grain | Answers |
|---|---|---|
| `hourly_trips` | date + hour | "What does demand look like by hour?" — volume, revenue, distance, duration, tip % |
| `daily_revenue` | date | "What did we earn per day?" — trips, passengers, revenue, avg fare |
| `zone_summary` | pickup zone | "Which pickup zones matter?" — pickups, avg fare, avg distance |

## Why It's Required

Raw operational data is not safe to report on, and the naive alternative — point BI
at the source files and write one big query — fails in four specific ways this
pipeline exists to fix.

| Problem | What happens without this |
|---|---|
| **The raw data is dirty** | Real TLC files contain trips with dropoff before pickup, zero passengers, negative fares, and 500-mile "taxi rides". Every analyst rediscovers this and writes their own slightly different filter, so no two dashboards agree. |
| **Cleaning gets re-done, differently** | Without one trusted layer, cleaning logic is copy-pasted into each query. When a rule changes, some copies get updated and the rest quietly go stale. |
| **Reprocessing corrupts history** | Re-running a month to fix a bug appends instead of restating, silently double-counting revenue — the worst kind of bug, because the number still looks plausible. |
| **BI scans everything** | Dashboards aggregating millions of trip rows on every page load are slow and expensive, and get slower every month. |

The medallion answers each one **structurally**:

- **Bronze keeps the raw truth.** Ingest never cleans, so a bad rule is always
  recoverable by reprocessing — you never have to re-download the source.
- **Silver cleans exactly once.** `clean_and_conform()` is *the* definition of a
  valid trip. Everything downstream inherits it, so the rules can't drift.
  On synthetic data this drops ~8% of rows as junk.
- **Every write is a keyed merge, not an append.** Silver merges on `trip_id`; gold
  merges on each table's grain. Re-running a month restates it — verified below.
- **Gold is pre-aggregated.** BI reads hundreds of rows instead of millions, and the
  cost of an aggregation is paid once per run rather than once per dashboard load.

## Architecture

```mermaid
flowchart TD
    SRC[NYC TLC CDN<br/>parquet files]
    SYN[Synthetic generator<br/>--synthetic]

    subgraph Airflow [Airflow Orchestration — monthly]
        IB[ingest_bronze]
        TS[transform_silver]
        AG[aggregate_gold]
        IB --> TS --> AG
    end

    subgraph Lakehouse [Delta Lake — local disk or MinIO/S3]
        B[(bronze<br/>raw trips<br/>year/month)]
        S[(silver<br/>clean fact table<br/>year/month)]
        G[(gold<br/>hourly_trips<br/>daily_revenue<br/>zone_summary)]
    end

    SRC --> IB
    SYN --> IB
    IB --> B
    B --> TS --> S
    S --> AG --> G
    G --> BI[BI / analytics]
```

### Layer contract

| Layer  | Format | Partitioning | Write mode | What happens here |
|--------|--------|--------------|------------|-------------------|
| Bronze | Delta  | `year/month` | overwrite  | Raw ingest, no transforms |
| Silver | Delta  | `year/month` | merge on `trip_id` | Dedup, validate, conform, enrich |
| Gold   | Delta  | —            | merge on grain | Business aggregations, served to BI |

One `LAKEHOUSE_ROOT` drives every path (`spark/utils/config.py`), so the same jobs run
against local disk or `s3a://` with no code change.

## How To Use It

### Run it locally (no Docker, no network)

The fastest way to see the whole thing work. Synthetic data is generated in-process,
so nothing is downloaded:

```bash
pip install -r requirements-dev.txt

make run-local      # bronze → silver → gold on /tmp/lakehouse
make verify-local   # assert the output is real, clean, and reconciles
```

`make run-local` prints the pipeline doing its job:

```
Writing 5,000 rows → /tmp/lakehouse/bronze/nyc_taxi/yellow/year=2024/month=01
Bronze ingest complete.
Raw: 5,000  Clean: 4,598  Dropped: 402 (8.0%)
Silver write complete.
Silver rows read: 4,598
hourly_trips: 672 rows written
daily_revenue: 28 rows written
zone_summary: 15 rows written
Gold write complete.
```

`make verify-local` is the proof it's correct, not just non-crashing — it checks every
table's schema, asserts no junk row survived cleaning, and **reconciles gold back to
silver**:

```
reconciliation — silver: 4,598  hourly: 4,598  daily: 4,598  zone: 4,598
PASS: silver + gold look good (clean, conformed, reconciled)
```

If a gold aggregation ever drops or double-counts a trip, those numbers stop matching
and the command exits non-zero.

### Run a specific month

```bash
make run-local YEAR=2024 MONTH=3
```

Re-running the same month is safe — every write is a keyed merge, so it restates that
month rather than double-counting it. Run it twice and the reconciliation is unchanged.

### Run the jobs directly

```bash
LAKEHOUSE_ROOT=/tmp/lakehouse python spark/jobs/ingest_bronze.py --year 2024 --month 1 --synthetic
LAKEHOUSE_ROOT=/tmp/lakehouse python spark/jobs/transform_silver.py --year 2024 --month 1
LAKEHOUSE_ROOT=/tmp/lakehouse python spark/jobs/aggregate_gold.py --year 2024 --month 1
```

Drop `--synthetic` for `--download` to pull the real TLC month instead.

### Query the gold tables

```python
from spark.utils.spark_session import get_spark
spark = get_spark("explore")

spark.read.format("delta").load("/tmp/lakehouse/gold/nyc_taxi/hourly_trips") \
     .orderBy("trip_count", ascending=False).show(5)
```

### Development

```bash
make test    # pytest — transforms, unit tested without storage
make lint    # ruff
```

CI runs four jobs on every push/PR: **lint**, **unit-tests**, **end-to-end**
(`make run-local && make verify-local` on synthetic data), and a **dbt parse** check.
The end-to-end job is the important one — it means "the pipeline runs" is enforced by
CI rather than claimed by this README.

## Benefits

Each of these is a property of the code, verifiable by running it:

- **The output is trustworthy, and says so.** `verify-local` reconciles gold trip
  counts back to silver exactly and fails the build otherwise. Most pipelines can only
  tell you they didn't crash; this one tells you the numbers add up.
- **Reprocessing is safe.** Keyed merges at every layer make a re-run idempotent, so
  fixing a bug and replaying a month can't silently double your revenue.
- **Cleaning rules can't drift.** One `clean_and_conform()` defines a valid trip;
  every downstream table inherits it.
- **Cheap to run, cheap to review.** Gold turns millions of trip rows into hundreds,
  so BI cost stops scaling with history.
- **You can run it in 30 seconds.** No Docker, no cloud account, no TLC download — the
  synthetic path means a reviewer (or an interviewer) can actually execute it.
- **The transforms are testable in isolation.** Pure `DataFrame -> DataFrame`
  functions with IO pushed to `run()`, so 23 unit tests cover the logic without
  standing up storage.
- **It runs the same everywhere.** One `LAKEHOUSE_ROOT` switches local disk for
  S3/MinIO with no code change, so CI exercises the same code paths as the stack.

## Scope & Limitations

Stated plainly — the parts that aren't real yet:

- **The dbt leg does not run.** `dbt/models/` is retained but unwired, and would fail
  today: there's no `packages.yml` for the `dbt_utils` it calls, `fct_trips` reads a
  hardcoded `s3a://silver/...` that doesn't match `LAKEHOUSE_ROOT`, and it selects
  pre-rename columns (`VendorID`, `PULocationID`) that silver no longer publishes. The
  CI `dbt parse` step ends in `|| true`, so it can't fail. Treat dbt as a plan, not a
  layer — see [ADR 003](docs/decisions/003-spark-owns-gold.md).
- **There is no `docker/docker-compose.yml`.** The `Makefile`'s `up` / `down` / `logs`
  / `clean` / `run-real` targets reference it, so they don't work. Everything real runs
  through `make run-local`.
- **The Airflow DAG is unexercised.** It's written and parses, but nothing in CI stands
  Airflow up, so it isn't proven the way the Spark jobs are.
- **`--download` is untested here.** The synthetic path is what CI runs; the real TLC
  download path is not covered.
- **Scale is aspirational.** The design targets ~15M rows/month (TLC's real volume),
  but nothing in this repo has been benchmarked at that size — the verified numbers
  above are 5,000 synthetic rows.
- **Gold aggregations are duplicated** between `aggregate_gold.py` and `dbt/models/gold/`.
  If dbt is ever finished, one must be retired; they must not both be authoritative.

## Repository Layout

```
├── dags/
│   └── nyc_taxi_pipeline.py       # Airflow DAG (bronze → silver → gold → dbt)
├── spark/
│   ├── jobs/
│   │   ├── ingest_bronze.py       # Source/synthetic → bronze Delta
│   │   ├── transform_silver.py    # Bronze → silver (clean/conform/merge)
│   │   └── aggregate_gold.py      # Silver → gold (3 serving tables)
│   └── utils/
│       ├── config.py              # LAKEHOUSE_ROOT → bronze/silver/gold paths
│       ├── spark_session.py       # Delta-enabled session (local or S3A)
│       ├── delta_utils.py         # upsert / optimize / vacuum helpers
│       └── sample_data.py         # Synthetic TLC-shaped generator
├── scripts/
│   └── verify_local.py            # End-to-end assertion (schema + reconciliation)
├── dbt/                           # Retained but not wired in — see ADR 003
├── tests/                         # Unit tests for the transforms
└── docs/decisions/                # ADRs
```

## Design Decisions

- [ADR 001 — NYC Taxi dataset](docs/decisions/001-nyc-taxi-dataset.md)
- [ADR 002 — Delta Lake over Iceberg](docs/decisions/002-delta-lake-over-iceberg.md)
- [ADR 003 — Spark owns gold; dbt is a later BI layer](docs/decisions/003-spark-owns-gold.md)
