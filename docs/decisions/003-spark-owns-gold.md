# ADR 003: Spark owns silver → gold; dbt is a later BI layer

## Status
Accepted

## Context
Gold can be built two ways in this stack, and the repo has tried both:

1. **Spark** (`spark/jobs/aggregate_gold.py`) — reads the silver Delta table and
   writes gold Delta tables.
2. **dbt** (`dbt/models/gold/*.sql`) — models gold as SQL over a warehouse
   connection.

An earlier rebuild deleted the Spark gold job and declared "Spark owns
bronze→silver, dbt owns silver→gold". That left the pipeline with **no working
gold layer by either route**, because the dbt leg had never run:

- `dbt/packages.yml` doesn't exist, so `dbt_utils.generate_surrogate_key` — used
  by `fct_trips` — is undefined.
- `fct_trips` reads a hardcoded `s3a://silver/...`, but the jobs write to
  `{LAKEHOUSE_ROOT}/silver/...` (`s3a://lakehouse/silver/...` by default).
- `fct_trips` selects `VendorID` / `PULocationID` / `DOLocationID`, which silver
  renames to `vendor_id` / `pickup_location_id` / `dropoff_location_id`. Those
  columns do not exist in the table it reads.
- dbt needs a live Spark-thrift or Trino endpoint. There is no `docker/` compose
  file in this repo, so no such endpoint exists to point it at.

The CI `dbt parse` step ends in `|| true`, so none of that ever failed a build.

## Decision
**Spark owns silver → gold.** `aggregate_gold.py` builds three Delta serving
tables (`hourly_trips`, `daily_revenue`, `zone_summary`) keyed on their grain and
merged, so re-running a month restates rather than double-counts it.

The dbt models are **retained but not wired in**, pending the infrastructure that
would let them run. They are documented as aspirational in the README rather than
presented as a working layer.

The deciding factor is verifiability. The Spark path runs with nothing but
Python and a JVM, so it is unit tested *and* executed end-to-end in CI on every
push (`make run-local && make verify-local`). The dbt path cannot be exercised
without infrastructure this repo does not yet contain — and an unrunnable layer
is not an architecture, it's a plan.

## Consequences
- Gold is real, tested, and reconciled: `verify_local.py` asserts every gold
  table's schema and that gold trip counts sum back to silver exactly.
- Aggregations are pure `DataFrame -> DataFrame` functions, unit tested without
  storage; `run()` owns IO. Same shape as `clean_and_conform()` in silver.
- Gold reads only columns silver actually publishes — a test pins this, because
  reading pre-rename bronze names is exactly what broke the previous gold job.
- Duplication is accepted for now: `dbt/models/gold/*` expresses similar
  aggregations in SQL. If the dbt leg is ever finished, one of the two must be
  retired — they must not both be authoritative.
- Revisit when a `docker/docker-compose.yml` exists with Trino or a Spark thrift
  server. dbt-over-gold for BI-facing marts is still the better long-term shape;
  it just isn't real today.
