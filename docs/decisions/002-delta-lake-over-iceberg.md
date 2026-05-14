# ADR 002: Delta Lake over Apache Iceberg

## Status
Accepted

## Context
Both Delta Lake and Apache Iceberg provide ACID transactions, time travel, and schema evolution on object storage. We needed to pick one for this project.

## Decision
Use Delta Lake 3.x with PySpark. PySpark + Delta is the most widely deployed combination in the industry and has the most complete merge/upsert support out of the box.

## Consequences
- `MERGE INTO` (upsert) works without extra configuration
- Z-ordering for data skipping is built in
- Trino/Presto can read Delta tables via the Delta connector — no lock-in
- If we need Iceberg interop in the future, the Delta-to-Iceberg conversion utility exists
