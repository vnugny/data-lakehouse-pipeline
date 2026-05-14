# ADR 001: NYC TLC Yellow Taxi as the source dataset

## Status
Accepted

## Context
We need a real, publicly available dataset large enough to demonstrate partitioning, time travel, and schema evolution at a meaningful scale.

## Decision
Use NYC TLC Yellow Taxi trip records (2019–present). Each month is ~10–15 million rows (~200 MB parquet), giving ~2–3 billion rows when processing a full year — a realistic data engineering scale.

## Consequences
- Data is freely downloadable from the TLC CDN, no API key required
- Schema has evolved over the years (e.g. `airport_fee` added in 2022) — good for demonstrating schema evolution handling
- Partitioning by year/month aligns naturally with the monthly ingestion schedule
