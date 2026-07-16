"""
Silver → Gold: business-level aggregations for NYC Taxi data.

Silver is the conformed fact table (one row per trip); gold is the serving
layer — small, wide, pre-aggregated tables that BI reads directly without
touching trip-level data. Produces three tables under `gold_path()`:

  - hourly_trips:  volume + revenue KPIs per pickup hour  (the primary BI table)
  - daily_revenue: revenue rollup per day
  - zone_summary:  pickup-zone leaderboard

Each aggregation is a pure DataFrame → DataFrame function so it can be unit
tested without any storage; run() does the reading, lineage stamping, and
Delta upserts.

Aggregations are keyed on their grain and merged rather than appended, so
re-running a month is idempotent — it restates that month instead of
double-counting it.

Usage:
    spark-submit spark/jobs/aggregate_gold.py --year 2024 --month 1
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import DataFrame, functions as F

from spark.utils.config import gold_path, silver_path
from spark.utils.delta_utils import upsert
from spark.utils.spark_session import get_spark

# Business columns per gold table. run() appends `_aggregated_at` lineage.
HOURLY_COLUMNS = [
    "pickup_date", "pickup_hour", "trip_count", "total_passengers",
    "avg_fare", "total_fare", "avg_distance_miles", "avg_duration_mins",
    "avg_tip_pct",
]
DAILY_COLUMNS = [
    "pickup_date", "trip_count", "total_passengers", "total_revenue",
    "avg_fare", "avg_tip_pct",
]
ZONE_COLUMNS = [
    "pickup_location_id", "pickups", "avg_fare", "avg_distance_miles",
    "avg_duration_mins",
]


def hourly_trips(df: DataFrame) -> DataFrame:
    """Trip volume and revenue KPIs by pickup hour."""
    return (
        df.groupBy("pickup_date", "pickup_hour")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("passenger_count").alias("total_passengers"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.sum("fare_amount"), 2).alias("total_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
            F.round(F.avg("trip_duration_mins"), 1).alias("avg_duration_mins"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .select(*HOURLY_COLUMNS)
    )


def daily_revenue(df: DataFrame) -> DataFrame:
    """Revenue rollup per day. Revenue is `total_amount` (what the passenger
    actually paid), not `fare_amount` (the metered fare before tips/tolls)."""
    return (
        df.groupBy("pickup_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("passenger_count").alias("total_passengers"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .select(*DAILY_COLUMNS)
    )


def zone_summary(df: DataFrame) -> DataFrame:
    """Pickup-zone leaderboard, keyed on the silver `pickup_location_id`."""
    return (
        df.groupBy("pickup_location_id")
        .agg(
            F.count("*").alias("pickups"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
            F.round(F.avg("trip_duration_mins"), 1).alias("avg_duration_mins"),
        )
        .select(*ZONE_COLUMNS)
    )


# table name → (builder, merge keys)
GOLD_TABLES = {
    "hourly_trips":  (hourly_trips,  ["pickup_date", "pickup_hour"]),
    "daily_revenue": (daily_revenue, ["pickup_date"]),
    "zone_summary":  (zone_summary,  ["pickup_location_id"]),
}


def run(year: int, month: int) -> None:
    spark = get_spark("gold-nyc-taxi-aggregate")

    silver = spark.read.format("delta").load(
        f"{silver_path()}/year={year}/month={month:02d}"
    )
    print(f"Silver rows read: {silver.count():,}")

    for name, (build, merge_keys) in GOLD_TABLES.items():
        table = build(silver).withColumn("_aggregated_at", F.current_timestamp())
        rows  = table.count()
        upsert(spark, table, path=f"{gold_path()}/{name}", merge_keys=merge_keys)
        print(f"{name}: {rows:,} rows written")

    print("Gold write complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year",  type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    args = parser.parse_args()
    run(args.year, args.month)
