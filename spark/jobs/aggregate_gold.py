"""
Silver → Gold: business-level aggregations for NYC Taxi data.

Produces three gold tables:
  - hourly_trips:    rides, avg fare, avg distance by pickup hour
  - zone_summary:    top pickup/dropoff zones
  - daily_revenue:   total revenue and rides per day

Usage:
    spark-submit spark/jobs/aggregate_gold.py --year 2024 --month 1
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import functions as F

from spark.utils.delta_utils import upsert
from spark.utils.spark_session import get_spark

SILVER_PATH = "s3a://silver/nyc_taxi/yellow"
GOLD_PATH   = "s3a://gold/nyc_taxi"


def run(year: int, month: int) -> None:
    spark = get_spark("gold-nyc-taxi-aggregate")

    df = spark.read.format("delta").load(f"{SILVER_PATH}/year={year}/month={month:02d}")

    # ── hourly_trips ─────────────────────────────────────────────────────────
    hourly = (
        df.groupBy("pickup_date", "pickup_hour")
          .agg(
              F.count("*").alias("trip_count"),
              F.avg("fare_amount").alias("avg_fare"),
              F.avg("trip_distance").alias("avg_distance_miles"),
              F.avg("trip_duration_mins").alias("avg_duration_mins"),
              F.sum("fare_amount").alias("total_fare"),
          )
          .withColumn("_aggregated_at", F.current_timestamp())
    )
    upsert(spark, hourly, f"{GOLD_PATH}/hourly_trips", ["pickup_date", "pickup_hour"])
    print(f"hourly_trips: {hourly.count():,} rows written")

    # ── zone_summary ─────────────────────────────────────────────────────────
    zones = (
        df.groupBy("PULocationID")
          .agg(
              F.count("*").alias("pickups"),
              F.avg("fare_amount").alias("avg_fare"),
              F.avg("trip_distance").alias("avg_distance_miles"),
          )
          .withColumnRenamed("PULocationID", "location_id")
          .withColumn("_aggregated_at", F.current_timestamp())
    )
    upsert(spark, zones, f"{GOLD_PATH}/zone_summary", ["location_id"])
    print(f"zone_summary: {zones.count():,} rows written")

    # ── daily_revenue ─────────────────────────────────────────────────────────
    daily = (
        df.groupBy("pickup_date")
          .agg(
              F.count("*").alias("trip_count"),
              F.sum("fare_amount").alias("total_revenue"),
              F.avg("fare_amount").alias("avg_fare"),
              F.sum("passenger_count").alias("total_passengers"),
          )
          .withColumn("_aggregated_at", F.current_timestamp())
    )
    upsert(spark, daily, f"{GOLD_PATH}/daily_revenue", ["pickup_date"])
    print(f"daily_revenue: {daily.count():,} rows written")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year",  type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    args = parser.parse_args()
    run(args.year, args.month)
