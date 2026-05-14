"""
Bronze → Silver: clean, deduplicate, validate, standardize NYC Taxi data.

Usage:
    spark-submit spark/jobs/transform_silver.py --year 2024 --month 1
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from spark.utils.delta_utils import upsert
from spark.utils.spark_session import get_spark

BRONZE_PATH = "s3a://bronze/nyc_taxi/yellow"
SILVER_PATH = "s3a://silver/nyc_taxi/yellow"

# Hard limits from TLC data dictionary
FARE_MIN, FARE_MAX = 0.0, 1_000.0
TRIP_DISTANCE_MAX = 500.0
PASSENGER_MAX = 9


def run(year: int, month: int) -> None:
    spark = get_spark("silver-nyc-taxi-transform")

    df = spark.read.format("delta").load(f"{BRONZE_PATH}/year={year}/month={month:02d}")
    raw_count = df.count()

    df = (
        df
        # Drop exact duplicates
        .dropDuplicates()

        # Cast & rename
        .withColumn("fare_amount",    F.col("fare_amount").cast(DoubleType()))
        .withColumn("trip_distance",  F.col("trip_distance").cast(DoubleType()))
        .withColumn("passenger_count", F.col("passenger_count").cast("int"))

        # Derived columns
        .withColumn("trip_duration_mins",
            (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60
        )
        .withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("pickup_hour",  F.hour("pickup_datetime"))

        # Filter out junk rows
        .filter(F.col("pickup_datetime").isNotNull())
        .filter(F.col("dropoff_datetime") > F.col("pickup_datetime"))
        .filter(F.col("trip_duration_mins").between(1, 300))
        .filter(F.col("trip_distance").between(0.01, TRIP_DISTANCE_MAX))
        .filter(F.col("fare_amount").between(FARE_MIN, FARE_MAX))
        .filter(F.col("passenger_count").between(1, PASSENGER_MAX))

        # Add lineage metadata
        .withColumn("_transformed_at", F.current_timestamp())
        .withColumn("_source_year",  F.lit(year))
        .withColumn("_source_month", F.lit(month))
    )

    clean_count = df.count()
    dropped = raw_count - clean_count
    print(f"Raw: {raw_count:,}  Clean: {clean_count:,}  Dropped: {dropped:,} ({dropped/raw_count:.1%})")

    upsert(
        spark, df,
        path=f"{SILVER_PATH}/year={year}/month={month:02d}",
        merge_keys=["VendorID", "pickup_datetime", "dropoff_datetime"],
    )
    print("Silver write complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year",  type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    args = parser.parse_args()
    run(args.year, args.month)
