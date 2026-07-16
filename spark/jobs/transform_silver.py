"""
Bronze → Silver: clean, deduplicate, validate, conform, and enrich NYC Taxi data.

Silver is the trusted, conformed fact table (one row per trip, surrogate
`trip_id`). dbt reads it as a source and builds the gold aggregations — Spark
owns bronze→silver, dbt owns silver→gold.

Usage:
    spark-submit spark/jobs/transform_silver.py --year 2024 --month 1
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType

from spark.utils.config import bronze_path, silver_path
from spark.utils.delta_utils import upsert
from spark.utils.spark_session import get_spark

# Hard limits from the TLC data dictionary
FARE_MIN, FARE_MAX = 0.0, 1_000.0
TRIP_DISTANCE_MAX = 500.0
PASSENGER_MAX = 9

SILVER_COLUMNS = [
    "trip_id", "vendor_id", "pickup_datetime", "dropoff_datetime",
    "pickup_date", "pickup_hour", "trip_duration_mins",
    "passenger_count", "trip_distance",
    "pickup_location_id", "dropoff_location_id",
    "fare_amount", "tip_amount", "total_amount",
    "payment_type", "payment_type_desc", "tip_pct",
]

def _payment_desc():
    return (
        F.when(F.col("payment_type") == 1, "Credit card")
         .when(F.col("payment_type") == 2, "Cash")
         .when(F.col("payment_type") == 3, "No charge")
         .when(F.col("payment_type") == 4, "Dispute")
         .otherwise("Unknown")
    )


def clean_and_conform(df: DataFrame) -> DataFrame:
    """Dedup → validate → derive → conform names → enrich. Returns the silver
    fact columns (no lineage cols; run() adds those)."""
    cleaned = (
        df.dropDuplicates()
        .withColumn("fare_amount", F.col("fare_amount").cast(DoubleType()))
        .withColumn("trip_distance", F.col("trip_distance").cast(DoubleType()))
        .withColumn("passenger_count", F.col("passenger_count").cast("int"))
        .withColumn(
            "trip_duration_mins",
            (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60,
        )
        .withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("pickup_hour", F.hour("pickup_datetime"))
        # drop junk rows
        .filter(F.col("pickup_datetime").isNotNull())
        .filter(F.col("dropoff_datetime") > F.col("pickup_datetime"))
        .filter(F.col("trip_duration_mins").between(1, 300))
        .filter(F.col("trip_distance").between(0.01, TRIP_DISTANCE_MAX))
        .filter(F.col("fare_amount").between(FARE_MIN, FARE_MAX))
        .filter(F.col("passenger_count").between(1, PASSENGER_MAX))
    )

    return (
        cleaned
        .withColumn(
            "trip_id",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("VendorID").cast("string"),
                    F.col("pickup_datetime").cast("string"),
                    F.col("dropoff_datetime").cast("string"),
                    F.col("PULocationID").cast("string"),
                    F.col("DOLocationID").cast("string"),
                ),
                256,
            ),
        )
        .withColumnRenamed("VendorID", "vendor_id")
        .withColumnRenamed("PULocationID", "pickup_location_id")
        .withColumnRenamed("DOLocationID", "dropoff_location_id")
        .withColumn("payment_type_desc", _payment_desc())
        .withColumn(
            "tip_pct",
            F.round(F.col("tip_amount") / F.when(F.col("fare_amount") != 0, F.col("fare_amount")) * 100, 2),
        )
        .select(*SILVER_COLUMNS)
    )


def run(year: int, month: int) -> None:
    spark = get_spark("silver-nyc-taxi-transform")

    df = spark.read.format("delta").load(f"{bronze_path()}/year={year}/month={month:02d}")
    raw_count = df.count()

    silver = (
        clean_and_conform(df)
        .withColumn("_transformed_at", F.current_timestamp())
        .withColumn("_source_year", F.lit(year))
        .withColumn("_source_month", F.lit(month))
    )
    clean_count = silver.count()
    dropped = raw_count - clean_count
    print(f"Raw: {raw_count:,}  Clean: {clean_count:,}  Dropped: {dropped:,} ({dropped/raw_count:.1%})")

    upsert(spark, silver, path=f"{silver_path()}/year={year}/month={month:02d}", merge_keys=["trip_id"])
    print("Silver write complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year",  type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    args = parser.parse_args()
    run(args.year, args.month)
