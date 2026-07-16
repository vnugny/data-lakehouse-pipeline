"""End-to-end assertion for a local medallion run: reads the silver Delta table
and fails loudly if it's empty, mis-shaped, or contains rows the cleaning stage
should have dropped. Used by `make verify-local` and CI.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))

from spark.jobs.transform_silver import SILVER_COLUMNS
from spark.utils.config import silver_path
from spark.utils.spark_session import get_spark

YEAR, MONTH = 2024, 1
LINEAGE = ["_transformed_at", "_source_year", "_source_month"]


def main() -> int:
    spark = get_spark("verify-local")
    df = spark.read.format("delta").load(f"{silver_path()}/year={YEAR}/month={MONTH:02d}")
    n = df.count()
    print(f"silver rows: {n:,}")
    print(f"silver columns: {df.columns}")

    ok = True
    if n == 0:
        print("FAIL: silver table is empty")
        ok = False
    if df.columns != SILVER_COLUMNS + LINEAGE:
        print(f"FAIL: unexpected schema (want {SILVER_COLUMNS + LINEAGE})")
        ok = False
    # cleaning invariants
    bad_time = df.filter("dropoff_datetime <= pickup_datetime").count()
    bad_fare = df.filter("fare_amount < 0").count()
    if bad_time or bad_fare:
        print(f"FAIL: {bad_time} reversed-time rows, {bad_fare} negative-fare rows survived")
        ok = False

    spark.stop()
    if ok:
        print(f"PASS: silver looks good ({n:,} clean, conformed rows)")
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
