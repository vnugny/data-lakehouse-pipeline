"""End-to-end assertion for a local medallion run: reads the silver and gold
Delta tables and fails loudly if they're empty, mis-shaped, or contain rows the
cleaning stage should have dropped. Used by `make verify-local` and CI.

This is the check that the pipeline actually *ran*, as opposed to the unit tests
which only prove the transforms are correct in isolation.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))

from spark.jobs.aggregate_gold import DAILY_COLUMNS, HOURLY_COLUMNS, ZONE_COLUMNS
from spark.jobs.transform_silver import SILVER_COLUMNS
from spark.utils.config import gold_path, silver_path
from spark.utils.spark_session import get_spark

YEAR, MONTH = 2024, 1
LINEAGE = ["_transformed_at", "_source_year", "_source_month"]

GOLD_TABLES = {
    "hourly_trips":  HOURLY_COLUMNS,
    "daily_revenue": DAILY_COLUMNS,
    "zone_summary":  ZONE_COLUMNS,
}


def _check_silver(spark) -> bool:
    df = spark.read.format("delta").load(f"{silver_path()}/year={YEAR}/month={MONTH:02d}")
    n = df.count()
    print(f"\nsilver rows: {n:,}")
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
    return ok


def _check_gold(spark) -> bool:
    ok = True
    for name, columns in GOLD_TABLES.items():
        try:
            df = spark.read.format("delta").load(f"{gold_path()}/{name}")
        except Exception as exc:
            print(f"FAIL: gold/{name} unreadable — {type(exc).__name__}: {exc}")
            ok = False
            continue

        n = df.count()
        print(f"gold/{name}: {n:,} rows  {df.columns}")
        if n == 0:
            print(f"FAIL: gold/{name} is empty")
            ok = False
        if df.columns != columns + ["_aggregated_at"]:
            print(f"FAIL: gold/{name} unexpected schema (want {columns + ['_aggregated_at']})")
            ok = False
    if not ok:
        return ok

    silver = spark.read.format("delta").load(f"{silver_path()}/year={YEAR}/month={MONTH:02d}")
    hourly = spark.read.format("delta").load(f"{gold_path()}/hourly_trips")

    # An aggregate can't have more rows than its source grain.
    if hourly.count() > silver.count():
        print("FAIL: hourly_trips has more rows than silver — aggregation is not grouping")
        ok = False

    # Gold trip counts must reconcile to silver, or the numbers BI reads are wrong.
    silver_n = silver.count()
    hourly_n = hourly.selectExpr("sum(trip_count) as n").collect()[0]["n"]
    daily_n  = (spark.read.format("delta").load(f"{gold_path()}/daily_revenue")
                .selectExpr("sum(trip_count) as n").collect()[0]["n"])
    zone_n   = (spark.read.format("delta").load(f"{gold_path()}/zone_summary")
                .selectExpr("sum(pickups) as n").collect()[0]["n"])
    print(f"\nreconciliation — silver: {silver_n:,}  hourly: {hourly_n:,}  "
          f"daily: {daily_n:,}  zone: {zone_n:,}")
    if not (silver_n == hourly_n == daily_n == zone_n):
        print("FAIL: gold trip counts do not reconcile to silver")
        ok = False

    return ok


def main() -> int:
    spark = get_spark("verify-local")
    ok = _check_silver(spark)
    ok = _check_gold(spark) and ok
    spark.stop()

    if ok:
        print("\nPASS: silver + gold look good (clean, conformed, reconciled)")
        return 0
    print("\nFAIL: see above")
    return 1


if __name__ == "__main__":
    sys.exit(main())
