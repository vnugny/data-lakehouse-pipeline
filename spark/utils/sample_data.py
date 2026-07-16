"""Synthetic NYC-TLC-shaped yellow-taxi trips.

Generates a DataFrame with the *raw* TLC column names (tpep_pickup_datetime,
VendorID, PULocationID, …) so it flows through the exact same ingest path as a
real downloaded parquet file. Lets the pipeline run with no network and no
200 MB download — used by `ingest_bronze --synthetic`, tests, and CI.

Deliberately seeds a few dirty rows (bad fares, zero passengers, reversed
timestamps) so the silver cleaning stage has something to actually drop.
"""
import random
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

RAW_SCHEMA = StructType([
    StructField("VendorID",              IntegerType()),
    StructField("tpep_pickup_datetime",  TimestampType()),
    StructField("tpep_dropoff_datetime", TimestampType()),
    StructField("passenger_count",       IntegerType()),
    StructField("trip_distance",         DoubleType()),
    StructField("RatecodeID",            IntegerType()),
    StructField("store_and_fwd_flag",    StringType()),
    StructField("PULocationID",          IntegerType()),
    StructField("DOLocationID",          IntegerType()),
    StructField("payment_type",          IntegerType()),
    StructField("fare_amount",           DoubleType()),
    StructField("extra",                 DoubleType()),
    StructField("mta_tax",               DoubleType()),
    StructField("tip_amount",            DoubleType()),
    StructField("tolls_amount",          DoubleType()),
    StructField("improvement_surcharge", DoubleType()),
    StructField("total_amount",          DoubleType()),
    StructField("congestion_surcharge",  DoubleType()),
    StructField("airport_fee",           DoubleType()),
])

ZONES = [161, 162, 163, 237, 236, 142, 141, 48, 79, 107, 90, 68, 170, 186, 132]


def _clean_row(pickup: datetime) -> tuple:
    dur = random.randint(2, 45)
    dropoff = pickup + timedelta(minutes=dur)
    distance = round(random.lognormvariate(0.9, 0.6), 2)
    fare = round(3.0 + distance * 2.5 + random.uniform(-1, 2), 2)
    tip = round(fare * random.uniform(0, 0.3), 2) if random.random() > 0.3 else 0.0
    return (
        random.choice([1, 2]), pickup, dropoff,
        random.choices([1, 2, 3, 4], weights=[60, 20, 12, 8])[0],
        max(distance, 0.1), 1, "N",
        random.choice(ZONES), random.choice(ZONES),
        random.choice([1, 1, 1, 2]),
        max(fare, 0.01), 1.0, 0.5, tip, 0.0, 0.3,
        round(max(fare, 0.01) + tip + 1.8, 2), 2.5, 0.0,
    )


def _dirty_row(pickup: datetime) -> tuple:
    """A row that silver should drop (one of several defects)."""
    base = list(_clean_row(pickup))
    defect = random.choice(["neg_fare", "zero_pax", "reversed", "huge_distance"])
    if defect == "neg_fare":
        base[10] = -5.0
    elif defect == "zero_pax":
        base[3] = 0
    elif defect == "reversed":
        base[2] = base[1] - timedelta(minutes=10)   # dropoff before pickup
    elif defect == "huge_distance":
        base[4] = 900.0
    return tuple(base)


def generate_sample_trips(
    spark: SparkSession, year: int, month: int, n: int = 5000, dirty_frac: float = 0.08,
):
    """Return a raw-schema DataFrame of `n` trips within the given month."""
    start = datetime(year, month, 1)
    rows = []
    for _ in range(n):
        pickup = start + timedelta(
            days=random.randint(0, 27), hours=random.randint(0, 23), minutes=random.randint(0, 59),
        )
        rows.append(_dirty_row(pickup) if random.random() < dirty_frac else _clean_row(pickup))
    return spark.createDataFrame(rows, schema=RAW_SCHEMA)
