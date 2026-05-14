from datetime import datetime

import pytest
from pyspark.sql import Row, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

SCHEMA = StructType([
    StructField("VendorID",          IntegerType()),
    StructField("pickup_datetime",   TimestampType()),
    StructField("dropoff_datetime",  TimestampType()),
    StructField("passenger_count",   IntegerType()),
    StructField("trip_distance",     DoubleType()),
    StructField("fare_amount",       DoubleType()),
    StructField("store_and_fwd_flag",StringType()),
    StructField("PULocationID",      IntegerType()),
    StructField("DOLocationID",      IntegerType()),
])


def make_row(**kwargs):
    defaults = dict(
        VendorID=1,
        pickup_datetime=datetime(2024, 1, 15, 10, 0, 0),
        dropoff_datetime=datetime(2024, 1, 15, 10, 30, 0),
        passenger_count=2,
        trip_distance=5.0,
        fare_amount=20.0,
        store_and_fwd_flag="N",
        PULocationID=100,
        DOLocationID=200,
    )
    return Row(**{**defaults, **kwargs})


def apply_silver_filters(spark, rows):
    df = spark.createDataFrame(rows, schema=SCHEMA)
    return (
        df.filter(F.col("pickup_datetime").isNotNull())
          .filter(F.col("dropoff_datetime") > F.col("pickup_datetime"))
          .filter(((F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60).between(1, 300))
          .filter(F.col("trip_distance").between(0.01, 500.0))
          .filter(F.col("fare_amount").between(0.0, 1000.0))
          .filter(F.col("passenger_count").between(1, 9))
    )


def test_valid_row_passes(spark):
    df = apply_silver_filters(spark, [make_row()])
    assert df.count() == 1


def test_negative_fare_dropped(spark):
    df = apply_silver_filters(spark, [make_row(fare_amount=-5.0)])
    assert df.count() == 0


def test_dropoff_before_pickup_dropped(spark):
    df = apply_silver_filters(spark, [make_row(
        pickup_datetime=datetime(2024, 1, 15, 10, 0),
        dropoff_datetime=datetime(2024, 1, 15, 9, 0),
    )])
    assert df.count() == 0


def test_zero_passengers_dropped(spark):
    df = apply_silver_filters(spark, [make_row(passenger_count=0)])
    assert df.count() == 0


def test_excessive_distance_dropped(spark):
    df = apply_silver_filters(spark, [make_row(trip_distance=600.0)])
    assert df.count() == 0


def test_trip_duration_computed(spark):
    rows = [make_row()]
    df = spark.createDataFrame(rows, schema=SCHEMA)
    df = df.withColumn(
        "trip_duration_mins",
        (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60,
    )
    result = df.select("trip_duration_mins").collect()[0][0]
    assert result == pytest.approx(30.0)
