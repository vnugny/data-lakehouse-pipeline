"""Tests for the silver clean/conform transform — exercises the real
clean_and_conform() used by the job (not a re-implementation of it)."""
from datetime import datetime

import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    DoubleType, IntegerType, StructField, StructType, TimestampType,
)

from spark.jobs.transform_silver import SILVER_COLUMNS, clean_and_conform

# Bronze-shaped input (raw column names, post-ingest rename of tpep_*)
SCHEMA = StructType([
    StructField("VendorID",          IntegerType()),
    StructField("pickup_datetime",   TimestampType()),
    StructField("dropoff_datetime",  TimestampType()),
    StructField("passenger_count",   IntegerType()),
    StructField("trip_distance",     DoubleType()),
    StructField("fare_amount",       DoubleType()),
    StructField("tip_amount",        DoubleType()),
    StructField("total_amount",      DoubleType()),
    StructField("payment_type",      IntegerType()),
    StructField("PULocationID",      IntegerType()),
    StructField("DOLocationID",      IntegerType()),
])


def make_row(**kw):
    defaults = dict(
        VendorID=1,
        pickup_datetime=datetime(2024, 1, 15, 10, 0, 0),
        dropoff_datetime=datetime(2024, 1, 15, 10, 30, 0),
        passenger_count=2, trip_distance=5.0, fare_amount=20.0,
        tip_amount=4.0, total_amount=26.0, payment_type=1,
        PULocationID=100, DOLocationID=200,
    )
    return Row(**{**defaults, **kw})


def silver(spark, rows):
    return clean_and_conform(spark.createDataFrame(rows, schema=SCHEMA))


class TestCleaning:
    def test_valid_row_passes(self, spark):
        assert silver(spark, [make_row()]).count() == 1

    def test_negative_fare_dropped(self, spark):
        assert silver(spark, [make_row(fare_amount=-5.0)]).count() == 0

    def test_dropoff_before_pickup_dropped(self, spark):
        assert silver(spark, [make_row(dropoff_datetime=datetime(2024, 1, 15, 9, 0))]).count() == 0

    def test_zero_passengers_dropped(self, spark):
        assert silver(spark, [make_row(passenger_count=0)]).count() == 0

    def test_excessive_distance_dropped(self, spark):
        assert silver(spark, [make_row(trip_distance=600.0)]).count() == 0

    def test_exact_duplicates_collapsed(self, spark):
        assert silver(spark, [make_row(), make_row()]).count() == 1


class TestConformAndEnrich:
    def test_output_schema(self, spark):
        assert silver(spark, [make_row()]).columns == SILVER_COLUMNS

    def test_derived_and_enriched_values(self, spark):
        r = silver(spark, [make_row()]).collect()[0]
        assert r["trip_duration_mins"] == pytest.approx(30.0)
        assert r["pickup_hour"] == 10
        assert r["vendor_id"] == 1                      # renamed from VendorID
        assert r["pickup_location_id"] == 100           # renamed from PULocationID
        assert r["payment_type_desc"] == "Credit card"
        assert r["tip_pct"] == pytest.approx(20.0)       # 4 / 20 * 100
        assert len(r["trip_id"]) == 64                   # sha2-256 surrogate key

    def test_trip_id_stable_and_unique(self, spark):
        a = silver(spark, [make_row(PULocationID=100)]).collect()[0]["trip_id"]
        b = silver(spark, [make_row(PULocationID=100)]).collect()[0]["trip_id"]
        c = silver(spark, [make_row(PULocationID=101)]).collect()[0]["trip_id"]
        assert a == b       # deterministic for the same natural key
        assert a != c       # different key → different id
