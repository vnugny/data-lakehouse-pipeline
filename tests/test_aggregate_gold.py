"""Tests for the gold aggregations — exercises the real hourly_trips /
daily_revenue / zone_summary used by the job (not a re-implementation).

Input here is silver-shaped (conformed names, post-clean), because gold reads
silver. The old gold job grouped by `PULocationID`, a raw bronze name that
silver renames to `pickup_location_id` — these tests pin that contract.
"""
from datetime import date, datetime

import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, StringType, StructField, StructType,
    TimestampType,
)

from spark.jobs.aggregate_gold import (
    DAILY_COLUMNS,
    HOURLY_COLUMNS,
    ZONE_COLUMNS,
    daily_revenue,
    hourly_trips,
    zone_summary,
)

# Silver-shaped input: the subset of SILVER_COLUMNS the gold aggregations read.
SCHEMA = StructType([
    StructField("trip_id",             StringType()),
    StructField("pickup_datetime",     TimestampType()),
    StructField("dropoff_datetime",    TimestampType()),
    StructField("pickup_date",         DateType()),
    StructField("pickup_hour",         IntegerType()),
    StructField("trip_duration_mins",  DoubleType()),
    StructField("passenger_count",     IntegerType()),
    StructField("trip_distance",       DoubleType()),
    StructField("pickup_location_id",  IntegerType()),
    StructField("dropoff_location_id", IntegerType()),
    StructField("fare_amount",         DoubleType()),
    StructField("tip_amount",          DoubleType()),
    StructField("total_amount",        DoubleType()),
    StructField("tip_pct",             DoubleType()),
])


def make_row(**kw):
    defaults = dict(
        trip_id="t1",
        pickup_datetime=datetime(2024, 1, 15, 10, 0, 0),
        dropoff_datetime=datetime(2024, 1, 15, 10, 30, 0),
        pickup_date=date(2024, 1, 15),
        pickup_hour=10,
        trip_duration_mins=30.0,
        passenger_count=2,
        trip_distance=5.0,
        pickup_location_id=100,
        dropoff_location_id=200,
        fare_amount=20.0,
        tip_amount=4.0,
        total_amount=26.0,
        tip_pct=20.0,
    )
    return Row(**{**defaults, **kw})


@pytest.fixture
def silver(spark):
    def _make(rows):
        return spark.createDataFrame(rows, schema=SCHEMA)
    return _make


class TestHourlyTrips:
    def test_schema_matches_contract(self, spark, silver):
        assert hourly_trips(silver([make_row()])).columns == HOURLY_COLUMNS

    def test_groups_by_date_and_hour(self, spark, silver):
        rows = [
            make_row(trip_id="a", pickup_hour=10),
            make_row(trip_id="b", pickup_hour=10),
            make_row(trip_id="c", pickup_hour=11),
        ]
        out = {(r.pickup_hour, r.trip_count) for r in hourly_trips(silver(rows)).collect()}
        assert out == {(10, 2), (11, 1)}

    def test_separate_days_do_not_merge(self, spark, silver):
        rows = [
            make_row(trip_id="a", pickup_date=date(2024, 1, 15)),
            make_row(trip_id="b", pickup_date=date(2024, 1, 16)),
        ]
        assert hourly_trips(silver(rows)).count() == 2

    def test_aggregates_are_correct(self, spark, silver):
        rows = [
            make_row(trip_id="a", fare_amount=10.0, trip_distance=2.0,
                     passenger_count=1, trip_duration_mins=10.0, tip_pct=10.0),
            make_row(trip_id="b", fare_amount=20.0, trip_distance=4.0,
                     passenger_count=3, trip_duration_mins=20.0, tip_pct=20.0),
        ]
        r = hourly_trips(silver(rows)).collect()[0]
        assert r.trip_count         == 2
        assert r.total_passengers   == 4
        assert r.avg_fare           == 15.0
        assert r.total_fare         == 30.0
        assert r.avg_distance_miles == 3.0
        assert r.avg_duration_mins  == 15.0
        assert r.avg_tip_pct        == 15.0


class TestDailyRevenue:
    def test_schema_matches_contract(self, spark, silver):
        assert daily_revenue(silver([make_row()])).columns == DAILY_COLUMNS

    def test_revenue_uses_total_amount_not_fare(self, spark, silver):
        # Revenue is what the passenger paid (total_amount), not the metered
        # fare — confusing the two understates revenue by tips and tolls.
        rows = [make_row(trip_id="a", fare_amount=20.0, total_amount=26.0)]
        assert daily_revenue(silver(rows)).collect()[0].total_revenue == 26.0

    def test_rolls_up_by_day(self, spark, silver):
        rows = [
            make_row(trip_id="a", pickup_hour=10, total_amount=10.0),
            make_row(trip_id="b", pickup_hour=22, total_amount=15.0),
            make_row(trip_id="c", pickup_date=date(2024, 1, 16), total_amount=99.0),
        ]
        out = {(r.pickup_date, r.trip_count, r.total_revenue)
               for r in daily_revenue(silver(rows)).collect()}
        assert out == {(date(2024, 1, 15), 2, 25.0), (date(2024, 1, 16), 1, 99.0)}


class TestZoneSummary:
    def test_schema_matches_contract(self, spark, silver):
        assert zone_summary(silver([make_row()])).columns == ZONE_COLUMNS

    def test_groups_by_silver_pickup_location_id(self, spark, silver):
        rows = [
            make_row(trip_id="a", pickup_location_id=100),
            make_row(trip_id="b", pickup_location_id=100),
            make_row(trip_id="c", pickup_location_id=250),
        ]
        out = {(r.pickup_location_id, r.pickups)
               for r in zone_summary(silver(rows)).collect()}
        assert out == {(100, 2), (250, 1)}

    def test_averages_per_zone(self, spark, silver):
        rows = [
            make_row(trip_id="a", pickup_location_id=100, fare_amount=10.0, trip_distance=2.0),
            make_row(trip_id="b", pickup_location_id=100, fare_amount=30.0, trip_distance=6.0),
        ]
        r = zone_summary(silver(rows)).collect()[0]
        assert r.pickups            == 2
        assert r.avg_fare           == 20.0
        assert r.avg_distance_miles == 4.0


class TestGoldReadsSilverContract:
    def test_all_gold_inputs_exist_in_silver_columns(self):
        # Gold must only read columns silver actually publishes. This is the
        # exact breakage that killed the previous gold job.
        from spark.jobs.transform_silver import SILVER_COLUMNS

        needed = {
            "pickup_date", "pickup_hour", "passenger_count", "fare_amount",
            "trip_distance", "trip_duration_mins", "tip_pct", "total_amount",
            "pickup_location_id",
        }
        assert needed <= set(SILVER_COLUMNS)
