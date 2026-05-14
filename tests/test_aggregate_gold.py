from datetime import date, datetime

from pyspark.sql import Row, functions as F
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, StructField, StructType, TimestampType,
)

SCHEMA = StructType([
    StructField("pickup_date",       DateType()),
    StructField("pickup_hour",       IntegerType()),
    StructField("fare_amount",       DoubleType()),
    StructField("trip_distance",     DoubleType()),
    StructField("trip_duration_mins",DoubleType()),
    StructField("passenger_count",   IntegerType()),
])


def test_hourly_aggregation_counts(spark):
    rows = [
        Row(pickup_date=date(2024, 1, 1), pickup_hour=9, fare_amount=10.0, trip_distance=2.0, trip_duration_mins=15.0, passenger_count=1),
        Row(pickup_date=date(2024, 1, 1), pickup_hour=9, fare_amount=20.0, trip_distance=4.0, trip_duration_mins=25.0, passenger_count=2),
        Row(pickup_date=date(2024, 1, 1), pickup_hour=10, fare_amount=15.0, trip_distance=3.0, trip_duration_mins=20.0, passenger_count=1),
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA)

    hourly = (
        df.groupBy("pickup_date", "pickup_hour")
          .agg(F.count("*").alias("trip_count"), F.avg("fare_amount").alias("avg_fare"))
    )

    hour_9 = hourly.filter(F.col("pickup_hour") == 9).collect()[0]
    assert hour_9["trip_count"] == 2
    assert hour_9["avg_fare"] == 15.0

    assert hourly.count() == 2


def test_daily_revenue_sum(spark):
    rows = [
        Row(pickup_date=date(2024, 1, 1), pickup_hour=9,  fare_amount=10.0, trip_distance=2.0, trip_duration_mins=10.0, passenger_count=1),
        Row(pickup_date=date(2024, 1, 1), pickup_hour=10, fare_amount=30.0, trip_distance=5.0, trip_duration_mins=20.0, passenger_count=1),
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA)
    daily = df.groupBy("pickup_date").agg(F.sum("fare_amount").alias("total_revenue"))
    result = daily.collect()[0]["total_revenue"]
    assert result == 40.0
