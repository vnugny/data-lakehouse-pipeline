"""Tests for the synthetic generator and its round-trip through silver cleaning."""
from spark.jobs.transform_silver import clean_and_conform
from spark.utils.sample_data import generate_sample_trips


def _rename_ingest(df):
    """Mirror the tpep_* rename ingest_bronze applies before silver sees the data."""
    return (
        df.withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
          .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
    )


def test_generator_raw_schema(spark):
    df = generate_sample_trips(spark, 2024, 1, n=50, dirty_frac=0.0)
    assert df.count() == 50
    assert {"VendorID", "tpep_pickup_datetime", "PULocationID"}.issubset(set(df.columns))


def test_clean_rows_survive_silver(spark):
    df = _rename_ingest(generate_sample_trips(spark, 2024, 1, n=200, dirty_frac=0.0))
    assert clean_and_conform(df).count() == 200


def test_dirty_rows_are_dropped(spark):
    df = _rename_ingest(generate_sample_trips(spark, 2024, 1, n=100, dirty_frac=1.0))
    assert clean_and_conform(df).count() == 0
