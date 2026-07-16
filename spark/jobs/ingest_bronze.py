"""
Ingest NYC TLC Yellow Taxi trips → bronze Delta table.

Two sources:
    --download   fetch the real month from the TLC CDN (default)
    --synthetic  generate TLC-shaped sample data (no network — CI/offline/demo)

Spark cannot read an https:// URL directly, so the real path downloads the
parquet to a local temp file first, then reads it.

Usage:
    spark-submit spark/jobs/ingest_bronze.py --year 2024 --month 1 --synthetic
    spark-submit spark/jobs/ingest_bronze.py --year 2024 --month 1 --download

Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
"""
import argparse
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import DataFrame, SparkSession, functions as F

from spark.utils.config import bronze_path
from spark.utils.sample_data import generate_sample_trips
from spark.utils.spark_session import get_spark

SOURCE_URL_TEMPLATE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_{year}-{month:02d}.parquet"
)


def read_source(spark: SparkSession, year: int, month: int, synthetic: bool, rows: int) -> DataFrame:
    if synthetic:
        print(f"Generating {rows:,} synthetic trips for {year}-{month:02d}")
        return generate_sample_trips(spark, year, month, n=rows)

    import requests
    url = SOURCE_URL_TEMPLATE.format(year=year, month=month)
    print(f"Downloading: {url}")
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        resp = requests.get(url, stream=True, timeout=120)
        resp.raise_for_status()
        for chunk in resp.iter_content(chunk_size=1 << 20):
            tmp.write(chunk)
        tmp_path = tmp.name
    return spark.read.parquet(tmp_path)


def run(year: int, month: int, synthetic: bool, rows: int) -> None:
    spark = get_spark("bronze-nyc-taxi-ingest")

    df = (
        read_source(spark, year, month, synthetic, rows)
        .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_year", F.lit(year))
        .withColumn("_source_month", F.lit(month))
    )

    target = f"{bronze_path()}/year={year}/month={month:02d}"
    n = df.count()
    print(f"Writing {n:,} rows → {target}")
    (
        df.write.format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .save(target)
    )
    print("Bronze ingest complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year",  type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    src = parser.add_mutually_exclusive_group()
    src.add_argument("--download",  action="store_true", help="fetch the real TLC month (default)")
    src.add_argument("--synthetic", action="store_true", help="generate sample data, no network")
    parser.add_argument("--rows", type=int, default=5000, help="synthetic row count")
    args = parser.parse_args()
    run(args.year, args.month, synthetic=args.synthetic, rows=args.rows)
