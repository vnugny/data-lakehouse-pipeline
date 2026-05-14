"""
Ingest NYC TLC Yellow Taxi parquet files → bronze Delta table.

Usage:
    spark-submit spark/jobs/ingest_bronze.py --year 2024 --month 1

Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
Schema: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from spark.utils.spark_session import get_spark

BRONZE_PATH = "s3a://bronze/nyc_taxi/yellow"
SOURCE_URL_TEMPLATE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_{year}-{month:02d}.parquet"
)


def run(year: int, month: int) -> None:
    spark = get_spark("bronze-nyc-taxi-ingest")

    url = SOURCE_URL_TEMPLATE.format(year=year, month=month)
    print(f"Ingesting: {url}")

    df = (
        spark.read.parquet(url)
        .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
    )

    # Add ingestion metadata
    from pyspark.sql import functions as F
    df = (
        df.withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_year", F.lit(year))
          .withColumn("_source_month", F.lit(month))
    )

    partition_path = f"{BRONZE_PATH}/year={year}/month={month:02d}"
    print(f"Writing {df.count():,} rows → {partition_path}")

    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .save(partition_path)
    )
    print("Done.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year",  type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    args = parser.parse_args()
    run(args.year, args.month)
