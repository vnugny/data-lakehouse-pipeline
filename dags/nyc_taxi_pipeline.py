"""
NYC Taxi end-to-end pipeline DAG.

Schedule: monthly, runs on the 5th of each month for the previous month.
Stages: ingest_bronze → transform_silver → aggregate_gold → dbt_run → dbt_test

Spark owns bronze → silver → gold (Delta). dbt then models the gold tables for
BI; see the README for the current state of the dbt leg.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

SPARK_CONN_ID = "spark_default"
SPARK_MASTER  = "spark://spark-master:7077"

DELTA_JARS = ",".join([
    "/opt/bitnami/spark/jars/delta-spark_2.12-3.1.0.jar",
    "/opt/bitnami/spark/jars/delta-storage-3.1.0.jar",
    "/opt/bitnami/spark/jars/hadoop-aws-3.3.4.jar",
    "/opt/bitnami/spark/jars/aws-java-sdk-bundle-1.12.262.jar",
])

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="nyc_taxi_pipeline",
    description="NYC Taxi bronze → silver → gold → dbt",
    schedule="0 6 5 * *",         # 06:00 on the 5th of every month
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "nyc-taxi", "batch"],
) as dag:

    # Templated year/month derived from the logical execution date
    YEAR  = "{{ data_interval_start.year }}"
    MONTH = "{{ data_interval_start.month }}"

    ingest_bronze = SparkSubmitOperator(
        task_id="ingest_bronze",
        application="/opt/airflow/dags/../spark/jobs/ingest_bronze.py",
        conn_id=SPARK_CONN_ID,
        application_args=["--year", YEAR, "--month", MONTH],
        jars=DELTA_JARS,
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        },
        name=f"bronze-nyc-taxi-{YEAR}-{MONTH}",
    )

    transform_silver = SparkSubmitOperator(
        task_id="transform_silver",
        application="/opt/airflow/dags/../spark/jobs/transform_silver.py",
        conn_id=SPARK_CONN_ID,
        application_args=["--year", YEAR, "--month", MONTH],
        jars=DELTA_JARS,
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        },
        name=f"silver-nyc-taxi-{YEAR}-{MONTH}",
    )

    aggregate_gold = SparkSubmitOperator(
        task_id="aggregate_gold",
        application="/opt/airflow/dags/../spark/jobs/aggregate_gold.py",
        conn_id=SPARK_CONN_ID,
        application_args=["--year", YEAR, "--month", MONTH],
        jars=DELTA_JARS,
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        },
        name=f"gold-nyc-taxi-{YEAR}-{MONTH}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt run --profiles-dir . --target local --vars "
            f"'{{year: {YEAR}, month: {MONTH}}}'"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt test --profiles-dir . --target local"
        ),
    )

    ingest_bronze >> transform_silver >> aggregate_gold >> dbt_run >> dbt_test
