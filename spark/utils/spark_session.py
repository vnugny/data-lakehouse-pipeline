import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from spark.utils.config import lakehouse_root


def get_spark(app_name: str, root: str | None = None) -> SparkSession:
    """Delta-enabled SparkSession.

    S3A/MinIO config is only applied when the warehouse root is an `s3a://`
    path, so local runs (LAKEHOUSE_ROOT=/tmp/...) don't need Hadoop-AWS.
    `configure_spark_with_delta_pip` puts the Delta JARs on the classpath when
    the session is launched from Python (tests, `python job.py`); under
    spark-submit the cluster image supplies them and this is a harmless no-op.
    """
    root = root or lakehouse_root()

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
    )

    if root.startswith("s3a://"):
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"))
            .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )

    return configure_spark_with_delta_pip(builder).getOrCreate()
