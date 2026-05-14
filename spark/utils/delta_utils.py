from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def upsert(spark: SparkSession, df: DataFrame, path: str, merge_keys: list[str]) -> None:
    """Merge-on-write upsert into a Delta table. Creates the table if it doesn't exist."""
    if DeltaTable.isDeltaTable(spark, path):
        dt = DeltaTable.forPath(spark, path)
        condition = " AND ".join(f"target.{k} = source.{k}" for k in merge_keys)
        dt.alias("target").merge(
            df.alias("source"), condition
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        df.write.format("delta").mode("overwrite").save(path)


def optimize(spark: SparkSession, path: str, z_order_cols: list[str] | None = None) -> None:
    z_order = f"ZORDER BY ({', '.join(z_order_cols)})" if z_order_cols else ""
    spark.sql(f"OPTIMIZE delta.`{path}` {z_order}")


def vacuum(spark: SparkSession, path: str, retain_hours: int = 168) -> None:
    spark.sql(f"VACUUM delta.`{path}` RETAIN {retain_hours} HOURS")
