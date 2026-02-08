from __future__ import annotations

from pyspark.sql import SparkSession


def build_spark(app_name: str = "spark_etl_pipeline") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
