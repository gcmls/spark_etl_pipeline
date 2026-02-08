from __future__ import annotations

from pyspark.sql import DataFrame


def write_parquet_partitioned(df: DataFrame, path: str) -> None:
    (
        df.write
        .mode("overwrite")
        .partitionBy("event_date")
        .parquet(path)
    )
