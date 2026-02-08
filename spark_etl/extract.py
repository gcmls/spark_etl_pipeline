from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def read_events_csv(spark, path: str) -> DataFrame:
    df = (
        spark.read
        .option("header", True)
        .csv(path)
    )
    return df
