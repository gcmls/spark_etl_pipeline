from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T


def enforce_schema(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("user_id", F.col("user_id").cast(T.StringType()))
        .withColumn("session_id", F.col("session_id").cast(T.StringType()))
        .withColumn("event_name", F.col("event_name").cast(T.StringType()))
        .withColumn("value", F.col("value").cast(T.DoubleType()))
    )


def deduplicate(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["event_time", "user_id", "session_id", "event_name"])


def aggregate_daily(df: DataFrame) -> DataFrame:
    # session level aggregates
    sessions = (
        df.groupBy("event_date", "user_id", "session_id")
        .agg(
            F.count("*").alias("events_in_session"),
            F.sum(F.when(F.col("event_name") == F.lit("purchase"), F.coalesce(F.col("value"), F.lit(0.0))).otherwise(F.lit(0.0))).alias("purchase_value"),
        )
    )

    daily_user = (
        sessions.groupBy("event_date", "user_id")
        .agg(
            F.countDistinct("session_id").alias("sessions"),
            F.sum("events_in_session").alias("events"),
            F.sum("purchase_value").alias("revenue"),
            F.avg("events_in_session").alias("avg_events_per_session"),
        )
    )

    return daily_user
