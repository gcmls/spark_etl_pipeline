from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path

from pyspark.sql import SparkSession

from .extract import read_events_csv
from .transform import enforce_schema, deduplicate, aggregate_daily
from .quality import check_not_null, check_unique, check_non_negative
from .load import write_parquet_partitioned


@dataclass(frozen=True)
class PipelineConfig:
    raw_path: str
    curated_path: str


def run(spark: SparkSession, cfg: PipelineConfig) -> dict:
    raw = read_events_csv(spark, cfg.raw_path)
    df = enforce_schema(raw)
    df = deduplicate(df)
    daily = aggregate_daily(df)

    checks = []
    checks.extend(check_not_null(daily, ["event_date", "user_id"]))
    checks.append(check_unique(daily, ["event_date", "user_id"]))
    checks.append(check_non_negative(daily, "revenue"))

    passed = all(c.passed for c in checks)
    if not passed:
        details = {c.name: {"passed": c.passed, "details": c.details} for c in checks}
        raise RuntimeError(f"data quality checks failed: {json.dumps(details, indent=2)}")

    write_parquet_partitioned(daily, cfg.curated_path)

    return {
        "rows": int(daily.count()),
        "checks": [c.__dict__ for c in checks],
        "curated_path": cfg.curated_path,
    }


def load_config(path: str | Path) -> PipelineConfig:
    obj = json.loads(Path(path).read_text(encoding="utf-8"))
    return PipelineConfig(raw_path=obj["raw_path"], curated_path=obj["curated_path"])
