from __future__ import annotations

from dataclasses import dataclass
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class QualityResult:
    name: str
    passed: bool
    details: str


def check_not_null(df: DataFrame, cols: list[str]) -> list[QualityResult]:
    results = []
    for c in cols:
        n = df.filter(F.col(c).isNull()).count()
        results.append(QualityResult(name=f"not_null:{c}", passed=(n == 0), details=f"nulls={n}"))
    return results


def check_unique(df: DataFrame, cols: list[str]) -> QualityResult:
    total = df.count()
    distinct = df.select(*cols).distinct().count()
    return QualityResult(name=f"unique:{','.join(cols)}", passed=(total == distinct), details=f"total={total} distinct={distinct}")


def check_non_negative(df: DataFrame, col: str) -> QualityResult:
    n = df.filter(F.col(col) < 0).count()
    return QualityResult(name=f"non_negative:{col}", passed=(n == 0), details=f"negatives={n}")
