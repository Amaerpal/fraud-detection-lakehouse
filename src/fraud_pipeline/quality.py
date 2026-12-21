"""Lightweight data quality checks that fail the job loudly."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import MAX_NULL_RATE, QUARANTINE_RATIO_LIMIT


class DataQualityError(RuntimeError):
    pass


def null_rate(df: DataFrame, columns) -> dict[str, float]:
    total = df.count()
    if total == 0:
        return {c: 0.0 for c in columns}
    row = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columns]).first()
    return {c: (row[c] or 0) / total for c in columns}


def assert_unique(df: DataFrame, key: str) -> None:
    dupes = df.groupBy(key).count().filter("count > 1").count()
    if dupes:
        raise DataQualityError(f"{dupes} duplicate values found for key '{key}'")


def assert_max_null_rate(df: DataFrame, columns, limit: float = MAX_NULL_RATE) -> None:
    for col, rate in null_rate(df, columns).items():
        if rate > limit:
            raise DataQualityError(f"Null rate {rate:.2%} on '{col}' exceeds {limit:.2%}")


def assert_min_rows(df: DataFrame, minimum: int, name: str = "input") -> int:
    """Fail loudly when a feed arrives empty or short instead of passing every check.

    Without this an empty drop flows through: the quarantine ratio has no rows to
    divide, so it passes, and the job reports success having written nothing.
    Returns the row count so callers can log it without a second scan.
    """
    rows = df.count()
    if rows < minimum:
        raise DataQualityError(f"{name} has {rows} rows, expected at least {minimum}")
    return rows


def assert_quarantine_ratio(total: int, quarantined: int, limit: float = QUARANTINE_RATIO_LIMIT) -> None:
    if total and quarantined / total > limit:
        raise DataQualityError(
            f"Quarantine ratio {quarantined / total:.2%} exceeds {limit:.2%}; check the upstream feed"
        )
