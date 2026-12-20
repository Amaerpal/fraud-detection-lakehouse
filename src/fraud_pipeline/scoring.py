"""Transparent rule based risk score (0-100).

A rules engine is used on purpose: every alert is explainable to an analyst.
The score columns are also a good baseline to compare an ML model against.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import (
    AMOUNT_OUTLIER_ZSCORE,
    HIGH_AMOUNT_THRESHOLD,
    MAX_PLAUSIBLE_SPEED_KMH,
    RISK_ALERT_THRESHOLD,
    RISK_CRITICAL_THRESHOLD,
    RISK_MEDIUM_THRESHOLD,
    VELOCITY_LIMIT,
)

RULE_WEIGHTS = {
    "rule_high_amount": 25,
    "rule_velocity": 25,
    "rule_amount_outlier": 20,
    "rule_impossible_travel": 30,
    "rule_night_ecom": 10,
}


def apply_rules(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("rule_high_amount", (F.col("amount") >= HIGH_AMOUNT_THRESHOLD).cast("int"))
        .withColumn("rule_velocity", (F.col("txn_count_window") > VELOCITY_LIMIT).cast("int"))
        .withColumn("rule_amount_outlier", (F.col("amount_zscore") >= AMOUNT_OUTLIER_ZSCORE).cast("int"))
        .withColumn(
            "rule_impossible_travel",
            (F.col("implied_speed_kmh") > MAX_PLAUSIBLE_SPEED_KMH).cast("int"),
        )
        .withColumn(
            "rule_night_ecom",
            ((F.col("is_night") == 1) & (F.col("channel") == "ECOM")).cast("int"),
        )
    )


def add_reason_codes(df: DataFrame) -> DataFrame:
    """Array of the rule names that fired, so an analyst sees why a row scored."""
    fired = [F.when(F.col(rule) == 1, F.lit(rule)) for rule in RULE_WEIGHTS]
    return df.withColumn("reason_codes", F.filter(F.array(*fired), lambda x: x.isNotNull()))


def add_risk_score(df: DataFrame) -> DataFrame:
    scored = add_reason_codes(apply_rules(df))
    total = sum((F.col(rule) * weight for rule, weight in RULE_WEIGHTS.items()), F.lit(0))
    scored = scored.withColumn("risk_score", F.least(total, F.lit(100)))
    return scored.withColumn(
        "risk_band",
        F.when(F.col("risk_score") >= RISK_CRITICAL_THRESHOLD, "CRITICAL")
        .when(F.col("risk_score") >= RISK_ALERT_THRESHOLD, "HIGH")
        .when(F.col("risk_score") >= RISK_MEDIUM_THRESHOLD, "MEDIUM")
        .otherwise("LOW"),
    ).withColumn("is_alert", (F.col("risk_score") >= RISK_ALERT_THRESHOLD).cast("int"))
