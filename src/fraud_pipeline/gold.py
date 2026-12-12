"""Gold layer: star schema and aggregates for Power BI."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def build_fact_transactions(scored: DataFrame) -> DataFrame:
    return scored.select(
        "transaction_id",
        F.date_format("event_date", "yyyyMMdd").cast("int").alias("date_key"),
        "customer_id",
        "merchant_id",
        "card_id",
        "channel",
        "country",
        "currency",
        "amount",
        "event_time",
        "txn_count_window",
        "amount_zscore",
        "implied_speed_kmh",
        "risk_score",
        "risk_band",
        "is_alert",
        "reason_codes",
        F.col("is_fraud_label").alias("is_confirmed_fraud"),
    )


def build_dim_customer(silver: DataFrame) -> DataFrame:
    return silver.groupBy("customer_id").agg(
        F.min("event_time").alias("first_seen_at"),
        F.max("event_time").alias("last_seen_at"),
        F.countDistinct("card_id").alias("card_count"),
        F.round(F.avg("amount"), 2).alias("avg_amount"),
    )


def build_dim_merchant(silver: DataFrame) -> DataFrame:
    """One row per merchant, with the category it is seen with most often.

    `F.first` is not deterministic, so a full gold rebuild could flip a merchant's
    category between runs and move its rows on the Power BI report. Taking the most
    common category, ties broken alphabetically, keeps the dimension stable.
    """
    ranked = silver.groupBy("merchant_id", "merchant_category").agg(F.count("*").alias("_n"))
    ranked = ranked.withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("merchant_id").orderBy(F.col("_n").desc(), F.col("merchant_category").asc())
        ),
    )
    best = ranked.filter("_rn = 1").select("merchant_id", "merchant_category")
    countries = silver.groupBy("merchant_id").agg(
        F.countDistinct("country").alias("country_count")
    )
    return best.join(countries, "merchant_id")


def build_dim_date(spark: SparkSession, start: str, end: str) -> DataFrame:
    days = spark.sql(
        f"SELECT explode(sequence(to_date('{start}'), to_date('{end}'), interval 1 day)) AS date"
    )
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofweek("date").alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.when(F.dayofweek("date").isin(1, 7), True).otherwise(False).alias("is_weekend"),
    )


def build_daily_fraud_summary(fact: DataFrame) -> DataFrame:
    return fact.groupBy("date_key", "channel", "country").agg(
        F.count("*").alias("txn_count"),
        F.round(F.sum("amount"), 2).alias("txn_amount"),
        F.sum("is_alert").alias("alert_count"),
        F.sum("is_confirmed_fraud").alias("confirmed_fraud_count"),
        F.round(F.sum(F.when(F.col("is_confirmed_fraud") == 1, F.col("amount")).otherwise(0.0)), 2).alias(
            "confirmed_fraud_amount"
        ),
        F.round(F.avg("risk_score"), 2).alias("avg_risk_score"),
    )
