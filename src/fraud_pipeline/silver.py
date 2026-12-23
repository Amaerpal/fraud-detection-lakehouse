"""Silver layer: typed, validated, de-duplicated transactions."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .schemas import VALID_CHANNELS, VALID_CURRENCIES


def cast_types(df: DataFrame) -> DataFrame:
    return (
        # Keep the label as it arrived: the cast below turns an unparseable value into
        # null, and validation needs to see the original to tell "no label" from "bad label".
        df.withColumn("_label_raw", F.trim("is_fraud_label"))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("latitude", F.col("latitude").cast("double"))
        .withColumn("longitude", F.col("longitude").cast("double"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("is_fraud_label", F.col("is_fraud_label").cast("int"))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("channel", F.upper(F.trim("channel")))
        .withColumn("country", F.upper(F.trim("country")))
    )


def validation_failure_reason() -> F.Column:
    """First failing rule wins; null means the row is valid."""
    return (
        F.when(F.col("transaction_id").isNull() | (F.trim("transaction_id") == ""), "missing_transaction_id")
        .when(F.col("card_id").isNull(), "missing_card_id")
        .when(F.col("event_time").isNull(), "invalid_event_time")
        .when(F.col("amount").isNull() | (F.col("amount") <= 0), "invalid_amount")
        .when(~F.col("currency").isin(VALID_CURRENCIES), "unsupported_currency")
        .when(~F.col("channel").isin(VALID_CHANNELS), "unsupported_channel")
        .when(
            F.col("latitude").isNotNull() & ~F.col("latitude").between(-90, 90),
            "latitude_out_of_range",
        )
        .when(
            F.col("longitude").isNotNull() & ~F.col("longitude").between(-180, 180),
            "longitude_out_of_range",
        )
        # The label is optional (unsettled transactions have none), but a value that
        # is present and not 0 or 1 would silently become null in the cast and quietly
        # distort every precision and recall number built on it.
        .when(
            (F.col("_label_raw") != "") & ~F.col("_label_raw").isin("0", "1"),
            "invalid_fraud_label",
        )
    )


def split_valid_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    flagged = df.withColumn("_failure_reason", validation_failure_reason())
    valid = flagged.filter(F.col("_failure_reason").isNull()).drop("_failure_reason", "_label_raw")
    invalid = flagged.filter(F.col("_failure_reason").isNotNull()).drop("_label_raw")
    return valid, invalid


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep the most recently ingested record per transaction_id.

    `_ingested_at` is the same timestamp for every row of one ingest, so rows that
    arrived together need a second key. Falling back to `_source_file` makes the
    winner the later file instead of whichever row Spark happened to read last.
    """
    order = [F.col("_ingested_at").desc()]
    if "_source_file" in df.columns:
        order.append(F.col("_source_file").desc_nulls_last())
    w = Window.partitionBy("transaction_id").orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def build_silver(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = cast_types(bronze)
    valid, invalid = split_valid_invalid(typed)
    clean = deduplicate(valid).withColumn("event_date", F.to_date("event_time"))
    return clean, invalid
