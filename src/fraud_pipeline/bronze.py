"""Bronze layer: land raw files as-is and add ingestion metadata."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schemas import RAW_TRANSACTION_SCHEMA


def read_raw_transactions(spark: SparkSession, path: str) -> DataFrame:
    """Read CSV drops with an explicit all-string schema.

    PERMISSIVE mode keeps malformed rows; they are routed to quarantine in silver.
    """
    return (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(RAW_TRANSACTION_SCHEMA)
        .csv(path)
    )


def add_ingestion_metadata(df: DataFrame, source_system: str = "payment_gateway") -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit(source_system))
        .withColumn("_source_file", F.input_file_name())
    )
