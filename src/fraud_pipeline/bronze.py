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


def header_columns(spark: SparkSession, path: str) -> set[str]:
    """Column names in the CSV headers under `path`, read without scanning the rows."""
    jvm = spark.sparkContext._jvm
    filesystem = jvm.org.apache.hadoop.fs.Path(path).getFileSystem(
        spark.sparkContext._jsc.hadoopConfiguration()
    )
    names: set[str] = set()
    listing = filesystem.listFiles(jvm.org.apache.hadoop.fs.Path(path), True)
    while listing.hasNext():
        status = listing.next()
        filename = status.getPath().getName()
        if not filename.endswith(".csv"):
            continue
        stream = filesystem.open(status.getPath())
        try:
            reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
            header = reader.readLine()
        finally:
            stream.close()
        if header:
            names.update(column.strip() for column in header.split(","))
    return names


def unknown_columns(spark: SparkSession, path: str) -> list[str]:
    """Header columns bronze has no place for.

    An explicit schema means a new upstream column is dropped without complaint, so the
    docstring promise that drift is visible needs this check to hold it up. Call it from
    the ingest notebook; it reads only the header line, not the data.
    """
    known = {field.name for field in RAW_TRANSACTION_SCHEMA.fields}
    return sorted(header_columns(spark, path) - known)


def add_ingestion_metadata(df: DataFrame, source_system: str = "payment_gateway") -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit(source_system))
        .withColumn("_source_file", F.input_file_name())
    )
