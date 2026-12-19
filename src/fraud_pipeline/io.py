"""Delta read/write helpers shared by the notebooks and jobs."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def write_delta(df: DataFrame, path: str, mode: str = "overwrite", partition_by=None) -> None:
    writer = df.write.format("delta").mode(mode).option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def upsert_delta(spark: SparkSession, df: DataFrame, path: str, key: str) -> None:
    """Idempotent MERGE so re-running a day does not create duplicates."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        write_delta(df, path, mode="overwrite")
        return
    target = DeltaTable.forPath(spark, path)
    (
        target.alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
