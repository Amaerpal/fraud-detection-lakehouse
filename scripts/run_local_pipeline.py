"""Run the full medallion flow in memory against local CSV data.

This is a smoke test for developers without a Databricks workspace: it reads the
synthetic CSV feed, runs bronze -> silver -> features -> scoring -> gold, and
prints a summary. Delta writes are skipped on purpose; use --out to keep the
scored output as parquet.

Usage:
    PYTHONPATH=src python scripts/run_local_pipeline.py
    PYTHONPATH=src python scripts/run_local_pipeline.py --rows 20000 --out /tmp/scored
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from fraud_pipeline.bronze import add_ingestion_metadata, read_raw_transactions
from fraud_pipeline.config import QUARANTINE_RATIO_LIMIT
from fraud_pipeline.features import build_features
from fraud_pipeline.gold import build_daily_fraud_summary, build_fact_transactions
from fraud_pipeline.quality import assert_min_rows, assert_quarantine_ratio
from fraud_pipeline.scoring import add_risk_score
from fraud_pipeline.silver import build_silver


def ensure_data(input_dir: str, rows: int) -> None:
    if os.path.exists(os.path.join(input_dir, "transactions.csv")):
        return
    print(f"No data at {input_dir}; generating {rows} synthetic rows")
    subprocess.run(
        [sys.executable, "data/generate_sample_data.py", "--rows", str(rows), "--out", input_dir],
        check=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/sample", help="Directory with transactions.csv")
    parser.add_argument("--rows", type=int, default=5000, help="Rows to generate if data is missing")
    parser.add_argument("--out", default=None, help="Optional parquet output path for scored rows")
    args = parser.parse_args()

    ensure_data(args.input, args.rows)

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("fraud-local-run")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    bronze = add_ingestion_metadata(read_raw_transactions(spark, args.input))
    assert_min_rows(bronze, minimum=1, name=f"landing files at {args.input}")
    silver, quarantine = build_silver(bronze)

    total = silver.count() + quarantine.count()
    bad = quarantine.count()
    # Same limit the production silver job uses, so a bad generator run fails here too.
    assert_quarantine_ratio(total, bad, limit=QUARANTINE_RATIO_LIMIT)

    scored = add_risk_score(build_features(silver))
    fact = build_fact_transactions(scored)
    summary = build_daily_fraud_summary(fact)

    print(f"Read {total} rows: {total - bad} valid, {bad} quarantined")
    quarantine.groupBy("_failure_reason").count().orderBy(F.desc("count")).show(truncate=False)
    fact.groupBy("risk_band").count().orderBy("risk_band").show()
    alerts = fact.filter("is_alert = 1").count()
    print(f"{alerts} alerts (score >= 60)")
    (
        fact.select(F.explode("reason_codes").alias("rule"))
        .groupBy("rule")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )
    summary.orderBy(F.desc("txn_count")).show(5)

    if args.out:
        fact.write.mode("overwrite").parquet(args.out)
        print(f"Scored fact written to {args.out}")

    spark.stop()


if __name__ == "__main__":
    main()
