"""Compare the rule engine with the logistic baseline on the same labelled rows.

The rule score is the production scorer. This script answers one question: does a
learned model on the same features rank fraud better than the rules do? The model is
fitted on part of the data and scored on the rest, so the comparison is out of sample. It prints
the AUC of each and how many alerts each raises, so a future model has a number to
beat and the rules have a number to defend.

Usage:
    PYTHONPATH=src python scripts/compare_rules_and_model.py
    PYTHONPATH=src python scripts/compare_rules_and_model.py --rows 20000
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from fraud_pipeline.bronze import add_ingestion_metadata, read_raw_transactions
from fraud_pipeline.config import RISK_ALERT_THRESHOLD
from fraud_pipeline.features import build_features
from fraud_pipeline.ml import compare_with_rules, train_baseline, train_test_split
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


def alert_stats(df, flag: str) -> tuple[int, int, int]:
    """Alerts raised, of which confirmed fraud, and the confirmed fraud total."""
    row = df.agg(
        F.sum(F.col(flag).cast("int")).alias("alerts"),
        F.sum(((F.col(flag) == 1) & (F.col("is_fraud_label") == 1)).cast("int")).alias("hits"),
        F.sum("is_fraud_label").alias("fraud_total"),
    ).first()
    return int(row["alerts"] or 0), int(row["hits"] or 0), int(row["fraud_total"] or 0)


def probability_threshold_for(df, target_alerts: int, column: str = "fraud_prob") -> float:
    """Probability cutoff that raises about as many alerts as the rules do.

    Comparing a model at 0.5 against rules tuned to raise a handful of alerts is not
    a fair fight: the model alerts far more often and its precision looks worse for
    it. This puts both scorers on the same alert budget.
    """
    total = df.count()
    if not total or target_alerts <= 0:
        return 0.5
    share = min(max(target_alerts / total, 0.0), 1.0)
    return float(df.stat.approxQuantile(column, [1 - share], 0.001)[0])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/sample", help="Directory with transactions.csv")
    parser.add_argument("--rows", type=int, default=20000, help="Rows to generate if data is missing")
    parser.add_argument(
        "--threshold",
        type=float,
        default=0.5,
        help="Probability cutoff for the model row (default 0.5)",
    )
    args = parser.parse_args()

    ensure_data(args.input, args.rows)

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("fraud-baseline-compare")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    bronze = add_ingestion_metadata(read_raw_transactions(spark, args.input))
    silver, _ = build_silver(bronze)
    scored = add_risk_score(build_features(silver)).cache()

    train, test = train_test_split(scored)
    predictions = (
        train_baseline(train).transform(test).withColumn("fraud_prob", vector_to_array("probability")[1])
    )
    predictions = predictions.withColumn("prediction", (F.col("fraud_prob") >= args.threshold).cast("int"))
    aucs = compare_with_rules(predictions)

    print(f"rows: {train.count()} train / {test.count()} test")
    print(f"model AUC:   {aucs['model_auc']:.4f}")
    print(f"rules AUC:   {aucs['rules_auc']:.4f}")

    # The rules are scored on the same held-out rows as the model.
    rule_alerts, rule_hits, fraud_total = alert_stats(test, "is_alert")
    model_alerts, model_hits, _ = alert_stats(predictions, "prediction")

    budget = probability_threshold_for(predictions, rule_alerts)
    at_budget = predictions.withColumn("prediction", (F.col("fraud_prob") >= budget).cast("int"))
    budget_alerts, budget_hits, _ = alert_stats(at_budget, "prediction")

    print()
    print(f"{'scorer':<22}{'alerts':>8}{'hits':>7}{'precision':>11}{'recall':>9}")
    rows = [
        (f"rules >= {RISK_ALERT_THRESHOLD}", rule_alerts, rule_hits),
        (f"model >= {args.threshold:g}", model_alerts, model_hits),
        (f"model >= {budget:.4f} (rules budget)", budget_alerts, budget_hits),
    ]
    for name, alerts, hits in rows:
        precision = hits / alerts if alerts else 0.0
        recall = hits / fraud_total if fraud_total else 0.0
        print(f"{name:<22}{alerts:>8}{hits:>7}{precision:>11.2%}{recall:>9.2%}")
    print()
    print("The budget row is the fair comparison: the model raises about as many alerts as the")
    print("rules, so precision and recall can be read side by side. The cutoff is a quantile, so")
    print("the alert count lands near the rules' count rather than exactly on it.")

    spark.stop()


if __name__ == "__main__":
    main()
