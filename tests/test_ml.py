from pyspark.sql import functions as F

from fraud_pipeline.ml import (
    FEATURE_COLUMNS,
    area_under_roc,
    compare_with_rules,
    train_baseline,
    train_test_split,
)


def scored_rows(spark):
    """Amount alone separates fraud here, so a working fit should find the signal."""
    rows = [(f"clean{i}", 10.0 + i, 1, 0.0, 0.0, 0) for i in range(40)]
    rows += [(f"fraud{i}", 2000.0 + i, 2, 4.0, 1200.0, 1) for i in range(40)]
    df = spark.createDataFrame(
        rows,
        "transaction_id string, amount double, txn_count_window int, amount_zscore double, "
        "implied_speed_kmh double, is_night int",
    )
    return df.withColumn("is_fraud_label", (F.col("amount") >= 2000.0).cast("int")).withColumn(
        "risk_score", F.when(F.col("is_fraud_label") == 1, 85).otherwise(5)
    )


def test_model_separates_a_clean_signal(spark):
    df = scored_rows(spark)
    predictions = train_baseline(df).transform(df)
    assert area_under_roc(predictions) > 0.9
    assert {"prediction", "probability"} <= set(predictions.columns)


def test_comparison_reports_both_scores(spark):
    df = scored_rows(spark)
    result = compare_with_rules(train_baseline(df).transform(df))
    assert set(result) == {"model_auc", "rules_auc"}
    assert result["rules_auc"] > 0.9  # the rule score ranks these rows correctly too
    assert all(0.0 <= value <= 1.0 for value in result.values())


def test_feature_columns_exist_on_scored_rows(spark):
    assert set(FEATURE_COLUMNS) <= set(scored_rows(spark).columns)


def test_split_holds_rows_back(spark):
    df = scored_rows(spark)
    train, test = train_test_split(df, test_fraction=0.25, seed=1)
    assert train.count() + test.count() == df.count()
    assert test.count() > 0 and train.count() > 0
    held_out = {r.transaction_id for r in test.collect()}
    fitted_on = {r.transaction_id for r in train.collect()}
    assert held_out.isdisjoint(fitted_on)
