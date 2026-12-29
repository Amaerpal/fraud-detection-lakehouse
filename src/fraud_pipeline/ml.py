"""A supervised baseline to measure the rule engine against.

The rules are the production scorer; this module exists so a change to them (or a
future model) can be judged on the same labelled rows. It fits a logistic
regression on the behavioural features the rules already use, which keeps the
comparison honest: same inputs, learned weights instead of hand-set ones.
"""

from __future__ import annotations

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LABEL_COLUMN = "is_fraud_label"

FEATURE_COLUMNS = [
    "amount",
    "txn_count_window",
    "amount_zscore",
    "implied_speed_kmh",
    "is_night",
]


def build_baseline_pipeline(max_iter: int = 50, reg_param: float = 0.1) -> Pipeline:
    assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features_raw")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)
    classifier = LogisticRegression(
        featuresCol="features",
        labelCol=LABEL_COLUMN,
        maxIter=max_iter,
        regParam=reg_param,
    )
    return Pipeline(stages=[assembler, scaler, classifier])


def train_baseline(scored: DataFrame, max_iter: int = 50, reg_param: float = 0.1) -> PipelineModel:
    """Fit on rows that already carry the features and the fraud label."""
    return build_baseline_pipeline(max_iter=max_iter, reg_param=reg_param).fit(scored)


def train_test_split(
    scored: DataFrame, test_fraction: float = 0.3, seed: int = 42
) -> tuple[DataFrame, DataFrame]:
    """Split labelled rows so the model is scored on rows it was not fitted on.

    Training and scoring on the same rows flatters any model, and this baseline is
    meant to be the honest number a future model has to beat.
    """
    train, test = scored.randomSplit([1 - test_fraction, test_fraction], seed=seed)
    return train, test


def area_under_roc(predictions: DataFrame) -> float:
    evaluator = BinaryClassificationEvaluator(
        labelCol=LABEL_COLUMN,
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    )
    return evaluator.evaluate(predictions)


def compare_with_rules(predictions: DataFrame) -> dict[str, float]:
    """AUC of the learned score next to the AUC of the rule score.

    The rule score is not a probability, but it is monotonic in risk, so it can be
    ranked the same way. If the model cannot beat this number it is not worth the
    loss of explainability.
    """
    as_score = predictions.withColumn("rawPrediction", F.col("risk_score").cast("double"))
    return {
        "model_auc": area_under_roc(predictions),
        "rules_auc": area_under_roc(as_score),
    }
