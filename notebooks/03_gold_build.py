# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold build
# MAGIC Computes behavioural features, the rule based risk score and the star schema read by Power BI.

# COMMAND ----------
dbutils.widgets.text("storage_account", "")

# COMMAND ----------
import os

os.environ["LAKE_STORAGE_ACCOUNT"] = dbutils.widgets.get("storage_account") or "local"

from pyspark.sql import functions as F

from fraud_pipeline import gold
from fraud_pipeline.config import load_config
from fraud_pipeline.features import build_features
from fraud_pipeline.io import write_delta
from fraud_pipeline.quality import assert_min_rows, assert_unique
from fraud_pipeline.scoring import add_risk_score

cfg = load_config()
silver = spark.read.format("delta").load(cfg.path("silver", "transactions"))

# COMMAND ----------
scored = add_risk_score(build_features(silver))
fact = gold.build_fact_transactions(scored)
# An empty silver table would otherwise write empty gold tables and report success.
assert_min_rows(fact, minimum=1, name="gold fact_transactions")
assert_unique(fact, "transaction_id")

bounds = silver.agg(F.min("event_date").alias("lo"), F.max("event_date").alias("hi")).first()

write_delta(fact, cfg.path("gold", "fact_transactions"), partition_by=["date_key"])
write_delta(gold.build_dim_customer(silver), cfg.path("gold", "dim_customer"))
write_delta(gold.build_dim_merchant(silver), cfg.path("gold", "dim_merchant"))
write_delta(gold.build_dim_date(spark, str(bounds.lo), str(bounds.hi)), cfg.path("gold", "dim_date"))
write_delta(gold.build_daily_fraud_summary(fact), cfg.path("gold", "agg_daily_fraud_summary"))

# COMMAND ----------
print(f"gold fact rows: {fact.count()}")
