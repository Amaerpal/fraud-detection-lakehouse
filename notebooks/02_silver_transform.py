# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver transform
# MAGIC Types, validates and de-duplicates bronze. Invalid rows go to a quarantine table with the reason.

# COMMAND ----------
dbutils.widgets.text("storage_account", "")

# COMMAND ----------
import os

os.environ["LAKE_STORAGE_ACCOUNT"] = dbutils.widgets.get("storage_account") or "local"

from fraud_pipeline.config import MAX_NULL_RATE, QUARANTINE_RATIO_LIMIT, load_config
from fraud_pipeline.io import upsert_delta, write_delta
from fraud_pipeline.quality import assert_max_null_rate, assert_quarantine_ratio, assert_unique
from fraud_pipeline.silver import build_silver

cfg = load_config()
bronze = spark.read.format("delta").load(cfg.path("bronze", "transactions"))

# COMMAND ----------
clean, quarantined = build_silver(bronze)

total, bad = bronze.count(), quarantined.count()
assert_quarantine_ratio(total, bad, limit=QUARANTINE_RATIO_LIMIT)
assert_unique(clean, "transaction_id")
assert_max_null_rate(
    clean, ["card_id", "customer_id", "merchant_id", "event_time", "amount"], limit=MAX_NULL_RATE
)

# COMMAND ----------
upsert_delta(spark, clean, cfg.path("silver", "transactions"), key="transaction_id")
write_delta(quarantined, cfg.path("silver", "transactions_quarantine"), mode="overwrite")
print(f"silver rows: {clean.count()} | quarantined: {bad}")
