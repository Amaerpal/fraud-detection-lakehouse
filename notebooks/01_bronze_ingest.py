# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze ingestion
# MAGIC Lands raw payment gateway CSV drops from ADLS `landing/` into the bronze Delta table.
# MAGIC Raw values are kept as strings. Nothing is dropped here.

# COMMAND ----------
dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("run_date", "")

# COMMAND ----------
import os

os.environ["LAKE_STORAGE_ACCOUNT"] = dbutils.widgets.get("storage_account") or "local"

from fraud_pipeline.bronze import add_ingestion_metadata, read_raw_transactions
from fraud_pipeline.config import load_config
from fraud_pipeline.io import write_delta

cfg = load_config()
run_date = dbutils.widgets.get("run_date")
source = f"{cfg.landing}/transactions/{run_date}" if run_date else f"{cfg.landing}/transactions"

# COMMAND ----------
raw = read_raw_transactions(spark, source)
bronze = add_ingestion_metadata(raw)
write_delta(bronze, cfg.path("bronze", "transactions"), mode="append")

# COMMAND ----------
print(f"bronze rows appended from {source}: {bronze.count()}")
