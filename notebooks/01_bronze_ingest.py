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

from fraud_pipeline.bronze import add_ingestion_metadata, read_raw_transactions, unknown_columns
from fraud_pipeline.config import load_config
from fraud_pipeline.io import write_delta
from fraud_pipeline.quality import assert_min_rows

cfg = load_config()
run_date = dbutils.widgets.get("run_date")
source = f"{cfg.landing}/transactions/{run_date}" if run_date else f"{cfg.landing}/transactions"

# COMMAND ----------
# The explicit schema drops a column it does not know about, so say so loudly instead
# of letting the feed quietly lose a field.
drift = unknown_columns(spark, source)
if drift:
    print(f"WARNING: landing files carry columns bronze does not store: {drift}")

raw = read_raw_transactions(spark, source)
row_count = assert_min_rows(raw, minimum=1, name=f"landing drop at {source}")
bronze = add_ingestion_metadata(raw)
write_delta(bronze, cfg.path("bronze", "transactions"), mode="append")

# COMMAND ----------
print(f"bronze rows appended from {source}: {row_count}")
