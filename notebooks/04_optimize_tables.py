# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Table maintenance
# MAGIC Compacts small files and Z-orders the fact table on the columns Power BI filters by most.

# COMMAND ----------
dbutils.widgets.text("catalog", "fraud")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------
spark.sql(f"OPTIMIZE {catalog}.gold.fact_transactions ZORDER BY (customer_id, card_id)")
spark.sql(f"OPTIMIZE {catalog}.silver.transactions ZORDER BY (card_id, event_time)")
spark.sql(f"VACUUM {catalog}.gold.fact_transactions RETAIN 168 HOURS")
# Silver is the largest table and every MERGE leaves deleted files behind.
spark.sql(f"VACUUM {catalog}.silver.transactions RETAIN 168 HOURS")
