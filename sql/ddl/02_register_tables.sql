-- Register the Delta folders as external tables. Replace <storage_account> per environment.
CREATE TABLE IF NOT EXISTS fraud.bronze.transactions
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/bronze/transactions';

CREATE TABLE IF NOT EXISTS fraud.silver.transactions
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/silver/transactions';

CREATE TABLE IF NOT EXISTS fraud.silver.transactions_quarantine
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/silver/transactions_quarantine';

CREATE TABLE IF NOT EXISTS fraud.gold.fact_transactions
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/gold/fact_transactions';
CREATE TABLE IF NOT EXISTS fraud.gold.dim_customer
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/gold/dim_customer';
CREATE TABLE IF NOT EXISTS fraud.gold.dim_merchant
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/gold/dim_merchant';
CREATE TABLE IF NOT EXISTS fraud.gold.dim_date
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/gold/dim_date';
CREATE TABLE IF NOT EXISTS fraud.gold.agg_daily_fraud_summary
  USING DELTA LOCATION 'abfss://lakehouse@<storage_account>.dfs.core.windows.net/gold/agg_daily_fraud_summary';
