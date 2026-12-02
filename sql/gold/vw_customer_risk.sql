-- Customers ranked by alert volume over the last 30 days of data.
CREATE OR REPLACE VIEW fraud.gold.vw_customer_risk AS
WITH recent AS (
  SELECT * FROM fraud.gold.fact_transactions
  WHERE event_time >= (SELECT MAX(event_time) - INTERVAL 30 DAYS FROM fraud.gold.fact_transactions)
)
SELECT
  customer_id,
  COUNT(*)                 AS txn_count_30d,
  SUM(is_alert)            AS alert_count_30d,
  ROUND(SUM(amount), 2)    AS spend_30d,
  ROUND(MAX(risk_score))   AS max_risk_score
FROM recent
GROUP BY customer_id
HAVING SUM(is_alert) > 0;
