-- How well do the rules agree with confirmed fraud labels, per month?
CREATE OR REPLACE VIEW fraud.gold.vw_rule_performance AS
SELECT
  d.year,
  d.month,
  COUNT(*)                                             AS txn_count,
  SUM(f.is_alert)                                      AS alerts,
  SUM(CASE WHEN f.is_alert = 1 AND f.is_confirmed_fraud = 1 THEN 1 ELSE 0 END) AS true_positives,
  SUM(f.is_confirmed_fraud)                            AS confirmed_fraud,
  ROUND(SUM(CASE WHEN f.is_alert = 1 AND f.is_confirmed_fraud = 1 THEN 1 ELSE 0 END)
        / NULLIF(SUM(f.is_alert), 0), 4)               AS precision,
  ROUND(SUM(CASE WHEN f.is_alert = 1 AND f.is_confirmed_fraud = 1 THEN 1 ELSE 0 END)
        / NULLIF(SUM(f.is_confirmed_fraud), 0), 4)     AS recall
FROM fraud.gold.fact_transactions f
JOIN fraud.gold.dim_date d USING (date_key)
GROUP BY d.year, d.month;
