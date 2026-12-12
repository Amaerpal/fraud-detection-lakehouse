-- Open alerts for the analyst page in Power BI, highest risk first.
CREATE OR REPLACE VIEW fraud.gold.vw_alert_queue AS
SELECT
  f.transaction_id,
  f.event_time,
  f.customer_id,
  m.merchant_category,
  f.channel,
  f.country,
  f.amount,
  f.risk_score,
  f.risk_band,
  f.txn_count_window,
  ROUND(f.implied_speed_kmh, 0) AS implied_speed_kmh,
  f.reason_codes
FROM fraud.gold.fact_transactions f
LEFT JOIN fraud.gold.dim_merchant m USING (merchant_id)
WHERE f.is_alert = 1
ORDER BY f.risk_score DESC, f.event_time DESC;
