-- Which rules drive the alerts, per day. Powers the rule mix chart on the alert page,
-- and shows at a glance when one rule starts firing far more than the others.
CREATE OR REPLACE VIEW fraud.gold.vw_alert_reason_mix AS
SELECT
  f.date_key,
  d.date,
  reason.rule,
  COUNT(*)                    AS alert_count,
  ROUND(SUM(f.amount), 2)     AS alert_amount
FROM fraud.gold.fact_transactions f
JOIN fraud.gold.dim_date d USING (date_key)
LATERAL VIEW explode(f.reason_codes) reason AS rule
WHERE f.is_alert = 1
GROUP BY f.date_key, d.date, reason.rule;
