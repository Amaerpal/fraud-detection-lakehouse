# Power BI model

Connect with **Azure Databricks** connector to a SQL warehouse. Use Import for the dimensions and
the daily summary, DirectQuery for `fact_transactions` if the data volume needs it.

## Relationships (star schema)

- `fact_transactions[date_key]` many-to-one `dim_date[date_key]`
- `fact_transactions[customer_id]` many-to-one `dim_customer[customer_id]`
- `fact_transactions[merchant_id]` many-to-one `dim_merchant[merchant_id]`

All relationships are single direction, from dimension to fact.

## Pages

1. **Executive overview.** Transactions, alert rate, confirmed fraud amount, trend by day.
2. **Alert queue.** `vw_alert_queue`, sorted by risk score, with channel and country slicers. Show
   `reason_codes` in the table visual so the analyst sees which rules fired without leaving the page.
3. **Rule performance.** Precision and recall by month from `vw_rule_performance`, plus a rule mix
   chart from `vw_alert_reason_mix` showing which rules fire on each day.
4. **Customer risk.** `vw_customer_risk` with drill through to the customer's transactions.

Measures are in [measures.dax](measures.dax).
