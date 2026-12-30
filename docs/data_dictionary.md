# Data dictionary

## bronze.transactions

Raw CSV drops exactly as the payment gateway sent them. Every column arrives as text and is
never type-inferred here, so a bad value shows up as a quarantine row in silver rather than a silent
cast. A column the schema does not know about would be dropped, so the ingest notebook reads the
header first and reports any such column.

| Column | Type | Description |
| ------ | ---- | ----------- |
| transaction_id | string | Transaction key from the gateway |
| card_id | string | Tokenised card identifier |
| customer_id | string | Cardholder key |
| merchant_id | string | Merchant key |
| merchant_category | string | Category label, e.g. grocery or travel |
| amount | string | Amount as sent, cast to double in silver |
| currency | string | ISO currency code, upper-cased in silver |
| event_time | string | ISO timestamp, cast in silver |
| channel | string | POS, ECOM, ATM or MOBILE, upper-cased in silver |
| country | string | ISO country, upper-cased in silver |
| latitude | string | Merchant latitude |
| longitude | string | Merchant longitude |
| is_fraud_label | string | Investigation outcome, `1` for confirmed fraud, `0` for cleared, empty until settled |
| _ingested_at | timestamp | When the row was landed |
| _source_system | string | Upstream system, defaults to `payment_gateway` |
| _source_file | string | Landing file the row came from, for lineage |

## silver.transactions

Bronze rows that passed validation, typed and de-duplicated. The most recently ingested record wins
per `transaction_id`, and rows that arrived in the same ingest are settled by the later source file.
Behavioural features and scores are computed in the gold build, not here.

| Column | Type | Description |
| ------ | ---- | ----------- |
| transaction_id | string | Unique transaction key |
| card_id | string | Tokenised card identifier |
| customer_id | string | Cardholder key |
| merchant_id | string | Merchant key |
| merchant_category | string | Category label |
| amount | double | Amount in transaction currency |
| currency | string | USD, EUR, GBP or INR |
| event_time | timestamp | When the transaction happened (UTC) |
| channel | string | POS, ECOM, ATM or MOBILE |
| country | string | ISO country |
| latitude | double | Merchant latitude |
| longitude | double | Merchant longitude |
| is_fraud_label | int | `1` for confirmed fraud, `0` for cleared, null while unsettled; any other value is quarantined |
| _ingested_at | timestamp | Ingest time, used to pick the newest duplicate |
| _source_system | string | Upstream system |
| _source_file | string | Landing file the row came from |
| event_date | date | `event_time` as a date, used for partitioning |


## silver.transactions_quarantine

Rewritten on each silver run, so it describes the latest run only. Same columns as silver plus
`_failure_reason`: `missing_transaction_id`, `missing_card_id`,
`invalid_event_time`, `invalid_amount`, `unsupported_currency`, `unsupported_channel`,
`latitude_out_of_range`, `longitude_out_of_range`, `invalid_fraud_label`.

The first failing rule wins, so a row that breaks several shows the earliest reason in this order.
`is_fraud_label` is optional - an unsettled transaction has no label - but a value that is present
must be 0 or 1.

## gold.fact_transactions

| Column | Type | Description |
| ------ | ---- | ----------- |
| transaction_id | string | Unique transaction key |
| date_key | int | `yyyyMMdd`, joins to `dim_date` |
| customer_id | string | Joins to `dim_customer` |
| merchant_id | string | Joins to `dim_merchant` |
| card_id | string | Tokenised card identifier |
| channel | string | POS, ECOM, ATM or MOBILE |
| country | string | ISO country of the transaction |
| currency | string | USD, EUR, GBP or INR |
| amount | double | Amount in transaction currency |
| event_time | timestamp | When the transaction happened (UTC) |
| txn_count_window | long | Transactions on the card in the trailing hour |
| amount_zscore | double | Amount versus the customer's earlier history |
| implied_speed_kmh | double | Speed implied by the previous transaction location |
| risk_score | int | 0 to 100 |
| risk_band | string | LOW, MEDIUM, HIGH, CRITICAL |
| is_alert | int | 1 when risk_score >= 60 |
| reason_codes | array&lt;string&gt; | Names of the fraud rules that fired on the transaction |
| is_confirmed_fraud | int | Label from the investigation outcome |

## gold.dim_customer

| Column | Type | Description |
| ------ | ---- | ----------- |
| customer_id | string | Unique customer key |
| first_seen_at | timestamp | First transaction time (UTC) |
| last_seen_at | timestamp | Most recent transaction time (UTC) |
| card_count | long | Distinct cards used by the customer |
| avg_amount | double | Average transaction amount |

## gold.dim_merchant

| Column | Type | Description |
| ------ | ---- | ----------- |
| merchant_id | string | Unique merchant key |
| merchant_category | string | Most common category seen for the merchant, ties broken alphabetically |
| country_count | long | Distinct countries the merchant appears in |

## gold.dim_date

One row per calendar day covering the data range.

| Column | Type | Description |
| ------ | ---- | ----------- |
| date_key | int | `yyyyMMdd` |
| date | date | Calendar date |
| year | int | Calendar year |
| quarter | int | 1 to 4 |
| month | int | 1 to 12 |
| month_name | string | Full month name |
| day_of_week | int | 1 (Sunday) to 7 (Saturday) |
| day_name | string | Full weekday name |
| is_weekend | boolean | True for Saturday and Sunday |

## gold.agg_daily_fraud_summary

| Column | Type | Description |
| ------ | ---- | ----------- |
| date_key | int | `yyyyMMdd`, joins to `dim_date` |
| channel | string | POS, ECOM, ATM or MOBILE |
| country | string | ISO country |
| txn_count | long | Transactions that day/channel/country |
| txn_amount | double | Total amount |
| alert_count | long | Transactions with `is_alert = 1` |
| confirmed_fraud_count | long | Transactions later confirmed as fraud |
| confirmed_fraud_amount | double | Amount on confirmed fraud rows |
| avg_risk_score | double | Average risk score |

## Views

| View | Grain | Use |
| ---- | ----- | --- |
| `gold.vw_alert_queue` | one row per alert | Analyst alert queue, highest risk first, with `reason_codes` |
| `gold.vw_customer_risk` | one row per customer with alerts in the last 30 days of data | Customer risk page |
| `gold.vw_rule_performance` | one row per year and month | Precision and recall of the rules against confirmed fraud |
| `gold.vw_alert_reason_mix` | one row per day and rule that fired | Which rules drive alerts, and when one starts firing unusually often |
