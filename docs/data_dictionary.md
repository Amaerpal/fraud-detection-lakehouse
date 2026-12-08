# Data dictionary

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

## silver.transactions_quarantine

Same columns as silver plus `_failure_reason`: `missing_transaction_id`, `missing_card_id`,
`invalid_event_time`, `invalid_amount`, `unsupported_currency`, `unsupported_channel`,
`latitude_out_of_range`, `longitude_out_of_range`.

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
| merchant_category | string | Merchant category, e.g. grocery or travel |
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
