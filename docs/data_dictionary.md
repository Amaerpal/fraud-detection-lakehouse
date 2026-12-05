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
