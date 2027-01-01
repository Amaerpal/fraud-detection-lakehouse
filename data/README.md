# Sample data

`generate_sample_data.py` writes a synthetic card transaction feed. Nothing here is real: no real
card numbers, merchants or cardholders.

```bash
python data/generate_sample_data.py --rows 50000 --out data/sample --seed 42
```

The same seed always produces the same file, so a run of `make run-local` or `make compare` can be
reproduced exactly.

## What is in the feed

| Column | Notes |
| ------ | ----- |
| transaction_id | Random UUID per row |
| card_id, customer_id | One card per customer, `CARD00001` style |
| merchant_id, merchant_category | 800 merchants across seven categories |
| amount | Log-normal around the customer's typical spend |
| currency, country | Country of the cardholder, four countries supported |
| event_time | Spread over 60 days from 2026-01-01, UTC |
| channel | POS, ECOM, ATM or MOBILE, weighted towards POS |
| latitude, longitude | Within about 15 km of a city in the cardholder's country |
| is_fraud_label | 1 for the injected patterns below, otherwise 0 |

## Injected fraud patterns

1. **Large e-commerce spend.** 1.2% of rows: an amount between 2,500 and 9,000 on ECOM.
2. **Foreign transaction.** A further 0.8% of rows: a country the cardholder is not in, far from home.
3. **Night burst from abroad.** 0.4% of the time, instead of one row the generator emits 6 to 9
   transactions on one card within minutes, between 01:00 and 04:00, from a foreign country, the last
   of them large. This is the account-takeover shape: it fires velocity, amount, travel-speed and night rules
   together, so it lands in CRITICAL rather than sliding under the alert threshold.

Patterns 1 and 2 alone rarely reach the 60-point alert threshold, which is why pattern 3 exists: without
it the sample data produces an empty alert queue.
