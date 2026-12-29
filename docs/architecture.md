# Architecture

## Flow

1. **Landing.** The payment gateway drops daily CSV files into `landing/transactions/<date>/` on ADLS Gen2.
2. **Bronze.** `01_bronze_ingest` reads the files with an explicit all-string schema and appends them to
   a Delta table with lineage columns. Bronze is the replayable source of truth. The header is checked
   against that schema first, and any column bronze has no home for is reported, because an explicit
   schema would otherwise drop it without a word.
3. **Silver.** `02_silver_transform` casts types, normalises casing, applies validation rules and removes
   duplicates. Failing rows are written to `transactions_quarantine` with `_failure_reason`.
   Loads use `MERGE` on `transaction_id`, so re-running a day is safe.
4. **Gold.** `03_gold_build` computes behavioural features and the risk score, then writes a star schema.
5. **Serving.** Power BI connects to a Databricks SQL warehouse and reads the gold tables and views.

## Decisions

| Decision | Reason |
| -------- | ------ |
| Delta Lake everywhere | ACID writes, time travel for audits, `MERGE` for idempotency |
| Strings in bronze | A bad upstream value must never break ingestion |
| Quarantine, not delete | Data owners can see and fix what the feed got wrong |
| Rules before ML | Explainable alerts and a baseline to measure a model against |
| Logic in a Python package | Notebooks stay thin, and the logic is unit tested and reusable |
| Unity Catalog three-level names | Central governance and column level lineage |

## ML baseline

`src/fraud_pipeline/ml.py` fits a logistic regression on the same behavioural features the rules use
(amount, velocity, amount z-score, implied travel speed, night flag) and reports its AUC next to the
rule score's AUC. It is a yardstick, not a production scorer: a model only replaces the rules once it
beats them by enough to justify losing the per-alert explanation. `tests/test_ml.py` covers the fit.

`make compare` runs the comparison on generated data. The model is fitted on 70% of the rows and
scored on the rest, and the rules are scored on the same held-out rows, so the numbers are out of
sample. A model at a fixed 0.5 cutoff raises far more alerts than the rules do, so the script also
reports the model at the rules' alert budget: same number of alerts, precision and recall side by
side. That row is the one to quote.

## Security

- Storage has public blob access disabled and TLS 1.2 minimum.
- Secrets belong in Key Vault, surfaced to Databricks as a secret scope.
- Access to gold is granted to an analyst group, bronze and silver to engineers only.
- Card identifiers should be tokenised before they reach landing. This project uses synthetic IDs.

## Cost

- Job clusters autoscale 1 to 4 workers and use spot instances with on-demand fallback.
- Clusters terminate when the job ends.
- `OPTIMIZE` and `VACUUM` run nightly to control small files and storage.
- Landing expiration is opt-in (`landingRetentionDays`, default 0, meaning keep forever). Setting it
  trades ingestion replay of old days for storage cost, so it is off unless an operator decides
  otherwise. Delta files under bronze, silver and gold are never expired.
