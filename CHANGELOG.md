# Changelog

## Unreleased

### Scoring and gold layer

- Add `reason_codes`, listing the rules that fired on each transaction, and carry it through to
  `gold.fact_transactions` and the alert queue view.
- `dim_merchant` now takes the most common category per merchant instead of a non-deterministic
  `first`, so rebuilding gold no longer moves rows on the Power BI report.
- Add a logistic regression baseline (`fraud_pipeline/ml.py`) and `make compare`, which reports the
  model's AUC and alert counts next to the rule engine's on the same labelled rows.
- Show the top reason codes in the local smoke run.

### Data quality

- Add `assert_min_rows`: an empty landing drop now fails the bronze job instead of passing every
  other check and writing nothing.

### Sample data

- Inject a night burst from a foreign country, so the generated data actually crosses the alert
  threshold; before this the demo raised no alerts at all.
- `transaction()` and `account_takeover()` split out of the generator so all patterns share one row shape.

### Tests

- Cover the Delta io helpers (write, append, partitioning, merge, idempotent re-run), the bronze
  reader, the gold fact and dimensions, the risk score cap, the generator's schema and value ranges,
  and the ML baseline. 38 tests.
- Configure the test Spark session with Delta so the merge behaviour is tested for real.

### Operations and tooling

- Job failure emails and task/run timeouts in the Databricks bundle.
- `VACUUM` now covers the silver table as well as gold.
- Optional landing retention: `landingRetentionDays` defaults to 0 (keep forever), because replaying a
  day's ingestion needs its landing files. `docs/operations.md` covers the trade and the restore paths.
- CI lints `scripts/` and `notebooks/` as well as `src/` and `tests/`; a CI badge sits in the README.
- Add `make wheel`, `make run-local` and a pre-commit config; declare the `build` and `numpy`
  dependencies the documented commands need.

### Docs

- New `docs/rules.md` (weights, thresholds, bands) and `CONTRIBUTING.md`.
- Data dictionary now covers bronze, silver, both gold dimensions, `dim_date` and the daily summary.
- `docs/operations.md` covers the new row-count failure, alerting configuration and table maintenance.

## 2026-12-03

- First working version: bronze to gold medallion pipeline, rule based scoring, star schema,
  Power BI model, Databricks bundle, Bicep infrastructure and CI.
