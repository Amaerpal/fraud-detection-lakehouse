# Changelog

## Unreleased

### Scoring and gold layer

- Add `reason_codes`, listing the rules that fired on each transaction, and carry it through to
  `gold.fact_transactions` and the alert queue view.
- `dim_merchant` now takes the most common category per merchant instead of a non-deterministic
  `first`, so rebuilding gold no longer moves rows on the Power BI report.
- Add a logistic regression baseline (`fraud_pipeline/ml.py`) and `make compare`, which reports the
  model's AUC and alert counts next to the rule engine's on the same labelled rows, including a row
  at the rules' alert budget so precision and recall can be compared like for like. The model is
  fitted on 70% of the rows and scored on the rest, so the comparison is out of sample.
- New `vw_alert_reason_mix` view: which rules fire on each day's alerts.
- Show the top reason codes in the local smoke run.

### Data quality

- Add `assert_min_rows`: an empty landing drop now fails the bronze job instead of passing every
  other check and writing nothing. The gold build uses it too, so an empty silver table cannot
  write empty gold tables and report success.
- Bronze reports landing columns it has no place for, which an explicit schema would otherwise drop
  silently.
- A fraud label that is present but not 0 or 1 is quarantined as `invalid_fraud_label` instead of
  becoming null and quietly skewing precision and recall.
- Duplicate rows arriving in one ingest now resolve to the later `_source_file` instead of an
  arbitrary winner.
- Quality limits live in `config.py` and the local smoke run applies the same quarantine limit the
  silver job does.

### Sample data

- Inject a night burst from a foreign country, so the generated data actually crosses the alert
  threshold; before this the demo raised no alerts at all.
- `transaction()` and `account_takeover()` split out of the generator so all patterns share one row shape.

### Tests

- Cover the Delta io helpers (write, append, partitioning, merge, idempotent re-run), the bronze
  reader and its drift check, the gold fact and dimensions, the gold views, the daily summary, the
  risk score cap and band boundaries, the generator's schema and value ranges, the ML baseline, and
  the bundle settings. 57 tests.
- A test checks `docs/rules.md` against `RULE_WEIGHTS`, so the page cannot fall behind the code.
- Configure the test Spark session with Delta so the merge behaviour is tested for real.

### Operations and tooling

- Job failure emails and task/run timeouts in the Databricks bundle, and the nightly bronze run now
  receives its own `run_date`, so it reads one day's folder instead of appending the whole landing
  area again every night.
- Optional landing retention (`landingRetentionDays`, off by default) instead of a fixed 30-day
  deletion, so ingestion replay keeps working unless an operator opts in.
- `VACUUM` now covers the silver table as well as gold.
- Optional landing retention: `landingRetentionDays` defaults to 0 (keep forever), because replaying a
  day's ingestion needs its landing files. `docs/operations.md` covers the trade and the restore paths.
- CI lints `scripts/` and `notebooks/` as well as `src/` and `tests/`, checks formatting, and compiles
  the Bicep template; a CI badge sits in the README.
- `ruff` pinned in the dev dependencies and pre-commit so lint and format cannot drift apart.
- Add `make wheel`, `make run-local` and a pre-commit config; declare the `build` and `numpy`
  dependencies the documented commands need.

### Docs

- New `docs/rules.md` (weights, thresholds, bands) and `CONTRIBUTING.md`.
- Data dictionary now covers bronze, silver, both gold dimensions, `dim_date` and the daily summary.
- `docs/operations.md` covers the new row-count failure, alerting configuration and table maintenance.

## 2026-12-03

- First working version: bronze to gold medallion pipeline, rule based scoring, star schema,
  Power BI model, Databricks bundle, Bicep infrastructure and CI.
