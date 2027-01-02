# Extending the project

Three changes come up often. Each one touches the same handful of files, and there are tests that
will tell you when you have missed one.

## Adding a scoring rule

1. Put the threshold in `src/fraud_pipeline/config.py`. Nothing numeric belongs inline in the scoring
   code, and `docs/rules.md` says so.
2. Add the rule to `apply_rules()` in `src/fraud_pipeline/scoring.py` and give it a weight in
   `RULE_WEIGHTS`. `add_reason_codes()` picks the new name up on its own, so the rule appears in
   `reason_codes`, in the alert queue view and in the rule mix view without further work.
3. Add the row to the table in `docs/rules.md`. `tests/test_scoring.py::test_docs_list_every_rule_with_its_weight`
   compares that table to `RULE_WEIGHTS` and fails until the two agree.
4. Add a case to `tests/test_scoring.py` that fires the rule and checks the score and band.

Weights do not have to sum to less than 100. The score is capped at 100 and the cap is tested, so a
transaction that trips four or five rules lands in CRITICAL rather than off the scale.

## Adding a column end to end

1. `src/fraud_pipeline/schemas.py`: add the field to `RAW_TRANSACTION_SCHEMA`. Bronze reads with an
   explicit schema, so a column that is not here is dropped (the ingest notebook reports it).
2. `src/fraud_pipeline/silver.py`: cast it in `cast_types()`, and add a validation rule to
   `validation_failure_reason()` if a bad value should quarantine the row.
3. Compute it, if it is derived, in `features.py` or `scoring.py`.
4. `src/fraud_pipeline/gold.py`: select it in `build_fact_transactions()` if the report needs it.
5. `docs/data_dictionary.md`: one row for each layer it appears in.
6. `data/generate_sample_data.py` and `tests/test_generate_sample_data.py`: the generator's column
   list is compared to the bronze schema, so the test fails until the generator produces the column.
7. The external tables in `sql/ddl/` are registered over Delta folders and declare no columns, so they
   need no change.

## Adding a view

1. Add `sql/gold/vw_<name>.sql`, with a comment saying what question it answers.
2. Add a test to `tests/test_views.py`. It runs the view body against small local tables with the
   `fraud.gold.` prefix stripped, which is the only automated check these files get.
3. Add a row to the Views table in `docs/data_dictionary.md`, and to `powerbi/README.md` if a report
   page uses it.

## Before you commit

`make ci` runs what CI runs: lint, format check and the test suite. The suite needs network access on
its first run to fetch the Delta jars.
