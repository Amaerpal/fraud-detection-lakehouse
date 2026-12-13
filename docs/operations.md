# Operations

## Reprocessing a day

Bronze is append-only. To replay a day, re-run `01_bronze_ingest` with the `run_date` widget set, then
silver and gold. Silver uses `MERGE`, so no duplicates appear. Gold is rebuilt in full.

## Failure modes

| Symptom | Likely cause | Action |
| ------- | ------------ | ------ |
| `DataQualityError` on quarantine ratio | Upstream format change | Inspect `transactions_quarantine`, fix the feed, replay |
| `DataQualityError` on duplicates | Key collision upstream | Check `_source_file` lineage in bronze |
| `DataQualityError` on row count | The landing drop is empty or missing | Check the upstream export and the `run_date` widget; nothing was appended |
| Power BI shows stale data | Job failed or warehouse stopped | Check the job run, then refresh the dataset |

## Monitoring

- Job failure alerts go to `var.alert_email`, set in `databricks.yml` and wired to the job in
  `jobs/medallion_workflow.yml`. Tasks time out after an hour and the run after three hours, so a
  hung task fails the run instead of holding the cluster all night.
- `04_optimize_tables` compacts and Z-orders the fact and silver tables nightly, then vacuums both
  with a 7-day retention window.
- Track quarantine ratio and alert rate per day. A sudden shift in either deserves a look before it reaches a dashboard.
