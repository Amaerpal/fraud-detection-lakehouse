# Operations

## Reprocessing a day

Bronze is append-only. To replay a day, re-run `01_bronze_ingest` with the `run_date` widget set, then
silver and gold. Silver uses `MERGE`, so no duplicates appear. Gold is rebuilt in full.

The scheduled job passes its own run date into that widget (`run_date: "{{start_date}}"` in
`jobs/medallion_workflow.yml`), so a nightly run reads only that day's drop under
`landing/transactions/<date>/`. A manual run does the same, and a backfill needs the widget set by hand.
Leave the widget empty and the notebook reads every folder under `landing/` and appends all of it
again, which is only ever what you want for a first load.

Replaying from bronze is the normal path and needs no landing files: re-run `02_silver_transform` and
`03_gold_build` and both layers rebuild from bronze. Replaying *ingestion* for a day is different - it
reads that day's CSV drop from `landing/transactions/<date>/`, so it only works while those files still
exist.

### Landing retention

Landing expiration is **off by default** (`landingRetentionDays = 0` in `infra/main.bicep`), so the
files stay and ingestion replay always works. Nothing under `bronze/`, `silver/` or `gold/` is ever
expired by the lifecycle rule; Delta needs its files to stay.

Turning it on is a deliberate trade: it saves storage cost and gives up ingestion replay past the
window. If you do set it, deploy with the parameter and record the window somewhere operators will see:

```bash
az deployment group create -g <rg> -f infra/main.bicep -p env=prod -p landingRetentionDays=30
```

Before you turn it on, confirm you have a restore path for a day that has aged out:

1. **Re-export from upstream.** The payment gateway owns the export; ask for the day again and drop it
   into `landing/transactions/<date>/`. This is the reliable path, so check the gateway keeps at least
   as long as the retention window.
2. **Blob soft delete.** The storage account keeps deleted blobs for 14 days
   (`deleteRetentionPolicy.days`), so a file expired within the last two weeks can be undeleted. It is
   a short safety net, not a substitute for the upstream export.
3. **Bronze.** If you only need the data and not the original file layout, replay from bronze instead
   and skip ingestion entirely.

If none of those holds for a day you may need, leave `landingRetentionDays` at 0.

## What the quarantine table holds

`silver.transactions_quarantine` is rewritten on every silver run, so it holds the rejects of the
most recent run only. That is deliberate - it answers "what is wrong with today's feed?" without an
operator having to filter by date - but it means the history is not there. Look at it right after a
failure, and record what you saw in the incident notes before replaying.

The silver table itself is different: it is merged on `transaction_id`, so a replay corrects rows
rather than duplicating them.

## Failure modes

| Symptom | Likely cause | Action |
| ------- | ------------ | ------ |
| `DataQualityError` on quarantine ratio | Upstream format change | Inspect `transactions_quarantine`, fix the feed, replay |
| `DataQualityError` on null rate | A column stopped being populated | Check the upstream export; the limit is `MAX_NULL_RATE` in `config.py` |
| `DataQualityError` on duplicates | Key collision upstream | Check `_source_file` lineage in bronze |
| `DataQualityError` on row count | The landing drop is empty or missing | Check the upstream export and the `run_date` widget; nothing was appended |
| `WARNING: landing files carry columns bronze does not store` | Upstream added a field | The column was dropped; add it to `RAW_TRANSACTION_SCHEMA` and to the silver cast if it matters |
| Power BI shows stale data | Job failed or warehouse stopped | Check the job run, then refresh the dataset |

## Monitoring

- Job failure alerts go to `var.alert_email`, set in `databricks.yml` and wired to the job in
  `jobs/medallion_workflow.yml`. Tasks time out after an hour and the run after three hours, so a
  hung task fails the run instead of holding the cluster all night.
- `04_optimize_tables` compacts and Z-orders the fact and silver tables nightly, then vacuums both
  with a 7-day retention window.
- Track quarantine ratio and alert rate per day. A sudden shift in either deserves a look before it reaches a dashboard.
