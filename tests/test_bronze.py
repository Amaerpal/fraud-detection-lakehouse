from fraud_pipeline.bronze import add_ingestion_metadata, read_raw_transactions

CSV = (
    "transaction_id,card_id,customer_id,merchant_id,merchant_category,amount,currency,"
    "event_time,channel,country,latitude,longitude,is_fraud_label\n"
    "t1,CARD1,C1,M1,grocery,12.50,usd,2026-12-01T10:00:00Z,pos,us,40.7,-74.0,0\n"
)


def test_bronze_reads_all_columns_as_strings(spark, tmp_path):
    (tmp_path / "transactions.csv").write_text(CSV)
    df = read_raw_transactions(spark, str(tmp_path))
    row = df.first()
    assert row["amount"] == "12.50"  # no type inference in bronze
    assert all(isinstance(v, str) or v is None for v in row)


def test_ingestion_metadata_added(spark, tmp_path):
    (tmp_path / "transactions.csv").write_text(CSV)
    df = add_ingestion_metadata(read_raw_transactions(spark, str(tmp_path)))
    row = df.first()
    assert row["_source_system"] == "payment_gateway"
    assert row["_ingested_at"] is not None
    assert "transactions.csv" in row["_source_file"]
