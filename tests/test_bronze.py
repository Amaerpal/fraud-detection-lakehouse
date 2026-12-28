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


def with_extra_column():
    """The same drop, with one field the bronze schema has no column for."""
    header, body = CSV.strip().split("\n")
    return f"{header},device_id\n{body},DEV1\n"


def test_unknown_columns_are_reported(spark, tmp_path):
    from fraud_pipeline.bronze import unknown_columns

    (tmp_path / "2026-12-01").mkdir()
    (tmp_path / "2026-12-01" / "part-1.csv").write_text(with_extra_column())
    assert unknown_columns(spark, str(tmp_path)) == ["device_id"]


def test_known_columns_report_nothing(spark, tmp_path):
    from fraud_pipeline.bronze import unknown_columns

    (tmp_path / "transactions.csv").write_text(CSV)
    assert unknown_columns(spark, str(tmp_path)) == []


def test_extra_column_does_not_break_the_read(spark, tmp_path):
    """Drift is reported, not fatal: the rows still land."""
    (tmp_path / "transactions.csv").write_text(with_extra_column())
    df = read_raw_transactions(spark, str(tmp_path))
    assert df.count() == 1
    assert "device_id" not in df.columns
