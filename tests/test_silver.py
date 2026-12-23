from pyspark.sql import functions as F

from fraud_pipeline.schemas import RAW_TRANSACTION_SCHEMA
from fraud_pipeline.silver import build_silver


def raw(spark, rows):
    df = spark.createDataFrame(rows, RAW_TRANSACTION_SCHEMA)
    return df.withColumn("_ingested_at", F.current_timestamp())


def row(
    tid="t1",
    amount="10.5",
    currency="usd",
    channel="pos",
    ts="2026-01-01 10:00:00",
    lat="10",
    lon="20",
    label="0",
):
    return (tid, "card1", "cust1", "m1", "grocery", amount, currency, ts, channel, "us", lat, lon, label)


def test_valid_row_is_typed_and_normalised(spark):
    clean, bad = build_silver(raw(spark, [row()]))
    r = clean.first()
    assert bad.count() == 0
    assert r.amount == 10.5
    assert r.currency == "USD" and r.channel == "POS" and r.country == "US"


def test_invalid_rows_are_quarantined_with_reason(spark):
    rows = [row("a", amount="-5"), row("b", currency="XXX"), row("c", lat="95"), row("d", ts="not a date")]
    clean, bad = build_silver(raw(spark, rows))
    reasons = {r.transaction_id: r._failure_reason for r in bad.collect()}
    assert clean.count() == 0
    assert reasons == {
        "a": "invalid_amount",
        "b": "unsupported_currency",
        "c": "latitude_out_of_range",
        "d": "invalid_event_time",
    }


def test_duplicates_are_collapsed(spark):
    clean, _ = build_silver(raw(spark, [row("dup"), row("dup"), row("other")]))
    assert clean.count() == 2


def test_unknown_label_is_quarantined(spark):
    rows = [row("bad", label="true"), row("blank", label=""), row("one", label="1")]
    clean, bad = build_silver(raw(spark, rows))
    reasons = {r.transaction_id: r._failure_reason for r in bad.collect()}
    assert reasons == {"bad": "invalid_fraud_label"}
    labels = {r.transaction_id: r.is_fraud_label for r in clean.collect()}
    assert labels == {"blank": None, "one": 1}


def test_duplicate_with_the_same_ingest_time_keeps_the_later_file(spark):
    """One ingest stamps every row with the same time, so the file decides the winner."""
    from datetime import datetime

    ingested = datetime(2026, 12, 1, 0, 0)

    def with_file(tid, amount, source_file):
        df = raw(spark, [row(tid, amount=amount)])
        return df.withColumn("_ingested_at", F.lit(ingested)).withColumn("_source_file", F.lit(source_file))

    bronze = with_file("dup", "10.0", "/landing/transactions/2026-12-01/part-1.csv").unionByName(
        with_file("dup", "99.0", "/landing/transactions/2026-12-01/part-2.csv")
    )
    clean, _ = build_silver(bronze)
    assert [r.amount for r in clean.collect()] == [99.0]
