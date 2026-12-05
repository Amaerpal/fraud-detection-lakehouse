from fraud_pipeline.gold import build_dim_date, build_fact_transactions


def test_fact_carries_reason_codes_and_label(spark):
    scored = spark.createDataFrame(
        [
            (
                "t1",
                "2026-12-01",
                "c1",
                "m1",
                "card1",
                "ECOM",
                "US",
                "USD",
                42.5,
                "2026-12-01T10:00:00Z",
                3,
                1.2,
                0.0,
                75,
                "HIGH",
                1,
                1,
                ["high_amount", "velocity"],
            )
        ],
        "transaction_id string, event_date string, customer_id string, merchant_id string, "
        "card_id string, channel string, country string, currency string, amount double, "
        "event_time string, txn_count_window long, amount_zscore double, "
        "implied_speed_kmh double, risk_score int, risk_band string, is_alert int, "
        "is_fraud_label int, reason_codes array<string>",
    )
    fact = build_fact_transactions(scored)
    row = fact.first()
    assert row["reason_codes"] == ["high_amount", "velocity"]
    assert row["is_confirmed_fraud"] == 1
    assert row["date_key"] == 20261201


def test_dim_date_marks_weekends(spark):
    dim = build_dim_date(spark, "2026-12-05", "2026-12-06")
    rows = {r["date_key"]: r for r in dim.collect()}
    assert rows[20261205]["is_weekend"] is True  # Saturday
    assert rows[20261205]["day_name"] == "Saturday"
    assert rows[20261206]["is_weekend"] is True  # Sunday
    assert rows[20261206]["month_name"] == "December"
