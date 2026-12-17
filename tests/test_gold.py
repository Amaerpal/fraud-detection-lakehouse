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


def _silver(spark, rows):
    return spark.createDataFrame(
        rows,
        "transaction_id string, merchant_id string, merchant_category string, country string, "
        "customer_id string, card_id string, event_time timestamp, amount double",
    )


def test_dim_merchant_uses_most_common_category(spark):
    from datetime import datetime

    from fraud_pipeline.gold import build_dim_merchant

    ts = datetime(2026, 12, 1, 10, 0)
    rows = [
        (f"t{i}", "m1", "grocery", "US", "c1", "card1", ts, 10.0) for i in range(3)
    ] + [
        ("t9", "m1", "fuel", "GB", "c2", "card2", ts, 10.0),
        ("t10", "m2", "fuel", "US", "c1", "card1", ts, 10.0),
        ("t11", "m2", "grocery", "US", "c1", "card1", ts, 10.0),
    ]
    dim = {r.merchant_id: r for r in build_dim_merchant(_silver(spark, rows)).collect()}
    assert dim["m1"].merchant_category == "grocery"  # 3 grocery rows beat 1 fuel row
    assert dim["m1"].country_count == 2  # counted across all rows, not one category
    assert dim["m2"].merchant_category == "fuel"  # tie broken alphabetically
    assert dim["m2"].country_count == 1


def test_dim_customer_summarises_each_customer(spark):
    from datetime import datetime

    from fraud_pipeline.gold import build_dim_customer

    rows = [
        ("t1", "m1", "grocery", "US", "c1", "card1", datetime(2026, 12, 1, 9, 0), 10.0),
        ("t2", "m1", "grocery", "US", "c1", "card2", datetime(2026, 12, 3, 9, 0), 20.0),
        ("t3", "m2", "fuel", "US", "c2", "card3", datetime(2026, 12, 2, 9, 0), 40.0),
    ]
    dim = {r.customer_id: r for r in build_dim_customer(_silver(spark, rows)).collect()}
    assert dim["c1"].first_seen_at == datetime(2026, 12, 1, 9, 0)
    assert dim["c1"].last_seen_at == datetime(2026, 12, 3, 9, 0)
    assert dim["c1"].card_count == 2
    assert dim["c1"].avg_amount == 15.0
    assert dim["c2"].card_count == 1


def test_daily_summary_aggregates_by_day_channel_country(spark):
    from datetime import date

    from fraud_pipeline.gold import build_daily_fraud_summary

    fact = spark.createDataFrame(
        [
            (20261201, "ECOM", "US", 100.0, 1, 1, 90),
            (20261201, "ECOM", "US", 50.0, 0, 0, 20),
            (20261201, "POS", "US", 30.0, 0, 0, 10),
            (20261202, "ECOM", "US", 70.0, 1, 0, 65),
        ],
        "date_key int, channel string, country string, amount double, is_alert int, "
        "is_confirmed_fraud int, risk_score int",
    )
    rows = {(r.date_key, r.channel): r for r in build_daily_fraud_summary(fact).collect()}

    ecom_day_one = rows[(20261201, "ECOM")]
    assert ecom_day_one.txn_count == 2
    assert ecom_day_one.txn_amount == 150.0
    assert ecom_day_one.alert_count == 1
    assert ecom_day_one.confirmed_fraud_count == 1
    assert ecom_day_one.confirmed_fraud_amount == 100.0
    assert ecom_day_one.avg_risk_score == 55.0

    pos_day_one = rows[(20261201, "POS")]
    assert pos_day_one.alert_count == 0
    assert pos_day_one.confirmed_fraud_amount == 0.0

    ecom_day_two = rows[(20261202, "ECOM")]
    assert ecom_day_two.alert_count == 1
    assert ecom_day_two.confirmed_fraud_count == 0  # alert raised, not confirmed
    assert date(2026, 12, 2).strftime("%Y%m%d") == "20261202"
