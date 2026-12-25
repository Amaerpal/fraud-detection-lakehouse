"""Run the gold views against small local tables.

Nothing else checks these files: a typo in the SQL only shows up when Power BI breaks, and by then
the warehouse has already failed a refresh. The view bodies are plain Spark SQL, so they can be run
here with the catalog prefix stripped.
"""

import re
from datetime import datetime
from pathlib import Path

SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "gold"


def select_body(filename):
    text = (SQL_DIR / filename).read_text()
    body = re.split(r"\bAS\b", text, maxsplit=1, flags=re.IGNORECASE)[1]
    return re.sub(r"fraud\.gold\.", "", body)


def fact(spark):
    rows = [
        (
            "t1",
            20261201,
            "c1",
            "m1",
            "ECOM",
            "US",
            3000.0,
            90,
            "CRITICAL",
            3,
            1200.0,
            1,
            1,
            datetime(2026, 12, 1, 2, 0),
            ["rule_high_amount", "rule_night_ecom"],
        ),
        (
            "t2",
            20261201,
            "c2",
            "m1",
            "POS",
            "US",
            20.0,
            10,
            "LOW",
            1,
            0.0,
            0,
            0,
            datetime(2026, 12, 1, 12, 0),
            [],
        ),
        (
            "t3",
            20261202,
            "c1",
            "m2",
            "ECOM",
            "US",
            5000.0,
            70,
            "HIGH",
            2,
            0.0,
            1,
            0,
            datetime(2026, 12, 2, 3, 0),
            ["rule_high_amount"],
        ),
    ]
    return spark.createDataFrame(
        rows,
        "transaction_id string, date_key int, customer_id string, merchant_id string, channel string, "
        "country string, amount double, risk_score int, risk_band string, txn_count_window int, "
        "implied_speed_kmh double, is_alert int, is_confirmed_fraud int, event_time timestamp, "
        "reason_codes array<string>",
    )


def dim_date(spark):
    rows = [
        (20261201, datetime(2026, 12, 1).date(), 2026, 12),
        (20261202, datetime(2026, 12, 2).date(), 2026, 12),
    ]
    return spark.createDataFrame(rows, "date_key int, date date, year int, month int")


def dim_merchant(spark):
    return spark.createDataFrame(
        [("m1", "grocery"), ("m2", "travel")], "merchant_id string, merchant_category string"
    )


def register(spark):
    fact(spark).createOrReplaceTempView("fact_transactions")
    dim_date(spark).createOrReplaceTempView("dim_date")
    dim_merchant(spark).createOrReplaceTempView("dim_merchant")


def test_alert_queue_returns_only_alerts_with_reasons(spark):
    register(spark)
    out = spark.sql(select_body("vw_alert_queue.sql")).collect()
    assert [r.transaction_id for r in out] == ["t1", "t3"]  # highest risk first
    assert out[0].reason_codes == ["rule_high_amount", "rule_night_ecom"]


def test_customer_risk_keeps_customers_with_alerts(spark):
    register(spark)
    out = {r.customer_id: r for r in spark.sql(select_body("vw_customer_risk.sql")).collect()}
    assert set(out) == {"c1"}
    assert out["c1"].alert_count_30d == 2
    assert out["c1"].max_risk_score == 90


def test_rule_performance_scores_the_rules(spark):
    register(spark)
    out = spark.sql(select_body("vw_rule_performance.sql")).collect()
    assert len(out) == 1  # both days are in December 2026
    row = out[0]
    assert row.txn_count == 3
    assert row.alerts == 2
    assert row.true_positives == 1
    assert row.precision == 0.5  # one of two alerts was confirmed fraud
    assert row.recall == 1.0  # the only confirmed fraud was alerted


def test_alert_reason_mix_counts_each_rule(spark):
    register(spark)
    out = {
        (r.date_key, r.rule): r.alert_count
        for r in spark.sql(select_body("vw_alert_reason_mix.sql")).collect()
    }
    assert out == {
        (20261201, "rule_high_amount"): 1,
        (20261201, "rule_night_ecom"): 1,
        (20261202, "rule_high_amount"): 1,
    }
