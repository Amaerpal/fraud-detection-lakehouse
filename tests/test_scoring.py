from datetime import datetime

from fraud_pipeline.features import build_features
from fraud_pipeline.scoring import add_risk_score


def test_risk_score_bands(spark):
    rows = [
        ("calm", "c1", "u1", datetime(2026, 1, 1, 12, 0), 20.0, 28.61, 77.20, "POS"),
        ("risky", "c2", "u2", datetime(2026, 1, 1, 2, 0), 5000.0, 28.61, 77.20, "ECOM"),
        ("risky2", "c2", "u2", datetime(2026, 1, 1, 2, 20), 5000.0, 40.71, -74.00, "ECOM"),
    ]
    df = spark.createDataFrame(
        rows,
        "transaction_id string, card_id string, customer_id string, event_time timestamp, "
        "amount double, latitude double, longitude double, channel string",
    )
    out = {r.transaction_id: r for r in add_risk_score(build_features(df)).collect()}
    assert out["calm"].risk_band == "LOW"
    assert out["risky"].rule_night_ecom == 1
    assert out["risky"].rule_high_amount == 1
    assert out["risky2"].is_alert == 1
    assert out["risky2"].risk_band in ("HIGH", "CRITICAL")
    assert out["risky2"].rule_impossible_travel == 1


def test_reason_codes_list_fired_rules(spark):
    rows = [
        ("calm", "c1", "u1", datetime(2026, 1, 1, 12, 0), 20.0, 28.61, 77.20, "POS"),
        ("night", "c2", "u2", datetime(2026, 1, 1, 2, 0), 5000.0, 28.61, 77.20, "ECOM"),
    ]
    df = spark.createDataFrame(
        rows,
        "transaction_id string, card_id string, customer_id string, event_time timestamp, "
        "amount double, latitude double, longitude double, channel string",
    )
    out = {r.transaction_id: r for r in add_risk_score(build_features(df)).collect()}
    assert out["calm"].reason_codes == []
    assert set(out["night"].reason_codes) == {"rule_high_amount", "rule_night_ecom"}


def test_score_caps_at_100(spark):
    # Eight small alternating transactions build history, then one huge far-away
    # transaction fires all five rules: 25 + 25 + 20 + 30 + 10 = 110, capped at 100.
    rows = [
        (
            f"t{i}",
            "c1",
            "u1",
            datetime(2026, 1, 1, 2, i * 3),
            10.0 if i % 2 == 0 else 20.0,
            28.61,
            77.20,
            "ECOM",
        )
        for i in range(8)
    ]
    rows.append(("big", "c1", "u1", datetime(2026, 1, 1, 2, 30), 9000.0, 40.71, -74.00, "ECOM"))
    df = spark.createDataFrame(
        rows,
        "transaction_id string, card_id string, customer_id string, event_time timestamp, "
        "amount double, latitude double, longitude double, channel string",
    )
    out = {r.transaction_id: r for r in add_risk_score(build_features(df)).collect()}
    big = out["big"]
    assert big.rule_high_amount == 1
    assert big.rule_velocity == 1
    assert big.rule_amount_outlier == 1
    assert big.rule_impossible_travel == 1
    assert big.rule_night_ecom == 1
    assert big.risk_score == 100
    assert big.risk_band == "CRITICAL"


def test_band_boundaries_come_from_config(spark):
    from fraud_pipeline.config import (
        RISK_ALERT_THRESHOLD,
        RISK_CRITICAL_THRESHOLD,
        RISK_MEDIUM_THRESHOLD,
    )

    rows = [
        # A single foreign transaction: impossible travel only, 30 points -> MEDIUM, no alert.
        ("travel", "c1", "u1", datetime(2026, 1, 1, 12, 0), 50.0, 28.61, 77.20, "POS"),
        ("travel2", "c1", "u1", datetime(2026, 1, 1, 12, 30), 50.0, 40.71, -74.00, "POS"),
    ]
    df = spark.createDataFrame(
        rows,
        "transaction_id string, card_id string, customer_id string, event_time timestamp, "
        "amount double, latitude double, longitude double, channel string",
    )
    out = {r.transaction_id: r for r in add_risk_score(build_features(df)).collect()}
    assert out["travel2"].risk_score == 30
    assert out["travel2"].risk_band == "MEDIUM"
    assert out["travel2"].is_alert == 0
    assert RISK_MEDIUM_THRESHOLD == 30
    assert RISK_ALERT_THRESHOLD > RISK_MEDIUM_THRESHOLD
    assert RISK_CRITICAL_THRESHOLD > RISK_ALERT_THRESHOLD


def test_docs_list_every_rule_with_its_weight():
    """The rules page is what reviewers read; keep it in step with the code."""
    import re
    from pathlib import Path

    from fraud_pipeline.scoring import RULE_WEIGHTS

    page = Path(__file__).resolve().parents[1] / "docs" / "rules.md"
    documented = {
        name: int(weight) for name, weight in re.findall(r"\| `(rule_[a-z_]+)` \| (\d+) \|", page.read_text())
    }
    assert documented == RULE_WEIGHTS
