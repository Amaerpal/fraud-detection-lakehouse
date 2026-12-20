from datetime import datetime

from pyspark.sql import functions as F

from fraud_pipeline.features import add_amount_deviation, add_travel_speed, add_velocity, haversine_km


def txns(spark, rows):
    return spark.createDataFrame(
        rows,
        "transaction_id string, card_id string, customer_id string, event_time timestamp, "
        "amount double, latitude double, longitude double",
    )


def test_haversine_delhi_to_mumbai(spark):
    df = spark.createDataFrame([(28.61, 77.20, 19.07, 72.87)], "a double, b double, c double, d double")
    km = df.select(haversine_km(F.col("a"), F.col("b"), F.col("c"), F.col("d")).alias("km")).first().km
    assert 1100 < km < 1200


def test_velocity_counts_trailing_hour(spark):
    rows = [(f"t{i}", "c1", "u1", datetime(2026, 1, 1, 10, i * 10), 10.0, 0.0, 0.0) for i in range(4)]
    rows.append(("late", "c1", "u1", datetime(2026, 1, 1, 14, 0), 10.0, 0.0, 0.0))
    out = {r.transaction_id: r.txn_count_window for r in add_velocity(txns(spark, rows)).collect()}
    assert out["t3"] == 4
    assert out["late"] == 1


def test_amount_zscore_flags_outlier(spark):
    base = [(f"t{i}", "c1", "u1", datetime(2026, 1, 1, i, 0), 20.0 + (i % 2), 0.0, 0.0) for i in range(8)]
    base.append(("big", "c1", "u1", datetime(2026, 1, 1, 9, 0), 900.0, 0.0, 0.0))
    out = {r.transaction_id: r.amount_zscore for r in add_amount_deviation(txns(spark, base)).collect()}
    assert out["big"] > 3
    assert out["t0"] == 0.0


def test_impossible_travel_speed(spark):
    rows = [
        ("a", "c1", "u1", datetime(2026, 1, 1, 10, 0), 10.0, 28.61, 77.20),
        ("b", "c1", "u1", datetime(2026, 1, 1, 10, 30), 10.0, 40.71, -74.00),
    ]
    out = {r.transaction_id: r.implied_speed_kmh for r in add_travel_speed(txns(spark, rows)).collect()}
    assert out["a"] == 0.0
    assert out["b"] > 900


def test_night_flag_follows_the_configured_window(spark):
    from fraud_pipeline.config import NIGHT_END_HOUR, NIGHT_START_HOUR
    from fraud_pipeline.features import add_time_flags

    hours = [NIGHT_START_HOUR - 1, NIGHT_START_HOUR, NIGHT_END_HOUR - 1, NIGHT_END_HOUR, 12]
    rows = [(f"t{h}", datetime(2026, 1, 1, h % 24, 0), 10.0) for h in hours]
    df = spark.createDataFrame(rows, "transaction_id string, event_time timestamp, amount double")
    out = {r.transaction_id: r.is_night for r in add_time_flags(df).collect()}
    assert out[f"t{NIGHT_START_HOUR}"] == 1
    assert out[f"t{NIGHT_END_HOUR - 1}"] == 1
    assert out[f"t{NIGHT_END_HOUR}"] == 0
    assert out["t12"] == 0
