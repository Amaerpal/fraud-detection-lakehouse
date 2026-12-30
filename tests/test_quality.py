import pytest

from fraud_pipeline.quality import (
    DataQualityError,
    assert_max_null_rate,
    assert_min_rows,
    assert_quarantine_ratio,
    assert_unique,
)


def test_unique_passes_and_fails(spark):
    assert_unique(spark.createDataFrame([(1,), (2,)], "id int"), "id")
    with pytest.raises(DataQualityError):
        assert_unique(spark.createDataFrame([(1,), (1,)], "id int"), "id")


def test_null_rate_limit(spark):
    df = spark.createDataFrame([(1,), (None,)], "v int")
    with pytest.raises(DataQualityError):
        assert_max_null_rate(df, ["v"], limit=0.1)


def test_quarantine_ratio():
    assert_quarantine_ratio(100, 2)
    with pytest.raises(DataQualityError):
        assert_quarantine_ratio(100, 20)


def test_min_rows_passes_and_returns_count(spark):
    df = spark.createDataFrame([(1,), (2,), (3,)], "id int")
    assert assert_min_rows(df, minimum=3) == 3


def test_min_rows_fails_on_empty_feed(spark):
    empty = spark.createDataFrame([], "id int")
    # The quarantine ratio alone would wave this through, which is why the row
    # count check exists.
    assert_quarantine_ratio(0, 0)
    with pytest.raises(DataQualityError, match="0 rows"):
        assert_min_rows(empty, minimum=1, name="landing drop")


def test_defaults_come_from_config():
    from inspect import signature

    from fraud_pipeline.config import MAX_NULL_RATE, QUARANTINE_RATIO_LIMIT
    from fraud_pipeline.quality import assert_max_null_rate, assert_quarantine_ratio

    assert signature(assert_max_null_rate).parameters["limit"].default == MAX_NULL_RATE
    assert signature(assert_quarantine_ratio).parameters["limit"].default == QUARANTINE_RATIO_LIMIT


def test_null_rate_counts_in_one_pass(spark):
    from fraud_pipeline.quality import null_rate

    df = spark.createDataFrame([(1, "a"), (2, None), (3, None), (4, "b")], "id int, v string")
    rates = null_rate(df, ["v"])
    assert rates == {"v": 0.5}


def test_null_rate_on_an_empty_table(spark):
    from fraud_pipeline.quality import null_rate

    empty = spark.createDataFrame([], "id int, v string")
    assert null_rate(empty, ["v"]) == {"v": 0.0}
