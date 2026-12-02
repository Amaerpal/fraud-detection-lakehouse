import pytest

from fraud_pipeline.quality import (
    DataQualityError,
    assert_max_null_rate,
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
