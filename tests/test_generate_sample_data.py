"""The generator feeds every demo and the local smoke run, so keep it honest."""

import sys
from pathlib import Path

import pytest

from fraud_pipeline.schemas import RAW_TRANSACTION_SCHEMA, VALID_CHANNELS, VALID_CURRENCIES

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "data"))

import generate_sample_data as gen


def test_columns_match_the_bronze_schema():
    row = next(gen.generate(5))
    assert list(row) == [field.name for field in RAW_TRANSACTION_SCHEMA.fields]


def test_same_seed_gives_the_same_rows():
    assert list(gen.generate(50, seed=7)) == list(gen.generate(50, seed=7))


def test_generated_rows_would_pass_silver_validation():
    for row in gen.generate(500, seed=3):
        assert row["currency"] in VALID_CURRENCIES
        assert row["channel"] in VALID_CHANNELS
        assert -90 <= row["latitude"] <= 90
        assert -180 <= row["longitude"] <= 180
        assert row["amount"] > 0
        assert row["transaction_id"]


def test_generator_injects_some_fraud():
    labels = [row["is_fraud_label"] for row in gen.generate(1000, seed=11)]
    assert set(labels) == {0, 1}
    assert 0 < sum(labels) < len(labels) // 5


@pytest.mark.parametrize("rows", [1, 200])
def test_row_count_is_honoured(rows):
    assert len(list(gen.generate(rows, seed=1))) == rows
