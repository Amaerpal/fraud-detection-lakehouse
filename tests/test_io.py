"""The io helpers back the idempotency claim in the README, so test them on Delta."""

from fraud_pipeline.io import upsert_delta, write_delta


def read(spark, path):
    return spark.read.format("delta").load(path)


def test_write_delta_round_trip(spark, tmp_path):
    path = str(tmp_path / "transactions")
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string")
    write_delta(df, path)
    assert read(spark, path).count() == 2


def test_write_delta_appends(spark, tmp_path):
    path = str(tmp_path / "append")
    df = spark.createDataFrame([(1, "a")], "id int, v string")
    write_delta(df, path)
    write_delta(df, path, mode="append")
    assert read(spark, path).count() == 2


def test_write_delta_partitions_by_column(spark, tmp_path):
    path = str(tmp_path / "partitioned")
    df = spark.createDataFrame([(1, 20261201), (2, 20261202)], "id int, date_key int")
    write_delta(df, path, partition_by=["date_key"])
    assert [f.name for f in read(spark, path).schema.fields][-1] == "date_key"
    assert read(spark, path).count() == 2


def test_upsert_creates_the_table_first(spark, tmp_path):
    path = str(tmp_path / "upsert")
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string")
    upsert_delta(spark, df, path, key="id")
    assert read(spark, path).count() == 2


def test_upsert_updates_and_inserts_without_duplicates(spark, tmp_path):
    path = str(tmp_path / "merge")
    upsert_delta(spark, spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string"), path, key="id")
    upsert_delta(spark, spark.createDataFrame([(2, "b2"), (3, "c")], "id int, v string"), path, key="id")
    rows = {r.id: r.v for r in read(spark, path).collect()}
    assert rows == {1: "a", 2: "b2", 3: "c"}


def test_upsert_is_idempotent(spark, tmp_path):
    path = str(tmp_path / "idempotent")
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string")
    upsert_delta(spark, df, path, key="id")
    upsert_delta(spark, df, path, key="id")
    assert read(spark, path).count() == 2
