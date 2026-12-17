"""append(), overwrite() and merge() on tables with an IDENTITY column and GENERATED columns, as Fabricks creates them
(`table_options.identity`, `table_options.generated_columns`). append and overwrite write with
`df.writeTo(table).option("mergeSchema", "true")`; the dataframe never carries the identity or generated columns."""

import json
from pathlib import Path

from pyspark.sql import functions
import pytest

from fabricks.cdc import SCD1, NoCDC

# a generated column's definition is the DDL after its name: type and clause
GENERATED = {"__generated_double": "int generated always as (id * 2)"}
KEYS = {"keys": "id", "add_key": True, "add_hash": True}


def _table(spark, cls, name):
    cdc = cls("cdc", f"idgen_{name}", "case", spark=spark)
    if cdc.table.exists():
        cdc.table.drop()
    return cdc


def _frame(spark, *ids, extra=False):
    rows = [(i, f"n{i}") for i in ids]
    df = spark.createDataFrame(rows, "id int, name string")
    return df.withColumn("extra", functions.lit("x")) if extra else df


def _collect(df, *columns):
    return sorted(tuple(r) for r in df.select(*columns).collect())


def _rows(cdc, *columns):
    return _collect(cdc.table.dataframe, *columns)


def _delta_log(cdc):
    return Path(str(cdc.table.delta_path).removeprefix("file:")) / "_delta_log"


def _definitions(cdc):
    """(column, key) -> value of every identity and generation entry in the table's latest schema, from the delta log.
    The identity high-water mark is left out: it moves with every write."""
    log = cdc.spark.read.json(f"{cdc.table.delta_path}/_delta_log/*.json").where("metaData is not null")
    latest = log.orderBy(functions.input_file_name().desc()).first()["metaData"]["schemaString"]
    return {
        (field["name"], key): value
        for field in json.loads(latest)["fields"]
        for key, value in field["metadata"].items()
        if key.startswith(("delta.identity", "delta.generationExpression")) and key != "delta.identity.highWaterMark"
    }


def _last_commit_removes(cdc):
    """The partition values of the files the latest commit removed."""
    last = max(_delta_log(cdc).glob("*.json"))
    removes = cdc.spark.read.json(str(last)).where("remove is not null").select("remove.partitionValues.part")
    return [r[0] for r in removes.collect()]


def _assert_identity_and_generated(cdc, ids):
    rows = _rows(cdc, "id", "__identity", "__generated_double")
    assert [r[0] for r in rows] == sorted(ids)
    identities = [r[1] for r in rows]
    assert None not in identities
    assert len(set(identities)) == len(identities), "identity values must be unique"
    assert all(r[2] == r[0] * 2 for r in rows), "the generated column must be computed"


@pytest.mark.parametrize("with_identity", [True, False], ids=["identity", "generated-only"])
def test_append_assigns_identity_and_computes_generated_columns(local_spark, with_identity):
    cdc = _table(local_spark, NoCDC, f"append_{with_identity}")

    cdc.append(_frame(local_spark, 1, 2), identity=with_identity, generated_columns=GENERATED)
    first = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()} if with_identity else {}
    cdc.append(_frame(local_spark, 3, 4, 5))

    rows = _rows(cdc, "id", "__generated_double")
    assert rows == [(i, i * 2) for i in (1, 2, 3, 4, 5)]
    if with_identity:
        _assert_identity_and_generated(cdc, [1, 2, 3, 4, 5])
        latest = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()}
        assert all(latest[i] == first[i] for i in first), "an append must not change existing identities"
        assert min(latest[i] for i in (3, 4, 5)) > max(first.values()), "identity values keep increasing"


def test_complete_replaces_the_table_and_keeps_the_identity_and_generated_definitions(local_spark):
    cdc = _table(local_spark, NoCDC, "complete")

    cdc.complete(_frame(local_spark, 1, 2, 3), identity=True, generated_columns=GENERATED)
    before = _definitions(cdc)
    assert before == {
        ("__identity", "delta.identity.start"): 1,
        ("__identity", "delta.identity.step"): 1,
        ("__identity", "delta.identity.allowExplicitInsert"): True,
        ("__generated_double", "delta.generationExpression"): "`id` * 2",
    }, before

    cdc.complete(_frame(local_spark, 7, 8))

    _assert_identity_and_generated(cdc, [7, 8])
    assert _definitions(cdc) == before, "the overwrite must keep the values of the identity and generated definitions"


def test_dynamic_overwrite_replaces_only_the_written_partitions(local_spark):
    cdc = _table(local_spark, NoCDC, "dynamic")
    frame = lambda *rows: local_spark.createDataFrame(list(rows), "id int, part string, name string")  # noqa: E731

    cdc.overwrite(
        frame((1, "a", "n1"), (2, "b", "n2")),
        identity=True,
        generated_columns=GENERATED,
        partitioning=True,
        partition_by=["part"],
    )
    b_before = _collect(cdc.table.dataframe.where("part = 'b'"), "id", "__identity", "__generated_double")
    cdc.overwrite(frame((3, "a", "n3")), dynamic=True)

    rows = _rows(cdc, "id", "part", "__generated_double")
    assert rows == [(2, "b", 4), (3, "a", 6)], "partition a is replaced, partition b is untouched"
    assert _collect(cdc.table.dataframe.where("part = 'b'"), "id", "__identity", "__generated_double") == b_before, (
        "partition b keeps its rows and their identity values"
    )
    removed = _last_commit_removes(cdc)
    assert removed
    assert set(removed) == {"a"}, f"the overwrite commit removed files of partitions {sorted(set(removed))}"
    identities = [r[0] for r in _rows(cdc, "__identity")]
    assert None not in identities
    assert len(set(identities)) == 2


def test_overwrite_with_update_where_is_dynamic(local_spark):
    cdc = _table(local_spark, NoCDC, "update_where")
    frame = lambda *rows: local_spark.createDataFrame(list(rows), "id int, part string, name string")  # noqa: E731

    cdc.overwrite(
        frame((1, "a", "n1"), (2, "b", "n2")), identity=True, partitioning=True, partition_by=["part"], **KEYS
    )
    cdc.overwrite(frame((3, "a", "n3")), update_where="part = 'a'", **KEYS)

    assert _rows(cdc, "id", "part") == [(2, "b"), (3, "a")]


def test_scd1_merge_with_identity_keeps_identities_and_computes_generated_columns(local_spark):
    cdc = _table(local_spark, SCD1, "merge")
    ops = {"__operation": "upsert", "__timestamp": "2022-01-01 00:00:00"}

    def batch(*ids, timestamp="2022-01-01 00:00:00", suffix=""):
        rows = [(i, f"n{i}{suffix}", "upsert", timestamp) for i in ids]
        return local_spark.createDataFrame(rows, "id int, name string, __operation string, __timestamp string")

    assert ops
    cdc.update(batch(1, 2), identity=True, generated_columns=GENERATED, **KEYS)
    first = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()}

    cdc.update(batch(2, 3, timestamp="2022-01-02 00:00:00", suffix="b"), **KEYS)

    _assert_identity_and_generated(cdc, [1, 2, 3])
    latest = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()}
    assert latest[1] == first[1]
    assert latest[2] == first[2], "an updated row keeps its identity"
    assert latest[3] > max(first.values()), "the inserted row gets an identity above every earlier one"
    assert dict(_rows(cdc, "id", "name"))[2] == "n2b"


def test_append_adds_a_new_source_column_and_keeps_identity_and_generated(local_spark):
    cdc = _table(local_spark, NoCDC, "append_new_column")

    cdc.append(_frame(local_spark, 1, 2), identity=True, generated_columns=GENERATED)
    first = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()}
    cdc.append(_frame(local_spark, 3, 4, extra=True))

    assert "extra" in cdc.table.dataframe.columns
    assert _rows(cdc, "id", "extra") == [(1, None), (2, None), (3, "x"), (4, "x")]
    _assert_identity_and_generated(cdc, [1, 2, 3, 4])
    latest = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()}
    assert all(latest[i] == first[i] for i in first)
    assert min(latest[3], latest[4]) > max(first.values()), "identity values keep increasing"


def test_complete_adds_a_new_source_column_and_keeps_identity_and_generated(local_spark):
    cdc = _table(local_spark, NoCDC, "complete_new_column")

    cdc.complete(_frame(local_spark, 1, 2), identity=True, generated_columns=GENERATED)
    cdc.complete(_frame(local_spark, 3, 4, extra=True))

    assert _rows(cdc, "id", "extra") == [(3, "x"), (4, "x")]
    _assert_identity_and_generated(cdc, [3, 4])
    assert {name for name, _ in _definitions(cdc)} == {"__identity", "__generated_double"}
    assert _definitions(cdc)[("__generated_double", "delta.generationExpression")] == "`id` * 2"


def test_scd1_schema_evolution_leaves_the_identity_column_alone(local_spark):
    cdc = _table(local_spark, SCD1, "merge_new_column")
    cols = "id int, name string, __operation string, __timestamp string"
    first = local_spark.createDataFrame([(1, "n1", "upsert", "2022-01-01 00:00:00")], cols)
    cdc.update(first, identity=True, generated_columns=GENERATED, **KEYS)
    before = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()}

    second = local_spark.createDataFrame(
        [(1, "n1b", "upsert", "2022-01-02 00:00:00"), (2, "n2", "upsert", "2022-01-02 00:00:00")], cols
    ).withColumn("extra", functions.lit("x"))
    cdc.update_schema(second, **KEYS)
    cdc.update(second, **KEYS)

    assert "extra" in cdc.table.dataframe.columns
    _assert_identity_and_generated(cdc, [1, 2])
    after = {r["id"]: r["__identity"] for r in cdc.table.dataframe.collect()}
    assert after[1] == before[1]
    assert after[2] > max(before.values()), "the inserted row gets an identity above every earlier one"
