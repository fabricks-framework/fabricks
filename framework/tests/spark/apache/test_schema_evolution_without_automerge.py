"""Serverless refuses `spark.databricks.delta.schema.autoMerge.enabled`, so every write that adds source columns must
request schema evolution itself (issue #270)."""

import pytest

from fabricks.cdc import SCD1, NoCDC
from tests.spark.apache.cdc_frames import rows

KEYS = {"keys": "id", "add_key": True, "add_hash": True, "deduplicate": False}
D1, D2 = "2022-01-01 00:00:00", "2022-01-02 00:00:00"


@pytest.fixture(autouse=True)
def _auto_merge_off(local_spark):
    local_spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")


def _frame(spark, with_new_column: bool, empty: bool = False):
    cells = ("name", "upsert", D1)
    if with_new_column:
        return spark.createDataFrame(
            [(1, *cells, "x")], "id int, name string, __operation string, __timestamp string, new_col string"
        )
    data = [] if empty else [(1, *cells)]
    return spark.createDataFrame(data, "id int, name string, __operation string, __timestamp string")


def _nocdc(spark, name: str) -> NoCDC:
    return NoCDC("cdc", f"schema_evolution_{name}", "case", spark=spark)


def test_scd1_merge_adds_new_source_column_without_auto_merge(local_spark):
    scd1 = SCD1("cdc", "schema_evolution_scd1", "case", spark=local_spark)
    scd1.update(_frame(local_spark, with_new_column=False, empty=True), **KEYS)

    scd1.update(_frame(local_spark, with_new_column=True), **KEYS)

    assert rows(scd1.table, "new_col") == [("x",)]


@pytest.mark.parametrize("write", ["update", "append", "complete"])
def test_write_adds_new_source_column_without_auto_merge(local_spark, write):
    nocdc = _nocdc(local_spark, write)
    # an update on a table that already has rows reads the target with the source columns first, so
    # it only reaches the MERGE itself while the table is empty (jobs call update_schema() beforehand)
    nocdc.update(_frame(local_spark, with_new_column=False, empty=write == "update"), **KEYS)

    getattr(nocdc, write)(_frame(local_spark, with_new_column=True), **KEYS)

    assert "new_col" in nocdc.table.dataframe.columns
    assert ("x",) in rows(nocdc.table, "new_col")
