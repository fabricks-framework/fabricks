"""https://github.com/fabricks-framework/fabricks/issues/285:
the cached current view holds only the columns its consumers read. Without rectify or a nocdc delete_missing the
only consumers are joins on the key, so caching every column of a large target costs minutes for nothing.
"""

import pytest
import sqlglot

from fabricks.cdc import SCD0, SCD1, SCD2, NoCDC
from tests.unit.config._helpers import probe_spark, sql_statements, src

_JOIN = {"__key", "__hash", "__source"}
_ALL = {"id", "name", "__source", "__key", "__hash"}


def _view_columns(cdc_class, **kwargs) -> set[str]:
    spark = probe_spark()
    cdc = cdc_class("cdc", "current_view", "columns", spark=spark)
    cdc.get_query(
        src(["id", "name", "__source"], is_empty=False), mode="update", add_key=True, add_hash=True, **kwargs
    )

    selects = [
        sqlglot.parse_one(s, read="databricks")
        for s in sql_statements(spark)
        if "current_view" in s and "slices" not in s and not s.lower().startswith(("select count", "cache"))
    ]
    assert len(selects) == 1, sql_statements(spark)
    return set(selects[0].named_selects)


@pytest.mark.parametrize("cdc_class", [NoCDC, SCD1, SCD2])
def test_only_the_join_columns_are_cached(cdc_class):
    assert _view_columns(cdc_class, rectify=False) == _JOIN


def test_scd0_never_compares_the_hash():
    assert _view_columns(SCD0, rectify=False) == _JOIN - {"__hash"}


def test_historize_daily_also_needs_the_version_start():
    assert _view_columns(SCD2, rectify=False, historize_daily=True) == _JOIN | {"__timestamp"}


@pytest.mark.parametrize(
    ("cdc_class", "kwargs"),
    [
        pytest.param(SCD1, {"rectify": True}, id="rectify"),
        pytest.param(NoCDC, {"delete_missing": True}, id="nocdc-delete-missing"),
    ],
)
def test_full_row_consumers_keep_every_column(cdc_class, kwargs):
    assert _view_columns(cdc_class, **kwargs) >= _ALL
