"""Issue #288: parallel merges into one table with different `update_where` must not share the `__current` view."""

import pytest

from fabricks.cdc import NoCDC
from tests.unit.config._helpers import probe_spark, src


def _cdc(spark, monkeypatch) -> NoCDC:
    cdc = NoCDC("fabricks", "gold", "dependencies", spark=spark)
    monkeypatch.setattr(type(cdc.table), "exists", lambda _: True)

    def get_data(source, **kwargs):
        cdc.get_query(source, **kwargs)
        return source

    monkeypatch.setattr(cdc, "get_data", get_data)
    monkeypatch.setattr(cdc, "get_merge_query", lambda *_, **__: "merge")
    return cdc


def _merge(spark, monkeypatch, job_id: str) -> None:
    probe = spark.sql.side_effect
    monkeypatch.setattr(spark.sql, "side_effect", lambda query, *_, **__: probe(query))
    _cdc(spark, monkeypatch).merge(
        src(["dependency_id", "__key"], is_empty=False),
        mode="update",
        delete_missing=True,
        uuid=True,
        update_where=f"job_id = '{job_id}'",
    )


def _views(spark) -> list[str]:
    cached = [c.args[0].split()[-1] for c in spark.sql.call_args_list if c.args[0].lstrip().startswith("cache lazy")]
    return [v.removeprefix("global_temp.") for v in cached]


@pytest.fixture
def spark():
    return probe_spark()


def test_merges_do_not_share_the_current_view(spark, monkeypatch):
    _merge(spark, monkeypatch, "a")
    _merge(spark, monkeypatch, "b")

    first, second = _views(spark)
    assert first != second


def test_merge_drops_its_views(spark, monkeypatch):
    _merge(spark, monkeypatch, "a")

    (view,) = _views(spark)
    dropped = [c.args[0] for c in spark.catalog.dropGlobalTempView.call_args_list]
    assert dropped.count(view) == 2  # before caching, and after the merge
    assert {view.replace("__current", kind) for kind in ("__merge", "__data")} <= set(dropped)
