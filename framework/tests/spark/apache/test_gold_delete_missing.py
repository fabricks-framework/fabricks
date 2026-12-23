"""Issue #251: a gold nocdc `mode: update` job with `delete_missing: true` hard deletes keys absent from the source;
without the option the same run keeps them."""

import pytest

from fabricks.cdc import NoCDC
from fabricks.cdc.base.merger import Merger
from fabricks.core import get_job

COLUMNS = ["__key", "id", "name"]


@pytest.mark.parametrize(
    ("item", "expected"),
    [("nocdc_update_delete_missing", [(1, "changed")]), ("nocdc_update", [(1, "changed"), (2, "two")])],
)
def test_gold_nocdc_update_delete_missing(local_spark, item, expected):
    job = get_job(step="gold", topic="cdc", item=item)
    first = local_spark.createDataFrame([("1", 1, "one"), ("2", 2, "two")], COLUMNS)
    second = local_spark.createDataFrame([("1", 1, "changed")], COLUMNS)

    job.for_each_batch(first)
    job.for_each_batch(second)

    rows = job.table.dataframe.orderBy("id").collect()
    assert [(row.id, row.name) for row in rows] == expected


def test_gold_nocdc_delete_missing_skips_merge_without_changes(local_spark, monkeypatch):
    """Issue #278: an unchanged `delete_missing` load must not run a MERGE (Delta commits nothing, but still scans)."""
    job = get_job(step="gold", topic="cdc", item="nocdc_update_delete_missing")
    df = local_spark.createDataFrame([("1", 1, "one")], COLUMNS)
    job.for_each_batch(df)

    merges = []
    original = Merger.get_merge_query
    monkeypatch.setattr(Merger, "get_merge_query", lambda self, *a, **kw: merges.append(1) or original(self, *a, **kw))
    job.for_each_batch(df)

    assert not merges


def test_delete_missing_without_changes_still_adds_new_columns(local_spark):
    """Issue #278: skipping the MERGE must not skip its schema evolution (empty target, empty source, new column)."""
    cdc = NoCDC("gold", "issue_278", "schema_evolution")
    cdc.delete_missing(local_spark.createDataFrame([], "id int"), keys=["id"])

    cdc.delete_missing(local_spark.createDataFrame([], "id int, added string"), keys=["id"])

    assert "added" in cdc.table.columns


def test_gold_nocdc_delete_missing_caches_change_set(local_spark, monkeypatch):
    """Issue #278: the emptiness check and the MERGE must share one evaluation of the change set."""
    job = get_job(step="gold", topic="cdc", item="nocdc_update_delete_missing")
    job.for_each_batch(local_spark.createDataFrame([("1", 1, "one")], COLUMNS))

    seen = []
    original = Merger.get_merge_query

    def spy(self, src, *args, **kwargs):
        seen.append((src, local_spark.catalog.isCached(src)))
        return original(self, src, *args, **kwargs)

    monkeypatch.setattr(Merger, "get_merge_query", spy)
    job.for_each_batch(local_spark.createDataFrame([("1", 1, "changed")], COLUMNS))

    [(view, cached)] = seen
    assert cached
    assert not local_spark.catalog.tableExists(view)  # dropped after the merge (#288)
    assert [row.name for row in job.table.dataframe.collect()] == ["changed"]
