"""https://github.com/fabricks-framework/fabricks/issues/285:
without rectify the cached current view holds only the join columns, and the merge still gives the same rows.
"""

from pyspark.sql.types import Row
import pytest

from fabricks.cdc import SCD1, SCD2
from fabricks.cdc.base.merger import Merger


@pytest.mark.parametrize("cdc_class", [SCD1, SCD2])
def test_narrow_current_view_merges_changed_and_new_keys(local_spark, monkeypatch, cdc_class):
    cdc = cdc_class("cdc", "narrow_current_view", cdc_class.__name__, spark=local_spark)

    def frame(rows):
        return local_spark.createDataFrame(
            [Row(id=i, name=n, __source="s", __operation="upsert", __timestamp=t) for i, n, t in rows]
        )

    cdc.update(frame([(1, "a", "2024-01-01"), (2, "b", "2024-01-01")]), keys="id", add_key=True, rectify=False)
    batch = frame([(1, "a2", "2024-01-02"), (2, "b", "2024-01-02"), (3, "c", "2024-01-02")])
    # the view only lives during the merge (#288): read its columns from inside it
    seen = []
    original = Merger.get_merge_query

    def spy(self, src, *args, **kwargs):
        name = f"global_temp.{self.qualified_name}__current{kwargs['view_suffix']}"
        seen.append(sorted(local_spark.table(name).columns))
        return original(self, src, *args, **kwargs)

    monkeypatch.setattr(Merger, "get_merge_query", spy)
    cdc.update(batch, keys="id", add_key=True, rectify=False)

    assert seen == [["__hash", "__key", "__source"]]

    target = cdc.table.dataframe
    if cdc_class is SCD2:
        target = target.where("__is_current")
    assert sorted((r.id, r.name) for r in target.collect()) == [(1, "a2"), (2, "b"), (3, "c")]
    assert cdc.table.dataframe.count() == (4 if cdc_class is SCD2 else 3), "unchanged key 2 must not get a version"
