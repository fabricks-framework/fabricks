"""Issue #288: a merge that runs between another merge's `__current` view and its query must not delete that
other merge's out-of-scope rows. The interleaving is forced instead of raced."""

from pyspark.sql.types import Row

from fabricks.cdc import NoCDC
from fabricks.cdc.base.processor import Processor


def test_interleaved_merges_keep_each_others_rows(local_spark, monkeypatch):
    def cdc() -> NoCDC:
        return NoCDC("cdc", "parallel_merges", spark=local_spark)

    def rows(job_id: str, *parents: str):
        return local_spark.createDataFrame(
            [Row(dependency_id=f"{job_id}-{p}", job_id=job_id, parent=p) for p in parents]
        )

    def refresh(job_id: str, *parents: str) -> None:
        cdc().delete_missing(rows(job_id, *parents), keys=["dependency_id"], update_where=f"job_id = '{job_id}'")

    cdc().delete_missing(rows("a", "x").union(rows("b", "y", "z")), keys=["dependency_id"])

    original = Processor._materialize_current_view
    interleaved = []

    def interleave(self, *args, **kwargs):
        view = original(self, *args, **kwargs)
        if not interleaved:
            interleaved.append(True)
            refresh("b", "y", "z")
        return view

    monkeypatch.setattr(Processor, "_materialize_current_view", interleave)
    refresh("a", "x", "w")

    result = local_spark.sql(f"select dependency_id from {cdc().table}").collect()
    assert sorted(r.dependency_id for r in result) == ["a-w", "a-x", "b-y", "b-z"]
