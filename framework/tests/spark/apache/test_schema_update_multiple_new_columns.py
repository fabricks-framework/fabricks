"""A source that gains several columns at once must get all of them added to the target before the merge query."""

from tests.spark.apache.test_job_options import _iteration


def test_all_new_source_columns_are_added_to_a_table_with_rows(local_spark, fresh_job):
    job = fresh_job("silver", "king_and_queen", "scd1")
    job.for_each_batch(_iteration(local_spark, 1))

    batch = _iteration(local_spark, 2).selectExpr(
        "*", "cast(1 as smallint) as new_col_a", "cast(1 as smallint) as new_col_b"
    )
    job._for_each_batch(batch)

    assert {"newField", "new_col_a", "new_col_b"} <= set(job.table.dataframe.columns)
