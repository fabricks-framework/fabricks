"""Issue #275: scd2 `mode: update` without __source shares one watermark across unioned feeds, so a late feed's rows
are skipped. The update must fail (and so be restored) instead of silently dropping them."""

from pyspark.sql.types import Row
import pytest

from fabricks.cdc import SCD2
from fabricks.cdc.scd import LateRowsError


def _first(spark):
    cdc = SCD2("cdc", "late_rows", spark=spark)
    rows = [
        Row(id=42, status=5, __timestamp="2024-01-01 09:00:00"),
        Row(id=1, status=1, __timestamp="2024-01-01 09:00:00"),
    ]
    cdc.update(spark.createDataFrame(rows), keys="id", add_key=True)
    return cdc


def test_late_row_below_the_watermark_raises(local_spark):
    cdc = _first(local_spark)
    cdc.update(
        local_spark.createDataFrame([Row(id=1, status=2, __timestamp="2024-01-02 09:05:00")]), keys="id", add_key=True
    )

    late = [
        Row(id=42, status=7, __timestamp="2024-01-02 09:02:00"),
        Row(id=1, status=2, __timestamp="2024-01-02 09:05:00"),
    ]
    with pytest.raises(LateRowsError):
        cdc.update(local_spark.createDataFrame(late), keys="id", add_key=True)


def test_unchanged_rows_below_the_watermark_do_not_raise(local_spark):
    cdc = _first(local_spark)
    cdc.update(
        local_spark.createDataFrame([Row(id=1, status=2, __timestamp="2024-01-02 09:05:00")]), keys="id", add_key=True
    )

    # id 42 repeats its merged state at a later timestamp: deduplicated by hash, not skipped
    same = [
        Row(id=42, status=5, __timestamp="2024-01-02 09:02:00"),
        Row(id=1, status=2, __timestamp="2024-01-02 09:05:00"),
    ]
    cdc.update(local_spark.createDataFrame(same), keys="id", add_key=True)


def test_late_row_already_replaced_by_a_newer_version_raises(local_spark):
    cdc = _first(local_spark)
    # the newer version of id 42 arrives alone, moving the watermark past the late row
    cdc.update(
        local_spark.createDataFrame([Row(id=42, status=7, __timestamp="2024-01-02 09:10:00")]), keys="id", add_key=True
    )

    both = [
        Row(id=42, status=6, __timestamp="2024-01-02 09:02:00"),
        Row(id=42, status=7, __timestamp="2024-01-02 09:10:00"),
    ]
    with pytest.raises(LateRowsError):
        cdc.update(local_spark.createDataFrame(both), keys="id", add_key=True)
