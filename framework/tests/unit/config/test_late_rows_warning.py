"""https://github.com/fabricks-framework/fabricks/issues/275: without a `__source` column the update slice shares one
watermark across every unioned table, so a late row from a lagging table is dropped silently. The slice probe must
warn when rows below the watermark are missing from the target."""

from unittest.mock import MagicMock

import pytest

from fabricks.cdc import SCD2
from tests.unit.config._helpers import probe_spark, sql_statements, src


@pytest.fixture
def logger(monkeypatch):
    mock = MagicMock(name="logger")
    monkeypatch.setattr("fabricks.cdc.base.processor.DEFAULT_LOGGER", mock)
    return mock


def _get_query(spark, columns: list[str]) -> None:
    SCD2("cdc", "late_rows", spark=spark).get_query(
        src(columns, is_empty=False), mode="update", slice="update", add_key=True, add_hash=True
    )


def _late_probes(spark) -> list[str]:
    return [s for s in sql_statements(spark) if "as `late`" in s.lower()]


def test_warns_when_rows_below_the_watermark_are_missing_from_the_target(logger):
    spark = probe_spark(rows=3, sources=None)

    _get_query(spark, ["id", "name", "__timestamp"])

    assert len(_late_probes(spark)) == 1
    assert [c.args[0] for c in logger.warning.call_args_list] == [
        "3 source rows are older than the update watermark and missing from the target, add a __source column"
    ]


def test_no_warning_when_nothing_is_late(logger):
    _get_query(probe_spark(rows=0, sources=None), ["id", "name", "__timestamp"])

    logger.warning.assert_not_called()


def test_no_late_probe_when_the_slice_is_per_source(logger):
    spark = probe_spark(rows=3)

    _get_query(spark, ["id", "name", "__timestamp", "__source"])

    assert _late_probes(spark) == []
    logger.warning.assert_not_called()


def test_a_failing_late_probe_is_logged_and_does_not_fail_the_load(logger):
    spark = probe_spark(sources=None)
    answer = spark.sql.side_effect

    def _sql(sql: str) -> MagicMock:
        if "as `late`" in sql.lower():
            raise ValueError("UNRESOLVED_COLUMN")
        return answer(sql)

    spark.sql.side_effect = _sql

    _get_query(spark, ["id", "name", "__timestamp"])

    assert [c.args[0] for c in logger.warning.call_args_list] == ["fail to check for late rows"]
