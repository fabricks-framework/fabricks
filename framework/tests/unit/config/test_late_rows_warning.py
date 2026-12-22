"""https://github.com/fabricks-framework/fabricks/issues/275: without a `__source` column the update slice shares one
watermark across every unioned table, so a late row from a lagging table is dropped silently. When rows below the
watermark are missing from the target, an scd2 update must fail and an scd1 update must warn."""

from contextlib import suppress
import re
from unittest.mock import MagicMock

import pytest

from fabricks.cdc import SCD1, SCD2
from fabricks.cdc.base.processor import LateRowsError
from tests.unit.config._helpers import probe_spark, sql_statements, src

LATE = "3 source rows are older than the update watermark and missing from the target"


@pytest.fixture
def logger(monkeypatch):
    mock = MagicMock(name="logger")
    monkeypatch.setattr("fabricks.cdc.base.processor.DEFAULT_LOGGER", mock)
    return mock


def _get_query(spark, columns: list[str], cdc_cls: type = SCD2) -> None:
    cdc_cls("cdc", "late_rows", spark=spark).get_query(
        src(columns, is_empty=False), mode="update", slice="update", add_key=True, add_hash=True
    )


def _late_probes(spark) -> list[str]:
    return [s for s in sql_statements(spark) if "as `late`" in s.lower()]


def _failing_late_probe() -> MagicMock:
    spark = probe_spark(sources=None)
    answer = spark.sql.side_effect

    def _sql(sql: str) -> MagicMock:
        if "as `late`" in sql.lower():
            raise ValueError("UNRESOLVED_COLUMN")
        return answer(sql)

    spark.sql.side_effect = _sql
    return spark


def test_scd2_fails_when_rows_below_the_watermark_are_missing_from_the_target(logger):
    spark = probe_spark(rows=3, sources=None)

    with pytest.raises(LateRowsError, match=LATE):
        _get_query(spark, ["id", "name", "__timestamp"])

    assert len(_late_probes(spark)) == 1


def test_scd1_warns_when_rows_below_the_watermark_are_missing_from_the_target(logger):
    _get_query(probe_spark(rows=3, sources=None), ["id", "name", "__timestamp"], SCD1)

    assert [c.args[0].split(",")[0] for c in logger.warning.call_args_list] == [LATE]


def test_nothing_happens_when_nothing_is_late(logger):
    _get_query(probe_spark(rows=0, sources=None), ["id", "name", "__timestamp"])

    logger.warning.assert_not_called()


def test_no_late_probe_when_the_slice_is_per_source(logger):
    spark = probe_spark(rows=3)

    _get_query(spark, ["id", "name", "__timestamp", "__source"])

    assert _late_probes(spark) == []
    logger.warning.assert_not_called()


def test_a_failing_late_probe_fails_an_scd2_load(logger):
    with pytest.raises(ValueError, match="UNRESOLVED_COLUMN"):
        _get_query(_failing_late_probe(), ["id", "name", "__timestamp"])


def test_a_failing_late_probe_is_only_logged_for_scd1(logger):
    _get_query(_failing_late_probe(), ["id", "name", "__timestamp"], SCD1)

    assert [c.args[0] for c in logger.warning.call_args_list] == ["fail to check for late rows"]


def test_the_late_probe_reads_the_late_rows_once(logger):
    # Spark re-runs a CTE once per reference, so a second reference recomputes the whole source query
    spark = probe_spark(rows=3, sources=None)

    with pytest.raises(LateRowsError):
        _get_query(spark, ["id", "name", "__timestamp"])

    assert len(re.findall(r"(?:from|join)\s+`?__late`?", _late_probes(spark)[0], re.IGNORECASE)) == 1


def _query_source_statements(monkeypatch, columns: list[str], cdc_cls: type = SCD2, *, serverless: bool = False):
    monkeypatch.setattr("fabricks.cdc.base.processor.is_serverless", lambda: serverless)
    spark = probe_spark(rows=3, sources=None if "__source" not in columns else "t.__source == 'a'")
    cdc = cdc_cls("cdc", "late_rows", spark=spark)
    monkeypatch.setattr(cdc, "get_columns", lambda *_a, **_k: columns)
    with suppress(LateRowsError):  # the fake answers 3 to the table row count and to the late probe
        cdc.get_query("select * from raw.orders", mode="update", slice="update", add_key=True, add_hash=True)
    return spark


def _source_caches(spark) -> list[str]:
    return [s for s in sql_statements(spark) if s.startswith("cache lazy table") and s.endswith("__source")]


def test_scd2_update_without_source_caches_the_source_and_checks_the_cached_view(logger, monkeypatch):
    spark = _query_source_statements(monkeypatch, ["id", "name", "__timestamp"])

    assert len(_source_caches(spark)) == 1
    probe = _late_probes(spark)[0]
    assert "__source`" in probe
    assert "raw`.`orders" not in probe


@pytest.mark.parametrize(
    ("columns", "cdc_cls", "serverless"),
    [
        pytest.param(["id", "__timestamp", "__source"], SCD2, False, id="per-source-watermark"),
        pytest.param(["id", "__timestamp"], SCD1, False, id="scd1"),
        pytest.param(["id", "__timestamp"], SCD2, True, id="serverless"),
    ],
)
def test_the_source_is_not_cached(logger, monkeypatch, columns, cdc_cls, serverless):
    spark = _query_source_statements(monkeypatch, columns, cdc_cls, serverless=serverless)

    assert _source_caches(spark) == []
