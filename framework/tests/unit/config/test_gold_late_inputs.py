"""https://github.com/fabricks-framework/fabricks/issues/275: a gold scd update without `__source` shares one watermark
across its inputs. The job logs each input's latest timestamp on the target and checks the new rows before the load."""

from unittest.mock import MagicMock

import pytest

from fabricks.core.jobs.gold import Gold
from tests.unit.config._helpers import gold_job


@pytest.fixture
def calls(monkeypatch):
    calls = MagicMock()
    calls.marks.return_value = {"raw.orders": "2024-01-01 00:00:00"}
    monkeypatch.setattr("fabricks.core.jobs.gold.input_watermarks", calls.marks)
    monkeypatch.setattr("fabricks.core.jobs.gold.check_late_rows", calls.check)
    monkeypatch.setattr("fabricks.core.jobs.gold.log_input_watermarks", calls.log)
    return calls


def _run(monkeypatch, calls, columns: list[str], *, reload: bool = False, cdc: str = "scd2", **options):
    job = gold_job("update", change_data_capture=cdc, **options)
    monkeypatch.setattr(Gold, "is_table", True)
    monkeypatch.setattr(Gold, "table", MagicMock(name="table"))
    monkeypatch.setattr(Gold, "cdc", calls.cdc)
    monkeypatch.setattr(Gold, "build_cdc_context", lambda *_a, **_k: {})
    monkeypatch.setattr(Gold, "_get_sql_dependencies", lambda _: ["raw.orders"])
    monkeypatch.setattr(job, "_resolver", MagicMock(wraps=job._resolver, mode="update", change_data_capture=cdc))
    monkeypatch.setattr(job, "_checker", MagicMock(name="checker"))
    monkeypatch.setattr("fabricks.core.jobs.gold.create_or_replace_global_temp_view", lambda **_: "v")
    df = MagicMock(name="df")
    df.columns = columns
    job.for_each_batch(df, reload=reload)
    return [c[0] for c in calls.mock_calls if c[0] in ("check", "cdc.update", "cdc.complete", "log")]


def test_the_check_runs_before_the_load_and_the_log_after(monkeypatch, calls):
    assert _run(monkeypatch, calls, ["id"]) == ["check", "cdc.update", "log"]


def test_a_reload_logs_without_checking(monkeypatch, calls):
    assert _run(monkeypatch, calls, ["id"], reload=True) == ["cdc.complete", "log"]


@pytest.mark.parametrize(
    ("columns", "cdc"),
    [pytest.param(["id", "__source"], "scd2", id="per-source-watermark"), pytest.param(["id"], "nocdc", id="nocdc")],
)
def test_nothing_is_checked_or_logged(monkeypatch, calls, columns, cdc):
    calls.marks.return_value = {}

    assert _run(monkeypatch, calls, columns, cdc=cdc) == ["cdc.update"]
