"""Regression tests for https://github.com/fabricks-framework/fabricks/issues/269:
post-run maintenance failures must not restore the table, and view-mode jobs must skip maintenance.
"""

from unittest.mock import MagicMock

import pytest

from fabricks.core.jobs.base.checker import JobChecker
from fabricks.core.jobs.base.exception import MaintenanceError
from fabricks.core.jobs.base.invoker import JobInvoker
from fabricks.core.jobs.gold import Gold
from fabricks.core.jobs.silver import Silver
from fabricks.models import StepGoldConf, StepGoldOptions, StepPathOptions, StepSilverConf, StepSilverOptions
from tests.unit.config._helpers import stub_table


def _silver_job(mode: str, **options: bool):
    conf = {
        "step": "silver",
        "topic": "fact",
        "item": "dummy",
        "options": {"mode": mode, "change_data_capture": "nocdc", **options},
    }
    job = Silver(step="silver", topic="fact", item="dummy", conf=conf)
    job.base_step_conf = StepSilverConf(
        name="silver",
        path_options=StepPathOptions(runtime="silver", storage="silver"),
        options=StepSilverOptions(order=1, parent="bronze"),
    )
    return job


def _gold_job(mode: str, **options: bool):
    conf = {"step": "gold", "topic": "fact", "item": "dummy", "options": {"mode": mode, **options}}
    job = Gold(step="gold", topic="fact", item="dummy", conf=conf)
    job.base_step_conf = StepGoldConf(
        name="gold", path_options=StepPathOptions(runtime="gold", storage="gold"), options=StepGoldOptions(order=1)
    )
    return job


def _stub_run(job, monkeypatch):
    """Disable everything around for_each_run so only maintenance is exercised."""
    monkeypatch.setattr(job, "_checker", MagicMock(spec=JobChecker))
    monkeypatch.setattr(job, "_invoker", MagicMock(spec=JobInvoker))
    monkeypatch.setattr(job, "restore", MagicMock(spec=job.restore))
    monkeypatch.setattr(job, "for_each_run", MagicMock())


def test_maintain_failure_fails_the_job_without_restoring(monkeypatch):
    """A maintenance failure must fail the job but not roll back an already-committed load."""
    job = _silver_job(mode="update", compute_statistics=True)
    stub_table(monkeypatch, job)
    _stub_run(job, monkeypatch)
    error = RuntimeError("boom")
    monkeypatch.setattr(job.table, "compute_statistics", MagicMock(side_effect=error))

    with pytest.raises(MaintenanceError) as exc_info:
        job.run(invoke=False, compute_statistics=True)

    assert exc_info.value.__cause__ is error
    job.restore.assert_not_called()


@pytest.mark.parametrize(
    "job",
    [
        pytest.param(_silver_job(mode="combine"), id="silver-combine"),
        pytest.param(_silver_job(mode="memory"), id="silver-memory"),
        pytest.param(_gold_job(mode="memory"), id="gold-memory"),
    ],
)
def test_maintain_skips_view_modes(job, monkeypatch):
    """ANALYZE TABLE fails on views, so every view mode must short-circuit maintenance."""
    stub_table(monkeypatch, job)
    monkeypatch.setattr(job.table, "compute_statistics", MagicMock())
    monkeypatch.setattr(job, "vacuum", MagicMock())
    monkeypatch.setattr(job.cdc, "optimize_table", MagicMock())

    job.maintain(compute_statistics=True, optimize=True, vacuum=True)

    job.table.compute_statistics.assert_not_called()
    job.vacuum.assert_not_called()
    job.cdc.optimize_table.assert_not_called()


@pytest.mark.parametrize(
    "mode",
    [
        pytest.param("update", id="silver-update"),
        pytest.param("append", id="silver-append"),
        pytest.param("latest", id="silver-latest"),
    ],
)
def test_maintain_runs_compute_statistics_for_table_modes(mode, monkeypatch):
    """Table modes still run maintenance when requested."""
    job = _silver_job(mode=mode)
    stub_table(monkeypatch, job)
    monkeypatch.setattr(job.table, "compute_statistics", MagicMock())

    job.maintain(compute_statistics=True, optimize=False, vacuum=False)

    job.table.compute_statistics.assert_called_once()
