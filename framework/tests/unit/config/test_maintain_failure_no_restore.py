"""Regression tests for https://github.com/fabricks-framework/fabricks/issues/269:
post-run maintenance failures must not restore the table, and view-mode jobs must skip maintenance.
"""

from unittest.mock import MagicMock

import pytest

from fabricks.core.jobs.base.exception import MaintenanceError
from tests.unit.config._helpers import gold_job, silver_job, stub_run, stub_table


def test_maintain_failure_fails_the_job_without_restoring(monkeypatch):
    """A maintenance failure must fail the job but not roll back an already-committed load."""
    job = silver_job(mode="update", compute_statistics=True)
    stub_table(monkeypatch, job)
    stub_run(job, monkeypatch)
    error = RuntimeError("boom")
    monkeypatch.setattr(job.table, "compute_statistics", MagicMock(side_effect=error))

    with pytest.raises(MaintenanceError) as exc_info:
        job.run(invoke=False, compute_statistics=True)

    assert exc_info.value.__cause__ is error
    job.restore.assert_not_called()


@pytest.mark.parametrize(
    "job",
    [
        pytest.param(silver_job(mode="combine"), id="silver-combine"),
        pytest.param(silver_job(mode="memory"), id="silver-memory"),
        pytest.param(gold_job(mode="memory"), id="gold-memory"),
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
    job = silver_job(mode=mode)
    stub_table(monkeypatch, job)
    monkeypatch.setattr(job.table, "compute_statistics", MagicMock())

    job.maintain(compute_statistics=True, optimize=False, vacuum=False)

    job.table.compute_statistics.assert_called_once()
