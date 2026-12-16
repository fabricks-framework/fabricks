"""Pins what Job.run() does for each error type: whether the table is restored, and whether a stream retries."""

from unittest.mock import MagicMock

import pytest

from fabricks.core.jobs.base.exception import (
    CheckError,
    CheckWarning,
    InvokeException,
    MaintenanceError,
    PostRunCheckException,
    PreRunCheckException,
    SchemaDriftError,
    SkipRunCheckWarning,
    UnchangedWarning,
)
from tests.unit.config._helpers import silver_job, stub_run, stub_table


@pytest.mark.parametrize(
    ("error", "restored"),
    [
        pytest.param(RuntimeError("spark"), True, id="generic"),
        pytest.param(AssertionError("assert"), True, id="assertion"),
        pytest.param(SchemaDriftError("drift", []), True, id="schema-drift"),
        pytest.param(PreRunCheckException("pre"), True, id="pre-run-check"),
        pytest.param(PostRunCheckException("post"), True, id="post-run-check"),
        pytest.param(CheckError("check"), False, id="check-error"),
        pytest.param(CheckWarning("warn"), False, id="check-warning"),
        pytest.param(UnchangedWarning("unchanged"), False, id="unchanged-warning"),
        pytest.param(SkipRunCheckWarning("skip"), False, id="skip-warning"),
        pytest.param(InvokeException("invoke"), False, id="invoke"),
    ],
)
def test_run_error_restores_only_when_declared(error, restored, monkeypatch):
    job = silver_job(mode="update")
    stub_table(monkeypatch, job)
    stub_run(job, monkeypatch)
    monkeypatch.setattr(job, "for_each_run", MagicMock(side_effect=error))

    with pytest.raises(type(error)) as exc_info:
        job.run(invoke=False)

    assert exc_info.value is error
    assert job.restore.called is restored


def test_run_maintenance_error_does_not_restore(monkeypatch):
    job = silver_job(mode="update")
    stub_table(monkeypatch, job)
    stub_run(job, monkeypatch)
    error = MaintenanceError("maintain")
    monkeypatch.setattr(job, "maintain", MagicMock(side_effect=error))

    with pytest.raises(MaintenanceError):
        job.run(invoke=False, vacuum=True)

    job.restore.assert_not_called()


@pytest.mark.parametrize(
    ("error", "runs"),
    [
        pytest.param(RuntimeError("spark"), 2, id="generic-retries-once"),
        pytest.param(SchemaDriftError("drift", []), 2, id="schema-drift-retries-once"),
        pytest.param(AssertionError("assert"), 1, id="assertion-no-retry"),
        pytest.param(CheckError("check"), 1, id="check-no-retry"),
        pytest.param(InvokeException("invoke"), 1, id="invoke-no-retry"),
    ],
)
def test_run_stream_retry(error, runs, monkeypatch):
    job = silver_job(mode="update")
    stub_table(monkeypatch, job)
    stub_run(job, monkeypatch)
    monkeypatch.setattr(job, "is_stream", True)
    monkeypatch.setattr(job, "for_each_run", MagicMock(side_effect=error))

    with pytest.raises(type(error)):
        job.run(invoke=False)

    assert job.for_each_run.call_count == runs
