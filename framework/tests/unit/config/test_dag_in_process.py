"""In-process job execution (`notebook: false`): option resolution, per-job timeout, hooks, process() wiring."""

import json
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from fabricks.core.dags.log import LOGGER
from fabricks.core.dags.processor import DagProcessor
from fabricks.core.schedules import dags as schedules
from fabricks.core.steps.base import BaseStep
from fabricks.utils.log import LogStatus
from tests.semblance.schedule import status_row
from tests.unit.config._dag import JOB_ID, QUEUE, SCHEDULE_ID, TABLE, job_status


def _step_notebook(step_value, runtime_value):
    step = SimpleNamespace(options=SimpleNamespace(notebook=step_value))
    runtime = SimpleNamespace(options=SimpleNamespace(notebook=runtime_value))
    with patch("fabricks.core.steps.base.CONF_RUNTIME", runtime):
        return BaseStep.notebook.func(step)


@pytest.mark.parametrize(
    ("step_value", "runtime_value", "expected"),
    [
        pytest.param(None, True, True, id="runtime-default"),
        pytest.param(None, False, False, id="runtime-false"),
        pytest.param(False, True, False, id="step-overrides-runtime"),
        pytest.param(True, False, True, id="step-true-overrides-runtime-false"),
    ],
)
def test_a_step_runs_in_a_notebook_unless_its_step_or_the_runtime_says_otherwise(step_value, runtime_value, expected):
    assert _step_notebook(step_value, runtime_value) is expected


def _receive(
    semblance, *, step_notebook: bool, notebook: bool | None, job_timeout: float = 3600, run=None, job=None, **hooks
):
    semblance.table(TABLE).seed(
        [status_row(JOB_ID, status="waiting", job="silver.fact_dummy", schedule_id=SCHEDULE_ID)]
    )
    semblance.queue(QUEUE).create()
    semblance.queue(QUEUE).send(json.dumps(status_row(JOB_ID, status="waiting", job="silver.fact_dummy")))
    semblance.queue(QUEUE).send("SENTINEL")

    run = run or MagicMock(return_value="ok")
    with (
        patch("fabricks.core.dags.processor.get_job", return_value=job or MagicMock(skip_if_stale=False)),
        patch("fabricks.core.dags.processor.run", run),
        patch("databricks.sdk.runtime.dbutils", MagicMock(), create=True) as dbutils,
        DagProcessor(
            schedule_id=SCHEDULE_ID, schedule="daily", step="silver", notebook=notebook, **hooks
        ) as processor,
    ):
        processor.step.__dict__["notebook"] = step_notebook
        processor.step.__dict__["timeouts"] = SimpleNamespace(job=job_timeout, step=3600)
        if notebook is None:
            processor.notebook = processor.step.notebook
        processor.receive()
    return run, dbutils


@pytest.mark.parametrize(
    ("step_notebook", "notebook", "in_process"),
    [
        pytest.param(False, None, True, id="step-option-false"),
        pytest.param(True, None, False, id="step-option-true"),
        pytest.param(True, False, True, id="explicit-overrides-step"),
        pytest.param(False, True, False, id="explicit-true-overrides-step"),
    ],
)
def test_the_processor_resolves_notebook_from_the_step_unless_given_explicitly(
    semblance, step_notebook, notebook, in_process
):
    run, dbutils = _receive(semblance, step_notebook=step_notebook, notebook=notebook)

    assert run.called is in_process
    assert dbutils.notebook.run.called is not in_process


def test_an_in_process_job_gets_the_step_hooks(semblance):
    pre, post = MagicMock(), MagicMock()

    run, _ = _receive(semblance, step_notebook=False, notebook=False, pre_run_callable=pre, post_run_callable=post)

    assert run.call_args.kwargs["pre_run_callable"] is pre
    assert run.call_args.kwargs["post_run_callable"] is post


def test_an_in_process_job_gets_its_own_spark_session(semblance):
    job = MagicMock(skip_if_stale=False)
    _receive(semblance, step_notebook=False, notebook=False, job=job)

    job.isolate_spark_session.assert_called_once_with()


def test_a_notebook_job_keeps_the_session_of_its_own_notebook(semblance):
    job = MagicMock(skip_if_stale=False)
    _receive(semblance, step_notebook=True, notebook=True, job=job)

    job.isolate_spark_session.assert_not_called()


def test_an_in_process_job_that_outlives_the_job_timeout_is_failed_not_awaited(semblance):
    release = threading.Event()

    def hang(**_kwargs):
        release.wait(5)
        return "ok"

    try:
        _receive(semblance, step_notebook=False, notebook=False, job_timeout=0.2, run=MagicMock(side_effect=hang))

        assert job_status(semblance) == "stale"
    finally:
        release.set()


def test_process_passes_notebook_and_hooks_to_the_processor():
    pre, post = MagicMock(), MagicMock()
    with patch.object(schedules, "DagProcessor") as processor:
        schedules.process(
            step="silver", schedule_id="s", schedule="d", notebook=False, pre_run_callable=pre, post_run_callable=post
        )

    assert processor.call_args.kwargs == {
        "schedule_id": "s",
        "schedule": "d",
        "step": "silver",
        "notebook": False,
        "pre_run_callable": pre,
        "post_run_callable": post,
    }


def test_process_reads_notebook_from_the_widget_a_standalone_run_passes():
    dbutils = MagicMock()
    dbutils.widgets.get.return_value = "false"
    with (
        patch("databricks.sdk.runtime.dbutils", dbutils, create=True),
        patch.object(schedules, "DagProcessor") as processor,
    ):
        schedules.process(step="silver", schedule_id="s", schedule="d")

    assert processor.call_args.kwargs["notebook"] is False


def test_standalone_forwards_notebook_to_each_process_notebook():
    with (
        patch.object(schedules, "generate", return_value=("sid", MagicMock(), MagicMock())),
        patch.object(schedules, "terminate"),
        patch.object(schedules, "get_step", return_value=SimpleNamespace(timeouts=SimpleNamespace(step=1))),
        patch.object(schedules, "run_in_parallel", side_effect=lambda f, steps: [f(s) for s in steps]),
        patch.object(schedules, "run_notebook") as run_notebook,
        patch("databricks.sdk.runtime.spark", create=True) as spark,
    ):
        spark.sql.return_value.collect.return_value = [SimpleNamespace(step="silver")]
        schedules.standalone(schedule="daily", notebook=False)

    assert run_notebook.call_args.kwargs["notebook"] == "false"


def _process(semblance, *, body, step_timeout: float = 3600):
    """Run `DagProcessor.process()` in-process with `body` standing in for the sender/receiver threads."""
    with (
        # a forked child would inherit the Spark Connect gRPC channel and hang on its first queries
        patch("fabricks.core.dags.processor.Process", side_effect=AssertionError("forked")),
        patch.object(DagProcessor, "get_scheduled", return_value=[{}]),
        patch.object(DagProcessor, "_process", body),
        patch.object(DagProcessor, "get_azure_queue"),
        patch.object(DagProcessor, "get_logs"),
        patch.object(DagProcessor, "write_logs") as write_logs,
        DagProcessor(schedule_id=SCHEDULE_ID, schedule="daily", step="silver", notebook=False) as processor,
    ):
        processor.step.__dict__["timeouts"] = SimpleNamespace(job=3600, step=step_timeout)
        processor.process()
    return write_logs


def test_an_in_process_step_does_not_fork(semblance):
    ran = []

    write_logs = _process(semblance, body=lambda _self: ran.append(True))

    assert ran == [True]
    assert write_logs.called


def test_an_in_process_step_times_out(semblance):
    release = threading.Event()
    try:
        with pytest.raises(ValueError, match="timed out"):
            _process(semblance, body=lambda _self: release.wait(5), step_timeout=0.05)
    finally:
        release.set()


def test_a_timed_out_job_cannot_log_done_afterwards(semblance, caplog):
    # DagTerminator judges a job by its DONE row, so a late one would turn the timeout into a success
    release, finished = threading.Event(), threading.Event()

    def late_run(**_kwargs):
        release.wait(5)
        LOGGER.info(LogStatus.DONE)
        finished.set()
        return "ok"

    with caplog.at_level("INFO", logger=LOGGER.name), patch.object(LOGGER, "propagate", True):
        _receive(semblance, step_notebook=False, notebook=None, job_timeout=0.05, run=late_run)
        release.set()
        assert finished.wait(5)

    assert LogStatus.DONE not in [r.getMessage() for r in caplog.records]


@pytest.mark.parametrize("alive", [True, False])
def test_a_notebook_step_reads_the_timeout_before_terminating(semblance, alive):
    # terminate() gives a killed child an exit code, which hid the timeout
    child = MagicMock(exitcode=-15)
    child.is_alive.side_effect = lambda: alive and not child.terminate.called
    with (
        patch("fabricks.core.dags.processor.Process", return_value=child),
        DagProcessor(schedule_id=SCHEDULE_ID, schedule="daily", step="silver", notebook=True) as processor,
    ):
        processor.step.__dict__["timeouts"] = SimpleNamespace(job=3600, step=1)
        assert processor._run_step() is alive


@pytest.mark.parametrize("shared", [True, False])
def test_an_in_process_step_warns_that_jobs_share_the_spark_session(semblance, shared):
    with (
        patch("fabricks.core.dags.processor.shares_spark_session", return_value=shared),
        patch.object(LOGGER, "warning") as warning,
    ):
        _process(semblance, body=lambda _self: None)

    assert warning.called is shared
