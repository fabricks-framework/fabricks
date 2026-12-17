"""Incompatible job option combinations are rejected as one JobConfigError, on the job conf plus the step's defaults:
the moment a job is built (YAML or metastore row), before anything is persisted, and without killing other jobs."""

import json
from unittest.mock import MagicMock, patch

import pytest

from fabricks.context import STEPS
from fabricks.core.jobs.base.exception import JobConfigError
from fabricks.core.jobs.get_job_conf import build_job_conf, check_job_conf, get_job_conf_internal
from fabricks.core.steps import get_step
from tests.unit.config._dag import job_status, receive
from tests.unit.config._helpers import _FakeDF
from tests.unit.config.test_cdc_context import _gold_job


def _row(item="dummy", **options):
    return {"topic": "fact", "item": item, "options": {"mode": "update", "change_data_capture": "scd2", **options}}


def _step_default(monkeypatch, value):
    step = STEPS["gold"]
    monkeypatch.setitem(
        STEPS, "gold", step.model_copy(update={"options": step.options.model_copy(update={"historize_daily": value})})
    )


def _violations(**options):
    with pytest.raises(JobConfigError) as exc_info:
        check_job_conf("gold", build_job_conf("gold", _row(**options)))
    return str(exc_info.value)


# -- defaults ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        pytest.param({"historize_daily": True}, False, id="historize-daily-defaults-off"),
        pytest.param(
            {"historize_daily": True, "correct_valid_from": False}, False, id="historize-daily-explicit-false"
        ),
        pytest.param({}, True, id="other-scd2-jobs-keep-the-default"),
        pytest.param({"historize_daily": False}, True, id="historize-daily-false-keeps-the-default"),
        pytest.param({"correct_valid_from": False}, False, id="explicit-false-respected"),
    ],
)
def test_correct_valid_from_default_follows_historize_daily(options, expected):
    job = _gold_job(mode="update", change_data_capture="scd2", **options)

    assert job.build_cdc_context(_FakeDF(columns=["__key", "id", "__timestamp"]))["correct_valid_from"] is expected


# -- check_job_conf ----------------------------------------------------------------------------------------------


def test_explicit_correct_valid_from_with_historize_daily_names_the_job_and_both_options():
    message = _violations(historize_daily=True, correct_valid_from=True)

    assert "gold.fact_dummy: historize_daily cannot be combined with correct_valid_from: true" in message


def test_historize_daily_from_the_step_default_is_caught_on_an_scd2_job(monkeypatch):
    _step_default(monkeypatch, True)

    assert "historize_daily cannot be combined with correct_valid_from" in _violations(correct_valid_from=True)


def test_a_step_default_is_not_a_violation_on_a_job_that_is_not_scd2(monkeypatch):
    _step_default(monkeypatch, True)

    check_job_conf("gold", build_job_conf("gold", _row(change_data_capture="scd1")))
    check_job_conf("gold", build_job_conf("gold", _row(change_data_capture="nocdc")))


def test_a_job_value_beats_the_step_default(monkeypatch):
    _step_default(monkeypatch, True)

    check_job_conf("gold", build_job_conf("gold", _row(historize_daily=False, correct_valid_from=True)))


def test_historize_daily_on_a_job_that_is_not_scd2_is_a_job_config_error_not_an_assertion():
    message = _violations(change_data_capture="scd1", historize_daily=True)

    assert "historize_daily cannot be combined with change_data_capture: scd1" in message


def test_every_violation_is_reported_together():
    message = _violations(change_data_capture="scd1", historize_daily=True, delete_missing=True, hard_delete=False)

    assert message.count("cannot be combined") == 1
    assert "historize_daily cannot be combined with change_data_capture: scd1" in message

    message = _violations(mode="append", change_data_capture="scd1", historize_daily=True, correct_valid_from=True)

    assert message.count("cannot be combined") == 4
    assert "mode: append cannot be combined with change_data_capture: scd1" in message
    assert "correct_valid_from: true" in message


def test_valid_combinations_pass():
    for options in (
        {"historize_daily": True},
        {"correct_valid_from": True},
        {"historize_daily": True, "correct_valid_from": False},
    ):
        check_job_conf("gold", build_job_conf("gold", _row(**options)))


# -- every way a job is built --------------------------------------------------------------------------------------


@pytest.mark.parametrize("as_row", [False, True], ids=["dict-metastore-row", "spark-row"])
def test_building_a_job_conf_from_a_row_rejects_an_invalid_job(as_row):
    from pyspark.sql.types import Row

    row = _row(historize_daily=True, correct_valid_from=True)
    source = Row(**row) if as_row else row

    with pytest.raises(JobConfigError, match="correct_valid_from"):
        get_job_conf_internal("gold", source)


def test_building_a_job_conf_from_yaml_rejects_an_invalid_job(monkeypatch):
    from fabricks.core.jobs import get_job_conf as module

    module._get_step_rows.cache_clear()
    monkeypatch.setattr(module, "_get_step_rows", lambda _step: (_row(historize_daily=True, correct_valid_from=True),))

    with pytest.raises(JobConfigError, match=r"gold\.fact_dummy"):
        module.get_job_conf("gold", topic="fact", item="dummy")


# -- the step ------------------------------------------------------------------------------------------------------


def _step_with(monkeypatch, rows):
    step = get_step("gold")
    monkeypatch.setattr(step, "get_jobs_iter", lambda topic=None: rows)
    return step


def test_check_job_confs_lists_the_violations_of_every_job(monkeypatch):
    step = _step_with(
        monkeypatch,
        [
            _row("a", historize_daily=True, correct_valid_from=True),
            _row("ok"),
            _row("b", change_data_capture="scd1", historize_daily=True),
        ],
    )

    with pytest.raises(JobConfigError) as exc_info:
        step.check_job_confs()

    message = str(exc_info.value)
    assert "gold.fact_a" in message
    assert "gold.fact_b" in message
    assert "gold.fact_ok" not in message


def test_update_configurations_writes_nothing_when_a_job_config_is_invalid(monkeypatch):
    step = _step_with(monkeypatch, [_row("a", historize_daily=True, correct_valid_from=True)])
    monkeypatch.setattr(step, "get_jobs", MagicMock())

    with patch("fabricks.core.steps.base.NoCDC") as no_cdc, pytest.raises(JobConfigError):
        step.update_configurations()

    no_cdc.assert_not_called()
    step.get_jobs.assert_not_called()


def test_a_valid_step_passes_the_check(monkeypatch):
    _step_with(monkeypatch, [_row("a", historize_daily=True), _row("b")]).check_job_confs()


# -- construction sites: one invalid job fails only that job ------------------------------------------------------


def test_step_helpers_report_an_invalid_job_as_an_error_and_do_not_raise():
    from fabricks.core.steps import base

    row = {"step": "gold", "topic": "fact", "item": "bad", "job_id": "j1"}
    error = JobConfigError("invalid job options")

    with patch.object(base, "get_job_internal", side_effect=error), patch.object(base, "get_job", side_effect=error):
        results = [base._get_dependencies(row), base._create_db_object(row), base._register(row)]

    assert [r["error"] for r in results] == [error, error, error]
    assert all(r["job"] == "gold.fact_bad" for r in results)


def test_run_logs_an_invalid_job_as_failed_and_raises():
    from fabricks.core.dags.run import run
    from fabricks.utils.log import LogStatus

    with (
        patch("fabricks.core.dags.run.get_job", side_effect=JobConfigError("invalid job options")),
        patch("fabricks.core.dags.run.LOGGER") as logger,
        pytest.raises(JobConfigError),
    ):
        run(step="gold", topic="fact", item="bad", schedule_id="s", schedule="daily", notebook_id="n")

    failed = [c for c in logger.exception.call_args_list if c.args[0] == LogStatus.FAILED]
    assert len(failed) == 1
    assert failed[0].kwargs["extra"]["job"] == "gold.fact_bad"


@pytest.mark.parametrize(
    "rows",
    [
        pytest.param(({"job_id": "abc", "topic": "fact"},), id="row-without-item"),
        pytest.param(({"job_id": "abc", "item": "bad"},), id="row-without-topic"),
        pytest.param((), id="no-row"),
    ],
)
def test_get_job_name_never_raises_for_an_incomplete_row(rows):
    from fabricks.core.jobs.get_job_conf import get_job_name

    with patch("fabricks.core.jobs.get_job_conf._get_step_rows", return_value=rows):
        assert get_job_name("gold", "abc") is None


def test_run_by_job_id_logs_an_invalid_job_under_its_canonical_name():
    # logs_pivot joins on the job id hashed from "<step>.<topic>_<item>", so the job id must not be logged as the name
    from fabricks.core.dags.run import run
    from fabricks.models import get_job_id
    from fabricks.utils.log import LogStatus

    rows = ({"topic": "fact", "item": "bad", "options": {"mode": "not-a-mode"}},)
    job_id = get_job_id(step="gold", topic="fact", item="bad")

    with (
        patch("fabricks.core.jobs.get_job_conf._get_step_rows", return_value=rows),
        patch("fabricks.core.dags.run.get_job", side_effect=JobConfigError("invalid job options")),
        patch("fabricks.core.dags.run.LOGGER") as logger,
        pytest.raises(JobConfigError),
    ):
        run(step="gold", job_id=job_id, schedule_id="s", schedule="daily", notebook_id="n")

    failed = [c for c in logger.exception.call_args_list if c.args[0] == LogStatus.FAILED]
    assert len(failed) == 1
    assert failed[0].kwargs["extra"]["job"] == "gold.fact_bad"


def test_receive_marks_an_invalid_job_failed_and_keeps_the_worker_alive(semblance):
    # the sentinel after the job is reached, so the loop continued; the job and its edge end up stale like any failure
    receive(semblance, incoming=["ok"], get_job_raises=JobConfigError("invalid job options"))

    assert job_status(semblance) == "stale"


def test_receive_continues_with_the_next_job_after_an_invalid_one(semblance):
    from tests.semblance.schedule import status_row
    from tests.unit.config import _dag

    semblance.table(_dag.TABLE).seed(
        [
            status_row("bad", status="waiting", job="gold.fact_bad", schedule_id=_dag.SCHEDULE_ID),
            status_row("good", status="waiting", job="gold.fact_good", schedule_id=_dag.SCHEDULE_ID),
        ]
    )
    queue = semblance.queue(_dag.QUEUE)
    queue.create()
    for job_id, name in (("bad", "gold.fact_bad"), ("good", "gold.fact_good")):
        queue.send(json.dumps(status_row(job_id, status="waiting", job=name, schedule_id=_dag.SCHEDULE_ID)))
    queue.send("SENTINEL")

    def get_job(step, job_id):
        if job_id == "bad":
            raise JobConfigError("invalid job options")
        return _dag._Job(skip_if_stale=False)

    with (
        patch("fabricks.core.dags.processor.get_job", side_effect=get_job),
        patch("fabricks.core.dags.processor.run", return_value="ok") as run,
        _dag.DagProcessor(schedule_id=_dag.SCHEDULE_ID, schedule="daily", step="silver", notebook=False) as processor,
    ):
        processor.receive()

    rows = {r["JobId"]: r["Status"] for r in semblance.table(_dag.TABLE).rows(PartitionKey="statuses")}
    assert rows == {"bad": "stale", "good": "ok"}
    assert run.call_count == 1


def test_a_construction_error_in_run_is_flushed_after_the_failed_record():
    from fabricks.core.dags.run import run
    from fabricks.utils.log import LogStatus

    order = MagicMock()
    with (
        patch("fabricks.core.dags.run.get_job", side_effect=JobConfigError("invalid job options")),
        patch("fabricks.core.dags.run.LOGGER") as logger,
        patch("fabricks.core.dags.run.TABLE_LOG_HANDLER") as handler,
    ):
        logger.exception.side_effect = lambda msg, **_k: order(msg)
        handler.flush.side_effect = lambda: order("flush")
        with pytest.raises(JobConfigError):
            run(step="gold", topic="fact", item="bad", schedule_id="s", schedule="daily", notebook_id="n")

    calls = [c.args[0] for c in order.call_args_list]
    assert LogStatus.FAILED in calls
    assert calls.index("flush") > calls.index(LogStatus.FAILED), "the FAILED record must be flushed after it is logged"


def test_check_job_confs_reports_a_row_that_fails_validation_together_with_option_conflicts(monkeypatch):
    step = _step_with(
        monkeypatch,
        [
            _row("broken", mode="not-a-mode"),
            _row("conflict", historize_daily=True, correct_valid_from=True),
            _row("ok"),
        ],
    )
    monkeypatch.setattr(step, "get_jobs", MagicMock())

    with patch("fabricks.core.steps.base.NoCDC") as no_cdc, pytest.raises(JobConfigError) as exc_info:
        step.update_configurations()

    message = str(exc_info.value)
    assert "gold.fact_broken: invalid job config" in message
    assert "mode" in message.split("gold.fact_broken")[1].splitlines()[0]
    assert "gold.fact_conflict: historize_daily cannot be combined with correct_valid_from" in message
    assert "gold.fact_ok" not in message
    no_cdc.assert_not_called()
    step.get_jobs.assert_not_called()
