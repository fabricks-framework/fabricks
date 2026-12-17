"""One conflict and its valid neighbour per option rule (fabricks/core/jobs/base/option_rules.py). Each rule is only
there because the combination is ignored or fails in the code; the comment above it names where."""

import pytest

from fabricks.core.jobs.base.exception import JobConfigError
from fabricks.core.jobs.get_job_conf import build_job_conf, check_job_conf


def _gold(options: dict | None = None, **conf):
    return {
        "topic": "fact",
        "item": "dummy",
        "options": {"mode": "update", "change_data_capture": "scd2", **(options or {})},
        **conf,
    }


_RUN_INVOKER = {"notebook": "a"}

# id: (conflicting row, expected message fragment, valid neighbour row)
_CASES = {
    "append-needs-nocdc": (
        _gold({"mode": "append", "change_data_capture": "scd1"}),
        "mode: append cannot be combined with change_data_capture: scd1",
        _gold({"mode": "append", "change_data_capture": "nocdc"}),
    ),
    "complete-not-scd0": (
        _gold({"mode": "complete", "change_data_capture": "scd0"}),
        "mode: complete cannot be combined with change_data_capture: scd0",
        _gold({"mode": "complete", "change_data_capture": "scd1"}),
    ),
    "persist-last-timestamp-needs-update": (
        _gold({"mode": "complete", "change_data_capture": "scd1", "persist_last_timestamp": True}),
        "persist_last_timestamp cannot be combined with mode: complete with change_data_capture: scd1",
        _gold({"mode": "update", "change_data_capture": "scd1", "persist_last_timestamp": True}),
    ),
    "persist-last-timestamp-needs-scd": (
        _gold({"mode": "update", "change_data_capture": "nocdc", "persist_last_timestamp": True}),
        "persist_last_timestamp cannot be combined with mode: update with change_data_capture: nocdc",
        _gold({"mode": "update", "change_data_capture": "scd2", "persist_last_timestamp": True}),
    ),
    "updater-columns-need-update-scd1": (
        _gold({"mode": "update", "change_data_capture": "scd2"}, updater_options={"columns": {"a": "b"}}),
        "updater_options.columns cannot be combined with mode: update with change_data_capture: scd2",
        _gold({"mode": "update", "change_data_capture": "scd1"}, updater_options={"columns": {"a": "b"}}),
    ),
    "notebook-and-table": (
        _gold({"notebook": True, "table": "t"}),
        "notebook cannot be combined with table",
        _gold({"table": "t"}),
    ),
    "notebook-and-script": (
        _gold({"notebook": True, "script": True}),
        "notebook cannot be combined with script",
        _gold({"script": True}),
    ),
    "table-and-script": (
        _gold({"table": "t", "script": True}),
        "table cannot be combined with script",
        _gold({"notebook": True}),
    ),
    "delete-missing-needs-update": (
        _gold({"mode": "complete", "change_data_capture": "scd1", "delete_missing": True}),
        "delete_missing cannot be combined with mode: complete with change_data_capture: scd1",
        _gold({"mode": "update", "change_data_capture": "scd1", "delete_missing": True}),
    ),
    "delete-missing-not-scd0": (
        _gold({"mode": "update", "change_data_capture": "scd0", "delete_missing": True}),
        "delete_missing cannot be combined with mode: update with change_data_capture: scd0",
        _gold({"mode": "update", "change_data_capture": "nocdc", "delete_missing": True}),
    ),
    "correct-valid-from-needs-scd2": (
        _gold({"change_data_capture": "scd1", "correct_valid_from": False}),
        "correct_valid_from cannot be combined with change_data_capture: scd1",
        _gold({"change_data_capture": "scd2", "correct_valid_from": False}),
    ),
    "hard-delete-not-nocdc": (
        _gold({"change_data_capture": "nocdc", "hard_delete": False}),
        "hard_delete cannot be combined with change_data_capture: nocdc",
        _gold({"change_data_capture": "scd0", "hard_delete": False}),
    ),
    "historize-daily-and-persist-last-timestamp": (
        _gold({"historize_daily": True, "persist_last_timestamp": True}),
        "historize_daily cannot be combined with persist_last_timestamp: true",
        _gold({"historize_daily": True}),
    ),
    "notebook-one-run-invoker": (
        _gold({"notebook": True}, invoker_options={"run": [_RUN_INVOKER, _RUN_INVOKER]}),
        "notebook cannot be combined with 2 invoker_options.run entries",
        _gold({"notebook": True}, invoker_options={"run": [_RUN_INVOKER]}),
    ),
}


@pytest.mark.parametrize("case", _CASES)
def test_the_conflict_raises_and_names_both_options(case):
    conflict, fragment, _ = _CASES[case]

    with pytest.raises(JobConfigError) as exc_info:
        check_job_conf("gold", build_job_conf("gold", conflict))

    assert fragment in str(exc_info.value)


@pytest.mark.parametrize("case", _CASES)
def test_the_valid_neighbour_passes(case):
    check_job_conf("gold", build_job_conf("gold", _CASES[case][2]))


def test_hard_delete_stays_valid_on_scd1_and_scd2():
    for cdc in ("scd1", "scd2"):
        check_job_conf("gold", build_job_conf("gold", _gold({"change_data_capture": cdc, "hard_delete": True})))


def test_a_silver_job_with_the_default_stream_and_mode_latest_is_valid():
    # silver defaults to stream: true, and mode latest with it works, so stream is not a rule
    options: dict[str, object] = {"mode": "latest", "change_data_capture": "nocdc"}
    row = {"topic": "fact", "item": "dummy", "options": options}

    check_job_conf("silver", build_job_conf("silver", row))
    options["stream"] = True
    check_job_conf("silver", build_job_conf("silver", row))


def _bronze(**options):
    return {"topic": "king", "item": "scd1", "options": {"mode": "append", "uri": "abfss://x@y/z", **options}}


def test_bronze_append_without_a_parser_raises():
    with pytest.raises(JobConfigError, match="mode: append cannot be combined with no parser"):
        check_job_conf("bronze", build_job_conf("bronze", _bronze()))


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"mode": "register"}, id="register-reads-the-existing-delta-table"),
        pytest.param({"mode": "memory"}, id="memory-neither-runs-nor-creates"),
        pytest.param({"parser": "json"}, id="append-with-a-parser"),
    ],
)
def test_bronze_jobs_that_never_parse_or_have_a_parser_are_valid(overrides):
    check_job_conf("bronze", build_job_conf("bronze", _bronze(**overrides)))


def test_historize_daily_from_the_step_default_with_persist_last_timestamp_raises(monkeypatch):
    from fabricks.context import STEPS

    step = STEPS["gold"]
    options = step.options.model_copy(update={"historize_daily": True})
    monkeypatch.setitem(STEPS, "gold", step.model_copy(update={"options": options}))

    with pytest.raises(JobConfigError, match="historize_daily cannot be combined with persist_last_timestamp"):
        check_job_conf("gold", build_job_conf("gold", _gold({"persist_last_timestamp": True})))
