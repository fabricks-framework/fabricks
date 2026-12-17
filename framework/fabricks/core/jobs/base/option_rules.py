"""Incompatible or invalid job option combinations, checked on a job conf plus its step's options (so a rule sees the
step defaults a job inherits) without building a job. Adding a rule is one entry in `RULES`."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


def resolve_historize_daily(job_value: bool | None, change_data_capture: str, step_value: bool | None) -> bool:
    """A job value wins; the step default only applies to scd2 jobs, so it never trips the scd2 rule on the step's
    other jobs."""
    if job_value is not None:
        return job_value
    return change_data_capture == "scd2" and bool(step_value)


@dataclass(frozen=True)
class OptionRule:
    """`applies(conf, step_options)` is true when the combination is present; `other` is the second option, as it
    is reported."""

    option: str
    other: Callable[[Any, Any], str]
    why: str
    applies: Callable[[Any, Any], bool]


def _cdc(conf: Any) -> str:  # noqa: ANN401 - any JobConf
    return conf.options.change_data_capture or "nocdc"


def _historize_daily(conf: Any, step_options: Any) -> bool:  # noqa: ANN401 - any JobConf and step options
    return resolve_historize_daily(
        conf.options.historize_daily, _cdc(conf), getattr(step_options, "historize_daily", None)
    )


def _mode(conf: Any) -> str:  # noqa: ANN401 - any JobConf
    return conf.options.mode


def _mode_and_cdc(conf: Any, _step: Any = None) -> str:  # noqa: ANN401 - any JobConf
    return f"mode: {_mode(conf)} with change_data_capture: {_cdc(conf)}"


def _run_invokers(conf: Any) -> list:  # noqa: ANN401 - any JobConf
    return (conf.invoker_options.run if conf.invoker_options else None) or []


def _gold_source(conf: Any, name: str) -> bool:  # noqa: ANN401 - any JobConf
    return bool(getattr(conf.options, name, None))


def _source_pair(a: str, b: str, why: str) -> OptionRule:
    """Two gold data sources: get_data takes the first that is set (notebook, then table, then the sql file)."""
    return OptionRule(
        option=a,
        other=lambda _c, _s: b,
        why=why,
        applies=lambda conf, _s: _gold_source(conf, a) and _gold_source(conf, b),
    )


# Each rule says where the combination is ignored or fails, so a wrong rule is easy to spot in review.
RULES: dict[str, list[OptionRule]] = {
    "gold": [
        OptionRule(
            option="historize_daily",
            other=lambda conf, _step: f"change_data_capture: {_cdc(conf)}",
            why="it only applies to scd2",
            applies=lambda conf, step: _historize_daily(conf, step) and _cdc(conf) != "scd2",
        ),
        OptionRule(
            option="historize_daily",
            other=lambda _conf, _step: "correct_valid_from: true",
            why="the correction moves the first __valid_from of a key to 1900-01-01, so a same-day rerun could no "
            "longer find that day's version to update in place; it is off for historize_daily",
            applies=lambda conf, step: _historize_daily(conf, step) and conf.options.correct_valid_from is True,
        ),
        # a reload (run(reload=True)) would work, but every normal run fails: the config is rejected on purpose
        OptionRule(
            option="mode: append",
            other=lambda conf, _s: f"change_data_capture: {_cdc(conf)}",
            why="append only works with nocdc",
            applies=lambda conf, _s: _mode(conf) == "append" and _cdc(conf) != "nocdc",
        ),
        # same as above: only a reload gets past the complete load of scd0
        OptionRule(
            option="mode: complete",
            other=lambda _c, _s: "change_data_capture: scd0",
            why="scd0 never rewrites rows, so it has no complete load",
            applies=lambda conf, _s: _mode(conf) == "complete" and _cdc(conf) == "scd0",
        ),
        # gold.py cdc_last_timestamp asserts it after the load (so the run is restored); invoke/register never persist
        OptionRule(
            option="persist_last_timestamp",
            other=_mode_and_cdc,
            why="the last timestamp is only persisted in mode update with scd1 or scd2",
            applies=lambda conf, _s: (
                bool(conf.options.persist_last_timestamp)
                and not (_mode(conf) == "update" and _cdc(conf) in ("scd1", "scd2"))
            ),
        ),
        # gold.py _update_post_run asserts mode update and scd1; invoke/register never call it
        OptionRule(
            option="updater_options.columns",
            other=_mode_and_cdc,
            why="the post-run update only works in mode update with scd1",
            applies=lambda conf, _s: (
                bool(conf.updater_options and conf.updater_options.columns)
                and not (_mode(conf) == "update" and _cdc(conf) == "scd1")
            ),
        ),
        # the #254 guard skips a same-day rerun of persist_last_timestamp, so each day would keep its FIRST run's state
        # and historize_daily's same-day in-place update would never happen
        OptionRule(
            option="historize_daily",
            other=lambda _c, _s: "persist_last_timestamp: true",
            why="persist_last_timestamp skips a same-day rerun, so the day keeps its first run's state",
            applies=lambda conf, step: _historize_daily(conf, step) and bool(conf.options.persist_last_timestamp),
        ),
        _source_pair("notebook", "table", "the notebook is used and the table is ignored"),
        _source_pair("notebook", "script", "script only applies to the sql file, which a notebook replaces"),
        _source_pair("table", "script", "script only applies to the sql file, which a table replaces"),
        # cdc/templates: delete_missing is read by the nocdc update query and (as has_no_data) scd1/scd2 update only
        OptionRule(
            option="delete_missing",
            other=_mode_and_cdc,
            why="it only deletes in mode update with nocdc, scd1 or scd2 and is ignored otherwise",
            applies=lambda conf, _s: (
                bool(conf.options.delete_missing)
                and not (_mode(conf) == "update" and _cdc(conf) in ("nocdc", "scd1", "scd2"))
            ),
        ),
        # gold.py build_cdc_context only passes correct_valid_from for scd2
        OptionRule(
            option="correct_valid_from",
            other=lambda conf, _s: f"change_data_capture: {_cdc(conf)}",
            why="it only applies to scd2 and is ignored otherwise",
            applies=lambda conf, _s: conf.options.correct_valid_from is not None and _cdc(conf) != "scd2",
        ),
        # nocdc has no __is_current/__is_deleted: hard_delete false makes soft delete add them to the query, which then
        # fails to resolve them; true changes nothing (scd0 keeps it: false adds the soft delete columns it computes)
        OptionRule(
            option="hard_delete",
            other=lambda conf, _s: f"change_data_capture: {_cdc(conf)}",
            why="nocdc has no soft delete, so it is ignored (hard_delete: false even breaks the query)",
            applies=lambda conf, _s: conf.options.hard_delete is not None and _cdc(conf) == "nocdc",
        ),
        # gold.py _notebook_path asserts at most one
        OptionRule(
            option="notebook",
            other=lambda conf, _s: f"{len(_run_invokers(conf))} invoker_options.run entries",
            why="at most one run invoker may name the notebook",
            applies=lambda conf, _s: bool(conf.options.notebook) and len(_run_invokers(conf)) > 1,
        ),
    ],
    "bronze": [
        # only append parses: register reads the existing delta table, memory neither runs nor creates anything
        OptionRule(
            option="mode: append",
            other=lambda _c, _s: "no parser",
            why="an append job reads its data through the parser",
            applies=lambda conf, _s: _mode(conf) == "append" and not conf.options.parser,
        )
    ],
}


def job_option_violations(layer: str, conf: Any, step_options: Any) -> list[str]:  # noqa: ANN401 - any JobConf
    name = f"{conf.step}.{conf.topic}_{conf.item}"
    return [
        f"{name}: {rule.option} cannot be combined with {rule.other(conf, step_options)}: {rule.why}"
        for rule in RULES.get(layer, [])
        if rule.applies(conf, step_options)
    ]
