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
    ]
}


def job_option_violations(layer: str, conf: Any, step_options: Any) -> list[str]:  # noqa: ANN401 - any JobConf
    name = f"{conf.step}.{conf.topic}_{conf.item}"
    return [
        f"{name}: {rule.option} cannot be combined with {rule.other(conf, step_options)}: {rule.why}"
        for rule in RULES.get(layer, [])
        if rule.applies(conf, step_options)
    ]
