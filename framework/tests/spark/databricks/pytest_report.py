"""pytest plugin for the Databricks test notebooks: the Jobs API doesn't capture a notebook task's stdout, so the
summary line and the failure details have to travel in the notebook's exit value or its AssertionError."""

# the hints name pytest classes that older supported pytest versions don't export
from __future__ import annotations

import time

import pytest

# pytest's own order and wording for the summary line
_OUTCOMES = ("failed", "passed", "skipped", "deselected", "xfailed", "xpassed", "error")


class RunReport:
    def __init__(self) -> None:
        self.failures: list[str] = []
        self.counts: dict[str, int] = {}
        self._start = time.monotonic()
        self.duration = 0.0

    @staticmethod
    def _detail(report: pytest.TestReport | pytest.CollectReport) -> str:
        # the tail, not the first "E" line: for an exception raised several frames down, the chained causes and the
        # failing call site are not in the first line
        lines = report.longreprtext.splitlines()
        return "\n    ".join(lines[-25:]) if lines else ""

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        if report.failed and report.when != "teardown":
            self.failures.append(f"{report.nodeid}:\n    {self._detail(report)}")

    def pytest_collectreport(self, report: pytest.CollectReport) -> None:
        # collection errors never reach pytest_runtest_logreport
        if report.failed:
            self.failures.append(f"{report.nodeid} (collection):\n    {self._detail(report)}")

    def pytest_terminal_summary(self, terminalreporter: pytest.TerminalReporter) -> None:
        # pytest's own tally, so xfail/xpass/errors are counted exactly as pytest reports them
        self.counts = {k: len(v) for k, v in terminalreporter.stats.items() if k in _OUTCOMES and v}
        self.duration = time.monotonic() - self._start

    def summary(self) -> str:
        parts = []
        for outcome in _OUTCOMES:
            n = self.counts.get(outcome)
            if n:
                parts.append(f"{n} {'errors' if outcome == 'error' and n > 1 else outcome}")
        return f"{', '.join(parts) or 'no tests ran'} in {self.duration:.0f}s"

    def failure_message(self, title: str) -> str:
        details = "\n".join(self.failures) or "(no per-test failure detail collected)"
        # the summary line first, like the exit value of a green run, so both read the same at a glance
        return f"{self.summary()}\n{title}:\n{details}"
