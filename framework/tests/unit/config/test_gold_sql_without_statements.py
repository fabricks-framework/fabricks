"""Issue #287: blank or invalid SQL must fail, not resolve to zero parents; commented-out SQL has none."""

from types import SimpleNamespace

import pytest
from sqlglot.errors import ParseError

from fabricks.core.jobs.gold import Gold


def _resolve(sql: str) -> list[str]:
    paths = SimpleNamespace(to_runtime=SimpleNamespace(get_sql=lambda: sql))
    job = SimpleNamespace(_resolver=SimpleNamespace(mode="memory", paths=paths))
    job.get_sql = lambda: Gold.get_sql(job)  # the real one: it strips comments before the blank check
    return Gold._get_sql_dependencies(job)


@pytest.mark.parametrize(("sql", "error"), [("", ValueError), ("  \n", ValueError), ("select * from (", ParseError)])
def test_unreadable_sql_raises(sql, error):
    with pytest.raises(error):
        _resolve(sql)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("select 1", []),
        ("-- select * from gold.a", []),
        ("/* select * from gold.a */", []),
        ("select * from gold.a", ["gold.a"]),
        ("execute immediate 'select * from gold.a'", []),
    ],
)
def test_readable_sql_resolves(sql, expected):
    assert _resolve(sql) == expected
