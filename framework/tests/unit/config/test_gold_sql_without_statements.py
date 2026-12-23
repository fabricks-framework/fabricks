"""Issue #287: blank or invalid SQL must fail, not resolve to zero parents; commented-out SQL has none."""

from types import SimpleNamespace

import pytest
from sqlglot.errors import ParseError

from fabricks.core.jobs.gold import Gold


def _resolve(sql: str) -> list[str]:
    return Gold._get_sql_dependencies(SimpleNamespace(get_sql=lambda: sql, __str__=lambda _: "gold.a_b"))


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
