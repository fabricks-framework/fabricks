"""Issue #287: SQL that yields no statement must fail, not resolve to zero parents."""

from types import SimpleNamespace

import pytest

from fabricks.core.jobs.gold import Gold


def _resolve(sql: str) -> list[str]:
    return Gold._get_sql_dependencies(SimpleNamespace(get_sql=lambda: sql, __str__=lambda _: "gold.a_b"))


@pytest.mark.parametrize("sql", ["", "  \n", "-- only a comment"])
def test_unreadable_sql_raises(sql):
    with pytest.raises(ValueError, match="no parents can be derived"):
        _resolve(sql)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [("select 1", []), ("select * from gold.a", ["gold.a"]), ("execute immediate 'select * from gold.a'", [])],
)
def test_readable_sql_resolves(sql, expected):
    assert _resolve(sql) == expected
