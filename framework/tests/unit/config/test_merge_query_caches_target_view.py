"""https://github.com/fabricks-framework/fabricks/issues/202:
the merge query caches the batch-relevant target subset under a stable global temp view, so every `__current`
consumer reads it once instead of re-scanning storage. Checks the plumbing with a mocked session: the old view is
dropped, the new one cached once, and the final query reads the cached view. The scan-count proof is
tests/spark/apache/test_merge_query_target_scan_count.py.
"""

import re

from fabricks.cdc import SCD1
from tests.unit.config._helpers import probe_spark, sql_statements, src

_CACHE = r"\s*cache (?:lazy )?table (\S+)"


def _cache_view(statement: str) -> str:
    match = re.match(_CACHE, statement, re.IGNORECASE)
    assert match, statement
    return match.group(1)


def test_update_query_targets_the_cached_view_not_the_raw_table():
    spark = probe_spark()
    cdc = SCD1("cdc", "target_cache_shape", spark=spark)

    sql = cdc.get_query(
        src(["id", "name", "__source"], is_empty=False), mode="update", slice="update", add_key=True, add_hash=True
    )

    calls = sql_statements(spark)
    cache_calls = [c for c in calls if re.match(_CACHE, c, re.IGNORECASE)]
    assert len(cache_calls) == 1, f"expected exactly one cache, got:\n{calls}"
    # `uncache table if exists global_temp.<missing view>` falls through to the session's default catalog, which
    # fails with UC_HIVE_METASTORE_DISABLED_EXCEPTION when that is a disabled hive_metastore
    assert not [c for c in calls if "uncache" in c.lower()], f"must not uncache through SQL:\n{calls}"

    view = _cache_view(cache_calls[0])
    names = [c[0] for c in spark.mock_calls]
    drop = names.index("catalog.dropGlobalTempView")
    assert spark.catalog.dropGlobalTempView.call_args.args == (view.removeprefix("global_temp."),)
    cache = next(i for i, c in enumerate(spark.mock_calls) if c[0] == "sql" and c.args[0] == cache_calls[0])
    assert drop < cache, "the stale view must be dropped (which uncaches it) before recaching"
    assert view.startswith("global_temp."), view
    assert view.endswith("__current"), view
    assert view.removeprefix("global_temp.") in sql, f"final query does not read the cached view {view}:\n{sql}"
    assert "`target_cache_shape`" not in sql, f"final query still reads the raw target directly:\n{sql}"


def test_complete_query_does_not_cache_the_target():
    # Control: the cache plumbing belongs to the incremental path only.
    spark = probe_spark()
    cdc = SCD1("cdc", "target_cache_complete", spark=spark)

    cdc.get_query(src(["id", "name", "__source"], is_empty=False), mode="complete", add_key=True, add_hash=True)

    assert [c for c in sql_statements(spark) if re.match(_CACHE, c, re.IGNORECASE)] == []
