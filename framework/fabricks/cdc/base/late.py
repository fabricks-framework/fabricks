"""An scd `mode: update` job without `__source` shares one watermark across every input, so a row arriving late in one
input is silently dropped (issue #275). Each input's latest timestamp is logged on the target after a load: a row
between that and the target watermark arrived since, and the next load would skip it."""

from __future__ import annotations

import json

from fabricks.context.log import DEFAULT_LOGGER
from fabricks.metastore.table import INPUT_WATERMARKS, Table
from fabricks.utils._types import SparkSessionLike


class LateRowsError(Exception):
    pass


def _timestamp_column(spark: SparkSessionLike, table: str) -> str | None:
    columns = spark.table(table).columns
    return next((c for c in ("__valid_from", "__timestamp") if c in columns), None)


def _latest(spark: SparkSessionLike, table: str, column: str) -> str | None:
    return spark.sql(f"select cast(max({column}) as string) from {table}").collect()[0][0]


def input_watermarks(spark: SparkSessionLike, inputs: list[str]) -> dict[str, str]:
    """Take before the load, so a row written while it runs is checked next time rather than assumed loaded."""
    marks = {}
    for table in inputs:
        column = _timestamp_column(spark, table)
        if column and (latest := _latest(spark, table, column)):
            marks[table] = latest
    return marks


def log_input_watermarks(table: Table, marks: dict[str, str]) -> None:
    table.set_property(INPUT_WATERMARKS, json.dumps(marks))


def check_late_rows(table: Table, inputs: list[str], change_data_capture: str) -> None:
    logged = json.loads(table.get_property(INPUT_WATERMARKS) or "{}")
    spark = table.spark
    column = _timestamp_column(spark, table.qualified_name) if logged else None
    watermark = _latest(spark, table.qualified_name, column) if column else None
    if not watermark:
        return

    late = {}
    for name in inputs:
        source = _timestamp_column(spark, name) if name in logged else None
        if source:
            rows = spark.sql(
                f"select count(*) from {name} "
                f"where {source} > timestamp'{logged[name]}' and {source} <= timestamp'{watermark}'"
            ).collect()[0][0]
            if rows:
                late[name] = rows

    if not late:
        return

    message = (
        f"{sum(late.values())} input rows arrived below the update watermark and would be skipped "
        f"({', '.join(f'{k}: {v}' for k, v in late.items())}), add a __source column and reload"
    )
    # scd2 history cannot be repaired by a later run, so it fails before the merge; scd1 only warns
    if change_data_capture == "scd2":
        raise LateRowsError(message)
    DEFAULT_LOGGER.warning(message, extra={"label": str(table)})
