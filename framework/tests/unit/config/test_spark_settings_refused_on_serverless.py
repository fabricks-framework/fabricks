"""https://github.com/fabricks-framework/fabricks/issues/270: serverless refuses some `set` statements with
CONFIG_NOT_AVAILABLE, which used to break `import fabricks.context`."""

from unittest.mock import MagicMock

import pytest

from fabricks.context.spark_session import add_spark_options_to_spark, apply_spark_options
from fabricks.models import SparkOptions

REFUSED = "spark.databricks.delta.schema.autoMerge.enabled"


def _serverless_like_spark() -> MagicMock:
    spark = MagicMock(name="serverless_spark")

    def sql(statement: str) -> None:
        if REFUSED in statement:
            raise RuntimeError(f"[CONFIG_NOT_AVAILABLE] Configuration {REFUSED} is not available.")

    spark.sql.side_effect = sql
    return spark


def test_refused_startup_setting_is_skipped_and_the_rest_still_applies():
    spark = _serverless_like_spark()

    add_spark_options_to_spark(spark)

    statements = [c.args[0] for c in spark.sql.call_args_list]
    assert any("resolveMergeUpdateStructsByName" in s for s in statements)
    assert "spark.sql.session.timeZone" in [c.args[0] for c in spark.conf.set.call_args_list]


def test_refused_runtime_sql_option_is_skipped():
    spark = _serverless_like_spark()

    apply_spark_options(spark, SparkOptions(sql={REFUSED: "true", "spark.other": "1"}))

    assert "set spark.other = 1;" in [c.args[0] for c in spark.sql.call_args_list]


def test_other_errors_still_raise():
    spark = MagicMock(name="spark")
    spark.sql.side_effect = RuntimeError("[PARSE_SYNTAX_ERROR] boom")

    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        apply_spark_options(spark, SparkOptions(sql={"spark.x": "1"}))
