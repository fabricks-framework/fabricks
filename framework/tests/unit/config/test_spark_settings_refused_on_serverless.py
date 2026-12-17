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


@pytest.fixture
def logger(monkeypatch):
    from fabricks.context import log

    mock = MagicMock(name="logger")
    monkeypatch.setattr(log, "DEFAULT_LOGGER", mock)
    return mock


def test_serverless_does_not_set_the_delta_defaults(monkeypatch):
    monkeypatch.setattr("fabricks.context.spark_session.is_serverless", lambda: True)
    spark = MagicMock(name="serverless_spark")

    add_spark_options_to_spark(spark)

    assert spark.sql.call_args_list == []
    assert "spark.sql.session.timeZone" in [c.args[0] for c in spark.conf.set.call_args_list]


def test_classic_sets_the_delta_defaults_and_a_failing_set_raises(monkeypatch):
    monkeypatch.setattr("fabricks.context.spark_session.is_serverless", lambda: False)
    spark = MagicMock(name="classic_spark")

    add_spark_options_to_spark(spark)

    statements = [c.args[0] for c in spark.sql.call_args_list]
    assert any(REFUSED in s for s in statements)
    assert any("resolveMergeUpdateStructsByName" in s for s in statements)

    with pytest.raises(RuntimeError, match="CONFIG_NOT_AVAILABLE"):
        add_spark_options_to_spark(_serverless_like_spark())


def test_refused_runtime_sql_option_is_skipped_with_a_warning(logger):
    spark = _serverless_like_spark()

    apply_spark_options(spark, SparkOptions(sql={REFUSED: "true", "spark.other": "1"}))

    assert "set spark.other = 1;" in [c.args[0] for c in spark.sql.call_args_list]
    logger.warning.assert_called_once()
    assert REFUSED in logger.warning.call_args.args[0]


def test_other_errors_still_raise():
    spark = MagicMock(name="spark")
    spark.sql.side_effect = RuntimeError("[PARSE_SYNTAX_ERROR] boom")

    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        apply_spark_options(spark, SparkOptions(sql={"spark.x": "1"}))
