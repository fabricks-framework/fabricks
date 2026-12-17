"""Databricks serverless (issue #270): the environment decides, temp views are session-scoped, and the job
types serverless cannot run are skipped before anything is touched."""

from unittest.mock import MagicMock

import pytest

from fabricks.context import config as config_module
from fabricks.context.config import is_serverless
from fabricks.core.jobs.base.exception import NotAvailableOnServerlessWarning
from fabricks.metastore import view as view_module
from tests.unit.config._helpers import gold_job, silver_job, stub_run, stub_table


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        pytest.param({"IS_SERVERLESS": "TRUE"}, True, id="is-serverless"),
        pytest.param({"IS_SERVERLESS": "true"}, True, id="is-serverless-lowercase"),
        pytest.param({"DATABRICKS_RUNTIME_VERSION": "client.6.9"}, True, id="client-runtime"),
        pytest.param({"DATABRICKS_RUNTIME_VERSION": "17.3"}, False, id="classic-runtime"),
        pytest.param({}, False, id="none"),
    ],
)
def test_is_serverless_reads_the_environment(monkeypatch, env, expected):
    monkeypatch.delenv("IS_SERVERLESS", raising=False)
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    assert is_serverless() is expected


@pytest.mark.parametrize(
    ("override", "env", "expected"),
    [
        pytest.param(True, {"DATABRICKS_RUNTIME_VERSION": "17.3"}, True, id="true-beats-classic-env"),
        pytest.param(False, {"IS_SERVERLESS": "TRUE"}, False, id="false-beats-serverless-env"),
        pytest.param(None, {"IS_SERVERLESS": "TRUE"}, True, id="none-falls-back-to-env"),
        pytest.param(None, {}, False, id="none-and-no-env"),
    ],
)
def test_serverless_config_switch_overrides_detection(monkeypatch, override, env, expected):
    monkeypatch.delenv("IS_SERVERLESS", raising=False)
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(config_module.config, "serverless", override)

    assert is_serverless() is expected


def test_serverless_switch_is_read_from_the_environment(monkeypatch):
    from fabricks.models.config import ConfigOptions

    monkeypatch.setenv("FABRICKS_IS_SERVERLESS", "true")
    assert ConfigOptions().serverless is True
    monkeypatch.setenv("FABRICKS_IS_SERVERLESS", "false")
    assert ConfigOptions().serverless is False
    monkeypatch.delenv("FABRICKS_IS_SERVERLESS")
    assert ConfigOptions().serverless is None


def test_temp_view_is_a_session_view_on_serverless(monkeypatch):
    monkeypatch.setattr(view_module, "is_serverless", lambda: True)
    df = MagicMock()

    name = view_module.create_or_replace_global_temp_view("x__data", df)

    assert name == "x__data"
    df.createOrReplaceTempView.assert_called_once_with("x__data")
    df.createOrReplaceGlobalTempView.assert_not_called()


def test_temp_view_stays_global_on_classic(monkeypatch):
    monkeypatch.setattr(view_module, "is_serverless", lambda: False)
    df = MagicMock()

    name = view_module.create_or_replace_global_temp_view("x__data", df)

    assert name == "global_temp.x__data"
    df.createOrReplaceGlobalTempView.assert_called_once_with("x__data")
    df.createOrReplaceTempView.assert_not_called()


@pytest.mark.parametrize(
    ("serverless", "created", "not_created"),
    [
        (True, "createOrReplaceTempView", "createOrReplaceGlobalTempView"),
        (False, "createOrReplaceGlobalTempView", "createOrReplaceTempView"),
    ],
)
def test_public_view_api_matches_the_view_kind(monkeypatch, serverless, created, not_created):
    monkeypatch.setattr(view_module, "is_serverless", lambda: serverless)
    df = MagicMock()

    uuid = view_module.View.create_or_replace(df, spark=MagicMock())

    getattr(df, created).assert_called_once_with(uuid)
    getattr(df, not_created).assert_not_called()


@pytest.mark.parametrize(("serverless", "dropped"), [(True, "dropTempView"), (False, "dropGlobalTempView")])
def test_drop_temp_view_matches_the_view_kind(monkeypatch, serverless, dropped):
    monkeypatch.setattr(view_module, "is_serverless", lambda: serverless)
    spark = MagicMock()

    view_module.drop_temp_view(spark, "x__current")

    getattr(spark.catalog, dropped).assert_called_once_with("x__current")


def _runtime(monkeypatch, serverless: bool) -> None:
    # through the environment, so every module's is_serverless() sees it, not just one patched import
    monkeypatch.setattr(config_module.config, "serverless", None)
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    if serverless:
        monkeypatch.setenv("IS_SERVERLESS", "TRUE")
    else:
        monkeypatch.delenv("IS_SERVERLESS", raising=False)


def _stream_job(monkeypatch):
    job = silver_job(mode="update")
    monkeypatch.setattr(job, "is_stream", True)
    return job


def _notebook_job(monkeypatch):
    job = gold_job(mode="update", notebook=True)
    monkeypatch.setattr(job, "get_data", MagicMock())
    return job


@pytest.mark.parametrize(
    ("make_job", "message"),
    [
        pytest.param(_stream_job, "stream jobs", id="stream"),
        pytest.param(_notebook_job, "gold notebook jobs", id="gold-notebook"),
    ],
)
def test_run_skips_unsupported_job_types_on_serverless(make_job, message, monkeypatch):
    job = make_job(monkeypatch)
    stub_table(monkeypatch, job)
    stub_run(job, monkeypatch)
    _runtime(monkeypatch, serverless=True)

    with pytest.raises(NotAvailableOnServerlessWarning, match=message):
        job.run(invoke=False)

    job.for_each_run.assert_not_called()
    job.restore.assert_not_called()
    job._checker.run_before.assert_not_called()


@pytest.mark.parametrize("make_job", [_stream_job, _notebook_job])
def test_run_does_not_skip_on_classic(make_job, monkeypatch):
    job = make_job(monkeypatch)
    stub_table(monkeypatch, job)
    stub_run(job, monkeypatch)
    _runtime(monkeypatch, serverless=False)

    job.run(invoke=False)

    job.for_each_run.assert_called_once()


def test_run_runs_table_jobs_on_serverless(monkeypatch):
    job = silver_job(mode="update", stream=False)
    stub_table(monkeypatch, job)
    stub_run(job, monkeypatch)
    _runtime(monkeypatch, serverless=True)

    job.run(invoke=False)

    job.for_each_run.assert_called_once()


def _materialize(monkeypatch, serverless: bool):
    from jinja2 import Environment

    from fabricks.cdc import NoCDC

    _runtime(monkeypatch, serverless=serverless)
    spark = MagicMock(name="spark")
    cdc = NoCDC("cdc", "cache_gen", "case", spark=spark)
    monkeypatch.setattr("fabricks.cdc.base.processor.fix_sql", lambda sql: sql)
    monkeypatch.setattr("fabricks.cdc.base.processor.create_or_replace_global_temp_view", lambda name, *_a, **_k: name)
    environment = MagicMock(spec=Environment)
    environment.get_template.return_value.render.return_value = "select 1"

    cdc._materialize_current_view(environment, {})
    return [c.args[0] for c in spark.sql.call_args_list]


def test_current_view_is_not_cached_on_serverless(monkeypatch):
    assert not any("cache" in s.lower() for s in _materialize(monkeypatch, serverless=True))


def test_current_view_is_cached_on_classic(monkeypatch):
    statements = _materialize(monkeypatch, serverless=False)

    assert [s for s in statements if "cache lazy table" in s] == ["cache lazy table cdc_cache_gen_case__current"]
