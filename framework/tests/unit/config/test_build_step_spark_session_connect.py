"""https://github.com/fabricks-framework/fabricks/issues/215: under Spark Connect `SPARK.newSession()` raises
PySparkAttributeError, so resolver._derive_session must fall back to the parent session instead of crashing."""

from unittest.mock import MagicMock

from pyspark.errors.exceptions.base import PySparkAttributeError
import pytest

from fabricks.core.jobs.base import resolver
from fabricks.core.jobs.base.exception import SharedSparkSessionError
from fabricks.models import SparkOptions


class _ConnectLikeSparkSession(MagicMock):
    """Mimics pyspark.sql.connect.session.SparkSession, whose __getattr__ raises for newSession."""

    def __getattr__(self, name: str):
        if name == "newSession":
            raise PySparkAttributeError(
                errorClass="JVM_ATTRIBUTE_NOT_SUPPORTED", messageParameters={"attr_name": name}
            )
        return super().__getattr__(name)


def test_build_step_spark_session_under_spark_connect(monkeypatch):
    connect_spark = _ConnectLikeSparkSession(name="connect_spark_session")
    monkeypatch.setattr(resolver, "SPARK", connect_spark)
    monkeypatch.setattr(resolver, "_STEP_SESSIONS", {})

    session = resolver.build_step_spark_session("connect_test_step", SparkOptions(conf={"some.conf": "value"}))

    assert session is connect_spark, "falls back to the parent session when newSession() isn't supported"
    session.conf.set.assert_any_call("some.conf", "value")


def test_build_step_spark_session_derives_an_isolated_session_when_new_session_works(monkeypatch):
    # Control for the Connect fallback: it must not be taken when newSession() is supported (#214 isolation).
    parent = MagicMock(name="parent_spark_session")
    derived = parent.newSession.return_value
    monkeypatch.setattr(resolver, "SPARK", parent)
    monkeypatch.setattr(resolver, "_STEP_SESSIONS", {})

    session = resolver.build_step_spark_session("classic_step", SparkOptions(conf={"some.conf": "value"}))

    assert session is derived
    derived.conf.set.assert_any_call("some.conf", "value")
    parent.conf.set.assert_not_called()


def test_build_step_spark_session_is_cached_per_step(monkeypatch):
    parent = MagicMock(name="parent_spark_session")
    monkeypatch.setattr(resolver, "SPARK", parent)
    monkeypatch.setattr(resolver, "_STEP_SESSIONS", {})
    options = SparkOptions(conf={"some.conf": "value"})

    first = resolver.build_step_spark_session("cached_step", options)
    second = resolver.build_step_spark_session("cached_step", options)

    assert first is second
    parent.newSession.assert_called_once()


def test_build_step_spark_session_without_options_returns_the_runtime_session(monkeypatch):
    parent = MagicMock(name="parent_spark_session")
    monkeypatch.setattr(resolver, "SPARK", parent)

    assert resolver.build_step_spark_session("plain_step", None) is parent
    parent.newSession.assert_not_called()


def _resolver_of(monkeypatch, parent, *, job_options=None):
    from types import SimpleNamespace

    monkeypatch.setattr(resolver, "SPARK", parent)
    monkeypatch.setattr(resolver, "_STEP_SESSIONS", {})
    job = SimpleNamespace(
        step="iso_step", conf=SimpleNamespace(spark_options=job_options), step_conf=SimpleNamespace(spark_options=None)
    )
    return resolver.JobResolver(job)


def test_a_job_without_spark_options_shares_the_runtime_session(monkeypatch):
    parent = MagicMock(name="parent_spark_session")

    assert _resolver_of(monkeypatch, parent).spark is parent


def test_an_isolated_job_without_spark_options_gets_its_own_session_with_the_runtime_baseline(monkeypatch):
    # what a run notebook gives each job; the baseline is reapplied because newSession() doesn't reliably carry it
    parent = MagicMock(name="parent_spark_session")
    derived = parent.newSession.return_value
    catalog, credentials = MagicMock(), MagicMock()
    monkeypatch.setattr(resolver, "add_catalog_to_spark", catalog)
    monkeypatch.setattr(resolver, "add_credentials_to_spark", credentials)
    monkeypatch.setattr(resolver, "add_spark_options_to_spark", MagicMock())
    monkeypatch.setattr(resolver, "IS_UNITY_CATALOG", False)
    r = _resolver_of(monkeypatch, parent)

    r.isolate_session()

    assert r.spark is derived
    assert r.spark is derived, "cached for the rest of the job"
    parent.newSession.assert_called_once()
    catalog.assert_called_once_with(spark=derived)
    credentials.assert_called_once_with(spark=derived)


def test_two_isolated_jobs_do_not_share_a_session(monkeypatch):
    parent = MagicMock(name="parent_spark_session")
    parent.newSession.side_effect = lambda: MagicMock()
    monkeypatch.setattr(resolver, "add_catalog_to_spark", MagicMock())
    monkeypatch.setattr(resolver, "add_credentials_to_spark", MagicMock())
    monkeypatch.setattr(resolver, "add_spark_options_to_spark", MagicMock())
    first, second = _resolver_of(monkeypatch, parent), _resolver_of(monkeypatch, parent)
    first.isolate_session()
    second.isolate_session()

    assert first.spark is not second.spark


def test_an_isolated_job_leaves_the_shared_session_alone_when_new_session_is_unsupported(monkeypatch):
    # Spark Connect: every job shares this session, so re-running `use catalog` etc. from each job's thread
    # mutates it under the other jobs
    connect_spark = _ConnectLikeSparkSession(name="connect_spark_session")
    reapplied = {
        n: MagicMock() for n in ("add_catalog_to_spark", "add_credentials_to_spark", "add_spark_options_to_spark")
    }
    for name, mock in reapplied.items():
        monkeypatch.setattr(resolver, name, mock)
    monkeypatch.setattr(resolver, "IS_UNITY_CATALOG", False)
    r = _resolver_of(monkeypatch, connect_spark)

    r.isolate_session()

    assert r.spark is connect_spark
    for name, mock in reapplied.items():
        assert not mock.called, name


def test_an_isolated_job_with_spark_options_fails_when_the_session_is_shared(monkeypatch):
    # its settings would land on the session every other in-process job is using
    applied = MagicMock()
    monkeypatch.setattr(resolver, "apply_spark_options", applied)
    monkeypatch.setattr(resolver, "add_spark_options_to_spark", applied)
    r = _resolver_of(monkeypatch, _ConnectLikeSparkSession(name="connect"), job_options={"conf": {"a": "b"}})
    r.isolate_session()

    with pytest.raises(SharedSparkSessionError, match="notebook: true"):
        _ = r.spark

    applied.assert_not_called()
