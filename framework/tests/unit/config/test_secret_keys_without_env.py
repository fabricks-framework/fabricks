"""Serverless has no cluster env vars (spark_env_vars), so the access key and the encryption key must be readable
from the runtime's secret scope. Both are already: the access key falls back to `<storage account>-access-key`, and
`options.encryption_key` names the secret of the encryption key. These tests pin both, and their precedence."""

import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from fabricks.core.dags import utils as dags_utils
from fabricks.core.jobs.bronze import Bronze


@pytest.fixture
def scope_secret(monkeypatch):
    """The secret scope's `get_secret_from_secret_scope`, as the access key lookup calls it."""
    secret = MagicMock(name="get_secret_from_secret_scope")
    secret.return_value.key = "key-from-scope"
    monkeypatch.setattr("fabricks.context.secret.get_secret_from_secret_scope", secret)
    return secret


@pytest.fixture
def unity_catalog(monkeypatch):
    monkeypatch.setattr(dags_utils, "IS_UNITY_CATALOG", True)
    monkeypatch.setattr(dags_utils, "FABRICKS_STORAGE_CREDENTIAL", None)


def test_access_key_from_env_wins_over_the_scope(monkeypatch, scope_secret, unity_catalog):
    monkeypatch.setenv("FABRICKS_ACCESS_KEY", "key-from-env")

    assert dags_utils.get_connection_info("acct")["access_key"] == "key-from-env"
    scope_secret.assert_not_called()


def test_access_key_without_env_is_read_from_the_scope(monkeypatch, scope_secret, unity_catalog):
    monkeypatch.delenv("FABRICKS_ACCESS_KEY", raising=False)

    assert dags_utils.get_connection_info("acct")["access_key"] == "key-from-scope"
    assert scope_secret.call_args.args[1] == "acct-access-key"


def test_access_key_missing_everywhere_still_fails(monkeypatch, scope_secret, unity_catalog):
    monkeypatch.delenv("FABRICKS_ACCESS_KEY", raising=False)
    scope_secret.return_value.key = None

    with pytest.raises(AssertionError):
        dags_utils.get_connection_info("acct")


def _bronze_job(monkeypatch, encryption_key):
    conf = {
        "step": "bronze",
        "topic": "king",
        "item": "scd1",
        "options": {"mode": "append", "uri": "abfss://x@y/z", "parser": "p", "encrypted_columns": ["name"]},
    }
    job = Bronze(step="bronze", topic="king", item="scd1", conf=conf)
    options = MagicMock(secret_scope="scope", encryption_key=encryption_key, unity_catalog=False)
    monkeypatch.setattr(type(job._resolver), "runtime_options", property(lambda _self: options))
    monkeypatch.setattr("fabricks.core.jobs.bronze.expr", lambda sql: sql)
    return job


def _encrypt(job):
    df = MagicMock()
    job.encrypt(df)
    return df.withColumn.call_args.args[1] if df.withColumn.called else None


@pytest.fixture
def dbutils_secrets(monkeypatch):
    dbutils = MagicMock()
    dbutils.secrets.get.return_value = "enc-from-scope"
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", SimpleNamespace(dbutils=dbutils))
    return dbutils


def test_encryption_key_option_reads_the_secret_scope(monkeypatch, dbutils_secrets):
    monkeypatch.setenv("FABRICKS_ENCRYPTION_KEY", "enc-from-env")
    job = _bronze_job(monkeypatch, encryption_key="test_encryption_key")

    assert "enc-from-scope" in _encrypt(job)
    dbutils_secrets.secrets.get.assert_called_once_with(scope="scope", key="test_encryption_key")


def test_encryption_key_without_option_is_read_from_env(monkeypatch, dbutils_secrets):
    monkeypatch.setenv("FABRICKS_ENCRYPTION_KEY", "enc-from-env")
    job = _bronze_job(monkeypatch, encryption_key=None)

    assert "enc-from-env" in _encrypt(job)
    dbutils_secrets.secrets.get.assert_not_called()


def test_encryption_key_missing_everywhere_still_fails(monkeypatch, dbutils_secrets):
    monkeypatch.delenv("FABRICKS_ENCRYPTION_KEY", raising=False)
    job = _bronze_job(monkeypatch, encryption_key=None)

    with pytest.raises(AssertionError, match="encryption key not found"):
        _encrypt(job)
