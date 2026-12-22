"""write_logs replaces only the (schedule_id, step) partitions of its own rows and never the whole logs table."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace

from delta.exceptions import ConcurrentAppendException
from pyspark.errors import AnalysisException
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
import pytest

from fabricks.core.dags.base import BaseDags
from fabricks.deploy.tables import create_table_log, repair_table_log
from fabricks.metastore.table import Table


@pytest.fixture
def logs(local_spark):
    create_table_log(drop=True)
    yield Table("fabricks", "logs")
    Table("fabricks", "logs").drop()


def _rows(spark, schedule_id: str, step: str, status: str = "done"):
    return spark.sql(f"select '{schedule_id}' as schedule_id, '{step}' as step, '{status}' as status")


def _partitions(table: Table) -> list[str]:
    return table.get_details().collect()[0]["partitionColumns"]


def test_write_logs_replaces_only_its_own_partition(local_spark, logs):
    dags = BaseDags("s2")
    dags.write_logs(_rows(local_spark, "s1", "bronze"))
    dags.write_logs(_rows(local_spark, "s2", "bronze", "old"))
    dags.write_logs(_rows(local_spark, "s2", "bronze", "new"))

    got = {(r.schedule_id, r.status) for r in logs.dataframe.collect()}
    assert got == {("s1", "done"), ("s2", "new")}


def test_failed_write_logs_keeps_other_rows_and_partitioning(local_spark, logs):
    dags = BaseDags("s2")
    dags.write_logs(_rows(local_spark, "s1", "bronze"))

    # a status the table cannot merge with: the old overwriteSchema fallback replaced the whole table here
    bad = local_spark.sql("select 's2' as schedule_id, 'bronze' as step, array(1) as status")
    with pytest.raises(AnalysisException):
        dags.write_logs(bad)

    assert [r.schedule_id for r in logs.dataframe.collect()] == ["s1"]
    assert _partitions(logs) == ["schedule_id", "step"]


class _FlakyDf:
    """Strict stand-in for the write chain of a DataFrame: `save` raises the queued errors, then succeeds."""

    def __init__(self, errors):
        self.errors, self.saves = list(errors), 0

    @property
    def write(self):
        return self

    def format(self, _):
        return self

    def mode(self, _):
        return self

    def option(self, *_):
        return self

    def save(self, _):
        self.saves += 1
        if self.errors:
            raise self.errors.pop(0)


def test_write_logs_retries_a_concurrent_write_conflict(monkeypatch):
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)
    df = _FlakyDf([ConcurrentAppendException("conflict")])
    BaseDags("s1").write_logs(df)
    assert df.saves == 2


def test_write_logs_does_not_retry_other_errors(monkeypatch):
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)
    df = _FlakyDf([AnalysisException("schema")])
    with pytest.raises(AnalysisException):
        BaseDags("s1").write_logs(df)
    assert df.saves == 1


def test_get_logs_json_is_written_as_variant(local_spark, logs, monkeypatch):
    row = {
        "ScheduleId": "s1",
        "Schedule": "s",
        "Step": "bronze",
        "JobId": "j",
        "Job": "bronze.x",
        "Level": "INFO",
        "Message": "done",
        "Created": "01/01/26 10:00:00",
        "Json": '{"a": 1}',
    }
    fake = SimpleNamespace(table=SimpleNamespace(query=lambda _: [row]))
    monkeypatch.setattr("fabricks.core.dags.base.TABLE_LOG_HANDLER", fake)

    dags = BaseDags("s1")
    dags.write_logs(dags.get_logs("bronze"))

    assert logs.dataframe.selectExpr("variant_get(json, '$.a', 'int') as a").collect()[0].a == 1


def test_concurrent_writes_to_one_partition_all_succeed(local_spark, logs):
    writers = 8
    barrier = Barrier(writers)

    def write(_):
        df = _rows(local_spark, "s1", "bronze")
        barrier.wait()
        BaseDags("s1").write_logs(df)

    with ThreadPoolExecutor(writers) as pool:
        list(pool.map(write, range(writers)))

    assert [r.status for r in logs.dataframe.collect()] == ["done"]
    assert _partitions(logs) == ["schedule_id", "step"]


def test_repair_table_log_fixes_a_table_left_by_the_old_fallback(local_spark, logs):
    old = local_spark.sql("""select 's1' as schedule_id, 'bronze' as step, '{"a": 1}' as json""")
    old.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(logs.delta_path.string)
    assert _partitions(logs) == []

    repair_table_log()
    assert _partitions(logs) == ["schedule_id", "step"]
    version = logs.get_last_version()
    repair_table_log()
    assert logs.get_last_version() == version

    new = local_spark.sql("""select 's2' as schedule_id, 'bronze' as step, parse_json('{"a": 2}') as json""")
    BaseDags("s2").write_logs(new)

    got = logs.dataframe.selectExpr("schedule_id", "variant_get(json, '$.a', 'int') as a").collect()
    assert {(r.schedule_id, r.a) for r in got} == {("s1", 1), ("s2", 2)}
    assert _partitions(logs) == ["schedule_id", "step"]


@pytest.mark.parametrize(
    "message", ["[DELTA_CONCURRENT_APPEND] files were added", "io.delta.exceptions.MetadataChangedException: changed"]
)
def test_write_logs_retries_a_conflict_raised_by_spark_connect(monkeypatch, message):
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)
    df = _FlakyDf([SparkConnectGrpcException(message)])
    BaseDags("s1").write_logs(df)
    assert df.saves == 2
