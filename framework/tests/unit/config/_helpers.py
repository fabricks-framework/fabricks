"""Shared test doubles for the spark/config tier.

`_FakeDF` stands in for a DataFrame wherever only `.columns`/`.dtypes` are read (no isinstance check involved)."""

from dataclasses import dataclass, field
from unittest.mock import MagicMock

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import Row

from fabricks.core.jobs.base.checker import JobChecker
from fabricks.core.jobs.base.invoker import JobInvoker
from fabricks.core.jobs.gold import Gold
from fabricks.core.jobs.silver import Silver
from fabricks.models import StepGoldConf, StepGoldOptions, StepPathOptions, StepSilverConf, StepSilverOptions


@dataclass
class _FakeDF:
    columns: list[str]
    dtypes: list[tuple[str, str]] = field(default_factory=list)

    def createOrReplaceGlobalTempView(self, _name: str) -> None:  # noqa: N802 - matches pyspark's DataFrame API
        """No-op: Silver.build_cdc_context() registers a global temp view unconditionally."""


def stub_table(monkeypatch, job) -> None:
    """job.run() reads table state up front; no real Spark in this tier."""
    table = MagicMock(get_last_version=lambda: 0, get_property=lambda _k: None)
    monkeypatch.setattr(type(job), "table", table)


def fake_spark() -> MagicMock:
    return MagicMock(name="fake_spark", spec=SparkSession)


def src(columns: list[str], *, is_empty: bool | None = None) -> MagicMock:
    """A DataFrame-shaped mock with `.columns`. `is_empty` sets `.isEmpty()`; left unset it stays a truthy
    MagicMock, which Processor.has_data() reads as "no data" (see get_query_context's issue #182 guard)."""
    df = MagicMock(spec=DataFrame)
    df.columns = columns
    if is_empty is not None:
        df.isEmpty.return_value = is_empty
    return df


def probe_spark(
    *, rows: int = 10, slices: str = "( s.__timestamp > '2024-01-01' )", sources: str | None = "t.__source == 'a'"
) -> MagicMock:
    """A fake Spark that answers the two queries `get_query_context` issues: `select count(*)` returns `rows`,
    and the incremental-filter probe (the statement that selects `slices`) returns one slices/sources row."""
    spark = fake_spark()

    def _sql(sql: str) -> MagicMock:
        result = MagicMock()
        lowered = sql.strip().lower()
        if lowered.startswith("select count(*)") or "as `late`" in lowered:
            result.collect.return_value = [[rows]]
        elif "slices" in lowered:
            result.collect.return_value = [Row(slices=slices, sources=sources)]
        return result

    spark.sql.side_effect = _sql
    return spark


def sql_statements(spark: MagicMock) -> list[str]:
    return [c.args[0] for c in spark.sql.call_args_list]


def silver_job(mode: str, **options: bool):
    conf = {
        "step": "silver",
        "topic": "fact",
        "item": "dummy",
        "options": {"mode": mode, "change_data_capture": "nocdc", **options},
    }
    job = Silver(step="silver", topic="fact", item="dummy", conf=conf)
    job.base_step_conf = StepSilverConf(
        name="silver",
        path_options=StepPathOptions(runtime="silver", storage="silver"),
        options=StepSilverOptions(order=1, parent="bronze"),
    )
    return job


def gold_job(mode: str, **options: bool):
    conf = {"step": "gold", "topic": "fact", "item": "dummy", "options": {"mode": mode, **options}}
    job = Gold(step="gold", topic="fact", item="dummy", conf=conf)
    job.base_step_conf = StepGoldConf(
        name="gold", path_options=StepPathOptions(runtime="gold", storage="gold"), options=StepGoldOptions(order=1)
    )
    return job


def stub_run(job, monkeypatch):
    """Disable everything around for_each_run so only maintenance is exercised."""
    monkeypatch.setattr(job, "_checker", MagicMock(spec=JobChecker))
    monkeypatch.setattr(job, "_invoker", MagicMock(spec=JobInvoker))
    monkeypatch.setattr(job, "restore", MagicMock(spec=job.restore))
    monkeypatch.setattr(job, "for_each_run", MagicMock())
