import pytest

from fabricks.core import get_job
from fabricks.core.jobs.base.exception import SkipRunCheckWarning
from tests.spark.expected.compare import compare_to_expected, create_expected_views, load_expected


@pytest.fixture(scope="module", autouse=True)
def cdc_oracles(local_spark):
    for cdc in ("scd2", "scd1", "scd0"):
        if not local_spark.catalog.tableExists(f"expected.{cdc}_iter1"):
            create_expected_views(local_spark, cdc)


def _current_snapshot(spark, iteration: int):
    source = load_expected(spark, "scd1", iteration).where("__is_current and not __is_deleted")
    columns = ["id as __key", "id", "name", "doubleField", "__source"]
    if "newField" in source.columns:
        columns.append("newField")
    return source.selectExpr(*columns)


def test_gold_scd0_update_wiring(local_spark):
    job = get_job(step="gold", topic="cdc", item="scd0_update")
    second = _current_snapshot(local_spark, 2)

    job.for_each_batch(_current_snapshot(local_spark, 1))
    compare_to_expected(local_spark, table=job.table, cdc="scd0", iter=1, topic="king_and_queen")
    job.update_schema(second)
    job.for_each_batch(second)
    compare_to_expected(local_spark, table=job.table, cdc="scd0", iter=2, topic="king_and_queen")


def test_gold_scd1_complete_wiring(local_spark):
    job = get_job(step="gold", topic="cdc", item="scd1_complete")
    source = _current_snapshot(local_spark, 1)

    job.for_each_batch(source)

    rows = job.table.dataframe.orderBy("id").collect()
    assert [(row.id, row.name) for row in rows] == [(row.id, row.name) for row in source.orderBy("id").collect()]
    assert all(row["__is_current"] and not row["__is_deleted"] for row in rows)


def test_gold_nocdc_update_wiring(local_spark):
    job = get_job(step="gold", topic="cdc", item="nocdc_update")
    first = local_spark.createDataFrame(
        [("1", 1, "one", "2024-01-01 00:00:00", "9999-12-31 00:00:00", True, False)],
        ["__key", "id", "name", "__valid_from", "__valid_to", "__is_current", "__is_deleted"],
    )
    second = local_spark.createDataFrame(
        [
            ("1", 1, "changed", "2024-01-02 00:00:00", "9999-12-31 00:00:00", True, False),
            ("2", 2, "two", "2024-01-02 00:00:00", "9999-12-31 00:00:00", True, False),
        ],
        ["__key", "id", "name", "__valid_from", "__valid_to", "__is_current", "__is_deleted"],
    )

    job.for_each_batch(first)
    job.for_each_batch(second)

    rows = job.table.dataframe.orderBy("id").collect()
    assert [(row.id, row.name) for row in rows] == [(1, "changed"), (2, "two")]


@pytest.mark.parametrize(
    ("item", "target_timestamp_column"),
    [("last_timestamp_scd1", "__timestamp"), ("last_timestamp_scd2", "__valid_from")],
)
def test_gold_persists_last_timestamp(local_spark, item, target_timestamp_column):
    job = get_job(step="gold", topic="cdc", item=item)
    source_name = f"gold_cdc_{item}_source"
    first = local_spark.createDataFrame(
        [("1", 1, "one", "upsert", "2024-01-01 00:00:00")], ["__key", "id", "name", "__operation", "__timestamp"]
    )
    second = local_spark.createDataFrame(
        [("1", 1, "changed", "upsert", "2024-01-02 00:00:00")], ["__key", "id", "name", "__operation", "__timestamp"]
    )

    first.createOrReplaceGlobalTempView(source_name)
    job.create()
    job.run(invoke=False)
    # persist_last_timestamp lags one run behind (reads the pre-write version), so the
    # expected value comes from the table state after the first run, not the final state.
    target_timestamp = job.table.dataframe.selectExpr(f"max({target_timestamp_column}) as value").collect()[0].value
    second.createOrReplaceGlobalTempView(source_name)
    job.run(invoke=False)

    rows = job.cdc_last_timestamp.table.dataframe.collect()
    assert [(row["__timestamp"], row.asDict().get("__source")) for row in rows] == [(target_timestamp, None)]


def test_manual_gold_job_executes_when_run_directly(local_spark):
    job = get_job(step="gold", topic="cdc", item="manual")
    source = local_spark.createDataFrame([(1, "manual")], ["id", "name"])

    job.for_each_batch(source)

    assert [(row.id, row.name) for row in job.table.dataframe.collect()] == [(1, "manual")]


def test_gold_scd2_update_wiring(local_spark):
    update_job = get_job(step="gold", topic="cdc", item="scd2_update")
    complete_job = get_job(step="gold", topic="cdc", item="scd2_complete")
    first = local_spark.createDataFrame(
        [("1", 1, "one", "upsert", "2024-01-01 00:00:00")], ["__key", "id", "name", "__operation", "__timestamp"]
    )
    second = local_spark.createDataFrame(
        [("1", 1, "changed", "upsert", "2024-01-02 00:00:00")], ["__key", "id", "name", "__operation", "__timestamp"]
    )

    update_job.for_each_batch(first)
    update_job.for_each_batch(second)
    complete_job.for_each_batch(first)
    complete_job.for_each_batch(second)

    rows = update_job.table.dataframe.orderBy("__valid_from").collect()
    assert [(row.name, row["__is_current"], row["__is_deleted"]) for row in rows] == [
        ("one", False, False),
        ("changed", True, False),
    ]
    rows = complete_job.table.dataframe.orderBy("__valid_from").collect()
    assert [(row.name, row["__is_current"], row["__is_deleted"]) for row in rows] == [("changed", True, False)]


def test_gold_truncate_reload_recovery(local_spark):
    job = get_job(step="gold", topic="cdc", item="recovery")
    initial = local_spark.createDataFrame([("1", 1, "one"), ("2", 2, "two")], ["__key", "id", "name"])
    recovered = local_spark.createDataFrame([("1", 1, "changed"), ("3", 3, "three")], ["__key", "id", "name"])

    initial.createOrReplaceGlobalTempView("gold_cdc_recovery_source")
    job.create()
    job.run(invoke=False)
    job.truncate()
    assert job.table.dataframe.count() == 0

    recovered.createOrReplaceGlobalTempView("gold_cdc_recovery_source")
    job.run(reload=True, invoke=False)

    rows = job.table.dataframe.orderBy("id").collect()
    assert [(row.id, row.name, row["__is_current"], row["__is_deleted"]) for row in rows] == [
        (1, "changed", True, False),
        (3, "three", True, False),
    ]


@pytest.mark.parametrize(("cdc", "free_runs"), [("scd1", 1), ("scd2", 2)])
def test_gold_same_day_rerun_with_added_timestamp_is_skipped(local_spark, cdc, free_runs):
    # https://github.com/fabricks-framework/fabricks/issues/254
    # scd2 stamps the first load with 1900-01-01 (correct_valid_from), so only its third same-day run is dropped
    job = get_job(step="gold", topic="cdc", item=f"last_timestamp_{cdc}_added")
    source_name = f"gold_cdc_last_timestamp_{cdc}_added_source"

    def run(name):
        local_spark.createDataFrame([(1, name)], ["id", "name"]).createOrReplaceGlobalTempView(source_name)
        job.run(invoke=False)

    local_spark.createDataFrame([(1, "v0")], ["id", "name"]).createOrReplaceGlobalTempView(source_name)
    job.create()
    for i in range(free_runs):
        run(f"v{i}")
    with pytest.raises(SkipRunCheckWarning):
        run("changed")

    assert "changed" not in [row.name for row in job.table.dataframe.collect()]


def test_gold_scd2_historize_daily_keeps_latest_snapshot_per_day(local_spark):
    # historize_daily keeps one version per key and day (the day's latest snapshot) and a rerun replaces the day
    job = get_job(step="gold", topic="cdc", item="historize_daily")
    columns = ["__key", "name", "__operation", "__timestamp"]
    run1 = [
        ("a", "a1", "upsert", "2024-01-01 09:00:00"),
        ("a", "a2", "upsert", "2024-01-01 15:00:00"),
        ("a", "a3", "upsert", "2024-01-02 10:00:00"),
        ("b", "b1", "upsert", "2024-01-01 09:00:00"),
        ("b", "bx", "upsert", "2024-01-01 12:00:00"),
        ("b", "b1", "upsert", "2024-01-01 18:00:00"),
        ("d", "d1", "upsert", "2024-01-01 09:00:00"),
    ]
    run2 = [
        *run1,
        ("a", "a4", "upsert", "2024-01-02 18:00:00"),
        ("b", "b2", "upsert", "2024-01-02 09:00:00"),
        ("d", "d1", "delete", "2024-01-02 09:00:00"),
    ]
    run3 = [*run2, ("a", "a2", "upsert", "2024-01-02 20:00:00"), ("d", "d1", "upsert", "2024-01-02 12:00:00")]

    def history():
        # cast in Spark: collect() converts to the Python process timezone, which may differ from the session's
        rows = job.table.dataframe.selectExpr(
            "__key", "name", "string(__valid_from)", "string(__valid_to)", "__is_current", "__is_deleted"
        )
        return sorted(tuple(r) for r in rows.collect())

    job.for_each_batch(local_spark.createDataFrame(run1, columns))
    assert history() == [
        ("a", "a2", "2024-01-01 00:00:00", "2024-01-01 23:59:59", False, False),
        ("a", "a3", "2024-01-02 00:00:00", "9999-12-31 00:00:00", True, False),
        ("b", "b1", "2024-01-01 00:00:00", "9999-12-31 00:00:00", True, False),
        ("d", "d1", "2024-01-01 00:00:00", "9999-12-31 00:00:00", True, False),
    ], "one version per key and day, the latest snapshot of the day wins"

    job.for_each_batch(local_spark.createDataFrame(run2, columns))
    assert history() == [
        ("a", "a2", "2024-01-01 00:00:00", "2024-01-01 23:59:59", False, False),
        ("a", "a4", "2024-01-02 00:00:00", "9999-12-31 00:00:00", True, False),
        ("b", "b1", "2024-01-01 00:00:00", "2024-01-01 23:59:59", False, False),
        ("b", "b2", "2024-01-02 00:00:00", "9999-12-31 00:00:00", True, False),
        ("d", "d1", "2024-01-01 00:00:00", "2024-01-01 23:59:59", False, True),
    ], "a later snapshot of an already loaded day replaces that day's version"

    def operations():
        return [r.operation for r in local_spark.sql(f"describe history {job.table}").collect()]

    before = operations()
    job.for_each_batch(local_spark.createDataFrame(run3, columns))
    assert operations()[: -len(before)] == ["MERGE"], "rewinding the day and applying the batch is one commit"
    incremental = history()
    assert incremental == [
        ("a", "a2", "2024-01-01 00:00:00", "9999-12-31 00:00:00", True, False),
        ("b", "b1", "2024-01-01 00:00:00", "2024-01-01 23:59:59", False, False),
        ("b", "b2", "2024-01-02 00:00:00", "9999-12-31 00:00:00", True, False),
        ("d", "d1", "2024-01-01 00:00:00", "9999-12-31 00:00:00", True, False),
    ], "a day whose latest snapshot equals the previous day leaves no version"

    job.for_each_batch(local_spark.createDataFrame(run3, columns), reload=True)
    assert history() == incremental, "a reload rebuilds the same daily history"
