"""historize_daily on gold scd2: one version per key and day, DATE validity with an inclusive __valid_to.

A run delivers the latest loaded day again and nothing before it: a key whose current version starts that day
changes in place (or is removed), any other key closes its version the day before."""

import pytest

COLUMNS = ["__key", "name", "__operation", "__timestamp"]
D1, D2, D3 = "2024-01-01", "2024-01-02", "2024-01-03"
OPEN = "9999-12-31"


def _frame(spark, rows, columns=COLUMNS):
    return spark.createDataFrame(rows, columns)


def _history(job, *extra):
    # cast in Spark: collect() converts to the Python process timezone, which may differ from the session's
    is_deleted = "__is_deleted" if "__is_deleted" in job.table.dataframe.columns else "false"
    rows = job.table.dataframe.selectExpr(
        *extra, "__key", "name", "string(__valid_from)", "string(__valid_to)", "__is_current", is_deleted
    )
    return sorted(tuple(r) for r in rows.collect())


def _run(job, spark, rows, columns=COLUMNS, **kwargs):
    job.for_each_batch(_frame(spark, rows, columns), **kwargs)


@pytest.fixture
def job(fresh_job):
    return fresh_job("gold", "cdc", "historize_daily")


def test_valid_from_and_valid_to_are_dates(local_spark, job):
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00")])

    assert dict(job.table.dataframe.dtypes)["__valid_from"] == "date"
    assert dict(job.table.dataframe.dtypes)["__valid_to"] == "date"


def test_a_new_day_closes_the_version_the_day_before_and_inserts(local_spark, job):
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00"), ("b", "b1", "upsert", f"{D1} 09:00:00")])

    _run(job, local_spark, [("a", "a2", "upsert", f"{D2} 09:00:00")])
    _run(job, local_spark, [("a", "a3", "upsert", f"{D3} 09:00:00")])

    assert _history(job) == [
        ("a", "a1", D1, D1, False, False),
        ("a", "a2", D2, D2, False, False),
        ("a", "a3", D3, OPEN, True, False),
        ("b", "b1", D1, OPEN, True, False),
    ], "__valid_to is the last day of the version"


def test_a_change_on_the_same_day_updates_the_version_in_place(local_spark, job):
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00"), ("a", "a2", "upsert", f"{D2} 09:00:00")])

    _run(job, local_spark, [("a", "a2", "upsert", f"{D2} 09:00:00"), ("a", "a3", "upsert", f"{D2} 15:00:00")])

    assert _history(job) == [("a", "a1", D1, D1, False, False), ("a", "a3", D2, OPEN, True, False)]


def test_a_same_day_load_without_change_changes_nothing(local_spark, job):
    rows = [("a", "a1", "upsert", f"{D1} 09:00:00"), ("a", "a2", "upsert", f"{D2} 09:00:00")]
    _run(job, local_spark, rows)
    expected = _history(job)

    _run(job, local_spark, rows)
    _run(job, local_spark, [("a", "a2", "upsert", f"{D2} 18:00:00")])

    assert _history(job) == expected


def test_a_delta_without_the_latest_day_leaves_it_untouched(local_spark, job):
    _run(
        job,
        local_spark,
        [
            ("a", "a1", "upsert", f"{D1} 09:00:00"),
            ("a", "a2", "upsert", f"{D2} 09:00:00"),
            ("b", "b1", "upsert", f"{D1} 09:00:00"),
        ],
    )

    # the source lost D2 and only brings D3
    _run(job, local_spark, [("b", "b3", "upsert", f"{D3} 09:00:00")])
    expected = [
        ("a", "a1", D1, D1, False, False),
        ("a", "a2", D2, OPEN, True, False),
        ("b", "b1", D1, D2, False, False),
        ("b", "b3", D3, OPEN, True, False),
    ]
    assert _history(job) == expected

    # nothing at or after the latest loaded day: the slice is empty, twice in a row
    stale = [("b", "b1", "upsert", f"{D1} 09:00:00")]
    _run(job, local_spark, stale)
    _run(job, local_spark, stale)
    assert _history(job) == expected, "an empty delta never erases a day"


def test_the_day_follows_the_last_operation_and_a_missing_key_is_deleted_that_day(local_spark, job):
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00"), ("b", "b1", "upsert", f"{D1} 09:00:00")])

    _run(
        job,
        local_spark,
        [
            ("a", "a2", "upsert", f"{D2} 09:00:00"),
            ("a", "a2", "delete", f"{D2} 15:00:00"),
            ("b", "b1", "delete", f"{D2} 09:00:00"),
            ("b", "b2", "upsert", f"{D2} 15:00:00"),
            ("e", "e1", "upsert", f"{D2} 09:00:00"),
            ("e", "e1", "delete", f"{D2} 15:00:00"),
        ],
    )

    assert _history(job) == [
        ("a", "a1", D1, D1, False, True),
        ("b", "b1", D1, D1, False, False),
        ("b", "b2", D2, OPEN, True, False),
    ], "the day's last operation per key wins, a delete included"


def test_deleting_a_version_that_starts_that_day_removes_it_and_flags_the_previous_one(local_spark, job):
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00"), ("a", "a2", "upsert", f"{D2} 09:00:00")])

    delta = [("a", "a2", "upsert", f"{D2} 09:00:00"), ("a", "a2", "delete", f"{D2} 15:00:00")]
    _run(job, local_spark, delta)
    assert _history(job) == [("a", "a1", D1, D1, False, True)]

    _run(job, local_spark, delta)
    assert _history(job) == [("a", "a1", D1, D1, False, True)], "the same delta again does not bring the key back"


def test_hard_delete_of_a_version_that_starts_that_day_removes_it(local_spark, fresh_job):
    job = fresh_job("gold", "cdc", "historize_daily_hard")
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00"), ("a", "a2", "upsert", f"{D2} 09:00:00")])

    delta = [("a", "a2", "upsert", f"{D2} 09:00:00"), ("a", "a2", "delete", f"{D2} 15:00:00")]
    _run(job, local_spark, delta)
    _run(job, local_spark, delta)

    assert _history(job) == [("a", "a1", D1, D1, False, False)]


def test_a_key_deleted_and_sent_again_the_same_day_is_restored(local_spark, job):
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00"), ("a", "a1", "delete", f"{D2} 09:00:00")])
    assert _history(job) == [("a", "a1", D1, D1, False, True)]

    _run(job, local_spark, [("a", "a1", "delete", f"{D2} 09:00:00"), ("a", "a2", "upsert", f"{D2} 15:00:00")])

    assert _history(job) == [("a", "a1", D1, D1, False, False), ("a", "a2", D2, OPEN, True, False)]


def test_a_hard_deleted_key_sent_again_the_same_day_starts_a_new_version(local_spark, fresh_job):
    job = fresh_job("gold", "cdc", "historize_daily_hard")
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00"), ("a", "a1", "delete", f"{D2} 09:00:00")])

    _run(job, local_spark, [("a", "a1", "delete", f"{D2} 09:00:00"), ("a", "a2", "upsert", f"{D2} 15:00:00")])

    assert _history(job) == [("a", "a1", D1, D1, False, False), ("a", "a2", D2, OPEN, True, False)]


def test_sources_do_not_affect_each_other(local_spark, fresh_job):
    job = fresh_job("gold", "cdc", "historize_daily_source")
    columns = ["__source", "__key", "name", "__operation", "__timestamp"]
    run1 = [
        ("x", "a", "a1", "upsert", f"{D1} 09:00:00"),
        ("x", "a", "a2", "upsert", f"{D2} 09:00:00"),
        ("y", "a", "c1", "upsert", f"{D1} 09:00:00"),
    ]
    _run(job, local_spark, run1, columns)

    # x delivers its latest day again with a change, y moves on to D3
    run2 = [*run1[:2], ("x", "a", "a3", "upsert", f"{D2} 15:00:00"), ("y", "a", "c1", "upsert", f"{D1} 09:00:00")]
    _run(job, local_spark, [*run2, ("y", "a", "c2", "upsert", f"{D3} 09:00:00")], columns)

    assert _history(job, "__source") == [
        ("x", "a", "a1", D1, D1, False, False),
        ("x", "a", "a3", D2, OPEN, True, False),
        ("y", "a", "c1", D1, D2, False, False),
        ("y", "a", "c2", D3, OPEN, True, False),
    ]


@pytest.mark.parametrize(
    ("item", "operation"),
    [
        # no __operation column: gold reads every timestamp as a full snapshot (reload)
        pytest.param("historize_daily_snapshot", None, id="snapshot"),
        pytest.param("historize_daily_reload", "reload", id="reload-rows"),
    ],
)
def test_intra_day_snapshot_drops_missing_keys(local_spark, fresh_job, item, operation):
    job = fresh_job("gold", "cdc", item)
    columns = ["__key", "name", "__timestamp"] + (["__operation"] if operation else [])

    def batch(rows):
        return [(*r, operation) if operation else r for r in rows]

    run1 = [("a", "a1", f"{D1} 09:00:00"), ("b", "b1", f"{D1} 09:00:00")]
    _run(job, local_spark, batch(run1), columns)

    run2 = [*run1, ("a", "a1", f"{D2} 09:00:00"), ("b", "b1", f"{D2} 09:00:00"), ("a", "a2", f"{D2} 15:00:00")]
    _run(job, local_spark, batch(run2), columns)
    incremental = _history(job)
    assert incremental == [
        ("a", "a1", D1, D1, False, False),
        ("a", "a2", D2, OPEN, True, False),
        ("b", "b1", D1, D1, False, True),
    ]

    _run(job, local_spark, batch(run2), columns, reload=True)
    assert _history(job) == incremental, "a reload rebuilds the same daily history"


def test_a_same_day_rerun_with_the_default_options_updates_the_first_version_in_place(local_spark, fresh_job):
    # `correct_valid_from` defaults to true on gold; it would move the first load's __valid_from to 1900-01-01, so the
    # rerun would not find the day's version and would close it and insert a second one
    job = fresh_job("gold", "cdc", "historize_daily_defaults")
    _run(job, local_spark, [("a", "a1", "upsert", f"{D1} 09:00:00")])

    _run(job, local_spark, [("a", "a2", "upsert", f"{D1} 15:00:00")])

    assert _history(job) == [("a", "a2", D1, OPEN, True, False)]
