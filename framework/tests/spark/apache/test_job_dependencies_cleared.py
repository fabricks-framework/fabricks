"""Issue #287: a job-level refresh that finds no parents must remove the job's edges, as the step-level one does."""

from fabricks.core import get_job
from fabricks.core.steps import get_step
from fabricks.models import get_job_id

_JOB = "silver.king_and_queen_scd1"


def test_job_update_dependencies_removes_the_last_edges(local_spark, monkeypatch):
    get_step("bronze").update_configurations()
    step = get_step("silver")
    step.update_configurations()
    step.update_dependencies()

    def edges() -> dict[str, int]:
        rows = local_spark.sql("select job_id from fabricks.silver_dependencies").collect()
        mine = [r for r in rows if r.job_id == get_job_id(job=_JOB)]
        return {"mine": len(mine), "others": len(rows) - len(mine)}

    before = edges()
    assert before["mine"] > 0, "nothing to remove"
    assert before["others"] > 0, "no other edges to keep"

    job = get_job(job=_JOB)
    monkeypatch.setattr(job, "get_dependencies", list)
    job.update_dependencies()

    assert edges() == {"mine": 0, "others": before["others"]}
