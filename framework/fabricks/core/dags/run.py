from collections.abc import Callable
import json
from typing import Any, Literal, overload

from pyspark.errors.exceptions.base import IllegalArgumentException

from fabricks.core.dags.log import LOGGER, TABLE_LOG_HANDLER
from fabricks.core.jobs import Bronze, Gold, Silver, get_job
from fabricks.core.jobs.base.exception import CheckError, SkipWarning, UnchangedWarning
from fabricks.core.jobs.get_job_conf import get_job_name
from fabricks.utils.log import LogStatus

RunStatus = Literal["ok", "stale"]


def _failed_job_name(step: str, job_id: str | None, topic: str | None, item: str | None) -> str:
    # the canonical <step>.<topic>_<item>, which the log handler hashes into the job id logs_pivot joins on
    if job_id:
        return get_job_name(step, job_id) or f"{step}.{job_id}"
    return f"{step}.{topic}_{item}"


@overload
def run(
    step: str,
    *,
    job_id: str,
    schedule_id: str | None = None,
    schedule: str | None = None,
    notebook_id: str | None = None,
    pre_run_callable: Callable | None = None,
    post_run_callable: Callable | None = None,
    data: dict | None = None,
    **kwargs: Any,  # noqa: ANN401 - heterogeneous kwargs forwarded to job.run and user callables
) -> RunStatus: ...


@overload
def run(
    step: str,
    topic: str,
    item: str,
    *,
    schedule_id: str | None = None,
    schedule: str | None = None,
    notebook_id: str | None = None,
    pre_run_callable: Callable | None = None,
    post_run_callable: Callable | None = None,
    data: dict | None = None,
    **kwargs: Any,  # noqa: ANN401 - heterogeneous kwargs forwarded to job.run and user callables
) -> RunStatus: ...


@overload
def run(
    *,
    job: Bronze | Silver | Gold,
    schedule_id: str | None = None,
    schedule: str | None = None,
    notebook_id: str | None = None,
    pre_run_callable: Callable | None = None,
    post_run_callable: Callable | None = None,
    data: dict | None = None,
    **kwargs: Any,  # noqa: ANN401 - heterogeneous kwargs forwarded to job.run and user callables
) -> RunStatus: ...


def run(
    step: str | None = None,
    topic: str | None = None,
    item: str | None = None,
    job_id: str | None = None,
    job: Bronze | Silver | Gold | None = None,
    schedule_id: str | None = None,
    schedule: str | None = None,
    notebook_id: str | None = None,
    pre_run_callable: Callable | None = None,
    post_run_callable: Callable | None = None,
    data: dict | None = None,
    **kwargs: Any,
) -> RunStatus:
    job_error: Exception | None = None
    failed_job_name = ""
    if job is None:
        if step is None or not (job_id or (topic and item)):
            raise ValueError("either job or step+job_id or step+topic+item must be provided")

        try:
            if job_id:
                job = get_job(step=step, job_id=job_id)
            else:
                assert topic
                assert item
                job = get_job(step=step, topic=topic, item=item)
        except Exception as e:
            # logged as FAILED below, like any failure of the job's run, so the terminator sees it
            job_error = e
            failed_job_name = _failed_job_name(step, job_id, topic, item)

    # logs_pivot groups by step: a run logged without it never joins its scheduled row
    step = step or (job.step if job is not None else None)

    if schedule_id is None:
        from databricks.sdk.runtime import dbutils

        try:
            schedule_id = dbutils.jobs.taskValues.get(taskKey="initialize", key="schedule_id")
        except (TypeError, IllegalArgumentException, ValueError):
            schedule_id = dbutils.widgets.get("schedule_id")

    if schedule is None:
        from databricks.sdk.runtime import dbutils

        try:
            schedule = dbutils.jobs.taskValues.get(taskKey="initialize", key="schedule")
        except (TypeError, IllegalArgumentException, ValueError):
            schedule = dbutils.widgets.get("schedule")

    if notebook_id is None:
        try:
            from databricks.sdk.runtime import dbutils

            context = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())  # type: ignore
            notebook_id = context.get("tags").get("jobId")
        except:  # noqa: E722
            notebook_id = None

    assert job is not None or job_error is not None
    assert schedule_id is not None
    assert schedule is not None

    extra = {
        "partition_key": schedule_id,
        "schedule_id": schedule_id,
        "schedule": schedule,
        "step": step,
        "job": str(job) if job is not None else failed_job_name,
        "target": "buffer",
    }
    if data is not None:
        extra["json"] = data
    if notebook_id is not None:
        extra["notebook_id"] = notebook_id

    for k, v in extra.items():
        if k not in kwargs:
            kwargs[k] = v

    LOGGER.info(LogStatus.RUNNING, extra=extra)

    try:
        # inside the try so it is logged FAILED and flushed like any failure of the job's run
        if job_error is not None:
            raise job_error

        assert job is not None

        if pre_run_callable is not None:
            LOGGER.debug("invoke pre-run callable", extra=extra)
            pre_run_callable(**kwargs)

        # use kwargs to pass retry, invoke, reload, vacuum, optimize, compute_statistics, etc. to the job.run method
        retry = kwargs.get("retry", True)
        invoke = kwargs.get("invoke", True)
        reload = kwargs.get("reload")
        vacuum = kwargs.get("vacuum")
        optimize = kwargs.get("optimize")
        compute_statistics = kwargs.get("compute_statistics")

        job.run(
            schedule=schedule,
            schedule_id=schedule_id,
            retry=retry,
            invoke=invoke,
            reload=reload,
            vacuum=vacuum,
            optimize=optimize,
            compute_statistics=compute_statistics,
        )
        LOGGER.info(LogStatus.DONE, extra=extra)

        if post_run_callable is not None:
            LOGGER.debug("invoke post-run callable", extra=extra)
            post_run_callable(**kwargs)

        return "ok"

    except CheckError as e:
        if e.is_stale:
            # Log "done" even when stale: DagTerminator (terminator.py) scans log messages for it
            # (get_logs in base.py), not the RunStatus, and would report unchanged jobs as failed.
            LOGGER.info(LogStatus.DONE, extra=extra)

            # deploy/views.py (logs_pivot/last_schedule) derives skipped/warned from these literal messages, so each
            # warning type logs its own; UnchangedWarning is a routine no-new-data outcome, not a warning.
            if isinstance(e, SkipWarning):
                LOGGER.exception(LogStatus.SKIPPED, extra=extra)
            elif isinstance(e, UnchangedWarning):
                LOGGER.info(LogStatus.STALE, extra=extra)
            else:
                LOGGER.exception(LogStatus.WARNED, extra=extra)

            LOGGER.debug(f"stale: {e}", extra=extra)
            return "stale"

        LOGGER.exception(LogStatus.FAILED, extra=extra)
        raise e

    except Exception as e:
        LOGGER.exception(LogStatus.FAILED, extra=extra)
        raise e

    finally:
        TABLE_LOG_HANDLER.flush()
