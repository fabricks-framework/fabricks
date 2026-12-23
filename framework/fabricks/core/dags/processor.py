from collections.abc import Callable
import json
from multiprocessing import Process
import threading
import time
from typing import Self
from uuid import uuid4

from azure.core.exceptions import AzureError
from pyspark.sql import DataFrame
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from fabricks.context import PATH_NOTEBOOKS
from fabricks.core.dags.base import BaseDags
from fabricks.core.dags.log import LOGGER, TABLE_LOG_HANDLER
from fabricks.core.dags.run import RunStatus, run
from fabricks.core.jobs import get_job
from fabricks.core.jobs.base.resolver import shares_spark_session
from fabricks.core.steps.get_step import get_step
from fabricks.utils.azure_queue import AzureQueue
from fabricks.utils.azure_table import AzureTable
from fabricks.utils.log import LogStatus

# threads of timed-out in-process jobs: a late DONE from one would make DagTerminator count its job as successful
_ABANDONED: set[str] = set()
LOGGER.addFilter(lambda record: record.threadName not in _ABANDONED)


class DagProcessor(BaseDags):
    def __init__(
        self,
        schedule_id: str,
        schedule: str,
        step: str,
        notebook: bool | None = None,
        pre_run_callable: Callable | None = None,
        post_run_callable: Callable | None = None,
    ) -> None:
        self.step = get_step(step=step)
        self.schedule = schedule
        self.notebook = self.step.notebook if notebook is None else notebook
        # in-process stand-in for a customised run notebook; the notebook path ignores them
        self.pre_run_callable = pre_run_callable
        self.post_run_callable = post_run_callable

        super().__init__(schedule_id=schedule_id)

    def get_azure_queue(self) -> AzureQueue:
        step = self.remove_invalid_characters(str(self.step))
        name = f"q{step}{self.schedule_id}"

        return AzureQueue(name, **self.get_connection_info())

    def get_azure_table(self) -> AzureTable:
        name = f"t{self.schedule_id}"
        return AzureTable(name, **self.get_connection_info())

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type((Exception, AzureError)),
        reraise=True,
    )
    def query(self, data: str) -> list[dict]:
        with self.get_azure_table() as azure_table:
            return azure_table.query(data)

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type((Exception, AzureError)),
        reraise=True,
    )
    def upsert(self, data: list | DataFrame | dict) -> None:
        with self.get_azure_table() as azure_table:
            azure_table.upsert(data)

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type((Exception, AzureError)),
        reraise=True,
    )
    def delete(self, data: list | DataFrame | dict) -> None:
        with self.get_azure_table() as azure_table:
            azure_table.delete(data)

    def _propagate_status(self, azure_table: AzureTable, job_id: str, status: RunStatus) -> None:
        dependencies = azure_table.query(f"PartitionKey eq 'dependencies' and ParentId eq '{job_id}'")
        for dependency in dependencies:
            dependency["Status"] = status
        azure_table.upsert(dependencies)

    def extra(self, d: dict) -> dict:
        return {
            "partition_key": self.schedule_id,
            "schedule": self.schedule,
            "schedule_id": self.schedule_id,
            "step": str(self.step),
            "job": d.get("Job"),
            "target": "table",
        }

    def send(self, receivers: list[threading.Thread] | None = None) -> None:
        with self.get_azure_queue() as queue, self.get_azure_table() as azure_table:
            # only jobs queued here hold a slot: rows left by a crashed attempt never finish
            sent: set[str] = set()
            while True:
                # nobody is left to free a slot, so waiting would only end in the step timeout
                if receivers is not None and not any(r.is_alive() for r in receivers):
                    LOGGER.error("every receiver has stopped", extra={"label": str(self.step)})
                    break

                statuses = azure_table.query(f"PartitionKey eq 'statuses' and Step eq '{self.step}'")
                scheduled = [s for s in statuses if s.get("Status") == "scheduled"]
                if len(scheduled) == 0:
                    for _ in range(self.step.workers):
                        queue.send_sentinel()

                    LOGGER.info("no more job to schedule", extra={"label": str(self.step)})
                    break

                # the queue is FIFO: queue only a few jobs ahead, so a job ready later can still overtake by Rank
                busy = sum(s.get("JobId") in sent and s.get("Status") in ("waiting", "starting") for s in statuses)
                free = self.step.workers + 2 - busy

                blocked: set[str] = set()
                if free > 0:
                    pending = f"PartitionKey eq 'dependencies' and Step eq '{self.step}' and Status eq 'pending'"
                    blocked = {d["JobId"] for d in azure_table.query(pending)}

                sorted_scheduled = sorted(scheduled, key=lambda x: x.get("Rank"))
                for s in sorted_scheduled:
                    if free <= 0:
                        break

                    if s.get("JobId") not in blocked:
                        s["Status"] = "waiting"
                        LOGGER.debug("waiting", extra=self.extra(s))
                        azure_table.upsert(s)
                        queue.send(s)
                        sent.add(s.get("JobId"))
                        free -= 1

                time.sleep(2)

    def receive(self) -> None:
        with self.get_azure_queue() as queue, self.get_azure_table() as azure_table:
            while True:
                response = queue.receive()
                if response == queue.sentinel:
                    LOGGER.info("no more job to process", extra={"label": str(self.step)})
                    break

                if response:
                    j = json.loads(response)

                    j["Status"] = "starting"
                    azure_table.upsert(j)
                    LOGGER.info("start", extra=self.extra(j))

                    # an invalid job config must fail this job only, not the worker
                    job = None
                    try:
                        job = get_job(step=str(self.step), job_id=j.get("JobId"))
                    except Exception:
                        # "stale" below, on purpose: a failed job propagates it like every run failure
                        LOGGER.exception(LogStatus.FAILED, extra=self.extra(j))

                    incoming = azure_table.query(f"PartitionKey eq 'dependencies' and JobId eq '{j.get('JobId')}'")
                    # Readiness gate and skip check are the only readers of incoming
                    # edges; delete now so the partition doesn't grow forever.
                    # An empty `incoming` is a safe no-op, so no guard is needed.
                    azure_table.delete(incoming)

                    LOGGER.debug(
                        "incoming edges: " + ", ".join(f"{e.get('Parent')}={e.get('Status')!r}" for e in incoming),
                        extra=self.extra(j),
                    )

                    # Skip only on an explicit "stale": a custom run notebook may exit with anything else ("exit (0)"),
                    # and an unknown status must not make the job skip itself.
                    if (
                        job is not None
                        and job.skip_if_stale
                        and incoming
                        and all(edge.get("Status") == "stale" for edge in incoming)
                    ):
                        # same pair run() logs for a stale job: DagTerminator only counts
                        # a job as not failed if it sees DONE, last_schedule.stale reads STALE
                        LOGGER.info(LogStatus.DONE, extra=self.extra(j))
                        LOGGER.info(LogStatus.STALE, extra=self.extra(j))
                        j["Status"] = "stale"
                        azure_table.upsert(j)
                        self._propagate_status(azure_table, j.get("JobId"), "stale")
                        continue

                    status: RunStatus = "stale"
                    try:
                        if job is None:
                            pass  # not built, FAILED is logged above

                        elif self.notebook:
                            from databricks.sdk.runtime import dbutils

                            path: str = PATH_NOTEBOOKS.joinpath("run").get_notebook_path()
                            result = dbutils.notebook.run(
                                path=path,  # ty:ignore[unknown-argument]
                                timeout_seconds=self.step.timeouts.job,  # ty:ignore[unknown-argument]
                                arguments={
                                    "schedule_id": self.schedule_id,
                                    "schedule": self.schedule,  # needed to pass schedule variables to the job
                                    "step": str(self.step),
                                    "job_id": j.get("JobId"),
                                    "job": j.get("Job"),
                                },  # ty:ignore[unknown-argument]
                            )
                            status = result  # ty:ignore[invalid-assignment]

                        else:
                            status = self._run_in_process(job)

                    except Exception:
                        LOGGER.warning(LogStatus.FAILED, extra={"label": j.get("Job")})
                        status = "stale"

                    finally:
                        j["Status"] = status
                        azure_table.upsert(j)

                        LOGGER.info("end", extra=self.extra(j))
                        TABLE_LOG_HANDLER.flush()

                    self._propagate_status(azure_table, j.get("JobId"), status)

                else:
                    time.sleep(2)

    def _run_in_process(self, job) -> RunStatus:  # noqa: ANN001
        # dbutils.notebook.run enforces timeouts.job; a bare run() would only be bounded by the step timeout
        outcome: dict = {}
        job.isolate_spark_session()  # a run notebook gives each job its own session; so does the in-process path

        def _target() -> None:
            try:
                outcome["status"] = run(
                    job=job,
                    schedule_id=self.schedule_id,
                    schedule=self.schedule,
                    pre_run_callable=self.pre_run_callable,
                    post_run_callable=self.post_run_callable,
                )
            except BaseException as e:  # re-raised below, in the receiver thread
                outcome["error"] = e

        # ponytail: a thread can't be killed, so a timed-out job keeps running as a daemon until the step ends
        # unique name: it identifies the thread's log records if it is abandoned
        t = threading.Thread(target=_target, name=f"{threading.current_thread().name}Job-{uuid4().hex}", daemon=True)
        t.start()
        t.join(timeout=self.step.timeouts.job)

        if t.is_alive():
            _ABANDONED.add(t.name)
            raise TimeoutError(f"{job} timed out after {self.step.timeouts.job}s")
        if "error" in outcome:
            raise outcome["error"]
        return outcome["status"]

    def get_scheduled(self, azure_table: AzureTable | None = None) -> list[dict]:
        query = f"PartitionKey eq 'statuses' and Status eq 'scheduled' and Step eq '{self.step}'"
        if azure_table is not None:
            return azure_table.query(query)

        with self.get_azure_table() as at:
            return at.query(query)

    def _process(self) -> None:
        scheduled = self.get_scheduled()

        if len(scheduled) > 0:
            receivers = []
            for i in range(self.step.workers):
                receiver = threading.Thread(
                    target=self.receive, name=f"{str(self.step).capitalize()}Receiver{i}", args=()
                )
                receiver.start()
                receivers.append(receiver)

            sender = threading.Thread(target=self.send, name=f"{str(self.step).capitalize()}Sender", args=(receivers,))
            sender.start()

            sender.join()
            for receiver in receivers:
                receiver.join()

    def _run_step(self) -> bool:
        """Run the sender and receivers, bounded by the step timeout; True if it timed out."""
        if self.notebook:
            p = Process(target=self._process)
            p.start()
            p.join(timeout=self.step.timeouts.step)
            timed_out = p.is_alive()  # before terminate(), which gives a killed child an exit code
            p.terminate()
            return timed_out

        # no fork: the child would inherit the Spark Connect gRPC channel, which is not fork-safe, and its queries hang
        # ponytail: a thread can't be killed, so a timed-out step keeps running as a daemon until the interpreter exits
        t = threading.Thread(target=self._process, name=f"{str(self.step).capitalize()}Step", daemon=True)
        t.start()
        t.join(timeout=self.step.timeouts.step)
        return t.is_alive()

    def process(self) -> None:
        scheduled = self.get_scheduled()

        if len(scheduled) > 0:
            LOGGER.info("start", extra={"label": str(self.step)})

            if not self.notebook and shares_spark_session():
                LOGGER.warning(
                    "notebook: false under Spark Connect: all jobs share one spark session, without isolation",
                    extra={"label": str(self.step)},
                )

            timed_out = self._run_step()

            try:
                with self.get_azure_queue() as queue:
                    queue.delete()
            except AzureError:
                # Queue may already be deleted or not exist
                pass

            if timed_out:
                LOGGER.critical("timeout", extra={"label": str(self.step)})
                raise ValueError(f"{self.step} timed out")

            df = self.get_logs(str(self.step))
            self.write_logs(df)

            LOGGER.info("end", extra={"label": str(self.step)})

        else:
            LOGGER.info("no job to schedule", extra={"label": str(self.step)})

    def __str__(self) -> str:
        return f"{self.step!s} ({self.schedule_id})"

    def __enter__(self) -> Self:
        return super().__enter__()

    def __exit__(self, *args: object, **kwargs: object) -> None:
        # Each thread manages its own queue/table lifecycle via context managers
        return super().__exit__(*args, **kwargs)
