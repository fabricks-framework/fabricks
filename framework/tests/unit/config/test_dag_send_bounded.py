"""The sender keeps at most workers + 2 of its jobs queued or running, best rank first, so a job that becomes
ready later overtakes ready jobs not queued yet; an idle worker pauses before asking the queue again.

https://github.com/fabricks-framework/fabricks/issues/286
"""

import json
import threading

from fabricks.core.dags.processor import DagProcessor
from fabricks.utils.azure_queue import AzureQueue
from fabricks.utils.azure_table import AzureTable
from tests.semblance.schedule import dependency_row, status_row

SCHEDULE_ID = "sched-1"
TABLE = f"t{SCHEDULE_ID}"
QUEUE = f"qsilver{SCHEDULE_ID}"


def _processor() -> DagProcessor:
    return DagProcessor(schedule_id=SCHEDULE_ID, schedule="daily", step="silver", notebook=False)


def _queued(semblance) -> list[str]:
    return [m if m == "SENTINEL" else json.loads(m)["JobId"] for m in semblance.queue(QUEUE).sent]


def test_send_limits_its_queued_and_running_jobs_and_lets_a_late_best_rank_overtake(semblance, monkeypatch):
    processor = _processor()
    limit = processor.step.workers + 2
    jobs = [f"job-{i:02}" for i in range(limit + 3)]
    table = semblance.table(TABLE)
    table.seed([status_row(j, rank=i + 2, schedule_id=SCHEDULE_ID) for i, j in enumerate(jobs)])
    # "late" has the best rank but waits on a parent
    table.seed(
        [status_row("late", rank=1, schedule_id=SCHEDULE_ID), dependency_row("late", jobs[0], schedule_id=SCHEDULE_ID)]
    )
    # left behind by a crashed attempt of this step: nothing will ever finish them
    table.seed([status_row(f"dead-{i:02}", status="starting", schedule_id=SCHEDULE_ID) for i in range(limit)])
    semblance.queue(QUEUE).create()
    rounds: list[list[str]] = []

    def _between_rounds(_seconds: float) -> None:
        rounds.append(_queued(semblance))
        assert len(rounds) < 10, "the sender never drained the schedule"
        if len(rounds) == 1:  # a worker picks a job up: it still holds its slot
            table.seed([status_row(jobs[1], status="starting", schedule_id=SCHEDULE_ID)])
            return
        if len(rounds) == 2:  # jobs[0] finishes, which readies "late"
            table.seed([status_row(jobs[0], status="ok", schedule_id=SCHEDULE_ID)])
            table.seed([dependency_row("late", jobs[0], status="ok", schedule_id=SCHEDULE_ID)])
            return
        table.seed([status_row(j, status="ok", schedule_id=SCHEDULE_ID) for j in rounds[-1]])

    monkeypatch.setattr("fabricks.core.dags.processor.time.sleep", _between_rounds)

    processor.send()

    first = jobs[:limit]
    assert rounds[0] == first, "at most workers + 2, best rank first, ignoring rows this sender did not queue"
    assert rounds[1] == first
    assert rounds[2] == [*first, "late"], "a job ready later must overtake the ready jobs not queued yet"
    assert _queued(semblance) == [*first, "late", *jobs[limit:], *["SENTINEL"] * processor.step.workers]


def test_send_reads_the_pending_dependencies_once_per_round(semblance, monkeypatch):
    semblance.table(TABLE).seed(
        [status_row(j, schedule_id=SCHEDULE_ID) for j in ("a", "b", "c")]
        + [dependency_row(j, "parent", schedule_id=SCHEDULE_ID) for j in ("a", "b", "c")]
    )
    semblance.queue(QUEUE).create()
    queries: list[str] = []
    query = AzureTable.query

    def _query(table: AzureTable, q: str) -> list:
        queries.append(q)
        return query(table, q)

    def _unblock(_seconds: float) -> None:
        rows = [dependency_row(j, "parent", status="ok", schedule_id=SCHEDULE_ID) for j in ("a", "b", "c")]
        semblance.table(TABLE).seed(rows)

    monkeypatch.setattr(AzureTable, "query", _query)
    monkeypatch.setattr("fabricks.core.dags.processor.time.sleep", _unblock)

    _processor().send()

    # one blocked round, one that queues all three; the last one only finds nothing left to schedule
    assert len([q for q in queries if "'dependencies'" in q]) == 2
    assert _queued(semblance)[:3] == ["a", "b", "c"]


def test_the_step_ends_when_every_receiver_has_died(semblance, monkeypatch):
    processor = _processor()
    jobs = [f"job-{i:02}" for i in range(processor.step.workers + 3)]
    semblance.table(TABLE).seed([status_row(j, schedule_id=SCHEDULE_ID) for j in jobs])
    semblance.queue(QUEUE).create()
    rounds: list[float] = []

    def _die(_self: DagProcessor) -> None:
        return

    def _sleep(seconds: float) -> None:
        rounds.append(seconds)
        assert len(rounds) < 5, "the sender keeps waiting for receivers that are gone"

    monkeypatch.setattr(DagProcessor, "receive", _die)
    monkeypatch.setattr("fabricks.core.dags.processor.time.sleep", _sleep)
    errors: list[BaseException] = []
    monkeypatch.setattr(threading, "excepthook", lambda args: errors.append(args.exc_value))

    processor._process()

    assert not errors, errors


def test_receive_pauses_only_while_the_queue_is_empty(semblance, monkeypatch):
    semblance.table(TABLE).seed([])
    semblance.queue(QUEUE).create()
    events: list[str | float] = []
    receive = AzureQueue.receive

    def _receive(queue: AzureQueue) -> str | None:
        events.append("receive")
        assert len(events) < 10, f"no pause between empty receives: {events}"
        return receive(queue)

    def _pause(seconds: float) -> None:
        events.append(seconds)
        if events.count(seconds) == 2:
            semblance.queue(QUEUE).send("SENTINEL")

    monkeypatch.setattr(AzureQueue, "receive", _receive)
    monkeypatch.setattr("fabricks.core.dags.processor.time.sleep", _pause)

    _processor().receive()

    assert events == ["receive", 2, "receive", 2, "receive"]
