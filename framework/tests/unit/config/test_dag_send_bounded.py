"""The sender queues at most workers + 2 jobs (queued or running), best rank first, so a job that becomes
ready later overtakes ready jobs not queued yet; an idle worker pauses before asking the queue again.

https://github.com/fabricks-framework/fabricks/issues/286
"""

import json

from fabricks.core.dags.processor import DagProcessor
from fabricks.utils.azure_queue import AzureQueue
from tests.semblance.schedule import dependency_row, status_row

SCHEDULE_ID = "sched-1"
TABLE = f"t{SCHEDULE_ID}"
QUEUE = f"qsilver{SCHEDULE_ID}"


def _processor() -> DagProcessor:
    return DagProcessor(schedule_id=SCHEDULE_ID, schedule="daily", step="silver", notebook=False)


def _queued(semblance) -> list[str]:
    return [m if m == "SENTINEL" else json.loads(m)["JobId"] for m in semblance.queue(QUEUE).sent]


def test_send_limits_queued_and_running_jobs_and_lets_a_late_best_rank_overtake(semblance, monkeypatch):
    processor = _processor()
    limit = processor.step.workers + 2
    jobs = [f"job-{i:02}" for i in range(limit + 3)]
    table = semblance.table(TABLE)
    table.seed([status_row(j, rank=i + 2, schedule_id=SCHEDULE_ID) for i, j in enumerate(jobs)])
    # one job already runs and holds a slot; "late" has the best rank but waits on a parent
    table.seed(
        [
            status_row("running", status="starting", schedule_id=SCHEDULE_ID),
            status_row("late", rank=1, schedule_id=SCHEDULE_ID),
            dependency_row("late", "running", schedule_id=SCHEDULE_ID),
        ]
    )
    semblance.queue(QUEUE).create()
    rounds: list[list[str]] = []

    def _between_rounds(_seconds: float) -> None:
        rounds.append(_queued(semblance))
        if len(rounds) == 1:  # nothing finished: the next round must not queue anything
            return
        if len(rounds) == 2:  # "running" finishes, which readies "late"
            table.seed([status_row("running", status="ok", schedule_id=SCHEDULE_ID)])
            table.seed([dependency_row("late", "running", status="ok", schedule_id=SCHEDULE_ID)])
            return
        done = rounds[-1]  # every queued job finishes
        table.seed([status_row(j, status="ok", schedule_id=SCHEDULE_ID) for j in done])
        assert len(rounds) < 10, "the sender never drained the schedule"

    monkeypatch.setattr("fabricks.core.dags.processor.time.sleep", _between_rounds)

    processor.send()

    first = jobs[: limit - 1]
    assert rounds[0] == first, "queued plus running must not exceed workers + 2, best rank first"
    assert rounds[1] == first
    assert rounds[2] == [*first, "late"], "a job ready later must overtake the ready jobs not queued yet"
    assert _queued(semblance) == [*first, "late", *jobs[limit - 1 :], *["SENTINEL"] * processor.step.workers]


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
