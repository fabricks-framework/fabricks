"""Issue #278: overlapping `run_in_parallel` calls on one logger must not leave it at the silenced level."""

import logging
import threading

from fabricks.utils.helpers import run_in_parallel


def test_overlapping_calls_restore_logger_level():
    logger = logging.getLogger("test_run_in_parallel_loglevel")
    logger.setLevel(logging.INFO)

    a_started, b_started, a_done = threading.Event(), threading.Event(), threading.Event()

    def call_a():
        def work(_):
            a_started.set()
            b_started.wait(5)

        run_in_parallel(work, [1], logger=logger)
        a_done.set()

    def call_b():
        def work(_):
            b_started.set()
            a_done.wait(5)

        run_in_parallel(work, [1], logger=logger)

    ta = threading.Thread(target=call_a)
    ta.start()
    a_started.wait(5)
    tb = threading.Thread(target=call_b)
    tb.start()
    ta.join(5)
    tb.join(5)

    assert logger.level == logging.INFO
