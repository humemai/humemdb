"""Ctrl-C during a long statement stops it (#161): KeyboardInterrupt within 100 ms of the signal on
a quiet machine (the test allows half a second), the connection works afterwards, and another
Python thread keeps running while the statement does."""

import _thread
import hashlib
import threading
import time

import pytest

FOREVER = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"


def interrupt_after(seconds):
    """Raise Ctrl-C in the main thread after `seconds`; the list gets the time it was raised."""
    fired = []

    def fire():
        fired.append(time.perf_counter())
        _thread.interrupt_main()

    timer = threading.Timer(seconds, fire)
    timer.start()
    return fired, timer


def test_ctrl_c_stops_a_long_query_and_the_connection_goes_on(mem):
    fired, timer = interrupt_after(1.0)
    started = time.perf_counter()
    with pytest.raises(KeyboardInterrupt):
        mem.execute(FOREVER).fetchone()
    stopped = time.perf_counter()
    timer.join()
    assert fired, "the signal was never sent: the query ended by itself"
    assert fired[0] - started == pytest.approx(1.0, abs=0.5)
    assert stopped - fired[0] < 0.5, f"stopped {stopped - fired[0]:.3f} s after the signal"
    # no signal is left over, and the connection answers
    assert mem.execute("SELECT 41 + 1").fetchone() == (42,)


def test_ctrl_c_stops_a_long_query_in_a_transaction_block_and_rolls_it_back(mem):
    mem.execute("CREATE TABLE t(x INTEGER)")
    fired, timer = interrupt_after(0.5)
    with pytest.raises(KeyboardInterrupt):
        with mem.transaction():
            mem.execute("INSERT INTO t VALUES (1)")
            mem.execute(FOREVER).fetchone()
    timer.join()
    assert mem.execute("SELECT count(*) FROM t").fetchone() == (0,)
    assert not mem.in_transaction


def test_another_thread_keeps_running_while_a_query_waits_for_ctrl_c(mem):
    """The plan's measure: the rate of another thread during the query, against its rate while a
    thread that releases the interpreter lock for its whole run (hashing 1 MB chunks) uses one core
    in the same way. The query takes the interpreter lock only for a look at the signals every 10
    ms, so the two rates differ by what that costs. The idle rate is no base (#527): on the
    three-core macOS x86-64 runner the other thread ran at 0.36 to 0.47 of its idle rate, because
    a busy core is gone from the machine, which a query cannot give back; here that is in both.
    One second on a shared runner is about 20 to 40 ticks, so one measure can miss the limit by chance
    (20.2 against 20.5 on macOS x86-64): the first of three that meets it counts. A query that keeps
    the lock stops the other thread in all of them."""
    ticks = []
    stop = threading.Event()

    def tick():
        while not stop.is_set():
            ticks.append(time.perf_counter())
            time.sleep(0.01)

    def burn(until):
        chunk = bytes(1 << 20)
        while time.perf_counter() < until:
            hashlib.sha256(chunk).digest()

    def query():
        with pytest.raises(KeyboardInterrupt):
            mem.execute(FOREVER).fetchone()

    def rate(work):
        ticks.clear()
        started = time.perf_counter()
        work()
        return len(ticks) / (time.perf_counter() - started)

    thread = threading.Thread(target=tick)
    thread.start()
    timer = None
    measured = []
    try:
        time.sleep(0.2)
        for _ in range(3):
            burner = threading.Thread(target=burn, args=(time.perf_counter() + 1.0,))
            burner.start()
            loaded = rate(burner.join)
            fired, timer = interrupt_after(1.0)
            busy = rate(query)
            timer.join()
            measured.append((busy, loaded))
            if busy > 0.5 * loaded:
                break
    finally:
        stop.set()
        thread.join()
        if timer is not None:
            timer.join()
    busy, loaded = measured[-1]
    assert busy > 0.5 * loaded, measured


def test_a_short_query_is_not_stopped_by_a_signal_that_comes_after_it(mem):
    assert mem.execute("SELECT 1").fetchone() == (1,)
    fired, timer = interrupt_after(0.05)
    with pytest.raises(KeyboardInterrupt):
        time.sleep(0.5)  # Python raises it here, not in the next statement
    timer.join()
    assert mem.execute("SELECT 2").fetchone() == (2,)


def test_a_worker_thread_does_not_attach_to_the_interpreter_for_signals(mem):
    """A statement on a worker thread finishes and returns its rows (it never looks for signals,
    since only the main thread can see one)."""
    out = []
    t = threading.Thread(
        target=lambda: out.append(
            mem.execute(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 3000000) SELECT count(*) FROM c"
            ).fetchone()
        )
    )
    t.start()
    t.join()
    assert out == [(3000000,)]
